package admin

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hubsync/internal/apply"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/db"
	sqlfs "hubsync/sql"
)

var (
	// ErrConflictNotFound is returned when a conflict id does not exist.
	ErrConflictNotFound = errors.New("admin: conflict not found")
	// ErrConflictAlreadyResolved is returned when accepting an already accepted conflict.
	ErrConflictAlreadyResolved = errors.New("admin: conflict already resolved")
	// ErrConflictNotLoser is returned for a conflict whose decision is incoming_won.
	ErrConflictNotLoser = errors.New("admin: conflict has no losing incoming row")

	adminConflictListSQL         = sqlfs.Must("admin_conflict_list.sql")
	adminConflictGetSQL          = sqlfs.Must("admin_conflict_get.sql")
	adminConflictGetForUpdateSQL = sqlfs.Must("admin_conflict_get_for_update.sql")
	adminConflictResolveSQL      = sqlfs.Must("admin_conflict_resolve.sql")
	adminConflictColumnsSQL      = sqlfs.Must("admin_conflict_table_columns.sql")
	adminConflictEmitSQL         = sqlfs.Must("admin_conflict_emit.sql")
	adminIdentitySQL             = sqlfs.Must("admin_rewind_local_identity.sql")
	adminStandardStringsSQL      = sqlfs.Must("standard_conforming_strings_on.sql")
)

// maxConflictAcceptAttempts bounds AcceptConflict's retry loop when the upsert
// conflicts with a row the locked current-row read cannot observe (for example
// a malformed conflict-log primary key or a row-level security policy).
const maxConflictAcceptAttempts = 3

type conflictColumn struct {
	identityAlways bool
	typmod         int32
	timestamp      bool
}

// ConflictRow is one hs_conflict_log row with resolution metadata.
type ConflictRow struct {
	ID         int64
	At         time.Time
	TableName  string
	PK         json.RawMessage
	Origin     string
	Decision   string
	LocalRow   json.RawMessage
	Incoming   json.RawMessage
	Resolution *string
	ResolvedAt *time.Time
	ResolvedBy *string
}

func scanConflict(rows pgx.Rows) ([]ConflictRow, error) {
	out := make([]ConflictRow, 0)
	for rows.Next() {
		var c ConflictRow
		var pk, localRow, incoming []byte
		var resolution, resolvedBy sql.NullString
		var resolvedAt sql.NullTime
		if err := rows.Scan(
			&c.ID, &c.At, &c.TableName, &pk, &c.Origin, &c.Decision,
			&localRow, &incoming, &resolution, &resolvedAt, &resolvedBy,
		); err != nil {
			return nil, fmt.Errorf("admin: scan conflict: %w", err)
		}
		c.PK = json.RawMessage(pk)
		c.LocalRow = json.RawMessage(localRow)
		c.Incoming = json.RawMessage(incoming)
		if resolution.Valid {
			v := resolution.String
			c.Resolution = &v
		}
		if resolvedAt.Valid {
			v := resolvedAt.Time
			c.ResolvedAt = &v
		}
		if resolvedBy.Valid {
			v := resolvedBy.String
			c.ResolvedBy = &v
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("admin: conflict rows: %w", err)
	}
	return out, nil
}

// ListConflicts returns conflicts newest first, up to limit (default 50).
func ListConflicts(ctx context.Context, pool *pgxpool.Pool, limit int) ([]ConflictRow, error) {
	if pool == nil {
		return nil, errors.New("admin: list conflicts: nil pool")
	}
	if limit <= 0 {
		limit = defaultBatchListLimit
	}
	rows, err := pool.Query(ctx, adminConflictListSQL, limit)
	if err != nil {
		return nil, fmt.Errorf("admin: list conflicts: %w", err)
	}
	defer rows.Close()
	return scanConflict(rows)
}

// GetConflict returns one conflict by id.
func GetConflict(ctx context.Context, pool *pgxpool.Pool, id int64) (ConflictRow, error) {
	if pool == nil {
		return ConflictRow{}, errors.New("admin: get conflict: nil pool")
	}
	rows, err := pool.Query(ctx, adminConflictGetSQL, id)
	if err != nil {
		return ConflictRow{}, fmt.Errorf("admin: get conflict %d: %w", id, err)
	}
	defer rows.Close()
	out, err := scanConflict(rows)
	if err != nil {
		return ConflictRow{}, err
	}
	if len(out) == 0 {
		return ConflictRow{}, fmt.Errorf("%w: %d", ErrConflictNotFound, id)
	}
	return out[0], nil
}

// AcceptConflict re-emits the conflict's losing incoming row with a fresh
// last-write-wins version stamped by the local node, writes it into the local
// table and the hub outbox, and records the operator. It runs only for a
// local_won conflict whose incoming row lost. The local row read to compute
// the fresh version is locked FOR UPDATE and the upsert is version-guarded,
// so a concurrent local write/insert cannot be overwritten by an older stamp.
func AcceptConflict(ctx context.Context, pool *pgxpool.Pool, id int64, by string, clk clock.Clock) error {
	if pool == nil {
		return errors.New("admin: accept conflict: nil pool")
	}
	if clk == nil {
		clk = clock.Real{}
	}
	var tableName string
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, adminStandardStringsSQL); err != nil {
			return fmt.Errorf("pin standard_conforming_strings: %w", err)
		}
		rows, err := tx.Query(ctx, adminConflictGetForUpdateSQL, id)
		if err != nil {
			return fmt.Errorf("read conflict: %w", err)
		}
		conflicts, err := scanConflict(rows)
		rows.Close()
		if err != nil {
			return err
		}
		if len(conflicts) == 0 {
			return fmt.Errorf("%w: %d", ErrConflictNotFound, id)
		}
		c := conflicts[0]
		tableName = c.TableName
		if c.Resolution != nil {
			return fmt.Errorf("%w: %d (%s)", ErrConflictAlreadyResolved, id, *c.Resolution)
		}
		if c.Decision != "local_won" {
			return fmt.Errorf("%w: %d decision %s", ErrConflictNotLoser, id, c.Decision)
		}

		var localNode string
		var hasHubNode, hasHubCursor bool
		if err := tx.QueryRow(ctx, adminIdentitySQL).Scan(&localNode, &hasHubNode, &hasHubCursor); err != nil {
			return fmt.Errorf("identify local node: %w", err)
		}
		if localNode == "" {
			return errors.New("cannot determine local node id")
		}

		channel, _, pkCols, err := loadTableRegistration(ctx, tx, c.TableName)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("table %s is not registered in hs_table: %w", c.TableName, pgx.ErrNoRows)
		}
		if err != nil {
			return fmt.Errorf("read hs_table for %s: %w", c.TableName, err)
		}
		schema, table, err := parseTableName(c.TableName)
		if err != nil {
			return err
		}
		quoted := pgx.Identifier{schema, table}.Sanitize()

		var incoming map[string]json.RawMessage
		if err := json.Unmarshal(c.Incoming, &incoming); err != nil {
			return fmt.Errorf("decode incoming row: %w", err)
		}
		if incoming == nil {
			return errors.New("conflict incoming row is not an object")
		}
		if len(pkCols) == 0 {
			pkCols, err = catalogPKCols(ctx, tx, c.TableName)
			if err != nil {
				return err
			}
		}
		if len(pkCols) == 0 {
			return fmt.Errorf("table %s has no primary key columns", c.TableName)
		}

		// Current local row (if any) decides insert vs update and contributes
		// its version to the fresh stamp so the accepted row wins everywhere.
		curSQL, err := buildConflictCurrentRowSQL(quoted, c.TableName, pkCols)
		if err != nil {
			return err
		}
		cols, err := loadConflictTableColumns(ctx, tx, schema, table)
		if err != nil {
			return err
		}
		freshStep := conflictVersionStep(cols)
		upsertSQL, err := buildConflictUpsertSQL(quoted, c.TableName, cols, pkCols, incoming)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			return fmt.Errorf("set applying on: %w", err)
		}
		freshBy, err := json.Marshal(localNode)
		if err != nil {
			return fmt.Errorf("encode fresh updated_by: %w", err)
		}

		for attempt := 1; attempt <= maxConflictAcceptAttempts; attempt++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			// FOR UPDATE locks the row whose version decides the fresh stamp, so a
			// concurrent local write cannot be overwritten by an older version.
			// A row inserted concurrently after a no-row read is caught by the
			// upsert's version guard and retried here against the locked row.
			var curRaw string
			hasCurrent := true
			if err := tx.QueryRow(ctx, curSQL, string(c.PK)).Scan(&curRaw); errors.Is(err, pgx.ErrNoRows) {
				hasCurrent = false
			} else if err != nil {
				return fmt.Errorf("read current row of %s: %w", c.TableName, err)
			}

			maxVersion := clk.Now().UTC()
			for _, raw := range []json.RawMessage{c.Incoming, c.LocalRow} {
				if t := jsonUpdatedAt(raw); t.After(maxVersion) {
					maxVersion = t
				}
			}
			if hasCurrent {
				if t := jsonUpdatedAt([]byte(curRaw)); t.After(maxVersion) {
					maxVersion = t
				}
			}
			// Fresh version is the smallest multiple of the column's stored
			// precision strictly greater than every candidate. Adding a fixed
			// microsecond to a timestamptz(3) or timestamptz(0) can round back to
			// the current stored version, and a sub-precision timestamp would make
			// the emitted outbox row differ from the rounded local row.
			fresh := conflictFreshVersion(maxVersion, freshStep)
			freshBytes, err := json.Marshal(fresh.UTC().Format(time.RFC3339Nano))
			if err != nil {
				return fmt.Errorf("encode fresh updated_at: %w", err)
			}
			incoming["updated_at"] = freshBytes
			incoming["updated_by"] = freshBy
			rowJSON, err := json.Marshal(incoming)
			if err != nil {
				return fmt.Errorf("encode accepted row: %w", err)
			}

			rowTag, err := tx.Exec(ctx, upsertSQL, string(rowJSON))
			if err != nil {
				return fmt.Errorf("upsert accepted row into %s: %w", c.TableName, err)
			}
			if rowTag.RowsAffected() == 0 {
				if hasCurrent {
					return fmt.Errorf("upsert accepted row into %s: no row changed", c.TableName)
				}
				if attempt == maxConflictAcceptAttempts {
					return fmt.Errorf("upsert accepted row into %s: conflicting local row is not visible after %d attempts (check the conflict primary key and row-level security)", c.TableName, attempt)
				}
				continue
			}
			op := "I"
			if hasCurrent {
				op = "U"
			}
			var emittedBytes int64
			if err := tx.QueryRow(ctx, adminConflictEmitSQL, channel, localNode, c.TableName, op, string(c.PK), string(rowJSON)).Scan(&emittedBytes); err != nil {
				return fmt.Errorf("emit accepted row to outbox: %w", err)
			}
			if _, err := tx.Exec(ctx, adminBackfillRegisterSQL, channel, int64(1), emittedBytes); err != nil {
				return fmt.Errorf("register accepted row: %w", err)
			}
			tag, err := tx.Exec(ctx, adminConflictResolveSQL, id, clk.Now().UTC(), by)
			if err != nil {
				return fmt.Errorf("mark conflict accepted: %w", err)
			}
			if tag.RowsAffected() == 0 {
				return fmt.Errorf("%w: %d", ErrConflictAlreadyResolved, id)
			}
			return nil
		}
		return fmt.Errorf("upsert accepted row into %s: retry limit reached", c.TableName)
	})
	if err != nil {
		return fmt.Errorf("admin: accept conflict: %w", err)
	}
	slog.Default().Info("admin: conflict accepted",
		"conflict_id", id,
		"table", tableName,
		"by", by)
	return nil
}

func jsonUpdatedAt(raw []byte) time.Time {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return time.Time{}
	}
	var s string
	if err := json.Unmarshal(obj["updated_at"], &s); err != nil {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}
	}
	return t
}

func loadConflictTableColumns(ctx context.Context, tx pgx.Tx, schema, table string) (map[string]conflictColumn, error) {
	rows, err := tx.Query(ctx, adminConflictColumnsSQL, schema, table)
	if err != nil {
		return nil, fmt.Errorf("read columns of %s.%s: %w", schema, table, err)
	}
	defer rows.Close()
	out := make(map[string]conflictColumn)
	for rows.Next() {
		var name string
		var generated bool
		var col conflictColumn
		if err := rows.Scan(&name, &generated, &col.identityAlways, &col.typmod, &col.timestamp); err != nil {
			return nil, fmt.Errorf("scan column: %w", err)
		}
		if generated {
			continue
		}
		out[name] = col
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read columns of %s.%s: %w", schema, table, err)
	}
	return out, nil
}

// conflictVersionStep returns one unit of the stored updated_at precision:
// 1 microsecond for the default timestamp, 1 ms for timestamptz(3), 1 s for
// timestamptz(0), and so on. Non-timestamp updated_at columns keep 1 microsecond.
func conflictVersionStep(cols map[string]conflictColumn) time.Duration {
	col, ok := cols["updated_at"]
	if !ok || !col.timestamp || col.typmod < 0 || col.typmod >= 6 {
		return time.Microsecond
	}
	step := time.Microsecond
	for p := col.typmod; p < 6; p++ {
		step *= 10
	}
	return step
}

// conflictFreshVersion returns the smallest value at step precision strictly
// greater than maxVersion, so the stored local row and the emitted outbox row
// carry the same timestamp.
func conflictFreshVersion(maxVersion time.Time, step time.Duration) time.Time {
	return maxVersion.Truncate(step).Add(step)
}

func buildConflictCurrentRowSQL(quoted, tableName string, pkCols []string) (string, error) {
	if len(pkCols) == 0 {
		return "", errors.New("table has no primary key columns")
	}
	var left, right []string
	for _, col := range pkCols {
		q := pgx.Identifier{col}.Sanitize()
		left = append(left, "t."+q)
		right = append(right, apply.PKColExpr("r", col, "$1::jsonb"))
	}
	// Lock the row read to decide the fresh version: a concurrent local write
	// committing after an unlocked read would be overwritten by a lower version.
	return fmt.Sprintf(`SELECT to_jsonb(t)::text
  FROM %s AS t, jsonb_populate_record(NULL::%s, $1::jsonb) AS r
 WHERE (%s) = (%s)
 LIMIT 1
 FOR UPDATE OF t`, quoted, quoted, joinSQL(left), joinSQL(right)), nil
}

func buildConflictUpsertSQL(quoted, tableName string, cols map[string]conflictColumn, pkCols []string, present map[string]json.RawMessage) (string, error) {
	pkSet := make(map[string]bool, len(pkCols))
	for _, pk := range pkCols {
		pkSet[pk] = true
		if _, ok := present[pk]; !ok {
			return "", fmt.Errorf("accepted row for %s missing primary key column %s", tableName, pk)
		}
	}
	var names []string
	for name := range cols {
		if _, ok := present[name]; ok {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return "", fmt.Errorf("accepted row for %s has no writable columns", tableName)
	}
	sortStrings(names)
	var qcols, sel, set []string
	override := false
	for _, name := range names {
		q := pgx.Identifier{name}.Sanitize()
		qcols = append(qcols, q)
		sel = append(sel, apply.FidelityColExpr("r", name, "$1::jsonb"))
		info := cols[name]
		if info.identityAlways {
			override = true
			continue
		}
		if !pkSet[name] {
			set = append(set, q+" = EXCLUDED."+q)
		}
	}
	var pkQ []string
	for _, pk := range pkCols {
		pkQ = append(pkQ, pgx.Identifier{pk}.Sanitize())
	}
	overrideSQL := ""
	if override {
		overrideSQL = " OVERRIDING SYSTEM VALUE"
	}
	// Guard the update on the LWW version so a concurrent insert that committed
	// after a no-row read is not overwritten by an older fresh stamp; the caller
	// retries against the now-locked row. References t.updated_at/by only when
	// the table has those LWW columns.
	guard := ""
	_, hasAt := cols["updated_at"]
	_, hasBy := cols["updated_by"]
	switch {
	case hasAt && hasBy:
		guard = ` WHERE (EXCLUDED.updated_at, EXCLUDED.updated_by COLLATE "C") > (t.updated_at, t.updated_by COLLATE "C")`
	case hasAt:
		guard = ` WHERE EXCLUDED.updated_at > t.updated_at`
	}
	var sqlText string
	if len(set) == 0 {
		sqlText = fmt.Sprintf(`INSERT INTO %s AS t (%s)%s SELECT %s FROM jsonb_populate_record(NULL::%s, $1::jsonb) AS r ON CONFLICT (%s) DO NOTHING`,
			quoted, joinSQL(qcols), overrideSQL, joinSQL(sel), quoted, joinSQL(pkQ))
	} else {
		sqlText = fmt.Sprintf(`INSERT INTO %s AS t (%s)%s SELECT %s FROM jsonb_populate_record(NULL::%s, $1::jsonb) AS r ON CONFLICT (%s) DO UPDATE SET %s%s`,
			quoted, joinSQL(qcols), overrideSQL, joinSQL(sel), quoted, joinSQL(pkQ), joinSQL(set), guard)
	}
	return sqlText, nil
}

func joinSQL(parts []string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += ", "
		}
		out += p
	}
	return out
}

func sortStrings(in []string) {
	for i := 1; i < len(in); i++ {
		for j := i; j > 0 && in[j] < in[j-1]; j-- {
			in[j], in[j-1] = in[j-1], in[j]
		}
	}
}
