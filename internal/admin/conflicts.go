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
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/db"
	sqlfs "hubsync/sql"
)

const maxConflictAcceptAttempts = 3

var (
	// ErrConflictNotFound is returned when a conflict id does not exist.
	ErrConflictNotFound = errors.New("admin: conflict not found")
	// ErrConflictAlreadyResolved is returned when accepting an already accepted conflict.
	ErrConflictAlreadyResolved = errors.New("admin: conflict already resolved")
	// ErrConflictNotLoser is returned for a conflict whose decision is incoming_won.
	ErrConflictNotLoser = errors.New("admin: conflict has no losing incoming row")
	// ErrConflictAcceptRace is returned when accepting a conflict keeps losing a
	// concurrent row race across all bounded retry attempts.
	ErrConflictAcceptRace = errors.New("admin: conflict target row changed concurrently")
	// ErrNotApplyingRole is returned when an admin operation that relies on
	// hubsync.applying = 'on' runs as a database role other than hs_meta.applying_role.
	ErrNotApplyingRole = errors.New("admin: database role is not hs_meta.applying_role")

	adminConflictListSQL         = sqlfs.Must("admin_conflict_list.sql")
	adminConflictGetSQL          = sqlfs.Must("admin_conflict_get.sql")
	adminConflictGetForUpdateSQL = sqlfs.Must("admin_conflict_get_for_update.sql")
	adminConflictResolveSQL      = sqlfs.Must("admin_conflict_resolve.sql")
	adminConflictColumnsSQL      = sqlfs.Must("admin_conflict_table_columns.sql")
	adminConflictEmitSQL         = sqlfs.Must("admin_conflict_emit.sql")
	adminIdentitySQL             = sqlfs.Must("admin_rewind_local_identity.sql")
	adminCheckApplyingRoleSQL    = sqlfs.Must("admin_check_applying_role.sql")
)

func requireApplyingRole(ctx context.Context, tx pgx.Tx) error {
	var applying bool
	var curRole, wantRole string
	if err := tx.QueryRow(ctx, adminCheckApplyingRoleSQL).Scan(&applying, &curRole, &wantRole); err != nil {
		return fmt.Errorf("check hs_applying(): %w", err)
	}
	if !applying {
		return fmt.Errorf("%w: current_user %q does not match hs_meta.applying_role %q (connect as %q or re-run admin init)",
			ErrNotApplyingRole, curRole, wantRole, wantRole)
	}
	return nil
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
// local_won conflict whose incoming row lost.
func AcceptConflict(ctx context.Context, pool *pgxpool.Pool, id int64, by string, clk clock.Clock) error {
	if pool == nil {
		return errors.New("admin: accept conflict: nil pool")
	}
	if clk == nil {
		clk = clock.Real{}
	}
	var tableName string
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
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

		cols, err := loadConflictTableColumns(ctx, tx, schema, table)
		if err != nil {
			return err
		}
		var fxKey string
		if err := tx.QueryRow(ctx, `SELECT hs_fx_key()`).Scan(&fxKey); err != nil {
			return fmt.Errorf("read fidelity marker key: %w", err)
		}
		var updatedAtTypmod int32 = -1
		if col, ok := cols["updated_at"]; ok {
			updatedAtTypmod = col.typmod
		}
		step := conflictTimestampStep(updatedAtTypmod)
		curSQL, err := buildConflictCurrentRowSQL(quoted, c.TableName, pkCols)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
			return fmt.Errorf("set applying on: %w", err)
		}
		if err := requireApplyingRole(ctx, tx); err != nil {
			return err
		}

		var hasCurrent bool
		var rowJSON []byte
		accepted := false
		for attempt := 1; attempt <= maxConflictAcceptAttempts; attempt++ {
			// Lock the current local row (if any) so concurrent writers serialize
			// before we compute the fresh stamp; a concurrent insert on a missing
			// row hits ON CONFLICT DO NOTHING and retries here with the row locked.
			var curRaw string
			hasCurrent = true
			if err := tx.QueryRow(ctx, curSQL, string(c.PK)).Scan(&curRaw); errors.Is(err, pgx.ErrNoRows) {
				hasCurrent = false
			} else if err != nil {
				return fmt.Errorf("read current row of %s: %w", c.TableName, err)
			}

			var curUpdatedAt, curUpdatedBy *string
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
				curUpdatedAt, curUpdatedBy, err = jsonVersion([]byte(curRaw))
				if err != nil {
					return fmt.Errorf("read current version of %s: %w", c.TableName, err)
				}
			}
			fresh := maxVersion.UTC().Truncate(step).Add(step)
			freshBytes, err := json.Marshal(fresh.Format(time.RFC3339Nano))
			if err != nil {
				return fmt.Errorf("encode fresh updated_at: %w", err)
			}
			freshBy, err := json.Marshal(localNode)
			if err != nil {
				return fmt.Errorf("encode fresh updated_by: %w", err)
			}
			incoming["updated_at"] = freshBytes
			incoming["updated_by"] = freshBy
			filtered, err := filterConflictRow(incoming, cols, fxKey)
			if err != nil {
				return fmt.Errorf("filter accepted row for %s: %w", c.TableName, err)
			}
			rowJSON, err = json.Marshal(filtered)
			if err != nil {
				return fmt.Errorf("encode accepted row: %w", err)
			}

			upsertSQL, guarded, err := buildConflictUpsertSQL(quoted, c.TableName, cols, pkCols, filtered, hasCurrent)
			if err != nil {
				return err
			}
			var tag pgconn.CommandTag
			if guarded {
				tag, err = tx.Exec(ctx, upsertSQL, string(rowJSON), curUpdatedAt, curUpdatedBy)
			} else {
				tag, err = tx.Exec(ctx, upsertSQL, string(rowJSON))
			}
			if err != nil {
				return fmt.Errorf("upsert accepted row into %s: %w", c.TableName, err)
			}
			if tag.RowsAffected() > 0 {
				accepted = true
				break
			}
		}
		if !accepted {
			return fmt.Errorf("%w: %s after %d attempts", ErrConflictAcceptRace, c.TableName, maxConflictAcceptAttempts)
		}
		op := "I"
		if hasCurrent {
			op = "U"
		}
		if _, err := tx.Exec(ctx, adminConflictEmitSQL, channel, localNode, c.TableName, op, string(c.PK), string(rowJSON)); err != nil {
			return fmt.Errorf("emit accepted row to outbox: %w", err)
		}
		if _, err := tx.Exec(ctx, adminBackfillRegisterSQL, channel, int64(1)); err != nil {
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

type conflictTableColumn struct {
	identityAlways bool
	typmod         int32
}

// conflictTimestampStep returns one unit of precision for a PostgreSQL
// timestamptz atttypmod: 10^(6-p) microseconds for p in 0..6, 1µs otherwise.
func conflictTimestampStep(typmod int32) time.Duration {
	if typmod < 0 || typmod > 6 {
		return time.Microsecond
	}
	step := time.Second
	for i := int32(0); i < typmod; i++ {
		step /= 10
	}
	return step
}

func jsonVersion(raw []byte) (updatedAt, updatedBy *string, err error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, nil, err
	}
	if v, ok := obj["updated_at"]; ok {
		if err := json.Unmarshal(v, &updatedAt); err != nil {
			return nil, nil, err
		}
	}
	if v, ok := obj["updated_by"]; ok {
		if err := json.Unmarshal(v, &updatedBy); err != nil {
			return nil, nil, err
		}
	}
	return updatedAt, updatedBy, nil
}

// filterConflictRow keeps only columns currently present on the table, plus
// the fidelity marker key (with any dropped column entries stripped).
func filterConflictRow(incoming map[string]json.RawMessage, cols map[string]conflictTableColumn, fxKey string) (map[string]json.RawMessage, error) {
	out := make(map[string]json.RawMessage, len(incoming))
	for k, v := range incoming {
		if _, ok := cols[k]; ok {
			out[k] = v
		}
	}
	if fxKey == "" {
		return out, nil
	}
	rawMarker, ok := incoming[fxKey]
	if !ok {
		return out, nil
	}
	var marker map[string]json.RawMessage
	if err := json.Unmarshal(rawMarker, &marker); err != nil || marker == nil {
		out[fxKey] = rawMarker
		return out, nil
	}
	kept := make(map[string]json.RawMessage, len(marker))
	for k, v := range marker {
		if _, ok := cols[k]; ok {
			kept[k] = v
		}
	}
	if len(kept) == 0 {
		return out, nil
	}
	b, err := json.Marshal(kept)
	if err != nil {
		return nil, err
	}
	out[fxKey] = b
	return out, nil
}

func loadConflictTableColumns(ctx context.Context, tx pgx.Tx, schema, table string) (map[string]conflictTableColumn, error) {
	rows, err := tx.Query(ctx, adminConflictColumnsSQL, schema, table)
	if err != nil {
		return nil, fmt.Errorf("read columns of %s.%s: %w", schema, table, err)
	}
	defer rows.Close()
	out := make(map[string]conflictTableColumn)
	for rows.Next() {
		var name string
		var generated, identityAlways bool
		var typmod int32
		if err := rows.Scan(&name, &generated, &identityAlways, &typmod); err != nil {
			return nil, fmt.Errorf("scan column: %w", err)
		}
		if generated {
			continue
		}
		out[name] = conflictTableColumn{identityAlways: identityAlways, typmod: typmod}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read columns of %s.%s: %w", schema, table, err)
	}
	return out, nil
}

func buildConflictCurrentRowSQL(quoted, tableName string, pkCols []string) (string, error) {
	if len(pkCols) == 0 {
		return "", errors.New("table has no primary key columns")
	}
	var left, right []string
	for _, col := range pkCols {
		q := pgx.Identifier{col}.Sanitize()
		left = append(left, "t."+q)
		right = append(right, "r."+q)
	}
	return fmt.Sprintf(`SELECT to_jsonb(t)::text
  FROM %s AS t, jsonb_populate_record(NULL::%s, $1::jsonb) AS r
 WHERE (%s) = (%s)
 LIMIT 1
   FOR UPDATE OF t`, quoted, quoted, joinSQL(left), joinSQL(right)), nil
}

func buildConflictUpsertSQL(quoted, tableName string, cols map[string]conflictTableColumn, pkCols []string, present map[string]json.RawMessage, hasCurrent bool) (sqlText string, guarded bool, err error) {
	pkSet := make(map[string]bool, len(pkCols))
	for _, pk := range pkCols {
		pkSet[pk] = true
		if _, ok := present[pk]; !ok {
			return "", false, fmt.Errorf("accepted row for %s missing primary key column %s", tableName, pk)
		}
	}
	var names []string
	for name := range cols {
		if _, ok := present[name]; ok {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return "", false, fmt.Errorf("accepted row for %s has no writable columns", tableName)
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
	if !hasCurrent || len(set) == 0 {
		sqlText = fmt.Sprintf(`INSERT INTO %s AS t (%s)%s SELECT %s FROM jsonb_populate_record(NULL::%s, $1::jsonb) AS r ON CONFLICT (%s) DO NOTHING`,
			quoted, joinSQL(qcols), overrideSQL, joinSQL(sel), quoted, joinSQL(pkQ))
		return sqlText, false, nil
	}
	sqlText = fmt.Sprintf(`INSERT INTO %s AS t (%s)%s SELECT %s FROM jsonb_populate_record(NULL::%s, $1::jsonb) AS r ON CONFLICT (%s) DO UPDATE SET %s WHERE t.%s IS NOT DISTINCT FROM $2::timestamptz AND t.%s IS NOT DISTINCT FROM $3::text`,
		quoted, joinSQL(qcols), overrideSQL, joinSQL(sel), quoted, joinSQL(pkQ), joinSQL(set),
		pgx.Identifier{"updated_at"}.Sanitize(), pgx.Identifier{"updated_by"}.Sanitize())
	return sqlText, true, nil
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
