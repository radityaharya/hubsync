package admin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/db"
	sqlfs "hubsync/sql"
)

// ErrBackfillFutureTimestamp is returned when backfill would emit rows whose
// timestamp with time zone updated_at is further in the future than the
// configured skew allows and --allow-future-timestamps was not given. The
// guard applies only to timestamp with time zone updated_at (the LWW type);
// other updated_at column types are ordinary data and are never cast.
var ErrBackfillFutureTimestamp = errors.New("admin: backfill: rows have updated_at in the future")

const defaultBackfillChunkRows = 5000

var (
	adminBackfillMaxTxnRowsSQL     = sqlfs.Must("admin_backfill_max_txn_rows.sql")
	adminBackfillDropCursorSQL     = sqlfs.Must("admin_backfill_drop_cursor.sql")
	adminBackfillCreateCursor      = sqlfs.Must("admin_backfill_create_cursor.sql")
	adminBackfillInitCursorSQL     = sqlfs.Must("admin_backfill_init_cursor.sql")
	adminBackfillApplyingOff       = sqlfs.Must("admin_backfill_applying_off.sql")
	adminBackfillChunk             = sqlfs.Must("admin_backfill_chunk.sql")
	adminBackfillRegisterSQL       = sqlfs.Must("admin_backfill_register.sql")
	adminBackfillHasTimestamptzSQL = sqlfs.Must("admin_backfill_updated_at_timestamptz.sql")
	adminBackfillFutureCount       = sqlfs.Must("admin_backfill_future_count.sql")
)

// BackfillOptions controls Backfill.
type BackfillOptions struct {
	Table                 string
	Node                  string // informational; rows go to the local outbox and the router chooses recipients
	ChunkRows             int    // default 5000
	Clock                 clock.Clock
	MaxFutureSkew         time.Duration // reject rows with updated_at > now()+skew; 0 disables
	AllowFutureTimestamps bool          // emit future-stamped rows instead of refusing
}

// BackfillResult reports the rows re-emitted and the transactions committed.
type BackfillResult struct {
	Rows   int64
	Chunks int
}

func normalizeBackfillOptions(o BackfillOptions) BackfillOptions {
	if o.ChunkRows == 0 {
		o.ChunkRows = defaultBackfillChunkRows
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	return o
}

func validateBackfillOptions(o BackfillOptions) error {
	if strings.TrimSpace(o.Table) == "" {
		return errors.New("admin: backfill: table is required")
	}
	if _, _, err := parseTableName(o.Table); err != nil {
		return fmt.Errorf("admin: backfill: table must be schema.table: %w", err)
	}
	if o.ChunkRows < 0 {
		return fmt.Errorf("admin: backfill: chunk rows must be positive, got %d", o.ChunkRows)
	}
	if o.MaxFutureSkew < 0 {
		return fmt.Errorf("admin: backfill: max future skew must not be negative, got %s", o.MaxFutureSkew)
	}
	return nil
}

func quoteSQLString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// buildBackfillChunkSQL renders the per-table chunk statement. All identifiers
// are sanitized with pgx.Identifier.Sanitize() and JSON key literals are quoted.
func buildBackfillChunkSQL(schema, name string, pkCols []string) (string, error) {
	if len(pkCols) == 0 {
		return "", errors.New("admin: backfill: table has no primary key columns")
	}
	table := pgx.Identifier{schema, name}.Sanitize()
	var tSelect, tRow, chunkSelect, chunkOrder, chunkOrderDesc, cursorSet, jsonArgs, cRow []string
	for i, col := range pkCols {
		if col == "" {
			return "", errors.New("admin: backfill: empty primary key column")
		}
		ident := pgx.Identifier{col}.Sanitize()
		alias := "pk" + strconv.Itoa(i)
		tSelect = append(tSelect, "t."+ident+" AS "+alias)
		tRow = append(tRow, "t."+ident)
		chunkSelect = append(chunkSelect, alias)
		chunkOrder = append(chunkOrder, "ch."+alias)
		chunkOrderDesc = append(chunkOrderDesc, alias+" DESC")
		cursorSet = append(cursorSet, alias+" = cur."+alias)
		lit := quoteSQLString(col)
		jsonArgs = append(jsonArgs, lit, "ch.row_data -> "+lit)
		cRow = append(cRow, "c."+alias)
	}
	replacer := strings.NewReplacer(
		"{{table}}", table,
		"{{pk_select}}", strings.Join(tSelect, ", "),
		"{{t_pk_row}}", strings.Join(tRow, ", "),
		"{{t_pk_order}}", strings.Join(tRow, ", "),
		"{{c_pk_row}}", strings.Join(cRow, ", "),
		"{{pk_json_args}}", strings.Join(jsonArgs, ", "),
		"{{chunk_pk_order}}", strings.Join(chunkOrder, ", "),
		"{{chunk_pk_select}}", strings.Join(chunkSelect, ", "),
		"{{chunk_pk_order_desc}}", strings.Join(chunkOrderDesc, ", "),
		"{{cursor_set}}", strings.Join(cursorSet, ", "),
	)
	return replacer.Replace(adminBackfillChunk), nil
}

func buildBackfillFutureCountSQL(schema, name string) string {
	table := pgx.Identifier{schema, name}.Sanitize()
	updatedAt := pgx.Identifier{"updated_at"}.Sanitize()
	return strings.NewReplacer(
		"{{table}}", table,
		"{{updated_at_col}}", updatedAt,
	).Replace(adminBackfillFutureCount)
}

func buildBackfillCreateCursorSQL(schema, name string, pkCols []string) (string, error) {
	if len(pkCols) == 0 {
		return "", errors.New("admin: backfill: table has no primary key columns")
	}
	table := pgx.Identifier{schema, name}.Sanitize()
	var tSelect []string
	for i, col := range pkCols {
		if col == "" {
			return "", errors.New("admin: backfill: empty primary key column")
		}
		tSelect = append(tSelect, "t."+pgx.Identifier{col}.Sanitize()+" AS pk"+strconv.Itoa(i))
	}
	replacer := strings.NewReplacer(
		"{{table}}", table,
		"{{pk_select}}", strings.Join(tSelect, ", "),
	)
	return replacer.Replace(adminBackfillCreateCursor), nil
}

// Backfill re-emits every current row of the registered table as an 'I' row in
// the local hs_outbox, in primary-key order using keyset pagination and at
// most ChunkRows rows per transaction. Each chunk calls hs_register so it gets
// a commit number like any capturing transaction. ChunkRows must not exceed
// hubsync.max_txn_rows; a larger request fails before any chunk commits.
//
// Backfill is idempotent in the sense that running it twice re-emits the rows
// again; the receiver's upsert absorbs the duplicate rows. If the context is
// cancelled between chunks, completed chunks stay committed and the call
// returns the partial result with the context error; re-running is safe.
func Backfill(ctx context.Context, pool *pgxpool.Pool, opts BackfillOptions) (BackfillResult, error) {
	opts = normalizeBackfillOptions(opts)
	if err := validateBackfillOptions(opts); err != nil {
		return BackfillResult{}, err
	}
	schema, name, err := parseTableName(opts.Table)
	if err != nil {
		return BackfillResult{}, fmt.Errorf("admin: backfill: %w", err)
	}
	key := qualifiedKey(schema, name)

	var channel, mode string
	var pkCols []string
	err = pool.QueryRow(ctx, adminCaptureHSTableSQL, key).Scan(&channel, &mode, &pkCols)
	if errors.Is(err, pgx.ErrNoRows) {
		return BackfillResult{}, fmt.Errorf("admin: backfill %s: table is not registered in hs_table: %w", key, pgx.ErrNoRows)
	}
	if err != nil {
		return BackfillResult{}, fmt.Errorf("admin: backfill %s: read hs_table: %w", key, err)
	}
	if len(pkCols) == 0 {
		return BackfillResult{}, fmt.Errorf("admin: backfill %s: hs_table has no pk_cols", key)
	}

	var maxTxnRows *int64
	if err := pool.QueryRow(ctx, adminBackfillMaxTxnRowsSQL).Scan(&maxTxnRows); err != nil {
		return BackfillResult{}, fmt.Errorf("admin: backfill %s: read hubsync.max_txn_rows: %w", key, err)
	}
	if maxTxnRows == nil {
		return BackfillResult{}, fmt.Errorf("admin: backfill %s: hubsync.max_txn_rows is not set; run hubsync admin init", key)
	}
	if int64(opts.ChunkRows) > *maxTxnRows {
		return BackfillResult{}, fmt.Errorf(
			"admin: backfill %s: chunk rows %d exceeds hubsync.max_txn_rows %d",
			key, opts.ChunkRows, *maxTxnRows)
	}
	limit := min(int64(opts.ChunkRows), *maxTxnRows)

	if opts.MaxFutureSkew > 0 && !opts.AllowFutureTimestamps {
		var guardedUpdated bool
		if err := pool.QueryRow(ctx, adminBackfillHasTimestamptzSQL, schema, name).Scan(&guardedUpdated); err != nil {
			return BackfillResult{}, fmt.Errorf("admin: backfill %s: check updated_at column: %w", key, err)
		}
		if guardedUpdated {
			cutoff := opts.Clock.Now().Add(opts.MaxFutureSkew).UTC()
			var futureRows int64
			if err := pool.QueryRow(ctx, buildBackfillFutureCountSQL(schema, name), cutoff).Scan(&futureRows); err != nil {
				return BackfillResult{}, fmt.Errorf("admin: backfill %s: check future updated_at: %w", key, err)
			}
			if futureRows > 0 {
				return BackfillResult{}, fmt.Errorf(
					"%w: %s has %d rows with updated_at after %s (max future skew %s); pass --allow-future-timestamps to emit them",
					ErrBackfillFutureTimestamp, key, futureRows, cutoff.Format(time.RFC3339), opts.MaxFutureSkew)
			}
		}
	}

	chunkSQL, err := buildBackfillChunkSQL(schema, name, pkCols)
	if err != nil {
		return BackfillResult{}, fmt.Errorf("admin: backfill %s: %w", key, err)
	}
	createCursorSQL, err := buildBackfillCreateCursorSQL(schema, name, pkCols)
	if err != nil {
		return BackfillResult{}, fmt.Errorf("admin: backfill %s: %w", key, err)
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return BackfillResult{}, fmt.Errorf("admin: backfill %s: %w", key, ctxErr)
		}
		return BackfillResult{}, fmt.Errorf("admin: backfill %s: acquire connection: %w", key, err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, adminBackfillDropCursorSQL); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return BackfillResult{}, fmt.Errorf("admin: backfill %s: %w", key, ctxErr)
		}
		return BackfillResult{}, fmt.Errorf("admin: backfill %s: drop cursor: %w", key, err)
	}
	defer func() {
		_, _ = conn.Exec(context.WithoutCancel(ctx), adminBackfillDropCursorSQL)
	}()
	if _, err := conn.Exec(ctx, createCursorSQL); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return BackfillResult{}, fmt.Errorf("admin: backfill %s: %w", key, ctxErr)
		}
		return BackfillResult{}, fmt.Errorf("admin: backfill %s: create cursor: %w", key, err)
	}
	if _, err := conn.Exec(ctx, adminBackfillInitCursorSQL); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return BackfillResult{}, fmt.Errorf("admin: backfill %s: %w", key, ctxErr)
		}
		return BackfillResult{}, fmt.Errorf("admin: backfill %s: init cursor: %w", key, err)
	}

	var result BackfillResult
	for {
		if err := ctx.Err(); err != nil {
			return result, fmt.Errorf("admin: backfill %s: %w", key, err)
		}
		var chunkRows, chunkBytes int64
		err := db.InTx(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, adminStandardStringsSQL); err != nil {
				return fmt.Errorf("pin standard_conforming_strings: %w", err)
			}
			if _, err := tx.Exec(ctx, adminBackfillApplyingOff); err != nil {
				return fmt.Errorf("set applying off: %w", err)
			}
			err := tx.QueryRow(ctx, chunkSQL, limit, channel, schema, name).Scan(&chunkRows, &chunkBytes)
			if errors.Is(err, pgx.ErrNoRows) {
				chunkRows, chunkBytes = 0, 0
				return nil
			}
			if err != nil {
				return fmt.Errorf("insert chunk: %w", err)
			}
			if chunkRows == 0 {
				return nil
			}
			if chunkRows > *maxTxnRows {
				return fmt.Errorf("chunk has %d rows, exceeds hubsync.max_txn_rows %d", chunkRows, *maxTxnRows)
			}
			if _, err := tx.Exec(ctx, adminBackfillRegisterSQL, channel, chunkRows, chunkBytes); err != nil {
				return fmt.Errorf("register chunk: %w", err)
			}
			return nil
		})
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return result, fmt.Errorf("admin: backfill %s: %w", key, ctxErr)
			}
			return result, fmt.Errorf("admin: backfill %s: %w", key, err)
		}
		if chunkRows == 0 {
			break
		}
		result.Rows += chunkRows
		result.Chunks++
		slog.InfoContext(ctx, "admin: backfill chunk",
			"table", key, "rows", result.Rows, "chunk", result.Chunks)
		if chunkRows < limit {
			break
		}
	}
	return result, nil
}
