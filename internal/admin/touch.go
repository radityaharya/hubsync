package admin

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/capture"
	sqlfs "hubsync/sql"
)

var (
	adminTouchLWWEnabledSQL = sqlfs.Must("admin_touch_lww_enabled.sql")
	adminTouchLWWTablesSQL  = sqlfs.Must("admin_touch_lww_tables.sql")
)

// tableHasEnabledLWWTouch reports whether table has an enabled route with
// lww = true.
func tableHasEnabledLWWTouch(ctx context.Context, tx pgx.Tx, table string) (bool, error) {
	var ok bool
	if err := tx.QueryRow(ctx, adminTouchLWWEnabledSQL, table).Scan(&ok); err != nil {
		return false, fmt.Errorf("read lww route for %s: %w", table, err)
	}
	return ok, nil
}

// loadLWWTouchTables returns the tables that have an enabled route with
// lww = true.
func loadLWWTouchTables(ctx context.Context, tx pgx.Tx) (map[string]bool, error) {
	rows, err := tx.Query(ctx, adminTouchLWWTablesSQL)
	if err != nil {
		return nil, fmt.Errorf("read lww tables: %w", err)
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			return nil, fmt.Errorf("scan lww table: %w", err)
		}
		out[table] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read lww tables: %w", err)
	}
	return out, nil
}

// touchDrifts maps capture touch drifts for table to admin Drifts.
func touchDrifts(table string, in []capture.TouchDrift) []Drift {
	out := make([]Drift, 0, len(in))
	for _, d := range in {
		out = append(out, Drift{
			Table:  table,
			Kind:   d.Kind,
			Detail: d.Detail,
		})
	}
	return out
}
