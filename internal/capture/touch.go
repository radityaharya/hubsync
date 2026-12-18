package capture

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	sqlfs "hubsync/sql"
)

const (
	touchTriggerName       = "hs_touch"
	lwwNoDeleteTriggerName = "hs_lww_nodelete"
)

var (
	captureTouchColumnsSQL      = sqlfs.Must("capture_touch_columns.sql")
	captureTouchTriggersSQL     = sqlfs.Must("capture_touch_triggers.sql")
	captureTouchDropSQL         = sqlfs.Must("capture_touch_drop.sql")
	captureTouchCreateUpsertSQL = sqlfs.Must("capture_touch_create_upsert.sql")
	captureTouchCreateNodelSQL  = sqlfs.Must("capture_touch_create_nodelete.sql")
	captureTouchEnableAlwaysSQL = sqlfs.Must("capture_touch_enable_always.sql")
)

// Querier is the subset of a connection, pool or transaction the touch
// trigger helpers use.
type Querier interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// TouchDrift describes one missing or disabled touch trigger on an LWW table.
type TouchDrift struct {
	Trigger string
	Kind    string // missing_trigger | trigger_disabled
	Detail  string
}

type touchColumn struct {
	Name    string
	Type    string
	NotNull bool
}

func parseTouchTableName(raw string) (schema, name string, err error) {
	if raw == "" {
		return "", "", errors.New("capture: table name is empty")
	}
	if strings.ContainsRune(raw, '"') {
		return "", "", fmt.Errorf("capture: table name %q contains a double quote; not supported (D-028 item 5)", raw)
	}
	parts := strings.Split(raw, ".")
	switch len(parts) {
	case 1:
		schema, name = "public", parts[0]
	case 2:
		schema, name = parts[0], parts[1]
	default:
		return "", "", fmt.Errorf("capture: table name %q is not schema.table", raw)
	}
	if schema == "" || name == "" {
		return "", "", fmt.Errorf("capture: table name %q is not schema.table", raw)
	}
	return schema, name, nil
}

func isTimestamptz(typ string) bool {
	return typ == "timestamptz" || typ == "timestamp with time zone"
}

func requiredTouchColumn(table, name, wantType string, wantNotNull bool, typ string, notNull bool, found bool) error {
	if !found {
		if wantNotNull {
			return fmt.Errorf("capture: touch install %s: missing column %s (%s NOT NULL)", table, name, wantType)
		}
		return fmt.Errorf("capture: touch install %s: missing column %s (%s)", table, name, wantType)
	}
	okType := typ == wantType || (wantType == "timestamptz" && isTimestamptz(typ))
	if !okType {
		return fmt.Errorf("capture: touch install %s: column %s has type %s, want %s", table, name, typ, wantType)
	}
	if wantNotNull && !notNull {
		return fmt.Errorf("capture: touch install %s: column %s must be NOT NULL", table, name)
	}
	return nil
}

func checkTouchColumns(table string, cols []touchColumn) error {
	byName := make(map[string]touchColumn, len(cols))
	for _, c := range cols {
		byName[c.Name] = c
	}
	for _, req := range []struct {
		name    string
		typ     string
		notNull bool
	}{
		{name: "updated_at", typ: "timestamptz", notNull: true},
		{name: "updated_by", typ: "text", notNull: true},
		{name: "deleted_at", typ: "timestamptz", notNull: false},
	} {
		c, ok := byName[req.name]
		if err := requiredTouchColumn(table, req.name, req.typ, req.notNull, c.Type, c.NotNull, ok); err != nil {
			return err
		}
	}
	return nil
}

func loadTouchColumns(ctx context.Context, q Querier, schema, name string) ([]touchColumn, error) {
	rows, err := q.Query(ctx, captureTouchColumnsSQL, schema, name)
	if err != nil {
		return nil, fmt.Errorf("read table columns: %w", err)
	}
	defer rows.Close()
	var cols []touchColumn
	for rows.Next() {
		var c touchColumn
		if err := rows.Scan(&c.Name, &c.Type, &c.NotNull); err != nil {
			return nil, fmt.Errorf("scan table column: %w", err)
		}
		cols = append(cols, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read table columns: %w", err)
	}
	return cols, nil
}

func touchTableIdent(schema, name string) string {
	return pgx.Identifier{schema, name}.Sanitize()
}

func touchTriggerIdent(name string) string {
	return pgx.Identifier{name}.Sanitize()
}

func dropTouchTriggerSQL(trigger, tableIdent string) string {
	return fmt.Sprintf(captureTouchDropSQL, touchTriggerIdent(trigger), tableIdent)
}

// InstallTouch checks that table has the LWW columns and installs the hs_touch
// and hs_lww_nodelete triggers on it. It is idempotent: existing touch
// triggers are dropped and recreated.
func InstallTouch(ctx context.Context, q Querier, table string) error {
	schema, name, err := parseTouchTableName(table)
	if err != nil {
		return fmt.Errorf("capture: touch install: %w", err)
	}
	cols, err := loadTouchColumns(ctx, q, schema, name)
	if err != nil {
		return fmt.Errorf("capture: touch install %s: %w", table, err)
	}
	if len(cols) == 0 {
		return fmt.Errorf("capture: touch install %s: table not found", table)
	}
	if err := checkTouchColumns(table, cols); err != nil {
		return err
	}
	ident := touchTableIdent(schema, name)
	for _, stmt := range []string{
		dropTouchTriggerSQL(touchTriggerName, ident),
		dropTouchTriggerSQL(lwwNoDeleteTriggerName, ident),
		fmt.Sprintf(captureTouchCreateUpsertSQL, touchTriggerIdent(touchTriggerName), ident),
		fmt.Sprintf(captureTouchCreateNodelSQL, touchTriggerIdent(lwwNoDeleteTriggerName), ident),
		fmt.Sprintf(captureTouchEnableAlwaysSQL, ident, touchTriggerIdent(touchTriggerName)),
		fmt.Sprintf(captureTouchEnableAlwaysSQL, ident, touchTriggerIdent(lwwNoDeleteTriggerName)),
	} {
		if _, err := q.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("capture: touch install %s: %w", table, err)
		}
	}
	return nil
}

// RemoveTouch drops the touch triggers from table. It is idempotent.
func RemoveTouch(ctx context.Context, q Querier, table string) error {
	schema, name, err := parseTouchTableName(table)
	if err != nil {
		return fmt.Errorf("capture: touch remove: %w", err)
	}
	ident := touchTableIdent(schema, name)
	for _, trigger := range []string{touchTriggerName, lwwNoDeleteTriggerName} {
		if _, err := q.Exec(ctx, dropTouchTriggerSQL(trigger, ident)); err != nil {
			return fmt.Errorf("capture: touch remove %s: %w", table, err)
		}
	}
	return nil
}

// VerifyTouch reports the touch triggers that are missing or disabled on
// table. An empty result means both hs_touch and hs_lww_nodelete are present
// and enabled.
func VerifyTouch(ctx context.Context, q Querier, table string) ([]TouchDrift, error) {
	schema, name, err := parseTouchTableName(table)
	if err != nil {
		return nil, fmt.Errorf("capture: touch verify: %w", err)
	}
	rows, err := q.Query(ctx, captureTouchTriggersSQL, schema, name)
	if err != nil {
		return nil, fmt.Errorf("capture: touch verify %s: read triggers: %w", table, err)
	}
	defer rows.Close()
	present := make(map[string]string, 2)
	for rows.Next() {
		var name, enabled string
		if err := rows.Scan(&name, &enabled); err != nil {
			return nil, fmt.Errorf("capture: touch verify %s: scan trigger: %w", table, err)
		}
		present[name] = enabled
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("capture: touch verify %s: read triggers: %w", table, err)
	}
	var drifts []TouchDrift
	for _, trigger := range []string{touchTriggerName, lwwNoDeleteTriggerName} {
		enabled, ok := present[trigger]
		if !ok {
			drifts = append(drifts, TouchDrift{
				Trigger: trigger,
				Kind:    "missing_trigger",
				Detail:  trigger,
			})
			continue
		}
		if enabled != "A" {
			drifts = append(drifts, TouchDrift{
				Trigger: trigger,
				Kind:    "trigger_disabled",
				Detail:  fmt.Sprintf("%s (tgenabled=%s)", trigger, enabled),
			})
		}
	}
	return drifts, nil
}
