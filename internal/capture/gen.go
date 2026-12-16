// Package capture builds the SQL that installs and removes Hubsync capture
// triggers on application tables. It is pure: it never touches a database and
// does not import pgx. Callers execute the generated statements themselves.
package capture

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"
)

var (
	// ErrInvalidMode is returned when Table.Mode is not "row" or "statement".
	ErrInvalidMode = errors.New(`capture: mode must be "row" or "statement"`)
	// ErrNoPrimaryKey is returned when Table.PKCols is empty.
	ErrNoPrimaryKey = errors.New("capture: table must have at least one primary key column")
	// ErrEmptyName is returned when the schema, table or a primary key column
	// name is empty.
	ErrEmptyName = errors.New("capture: schema, table and primary key column names must be non-empty")
	// ErrInvalidChannel is returned when Table.Channel does not match
	// ^[a-z][a-z0-9_]{0,30}$.
	ErrInvalidChannel = errors.New("capture: channel must match ^[a-z][a-z0-9_]{0,30}$")
	// ErrAmbiguousName is returned when the schema or table name contains a
	// dot or a double quote. The canonical stored spelling is the unquoted
	// <schema>.<relname> (see CanonicalName), which is ambiguous for such names.
	ErrAmbiguousName = errors.New("capture: schema and table names must not contain '.' or '\"'")
)

var channelPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)

const maxIdentBytes = 63

// Table describes one synced application table.
type Table struct {
	Schema  string
	Name    string
	Channel string
	PKCols  []string // ordered primary key columns
	Mode    string   // "row" | "statement"
	// JSONCompare forces the statement-mode UPDATE change filter to use
	// to_jsonb(n) IS DISTINCT FROM to_jsonb(o) instead of the row comparison
	// n IS DISTINCT FROM o. The installer sets it when any column's type lacks
	// a safe default btree equality operator (for example json, xml or point),
	// or when its equality operator does not agree with the JSONB comparison.
	// The zero value uses the row comparison.
	JSONCompare bool
}

// Script is the SQL for installing capture on one table.
type Script struct {
	// Functions holds CREATE OR REPLACE FUNCTION statements. It is empty in
	// row mode and has ins, upd, del in that order in statement mode.
	Functions []string
	// Triggers holds DROP TRIGGER IF EXISTS and CREATE TRIGGER statements for
	// the capture triggers, with every drop before every create.
	Triggers []string
	// NoTruncate installs the hs_no_truncate trigger on the table in both
	// modes. It contains the idempotent DROP followed by the CREATE.
	NoTruncate string
}

// CanonicalName returns the one spelling used wherever Hubsync stores or
// compares a table name (hs_table.table_name, hs_outbox.table_name, wire rows,
// hs_stage, sync.yaml keys, routes): the catalog schema name and relation name
// joined by a dot, with no quoting. Quoting is applied only when SQL text is
// built. It is the same text hs_capture_row writes
// (TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME).
func CanonicalName(schema, name string) string {
	return schema + "." + name
}

// FunctionName returns the generated statement-mode function name for suffix,
// hs_cap_<table>_<suffix> for tables in schema public and
// hs_cap_<schema>.<table>_<suffix> for every other schema, so same-named tables
// in different schemas never share (and overwrite) each other's functions. A
// dot cannot occur in a schema or table name (validate rejects it), so the two
// forms never collide. If the name exceeds PostgreSQL's 63-byte identifier
// limit it is truncated and suffixed with a deterministic SHA-256 hash.
func FunctionName(t Table, suffix string) string {
	base := "hs_cap_" + t.Name + "_" + suffix
	if t.Schema != "public" {
		base = "hs_cap_" + t.Schema + "." + t.Name + "_" + suffix
	}
	if len(base) <= maxIdentBytes {
		return base
	}
	sum := sha256.Sum256([]byte(base))
	hash := hex.EncodeToString(sum[:8]) // 16 hex characters
	keep := maxIdentBytes - len(hash) - 1
	cut := keep
	// Do not split a multi-byte rune when truncating.
	for cut > 0 && !utf8.RuneStart(base[cut]) {
		cut--
	}
	return base[:cut] + "_" + hash
}

// Install validates t and generates the SQL that installs capture on it.
func Install(t Table) (Script, error) {
	if err := validate(t); err != nil {
		return Script{}, err
	}

	var s Script
	if t.Mode == "statement" {
		s.Functions = []string{
			statementInsertFunction(t),
			statementUpdateFunction(t),
			statementDeleteFunction(t),
		}
		// All drops before all creates so reinstalling is safe and idempotent.
		for _, name := range []string{"hs_cap_ins", "hs_cap_upd", "hs_cap_del"} {
			s.Triggers = append(s.Triggers, dropTriggerSQL(name, t))
		}
		s.Triggers = append(s.Triggers,
			createStatementTrigger(t, "hs_cap_ins", "INSERT", "NEW TABLE AS new_rows", "ins"),
			createStatementTrigger(t, "hs_cap_upd", "UPDATE", "OLD TABLE AS old_rows NEW TABLE AS new_rows", "upd"),
			createStatementTrigger(t, "hs_cap_del", "DELETE", "OLD TABLE AS old_rows", "del"),
		)
	} else {
		s.Triggers = []string{
			dropTriggerSQL("hs_cap_row", t),
			createRowTrigger(t),
		}
	}
	s.NoTruncate = noTruncateSQL(t)
	return s, nil
}

// Remove returns idempotent statements that drop the capture triggers and, in
// statement mode, the generated functions for t. Triggers are dropped before
// functions because functions cannot be dropped while a trigger depends on them.
func Remove(t Table) []string {
	var out []string
	if t.Mode == "statement" {
		for _, name := range []string{"hs_cap_ins", "hs_cap_upd", "hs_cap_del"} {
			out = append(out, dropTriggerSQL(name, t))
		}
	} else {
		out = append(out, dropTriggerSQL("hs_cap_row", t))
	}
	out = append(out, dropTriggerSQL("hs_no_truncate", t))
	if t.Mode == "statement" {
		for _, suffix := range []string{"ins", "upd", "del"} {
			out = append(out, fmt.Sprintf("DROP FUNCTION IF EXISTS %s();", quoteIdent(FunctionName(t, suffix))))
		}
	}
	return out
}

// ExpectedTriggerNames returns the trigger names capture verify looks for on t,
// sorted lexicographically.
func ExpectedTriggerNames(t Table) []string {
	var names []string
	switch t.Mode {
	case "row":
		names = []string{"hs_cap_row", "hs_no_truncate"}
	case "statement":
		names = []string{"hs_cap_ins", "hs_cap_upd", "hs_cap_del", "hs_no_truncate"}
	default:
		return nil
	}
	sort.Strings(names)
	return names
}

func validate(t Table) error {
	switch t.Mode {
	case "row", "statement":
	default:
		return fmt.Errorf("%w: got %q", ErrInvalidMode, t.Mode)
	}
	if t.Schema == "" || t.Name == "" {
		return fmt.Errorf("%w: schema=%q table=%q", ErrEmptyName, t.Schema, t.Name)
	}
	if strings.ContainsAny(t.Schema+t.Name, `."`) {
		return fmt.Errorf("%w: table %q (schema=%q, name=%q)", ErrAmbiguousName, CanonicalName(t.Schema, t.Name), t.Schema, t.Name)
	}
	if len(t.PKCols) == 0 {
		return ErrNoPrimaryKey
	}
	for _, col := range t.PKCols {
		if col == "" {
			return fmt.Errorf("%w: primary key column is empty", ErrEmptyName)
		}
	}
	if !channelPattern.MatchString(t.Channel) {
		return fmt.Errorf("%w: got %q", ErrInvalidChannel, t.Channel)
	}
	return nil
}

// quoteIdent renders s as a quoted SQL identifier, like pgx.Identifier.Sanitize:
// always double-quoted, with embedded double quotes doubled.
func quoteIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// qualifiedTable returns the quoted, schema-qualified table name used in DDL.
func qualifiedTable(t Table) string {
	return quoteIdent(t.Schema) + "." + quoteIdent(t.Name)
}

// canonicalTableName returns the unquoted schema.table text stored in the
// outbox table_name column.
func canonicalTableName(t Table) string {
	return CanonicalName(t.Schema, t.Name)
}

// sqlLiteral renders s as a single-quoted SQL string literal.
func sqlLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// pkObjectExpr builds jsonb_build_object('col', alias."col", ...) for the key.
func pkObjectExpr(alias string, cols []string) string {
	parts := make([]string, 0, len(cols)*2)
	for _, col := range cols {
		parts = append(parts, sqlLiteral(col), alias+"."+quoteIdent(col))
	}
	return "jsonb_build_object(" + strings.Join(parts, ", ") + ")"
}

// pkTuple builds (alias."c1", alias."c2", ...) for row comparisons.
func pkTuple(alias string, cols []string) string {
	parts := make([]string, len(cols))
	for i, col := range cols {
		parts[i] = alias + "." + quoteIdent(col)
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

func dropTriggerSQL(name string, t Table) string {
	return fmt.Sprintf("DROP TRIGGER IF EXISTS %s ON %s;", quoteIdent(name), qualifiedTable(t))
}

func createRowTrigger(t Table) string {
	args := []string{sqlLiteral(t.Channel)}
	for _, col := range t.PKCols {
		args = append(args, sqlLiteral(col))
	}
	return fmt.Sprintf("CREATE TRIGGER %s AFTER INSERT OR UPDATE OR DELETE ON %s\n  FOR EACH ROW EXECUTE FUNCTION hs_capture_row(%s);",
		quoteIdent("hs_cap_row"), qualifiedTable(t), strings.Join(args, ", "))
}

func createStatementTrigger(t Table, name, event, referencing, suffix string) string {
	return fmt.Sprintf("CREATE TRIGGER %s AFTER %s ON %s\n  REFERENCING %s\n  FOR EACH STATEMENT EXECUTE FUNCTION %s();",
		quoteIdent(name), event, qualifiedTable(t), referencing, quoteIdent(FunctionName(t, suffix)))
}

func noTruncateSQL(t Table) string {
	return dropTriggerSQL("hs_no_truncate", t) + "\n" +
		fmt.Sprintf("CREATE TRIGGER %s BEFORE TRUNCATE ON %s\n  FOR EACH STATEMENT EXECUTE FUNCTION hs_block_truncate();",
			quoteIdent("hs_no_truncate"), qualifiedTable(t))
}

func statementInsertFunction(t Table) string {
	tableLit := sqlLiteral(canonicalTableName(t))
	channelLit := sqlLiteral(t.Channel)
	return fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql SET jit = off AS $$
DECLARE cnt bigint;
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') = 'on' THEN RETURN NULL; END IF;
  INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
  SELECT %s, current_setting('hubsync.node_id'), %s, 'I',
         %s,
         to_jsonb(n)
  FROM new_rows n;
  GET DIAGNOSTICS cnt = ROW_COUNT;
  IF cnt > 0 THEN PERFORM hs_register(%s, cnt); END IF;
  RETURN NULL;
END $$;`,
		quoteIdent(FunctionName(t, "ins")),
		channelLit, tableLit, pkObjectExpr("n", t.PKCols), channelLit)
}

func statementUpdateFunction(t Table) string {
	tableLit := sqlLiteral(canonicalTableName(t))
	channelLit := sqlLiteral(t.Channel)
	newPK := pkTuple("n", t.PKCols)
	oldPK := pkTuple("o", t.PKCols)
	errMsg := sqlLiteral("hubsync: primary key of " + canonicalTableName(t) + " cannot change in statement mode")
	filter := "n IS DISTINCT FROM o"
	if t.JSONCompare {
		filter = "to_jsonb(n) IS DISTINCT FROM to_jsonb(o)"
	}
	return fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql SET jit = off AS $$
DECLARE cnt bigint;
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') = 'on' THEN RETURN NULL; END IF;
  IF EXISTS (SELECT 1 FROM old_rows o WHERE NOT EXISTS (
               SELECT 1 FROM new_rows n
               WHERE %s = %s)) THEN
    RAISE EXCEPTION %s;
  END IF;
  INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
  SELECT %s, current_setting('hubsync.node_id'), %s, 'U',
         %s,
         to_jsonb(n)
  FROM new_rows n
  JOIN old_rows o ON %s = %s
  WHERE %s;
  GET DIAGNOSTICS cnt = ROW_COUNT;
  IF cnt > 0 THEN PERFORM hs_register(%s, cnt); END IF;
  RETURN NULL;
END $$;`,
		quoteIdent(FunctionName(t, "upd")),
		newPK, oldPK, errMsg,
		channelLit, tableLit, pkObjectExpr("n", t.PKCols),
		oldPK, newPK, filter, channelLit)
}

func statementDeleteFunction(t Table) string {
	tableLit := sqlLiteral(canonicalTableName(t))
	channelLit := sqlLiteral(t.Channel)
	return fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql SET jit = off AS $$
DECLARE cnt bigint;
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') = 'on' THEN RETURN NULL; END IF;
  INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
  SELECT %s, current_setting('hubsync.node_id'), %s, 'D',
         %s,
         to_jsonb(o)
  FROM old_rows o;
  GET DIAGNOSTICS cnt = ROW_COUNT;
  IF cnt > 0 THEN PERFORM hs_register(%s, cnt); END IF;
  RETURN NULL;
END $$;`,
		quoteIdent(FunctionName(t, "del")),
		channelLit, tableLit, pkObjectExpr("o", t.PKCols), channelLit)
}
