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
	// Triggers holds DROP TRIGGER IF EXISTS, CREATE TRIGGER and
	// ALTER TABLE ... ENABLE ALWAYS TRIGGER statements for the capture
	// triggers, with every drop before every create.
	Triggers []string
	// NoTruncate installs the hs_no_truncate trigger on the table in both
	// modes. It contains the idempotent DROP, the CREATE and ENABLE ALWAYS.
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
	}
	// Drop both modes' capture triggers before creating the current mode's
	// triggers. A table can change capture_mode without being removed from
	// hs_table; leaving the old mode's triggers installed would capture every
	// write twice, make verify report mode_mismatch, and keep the
	// statement-mode primary-key guard alive after a switch back to row mode.
	for _, name := range []string{"hs_cap_row", "hs_cap_ins", "hs_cap_upd", "hs_cap_del"} {
		s.Triggers = append(s.Triggers, dropTriggerSQL(name, t))
	}
	if t.Mode == "statement" {
		s.Triggers = append(s.Triggers,
			createStatementTrigger(t, "hs_cap_ins", "INSERT", "NEW TABLE AS new_rows", "ins"),
			createStatementTrigger(t, "hs_cap_upd", "UPDATE", "OLD TABLE AS old_rows NEW TABLE AS new_rows", "upd"),
			createStatementTrigger(t, "hs_cap_del", "DELETE", "OLD TABLE AS old_rows", "del"),
		)
		for _, name := range []string{"hs_cap_ins", "hs_cap_upd", "hs_cap_del"} {
			s.Triggers = append(s.Triggers, enableAlwaysSQL(name, t))
		}
	} else {
		s.Triggers = append(s.Triggers,
			createRowTrigger(t),
			enableAlwaysSQL("hs_cap_row", t),
		)
	}
	s.NoTruncate = noTruncateSQL(t)
	return s, nil
}

// Remove returns idempotent statements that drop the capture triggers and, in
// statement mode, the generated functions for t. Triggers are dropped before
// functions because functions cannot be dropped while a trigger depends on them.
// For an unregistered table whose mode is unknown, callers pair Remove with
// RemoveFunctions.
func Remove(t Table) []string {
	var out []string
	// Drop every capture trigger name, not just the current mode's, so removal
	// also cleans up a trigger left behind by an interrupted mode change.
	for _, name := range []string{"hs_cap_row", "hs_cap_ins", "hs_cap_upd", "hs_cap_del"} {
		out = append(out, dropTriggerSQL(name, t))
	}
	out = append(out, dropTriggerSQL("hs_no_truncate", t))
	if t.Mode == "statement" {
		out = append(out, RemoveFunctions(t)...)
	}
	return out
}

// RemoveFunctions returns idempotent statements that drop the generated
// statement-mode functions for t, independent of t.Mode. It lets orphan
// cleanup remove functions without an hs_table row to tell the mode.
func RemoveFunctions(t Table) []string {
	var out []string
	for _, suffix := range []string{"ins", "upd", "del"} {
		out = append(out, fmt.Sprintf("DROP FUNCTION IF EXISTS public.%s();", quoteIdent(FunctionName(t, suffix))))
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

// enableAlwaysSQL makes a trigger fire also when session_replication_role is
// replica or local, so pg_restore and ETL tools cannot silence capture. The
// trigger functions still honour hubsync.applying='on' for the applier.
func enableAlwaysSQL(name string, t Table) string {
	return fmt.Sprintf("ALTER TABLE %s ENABLE ALWAYS TRIGGER %s;", qualifiedTable(t), quoteIdent(name))
}

func createRowTrigger(t Table) string {
	args := []string{sqlLiteral(t.Channel)}
	for _, col := range t.PKCols {
		args = append(args, sqlLiteral(col))
	}
	return fmt.Sprintf("CREATE TRIGGER %s AFTER INSERT OR UPDATE OR DELETE ON %s\n  FOR EACH ROW EXECUTE FUNCTION public.hs_capture_row(%s);",
		quoteIdent("hs_cap_row"), qualifiedTable(t), strings.Join(args, ", "))
}

func createStatementTrigger(t Table, name, event, referencing, suffix string) string {
	return fmt.Sprintf("CREATE TRIGGER %s AFTER %s ON %s\n  REFERENCING %s\n  FOR EACH STATEMENT EXECUTE FUNCTION public.%s();",
		quoteIdent(name), event, qualifiedTable(t), referencing, quoteIdent(FunctionName(t, suffix)))
}

func noTruncateSQL(t Table) string {
	return dropTriggerSQL("hs_no_truncate", t) + "\n" +
		fmt.Sprintf("CREATE TRIGGER %s BEFORE TRUNCATE ON %s\n  FOR EACH STATEMENT EXECUTE FUNCTION public.hs_block_truncate();",
			quoteIdent("hs_no_truncate"), qualifiedTable(t)) + "\n" +
		enableAlwaysSQL("hs_no_truncate", t)
}

// Every identifier the generated statement-mode SQL introduces (transition
// table aliases, CTE names, PL/pgSQL variables) starts with hsPrefix, and every
// column reference is qualified with one of those aliases, so no user column
// name (n, o, row, op, pk, tg_op, cnt, or hs__n itself) can capture or shadow
// them. Whole rows are written alias.*, which PostgreSQL never resolves to a
// column of that name.
const (
	hsPrefix = "hs__"
	aliasNew = hsPrefix + "n"
	aliasOld = hsPrefix + "o"
	aliasJ   = hsPrefix + "j"
	cteSrc   = hsPrefix + "src"
	cteIns   = hsPrefix + "ins"
	varCnt   = hsPrefix + "cnt"
	varMax   = hsPrefix + "max"
	varBytes = hsPrefix + "bytes"
)

// rowLimitBytes is what hs_capture_row measures (pg_column_size of the row as
// jsonb) and its limit.
const rowLimitBytes = 1048576

// GeneratorAliases lists every identifier the generated statement-mode SQL
// introduces. Tests build a table whose columns are all of them.
func GeneratorAliases() []string {
	return []string{aliasNew, aliasOld, aliasJ, cteSrc, cteIns, varCnt, varMax, varBytes,
		hsPrefix + "pk", hsPrefix + "row", hsPrefix + "j0", hsPrefix + "m", hsPrefix + "sz",
		"new_rows", "old_rows"}
}

// fxExpr is true when the table has a column whose to_jsonb form is lossy (see
// migration 00007). It is a scalar subquery so PostgreSQL evaluates it once.
func fxExpr(t Table) string {
	return "(SELECT public.hs_fx_has(" + sqlLiteral(qualifiedTable(t)) + "::regclass))"
}

// rowJSON is the lateral that computes the row payload once per row: j0 is
// to_jsonb(alias.*), m the fidelity marker (NULL when the table has no such
// column or the row round-trips).
func rowJSON(t Table, alias, lat string) string {
	return fmt.Sprintf("LATERAL (SELECT to_jsonb(%[1]s.*) AS %[3]sj0, CASE WHEN %[2]s THEN public.hs_fx_marker(%[1]s.*::%[5]s, to_jsonb(%[1]s.*)) END AS %[3]sm) %[4]s",
		alias, fxExpr(t), hsPrefix, lat, qualifiedTable(t))
}

// payload is the final row_data: j0 with the marker's inline replacements
// merged into their columns, and only the scalar jsonb columns under the
// marker key (the same shape hs_fx_merge gives row mode).
func payload(lat string) string {
	return fmt.Sprintf("CASE WHEN %[1]s.%[2]sm IS NULL THEN %[1]s.%[2]sj0 ELSE %[1]s.%[2]sj0 || (%[1]s.%[2]sm -> 'i') || CASE WHEN %[1]s.%[2]sm -> 's' = '{}'::jsonb THEN '{}'::jsonb ELSE jsonb_build_object(public.hs_fx_key(), %[1]s.%[2]sm -> 's') END END", lat, hsPrefix)
}

func oversizeCheck(t Table) string {
	return fmt.Sprintf("  IF %s > %d THEN\n    RAISE EXCEPTION 'hubsync: row in %% exceeds 1 MiB', %s;\n  END IF;\n",
		varMax, rowLimitBytes, sqlLiteral(canonicalTableName(t)))
}

func statementInsertFunction(t Table) string {
	tableLit := sqlLiteral(canonicalTableName(t))
	channelLit := sqlLiteral(t.Channel)
	return fmt.Sprintf(`CREATE OR REPLACE FUNCTION public.%[1]s() RETURNS trigger LANGUAGE plpgsql SET jit = off SET standard_conforming_strings = on SET search_path = pg_catalog, public, pg_temp AS $$
DECLARE %[8]s bigint; %[9]s bigint; %[15]s bigint;
BEGIN
  IF public.hs_applying() THEN RETURN NULL; END IF;
  WITH %[10]s AS MATERIALIZED (
    SELECT %[5]s AS %[7]spk, %[6]s AS %[7]srow, pg_column_size(%[4]s.%[7]sj0) AS %[7]ssz
    FROM new_rows %[2]s, %[3]s
  ), %[11]s AS (
    INSERT INTO public.hs_outbox (channel, origin, table_name, op, pk, row_data)
    SELECT %[12]s, current_setting('hubsync.node_id'), %[13]s, 'I', %[10]s.%[7]spk, %[10]s.%[7]srow
    FROM %[10]s
    RETURNING 1
  )
  SELECT (SELECT count(*) FROM %[11]s), (SELECT max(%[10]s.%[7]ssz) FROM %[10]s),
         (SELECT coalesce(sum(%[10]s.%[7]ssz), 0) FROM %[10]s)
    INTO %[8]s, %[9]s, %[15]s;
%[14]s  IF %[8]s > 0 THEN PERFORM public.hs_register(%[12]s, %[8]s, %[15]s); END IF;
  RETURN NULL;
END $$;`,
		quoteIdent(FunctionName(t, "ins")), aliasNew, rowJSON(t, aliasNew, aliasJ), aliasJ,
		pkObjectExpr(aliasNew, t.PKCols), payload(aliasJ), hsPrefix, varCnt, varMax, cteSrc, cteIns,
		channelLit, tableLit, oversizeCheck(t), varBytes)
}

func statementUpdateFunction(t Table) string {
	tableLit := sqlLiteral(canonicalTableName(t))
	channelLit := sqlLiteral(t.Channel)
	newPK := pkTuple(aliasNew, t.PKCols)
	oldPK := pkTuple(aliasOld, t.PKCols)
	errMsg := sqlLiteral("hubsync: primary key of " + canonicalTableName(t) + " cannot change in statement mode")
	filter := fmt.Sprintf("ROW(%s.*) IS DISTINCT FROM ROW(%s.*)", aliasNew, aliasOld)
	if t.JSONCompare {
		filter = fmt.Sprintf("%s.%sj0 IS DISTINCT FROM to_jsonb(%s.*)", aliasJ, hsPrefix, aliasOld)
	}
	// A change that only the marker can see (0 to -0, jsonb null to SQL NULL, an
	// XML declaration added) is still a change.
	filter = fmt.Sprintf("(%s OR %s.%sm IS DISTINCT FROM (CASE WHEN %s THEN public.hs_fx_marker(%s.*::%s, to_jsonb(%s.*)) END))",
		filter, aliasJ, hsPrefix, fxExpr(t), aliasOld, qualifiedTable(t), aliasOld)
	return fmt.Sprintf(`CREATE OR REPLACE FUNCTION public.%[1]s() RETURNS trigger LANGUAGE plpgsql SET jit = off SET standard_conforming_strings = on SET search_path = pg_catalog, public, pg_temp AS $$
DECLARE %[8]s bigint; %[9]s bigint; %[20]s bigint;
BEGIN
  IF public.hs_applying() THEN RETURN NULL; END IF;
  IF EXISTS (SELECT 1 FROM old_rows %[15]s WHERE NOT EXISTS (
               SELECT 1 FROM new_rows %[2]s
               WHERE %[16]s = %[17]s)) THEN
    RAISE EXCEPTION %[18]s;
  END IF;
  WITH %[10]s AS MATERIALIZED (
    SELECT %[5]s AS %[7]spk, %[6]s AS %[7]srow, pg_column_size(%[4]s.%[7]sj0) AS %[7]ssz
    FROM new_rows %[2]s
    JOIN old_rows %[15]s ON %[17]s = %[16]s,
    %[3]s
    WHERE %[19]s
  ), %[11]s AS (
    INSERT INTO public.hs_outbox (channel, origin, table_name, op, pk, row_data)
    SELECT %[12]s, current_setting('hubsync.node_id'), %[13]s, 'U', %[10]s.%[7]spk, %[10]s.%[7]srow
    FROM %[10]s
    RETURNING 1
  )
  SELECT (SELECT count(*) FROM %[11]s), (SELECT max(%[10]s.%[7]ssz) FROM %[10]s),
         (SELECT coalesce(sum(%[10]s.%[7]ssz), 0) FROM %[10]s)
    INTO %[8]s, %[9]s, %[20]s;
%[14]s  IF %[8]s > 0 THEN PERFORM public.hs_register(%[12]s, %[8]s, %[20]s); END IF;
  RETURN NULL;
END $$;`,
		quoteIdent(FunctionName(t, "upd")), aliasNew, rowJSON(t, aliasNew, aliasJ), aliasJ,
		pkObjectExpr(aliasNew, t.PKCols), payload(aliasJ), hsPrefix, varCnt, varMax, cteSrc, cteIns,
		channelLit, tableLit, oversizeCheck(t), aliasOld, newPK, oldPK, errMsg, filter, varBytes)
}

func statementDeleteFunction(t Table) string {
	tableLit := sqlLiteral(canonicalTableName(t))
	channelLit := sqlLiteral(t.Channel)
	return fmt.Sprintf(`CREATE OR REPLACE FUNCTION public.%[1]s() RETURNS trigger LANGUAGE plpgsql SET jit = off SET standard_conforming_strings = on SET search_path = pg_catalog, public, pg_temp AS $$
DECLARE %[8]s bigint; %[9]s bigint; %[15]s bigint;
BEGIN
  IF public.hs_applying() THEN RETURN NULL; END IF;
  WITH %[10]s AS MATERIALIZED (
    SELECT %[5]s AS %[7]spk, %[6]s AS %[7]srow, pg_column_size(%[4]s.%[7]sj0) AS %[7]ssz
    FROM old_rows %[2]s, %[3]s
  ), %[11]s AS (
    INSERT INTO public.hs_outbox (channel, origin, table_name, op, pk, row_data)
    SELECT %[12]s, current_setting('hubsync.node_id'), %[13]s, 'D', %[10]s.%[7]spk, %[10]s.%[7]srow
    FROM %[10]s
    RETURNING 1
  )
  SELECT (SELECT count(*) FROM %[11]s), (SELECT max(%[10]s.%[7]ssz) FROM %[10]s),
         (SELECT coalesce(sum(%[10]s.%[7]ssz), 0) FROM %[10]s)
    INTO %[8]s, %[9]s, %[15]s;
%[14]s  IF %[8]s > 0 THEN PERFORM public.hs_register(%[12]s, %[8]s, %[15]s); END IF;
  RETURN NULL;
END $$;`,
		quoteIdent(FunctionName(t, "del")), aliasOld, rowJSON(t, aliasOld, aliasJ), aliasJ,
		pkObjectExpr(aliasOld, t.PKCols), payload(aliasJ), hsPrefix, varCnt, varMax, cteSrc, cteIns,
		channelLit, tableLit, oversizeCheck(t), varBytes)
}
