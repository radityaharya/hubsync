// Value fidelity for applied rows (D-037 item 3, migration 00007).
//
// Capture writes to_jsonb(row) as row_data. For values to_jsonb cannot
// represent, it replaces or annotates them:
//   - float -0, an xml declaration, a jsonb[] element and similar are replaced
//     inline by their exact text as a JSON string, which
//     jsonb_populate_record feeds to the column's input function;
//   - a scalar jsonb column holding the JSON null literal has no such inline
//     form (a JSON string would become a jsonb string), so capture lists those
//     columns under one extra top-level key (hs_fx_key(), fidelityKey),
//     {"<column>": "null"}.
//
// On apply the marker key must not be treated as an unknown column or as a
// column of its own. sql/apply_columns.sql reports it as a non-writable
// pseudo-column, sql/apply_keysets.sql removes it from the key set, and every
// generated upsert passes each column through hs_fx_col(), which returns the
// marker's jsonb value for a marked scalar jsonb column and the populated
// value otherwise. This works on the fast and sequential paths and for LWW
// tables without a post-upsert pass.
package apply

import (
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

// fidelityKey is the marker key written by migration 00007's hs_fx_key().
const fidelityKey = "hubsync.row_text.v1.____________________________________________________"

// fidelityColExpr renders the SELECT expression for one upsert column: the
// column's populated value, or its marker value when the row carries a marker
// that names this column.
func fidelityColExpr(alias, col, rowData string) string {
	q := pgx.Identifier{col}.Sanitize()
	val := alias + "." + q
	return fmt.Sprintf("CASE WHEN %s ? %s THEN hs_fx_col(%s, %s, %s) ELSE %s END",
		rowData, fidelityStringLiteral(fidelityKey), val, rowData, fidelityStringLiteral(col), val)
}

// PKColExpr renders a primary-key column decoded from pkExpr, the jsonb
// object capture builds with jsonb_build_object. jsonb_populate_record turns
// a JSON null into SQL NULL, but primary-key columns are NOT NULL: a JSON null
// in pk for a jsonb key column is the JSON null literal. hs_fx_col rebuilds
// that literal when the decoded value's type is jsonb; other column types (and
// non-null keys) keep the populated value. hs_fx_col is called only for the
// JSON-null case so ordinary keys avoid the PL/pgSQL function per key column.
func PKColExpr(alias, col, pkExpr string) string {
	val := alias + "." + pgx.Identifier{col}.Sanitize()
	lit := fidelityStringLiteral(col)
	return fmt.Sprintf(
		"CASE WHEN jsonb_typeof((%s) -> %s) = 'null' THEN hs_fx_col(%s, jsonb_build_object(hs_fx_key(), jsonb_build_object(%s, 'null')), %s) ELSE %s END",
		pkExpr, lit, val, lit, lit, val)
}

// FidelityColExpr is fidelityColExpr for callers outside the package that
// write row_data through their own upsert (admin conflicts accept), so scalar
// jsonb nulls and inline replacements survive exactly as on the apply path.
func FidelityColExpr(alias, col, rowData string) string {
	return fidelityColExpr(alias, col, rowData)
}

// fidelityLWWColExpr is fidelityColExpr for buildLWWUpsertSQL, whose row_data
// expression is l.row_data on the fast path and $1::jsonb on the sequential
// path.
func fidelityLWWColExpr(col string, fast bool) string {
	if fast {
		return fidelityColExpr("r", col, "l.row_data")
	}
	return fidelityColExpr("r", col, "$1::jsonb")
}

func fidelityStringLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
