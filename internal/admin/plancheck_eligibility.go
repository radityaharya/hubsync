package admin

import (
	"context"
	"fmt"
	"sort"
	"strings"

	sqlfs "hubsync/sql"
)

var adminPlancheckEligibilitySQL = sqlfs.Must("admin_plancheck_eligibility.sql")

// eligibilityRow is what the catalog says about one table, as far as the D-035
// warnings are concerned.
type eligibilityRow struct {
	Key         string   // schema.relname
	Kind        string   // pg_class.relkind
	Persistence string   // pg_class.relpersistence: p | u | t
	IsPartition bool     // pg_class.relispartition
	HasChildren bool     // ordinary table with inheritance children
	Parents     []string // inheritance parents, schema qualified
	PKCols      []string // primary key columns in key order
	PKTypes     []string // declared type of each key column (format_type)
	PKBase      []string // pg_catalog type name behind any domains, "" otherwise
}

// nonCanonicalPKBase lists the base types whose text form is not the same on
// every node. json cannot be indexed by PostgreSQL, so it never reaches a real
// primary key; it stays here because the rule is about the type.
var nonCanonicalPKBase = map[string]bool{
	"timestamptz": true,
	"timestamp":   true,
	"float4":      true,
	"float8":      true,
	"json":        true,
	"money":       true,
}

// eligibilityProblems returns the D-035 warnings for one table. Partitioned
// parents and partitions get none: admin plan and capture install already
// reject them.
func eligibilityProblems(r eligibilityRow) []Problem {
	if r.Kind != "r" || r.IsPartition {
		return nil
	}
	var out []Problem
	warn := func(code, msg string) {
		out = append(out, Problem{Severity: SeverityWarning, Code: code, Table: r.Key, Message: msg})
	}
	if r.Persistence == "u" {
		warn("table_unlogged", "UNLOGGED table: crash recovery empties it on that node while its hs_outbox rows survive; "+
			"fix: ALTER TABLE "+r.Key+" SET LOGGED")
	}
	if len(r.Parents) > 0 {
		warn("table_inheritance_child", "inherits from "+strings.Join(r.Parents, ", ")+
			": a capture trigger on the parent does not fire for this table's rows and keys are not unique across the family; "+
			"fix: register and capture this table on its own, or stop using inheritance")
	}
	if r.HasChildren {
		warn("table_inheritance_parent", "has inheritance children: this table's capture trigger does not fire for rows stored in a child, "+
			"also when the statement names this table; fix: register and capture every child as its own table, or stop using inheritance")
	}
	var bad []string
	for i, col := range r.PKCols {
		if i < len(r.PKBase) && nonCanonicalPKBase[r.PKBase[i]] {
			typ := ""
			if i < len(r.PKTypes) {
				typ = r.PKTypes[i]
			}
			bad = append(bad, fmt.Sprintf("%s (%s)", col, typ))
		}
	}
	if len(bad) > 0 {
		warn("pk_type_not_canonical", "primary-key column "+strings.Join(bad, ", ")+
			" has a text form that differs between nodes (timestamps carry the session time zone offset, floats follow extra_float_digits, money follows lc_monetary), so the same key can be spelled two ways; "+
			"fix: key on integer, uuid, text or numeric, or add a surrogate key")
	}
	return out
}

// IsEligibilityWarning reports whether p is one of the D-035 table eligibility
// warnings that admin.Plan carries in PlanResult.Problems. Callers that print
// those warnings on a separate channel (admin plan prints them to stderr) use
// this to avoid printing them twice.
func IsEligibilityWarning(p Problem) bool {
	if p.Severity != SeverityWarning {
		return false
	}
	switch p.Code {
	case "table_unlogged", "table_inheritance_child", "table_inheritance_parent", "pk_type_not_canonical":
		return true
	}
	return false
}

// CheckEligibility returns the D-035 warnings for tables (spelled schema.table,
// or table for schema public): UNLOGGED tables, inheritance parents and
// children, and primary-key columns whose type has no canonical text form. It
// never returns errors for a table that is wrong, missing or has no key; those
// are CheckDesired's job. Each table yields each warning at most once. The
// result is sorted by table, then code.
func CheckEligibility(ctx context.Context, q pgxQuerier, tables []string) ([]Problem, error) {
	if len(tables) == 0 {
		return nil, nil
	}
	schemas := make([]string, 0, len(tables))
	names := make([]string, 0, len(tables))
	seen := make(map[string]bool, len(tables))
	for _, raw := range tables {
		schema, name, err := parseTableName(raw)
		if err != nil {
			return nil, fmt.Errorf("eligibility: table %q: %w", raw, err)
		}
		key := qualifiedKey(schema, name)
		if seen[key] {
			continue
		}
		seen[key] = true
		schemas = append(schemas, schema)
		names = append(names, name)
	}
	rows, err := q.Query(ctx, adminPlancheckEligibilitySQL, schemas, names)
	if err != nil {
		return nil, fmt.Errorf("read table eligibility catalog: %w", err)
	}
	defer rows.Close()
	var out []Problem
	for rows.Next() {
		var r eligibilityRow
		if err := rows.Scan(&r.Key, &r.Kind, &r.Persistence, &r.IsPartition, &r.HasChildren,
			&r.Parents, &r.PKCols, &r.PKTypes, &r.PKBase); err != nil {
			return nil, fmt.Errorf("scan table eligibility catalog: %w", err)
		}
		out = append(out, eligibilityProblems(r)...)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read table eligibility catalog: %w", err)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Table != out[j].Table {
			return out[i].Table < out[j].Table
		}
		return out[i].Code < out[j].Code
	})
	return out, nil
}
