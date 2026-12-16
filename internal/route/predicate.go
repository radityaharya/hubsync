// Package route builds the hub-side routing predicate and caches the routing
// configuration (hs_route, hs_table, hs_node) from the database.
//
// M2 notes:
//   - The predicate is evaluated by the hub only. Spokes use the outbox
//     default predicate (every row of the channel) and push to "hub".
//   - BuildPredicate appends after the fixed $1..$3 arguments of the outbox
//     content query; $4 is always the target node id.
package route

import (
	"fmt"
	"sort"
	"strings"

	"hubsync/internal/syncconf"
)

// Rule is one enabled hs_route row.
type Rule struct {
	Table, FromGroup, ToGroup, Filter string
	LWW                               bool
}

// BuildPredicate returns the SQL appended to the batch content query
// (outbox appends it after the fixed `WHERE t.channel = $1 AND t.commit_no > $2 AND t.commit_no <= $3`)
// and the number of extra args. It uses $4 for the target node id and renders
// only rules whose ToGroup is targetGroup and whose table is in channelTables.
// No matching rule yields "AND false" and zero args.
func BuildPredicate(rules []Rule, channelTables []string, targetGroup string) (sql string, nargs int, err error) {
	inChannel := make(map[string]struct{}, len(channelTables))
	for _, table := range channelTables {
		inChannel[table] = struct{}{}
	}

	matched := make([]Rule, 0, len(rules))
	for _, r := range rules {
		if r.ToGroup != targetGroup {
			continue
		}
		if _, ok := inChannel[r.Table]; !ok {
			continue
		}
		matched = append(matched, r)
	}
	if len(matched) == 0 {
		return "AND false", 0, nil
	}

	sort.Slice(matched, func(i, j int) bool {
		a, b := matched[i], matched[j]
		if a.Table != b.Table {
			return a.Table < b.Table
		}
		if a.FromGroup != b.FromGroup {
			return a.FromGroup < b.FromGroup
		}
		if a.ToGroup != b.ToGroup {
			return a.ToGroup < b.ToGroup
		}
		if a.Filter != b.Filter {
			return a.Filter < b.Filter
		}
		return !a.LWW && b.LWW
	})

	var b strings.Builder
	b.WriteString("AND o.origin <> $4 AND (")
	for i, r := range matched {
		if i > 0 {
			b.WriteString(" OR ")
		}
		b.WriteString("(o.table_name = ")
		b.WriteString(quoteLiteral(r.Table))
		b.WriteString(" AND og.node_group = ")
		b.WriteString(quoteLiteral(r.FromGroup))
		if strings.TrimSpace(r.Filter) != "" {
			filter, err := substituteTarget(r.Filter)
			if err != nil {
				return "", 0, fmt.Errorf("route: filter for %q %q->%q: %w",
					r.Table, r.FromGroup, r.ToGroup, err)
			}
			b.WriteString(" AND (")
			b.WriteString(filter)
			b.WriteString(")")
		}
		b.WriteString(")")
	}
	b.WriteString(")")
	return b.String(), 1, nil
}

// substituteTarget replaces every :target lexer token with $4. String
// literals and casts are left untouched.
func substituteTarget(expr string) (string, error) {
	toks, err := syncconf.FilterTokens(expr)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	last := 0
	for _, tok := range toks {
		if tok.Kind != "param" {
			continue
		}
		if tok.Val != "target" {
			return "", fmt.Errorf("unsupported filter parameter :%s", tok.Val)
		}
		b.WriteString(expr[last:tok.Start])
		// Keep $4 a token of its own: "AND:target" must not become the
		// identifier "and$4" and "1:target" must not become "1$4".
		if tok.Start > 0 && glues(expr[tok.Start-1]) {
			b.WriteByte(' ')
		}
		b.WriteString("$4")
		last = tok.End
	}
	b.WriteString(expr[last:])
	return b.String(), nil
}

// glues reports whether c, directly before a parameter, would merge with it
// into one token (identifier, number or doubled quote).
func glues(c byte) bool {
	return c == '_' || c == '.' || c == '\'' || c >= 0x80 ||
		(c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// quoteLiteral renders s as a PostgreSQL string literal with quote doubling.
func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
