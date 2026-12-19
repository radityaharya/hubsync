package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"hubsync/internal/route"
	"hubsync/internal/syncconf"
	sqlfs "hubsync/sql"
)

var (
	adminPlanExplainColumnsSQL     = sqlfs.Must("admin_planexplain_columns.sql")
	adminPlanExplainStatsSQL       = sqlfs.Must("admin_planexplain_stats.sql")
	adminPlanExplainIndexesSQL     = sqlfs.Must("admin_planexplain_indexes.sql")
	adminPlanExplainTimeoutSQL     = sqlfs.Must("admin_planexplain_timeout.sql")
	adminPlanExplainReadOnlySQL    = sqlfs.Must("admin_planexplain_readonly.sql")
	adminPlanExplainOutboxSQL      = sqlfs.Must("admin_planexplain_outbox.sql")
	adminPlanExplainTableFilterSQL = sqlfs.Must("admin_planexplain_table_filter.sql")
)

const (
	planCheckTarget       = "plan-check"
	seqScanRowThreshold   = 100000
	planFilterPlaceholder = "{{filter}}"
)

type tableColumn struct {
	Name    string
	Type    string
	NotNull bool
}

type tableStat struct {
	RelTuples      float64
	IndexFirstCols []string
}

// explainStore supplies catalog metadata and EXPLAIN execution for the route
// filter checks. Unit tests substitute a fake.
type explainStore interface {
	tableColumns(ctx context.Context, schemas, names []string) (map[string][]tableColumn, error)
	tableStats(ctx context.Context, schemas, names []string) (map[string]tableStat, error)
	explain(ctx context.Context, query string, args ...any) (string, error)
}

type pgxExplainStore struct {
	q pgxQuerier
}

func newExplainStore(q pgxQuerier) explainStore {
	return &pgxExplainStore{q: q}
}

func (s *pgxExplainStore) tableColumns(ctx context.Context, schemas, names []string) (map[string][]tableColumn, error) {
	rows, err := s.q.Query(ctx, adminPlanExplainColumnsSQL, schemas, names)
	if err != nil {
		return nil, fmt.Errorf("plan explain: read columns: %w", err)
	}
	defer rows.Close()
	out := make(map[string][]tableColumn, len(schemas))
	for rows.Next() {
		var key string
		var col tableColumn
		if err := rows.Scan(&key, &col.Name, &col.Type, &col.NotNull); err != nil {
			return nil, fmt.Errorf("plan explain: scan column: %w", err)
		}
		out[key] = append(out[key], col)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("plan explain: read columns: %w", err)
	}
	return out, nil
}

func (s *pgxExplainStore) tableStats(ctx context.Context, schemas, names []string) (map[string]tableStat, error) {
	out := make(map[string]tableStat, len(schemas))
	rows, err := s.q.Query(ctx, adminPlanExplainStatsSQL, schemas, names)
	if err != nil {
		return nil, fmt.Errorf("plan explain: read table stats: %w", err)
	}
	for rows.Next() {
		var key string
		var stat tableStat
		if err := rows.Scan(&key, &stat.RelTuples); err != nil {
			rows.Close()
			return nil, fmt.Errorf("plan explain: scan table stats: %w", err)
		}
		out[key] = stat
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("plan explain: read table stats: %w", err)
	}
	rows.Close()

	rows, err = s.q.Query(ctx, adminPlanExplainIndexesSQL, schemas, names)
	if err != nil {
		return nil, fmt.Errorf("plan explain: read indexes: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var key, indexName, firstCol string
		if err := rows.Scan(&key, &indexName, &firstCol); err != nil {
			return nil, fmt.Errorf("plan explain: scan index: %w", err)
		}
		if firstCol == "" {
			continue
		}
		stat := out[key]
		stat.IndexFirstCols = append(stat.IndexFirstCols, firstCol)
		out[key] = stat
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("plan explain: read indexes: %w", err)
	}
	return out, nil
}

func (s *pgxExplainStore) explain(ctx context.Context, query string, args ...any) (string, error) {
	tx, err := beginExplainTx(ctx, s.q)
	if err != nil {
		return "", err
	}
	var raw string
	queryErr := tx.QueryRow(ctx, query, args...).Scan(&raw)
	rbErr := tx.Rollback(context.WithoutCancel(ctx))
	if rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
		if queryErr != nil {
			return "", errors.Join(queryErr, fmt.Errorf("plan explain: rollback EXPLAIN transaction: %w", rbErr))
		}
		return "", fmt.Errorf("plan explain: rollback EXPLAIN transaction: %w", rbErr)
	}
	if queryErr != nil {
		return "", queryErr
	}
	return raw, nil
}

func beginExplainTx(ctx context.Context, q pgxQuerier) (pgx.Tx, error) {
	type txBeginner interface {
		BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error)
	}
	if b, ok := q.(txBeginner); ok {
		tx, err := b.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		if err != nil {
			return nil, fmt.Errorf("plan explain: begin read-only transaction: %w", err)
		}
		if _, err := tx.Exec(ctx, adminStandardStringsSQL); err != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			return nil, fmt.Errorf("plan explain: pin standard_conforming_strings: %w", err)
		}
		if _, err := tx.Exec(ctx, adminPlanExplainTimeoutSQL); err != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			return nil, fmt.Errorf("plan explain: set statement timeout: %w", err)
		}
		return tx, nil
	}
	type nestedBeginner interface {
		Begin(ctx context.Context) (pgx.Tx, error)
	}
	if b, ok := q.(nestedBeginner); ok {
		tx, err := b.Begin(ctx)
		if err != nil {
			return nil, fmt.Errorf("plan explain: begin nested transaction: %w", err)
		}
		if _, err := tx.Exec(ctx, adminStandardStringsSQL); err != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			return nil, fmt.Errorf("plan explain: pin standard_conforming_strings: %w", err)
		}
		if _, err := tx.Exec(ctx, adminPlanExplainReadOnlySQL); err != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			return nil, fmt.Errorf("plan explain: set read-only: %w", err)
		}
		if _, err := tx.Exec(ctx, adminPlanExplainTimeoutSQL); err != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			return nil, fmt.Errorf("plan explain: set statement timeout: %w", err)
		}
		return tx, nil
	}
	return nil, errors.New("plan explain: database handle cannot start a transaction")
}

// checkPlanExplain runs the route filter SQL/column checks and the LWW column
// checks for desired.
func checkPlanExplain(ctx context.Context, q pgxQuerier, d syncconf.Desired, relations map[string]relationInfo) ([]Problem, error) {
	hasFilter, hasLWW := false, false
	for _, r := range d.Routes {
		if strings.TrimSpace(r.Filter) != "" {
			hasFilter = true
		}
		if r.LWW {
			hasLWW = true
		}
	}
	if !hasFilter && !hasLWW {
		return nil, nil
	}
	return checkPlanExplainWith(ctx, newExplainStore(q), d, relations)
}

func checkPlanExplainWith(ctx context.Context, store explainStore, d syncconf.Desired, relations map[string]relationInfo) ([]Problem, error) {
	hasFilter, hasLWW := false, false
	for _, r := range d.Routes {
		if strings.TrimSpace(r.Filter) != "" {
			hasFilter = true
		}
		if r.LWW {
			hasLWW = true
		}
	}
	if !hasFilter && !hasLWW {
		return nil, nil
	}

	schemas := make([]string, 0, len(d.Tables))
	names := make([]string, 0, len(d.Tables))
	for _, t := range d.Tables {
		schema, name, err := parseTableName(t.Table)
		if err != nil {
			return nil, fmt.Errorf("plan explain: table %q: %w", t.Table, err)
		}
		schemas = append(schemas, schema)
		names = append(names, name)
	}

	var columns map[string][]tableColumn
	if hasFilter || hasLWW {
		var err error
		columns, err = store.tableColumns(ctx, schemas, names)
		if err != nil {
			return nil, err
		}
	}
	var stats map[string]tableStat
	if hasFilter {
		var err error
		stats, err = store.tableStats(ctx, schemas, names)
		if err != nil {
			return nil, err
		}
	}

	var problems []Problem
	unknownSeen := make(map[string]bool)
	seqWarnSeen := make(map[string]bool)

	if hasFilter {
		for _, r := range d.Routes {
			if strings.TrimSpace(r.Filter) == "" {
				continue
			}
			routeKey := normalizeTableKey(r.Table)
			relPresent := relations[routeKey].present
			invalidSQL := false

			rule := route.Rule{
				Table:     r.Table,
				FromGroup: r.FromGroup,
				ToGroup:   r.ToGroup,
				Filter:    r.Filter,
				LWW:       r.LWW,
			}
			pred, _, buildErr := route.BuildPredicate([]route.Rule{rule}, []string{r.Table}, r.ToGroup)
			if buildErr != nil {
				problems = append(problems, Problem{
					Severity: SeverityError,
					Code:     "filter_invalid_sql",
					Table:    r.Table,
					Message:  fmt.Sprintf("route %s filter: %v", routeLabel(r), buildErr),
				})
				invalidSQL = true
			} else {
				query, qerr := outboxExplainQuery(pred)
				if qerr != nil {
					return nil, qerr
				}
				_, explainErr := store.explain(ctx, query, planCheckTarget)
				if explainErr != nil {
					var pgErr *pgconn.PgError
					if errors.As(explainErr, &pgErr) {
						problems = append(problems, Problem{
							Severity: SeverityError,
							Code:     "filter_invalid_sql",
							Table:    r.Table,
							Message:  fmt.Sprintf("route %s filter: %s", routeLabel(r), pgErr.Message),
						})
						invalidSQL = true
					} else {
						return nil, fmt.Errorf("plan explain: EXPLAIN route %s: %w", routeLabel(r), explainErr)
					}
				}
			}

			filterCols, tokErr := referencedFilterColumns(r.Filter)
			if tokErr != nil {
				if !invalidSQL {
					problems = append(problems, Problem{
						Severity: SeverityError,
						Code:     "filter_invalid_sql",
						Table:    r.Table,
						Message:  fmt.Sprintf("route %s filter: %v", routeLabel(r), tokErr),
					})
					invalidSQL = true
				}
				continue
			}
			if !relPresent {
				continue
			}

			// row_data is to_jsonb(t): its keys are the exact column names,
			// so a wrong-case key silently matches no row and must be reported.
			known := make(map[string]bool, len(columns[routeKey]))
			for _, col := range columns[routeKey] {
				known[col.Name] = true
			}
			hasUnknown := false
			for _, col := range filterCols {
				if known[col] {
					continue
				}
				hasUnknown = true
				seenKey := routeKey + "|" + col
				if unknownSeen[seenKey] {
					continue
				}
				unknownSeen[seenKey] = true
				problems = append(problems, Problem{
					Severity: SeverityError,
					Code:     "filter_unknown_column",
					Table:    r.Table,
					Message:  fmt.Sprintf("route %s filter references unknown column %q", routeLabel(r), col),
				})
			}
			if invalidSQL || hasUnknown || len(filterCols) == 0 {
				continue
			}

			stat := stats[routeKey]
			if stat.RelTuples <= seqScanRowThreshold {
				continue
			}
			firstCol := filterCols[0]
			supported := false
			for _, idxCol := range stat.IndexFirstCols {
				if idxCol == firstCol {
					supported = true
					break
				}
			}
			if supported {
				continue
			}

			appQuery, appArgs, err := tableFilterExplainQueryArgs(r.Table, r.Filter)
			if err != nil {
				return nil, err
			}
			appRaw, err := store.explain(ctx, appQuery, appArgs...)
			if err != nil {
				var pgErr *pgconn.PgError
				if errors.As(err, &pgErr) {
					if !invalidSQL {
						problems = append(problems, Problem{
							Severity: SeverityError,
							Code:     "filter_invalid_sql",
							Table:    r.Table,
							Message:  fmt.Sprintf("route %s filter: %s", routeLabel(r), pgErr.Message),
						})
					}
					continue
				}
				return nil, fmt.Errorf("plan explain: EXPLAIN route %s on table: %w", routeLabel(r), err)
			}
			schema, name, err := parseTableName(r.Table)
			if err != nil {
				return nil, fmt.Errorf("plan explain: route %s: %w", routeLabel(r), err)
			}
			isSeq, err := explainHasSeqScan(appRaw, schema, name)
			if err != nil {
				return nil, fmt.Errorf("plan explain: route %s: %w", routeLabel(r), err)
			}
			if !isSeq {
				continue
			}
			warnKey := routeKey + "|" + strings.Join(filterCols, ",")
			if seqWarnSeen[warnKey] {
				continue
			}
			seqWarnSeen[warnKey] = true
			problems = append(problems, Problem{
				Severity: SeverityWarning,
				Code:     "filter_seq_scan_warning",
				Table:    r.Table,
				Message: fmt.Sprintf("route filter on %s has no supporting index (%s); initial loads will scan the whole table",
					r.Table, strings.Join(filterCols, ", ")),
			})
		}
	}

	if hasLWW {
		lwwTables := make([]string, 0)
		seen := make(map[string]bool)
		for _, r := range d.Routes {
			if !r.LWW {
				continue
			}
			key := normalizeTableKey(r.Table)
			if !seen[key] {
				seen[key] = true
				lwwTables = append(lwwTables, key)
			}
		}
		sort.Strings(lwwTables)
		type lwwColumn struct {
			name    string
			typ     string
			notNull bool
		}
		required := []lwwColumn{
			{name: "updated_at", typ: "timestamptz", notNull: true},
			{name: "updated_by", typ: "text", notNull: true},
			{name: "deleted_at", typ: "timestamptz", notNull: false},
		}
		for _, key := range lwwTables {
			if !relations[key].present {
				continue
			}
			// Apply and hs_touch require these exact column names; a quoted
			// "Updated_At" is not updated_at.
			byName := make(map[string]tableColumn, len(columns[key]))
			for _, col := range columns[key] {
				byName[col.Name] = col
			}
			for _, req := range required {
				col, ok := byName[req.name]
				if !ok {
					want := req.typ
					if req.notNull {
						want += " NOT NULL"
					}
					problems = append(problems, Problem{
						Severity: SeverityError,
						Code:     "lww_columns_missing",
						Table:    key,
						Message:  fmt.Sprintf("missing lww column %s %s", req.name, want),
					})
					continue
				}
				if strings.EqualFold(col.Type, req.typ) && (!req.notNull || col.NotNull) {
					continue
				}
				want := req.typ
				if req.notNull {
					want += " NOT NULL"
				}
				got := col.Type
				if col.NotNull {
					got += " NOT NULL"
				} else {
					got += " NULL"
				}
				problems = append(problems, Problem{
					Severity: SeverityError,
					Code:     "lww_columns_missing",
					Table:    key,
					Message:  fmt.Sprintf("lww column %s must be %s, found %s", req.name, want, got),
				})
			}
		}
	}

	return problems, nil
}

func routeLabel(r syncconf.RouteRow) string {
	return r.Table + ":" + r.FromGroup + "->" + r.ToGroup
}

func normalizeTableKey(table string) string {
	schema, name, err := parseTableName(table)
	if err != nil {
		return table
	}
	return qualifiedKey(schema, name)
}

func outboxExplainQuery(predicate string) (string, error) {
	rewritten, found := replaceTargetParam(predicate)
	if !found {
		return "", errors.New("plan explain: generated predicate has no $4 target parameter")
	}
	return strings.Replace(adminPlanExplainOutboxSQL, "{{predicate}}", rewritten, 1), nil
}

func replaceTargetParam(sql string) (string, bool) {
	var b strings.Builder
	inQuote := false
	found := false
	for i := 0; i < len(sql); {
		c := sql[i]
		if inQuote {
			b.WriteByte(c)
			if c == '\'' {
				if i+1 < len(sql) && sql[i+1] == '\'' {
					b.WriteByte(sql[i+1])
					i += 2
					continue
				}
				inQuote = false
			}
			i++
			continue
		}
		if c == '\'' {
			inQuote = true
			b.WriteByte(c)
			i++
			continue
		}
		if c == '$' && i+1 < len(sql) && sql[i+1] == '4' &&
			(i+2 >= len(sql) || sql[i+2] < '0' || sql[i+2] > '9') {
			b.WriteString("$1")
			i += 2
			found = true
			continue
		}
		b.WriteByte(c)
		i++
	}
	return b.String(), found
}

func tableFilterExplainQuery(table, filter string) (string, error) {
	query, _, err := tableFilterExplainQueryArgs(table, filter)
	return query, err
}

// tableFilterExplainQueryArgs returns the per-table filter EXPLAIN query and
// the arguments it binds. The generated query has a $1 placeholder only when
// the filter references :target; passing an argument for a no-:target filter
// makes pgx reject the query before PostgreSQL runs it.
func tableFilterExplainQueryArgs(table, filter string) (string, []any, error) {
	schema, name, err := parseTableName(table)
	if err != nil {
		return "", nil, fmt.Errorf("plan explain: table %q: %w", table, err)
	}
	rewritten, usesTarget, err := bindTargetParameterFound(filter)
	if err != nil {
		return "", nil, fmt.Errorf("plan explain: filter for %s: %w", table, err)
	}
	// Single pass: a legal table name may itself contain placeholder text such
	// as {{filter}}, and must not be rewritten by a later replacement.
	query := strings.NewReplacer(
		"{{table}}", pgx.Identifier{schema, name}.Sanitize(),
		planFilterPlaceholder, rewritten,
	).Replace(adminPlanExplainTableFilterSQL)
	if !usesTarget {
		return query, nil, nil
	}
	return query, []any{planCheckTarget}, nil
}

func bindTargetParameter(expr string) (string, error) {
	rewritten, _, err := bindTargetParameterFound(expr)
	return rewritten, err
}

func bindTargetParameterFound(expr string) (string, bool, error) {
	toks, err := syncconf.FilterTokens(expr)
	if err != nil {
		return "", false, fmt.Errorf("invalid filter: %w", err)
	}
	var b strings.Builder
	last := 0
	found := false
	for _, tok := range toks {
		if tok.Kind != "param" {
			continue
		}
		if tok.Val != "target" {
			return "", false, fmt.Errorf("unsupported filter parameter :%s", tok.Val)
		}
		found = true
		b.WriteString(expr[last:tok.Start])
		// Keep $1::text a token of its own, matching load.RewriteFilter and
		// route.substituteTarget: "AND:target" must not become "AND$1" and
		// ":target'x'" must not become "$1::text'x'".
		if tok.Start > 0 && filterParamGlues(expr[tok.Start-1]) {
			b.WriteByte(' ')
		}
		b.WriteString("$1::text")
		if tok.End < len(expr) && filterParamGlues(expr[tok.End]) {
			b.WriteByte(' ')
		}
		last = tok.End
	}
	b.WriteString(expr[last:])
	return b.String(), found, nil
}

// filterParamGlues reports whether c directly next to a bound parameter
// placeholder would merge with it into one token (identifier, number, literal
// quote or cast). Same set as load.RewriteFilter.
func filterParamGlues(c byte) bool {
	return c == '_' || c == '.' || c == '\'' || c == '$' || c >= 0x80 ||
		(c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func referencedFilterColumns(expr string) ([]string, error) {
	toks, err := syncconf.FilterTokens(expr)
	if err != nil {
		return nil, fmt.Errorf("invalid filter: %w", err)
	}
	var cols []string
	seen := make(map[string]bool)
	for i := 0; i+2 < len(toks); i++ {
		if toks[i].Kind != "ident" || !strings.EqualFold(toks[i].Val, "o") {
			continue
		}
		if toks[i+1].Kind != "dot" || toks[i+2].Kind != "ident" {
			continue
		}
		base := strings.ToLower(toks[i+2].Val)
		if base != "row_data" && base != "pk" {
			continue
		}
		key, ok := jsonKeyAfterField(expr[toks[i+2].End:])
		if !ok || key == "" || seen[key] {
			continue
		}
		seen[key] = true
		cols = append(cols, key)
	}
	return cols, nil
}

// jsonKeyAfterField finds the first JSON key operator applied to o.row_data or
// o.pk, skipping parentheses, ::type casts and CAST(... AS type) wrappers
// around the field reference. The expression lexer does not return tokens for
// operators or string literals, so this walks the raw expression tail.
func jsonKeyAfterField(rest string) (string, bool) {
	for {
		rest = strings.TrimLeft(rest, " \t\n\r")
		switch {
		case strings.HasPrefix(rest, ")"):
			rest = rest[1:]
		case strings.HasPrefix(rest, "::"):
			after := strings.TrimLeft(rest[2:], " \t\n\r")
			_, tail, ok := cutFilterWord(after)
			if !ok {
				return firstJSONKey(rest)
			}
			rest = tail
		case startsFilterWord(rest, "as"):
			after := strings.TrimLeft(rest[2:], " \t\n\r")
			_, tail, ok := cutFilterWord(after)
			if !ok {
				return firstJSONKey(rest)
			}
			rest = tail
		default:
			return firstJSONKey(rest)
		}
	}
}

func startsFilterWord(s, word string) bool {
	if len(s) < len(word) || !strings.EqualFold(s[:len(word)], word) {
		return false
	}
	return len(s) == len(word) || !isFilterIdentByte(s[len(word)])
}

func cutFilterWord(s string) (word, tail string, ok bool) {
	i := 0
	if i >= len(s) || !isFilterIdentStart(s[i]) {
		return "", s, false
	}
	i++
	for i < len(s) && isFilterIdentByte(s[i]) {
		i++
	}
	return s[:i], s[i:], true
}

func isFilterIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isFilterIdentByte(c byte) bool {
	return isFilterIdentStart(c) || (c >= '0' && c <= '9')
}

func firstJSONKey(rest string) (string, bool) {
	s := strings.TrimLeft(rest, " \t\n\r")
	type opSpec struct {
		tok  string
		path bool
	}
	ops := []opSpec{
		{tok: "#>>", path: true},
		{tok: "#>", path: true},
		{tok: "->>", path: false},
		{tok: "->", path: false},
		{tok: "?|", path: true},
		{tok: "?&", path: true},
		{tok: "?", path: false},
	}
	for _, op := range ops {
		if !strings.HasPrefix(s, op.tok) {
			continue
		}
		s = strings.TrimLeft(s[len(op.tok):], " \t\n\r")
		lit, _, ok := parseFilterStringLiteral(s)
		if !ok || lit == "" {
			return "", false
		}
		if op.path {
			key := firstPathComponent(lit)
			if key == "" {
				return "", false
			}
			return key, true
		}
		return lit, true
	}
	return "", false
}

func parseFilterStringLiteral(s string) (string, string, bool) {
	if s == "" || s[0] != '\'' {
		return "", s, false
	}
	var b strings.Builder
	for i := 1; i < len(s); i++ {
		if s[i] == '\'' {
			if i+1 < len(s) && s[i+1] == '\'' {
				b.WriteByte('\'')
				i++
				continue
			}
			return b.String(), s[i+1:], true
		}
		b.WriteByte(s[i])
	}
	return "", s, false
}

func firstPathComponent(lit string) string {
	s := strings.TrimSpace(lit)
	if strings.HasPrefix(s, "{") && strings.HasSuffix(s, "}") {
		s = s[1 : len(s)-1]
		inQuote := false
		cut := len(s)
		for i := 0; i < len(s); i++ {
			switch s[i] {
			case '"':
				inQuote = !inQuote
			case ',':
				if !inQuote {
					cut = i
				}
			}
			if cut != len(s) {
				break
			}
		}
		s = strings.TrimSpace(s[:cut])
		if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
			s = s[1 : len(s)-1]
		}
	}
	return s
}

type explainPlanDoc struct {
	Plan explainPlanNode `json:"Plan"`
}

type explainPlanNode struct {
	NodeType     string            `json:"Node Type"`
	RelationName string            `json:"Relation Name"`
	Schema       string            `json:"Schema"`
	Plans        []explainPlanNode `json:"Plans"`
}

func explainHasSeqScan(raw, schema, table string) (bool, error) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var docs []explainPlanDoc
	if err := dec.Decode(&docs); err != nil {
		return false, fmt.Errorf("decode EXPLAIN JSON: %w", err)
	}
	var walk func(explainPlanNode) bool
	walk = func(n explainPlanNode) bool {
		if n.NodeType == "Seq Scan" && n.RelationName == table &&
			(n.Schema == "" || n.Schema == schema) {
			return true
		}
		for _, child := range n.Plans {
			if walk(child) {
				return true
			}
		}
		return false
	}
	for _, doc := range docs {
		if walk(doc.Plan) {
			return true, nil
		}
	}
	return false, nil
}
