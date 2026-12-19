package admin

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"hubsync/internal/syncconf"
	sqlfs "hubsync/sql"
)

var (
	adminPlancheckRelationsSQL = sqlfs.Must("admin_plancheck_relations.sql")
	adminPlancheckFKsSQL       = sqlfs.Must("admin_plancheck_fks.sql")
	adminPlancheckUniqueSQL    = sqlfs.Must("admin_plancheck_unique.sql")
	adminPlancheckCascadeSQL   = sqlfs.Must("admin_plancheck_cascade.sql")
)

const (
	// SeverityError marks a Problem that blocks admin apply.
	SeverityError = "error"
	// SeverityWarning marks an informational Problem.
	SeverityWarning = "warning"
)

// ErrPlanErrors is returned by Apply when CheckDesired reports any error
// severity Problem.
var ErrPlanErrors = errors.New("admin: plan has error problems")

// Problem is one issue found by the database checks behind admin plan.
type Problem struct {
	Severity string // error|warning
	Code     string
	Table    string
	Message  string
}

// String renders a Problem as one line:
// "error|warning <table> <code>: <message>".
func (p Problem) String() string {
	return fmt.Sprintf("%s %s %s: %s", p.Severity, p.Table, p.Code, p.Message)
}

// PlanError carries the error severity Problems that made Apply refuse.
type PlanError struct {
	Problems []Problem
}

func (e *PlanError) Error() string {
	lines := make([]string, 0, len(e.Problems))
	for _, p := range e.Problems {
		lines = append(lines, p.String())
	}
	return ErrPlanErrors.Error() + ": " + strings.Join(lines, "; ")
}

// Unwrap lets errors.Is(err, ErrPlanErrors) match.
func (e *PlanError) Unwrap() error { return ErrPlanErrors }

func hasErrorProblems(problems []Problem) bool {
	for _, p := range problems {
		if p.Severity == SeverityError {
			return true
		}
	}
	return false
}

func planProblemError(problems []Problem) error {
	var errs []Problem
	for _, p := range problems {
		if p.Severity == SeverityError {
			errs = append(errs, p)
		}
	}
	if len(errs) == 0 {
		return nil
	}
	return &PlanError{Problems: errs}
}

type relationInfo struct {
	present     bool
	relkind     string
	isPartition bool
	pkCols      []string
}

// CheckDesired runs the catalog checks for desired against the database behind
// q (the hub database in M2). Problems are sorted by table, code and message.
func CheckDesired(ctx context.Context, q pgxQuerier, d syncconf.Desired) ([]Problem, error) {
	if len(d.Tables) == 0 {
		return nil, nil
	}

	tables := append([]syncconf.TableRow(nil), d.Tables...)
	sort.Slice(tables, func(i, j int) bool { return tables[i].Table < tables[j].Table })

	schemas := make([]string, len(tables))
	names := make([]string, len(tables))
	keys := make([]string, len(tables))
	channelOf := make(map[string]string, len(tables))
	for i, t := range tables {
		schema, name, err := parseTableName(t.Table)
		if err != nil {
			return nil, fmt.Errorf("plancheck: table %q: %w", t.Table, err)
		}
		schemas[i] = schema
		names[i] = name
		keys[i] = qualifiedKey(schema, name)
		channelOf[keys[i]] = t.Channel
	}

	relations, err := loadRelations(ctx, q, schemas, names)
	if err != nil {
		return nil, err
	}

	hasRoute := make(map[string]bool, len(tables))
	for _, r := range d.Routes {
		if r.Enabled {
			hasRoute[r.Table] = true
		}
	}

	var problems []Problem
	var statementKeys []string
	for i, t := range tables {
		key := keys[i]
		ri := relations[key]
		if !ri.present {
			problems = append(problems, Problem{
				Severity: SeverityError,
				Code:     "table_missing",
				Table:    key,
				Message:  "table does not exist in the database",
			})
		} else {
			if ri.relkind == "p" || ri.isPartition {
				problems = append(problems, Problem{
					Severity: SeverityError,
					Code:     "table_partitioned",
					Table:    key,
					Message:  fmt.Sprintf("partitioned tables and partitions are not supported (relkind %q)", ri.relkind),
				})
			}
			switch {
			case len(ri.pkCols) == 0:
				problems = append(problems, Problem{
					Severity: SeverityError,
					Code:     "pk_missing",
					Table:    key,
					Message:  "table has no primary key",
				})
			case len(ri.pkCols) > 8:
				problems = append(problems, Problem{
					Severity: SeverityWarning,
					Code:     "pk_wide",
					Table:    key,
					Message:  fmt.Sprintf("primary key has %d columns: %s", len(ri.pkCols), strings.Join(ri.pkCols, ", ")),
				})
			}
		}

		if t.Capture == "statement" {
			statementKeys = append(statementKeys, key)
			problems = append(problems, Problem{
				Severity: SeverityWarning,
				Code:     "statement_mode_pk_mutable",
				Table:    key,
				Message:  "statement mode requires an immutable primary key: updating a key column raises at runtime, and ON UPDATE CASCADE foreign keys can change it",
			})
		}
		if !hasRoute[key] {
			problems = append(problems, Problem{
				Severity: SeverityWarning,
				Code:     "table_no_route",
				Table:    key,
				Message:  "table has no enabled route",
			})
		}
	}

	fkProblems, err := checkForeignKeys(ctx, q, keys, channelOf)
	if err != nil {
		return nil, err
	}
	problems = append(problems, fkProblems...)

	cascadeProblems, err := checkCascades(ctx, q, statementKeys)
	if err != nil {
		return nil, err
	}
	problems = append(problems, cascadeProblems...)

	uniqueProblems, err := checkUniqueSecondary(ctx, q, keys)
	if err != nil {
		return nil, err
	}
	problems = append(problems, uniqueProblems...)

	ownerProblems, err := checkOwnerKeys(ctx, q, tables, relations)
	if err != nil {
		return nil, err
	}
	problems = append(problems, ownerProblems...)

	explainProblems, err := checkPlanExplain(ctx, q, d, relations)
	if err != nil {
		return nil, err
	}
	problems = append(problems, explainProblems...)

	sort.Slice(problems, func(i, j int) bool {
		a, b := problems[i], problems[j]
		if a.Table != b.Table {
			return a.Table < b.Table
		}
		if a.Code != b.Code {
			return a.Code < b.Code
		}
		return a.Message < b.Message
	})
	return problems, nil
}

func loadRelations(ctx context.Context, q pgxQuerier, schemas, names []string) (map[string]relationInfo, error) {
	rows, err := q.Query(ctx, adminPlancheckRelationsSQL, schemas, names)
	if err != nil {
		return nil, fmt.Errorf("read relation catalog: %w", err)
	}
	defer rows.Close()
	out := make(map[string]relationInfo, len(schemas))
	for rows.Next() {
		var key string
		var ri relationInfo
		if err := rows.Scan(&key, &ri.present, &ri.relkind, &ri.isPartition, &ri.pkCols); err != nil {
			return nil, fmt.Errorf("scan relation catalog: %w", err)
		}
		out[key] = ri
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read relation catalog: %w", err)
	}
	return out, nil
}

func checkForeignKeys(ctx context.Context, q pgxQuerier, keys []string, channelOf map[string]string) ([]Problem, error) {
	rows, err := q.Query(ctx, adminPlancheckFKsSQL, keys)
	if err != nil {
		return nil, fmt.Errorf("read foreign keys: %w", err)
	}
	defer rows.Close()
	var problems []Problem
	for rows.Next() {
		var child, parent, conname string
		var deferrable bool
		if err := rows.Scan(&child, &parent, &conname, &deferrable); err != nil {
			return nil, fmt.Errorf("scan foreign key: %w", err)
		}
		childCh, childOK := channelOf[child]
		parentCh, parentOK := channelOf[parent]
		if !childOK || !parentOK {
			continue
		}
		if childCh != parentCh {
			problems = append(problems, Problem{
				Severity: SeverityError,
				Code:     "fk_cross_channel",
				Table:    child,
				Message: fmt.Sprintf("foreign key %q between synced tables crosses channels: %s is in channel %q, %s is in channel %q",
					conname, child, childCh, parent, parentCh),
			})
		}
		if !deferrable {
			// Spec section 3: plan rejects a foreign key between synced tables
			// that is not DEFERRABLE. Without it the applier cannot defer the
			// key per batch and a batch mixing child deletes with new parents
			// and children blocks its channel (found by imp-chaos).
			problems = append(problems, Problem{
				Severity: SeverityError,
				Code:     "fk_not_deferrable",
				Table:    child,
				Message: fmt.Sprintf("foreign key %q to %s is not DEFERRABLE; declare it DEFERRABLE INITIALLY IMMEDIATE",
					conname, parent),
			})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read foreign keys: %w", err)
	}
	return problems, nil
}

func checkCascades(ctx context.Context, q pgxQuerier, statementKeys []string) ([]Problem, error) {
	if len(statementKeys) == 0 {
		return nil, nil
	}
	rows, err := q.Query(ctx, adminPlancheckCascadeSQL, statementKeys)
	if err != nil {
		return nil, fmt.Errorf("read cascade foreign keys: %w", err)
	}
	defer rows.Close()
	var problems []Problem
	for rows.Next() {
		var child, parent, conname, action string
		if err := rows.Scan(&child, &parent, &conname, &action); err != nil {
			return nil, fmt.Errorf("scan cascade foreign key: %w", err)
		}
		// Referential actions that rewrite the referencing child's key columns
		// run an UPDATE on the statement-mode table outside the application's
		// own UPDATE statement: cascade changes the key, SET DEFAULT resets it
		// and SET NULL violates its NOT NULL constraint. Incoming actions on a
		// statement-mode referenced parent update the child instead and are not
		// a hazard beyond the parent's own immutable key.
		problems = append(problems, Problem{
			Severity: SeverityError,
			Code:     "statement_mode_pk_cascade",
			Table:    child,
			Message:  cascadeForeignKeyMessage(conname, parent, action),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read cascade foreign keys: %w", err)
	}
	return problems, nil
}

func cascadeForeignKeyMessage(conname, parent, action string) string {
	switch action {
	case "ON UPDATE SET NULL", "ON DELETE SET NULL":
		return fmt.Sprintf("outgoing foreign key %q to %s has %s on a primary-key column; PostgreSQL sets the statement-mode primary-key column to NULL and violates its NOT NULL constraint",
			conname, parent, action)
	case "ON UPDATE SET DEFAULT", "ON DELETE SET DEFAULT":
		return fmt.Sprintf("outgoing foreign key %q to %s has %s on a primary-key column; PostgreSQL resets the statement-mode primary-key column to its default and can change the statement-mode primary key",
			conname, parent, action)
	default:
		return fmt.Sprintf("outgoing foreign key %q to %s has %s on a primary-key column and can change the statement-mode primary key",
			conname, parent, action)
	}
}

func checkUniqueSecondary(ctx context.Context, q pgxQuerier, keys []string) ([]Problem, error) {
	rows, err := q.Query(ctx, adminPlancheckUniqueSQL, keys)
	if err != nil {
		return nil, fmt.Errorf("read secondary constraints and indexes: %w", err)
	}
	defer rows.Close()
	var problems []Problem
	for rows.Next() {
		var table, name, kind string
		if err := rows.Scan(&table, &name, &kind); err != nil {
			return nil, fmt.Errorf("scan secondary constraint or index: %w", err)
		}
		problems = append(problems, Problem{
			Severity: SeverityWarning,
			Code:     "unique_secondary",
			Table:    table,
			Message:  secondaryConstraintMessage(kind, name),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read secondary constraints and indexes: %w", err)
	}
	return problems, nil
}

func secondaryConstraintMessage(kind, name string) string {
	return fmt.Sprintf("%s %q is not the primary key; the applier uses the sequential path for it", kind, name)
}

// checkOwnerKeys validates tables.<name>.owner_key: the column must exist,
// be NOT NULL, and be part of the primary key so the owner of a row cannot be
// changed by an update. It returns no problems for missing tables, which
// CheckDesired already reports as table_missing.
func checkOwnerKeys(ctx context.Context, q pgxQuerier, tables []syncconf.TableRow, relations map[string]relationInfo) ([]Problem, error) {
	hasOwnerKey := false
	for _, t := range tables {
		if t.OwnerKey != "" {
			hasOwnerKey = true
			break
		}
	}
	if !hasOwnerKey {
		return nil, nil
	}
	var schemas, names []string
	for _, t := range tables {
		if t.OwnerKey == "" {
			continue
		}
		schema, name, err := parseTableName(t.Table)
		if err != nil {
			return nil, fmt.Errorf("plancheck: table %q: %w", t.Table, err)
		}
		key := qualifiedKey(schema, name)
		if !relations[key].present {
			continue
		}
		schemas = append(schemas, schema)
		names = append(names, name)
	}
	if len(schemas) == 0 {
		return nil, nil
	}
	columns, err := newExplainStore(q).tableColumns(ctx, schemas, names)
	if err != nil {
		return nil, err
	}
	var problems []Problem
	for _, t := range tables {
		if t.OwnerKey == "" {
			continue
		}
		schema, name, err := parseTableName(t.Table)
		if err != nil {
			return nil, fmt.Errorf("plancheck: table %q: %w", t.Table, err)
		}
		key := qualifiedKey(schema, name)
		ri := relations[key]
		if !ri.present {
			continue
		}
		var col *tableColumn
		for i := range columns[key] {
			if columns[key][i].Name == t.OwnerKey {
				col = &columns[key][i]
				break
			}
		}
		if col == nil {
			problems = append(problems, Problem{
				Severity: SeverityError,
				Code:     "owner_key_unknown_column",
				Table:    key,
				Message:  fmt.Sprintf("owner_key column %q does not exist", t.OwnerKey),
			})
			continue
		}
		if !col.NotNull {
			problems = append(problems, Problem{
				Severity: SeverityError,
				Code:     "owner_key_nullable",
				Table:    key,
				Message:  fmt.Sprintf("owner_key column %q must be NOT NULL", t.OwnerKey),
			})
		}
		pk := false
		for _, c := range ri.pkCols {
			if c == t.OwnerKey {
				pk = true
				break
			}
		}
		if !pk {
			problems = append(problems, Problem{
				Severity: SeverityError,
				Code:     "owner_key_not_pk",
				Table:    key,
				Message:  fmt.Sprintf("owner_key column %q must be part of the primary key so a row cannot change owner", t.OwnerKey),
			})
		}
	}
	return problems, nil
}
