package apply

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var (
	lwwRouteSQL          = sqlfs.Must("apply_lww_route.sql")
	lwwColumnTypesSQL    = sqlfs.Must("apply_lww_column_types.sql")
	lwwMissingColumnsSQL = sqlfs.Must("apply_lww_missing_columns.sql")
	lwwDeletePKSQL       = sqlfs.Must("apply_lww_delete_pk.sql")
	lwwFutureRowsSQL     = sqlfs.Must("apply_lww_future_rows.sql")
	lwwClearInsSQL       = sqlfs.Must("apply_lww_clear_ins.sql")
)

// ErrFutureTimestamp is the distinct classification for an LWW row whose
// updated_at is further in the future than the configured skew allows. It is
// mapped to wire.ErrApplyFailed so the existing block/dead_letter machinery
// handles it, while callers and metrics can identify it specifically.
var ErrFutureTimestamp = errors.New("future_updated_at")

type futureTimestampError struct {
	table string
	count int64
}

func (e *futureTimestampError) Error() string {
	return fmt.Sprintf("%s: LWW table %s: updated_at is beyond max future skew", ErrFutureTimestamp, e.table)
}

func (e *futureTimestampError) Unwrap() error { return ErrFutureTimestamp }

func (a *Applier) futureCutoff() time.Time {
	if a.maxFutureSkew <= 0 {
		return time.Time{}
	}
	return a.clk.Now().Add(a.maxFutureSkew)
}

// checkLWWFutureRows rejects staged LWW rows stamped after cutoff. It never
// clamps timestamps: clamping would make nodes disagree on the version.
func checkLWWFutureRows(ctx context.Context, tx pgx.Tx, tableName string, cutoff time.Time) error {
	if cutoff.IsZero() {
		return nil
	}
	var n int64
	if err := tx.QueryRow(ctx, lwwFutureRowsSQL, tableName, cutoff).Scan(&n); err != nil {
		return fmt.Errorf("apply: check %s future updated_at: %w", tableName, err)
	}
	if n == 0 {
		return nil
	}
	return &futureTimestampError{table: tableName, count: n}
}

// lwwVersion is the last-write-wins ordering key: timestamp first, then the
// writer's node id as text.
type lwwVersion struct {
	updatedAt time.Time
	updatedBy string
}

// decide returns 'incoming_won' or 'local_won' for the last-write-wins rule.
// updated_by compares in PostgreSQL COLLATE "C" order, which is unsigned byte
// order; Go's string comparison is also unsigned byte order over UTF-8, so it
// matches: 'B' < 'a' and non-ASCII sorts by bytes. A tie on both fields keeps
// the local row.
func decide(incoming, local lwwVersion) string {
	switch {
	case incoming.updatedAt.After(local.updatedAt):
		return "incoming_won"
	case incoming.updatedAt.Before(local.updatedAt):
		return "local_won"
	case incoming.updatedBy > local.updatedBy:
		return "incoming_won"
	default:
		return "local_won"
	}
}

// conflictTally collects conflict-log rows written by the current batch. It is
// applied to the metric only after the batch transaction commits, so a rollback
// or sequential fallback never double counts.
type conflictTally struct {
	counts map[string]map[string]int64 // table -> decision -> count
	seq    map[string]struct{}         // tables applied by the sequential path (metrics only)
}

func (t *conflictTally) markSequential(tables ...string) {
	if t == nil {
		return
	}
	if t.seq == nil {
		t.seq = make(map[string]struct{}, len(tables))
	}
	for _, name := range tables {
		t.seq[name] = struct{}{}
	}
}

func (t *conflictTally) isSequential(table string) bool {
	if t == nil {
		return false
	}
	_, ok := t.seq[table]
	return ok
}

func newConflictTally() *conflictTally {
	return &conflictTally{counts: make(map[string]map[string]int64)}
}

func (t *conflictTally) add(table, decision string, n int64) {
	if t == nil || n == 0 {
		return
	}
	if t.counts == nil {
		t.counts = make(map[string]map[string]int64)
	}
	d := t.counts[table]
	if d == nil {
		d = make(map[string]int64)
		t.counts[table] = d
	}
	d[decision] += n
}

// checkLWWLocalColumns verifies that an LWW table has the required columns
// with the required types.
func checkLWWLocalColumns(ctx context.Context, tx pgx.Tx, tableName, schema, table string, localSet map[string]struct{}) error {
	for _, col := range []string{"updated_at", "updated_by"} {
		if _, ok := localSet[col]; !ok {
			return fmt.Errorf("%w: LWW table %s missing column %s", wire.ErrApplyFailed, tableName, col)
		}
	}
	rows, err := tx.Query(ctx, lwwColumnTypesSQL, schema, table, []string{"updated_at", "updated_by"})
	if err != nil {
		return fmt.Errorf("apply: read %s LWW column types: %w", tableName, err)
	}
	defer rows.Close()
	expected := map[string]string{
		"updated_at": "timestamp with time zone",
		"updated_by": "text",
	}
	found := make(map[string]struct{}, 2)
	for rows.Next() {
		var name, typ string
		var generated bool
		if err := rows.Scan(&name, &typ, &generated); err != nil {
			return fmt.Errorf("apply: scan %s LWW column type: %w", tableName, err)
		}
		found[name] = struct{}{}
		if want := expected[name]; typ != want {
			return fmt.Errorf("%w: LWW table %s column %s is %s, want %s",
				wire.ErrApplyFailed, tableName, name, typ, want)
		}
		if generated {
			return fmt.Errorf("%w: LWW table %s column %s must not be generated",
				wire.ErrApplyFailed, tableName, name)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("apply: read %s LWW column types: %w", tableName, err)
	}
	for col := range expected {
		if _, ok := found[col]; !ok {
			return fmt.Errorf("%w: LWW table %s missing column %s", wire.ErrApplyFailed, tableName, col)
		}
	}
	return nil
}

// checkLWWIncomingColumns verifies that every staged non-delete row of an LWW
// table carries updated_at and updated_by.
func checkLWWIncomingColumns(ctx context.Context, tx pgx.Tx, tableName string) error {
	var col string
	err := tx.QueryRow(ctx, lwwMissingColumnsSQL, tableName).Scan(&col)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("apply: check %s LWW incoming columns: %w", tableName, err)
	}
	return fmt.Errorf("%w: LWW table %s incoming row missing column %s", wire.ErrApplyFailed, tableName, col)
}

// validateLWWIncomingRow is the sequential-path equivalent of
// checkLWWIncomingColumns.
func validateLWWIncomingRow(tableName string, obj map[string]json.RawMessage) error {
	for _, col := range []string{"updated_at", "updated_by"} {
		raw, ok := obj[col]
		if !ok || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return fmt.Errorf("%w: LWW table %s incoming row missing column %s", wire.ErrApplyFailed, tableName, col)
		}
	}
	return nil
}

func stagedDeletePK(ctx context.Context, tx pgx.Tx, tableName string) (string, error) {
	var pk string
	if err := tx.QueryRow(ctx, lwwDeletePKSQL, tableName).Scan(&pk); err != nil {
		return "", fmt.Errorf("apply: read staged LWW delete pk for %s: %w", tableName, err)
	}
	return pk, nil
}

func lwwDeleteError(tableName, pk string) error {
	return fmt.Errorf("%w: LWW table %s: hard delete for pk %s", wire.ErrApplyFailed, tableName, pk)
}

// lwwWinnerOrder orders the staged rows of an LWW table whose key text is
// canonical; see stageCollapse.lwwOrder for the rule and for other tables.
var lwwWinnerOrder = plainCollapse.lwwOrder()

func (m *tableMeta) lwwCachedSQL(key string, build func() string) string {
	m.fastMu.RLock()
	q := m.fast[key]
	m.fastMu.RUnlock()
	if q != "" {
		return q
	}
	q = build()
	m.fastMu.Lock()
	if m.fast == nil {
		m.fast = make(map[string]string)
	}
	if existing := m.fast[key]; existing != "" {
		q = existing
	} else {
		m.fast[key] = q
	}
	m.fastMu.Unlock()
	return q
}

func (m *tableMeta) lwwInsertOnlySQL(cols []string, fast bool) string {
	prefix := "lww-ins-seq\x00"
	if fast {
		prefix = "lww-ins-fast\x00"
	}
	key := prefix + strings.Join(cols, "\x00")
	return m.lwwCachedSQL(key, func() string {
		return buildLWWInsertOnlySQL(m, cols, fast)
	})
}

func (m *tableMeta) lwwRowInsertOnlySQL(present map[string]json.RawMessage) (string, error) {
	cols := make([]string, 0, len(m.writable))
	for _, c := range m.writable {
		if _, ok := present[c]; ok {
			cols = append(cols, c)
		}
	}
	if len(cols) == 0 {
		return "", fmt.Errorf("%w: row has no writable columns", wire.ErrApplyFailed)
	}
	return m.lwwInsertOnlySQL(cols, false), nil
}

func (m *tableMeta) lwwUpsertSQL(cols []string, fast bool) string {
	prefix := "lww-seq\x00"
	if fast {
		prefix = "lww-fast\x00"
	}
	key := prefix + strings.Join(cols, "\x00")
	return m.lwwCachedSQL(key, func() string {
		return buildLWWUpsertSQL(m, cols, fast)
	})
}

func (m *tableMeta) lwwRowUpsertSQL(present map[string]json.RawMessage) (string, error) {
	cols := make([]string, 0, len(m.writable))
	for _, c := range m.writable {
		if _, ok := present[c]; ok {
			cols = append(cols, c)
		}
	}
	if len(cols) == 0 {
		return "", fmt.Errorf("%w: row has no writable columns", wire.ErrApplyFailed)
	}
	return m.lwwUpsertSQL(cols, false), nil
}

func (m *tableMeta) lwwConflictFastSQL() string {
	return m.lwwCachedSQL("lww-conflict-fast", func() string {
		return buildLWWConflictFastSQL(m)
	})
}

func (m *tableMeta) lwwConflictRowSQL() string {
	return m.lwwCachedSQL("lww-conflict-row", func() string {
		return buildLWWConflictRowSQL(m)
	})
}

func buildLWWInsertOnlySQL(m *tableMeta, cols []string, fast bool) string {
	quotedCols := make([]string, len(cols))
	selectExprs := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = pgx.Identifier{c}.Sanitize()
		selectExprs[i] = fidelityLWWColExpr(c, fast)
	}
	if fast {
		return fmt.Sprintf(
			"WITH last AS (SELECT row_data, commit_no, seq FROM (%s) l WHERE l.op <> 'D'), "+
				"ins AS (INSERT INTO %s (%s)%s SELECT %s FROM last l, jsonb_populate_record(NULL::%s, l.row_data) r ORDER BY l.commit_no, l.seq ON CONFLICT (%s) DO NOTHING RETURNING tableoid, ctid), "+
				"saved AS (INSERT INTO hs_lww_ins (rel, tid) SELECT tableoid, ctid FROM ins) "+
				"SELECT (SELECT count(*) FROM last), (SELECT count(*) FROM ins)",
			m.stageCollapse().lwwLastPerKey("op", "row_data", "commit_no", "seq"),
			m.quoted,
			strings.Join(quotedCols, ", "),
			m.overridingClause(cols),
			strings.Join(selectExprs, ", "),
			m.quoted,
			strings.Join(m.pkQuoted, ", "),
		)
	}
	return fmt.Sprintf(
		"INSERT INTO %s (%s)%s SELECT %s FROM jsonb_populate_record(NULL::%s, $1::jsonb) AS r ON CONFLICT (%s) DO NOTHING",
		m.quoted,
		strings.Join(quotedCols, ", "),
		m.overridingClause(cols),
		strings.Join(selectExprs, ", "),
		m.quoted,
		strings.Join(m.pkQuoted, ", "),
	)
}

func buildLWWUpsertSQL(m *tableMeta, cols []string, fast bool) string {
	quotedCols := make([]string, len(cols))
	selectExprs := make([]string, len(cols))
	setExprs := make([]string, 0, len(cols))
	for i, c := range cols {
		q := pgx.Identifier{c}.Sanitize()
		quotedCols[i] = q
		selectExprs[i] = fidelityLWWColExpr(c, fast)
		if m.updatable(c) {
			setExprs = append(setExprs, q+" = EXCLUDED."+q)
		}
	}
	var b strings.Builder
	if fast {
		b.WriteString("WITH last AS (SELECT row_data, commit_no, seq FROM (" + m.stageCollapse().lwwLastPerKey("op", "row_data", "commit_no", "seq") + ") l WHERE l.op <> 'D') ")
		fmt.Fprintf(&b, "INSERT INTO %s AS t (%s)%s SELECT %s FROM last l, jsonb_populate_record(NULL::%s, l.row_data) r ORDER BY l.commit_no, l.seq ON CONFLICT (%s) ",
			m.quoted,
			strings.Join(quotedCols, ", "),
			m.overridingClause(cols),
			strings.Join(selectExprs, ", "),
			m.quoted,
			strings.Join(m.pkQuoted, ", "))
	} else {
		fmt.Fprintf(&b, "INSERT INTO %s AS t (%s)%s SELECT %s FROM jsonb_populate_record(NULL::%s, $1::jsonb) AS r ON CONFLICT (%s) ",
			m.quoted,
			strings.Join(quotedCols, ", "),
			m.overridingClause(cols),
			strings.Join(selectExprs, ", "),
			m.quoted,
			strings.Join(m.pkQuoted, ", "))
	}
	if len(setExprs) == 0 {
		b.WriteString("DO NOTHING")
	} else {
		b.WriteString("DO UPDATE SET ")
		b.WriteString(strings.Join(setExprs, ", "))
		// updated_by compares as text in COLLATE "C" (unsigned byte order) so
		// every node agrees on ties regardless of database locale.
		b.WriteString(` WHERE (EXCLUDED.updated_at, EXCLUDED.updated_by COLLATE "C") > (t.updated_at, t.updated_by COLLATE "C")`)
	}
	return b.String()
}

func lwwConflictInsertTail(m *tableMeta, excludeInserted bool) string {
	left := make([]string, len(m.pkQuoted))
	right := make([]string, len(m.pkQuoted))
	for i, q := range m.pkQuoted {
		left[i] = "t." + q
		right[i] = fmt.Sprintf("i.k%d", i)
	}
	exclude := ""
	if excludeInserted {
		// Skip rows this batch just inserted via ON CONFLICT DO NOTHING so
		// DEFAULT or GENERATED columns never produce phantom conflicts.
		exclude = "\n   WHERE NOT EXISTS (SELECT 1 FROM hs_lww_ins x WHERE x.rel = t.tableoid AND x.tid = t.ctid)"
	}
	// updated_by compares as text in COLLATE "C" (unsigned byte order) so every
	// node agrees on ties regardless of database locale; a tie keeps the local
	// row and is still logged because the row contents differ.
	//
	// The local rows are read FOR UPDATE and the upsert follows in the same
	// transaction, so the decision is made against the row the upsert will
	// compare with. Without the lock, two batches for the same key (two stores
	// pushing at once) both read the committed pre-update row under READ
	// COMMITTED: both logged incoming_won against it, and the loser's write,
	// later rejected by the upsert's WHERE, was never recorded as losing. With
	// the lock the second batch waits, then reads the first batch's committed
	// row.
	return fmt.Sprintf(`,
loc AS MATERIALIZED (
  SELECT i.pk, i.origin, i.row_data, i.inc_row, i.updated_at AS i_at, i.updated_by AS i_by,
         to_jsonb(t) AS local_row, t.updated_at AS l_at, t.updated_by AS l_by
    FROM inc i
    JOIN %s AS t ON (%s) = (%s)%s
     FOR UPDATE OF t
)
INSERT INTO hs_conflict_log (table_name, pk, origin, decision, local_row, incoming)
SELECT $1, pk, origin,
       CASE WHEN (i_at, i_by COLLATE "C") > (l_at, l_by COLLATE "C")
            THEN 'incoming_won' ELSE 'local_won' END,
       local_row, row_data
  FROM loc
 WHERE inc_row IS DISTINCT FROM local_row
RETURNING decision`,
		m.quoted, strings.Join(left, ", "), strings.Join(right, ", "), exclude)
}

func buildLWWConflictFastSQL(m *tableMeta) string {
	keySelects := make([]string, len(m.pkQuoted))
	for i, q := range m.pkQuoted {
		keySelects[i] = fmt.Sprintf("r.%s AS k%d", q, i)
	}
	return fmt.Sprintf(
		"WITH last AS ("+
			m.stageCollapse().lwwLastPerKey("pk", "origin", "row_data")+
			"), inc AS ("+
			"SELECT l.pk, l.origin, l.row_data, r.updated_at, r.updated_by, to_jsonb(r) AS inc_row, %s "+
			"FROM last l, LATERAL jsonb_populate_record(NULL::%s, l.row_data) r"+
			")",
		strings.Join(keySelects, ", "), m.quoted) + lwwConflictInsertTail(m, true)
}

func buildLWWConflictRowSQL(m *tableMeta) string {
	keySelects := make([]string, len(m.pkQuoted))
	for i, q := range m.pkQuoted {
		keySelects[i] = fmt.Sprintf("r.%s AS k%d", q, i)
	}
	// origin comes directly from the sequential cursor (hs_apply_cursor) as $2.
	return fmt.Sprintf(
		"WITH inc AS ("+
			"SELECT $3::jsonb AS pk, $2::text AS origin, $4::jsonb AS row_data, "+
			"r.updated_at, r.updated_by, to_jsonb(r) AS inc_row, %s "+
			"FROM jsonb_populate_record(NULL::%s, $4::jsonb) AS r"+
			")",
		strings.Join(keySelects, ", "), m.quoted) + lwwConflictInsertTail(m, false)
}

func logLWWConflictsFast(ctx context.Context, tx pgx.Tx, tableName, stmt string, tally *conflictTally) error {
	rows, err := tx.Query(ctx, stmt, tableName)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var decision string
		if err := rows.Scan(&decision); err != nil {
			return fmt.Errorf("scan conflict decision: %w", err)
		}
		tally.add(tableName, decision, 1)
	}
	return rows.Err()
}

func logLWWConflictRow(ctx context.Context, tx pgx.Tx, tableName, stmt, origin, pk, rowData string, tally *conflictTally) error {
	rows, err := tx.Query(ctx, stmt, tableName, origin, pk, rowData)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var decision string
		if err := rows.Scan(&decision); err != nil {
			return fmt.Errorf("scan conflict decision: %w", err)
		}
		tally.add(tableName, decision, 1)
	}
	return rows.Err()
}
