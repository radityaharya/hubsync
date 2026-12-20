package apply

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var (
	tablesInStageSQL = sqlfs.Must("apply_tables_in_stage.sql")
	stageProfileSQL  = sqlfs.Must("apply_stage_profile.sql")
	stageKeysSQL     = sqlfs.Must("apply_stage_keys.sql")
)

// applyStagedBatch chooses the fast path per table (set-based collapse) and
// falls back to the sequential path for tables with a secondary unique or
// exclusion constraint, tables with deletes that have incoming immediate FK
// delete actions (CASCADE, SET NULL, SET DEFAULT, RESTRICT, or non-deferrable
// NO ACTION), or when key sets differ between rows of a table in the same
// batch. If any table needs the sequential path the WHOLE batch is applied
// sequentially, all tables in commit order: a sequential parent's replayed
// DELETE would otherwise cascade away rows that a fast child table wrote for a
// later transaction (D-028.1).
func (a *Applier) applyStagedBatch(ctx context.Context, tx pgx.Tx, futureCutoff time.Time, cfgVer string) (string, *conflictTally, error) {
	tally := newConflictTally()
	if a.forceSequential {
		tables, err := stagedTables(ctx, tx)
		if err != nil {
			return "", tally, err
		}
		if len(tables) == 0 {
			return "sequential", tally, nil
		}
		if err := a.applySequentialWithTally(ctx, tx, tables, tally, futureCutoff, cfgVer); err != nil {
			return "", tally, err
		}
		tally.markSequential(tables...)
		return "sequential", tally, nil
	}
	tables, profiles, stagedKeys, err := readStaged(ctx, tx)
	if err != nil {
		return "", tally, err
	}
	if len(tables) == 0 {
		return "fast", tally, nil
	}

	type fastPlan struct {
		name           string
		upsertSQL      string
		deleteSQL      string
		hasDelete      bool
		lww            bool
		lwwInsertSQL   string
		lwwConflictSQL string
	}
	var fastPlans []fastPlan
	needSequential := false
	for _, name := range tables {
		meta, err := a.metaFor(ctx, tx, name, cfgVer)
		if err != nil {
			return "", tally, err
		}
		prof := profiles[name]
		if prof == nil {
			prof = &stageProfile{}
		}
		if err := validateStagedTable(meta, name, prof, stagedKeys[name]); err != nil {
			return "", tally, err
		}
		keys, keySets := prof.keys, prof.keySets
		hasDelete := prof.hasDelete
		if meta.LWW {
			if hasDelete {
				pk, err := stagedDeletePK(ctx, tx, name)
				if err != nil {
					return "", tally, err
				}
				return "", tally, lwwDeleteError(name, pk)
			}
			if err := checkLWWIncomingColumns(ctx, tx, name); err != nil {
				return "", tally, err
			}
			if err := checkLWWFutureRows(ctx, tx, name, futureCutoff); err != nil {
				return "", tally, err
			}
		}
		if meta.secondaryConstraint || keySets > 1 || (hasDelete && meta.incomingFKDeleteAction) {
			needSequential = true
			continue
		}
		var upsertSQL string
		var lwwInsertSQL string
		var lwwConflictSQL string
		if keySets == 1 {
			cols := writableForKeys(meta, keys)
			if len(cols) == 0 {
				return "", tally, fmt.Errorf("%w: row has no writable columns", wire.ErrApplyFailed)
			}
			if meta.LWW {
				lwwInsertSQL = meta.lwwInsertOnlySQL(cols, true)
				upsertSQL = meta.lwwUpsertSQL(cols, true)
				lwwConflictSQL = meta.lwwConflictFastSQL()
			} else {
				upsertSQL = meta.fastUpsertSQL(cols)
			}
		}
		fastPlans = append(fastPlans, fastPlan{
			name:           name,
			upsertSQL:      upsertSQL,
			deleteSQL:      meta.fastDeleteSQL,
			hasDelete:      hasDelete,
			lww:            meta.LWW,
			lwwInsertSQL:   lwwInsertSQL,
			lwwConflictSQL: lwwConflictSQL,
		})
	}

	if needSequential {
		if err := a.applySequentialWithTally(ctx, tx, tables, tally, futureCutoff, cfgVer); err != nil {
			return "", tally, err
		}
		tally.markSequential(tables...)
		return "sequential", tally, nil
	}

	// Spec section 8, "Apply transaction": step 1 runs the deletes of every
	// table, step 2 the upserts. Interleaving them per table would let a
	// later table's DELETE cascade (ON DELETE CASCADE) away rows an earlier
	// table's upsert had just written.
	for _, fp := range fastPlans {
		if fp.lww || !fp.hasDelete {
			continue
		}
		if _, err := tx.Exec(ctx, fp.deleteSQL, fp.name); err != nil {
			if isFastConflict(err) {
				return a.fallbackSequential(ctx, tx, tables, futureCutoff, cfgVer)
			}
			return "", tally, fmt.Errorf("apply: table %s: %w", fp.name, err)
		}
	}
	for _, fp := range fastPlans {
		if fp.lww {
			if fp.upsertSQL == "" {
				continue
			}
			// Insert brand-new keys first and record their (tableoid, ctid) in
			// hs_lww_ins so concurrent inserters block on the unique index lock
			// and then see the committed winner in logLWWConflictsFast, while
			// rows inserted by this batch are skipped.
			if _, err := tx.Exec(ctx, lwwClearInsSQL); err != nil {
				return "", tally, fmt.Errorf("apply: table %s: %w", fp.name, err)
			}
			var stagedCount, insertedCount int64
			if err := tx.QueryRow(ctx, fp.lwwInsertSQL, fp.name).Scan(&stagedCount, &insertedCount); err != nil {
				if isFastConflict(err) {
					return a.fallbackSequential(ctx, tx, tables, futureCutoff, cfgVer)
				}
				return "", tally, fmt.Errorf("apply: table %s: %w", fp.name, err)
			}
			if insertedCount == stagedCount {
				continue
			}
			if err := logLWWConflictsFast(ctx, tx, fp.name, fp.lwwConflictSQL, tally); err != nil {
				if isFastConflict(err) {
					return a.fallbackSequential(ctx, tx, tables, futureCutoff, cfgVer)
				}
				return "", tally, fmt.Errorf("apply: table %s: %w", fp.name, err)
			}
			if _, err := tx.Exec(ctx, fp.upsertSQL, fp.name); err != nil {
				if isFastConflict(err) {
					return a.fallbackSequential(ctx, tx, tables, futureCutoff, cfgVer)
				}
				return "", tally, fmt.Errorf("apply: table %s: %w", fp.name, err)
			}
			continue
		}
		if fp.upsertSQL != "" {
			if _, err := tx.Exec(ctx, fp.upsertSQL, fp.name); err != nil {
				if isFastConflict(err) {
					return a.fallbackSequential(ctx, tx, tables, futureCutoff, cfgVer)
				}
				return "", tally, fmt.Errorf("apply: table %s: %w", fp.name, err)
			}
		}
	}
	return "fast", tally, nil
}

func (a *Applier) fallbackSequential(ctx context.Context, tx pgx.Tx, allTables []string, futureCutoff time.Time, cfgVer string) (string, *conflictTally, error) {
	if _, err := tx.Exec(ctx, rollbackSavepointSQL); err != nil {
		return "", newConflictTally(), fmt.Errorf("apply: rollback to savepoint: %w", err)
	}
	a.invalidateTables()
	tally := newConflictTally()
	if err := a.applySequentialWithTally(ctx, tx, allTables, tally, futureCutoff, cfgVer); err != nil {
		return "", tally, err
	}
	tally.markSequential(allTables...)
	return "fallback", tally, nil
}

func isFastConflict(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return pgErr.Code == "23505" || pgErr.Code == "23P01" || pgErr.Code == "23503"
}

func stagedTables(ctx context.Context, tx pgx.Tx) ([]string, error) {
	rows, err := tx.Query(ctx, tablesInStageSQL)
	if err != nil {
		return nil, fmt.Errorf("apply: list staged tables: %w", err)
	}
	return scanStagedTables(rows)
}

func scanStagedTables(rows pgx.Rows) ([]string, error) {
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("apply: scan staged table: %w", err)
		}
		tables = append(tables, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("apply: list staged tables: %w", err)
	}
	return tables, nil
}

// stageProfile is what one scan of hs_stage says about a table's staged rows.
type stageProfile struct {
	invalidObject bool
	invalidOp     string
	hasDelete     bool
	keySets       int      // distinct key sets among non-delete rows: 0, 1, or 2 meaning two or more
	keys          []string // the key set when keySets == 1
}

// readStaged lists the staged tables, their profiles and their distinct column
// keys: three scans of hs_stage sent as one pipelined batch, however many tables
// the batch touches. The results are read in the order the statements were
// queued.
func readStaged(ctx context.Context, tx pgx.Tx) ([]string, map[string]*stageProfile, map[string][]string, error) {
	var b pgx.Batch
	b.Queue(tablesInStageSQL)
	b.Queue(stageProfileSQL)
	b.Queue(stageKeysSQL)
	br := tx.SendBatch(ctx, &b)
	defer func() { _ = br.Close() }()

	rows, err := br.Query()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("apply: list staged tables: %w", err)
	}
	tables, err := scanStagedTables(rows)
	if err != nil {
		return nil, nil, nil, err
	}
	rows, err = br.Query()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("apply: profile staged rows: %w", err)
	}
	profiles, err := scanStageProfiles(rows)
	if err != nil {
		return nil, nil, nil, err
	}
	rows, err = br.Query()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("apply: read staged columns: %w", err)
	}
	staged, err := scanStageKeys(rows)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := br.Close(); err != nil {
		return nil, nil, nil, fmt.Errorf("apply: read staged rows: %w", err)
	}
	return tables, profiles, staged, nil
}

func scanStageProfiles(rows pgx.Rows) (map[string]*stageProfile, error) {
	defer rows.Close()
	profiles := make(map[string]*stageProfile)
	for rows.Next() {
		var (
			name   string
			op     *string
			count  int
			keyset *string
			p      stageProfile
		)
		if err := rows.Scan(&name, &p.invalidObject, &op, &p.hasDelete, &count, &keyset); err != nil {
			return nil, fmt.Errorf("apply: scan staged profile: %w", err)
		}
		if op != nil {
			p.invalidOp = *op
		}
		p.keySets = count
		if count == 1 && keyset != nil {
			if err := json.Unmarshal([]byte(*keyset), &p.keys); err != nil {
				return nil, fmt.Errorf("apply: decode staged keyset: %w", err)
			}
		}
		profiles[name] = &p
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("apply: profile staged rows: %w", err)
	}
	return profiles, nil
}

func scanStageKeys(rows pgx.Rows) (map[string][]string, error) {
	defer rows.Close()
	staged := make(map[string][]string)
	for rows.Next() {
		var name, k string
		if err := rows.Scan(&name, &k); err != nil {
			return nil, fmt.Errorf("apply: scan staged column: %w", err)
		}
		staged[name] = append(staged[name], k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("apply: read staged columns: %w", err)
	}
	return staged, nil
}

// validateStagedTable reports the first problem in a table's staged rows, in
// the order the per-table probes used to run: a malformed row object, an
// unknown column (smallest name first), an invalid op.
func validateStagedTable(meta *tableMeta, tableName string, prof *stageProfile, stagedKeys []string) error {
	if prof.invalidObject {
		return fmt.Errorf("%w: table %s: invalid row object", wire.ErrBadBatch, tableName)
	}
	unknown := ""
	for _, k := range stagedKeys {
		if _, ok := meta.localSet[k]; ok {
			continue
		}
		if unknown == "" || k < unknown {
			unknown = k
		}
	}
	if unknown != "" {
		return fmt.Errorf("%w: table %s: unknown column %q", wire.ErrSchemaMismatch, tableName, unknown)
	}
	if prof.invalidOp != "" {
		return fmt.Errorf("%w: invalid op %q", wire.ErrBadBatch, prof.invalidOp)
	}
	return nil
}

func writableForKeys(meta *tableMeta, keys []string) []string {
	present := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		present[k] = struct{}{}
	}
	cols := make([]string, 0, len(meta.writable))
	for _, c := range meta.writable {
		if _, ok := present[c]; ok {
			cols = append(cols, c)
		}
	}
	return cols
}

func (m *tableMeta) fastUpsertSQL(cols []string) string {
	sig := strings.Join(cols, "\x00")
	m.fastMu.RLock()
	q := m.fast[sig]
	m.fastMu.RUnlock()
	if q != "" {
		return q
	}
	q = buildFastUpsertSQL(m, cols)
	m.fastMu.Lock()
	if existing := m.fast[sig]; existing != "" {
		q = existing
	} else {
		m.fast[sig] = q
	}
	m.fastMu.Unlock()
	return q
}

// buildFastUpsertSQL writes the last staged row of every key. When the batch
// carries every key column and some column can be updated it is an UPDATE of the
// existing rows followed by an INSERT of the keys the UPDATE did not return, in
// one statement: INSERT ... ON CONFLICT DO UPDATE costs about 5 times more per
// row (a speculative insert and an index re-check for every row, 3 s against
// 0.7 s per 100k rows on postgres:18-alpine). A row deleted or inserted by a
// concurrent transaction in between is handled the same way as before: the
// UPDATE does not return it, so it is inserted, and a concurrent insert of the
// same key raises 23505, which sends the batch to the sequential path.
func buildFastUpsertSQL(m *tableMeta, cols []string) string {
	quotedCols := make([]string, len(cols))
	selectExprs := make([]string, len(cols))
	setExprs := make([]string, 0, len(cols))
	colIdx := make(map[string]int, len(cols))
	for i, c := range cols {
		q := pgx.Identifier{c}.Sanitize()
		quotedCols[i] = q
		selectExprs[i] = fidelityColExpr("r", c, "l.row_data")
		colIdx[c] = i
		if m.updatable(c) {
			setExprs = append(setExprs, q+" = EXCLUDED."+q)
		}
	}
	last := "WITH last AS (SELECT row_data, commit_no, seq FROM (" + m.stageCollapse().lastPerKey("op", "row_data", "commit_no", "seq") + ") l WHERE l.op <> 'D') "

	pkIdx := make([]int, len(m.pkCols))
	// INSERT ... ON CONFLICT checks NOT NULL and CHECK constraints on the
	// proposed row, defaults included, before it looks for the conflict; the
	// UPDATE half never builds that row. A partial row (omitted columns) is
	// therefore left to the INSERT form, which has the reference semantics.
	// A non-key GENERATED ALWAYS AS IDENTITY column is written by the INSERT but
	// never by the UPDATE, so its NOT NULL and CHECK would go unchecked for an
	// existing row: that table keeps the INSERT form too, and so does a table
	// with a BEFORE row trigger or a check on its key (apply_split_unsafe.sql).
	splittable := len(setExprs) > 0 && len(m.pkCols) > 0 && len(cols) == len(m.writable) &&
		!m.hasNonKeyIdentity(cols) && !m.splitUnsafe
	for i, c := range m.pkCols {
		j, ok := colIdx[c]
		if !ok {
			splittable = false
			break
		}
		pkIdx[i] = j
	}
	if !splittable {
		var b strings.Builder
		b.WriteString(last)
		fmt.Fprintf(&b, "INSERT INTO %s (%s)%s SELECT %s FROM last l, jsonb_populate_record(NULL::%s, l.row_data) r ORDER BY l.commit_no, l.seq ON CONFLICT (%s) ",
			m.quoted,
			strings.Join(quotedCols, ", "),
			m.overridingClause(cols),
			strings.Join(selectExprs, ", "),
			m.quoted,
			strings.Join(m.pkQuoted, ", "))
		if len(setExprs) == 0 {
			b.WriteString("DO NOTHING")
		} else {
			b.WriteString("DO UPDATE SET ")
			b.WriteString(strings.Join(setExprs, ", "))
		}
		return b.String()
	}

	// The rows CTE names its columns hs_c<i>, so a table column called seq or
	// commit_no cannot clash with the ordering columns.
	rowCols := make([]string, len(cols))
	xCols := make([]string, len(cols))
	updSet := make([]string, 0, len(cols))
	for i, c := range cols {
		rowCols[i] = fmt.Sprintf("%s AS hs_c%d", selectExprs[i], i)
		xCols[i] = fmt.Sprintf("x.hs_c%d", i)
		if m.updatable(c) {
			updSet = append(updSet, fmt.Sprintf("%s = x.hs_c%d", quotedCols[i], i))
		}
	}
	join := make([]string, len(pkIdx))
	ret := make([]string, len(pkIdx))
	anti := make([]string, len(pkIdx))
	for i, j := range pkIdx {
		join[i] = fmt.Sprintf("t.%s = x.hs_c%d", quotedCols[j], j)
		ret[i] = fmt.Sprintf("t.%s AS hs_k%d", quotedCols[j], i)
		anti[i] = fmt.Sprintf("u.hs_k%d = x.hs_c%d", i, j)
	}
	var b strings.Builder
	b.WriteString(last[:len(last)-1])
	fmt.Fprintf(&b, ", rows AS MATERIALIZED (SELECT l.commit_no, l.seq, %s FROM last l, jsonb_populate_record(NULL::%s, l.row_data) r)",
		strings.Join(rowCols, ", "), m.quoted)
	fmt.Fprintf(&b, ", upd AS (UPDATE %s AS t SET %s FROM rows x WHERE %s RETURNING %s) ",
		m.quoted, strings.Join(updSet, ", "), strings.Join(join, " AND "), strings.Join(ret, ", "))
	fmt.Fprintf(&b, "INSERT INTO %s (%s)%s SELECT %s FROM rows x WHERE NOT EXISTS (SELECT 1 FROM upd u WHERE %s) ORDER BY x.commit_no, x.seq",
		m.quoted,
		strings.Join(quotedCols, ", "),
		m.overridingClause(cols),
		strings.Join(xCols, ", "),
		strings.Join(anti, " AND "))
	return b.String()
}

func buildFastDeleteSQL(m *tableMeta) string {
	selectExprs := make([]string, len(m.pkQuoted))
	leftCols := make([]string, len(m.pkQuoted))
	rightCols := make([]string, len(m.pkQuoted))
	for i, q := range m.pkQuoted {
		selectExprs[i] = "r." + q
		leftCols[i] = "t." + q
		rightCols[i] = "x." + q
	}
	// Any staged delete means the pre-batch row must go before the final
	// upsert: replaying delete then insert yields a fresh row whose omitted
	// columns take their defaults, whereas an upsert over the old row would
	// keep the old values for columns missing from a partial row object.
	return fmt.Sprintf(
		"DELETE FROM %s AS t USING ("+
			"SELECT DISTINCT %s FROM ("+
			"SELECT pk FROM hs_stage WHERE table_name = $1 AND op = 'D'"+
			") d, LATERAL jsonb_to_record(d.pk) AS r(%s)"+
			") AS x WHERE (%s) = (%s)",
		m.quoted,
		strings.Join(selectExprs, ", "),
		m.pkRecordDef,
		strings.Join(leftCols, ", "),
		strings.Join(rightCols, ", "))
}
