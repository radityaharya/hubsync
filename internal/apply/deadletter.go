package apply

// Dead-letter apply path (spec section 8 "Failed batches", test T-APPLY-5).
//
// When hs_meta on_row_error is dead_letter and a batch fails with an error
// classified apply_failed (not schema_mismatch, bad_batch or a transient
// database/transport error, which stay retryable as before), the applier does
// not roll back the whole batch. Only SQLSTATE class 23 failures from the
// forced deferred-constraint check are dead-letterable; other errors from
// that check abort bisection and roll the whole batch back. It bisects the
// batch by transaction (all
// staged rows with the same commit_no; a batch has one channel), writing each
// failing transaction WHOLE to hs_dead_letter in wire row shape and applying
// the remaining transactions in commit_no order. A transaction is never
// partly applied: every candidate range runs inside SAVEPOINT hs_bisect and is
// rolled back to it on failure, with an inner SAVEPOINT hs_fast around
// applyStagedBatch so fast-path sequential fallback preserves hs_stage and
// deferred constraints. Deferred foreign keys are forced with
// SET CONSTRAINTS <each deferrable f/u/x constraint> IMMEDIATE at the end of
// each successful range, then set back ALL DEFERRED, so a violation is
// attributed to the transaction that caused it. Only permanent tables in
// schemas the applier role can resolve are included: pg_temp_* belongs to
// individual sessions (SET CONSTRAINTS on another session's temp constraint
// fails with permission denied) and unrelated inaccessible schemas must not
// break attribution. Only f/u/x constraints are set
// (not ALL), so constraint triggers such as the commit ticket are not fired
// early (spec section 5). A transaction whose deferred
// constraint depends on a dead-lettered or not-yet-applied transaction will
// therefore also fail and be dead-lettered whole: a dead letter can cascade.
// Relay rows are written after bisection from only the applied transactions.
//
// The whole batch is still ONE database transaction: the hs_applied_batch row,
// the applied data, the dead-letter rows (if any) and relay rows commit
// together, and are acknowledged as applied. A batch with more than
// DeadLetterCap failing transactions (default 64), or a non-apply_failed or
// non-integrity deferred-constraint failure while bisecting, reverts to block
// behaviour: the whole batch rolls back and the error is returned as before.
//
// Mode is read from hs_meta key on_row_error (or the Options.OnRowError hook),
// cached for 10 s using the injected clock. Values block and dead_letter are
// accepted; any other value behaves as block and logs a WARN. A hook read
// error is returned (block never dead-letters on uncertainty).
//
// Result stays the string type the wire callers switch on; the number of
// dead-lettered transactions of the last successful Apply is available from
// Applier.LastDeadLettered().

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"hubsync/internal/logging"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

const (
	rowErrorBlock      = "block"
	rowErrorDeadLetter = "dead_letter"

	defaultDeadLetterCap    = 64
	rowErrorCacheTTL        = 10 * time.Second
	maxDeadLetterErrorRunes = 1000
)

var (
	onRowErrorSQL       = sqlfs.Must("apply_deadletter_on_row_error.sql")
	deadLetterInsertSQL = sqlfs.Must("apply_deadletter_insert.sql")
	snapshotStageSQL    = sqlfs.Must("apply_deadletter_snapshot_stage.sql")
	clearStageSQL       = sqlfs.Must("apply_deadletter_clear_stage.sql")
	loadStageSQL        = sqlfs.Must("apply_deadletter_load_stage.sql")
	commitNosSQL        = sqlfs.Must("apply_deadletter_commit_nos.sql")
	deadLetterRowsSQL   = sqlfs.Must("apply_deadletter_rows.sql")
	deadLetterTablesSQL = sqlfs.Must("apply_deadletter_tables.sql")
	checkConstraintsSQL = sqlfs.Must("apply_deadletter_check_constraints.sql")
	releaseSavepointSQL = sqlfs.Must("apply_deadletter_release_savepoint.sql")
	bisectSavepointSQL  = sqlfs.Must("apply_deadletter_bisect_savepoint.sql")
	bisectRollbackSQL   = sqlfs.Must("apply_deadletter_bisect_rollback.sql")
	bisectReleaseSQL    = sqlfs.Must("apply_deadletter_bisect_release.sql")
	closeApplyCursorSQL = sqlfs.Must("apply_deadletter_close_cursor.sql")
)

var errDeadLetterCapExceeded = errors.New("apply: dead letter transaction cap exceeded")

// deadLetterState is the per-Applier row-error mode cache and last result
// count. Mutexes keep concurrent apply workers safe.
type deadLetterState struct {
	mu        sync.Mutex
	mode      string
	modeAt    time.Time
	hasMode   bool
	lastCount int
}

type deadLetterItem struct {
	commitNo    int64
	tables      []string
	errText     string
	futureTable string
	futureCount int64
}

// defaultOnRowError reads hs_meta key on_row_error. A missing key means block.
func defaultOnRowError(ctx context.Context, tx pgx.Tx) (string, error) {
	var v string
	err := tx.QueryRow(ctx, onRowErrorSQL).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return rowErrorBlock, nil
	}
	if err != nil {
		return "", fmt.Errorf("apply: read on_row_error: %w", err)
	}
	return v, nil
}

// rowErrorMode returns the effective on_row_error mode, cached for 10 s.
func (a *Applier) rowErrorMode(ctx context.Context, tx pgx.Tx) (string, error) {
	now := a.clk.Now()
	a.dl.mu.Lock()
	if a.dl.hasMode && !now.Before(a.dl.modeAt) && now.Sub(a.dl.modeAt) < rowErrorCacheTTL {
		mode := a.dl.mode
		a.dl.mu.Unlock()
		return mode, nil
	}
	if a.dl.hasMode && now.Before(a.dl.modeAt) && a.dl.modeAt.Sub(now) < rowErrorCacheTTL {
		mode := a.dl.mode
		a.dl.mu.Unlock()
		return mode, nil
	}
	a.dl.mu.Unlock()

	mode, err := a.onRowError(ctx, tx)
	if err != nil {
		return "", fmt.Errorf("apply: on_row_error: %w", err)
	}
	switch mode {
	case rowErrorBlock, rowErrorDeadLetter:
	default:
		a.log.Warn("unknown on_row_error value; using block", "value", mode)
		mode = rowErrorBlock
	}
	a.dl.mu.Lock()
	a.dl.mode = mode
	a.dl.modeAt = a.clk.Now()
	a.dl.hasMode = true
	a.dl.mu.Unlock()
	return mode, nil
}

func (a *Applier) resetDeadLettered() {
	a.dl.mu.Lock()
	a.dl.lastCount = 0
	a.dl.mu.Unlock()
}

// LastDeadLettered returns the number of transactions dead-lettered by the
// last completed Apply call.
func (a *Applier) LastDeadLettered() int {
	a.dl.mu.Lock()
	defer a.dl.mu.Unlock()
	return a.dl.lastCount
}

func (a *Applier) recordDeadLettered(h *wire.Header, peer string, items []deadLetterItem) {
	if len(items) == 0 {
		return
	}
	a.dl.mu.Lock()
	a.dl.lastCount = len(items)
	a.dl.mu.Unlock()
	if a.deadLetterCounter != nil {
		a.deadLetterCounter.WithLabelValues(h.Channel).Add(float64(len(items)))
	}
	for _, item := range items {
		a.log.Warn("transaction dead-lettered",
			logging.KeyPeer, peer,
			logging.KeyBatchID, h.BatchID.String(),
			logging.KeyChannel, h.Channel,
			"commit_no", item.commitNo,
			"tables", strings.Join(item.tables, ","),
			"error", item.errText)
	}
}

// isDeadLetterable reports whether err is classified apply_failed, i.e. a
// permanent row/apply failure. schema_mismatch, bad_batch and transient
// database errors are not dead-letterable and keep their existing handling.
// A bisectFatalError aborts the whole batch instead of dead-lettering.
func isDeadLetterable(err error) bool {
	if err == nil {
		return false
	}
	var fatal *bisectFatalError
	if errors.As(err, &fatal) {
		return false
	}
	status, _ := wire.Status(classifyError(err))
	return status == http.StatusUnprocessableEntity
}

// deadLetterErrorText returns a value-free description of a dead-lettered
// transaction's error. PgError messages and details can contain row values, so
// only the SQLSTATE and constraint name are kept; other apply errors may embed
// primary keys, so only the sentinel is recorded.
func deadLetterErrorText(err error) string {
	if err == nil {
		return "apply: apply_failed"
	}
	if errors.Is(err, ErrFutureTimestamp) {
		return "apply: future_updated_at"
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		s := "apply: postgres " + pgErr.Code
		if pgErr.ConstraintName != "" {
			s += " constraint " + pgErr.ConstraintName
		}
		return truncateDeadLetterRunes(s)
	}
	return "apply: apply_failed"
}

func truncateDeadLetterRunes(s string) string {
	if utf8.RuneCountInString(s) <= maxDeadLetterErrorRunes {
		return s
	}
	return string([]rune(s)[:maxDeadLetterErrorRunes])
}

type bisectFatalError struct{ err error }

func (e *bisectFatalError) Error() string { return e.err.Error() }
func (e *bisectFatalError) Unwrap() error { return e.err }

// bisectFailures locates every failing transaction index in [0, n). tryRange
// applies transactions lo..hi inclusive and returns nil when all of them
// applied (changes kept), a normal error when the range failed (its changes
// already rolled back), or a *bisectFatalError to abort immediately. Finding
// more than maxFails failures aborts with errDeadLetterCapExceeded.
func bisectFailures(n, maxFails int, tryRange func(lo, hi int) error) ([]int, error) {
	if n <= 0 {
		return nil, nil
	}
	if maxFails < 0 {
		maxFails = 0
	}
	var fails []int
	var walk func(lo, hi int) error
	walk = func(lo, hi int) error {
		err := tryRange(lo, hi)
		if err == nil {
			return nil
		}
		var fatal *bisectFatalError
		if errors.As(err, &fatal) {
			return err
		}
		if lo == hi {
			fails = append(fails, lo)
			if len(fails) > maxFails {
				return errDeadLetterCapExceeded
			}
			return nil
		}
		mid := lo + (hi-lo)/2
		if err := walk(lo, mid); err != nil {
			return err
		}
		return walk(mid+1, hi)
	}
	if err := walk(0, n-1); err != nil {
		return nil, err
	}
	return fails, nil
}

func (t *conflictTally) merge(o *conflictTally) {
	if t == nil || o == nil {
		return
	}
	for table, decisions := range o.counts {
		for decision, n := range decisions {
			t.add(table, decision, n)
		}
	}
}

func checkDeferredConstraints(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, checkConstraintsSQL); err != nil {
		return classifyDeferredConstraintError(err)
	}
	return nil
}

// classifyDeferredConstraintError keeps SQLSTATE class 23 (integrity constraint
// violation, for example a deferred FK or CHECK) dead-letterable, while any
// other failure of the forced constraint check (undefined constraint race,
// permission error, cancellation) aborts bisection so the whole batch rolls
// back and retries as in block mode. Only real data integrity failures are a
// property of a transaction that dead-lettering can isolate.
func classifyDeferredConstraintError(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && strings.HasPrefix(pgErr.Code, "23") {
		return err
	}
	return &bisectFatalError{err: err}
}

// applyDeadLettered runs the bisection, records dead-letter rows and relays
// applied rows for a batch that failed as a whole with rootErr. It must be
// called after rolling back and releasing the whole-batch savepoint hs_fast.
func (a *Applier) applyDeadLettered(ctx context.Context, tx pgx.Tx, h *wire.Header, rootErr error, futureCutoff time.Time, cfgVer string) (string, *conflictTally, []relayCount, []deadLetterItem, error) {
	failTally := newConflictTally()
	if _, err := tx.Exec(ctx, snapshotStageSQL); err != nil {
		return "", failTally, nil, nil, fmt.Errorf("apply: snapshot staged rows: %w", err)
	}
	txnos, err := readCommitNos(ctx, tx)
	if err != nil {
		return "", failTally, nil, nil, err
	}
	if len(txnos) == 0 {
		return "", failTally, nil, nil, rootErr
	}

	leafErrs := make(map[int]error)
	var applied []int64

	rollbackRelease := func() error {
		if _, err := tx.Exec(ctx, bisectRollbackSQL); err != nil {
			return &bisectFatalError{err: fmt.Errorf("apply: rollback dead-letter savepoint: %w", err)}
		}
		if _, err := tx.Exec(ctx, bisectReleaseSQL); err != nil {
			return &bisectFatalError{err: fmt.Errorf("apply: release dead-letter savepoint: %w", err)}
		}
		return nil
	}
	abortFatal := func(wrap string, cause error) error {
		if rerr := rollbackRelease(); rerr != nil {
			return rerr
		}
		return &bisectFatalError{err: fmt.Errorf("%s: %w", wrap, cause)}
	}

	tryRange := func(lo, hi int) error {
		if _, err := tx.Exec(ctx, bisectSavepointSQL); err != nil {
			return &bisectFatalError{err: fmt.Errorf("apply: dead-letter savepoint: %w", err)}
		}
		if _, err := tx.Exec(ctx, clearStageSQL); err != nil {
			return abortFatal("apply: clear staged rows", err)
		}
		if _, err := tx.Exec(ctx, loadStageSQL, txnos[lo:hi+1]); err != nil {
			return abortFatal("apply: load staged rows", err)
		}
		if _, err := tx.Exec(ctx, deferConstraintsSQL); err != nil {
			return abortFatal("apply: defer constraints", err)
		}
		// Nested savepoint for applyStagedBatch's fast-path fallback:
		// fallbackSequential rolls back to hs_fast so hs_stage (loaded with
		// txnos[lo:hi+1]) and SET CONSTRAINTS ALL DEFERRED survive. Rolling
		// back or releasing hs_bisect destroys hs_fast automatically.
		if _, err := tx.Exec(ctx, savepointSQL); err != nil {
			return abortFatal("apply: dead-letter fast savepoint", err)
		}

		_, tally, applyErr := a.applyStagedBatch(ctx, tx, futureCutoff, cfgVer)
		if isStaleCatalogError(applyErr) {
			a.invalidateTables()
		}
		if applyErr == nil {
			applyErr = checkDeferredConstraints(ctx, tx)
		}
		if applyErr != nil {
			if rerr := rollbackRelease(); rerr != nil {
				return rerr
			}
			var fatal *bisectFatalError
			if errors.As(applyErr, &fatal) {
				return applyErr
			}
			if isDeadLetterable(applyErr) {
				if lo == hi {
					leafErrs[lo] = applyErr
				}
				return applyErr
			}
			return &bisectFatalError{err: applyErr}
		}
		if _, err := tx.Exec(ctx, bisectReleaseSQL); err != nil {
			return &bisectFatalError{err: fmt.Errorf("apply: release dead-letter savepoint: %w", err)}
		}
		failTally.merge(tally)
		for i := lo; i <= hi; i++ {
			applied = append(applied, txnos[i])
		}
		return nil
	}

	fails, bErr := bisectFailures(len(txnos), a.deadLetterCap, tryRange)
	if bErr != nil {
		if errors.Is(bErr, errDeadLetterCapExceeded) {
			return "", failTally, nil, nil, rootErr
		}
		var fatal *bisectFatalError
		if errors.As(bErr, &fatal) {
			return "", failTally, nil, nil, fatal.err
		}
		return "", failTally, nil, nil, bErr
	}

	var items []deadLetterItem
	for _, idx := range fails {
		commitNo := txnos[idx]
		leafErr := leafErrs[idx]
		if leafErr == nil {
			leafErr = rootErr
		}
		var rowsJSON string
		if err := tx.QueryRow(ctx, deadLetterRowsSQL, commitNo).Scan(&rowsJSON); err != nil {
			return "", failTally, nil, nil, fmt.Errorf("apply: dead-letter rows commit %d: %w", commitNo, err)
		}
		var tablesCSV string
		if err := tx.QueryRow(ctx, deadLetterTablesSQL, commitNo).Scan(&tablesCSV); err != nil {
			return "", failTally, nil, nil, fmt.Errorf("apply: dead-letter tables commit %d: %w", commitNo, err)
		}
		errText := deadLetterErrorText(leafErr)
		if _, err := tx.Exec(ctx, deadLetterInsertSQL, h.BatchID, commitNo, errText, rowsJSON); err != nil {
			return "", failTally, nil, nil, fmt.Errorf("apply: record dead letter commit %d: %w", commitNo, err)
		}
		var tables []string
		if tablesCSV != "" {
			tables = strings.Split(tablesCSV, ",")
		}
		item := deadLetterItem{commitNo: commitNo, tables: tables, errText: errText}
		var fte *futureTimestampError
		if errors.As(leafErr, &fte) {
			item.futureTable = fte.table
			item.futureCount = fte.count
		}
		items = append(items, item)
	}

	var relayed []relayCount
	if a.relay {
		applied = uniqueSorted(applied)
		if len(applied) > 0 {
			if _, err := tx.Exec(ctx, clearStageSQL); err != nil {
				return "", failTally, nil, nil, fmt.Errorf("apply: clear staged rows for relay: %w", err)
			}
			if _, err := tx.Exec(ctx, loadStageSQL, applied); err != nil {
				return "", failTally, nil, nil, fmt.Errorf("apply: load staged rows for relay: %w", err)
			}
			relayed, err = a.applyRelay(ctx, tx, cfgVer)
			if err != nil {
				return "", failTally, nil, nil, err
			}
		}
	}
	return "dead_letter", failTally, relayed, items, nil
}

func readCommitNos(ctx context.Context, tx pgx.Tx) ([]int64, error) {
	rows, err := tx.Query(ctx, commitNosSQL)
	if err != nil {
		return nil, fmt.Errorf("apply: read commit numbers: %w", err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var c int64
		if err := rows.Scan(&c); err != nil {
			return nil, fmt.Errorf("apply: scan commit number: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("apply: read commit numbers: %w", err)
	}
	return out, nil
}

func uniqueSorted(in []int64) []int64 {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[int64]struct{}, len(in))
	out := make([]int64, 0, len(in))
	for _, v := range in {
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}
