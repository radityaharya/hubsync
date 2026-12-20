// Package apply applies one received batch to the local database in one
// transaction. It collapses each table to the last change per primary key and
// applies it set-based, using the sequential path for tables with secondary
// unique or exclusion constraints, differing key sets, or as a fallback.
package apply

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/logging"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var (
	txSetupSQL                = sqlfs.Must("apply_tx_setup.sql")
	deferConstraintsSQL       = sqlfs.Must("apply_defer_constraints.sql")
	insertAppliedSQL          = sqlfs.Must("apply_insert_applied.sql")
	advancePositionSQL        = sqlfs.Must("apply_position_advance.sql")
	lockPeerNodeSQL           = sqlfs.Must("apply_lock_peer_node.sql")
	analyzeStageSQL           = sqlfs.Must("apply_analyze_stage.sql")
	declareCursorSQL          = sqlfs.Must("apply_declare_cursor.sql")
	fetchCursorSQL            = sqlfs.Must("apply_fetch_cursor.sql")
	tableRegisteredSQL        = sqlfs.Must("apply_table_registered.sql")
	pkColsSQL                 = sqlfs.Must("apply_pk_cols.sql")
	columnsSQL                = sqlfs.Must("apply_columns.sql")
	secondarySQL              = sqlfs.Must("apply_secondary_constraint.sql")
	splitUnsafeSQL            = sqlfs.Must("apply_split_unsafe.sql")
	incomingFKDeleteActionSQL = sqlfs.Must("apply_incoming_fk_delete_action.sql")
	savepointSQL              = sqlfs.Must("apply_savepoint.sql")
	rollbackSavepointSQL      = sqlfs.Must("apply_rollback_savepoint.sql")
	setSequentialTablesSQL    = sqlfs.Must("apply_set_sequential_tables.sql")
	configVersionSQL          = sqlfs.Must("apply_config_version.sql")
)

const (
	defaultWorkMem   = "64MB"
	analyzeThreshold = 10000
)

// Options configures an Applier.
type Options struct {
	Pool            *pgxpool.Pool
	Logger          *slog.Logger
	Clock           clock.Clock
	WorkMem         string               // default "64MB", applied transaction-locally
	ForceSequential bool                 // tests: always use the sequential path
	Relay           bool                 // hub only: relay store->store rows into hs_outbox
	EnforceRoutes   bool                 // hub only: skip pushed rows of tables with no enabled route from the peer's group to hub (D-037.1)
	Registry        *prometheus.Registry // optional; registers apply, conflict, relay and dead-letter metrics
	// OnRowError reads the on_row_error mode (block | dead_letter). Nil uses
	// hs_meta key on_row_error, cached for 10 s with Clock. Called inside the
	// apply transaction; a read error fails the batch rather than guessing.
	OnRowError    func(ctx context.Context, tx pgx.Tx) (string, error)
	DeadLetterCap int // max failing transactions dead-lettered per batch; <=0 means 64
	// MaxFutureSkew rejects incoming LWW rows whose updated_at is further in
	// the future than Clock().Now()+MaxFutureSkew. 0 disables the guard.
	MaxFutureSkew time.Duration
}

// Result is the outcome of applying one batch.
type Result string

const (
	Applied   Result = "applied"
	Duplicate Result = "duplicate"
)

// Applier applies batches to one local database. It caches table metadata
// from the catalog; the cache is invalidated on a config version change or
// schema mismatch.
type Applier struct {
	pool              *pgxpool.Pool
	log               *slog.Logger
	clk               clock.Clock
	workMem           string
	forceSequential   bool
	relay             bool
	enforceRoutes     bool
	skipWarn          skipWarnState
	skipSummary       skipSummaryState
	onRowError        func(ctx context.Context, tx pgx.Tx) (string, error)
	deadLetterCap     int
	maxFutureSkew     time.Duration
	pathCounter       *prometheus.CounterVec
	conflictCounter   *prometheus.CounterVec
	relayCounter      *prometheus.CounterVec
	deadLetterCounter *prometheus.CounterVec
	lwwFutureCounter  *prometheus.CounterVec
	spec              *specMetrics // spec section 10 batches, rows and duration metrics; nil without a Registry
	dl                deadLetterState

	mu                  sync.RWMutex
	tables              map[string]*tableMeta
	cachedConfigVersion string
	cacheGen            uint64

	pathMu   sync.RWMutex
	lastPath string
}

var errDuplicateBatch = errors.New("apply: duplicate batch")

// New validates options and returns an Applier. It does not query the database.
func New(o Options) (*Applier, error) {
	if o.Pool == nil {
		return nil, errors.New("apply: pool required")
	}
	workMem := o.WorkMem
	if workMem == "" {
		workMem = defaultWorkMem
	}
	log := o.Logger
	if log == nil {
		log = slog.Default()
	}
	var pathCounter *prometheus.CounterVec
	if o.Registry != nil {
		cv := prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hubsync_apply_path_total",
			Help: "Deprecated: use hubsync_rows_applied_total{path}. Applied batches by apply path (fast, sequential, fallback).",
		}, []string{"path"})
		if err := o.Registry.Register(cv); err != nil {
			var are prometheus.AlreadyRegisteredError
			if errors.As(err, &are) {
				existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
				if !ok {
					return nil, fmt.Errorf("apply: register path metric: %w", err)
				}
				cv = existing
			} else {
				return nil, fmt.Errorf("apply: register path metric: %w", err)
			}
		}
		pathCounter = cv
	}
	var conflictCounter *prometheus.CounterVec
	if o.Registry != nil {
		cv := prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hubsync_conflicts_total",
			Help: "LWW conflicts logged in hs_conflict_log by table and decision.",
		}, []string{"table", "decision"})
		if err := o.Registry.Register(cv); err != nil {
			var are prometheus.AlreadyRegisteredError
			if errors.As(err, &are) {
				existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
				if !ok {
					return nil, fmt.Errorf("apply: register conflict metric: %w", err)
				}
				cv = existing
			} else {
				return nil, fmt.Errorf("apply: register conflict metric: %w", err)
			}
		}
		conflictCounter = cv
	}
	var relayCounter *prometheus.CounterVec
	if o.Registry != nil {
		cv := prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hubsync_relay_rows_total",
			Help: "Rows relayed into the hub outbox by channel and table.",
		}, []string{"channel", "table"})
		if err := o.Registry.Register(cv); err != nil {
			var are prometheus.AlreadyRegisteredError
			if errors.As(err, &are) {
				existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
				if !ok {
					return nil, fmt.Errorf("apply: register relay metric: %w", err)
				}
				cv = existing
			} else {
				return nil, fmt.Errorf("apply: register relay metric: %w", err)
			}
		}
		relayCounter = cv
	}
	var deadLetterCounter *prometheus.CounterVec
	if o.Registry != nil {
		cv := prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hubsync_dead_letter_txns_total",
			Help: "Transactions dead-lettered by channel.",
		}, []string{"channel"})
		if err := o.Registry.Register(cv); err != nil {
			var are prometheus.AlreadyRegisteredError
			if errors.As(err, &are) {
				existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
				if !ok {
					return nil, fmt.Errorf("apply: register dead letter metric: %w", err)
				}
				cv = existing
			} else {
				return nil, fmt.Errorf("apply: register dead letter metric: %w", err)
			}
		}
		deadLetterCounter = cv
	}
	var lwwFutureCounter *prometheus.CounterVec
	if o.Registry != nil {
		cv := prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hubsync_lww_future_rejected_total",
			Help: "Rows rejected because updated_at was further in the future than the configured maximum skew.",
		}, []string{"table"})
		if err := o.Registry.Register(cv); err != nil {
			var are prometheus.AlreadyRegisteredError
			if errors.As(err, &are) {
				existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
				if !ok {
					return nil, fmt.Errorf("apply: register lww future metric: %w", err)
				}
				cv = existing
			} else {
				return nil, fmt.Errorf("apply: register lww future metric: %w", err)
			}
		}
		lwwFutureCounter = cv
	}
	spec, err := newSpecMetrics(o.Registry)
	if err != nil {
		return nil, err
	}
	clk := o.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	onRowError := o.OnRowError
	if onRowError == nil {
		onRowError = defaultOnRowError
	}
	deadLetterCap := o.DeadLetterCap
	if deadLetterCap <= 0 {
		deadLetterCap = defaultDeadLetterCap
	}
	return &Applier{
		pool:              o.Pool,
		log:               log,
		clk:               clk,
		workMem:           workMem,
		forceSequential:   o.ForceSequential,
		relay:             o.Relay,
		enforceRoutes:     o.EnforceRoutes,
		onRowError:        onRowError,
		deadLetterCap:     deadLetterCap,
		maxFutureSkew:     o.MaxFutureSkew,
		pathCounter:       pathCounter,
		conflictCounter:   conflictCounter,
		relayCounter:      relayCounter,
		deadLetterCounter: deadLetterCounter,
		lwwFutureCounter:  lwwFutureCounter,
		spec:              spec,
		tables:            make(map[string]*tableMeta),
	}, nil
}

// LastPath returns the path used by the last successfully applied batch:
// "fast", "sequential" or "fallback".
func (a *Applier) LastPath() string {
	a.pathMu.RLock()
	defer a.pathMu.RUnlock()
	return a.lastPath
}

func (a *Applier) setPath(path string) {
	a.pathMu.Lock()
	a.lastPath = path
	a.pathMu.Unlock()
}

type stagedRow struct {
	commitNo  int64
	seq       int64
	origin    string
	tableName string
	op        string
	pk        string
	rowData   string
}

type tableMeta struct {
	schema                 string
	table                  string
	quoted                 string // sanitized schema.table
	channel                string // hs_table.channel
	pkCols                 []string
	pkRecordDef            string // "col type, ..." for jsonb_to_record over a staged key
	pkQuoted               []string
	pkSet                  map[string]struct{}
	localSet               map[string]struct{}
	writable               []string            // attnum order, excluding generated and dropped
	identityAlways         map[string]struct{} // GENERATED ALWAYS AS IDENTITY columns: inserted with OVERRIDING SYSTEM VALUE
	upsertBase             string              // everything before the conflict action
	deleteSQL              string
	fastDeleteSQL          string
	secondaryConstraint    bool
	splitUnsafe            bool // triggers or key checks that make UPDATE+INSERT differ from ON CONFLICT
	incomingFKDeleteAction bool
	LWW                    bool // any enabled hs_route for this table has lww = true
	Relay                  bool // an enabled store->store hs_route exists for this table

	fastMu sync.RWMutex
	fast   map[string]string // column-set signature -> upsert SQL

	seqUpsert map[string]string // column-set signature -> single-row upsert SQL (sequential path)
}

// Apply applies ONE batch from dec in ONE transaction (spec section 8). The
// second delivery of the same (peer, batch_id) rolls back before staging and
// returns Duplicate.
func (a *Applier) Apply(ctx context.Context, peer string, dec *wire.Decoder) (Result, error) {
	h, err := dec.Header()
	if err != nil {
		return "", fmt.Errorf("apply: header: %w", err)
	}

	a.resetDeadLettered()
	start := a.clk.Now()
	futureCutoff := a.futureCutoff()
	var staged *decoderCopySource
	path := ""
	var tally *conflictTally
	var relayed []relayCount
	var deadLettered []deadLetterItem
	var skipped []skippedRows
	var rejectReason string
	var rejectRows int64
	err = db.InTx(ctx, a.pool, func(tx pgx.Tx) error {
		// The setup statements do not depend on each other's results, so they
		// go out as one pipelined batch (one round trip instead of up to six)
		// and their results are read in order, so every check below still sees
		// the same answer it did when each ran alone. Statements after a
		// failed check have already run, but the transaction rolls back.
		//
		// Hub only: the node row is share-locked until commit so a concurrent
		// admin node reload cannot interleave with this batch, and the batch is
		// refused if the node is no longer active. Position guard (spec
		// section 8): a batch must continue from the range already applied
		// under its epoch; epoch 0 is unguarded (dead-letter replay and
		// hand-built headers). It is judged after the duplicate test so a
		// redelivery of an applied batch stays a Duplicate. config_version is
		// read once per batch so live admin apply changes (LWW, relay routes,
		// channel) invalidate cached tableMeta without a restart.
		var setup pgx.Batch
		setup.Queue(txSetupSQL, a.workMem)
		setup.Queue(deferConstraintsSQL)
		if a.enforceRoutes {
			setup.Queue(lockPeerNodeSQL, peer)
		}
		setup.Queue(insertAppliedSQL, peer, h.BatchID)
		if h.Epoch > 0 {
			setup.Queue(advancePositionSQL, peer, h.Channel, h.Epoch, h.FromNo, h.ToNo, h.BatchID)
		}
		setup.Queue(configVersionSQL)
		cfgVer, err := a.runSetup(ctx, tx, &setup, peer, h)
		if err != nil {
			var pm *positionMismatch
			if errors.As(err, &pm) {
				rejectReason, rejectRows = ReasonPositionMismatch, int64(max(h.RowCount, 1))
				return pm.err
			}
			return err
		}
		a.syncConfigVersion(cfgVer)

		src := &decoderCopySource{dec: dec}
		staged = src
		copied, err := tx.CopyFrom(ctx,
			pgx.Identifier{"hs_stage"},
			[]string{"commit_no", "seq", "origin", "table_name", "op", "pk", "row_data"},
			src)
		if err != nil {
			if src.Err() != nil {
				return fmt.Errorf("apply: copy rows: %w", src.Err())
			}
			return fmt.Errorf("apply: copy rows: %w", err)
		}
		if src.Err() != nil {
			return fmt.Errorf("apply: copy rows: %w", src.Err())
		}
		if copied != int64(h.RowCount) {
			return fmt.Errorf("%w: header row_count %d but staged %d rows", wire.ErrBadBatch, h.RowCount, copied)
		}

		// Hub-side push validation and routing (spec sections 6 and 8): every
		// pushed row must carry the authenticated node as origin, satisfy its
		// table's owner_key, and have a store->hub route. A failed origin or
		// ownership check rejects the whole batch; unrouted rows are skipped.
		if a.enforceRoutes {
			n, err := checkOriginalOrigin(ctx, tx, peer)
			if err != nil {
				return err
			}
			if n > 0 {
				rejectReason, rejectRows = ReasonOriginMismatch, n
				return fmt.Errorf("%w: %d row(s) have an origin other than the authenticated node", wire.ErrBadBatch, n)
			}
			n, err = checkOwnerKey(ctx, tx, peer)
			if err != nil {
				return err
			}
			if n > 0 {
				rejectReason, rejectRows = ReasonOwnerViolation, n
				return fmt.Errorf("%w: %d row(s) violate owner_key ownership for the authenticated node", wire.ErrBadBatch, n)
			}
			skipped, err = skipUnrouted(ctx, tx, peer)
			if err != nil {
				return err
			}
		}

		if h.RowCount > analyzeThreshold {
			if _, err := tx.Exec(ctx, analyzeStageSQL); err != nil {
				return fmt.Errorf("apply: analyze stage: %w", err)
			}
		}

		// The spec describes rolling back the fast path and retrying the
		// batch sequentially in a new transaction. The decoder is a one-shot
		// stream, so the rows cannot be staged again without holding the whole
		// batch in memory. A savepoint gives the same observable result: the
		// applied-batch row and staged rows predate it and survive, while every
		// fast-path change and the failed statement are rolled back before the
		// sequential path replays the staged rows in the same transaction.
		if _, err := tx.Exec(ctx, savepointSQL); err != nil {
			return fmt.Errorf("apply: savepoint: %w", err)
		}
		p, t, err := a.applyStagedBatch(ctx, tx, futureCutoff, cfgVer)
		if isStaleCatalogError(err) {
			// The cached column list or primary key no longer matches the
			// local catalog. Drop the cache before anything else (including
			// dead-letter bisection) reads it, so a redelivery or the
			// bisection sees the current schema.
			a.invalidateTables()
		}

		var mode string
		modeRead := false
		readMode := func() (string, error) {
			if modeRead {
				return mode, nil
			}
			m, mErr := a.rowErrorMode(ctx, tx)
			if mErr != nil {
				return "", mErr
			}
			mode = m
			modeRead = true
			return mode, nil
		}

		if err == nil {
			// In dead_letter mode force deferred constraints before commit so a
			// deferred violation can be attributed to its transaction by
			// bisection. Block mode keeps commit-time checking unchanged.
			m, mErr := readMode()
			if mErr != nil {
				return mErr
			}
			if m == rowErrorDeadLetter {
				if cerr := checkDeferredConstraints(ctx, tx); cerr != nil {
					err = cerr
				}
			}
		}
		if err != nil {
			if !isDeadLetterable(err) {
				return err
			}
			// The failed statement may have aborted the savepoint's
			// subtransaction; recover before reading the mode. Block mode
			// still rolls back the whole transaction when err is returned.
			if _, rerr := tx.Exec(ctx, rollbackSavepointSQL); rerr != nil {
				return fmt.Errorf("apply: rollback savepoint: %w", rerr)
			}
			m, mErr := readMode()
			if mErr != nil {
				return mErr
			}
			if m != rowErrorDeadLetter {
				return err
			}
			if _, rerr := tx.Exec(ctx, releaseSavepointSQL); rerr != nil {
				return fmt.Errorf("apply: release savepoint: %w", rerr)
			}
			dp, dt, dr, items, derr := a.applyDeadLettered(ctx, tx, h, err, futureCutoff, cfgVer)
			if derr != nil {
				return derr
			}
			path = dp
			tally = dt
			relayed = dr
			deadLettered = items
			return nil
		}

		path = p
		tally = t
		if a.relay {
			relayed, err = a.applyRelay(ctx, tx, cfgVer)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, errDuplicateBatch) {
		a.log.Debug("batch duplicate", logging.KeyPeer, peer, logging.KeyBatchID, h.BatchID.String())
		a.spec.finish(h.Channel, Duplicate, nil, a.clk.Now().Sub(start))
		return Duplicate, nil
	}
	if err != nil {
		if rejectReason != "" {
			a.recordRejected(h.Channel, rejectReason, rejectRows)
		}
		if errors.Is(err, wire.ErrSchemaMismatch) {
			a.invalidateTables()
		}
		var fte *futureTimestampError
		if errors.As(err, &fte) && a.lwwFutureCounter != nil {
			a.lwwFutureCounter.WithLabelValues(fte.table).Add(float64(fte.count))
		}
		cerr := classifyError(err)
		a.spec.finish(h.Channel, "", cerr, a.clk.Now().Sub(start))
		return "", cerr
	}
	a.setPath(path)
	if a.pathCounter != nil {
		a.pathCounter.WithLabelValues(path).Inc()
	}
	if a.conflictCounter != nil && tally != nil {
		for table, decisions := range tally.counts {
			for decision, n := range decisions {
				a.conflictCounter.WithLabelValues(table, decision).Add(float64(n))
			}
		}
	}
	if a.relayCounter != nil {
		for _, rc := range relayed {
			a.relayCounter.WithLabelValues(rc.channel, rc.table).Add(float64(rc.rows))
		}
	}
	if a.lwwFutureCounter != nil {
		for _, item := range deadLettered {
			if item.futureTable != "" && item.futureCount > 0 {
				a.lwwFutureCounter.WithLabelValues(item.futureTable).Add(float64(item.futureCount))
			}
		}
	}
	if path != "dead_letter" && staged != nil {
		counts := staged.counts()
		for _, sk := range skipped {
			if counts[sk.table] -= sk.rows; counts[sk.table] <= 0 {
				delete(counts, sk.table)
			}
		}
		a.recordRows(h.Channel, counts, tally)
	}
	a.recordSkipped(h.BatchID.String(), peer, skipped)
	if a.enforceRoutes {
		a.recordPushSkipped(ctx, peer, h.Channel, skipped)
	}
	a.spec.finish(h.Channel, Applied, nil, a.clk.Now().Sub(start))
	a.recordDeadLettered(h, peer, deadLettered)
	a.log.Debug("batch applied", logging.KeyPeer, peer, logging.KeyBatchID, h.BatchID.String(), "rows", h.RowCount, "path", path)
	return Applied, nil
}

func (a *Applier) applySequential(ctx context.Context, tx pgx.Tx, tables []string) error {
	return a.applySequentialWithTally(ctx, tx, tables, newConflictTally(), time.Time{}, "")
}

func (a *Applier) applySequentialWithTally(ctx context.Context, tx pgx.Tx, tables []string, tally *conflictTally, futureCutoff time.Time, cfgVer string) error {
	if len(tables) == 0 {
		return nil
	}
	for _, name := range tables {
		meta, err := a.metaFor(ctx, tx, name, cfgVer)
		if err != nil {
			return err
		}
		if meta.LWW {
			if err := checkLWWFutureRows(ctx, tx, name, futureCutoff); err != nil {
				return err
			}
		}
	}
	tableJSON, err := json.Marshal(tables)
	if err != nil {
		return fmt.Errorf("apply: encode sequential tables: %w", err)
	}
	if _, err := tx.Exec(ctx, setSequentialTablesSQL, string(tableJSON)); err != nil {
		return fmt.Errorf("apply: set sequential tables: %w", err)
	}
	if _, err := tx.Exec(ctx, declareCursorSQL); err != nil {
		return fmt.Errorf("apply: declare cursor: %w", err)
	}
	for {
		rows, err := tx.Query(ctx, fetchCursorSQL)
		if err != nil {
			return fmt.Errorf("apply: fetch staged rows: %w", err)
		}
		chunk := make([]stagedRow, 0, 1000)
		for rows.Next() {
			var r stagedRow
			if err := rows.Scan(&r.commitNo, &r.seq, &r.origin, &r.tableName, &r.op, &r.pk, &r.rowData); err != nil {
				rows.Close()
				return fmt.Errorf("apply: scan staged row: %w", err)
			}
			chunk = append(chunk, r)
		}
		rowsErr := rows.Err()
		rows.Close()
		if rowsErr != nil {
			return fmt.Errorf("apply: fetch staged rows: %w", rowsErr)
		}
		if len(chunk) == 0 {
			if _, err := tx.Exec(ctx, closeApplyCursorSQL); err != nil {
				return fmt.Errorf("apply: close staged rows cursor: %w", err)
			}
			return nil
		}
		pend := &rowBatch{tx: tx}
		for _, r := range chunk {
			if err := a.applyRow(ctx, tx, r, tally, cfgVer, pend); err != nil {
				// Rows queued before this one must fail first if they fail, so
				// the error a caller sees is the same as with row-at-a-time apply.
				if ferr := pend.flush(ctx); ferr != nil {
					return ferr
				}
				return err
			}
		}
		if err := pend.flush(ctx); err != nil {
			return err
		}
	}
}

// rowBatch pipelines the plain upsert and delete statements of consecutive
// rows through one round trip. Statements run in queue order on the same
// connection, so the result equals row-at-a-time execution; the first error
// stops the rest exactly as it would have.
type rowBatch struct {
	tx     pgx.Tx
	batch  pgx.Batch
	tables []string
}

func (b *rowBatch) add(table, stmt, arg string) {
	b.batch.Queue(stmt, arg)
	b.tables = append(b.tables, table)
}

func (b *rowBatch) flush(ctx context.Context) error {
	if len(b.tables) == 0 {
		return nil
	}
	br := b.tx.SendBatch(ctx, &b.batch)
	var first error
	for _, table := range b.tables {
		if _, err := br.Exec(); err != nil {
			first = fmt.Errorf("apply: table %s: %w", table, err)
			break
		}
	}
	if cerr := br.Close(); first == nil && cerr != nil {
		first = fmt.Errorf("apply: batch close: %w", cerr)
	}
	b.batch = pgx.Batch{}
	b.tables = b.tables[:0]
	return first
}

func (a *Applier) applyRow(ctx context.Context, tx pgx.Tx, r stagedRow, tally *conflictTally, cfgVer string, pend *rowBatch) error {
	meta, err := a.metaFor(ctx, tx, r.tableName, cfgVer)
	if err != nil {
		return err
	}

	if _, err := validateObjectKeys(meta, r.tableName, []byte(r.pk)); err != nil {
		return err
	}
	rowKeys, err := validateObjectKeys(meta, r.tableName, []byte(r.rowData))
	if err != nil {
		return err
	}

	if meta.LWW {
		// LWW decisions depend on each statement's result: drain the queue.
		if err := pend.flush(ctx); err != nil {
			return err
		}
		if r.op == "D" {
			return lwwDeleteError(r.tableName, r.pk)
		}
		if r.op != "I" && r.op != "U" {
			return fmt.Errorf("%w: invalid op %q", wire.ErrBadBatch, r.op)
		}
		if err := validateLWWIncomingRow(r.tableName, rowKeys); err != nil {
			return err
		}
		// Insert brand-new keys first so concurrent inserters block on the
		// unique index lock and then observe the committed winner below.
		insertStmt, err := meta.lwwRowInsertOnlySQL(rowKeys)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, insertStmt, r.rowData)
		if err != nil {
			return fmt.Errorf("apply: table %s: %w", r.tableName, err)
		}
		if tag.RowsAffected() == 1 {
			return nil
		}
		conflictStmt := meta.lwwConflictRowSQL()
		if err := logLWWConflictRow(ctx, tx, r.tableName, conflictStmt, r.origin, r.pk, r.rowData, tally); err != nil {
			return fmt.Errorf("apply: table %s: %w", r.tableName, err)
		}
		upsertStmt, err := meta.lwwRowUpsertSQL(rowKeys)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, upsertStmt, r.rowData); err != nil {
			return fmt.Errorf("apply: table %s: %w", r.tableName, err)
		}
		return nil
	}

	var stmt, arg string
	switch r.op {
	case "I", "U":
		stmt, err = meta.upsertSQL(rowKeys)
		if err != nil {
			return err
		}
		arg = r.rowData
	case "D":
		stmt = meta.deleteSQL
		arg = r.pk
	default:
		return fmt.Errorf("%w: invalid op %q", wire.ErrBadBatch, r.op)
	}
	pend.add(r.tableName, stmt, arg)
	return nil
}

// positionMismatch carries the error for a batch the position guard refused, so
// Apply can record the reject reason before returning it.
type positionMismatch struct{ err error }

func (p *positionMismatch) Error() string { return p.err.Error() }
func (p *positionMismatch) Unwrap() error { return p.err }

// runSetup sends the batch queued by Apply and reads its results in the order
// the statements were queued: transaction settings, deferred constraints, the
// hub's node lock, the applied-batch row, the position guard, then
// config_version. It returns config_version.
func (a *Applier) runSetup(ctx context.Context, tx pgx.Tx, setup *pgx.Batch, peer string, h *wire.Header) (string, error) {
	br := tx.SendBatch(ctx, setup)
	defer func() { _ = br.Close() }()
	if _, err := br.Exec(); err != nil {
		return "", fmt.Errorf("apply: setup transaction: %w", err)
	}
	if _, err := br.Exec(); err != nil {
		return "", fmt.Errorf("apply: defer constraints: %w", err)
	}
	if a.enforceRoutes {
		var status string
		switch err := br.QueryRow().Scan(&status); {
		case errors.Is(err, pgx.ErrNoRows):
			return "", wire.Errorf(wire.ErrNodeBlocked, 0, "node is not registered")
		case err != nil:
			return "", fmt.Errorf("apply: lock node: %w", err)
		case status == "needs_load" || status == "loading":
			return "", wire.Errorf(wire.ErrReloadRequired, 0, "node must load before pushing")
		case status != "active":
			// Blocked, disabled, or a status a later release added: only the
			// one state known to be safe may push.
			return "", wire.Errorf(wire.ErrNodeBlocked, 0, "node is blocked")
		}
	}
	tag, err := br.Exec()
	if err != nil {
		return "", fmt.Errorf("apply: insert applied batch: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return "", errDuplicateBatch
	}
	if h.Epoch > 0 {
		tag, err := br.Exec()
		if err != nil {
			return "", fmt.Errorf("apply: advance position: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return "", &positionMismatch{fmt.Errorf("%w: batch %s (epoch %d, from_no %d) does not continue the range already applied from %s on channel %s; the sender was restored or its cursor moved back without an epoch bump (run admin rewind --local on the sender, or admin reload on the hub)",
				ErrPositionMismatch, h.BatchID, h.Epoch, h.FromNo, peer, h.Channel)}
		}
	}
	var ver string
	if err := br.QueryRow().Scan(&ver); err != nil {
		return "", fmt.Errorf("apply: read config version: %w", err)
	}
	// Close reports a failure after the last result (a lost connection, a
	// cancelled context); the transaction is unusable then, so say so here
	// instead of failing on the next statement.
	if err := br.Close(); err != nil {
		return "", fmt.Errorf("apply: finish setup: %w", err)
	}
	return ver, nil
}

func (a *Applier) syncConfigVersion(ver string) {
	a.mu.RLock()
	same := a.cachedConfigVersion == ver
	a.mu.RUnlock()
	if same {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cachedConfigVersion == ver {
		return
	}
	// Do not regress the cache when a concurrent batch read an older version
	// before a config bump committed.
	if cur, err1 := strconv.ParseInt(a.cachedConfigVersion, 10, 64); err1 == nil {
		if next, err2 := strconv.ParseInt(ver, 10, 64); err2 == nil && next < cur {
			return
		}
	}
	a.tables = make(map[string]*tableMeta)
	a.cachedConfigVersion = ver
	a.cacheGen++
}

func (a *Applier) metaFor(ctx context.Context, tx pgx.Tx, tableName, cfgVer string) (*tableMeta, error) {
	a.mu.RLock()
	var m *tableMeta
	if a.cachedConfigVersion == cfgVer {
		m = a.tables[tableName]
	}
	gen := a.cacheGen
	a.mu.RUnlock()
	if m != nil {
		return m, nil
	}
	m, err := loadTableMeta(ctx, tx, tableName)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	if a.cacheGen == gen && a.cachedConfigVersion == cfgVer {
		a.tables[tableName] = m
	}
	a.mu.Unlock()
	return m, nil
}

// isStaleCatalogError reports whether err is a PostgreSQL error that a stale
// table metadata cache produces: undefined_column (a cached column was dropped
// locally), invalid_column_reference (the cached primary key is no longer the
// ON CONFLICT target) or undefined_table. Classification is unchanged; this
// only decides whether the cache is dropped.
func isStaleCatalogError(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	switch pgErr.Code {
	case "42703", "42P10", "42P01":
		return true
	}
	return false
}

func (a *Applier) invalidateTables() {
	a.mu.Lock()
	a.tables = make(map[string]*tableMeta)
	a.cacheGen++
	a.mu.Unlock()
}

func loadTableMeta(ctx context.Context, tx pgx.Tx, tableName string) (*tableMeta, error) {
	var registered bool
	if err := tx.QueryRow(ctx, tableRegisteredSQL, tableName).Scan(&registered); err != nil {
		return nil, fmt.Errorf("apply: check table registration: %w", err)
	}
	if !registered {
		return nil, fmt.Errorf("%w: unregistered table %s", wire.ErrBadBatch, tableName)
	}

	channel, err := relayChannelForTable(ctx, tx, tableName)
	if err != nil {
		return nil, err
	}
	isRelay, err := relayRouteForTable(ctx, tx, tableName)
	if err != nil {
		return nil, err
	}

	schema, table, err := splitTableName(tableName)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", wire.ErrBadBatch, err)
	}

	pkRows, err := tx.Query(ctx, pkColsSQL, schema, table)
	if err != nil {
		return nil, fmt.Errorf("apply: read primary key: %w", err)
	}
	var pkCols, pkDefs []string
	for pkRows.Next() {
		var name, typ string
		if err := pkRows.Scan(&name, &typ); err != nil {
			pkRows.Close()
			return nil, fmt.Errorf("apply: scan primary key: %w", err)
		}
		pkCols = append(pkCols, name)
		pkDefs = append(pkDefs, pgx.Identifier{name}.Sanitize()+" "+typ)
	}
	if err := pkRows.Err(); err != nil {
		pkRows.Close()
		return nil, fmt.Errorf("apply: read primary key: %w", err)
	}
	pkRows.Close()

	colRows, err := tx.Query(ctx, columnsSQL, schema, table)
	if err != nil {
		return nil, fmt.Errorf("apply: read %s columns: %w", tableName, err)
	}
	localSet := make(map[string]struct{})
	var writable []string
	var identitySet map[string]struct{}
	for colRows.Next() {
		var name string
		var generated, identityAlways bool
		if err := colRows.Scan(&name, &generated, &identityAlways); err != nil {
			colRows.Close()
			return nil, fmt.Errorf("apply: scan %s columns: %w", tableName, err)
		}
		localSet[name] = struct{}{}
		if !generated {
			writable = append(writable, name)
			if identityAlways {
				if identitySet == nil {
					identitySet = make(map[string]struct{})
				}
				identitySet[name] = struct{}{}
			}
		}
	}
	if err := colRows.Err(); err != nil {
		colRows.Close()
		return nil, fmt.Errorf("apply: read %s columns: %w", tableName, err)
	}
	colRows.Close()

	if len(localSet) == 0 {
		return nil, fmt.Errorf("%w: local table %s missing", wire.ErrApplyFailed, tableName)
	}
	if len(pkCols) == 0 {
		return nil, fmt.Errorf("%w: table %s has no primary key", wire.ErrApplyFailed, tableName)
	}

	var secondary bool
	if err := tx.QueryRow(ctx, secondarySQL, schema, table).Scan(&secondary); err != nil {
		return nil, fmt.Errorf("apply: read constraints %s: %w", tableName, err)
	}

	var splitUnsafe bool
	if err := tx.QueryRow(ctx, splitUnsafeSQL, schema, table).Scan(&splitUnsafe); err != nil {
		return nil, fmt.Errorf("apply: read triggers %s: %w", tableName, err)
	}

	var incomingFKDeleteAction bool
	if err := tx.QueryRow(ctx, incomingFKDeleteActionSQL, schema, table).Scan(&incomingFKDeleteAction); err != nil {
		return nil, fmt.Errorf("apply: read incoming FK constraints %s: %w", tableName, err)
	}

	var lww bool
	if err := tx.QueryRow(ctx, lwwRouteSQL, tableName).Scan(&lww); err != nil {
		return nil, fmt.Errorf("apply: read LWW route %s: %w", tableName, err)
	}
	if lww {
		if err := checkLWWLocalColumns(ctx, tx, tableName, schema, table, localSet); err != nil {
			return nil, err
		}
	}

	m := &tableMeta{
		schema:                 schema,
		table:                  table,
		quoted:                 pgx.Identifier{schema, table}.Sanitize(),
		channel:                channel,
		pkCols:                 pkCols,
		pkRecordDef:            strings.Join(pkDefs, ", "),
		pkQuoted:               make([]string, len(pkCols)),
		pkSet:                  make(map[string]struct{}, len(pkCols)),
		localSet:               localSet,
		writable:               writable,
		identityAlways:         identitySet,
		secondaryConstraint:    secondary,
		splitUnsafe:            splitUnsafe,
		incomingFKDeleteAction: incomingFKDeleteAction,
		LWW:                    lww,
		Relay:                  isRelay,
		fast:                   make(map[string]string),
	}
	for i, c := range pkCols {
		m.pkQuoted[i] = pgx.Identifier{c}.Sanitize()
		m.pkSet[c] = struct{}{}
	}
	m.deleteSQL = buildDeleteSQL(m)
	m.fastDeleteSQL = buildFastDeleteSQL(m)
	return m, nil
}

func buildDeleteSQL(m *tableMeta) string {
	right := make([]string, len(m.pkQuoted))
	for i, q := range m.pkQuoted {
		right[i] = "r." + q
	}
	return fmt.Sprintf(
		"DELETE FROM %s WHERE (%s) = (SELECT %s FROM jsonb_to_record($1::jsonb) AS r(%s))",
		m.quoted, strings.Join(m.pkQuoted, ", "), strings.Join(right, ", "), m.pkRecordDef)
}

func (m *tableMeta) upsertSQL(present map[string]json.RawMessage) (string, error) {
	cols := make([]string, 0, len(m.writable))
	for _, c := range m.writable {
		if _, ok := present[c]; ok {
			cols = append(cols, c)
		}
	}
	if len(cols) == 0 {
		return "", fmt.Errorf("%w: row has no writable columns", wire.ErrApplyFailed)
	}
	sig := strings.Join(cols, "\x00")
	m.fastMu.RLock()
	q := m.seqUpsert[sig]
	m.fastMu.RUnlock()
	if q != "" {
		return q, nil
	}
	q = m.buildUpsertSQL(cols)
	m.fastMu.Lock()
	if m.seqUpsert == nil {
		m.seqUpsert = make(map[string]string)
	}
	m.seqUpsert[sig] = q
	m.fastMu.Unlock()
	return q, nil
}

func (m *tableMeta) buildUpsertSQL(cols []string) string {
	quotedCols := make([]string, len(cols))
	selectExprs := make([]string, len(cols))
	setExprs := make([]string, 0, len(cols))
	for i, c := range cols {
		q := pgx.Identifier{c}.Sanitize()
		quotedCols[i] = q
		selectExprs[i] = fidelityColExpr("r", c, "$1::jsonb")
		if m.updatable(c) {
			setExprs = append(setExprs, q+" = EXCLUDED."+q)
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "INSERT INTO %s (%s)%s SELECT %s FROM jsonb_populate_record(NULL::%s, $1::jsonb) AS r ON CONFLICT (%s) ",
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

// updatable reports whether column c belongs in an ON CONFLICT DO UPDATE SET
// list: not a primary key column (the conflict target) and not a GENERATED
// ALWAYS AS IDENTITY column, which PostgreSQL only lets an UPDATE set to
// DEFAULT. A new row takes the origin's identity value; an existing row keeps
// its local one.
func (m *tableMeta) updatable(c string) bool {
	if _, isPK := m.pkSet[c]; isPK {
		return false
	}
	_, identity := m.identityAlways[c]
	return !identity
}

// hasNonKeyIdentity reports whether cols holds a GENERATED ALWAYS AS IDENTITY
// column that is not part of the key.
func (m *tableMeta) hasNonKeyIdentity(cols []string) bool {
	for _, c := range cols {
		if _, isPK := m.pkSet[c]; isPK {
			continue
		}
		if _, ok := m.identityAlways[c]; ok {
			return true
		}
	}
	return false
}

// overridingClause returns " OVERRIDING SYSTEM VALUE" when an inserted column
// is GENERATED ALWAYS AS IDENTITY: the origin's value is data, not a local
// default (D-028.3). Otherwise it returns "" and the statement is unchanged.
func (m *tableMeta) overridingClause(cols []string) string {
	for _, c := range cols {
		if _, ok := m.identityAlways[c]; ok {
			return " OVERRIDING SYSTEM VALUE"
		}
	}
	return ""
}

func validateObjectKeys(m *tableMeta, tableName string, raw []byte) (map[string]json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("%w: table %s: invalid row object", wire.ErrBadBatch, tableName)
	}
	if len(obj) == 0 {
		return obj, nil
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if _, ok := m.localSet[k]; !ok {
			return nil, fmt.Errorf("%w: table %s: unknown column %q", wire.ErrSchemaMismatch, tableName, k)
		}
	}
	return obj, nil
}

func splitTableName(name string) (string, string, error) {
	parts := strings.Split(name, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("table name %q is not schema-qualified", name)
	}
	return parts[0], parts[1], nil
}

// decoderCopySource streams rows from a wire.Decoder into COPY hs_stage. PK
// and Row stay JSON text; numbers are never decoded.
type decoderCopySource struct {
	dec *wire.Decoder
	row *wire.Row
	err error

	// Per-table staged row counts for hubsync_rows_applied_total. lastT/lastN
	// cache the most recent table so the common run of rows for one table
	// costs a string compare and an increment, not a map lookup.
	tableRows map[string]*int64
	lastT     string
	lastN     *int64
}

func (s *decoderCopySource) countRow(table string) {
	if s.lastN != nil && s.lastT == table {
		*s.lastN++
		return
	}
	if s.tableRows == nil {
		s.tableRows = make(map[string]*int64)
	}
	n := s.tableRows[table]
	if n == nil {
		n = new(int64)
		s.tableRows[table] = n
	}
	*n++
	s.lastT, s.lastN = table, n
}

func (s *decoderCopySource) counts() map[string]int64 {
	out := make(map[string]int64, len(s.tableRows))
	for t, n := range s.tableRows {
		out[t] = *n
	}
	return out
}

func (s *decoderCopySource) Next() bool {
	if s.err != nil {
		return false
	}
	r, err := s.dec.Next()
	if err == io.EOF {
		s.row = nil
		return false
	}
	if err != nil {
		s.err = err
		s.row = nil
		return false
	}
	s.row = r
	s.countRow(r.T)
	return true
}

func (s *decoderCopySource) Values() ([]any, error) {
	if s.err != nil {
		return nil, s.err
	}
	if s.row == nil {
		return nil, errors.New("apply: copy source: no current row")
	}
	r := s.row
	return []any{
		r.C,
		r.Seq,
		r.Origin,
		r.T,
		r.Op,
		string(r.PK),
		string(r.Row),
	}, nil
}

func (s *decoderCopySource) Err() error {
	return s.err
}
