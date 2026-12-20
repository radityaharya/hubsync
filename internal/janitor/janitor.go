// Package janitor maintains the daily partitions of hs_txn and hs_outbox and
// repairs rows that landed in the DEFAULT partitions.
package janitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/logging"
	sqlfs "hubsync/sql"
)

const (
	dateLayout = "2006-01-02"

	defaultInterval  = 5 * time.Minute
	defaultDaysAhead = 3

	defaultMaxOutboxAge     = 7 * 24 * time.Hour
	defaultBatchRetention   = 7 * 24 * time.Hour
	defaultAppliedRetention = 30 * 24 * time.Hour

	defaultTxnPartition    = "hs_txn_default"
	defaultOutboxPartition = "hs_outbox_default"
)

var (
	janitorLockSQL                 = sqlfs.Must("janitor_lock.sql")
	janitorLockTimeoutSQL          = sqlfs.Must("janitor_lock_timeout.sql")
	janitorLockOutboxSQL           = sqlfs.Must("janitor_lock_outbox.sql")
	janitorLockTxnSQL              = sqlfs.Must("janitor_lock_txn.sql")
	janitorEnsureSQL               = sqlfs.Must("janitor_ensure.sql")
	janitorDefaultRowsSQL          = sqlfs.Must("janitor_default_rows.sql")
	janitorDetachTxnDefaultSQL     = sqlfs.Must("janitor_detach_txn_default.sql")
	janitorDetachOutboxDefaultSQL  = sqlfs.Must("janitor_detach_outbox_default.sql")
	janitorDisableTxnTriggerSQL    = sqlfs.Must("janitor_disable_txn_trigger.sql")
	janitorEnableTxnTriggerSQL     = sqlfs.Must("janitor_enable_txn_trigger.sql")
	janitorMoveTxnRowsSQL          = sqlfs.Must("janitor_move_txn_rows.sql")
	janitorDeleteTxnRowsSQL        = sqlfs.Must("janitor_delete_txn_rows.sql")
	janitorMoveOutboxRowsSQL       = sqlfs.Must("janitor_move_outbox_rows.sql")
	janitorDeleteOutboxRowsSQL     = sqlfs.Must("janitor_delete_outbox_rows.sql")
	janitorAttachTxnDefaultSQL     = sqlfs.Must("janitor_attach_txn_default.sql")
	janitorAttachOutboxDefaultSQL  = sqlfs.Must("janitor_attach_outbox_default.sql")
	janitorDefaultPartitionRowsSQL = sqlfs.Must("janitor_default_partition_rows.sql")
	janitorPartitionCountSQL       = sqlfs.Must("janitor_partition_count.sql")
)

// Options configures a Janitor. Zero Interval and DaysAhead select their
// defaults (5m and 3). Nil Clock, Logger and Sleeper select the real
// implementations.
type Options struct {
	Pool             *pgxpool.Pool
	Clock            clock.Clock
	Logger           *slog.Logger
	Interval         time.Duration // default 5m
	DaysAhead        int           // default 3
	MaxOutboxAge     time.Duration // default 7d
	BatchRetention   time.Duration // default 7d
	AppliedRetention time.Duration // default 30d
	Sleeper          clock.Sleeper // default clock.RealSleeper{}
	// LocalGroup is "hub" or "store". Empty selects the node_group of the
	// hs_node row whose node_id is current_setting('hubsync.node_id'); if no
	// such row exists the janitor fails safe and drops no partition.
	LocalGroup string
}

// Janitor creates daily partitions ahead of time and moves rows held by the
// DEFAULT partitions into day partitions.
type Janitor struct {
	pool             *pgxpool.Pool
	clock            clock.Clock
	logger           *slog.Logger
	interval         time.Duration
	daysAhead        int
	maxOutboxAge     time.Duration
	batchRetention   time.Duration
	appliedRetention time.Duration
	sleeper          clock.Sleeper
	localGroup       string
}

// New validates o and applies defaults.
func New(o Options) (*Janitor, error) {
	if o.Pool == nil {
		return nil, errors.New("janitor: Pool is required")
	}
	if o.Interval < 0 {
		return nil, fmt.Errorf("janitor: interval %s must not be negative", o.Interval)
	}
	if o.DaysAhead < 0 {
		return nil, fmt.Errorf("janitor: days ahead %d must not be negative", o.DaysAhead)
	}
	if o.MaxOutboxAge < 0 {
		return nil, fmt.Errorf("janitor: max outbox age %s must not be negative", o.MaxOutboxAge)
	}
	if o.BatchRetention < 0 {
		return nil, fmt.Errorf("janitor: batch retention %s must not be negative", o.BatchRetention)
	}
	if o.AppliedRetention < 0 {
		return nil, fmt.Errorf("janitor: applied retention %s must not be negative", o.AppliedRetention)
	}
	if o.LocalGroup != "" && o.LocalGroup != localGroupHub && o.LocalGroup != localGroupStore {
		return nil, fmt.Errorf("janitor: local group %q must be %q or %q",
			o.LocalGroup, localGroupHub, localGroupStore)
	}
	if o.Interval == 0 {
		o.Interval = defaultInterval
	}
	if o.DaysAhead == 0 {
		o.DaysAhead = defaultDaysAhead
	}
	if o.MaxOutboxAge == 0 {
		o.MaxOutboxAge = defaultMaxOutboxAge
	}
	if o.BatchRetention == 0 {
		o.BatchRetention = defaultBatchRetention
	}
	if o.AppliedRetention == 0 {
		o.AppliedRetention = defaultAppliedRetention
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Sleeper == nil {
		o.Sleeper = clock.RealSleeper{}
	}
	return &Janitor{
		pool:             o.Pool,
		clock:            o.Clock,
		logger:           o.Logger,
		interval:         o.Interval,
		daysAhead:        o.DaysAhead,
		maxOutboxAge:     o.MaxOutboxAge,
		batchRetention:   o.BatchRetention,
		appliedRetention: o.AppliedRetention,
		sleeper:          o.Sleeper,
		localGroup:       o.LocalGroup,
	}, nil
}

// Result summarizes one RunOnce pass. Created, Dropped and Repaired hold UTC
// day strings ("YYYY-MM-DD"); Failed is keyed by UTC day for partition
// creation and repair, or by step name ("repair", "mark_offline", "purge",
// "cleanup") for a step-level error. DefaultRows holds the row count found in
// each DEFAULT partition at the start of the repair phase, keyed by partition
// relation name. Retained maps each retained day to its purge reason; Cleaned
// holds deleted batch row counts keyed by table name.
type Result struct {
	Created      []string
	Failed       map[string]error
	Repaired     []string
	DefaultRows  map[string]int64
	Dropped      []string
	Retained     map[string]string
	Cleaned      map[string]int64
	OfflineNodes []string
}

// RunOnce ensures partitions for today through today+DaysAhead, one day per
// call of hs_ensure_partitions(day, 1), then repairs every distinct day held
// by hs_txn_default or hs_outbox_default. A failing day is logged and
// recorded in Result.Failed but does not stop the other days.
func (j *Janitor) RunOnce(ctx context.Context) (Result, error) {
	res := Result{
		Failed: make(map[string]error),
		DefaultRows: map[string]int64{
			defaultTxnPartition:    0,
			defaultOutboxPartition: 0,
		},
		Retained: make(map[string]string),
		Cleaned:  make(map[string]int64),
	}

	now := j.clock.Now().UTC()
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	for i := 0; i <= j.daysAhead; i++ {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		day := today.AddDate(0, 0, i)
		key := day.Format(dateLayout)
		n, err := j.ensureDay(ctx, day)
		if err != nil {
			res.Failed[key] = err
			j.logDayError("ensure partitions", day, err)
			continue
		}
		if n > 0 {
			res.Created = append(res.Created, key)
		}
	}

	days, err := j.scanDefaultRows(ctx, res.DefaultRows)
	if err != nil {
		wrapped := fmt.Errorf("janitor: scan default partitions: %w", err)
		res.Failed["repair"] = wrapped
		j.logger.Error("janitor: repair default rows failed", "error", wrapped)
	} else {
		for _, table := range []string{defaultTxnPartition, defaultOutboxPartition} {
			if n := res.DefaultRows[table]; n > 0 {
				j.logger.Warn("janitor: default partition holds rows",
					logging.KeyTable, table, "rows", n)
			}
		}
		for _, day := range days {
			if err := ctx.Err(); err != nil {
				return res, err
			}
			key := day.Format(dateLayout)
			if err := j.repairDay(ctx, day); err != nil {
				res.Failed[key] = err
				j.logDayError("repair default partition", day, err)
				continue
			}
			res.Repaired = append(res.Repaired, key)
		}
	}

	if err := ctx.Err(); err != nil {
		return res, err
	}
	if nodes, err := j.MarkOfflineNodes(ctx); err != nil {
		res.Failed["mark_offline"] = err
		j.logger.Error("janitor: mark offline nodes failed", "error", err)
	} else {
		res.OfflineNodes = nodes
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}
	if dropped, retained, err := j.PurgePartitions(ctx); err != nil {
		res.Failed["purge"] = err
		if dropped != nil {
			res.Dropped = dropped
		}
		if retained != nil {
			res.Retained = retained
		}
		j.logger.Error("janitor: purge partitions failed", "error", err)
	} else {
		res.Dropped = dropped
		res.Retained = retained
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}
	if cleaned, err := j.CleanupBatches(ctx); err != nil {
		res.Failed["cleanup"] = err
		if cleaned != nil {
			res.Cleaned = cleaned
		}
		j.logger.Error("janitor: cleanup batches failed", "error", err)
	} else {
		res.Cleaned = cleaned
	}
	return res, nil
}

// Run calls RunOnce every Interval until ctx is cancelled, then returns nil.
func (j *Janitor) Run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		if _, err := j.RunOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			j.logger.Error("janitor: pass failed", "error", err)
		}
		if err := j.sleeper.Sleep(ctx, j.interval); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("janitor: sleep: %w", err)
		}
	}
}

// DefaultPartitionRows returns the number of rows in hs_txn_default and
// hs_outbox_default combined (metric hubsync_default_partition_rows).
func (j *Janitor) DefaultPartitionRows(ctx context.Context) (int64, error) {
	var n int64
	if err := j.pool.QueryRow(ctx, janitorDefaultPartitionRowsSQL).Scan(&n); err != nil {
		return 0, fmt.Errorf("janitor: default partition rows: %w", err)
	}
	return n, nil
}

// PartitionCount returns the number of attached daily partitions of
// hs_outbox, excluding the DEFAULT partition (metric
// hubsync_outbox_partitions).
func (j *Janitor) PartitionCount(ctx context.Context) (int, error) {
	var n int
	if err := j.pool.QueryRow(ctx, janitorPartitionCountSQL).Scan(&n); err != nil {
		return 0, fmt.Errorf("janitor: outbox partition count: %w", err)
	}
	return n, nil
}

func (j *Janitor) ensureDay(ctx context.Context, day time.Time) (int, error) {
	var n int
	err := db.InTx(ctx, j.pool, func(tx pgx.Tx) error {
		if err := execStep(ctx, tx, "advisory lock", janitorLockSQL); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "set lock_timeout", janitorLockTimeoutSQL); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, janitorEnsureSQL, day, 1).Scan(&n); err != nil {
			return fmt.Errorf("hs_ensure_partitions(%s, 1): %w", day.Format(dateLayout), err)
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("janitor: ensure day %s: %w", day.Format(dateLayout), err)
	}
	return n, nil
}

func (j *Janitor) repairDay(ctx context.Context, day time.Time) error {
	err := db.InTx(ctx, j.pool, func(tx pgx.Tx) error {
		if err := execStep(ctx, tx, "advisory lock", janitorLockSQL); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "set lock_timeout", janitorLockTimeoutSQL); err != nil {
			return err
		}
		// Capture locks hs_outbox before hs_txn. Take the parent locks in the
		// same order before touching any default partition, so in-flight
		// captures drain first and new ones queue behind this transaction.
		if err := execStep(ctx, tx, "lock hs_outbox", janitorLockOutboxSQL); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "lock hs_txn", janitorLockTxnSQL); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "detach hs_outbox_default", janitorDetachOutboxDefaultSQL); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "detach hs_txn_default", janitorDetachTxnDefaultSQL); err != nil {
			return err
		}
		var n int
		if err := tx.QueryRow(ctx, janitorEnsureSQL, day, 1).Scan(&n); err != nil {
			return fmt.Errorf("create day partition %s: %w", day.Format(dateLayout), err)
		}
		// Moving rows into hs_txn would fire the commit-ticket trigger and
		// rewrite commit_no/row_count. Disable it (recursing to all partitions
		// of the parent) for the move and re-enable it before commit.
		if err := execStep(ctx, tx, "disable hs_commit_ticket", janitorDisableTxnTriggerSQL); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "move hs_outbox rows", janitorMoveOutboxRowsSQL, day); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "delete hs_outbox_default rows", janitorDeleteOutboxRowsSQL, day); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "move hs_txn rows", janitorMoveTxnRowsSQL, day); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "delete hs_txn_default rows", janitorDeleteTxnRowsSQL, day); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "enable hs_commit_ticket", janitorEnableTxnTriggerSQL); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "attach hs_outbox_default", janitorAttachOutboxDefaultSQL); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "attach hs_txn_default", janitorAttachTxnDefaultSQL); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("janitor: repair day %s: %w", day.Format(dateLayout), err)
	}
	return nil
}

func execStep(ctx context.Context, tx pgx.Tx, name, query string, args ...any) error {
	if _, err := tx.Exec(ctx, query, args...); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

func (j *Janitor) scanDefaultRows(ctx context.Context, counts map[string]int64) ([]time.Time, error) {
	rows, err := j.pool.Query(ctx, janitorDefaultRowsSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	byDay := make(map[string]time.Time)
	for rows.Next() {
		var table string
		var day time.Time
		var n int64
		if err := rows.Scan(&table, &day, &n); err != nil {
			return nil, fmt.Errorf("scan default rows: %w", err)
		}
		counts[table] += n
		day = time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
		byDay[day.Format(dateLayout)] = day
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	days := make([]time.Time, 0, len(byDay))
	for _, day := range byDay {
		days = append(days, day)
	}
	sort.Slice(days, func(i, k int) bool { return days[i].Before(days[k]) })
	return days, nil
}

func (j *Janitor) logDayError(op string, day time.Time, err error) {
	if isLockTimeout(err) {
		j.logger.Warn("janitor: "+op+" hit lock timeout; retrying next pass",
			"day", day.Format(dateLayout), "error", err)
		return
	}
	j.logger.Error("janitor: "+op+" failed",
		"day", day.Format(dateLayout), "error", err)
}

// isLockTimeout reports lock contention that a later pass can retry: the lock
// timeout (55P03), or a deadlock (40P01) with a reader that takes hs_txn and
// then hs_outbox, the opposite of the janitor's order. The janitor's transaction
// is rolled back in both cases, so the day is untouched.
func isLockTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "55P03" || pgErr.Code == "40P01")
}
