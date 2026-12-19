package admin

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/syncconf"
	sqlfs "hubsync/sql"
)

var (
	adminSyncLockSQL           = sqlfs.Must("admin_sync_lock.sql")
	adminSyncReadChannelsSQL   = sqlfs.Must("admin_sync_read_channels.sql")
	adminSyncReadTablesSQL     = sqlfs.Must("admin_sync_read_tables.sql")
	adminSyncReadRoutesSQL     = sqlfs.Must("admin_sync_read_routes.sql")
	adminSyncReadTablePKsSQL   = sqlfs.Must("admin_sync_read_table_pk_cols.sql")
	adminSyncUpsertChannelSQL  = sqlfs.Must("admin_sync_upsert_channel.sql")
	adminSyncUpsertTableSQL    = sqlfs.Must("admin_sync_upsert_table.sql")
	adminSyncDeleteRouteSQL    = sqlfs.Must("admin_sync_delete_route.sql")
	adminSyncDeleteTableSQL    = sqlfs.Must("admin_sync_delete_table.sql")
	adminSyncDeleteChannelSQL  = sqlfs.Must("admin_sync_delete_channel.sql")
	adminSyncUpsertRouteSQL    = sqlfs.Must("admin_sync_upsert_route.sql")
	adminSyncBumpVersionSQL    = sqlfs.Must("admin_sync_bump_version.sql")
	adminSyncSetHashSQL        = sqlfs.Must("admin_sync_set_hash.sql")
	adminSyncConfigVersionSQL  = sqlfs.Must("admin_sync_config_version.sql")
	adminSyncChannelBacklogSQL = sqlfs.Must("admin_sync_channel_backlog.sql")
)

// ErrBlocked is returned by Apply when the sync config contains a blocked
// change. It is returned even when ApplyOptions.Confirm is true.
var ErrBlocked = errors.New("admin: blocked changes present")

// ErrNeedsConfirm is returned by Apply when the sync config contains changes
// that require --confirm and Confirm is false.
var ErrNeedsConfirm = errors.New("admin: changes need --confirm")

type pgxQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// PlanResult is the outcome of diffing sync.yaml against the database.
type PlanResult struct {
	Changes      []syncconf.Change
	Warnings     []string
	Problems     []Problem
	Hash         string
	Blocked      bool
	NeedsConfirm bool
	Backfills    []string
}

// PlanOptions controls PlanWithOptions. Zero MaxOutboxAge selects the 7-day
// default, matching the janitor and LWW purge floor. A nil Clock defaults to
// clock.Real{}.
type PlanOptions struct {
	MaxOutboxAge time.Duration
	Clock        clock.Clock
}

// ApplyOptions controls Apply. Zero MaxOutboxAge selects the 7-day default.
// A nil Clock defaults to clock.Real{}.
type ApplyOptions struct {
	Confirm      bool
	MaxOutboxAge time.Duration
	Clock        clock.Clock
}

// ApplyResult describes what Apply did.
type ApplyResult struct {
	ConfigVersion int64
	NoChange      bool
	Added         int
	Modified      int
	Removed       int
}

// ReadCurrent reads hs_channel, hs_table and hs_route and returns them as a
// syncconf.Desired sorted the same way Normalize sorts.
func ReadCurrent(ctx context.Context, q pgxQuerier) (syncconf.Desired, error) {
	var d syncconf.Desired

	rows, err := q.Query(ctx, adminSyncReadChannelsSQL)
	if err != nil {
		return syncconf.Desired{}, fmt.Errorf("read hs_channel: %w", err)
	}
	d.Channels = make([]syncconf.ChannelRow, 0)
	for rows.Next() {
		var c syncconf.ChannelRow
		if err := rows.Scan(&c.Channel, &c.Priority, &c.MaxRows, &c.MaxBytes, &c.ReservedWorkers, &c.Enabled); err != nil {
			rows.Close()
			return syncconf.Desired{}, fmt.Errorf("scan hs_channel: %w", err)
		}
		d.Channels = append(d.Channels, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return syncconf.Desired{}, fmt.Errorf("read hs_channel: %w", err)
	}
	rows.Close()
	sort.Slice(d.Channels, func(i, j int) bool { return d.Channels[i].Channel < d.Channels[j].Channel })

	rows, err = q.Query(ctx, adminSyncReadTablesSQL)
	if err != nil {
		return syncconf.Desired{}, fmt.Errorf("read hs_table: %w", err)
	}
	d.Tables = make([]syncconf.TableRow, 0)
	for rows.Next() {
		var t syncconf.TableRow
		if err := rows.Scan(&t.Table, &t.Channel, &t.Capture, &t.OwnerKey); err != nil {
			rows.Close()
			return syncconf.Desired{}, fmt.Errorf("scan hs_table: %w", err)
		}
		d.Tables = append(d.Tables, t)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return syncconf.Desired{}, fmt.Errorf("read hs_table: %w", err)
	}
	rows.Close()
	sort.Slice(d.Tables, func(i, j int) bool { return d.Tables[i].Table < d.Tables[j].Table })

	rows, err = q.Query(ctx, adminSyncReadRoutesSQL)
	if err != nil {
		return syncconf.Desired{}, fmt.Errorf("read hs_route: %w", err)
	}
	d.Routes = make([]syncconf.RouteRow, 0)
	for rows.Next() {
		var r syncconf.RouteRow
		if err := rows.Scan(&r.Table, &r.FromGroup, &r.ToGroup, &r.Filter, &r.LWW, &r.Enabled); err != nil {
			rows.Close()
			return syncconf.Desired{}, fmt.Errorf("scan hs_route: %w", err)
		}
		d.Routes = append(d.Routes, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return syncconf.Desired{}, fmt.Errorf("read hs_route: %w", err)
	}
	rows.Close()
	sort.Slice(d.Routes, func(i, j int) bool {
		a, b := d.Routes[i], d.Routes[j]
		if a.Table != b.Table {
			return a.Table < b.Table
		}
		if a.FromGroup != b.FromGroup {
			return a.FromGroup < b.FromGroup
		}
		return a.ToGroup < b.ToGroup
	})

	return d, nil
}

// loadTablePKCols reads the stored pk_cols of every hs_table row keyed by
// table_name.
func loadTablePKCols(ctx context.Context, q pgxQuerier) (map[string][]string, error) {
	rows, err := q.Query(ctx, adminSyncReadTablePKsSQL)
	if err != nil {
		return nil, fmt.Errorf("read hs_table pk_cols: %w", err)
	}
	defer rows.Close()
	out := make(map[string][]string)
	for rows.Next() {
		var table string
		var cols []string
		if err := rows.Scan(&table, &cols); err != nil {
			return nil, fmt.Errorf("scan hs_table pk_cols: %w", err)
		}
		if cols == nil {
			cols = []string{}
		}
		out[table] = cols
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read hs_table pk_cols: %w", err)
	}
	return out, nil
}

// catalogPKCols reads the primary key columns of table from the database
// catalog in index order, using the same query as capture install and verify.
// A missing table or a table without a primary key returns an empty slice.
func catalogPKCols(ctx context.Context, q pgxQuerier, table string) ([]string, error) {
	schema, name, err := parseTableName(table)
	if err != nil {
		return nil, fmt.Errorf("table %q: %w", table, err)
	}
	rows, err := q.Query(ctx, adminCapturePKColsSQL, schema, name)
	if err != nil {
		return nil, fmt.Errorf("read primary key columns for %s: %w", table, err)
	}
	defer rows.Close()
	cols := []string{}
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return nil, fmt.Errorf("scan primary key column for %s: %w", table, err)
		}
		cols = append(cols, col)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read primary key columns for %s: %w", table, err)
	}
	return cols, nil
}

func pkColsDisplay(cols []string) string {
	return "{" + strings.Join(cols, ",") + "}"
}

// planChanges returns syncconf.Diff plus one informational (no-risk) change
// for each existing table whose stored pk_cols differs from the database
// catalog.
func planChanges(ctx context.Context, q pgxQuerier, current, desired syncconf.Desired, problems []Problem, maxOutboxAge time.Duration, clk clock.Clock) ([]syncconf.Change, error) {
	changes := syncconf.Diff(current, desired)
	currentTables := make(map[string]bool, len(current.Tables))
	for _, t := range current.Tables {
		currentTables[t.Table] = true
	}
	skip := make(map[string]bool)
	for _, p := range problems {
		if p.Severity == SeverityError && (p.Code == "table_missing" || p.Code == "pk_missing") {
			skip[p.Table] = true
		}
	}
	storedPK, err := loadTablePKCols(ctx, q)
	if err != nil {
		return nil, err
	}
	for _, t := range desired.Tables {
		if !currentTables[t.Table] || skip[t.Table] {
			continue
		}
		catalogPK, err := catalogPKCols(ctx, q, t.Table)
		if err != nil {
			return nil, err
		}
		oldPK := storedPK[t.Table]
		if oldPK == nil {
			oldPK = []string{}
		}
		if slices.Equal(oldPK, catalogPK) {
			continue
		}
		changes = append(changes, syncconf.Change{
			Kind:   syncconf.Modify,
			Object: "table",
			Key:    t.Table,
			Field:  "pk_cols",
			Old:    pkColsDisplay(oldPK),
			New:    pkColsDisplay(catalogPK),
		})
	}
	sortChanges(changes)
	changes, err = blockChannelRemovesWithBacklog(ctx, q, changes, maxOutboxAge, clk)
	if err != nil {
		return nil, err
	}
	return changes, nil
}

type channelBacklog struct {
	OpenBatches int64
	UnackedTxns int64
}

func (b channelBacklog) empty() bool {
	return b.OpenBatches == 0 && b.UnackedTxns == 0
}

// channelBacklogReason returns the blocked reason for a channel remove, or ""
// when there is no undelivered backlog.
func channelBacklogReason(b channelBacklog) string {
	if b.empty() {
		return ""
	}
	var parts []string
	if b.OpenBatches > 0 {
		parts = append(parts, fmt.Sprintf("%d open hs_batch", b.OpenBatches))
	}
	if b.UnackedTxns > 0 {
		parts = append(parts, fmt.Sprintf("%d unacked hs_txn", b.UnackedTxns))
	}
	return fmt.Sprintf("removing a channel would strand an undelivered backlog (%s)", strings.Join(parts, ", "))
}

// blockChannelRemovesWithBacklog upgrades a confirm-risk channel remove to
// blocked when the hub still has an open hs_batch or an unacked hs_txn for the
// channel. A channel remove already blocked by a table reference keeps its
// reason.
func blockChannelRemovesWithBacklog(ctx context.Context, q pgxQuerier, changes []syncconf.Change, maxOutboxAge time.Duration, clk clock.Clock) ([]syncconf.Change, error) {
	if maxOutboxAge <= 0 {
		maxOutboxAge = defaultMaxOutboxAge
	}
	if clk == nil {
		clk = clock.Real{}
	}
	cutoff := clk.Now().UTC().Add(-maxOutboxAge)
	for i := range changes {
		c := changes[i]
		if c.Kind != syncconf.Remove || c.Object != "channel" || c.Risk != syncconf.RiskConfirm {
			continue
		}
		var b channelBacklog
		if err := q.QueryRow(ctx, adminSyncChannelBacklogSQL, c.Key, cutoff).Scan(&b.OpenBatches, &b.UnackedTxns); err != nil {
			return nil, fmt.Errorf("check undelivered backlog for channel %s: %w", c.Key, err)
		}
		blockChannelRemoveChange(&changes[i], b)
	}
	return changes, nil
}

func blockChannelRemoveChange(c *syncconf.Change, b channelBacklog) {
	if c.Kind != syncconf.Remove || c.Object != "channel" || c.Risk != syncconf.RiskConfirm {
		return
	}
	if reason := channelBacklogReason(b); reason != "" {
		c.Risk = syncconf.RiskBlocked
		c.Reason = reason
	}
}

func changeObjectRank(o string) int {
	switch o {
	case "channel":
		return 0
	case "table":
		return 1
	case "route":
		return 2
	}
	return 3
}

func sortChanges(changes []syncconf.Change) {
	sort.SliceStable(changes, func(i, j int) bool {
		a, b := changes[i], changes[j]
		if changeObjectRank(a.Object) != changeObjectRank(b.Object) {
			return changeObjectRank(a.Object) < changeObjectRank(b.Object)
		}
		if a.Key != b.Key {
			return a.Key < b.Key
		}
		return a.Field < b.Field
	})
}

// Plan validates file, reads the current state, runs the catalog checks and
// diffs the normalised file against the database.
func Plan(ctx context.Context, pool *pgxpool.Pool, file *syncconf.File) (PlanResult, error) {
	return PlanWithOptions(ctx, pool, file, PlanOptions{})
}

// PlanWithOptions is Plan with the caller's hub max_outbox_age for the
// channel-remove backlog check.
func PlanWithOptions(ctx context.Context, pool *pgxpool.Pool, file *syncconf.File, opts PlanOptions) (PlanResult, error) {
	if file == nil {
		return PlanResult{}, errors.New("admin: sync plan: nil file")
	}
	if err := file.Validate(); err != nil {
		return PlanResult{}, fmt.Errorf("admin: sync plan: %w", err)
	}
	warnings := file.Warnings()
	current, err := ReadCurrent(ctx, pool)
	if err != nil {
		return PlanResult{}, fmt.Errorf("admin: sync plan: %w", err)
	}
	desired := file.Normalize()
	problems, err := CheckDesired(ctx, pool, desired)
	if err != nil {
		return PlanResult{}, fmt.Errorf("admin: sync plan: %w", err)
	}
	tables := make([]string, len(desired.Tables))
	for i, t := range desired.Tables {
		tables[i] = t.Table
	}
	eligibility, err := CheckEligibility(ctx, pool, tables)
	if err != nil {
		return PlanResult{}, fmt.Errorf("admin: sync plan: %w", err)
	}
	problems = append(problems, eligibility...)
	ownershipProblems, err := planOwnershipProblems(ctx, pool, desired)
	if err != nil {
		return PlanResult{}, fmt.Errorf("admin: sync plan: %w", err)
	}
	problems = append(problems, ownershipProblems...)
	sort.SliceStable(problems, func(i, j int) bool {
		a, b := problems[i], problems[j]
		if a.Table != b.Table {
			return a.Table < b.Table
		}
		if a.Code != b.Code {
			return a.Code < b.Code
		}
		return a.Message < b.Message
	})
	changes, err := planChanges(ctx, pool, current, desired, problems, opts.MaxOutboxAge, opts.Clock)
	if err != nil {
		return PlanResult{}, fmt.Errorf("admin: sync plan: %w", err)
	}

	res := PlanResult{
		Changes:   changes,
		Warnings:  warnings,
		Problems:  problems,
		Hash:      desired.Hash(),
		Backfills: backfillCommands(changes),
	}
	for _, c := range changes {
		switch c.Risk {
		case syncconf.RiskBlocked:
			res.Blocked = true
		case syncconf.RiskConfirm:
			res.NeedsConfirm = true
		}
	}
	return res, nil
}

func backfillCommands(changes []syncconf.Change) []string {
	var out []string
	for _, c := range changes {
		if c.Object != "route" || c.Risk != syncconf.RiskConfirm || !strings.Contains(c.Reason, "admin backfill") {
			continue
		}
		table, _, toGroup, err := parseRouteKey(c.Key)
		if err != nil {
			continue
		}
		out = append(out, fmt.Sprintf("hubsync admin backfill --table %s --node %s", table, toGroup))
	}
	return out
}

func parseRouteKey(key string) (table, from, to string, err error) {
	colon := strings.LastIndex(key, ":")
	if colon <= 0 {
		return "", "", "", fmt.Errorf("invalid route key %q", key)
	}
	table = key[:colon]
	rest := key[colon+1:]
	arrow := strings.Index(rest, "->")
	if arrow <= 0 || arrow+2 >= len(rest) {
		return "", "", "", fmt.Errorf("invalid route key %q", key)
	}
	from = rest[:arrow]
	to = rest[arrow+2:]
	return table, from, to, nil
}

// Apply writes file to the database in one transaction. It validates and
// plans first, refuses blocked changes even with Confirm, requires Confirm for
// risky changes, and leaves config_version untouched when there is no change.
func Apply(ctx context.Context, pool *pgxpool.Pool, file *syncconf.File, opts ApplyOptions) (ApplyResult, error) {
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	plan, err := PlanWithOptions(ctx, pool, file, PlanOptions{MaxOutboxAge: opts.MaxOutboxAge, Clock: opts.Clock})
	if err != nil {
		return ApplyResult{}, err
	}
	if err := planProblemError(plan.Problems); err != nil {
		return ApplyResult{}, err
	}
	if plan.Blocked {
		return ApplyResult{}, blockedError(plan.Changes)
	}
	if plan.NeedsConfirm && !opts.Confirm {
		return ApplyResult{}, needsConfirmError(plan.Changes)
	}

	desired := file.Normalize()
	if len(plan.Changes) == 0 {
		version, err := currentConfigVersion(ctx, pool)
		if err != nil {
			return ApplyResult{}, fmt.Errorf("admin: apply: %w", err)
		}
		return ApplyResult{ConfigVersion: version, NoChange: true}, nil
	}

	var result ApplyResult
	err = db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, adminSyncLockSQL); err != nil {
			return fmt.Errorf("take sync config lock: %w", err)
		}
		problems, err := CheckDesired(ctx, tx, desired)
		if err != nil {
			return fmt.Errorf("check desired tables: %w", err)
		}
		if err := planProblemError(problems); err != nil {
			return err
		}
		current, err := ReadCurrent(ctx, tx)
		if err != nil {
			return err
		}
		changes, err := planChanges(ctx, tx, current, desired, problems, opts.MaxOutboxAge, opts.Clock)
		if err != nil {
			return err
		}
		if hasRisk(changes, syncconf.RiskBlocked) {
			return blockedError(changes)
		}
		if hasRisk(changes, syncconf.RiskConfirm) && !opts.Confirm {
			return needsConfirmError(changes)
		}
		if len(changes) == 0 {
			version, err := queryConfigVersion(ctx, tx)
			if err != nil {
				return err
			}
			result = ApplyResult{ConfigVersion: version, NoChange: true}
			return nil
		}
		if err := applyChanges(ctx, tx, desired, changes); err != nil {
			return err
		}
		var version int64
		if err := tx.QueryRow(ctx, adminSyncBumpVersionSQL).Scan(&version); err != nil {
			return fmt.Errorf("bump config_version: %w", err)
		}
		if _, err := tx.Exec(ctx, adminSyncSetHashSQL, desired.Hash()); err != nil {
			return fmt.Errorf("set config_hash: %w", err)
		}
		added, modified, removed := countChanges(changes)
		result = ApplyResult{
			ConfigVersion: version,
			Added:         added,
			Modified:      modified,
			Removed:       removed,
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrBlocked) || errors.Is(err, ErrNeedsConfirm) || errors.Is(err, ErrPlanErrors) {
			return ApplyResult{}, err
		}
		return ApplyResult{}, fmt.Errorf("admin: apply: %w", err)
	}
	return result, nil
}

func applyChanges(ctx context.Context, tx pgx.Tx, desired syncconf.Desired, changes []syncconf.Change) error {
	for _, c := range desired.Channels {
		if _, err := tx.Exec(ctx, adminSyncUpsertChannelSQL,
			c.Channel, c.Priority, c.MaxRows, c.MaxBytes, c.ReservedWorkers, c.Enabled); err != nil {
			return fmt.Errorf("upsert channel %s: %w", c.Channel, err)
		}
	}
	for _, t := range desired.Tables {
		pkCols, err := catalogPKCols(ctx, tx, t.Table)
		if err != nil {
			return fmt.Errorf("read primary key columns for %s: %w", t.Table, err)
		}
		if _, err := tx.Exec(ctx, adminSyncUpsertTableSQL,
			t.Table, t.Channel, t.Capture, pkCols, t.OwnerKey); err != nil {
			return fmt.Errorf("upsert table %s: %w", t.Table, err)
		}
	}
	// Delete in FK-safe order: routes reference tables, tables reference channels.
	for _, c := range changes {
		if c.Kind != syncconf.Remove || c.Object != "route" {
			continue
		}
		table, from, to, err := parseRouteKey(c.Key)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, adminSyncDeleteRouteSQL, table, from, to); err != nil {
			return fmt.Errorf("delete route %s: %w", c.Key, err)
		}
	}
	for _, c := range changes {
		if c.Kind != syncconf.Remove || c.Object != "table" {
			continue
		}
		if _, err := tx.Exec(ctx, adminSyncDeleteTableSQL, c.Key); err != nil {
			return fmt.Errorf("delete table %s: %w", c.Key, err)
		}
	}
	for _, c := range changes {
		if c.Kind != syncconf.Remove || c.Object != "channel" {
			continue
		}
		if _, err := tx.Exec(ctx, adminSyncDeleteChannelSQL, c.Key); err != nil {
			return fmt.Errorf("delete channel %s: %w", c.Key, err)
		}
	}
	for _, r := range desired.Routes {
		if _, err := tx.Exec(ctx, adminSyncUpsertRouteSQL,
			r.Table, r.FromGroup, r.ToGroup, r.Filter, r.LWW, r.Enabled); err != nil {
			return fmt.Errorf("upsert route %s:%s->%s: %w", r.Table, r.FromGroup, r.ToGroup, err)
		}
	}
	return nil
}

func hasRisk(changes []syncconf.Change, risk syncconf.Risk) bool {
	for _, c := range changes {
		if c.Risk == risk {
			return true
		}
	}
	return false
}

func countChanges(changes []syncconf.Change) (added, modified, removed int) {
	for _, c := range changes {
		switch c.Kind {
		case syncconf.Add:
			added++
		case syncconf.Modify:
			modified++
		case syncconf.Remove:
			removed++
		}
	}
	return added, modified, removed
}

func changeSummary(c syncconf.Change) string {
	s := fmt.Sprintf("%s %s %s", c.Kind, c.Object, c.Key)
	if c.Field != "" {
		s += fmt.Sprintf(" %s: %s -> %s", c.Field, c.Old, c.New)
	}
	return s
}

func blockedError(changes []syncconf.Change) error {
	var parts []string
	for _, c := range changes {
		if c.Risk == syncconf.RiskBlocked {
			parts = append(parts, changeSummary(c))
		}
	}
	return fmt.Errorf("%w: %s", ErrBlocked, strings.Join(parts, "; "))
}

func needsConfirmError(changes []syncconf.Change) error {
	var parts []string
	for _, c := range changes {
		if c.Risk == syncconf.RiskConfirm {
			parts = append(parts, changeSummary(c))
		}
	}
	return fmt.Errorf("%w: %s", ErrNeedsConfirm, strings.Join(parts, "; "))
}

func currentConfigVersion(ctx context.Context, q pgxQuerier) (int64, error) {
	v, err := queryConfigVersion(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("read config_version: %w", err)
	}
	return v, nil
}

func queryConfigVersion(ctx context.Context, q pgxQuerier) (int64, error) {
	var v int64
	if err := q.QueryRow(ctx, adminSyncConfigVersionSQL).Scan(&v); err != nil {
		return 0, fmt.Errorf("read config_version: %w", err)
	}
	return v, nil
}
