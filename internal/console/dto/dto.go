// Package dto is the frozen contract of the Hubsync web console (D-026).
//
// Everything the browser sees is one of these types, encoded as JSON under
// /console/api. The Go types are the single source: the web app derives its
// TypeScript types from this file, the store packages produce these values and
// the HTTP layer in internal/console only moves them.
//
// Conventions:
//   - Times are RFC 3339 UTC (time.Time). Durations are float seconds in a
//     field whose name ends in Seconds.
//   - A pointer field is "not collected": the hub has no source for it today
//     (for example agent disk space). It is encoded as null and the UI shows
//     "not collected". A zero value always means a real zero.
//   - Counts that can be huge use int64.
//   - No type here carries a secret or a row value, except ColumnCompare, which
//     shows the incoming row of one failing change to a logged-in admin.
package dto

import "time"

// Range is a chart window chosen in the UI.
type Range string

const (
	Range1h  Range = "1h"
	Range6h  Range = "6h"
	Range24h Range = "24h"
	Range7d  Range = "7d"
)

// Point is one chart sample: T is unix seconds.
type Point struct {
	T int64   `json:"t"`
	V float64 `json:"v"`
}

// Bucket is one bar of a distribution (agent versions, schema versions).
type Bucket struct {
	Label string `json:"label"`
	Count int    `json:"count"`
}

// Spoke states, worst first. The UI colours them: failing and schema_behind
// red, behind, paced and slow_link amber, disconnected hollow, the rest green.
const (
	StateFailing      = "failing"       // an unacked batch failed and the channel is blocked or retrying
	StateSchemaBehind = "schema_behind" // spoke reports an older schema_version than the hub
	StateBlocked      = "blocked"       // hs_node.status = blocked
	StateDisconnected = "disconnected"  // last_seen older than 60 s (hello cadence is the poll interval)
	StatePaced        = "paced"         // hub admission control is slowing this spoke (429 channel_busy)
	StateSlowLink     = "slow_link"     // rtt or retries above the slow link thresholds
	StateBehind       = "behind"        // lag above the target but flowing
	StateNeedsLoad    = "needs_load"
	StateLoading      = "loading"
	StateDisabled     = "disabled"
	StateInSync       = "in_sync"
)

// Build identifies the running hub.
type Build struct {
	Version       string `json:"version"`
	Commit        string `json:"commit"`
	ConfigVersion int64  `json:"config_version"`
	SchemaVersion int    `json:"schema_version"`
	Environment   string `json:"environment"` // "prod" label in the sidebar; hub.console.environment, default "prod"
}

// Me is the answer of GET /console/api/me.
type Me struct {
	Username   string `json:"username"`
	MustChange bool   `json:"must_change"` // true while the generated first-run password is still in use
	Build      Build  `json:"build"`
	Health     Health `json:"health"`
}

// Health is the sidebar footer.
type Health struct {
	Hub      string `json:"hub"`      // "ok" | "degraded"
	Database string `json:"database"` // "ok" | "down"
}

// ---- Overview -------------------------------------------------------------

// Banner is the status line at the top of Overview.
type Banner struct {
	Level        string `json:"level"` // "ok" | "warn" | "error"
	Title        string `json:"title"`
	Detail       string `json:"detail"`
	Failing      int    `json:"failing"`
	Behind       int    `json:"behind"`
	Disconnected int    `json:"disconnected"`
	InSync       int    `json:"in_sync"`
}

// OldestUnsynced is the age of the oldest transaction not acked by the hub.
type OldestUnsynced struct {
	Seconds float64 `json:"seconds"`
	Spoke   string  `json:"spoke"`
	Offline bool    `json:"offline"`
}

// Tiles are the five headline numbers.
type Tiles struct {
	Failing           int            `json:"failing"`
	FailingSince      *time.Time     `json:"failing_since,omitempty"` // oldest failing spoke
	FailingSeries     []Point        `json:"failing_series"`
	Behind            int            `json:"behind"`
	BehindSeries      []Point        `json:"behind_series"`
	WorstBehindSpoke  string         `json:"worst_behind_spoke"`
	WorstBehindSecond float64        `json:"worst_behind_seconds"`
	LagTargetSeconds  float64        `json:"lag_target_seconds"` // hub.console.lag_target, default 30
	OldestUnsynced    OldestUnsynced `json:"oldest_unsynced"`
	LagMedianSeconds  *float64       `json:"lag_median_seconds"`
	LagP99Seconds     *float64       `json:"lag_p99_seconds"`
	ChangesWaiting    int64          `json:"changes_waiting"`
	ShareToHub        *float64       `json:"share_to_hub"` // 0..1 of waiting changes that are headed to the hub
}

// Annotation marks a moment on a chart: a config change, a failing spoke.
type Annotation struct {
	T     int64  `json:"t"`
	Label string `json:"label"`
	Kind  string `json:"kind"` // "config" | "failing" | "pacing"
}

// LagChart is "replication lag, all spokes". HistorySince is the first sample
// the hub holds (history is kept in memory and restarts with the hub): when it
// is later than the start of the chosen range the UI says "history since ...".
type LagChart struct {
	HistorySince *time.Time   `json:"history_since"`
	Median       []Point      `json:"median"`
	P99          []Point      `json:"p99"`
	Annotations  []Annotation `json:"annotations"`
}

// FailingItem is one entry of "failing now".
type FailingItem struct {
	Kind    string    `json:"kind"` // "apply_failed" | "schema_behind" | "blocked" | "offline"
	Title   string    `json:"title"`
	Detail  string    `json:"detail"` // sanitized: SQLSTATE, constraint, column names; never row values
	Since   time.Time `json:"since"`
	Spokes  []string  `json:"spokes"`
	BatchID string    `json:"batch_id,omitempty"` // set for apply_failed on one spoke
	Actions []string  `json:"actions"`            // subset of "retry" "open" "skip" "copy_migration" "show"
}

// TopoSpoke is one dot of the topology: distance = lag, sector = zone.
type TopoSpoke struct {
	ID         string  `json:"id"`
	Zone       string  `json:"zone"`
	LagSeconds float64 `json:"lag_seconds"`
	State      string  `json:"state"`
}

// Rates is "changes per second at the hub".
type Rates struct {
	InPerSecond        float64  `json:"in_per_second"`
	OutPerSecond       float64  `json:"out_per_second"`
	In                 []Point  `json:"in"`
	Out                []Point  `json:"out"`
	PeakIn             float64  `json:"peak_in"`
	PeakOut            float64  `json:"peak_out"`
	FanOut             *float64 `json:"fan_out"` // copies per change
	ApplyRowsPerSecond *float64 `json:"apply_rows_per_second"`
	DuplicateBatches   int64    `json:"duplicate_batches"`
	ConflictsResolved  int64    `json:"conflicts_resolved"`
}

// HubHealth is the "hub health" panel.
type HubHealth struct {
	ApplyWorkersBusy  int      `json:"apply_workers_busy"`
	ApplyWorkersTotal int      `json:"apply_workers_total"`
	DBConnections     int      `json:"db_connections"`
	DBMaxConnections  int      `json:"db_max_connections"`
	DiskUsedBytes     *int64   `json:"disk_used_bytes"`
	DiskTotalBytes    *int64   `json:"disk_total_bytes"`
	DiskGrowthPerDay  *int64   `json:"disk_growth_bytes_per_day"`
	OutboxBytes       int64    `json:"outbox_bytes"`
	OutboxDaysKept    int      `json:"outbox_days_kept"`
	StandbyLagSeconds *float64 `json:"standby_lag_seconds"`
	Primary           string   `json:"primary"` // database host label
}

// Overview is GET /console/api/overview?range=.
type Overview struct {
	GeneratedAt time.Time     `json:"generated_at"`
	Range       Range         `json:"range"`
	Banner      Banner        `json:"banner"`
	Tiles       Tiles         `json:"tiles"`
	Lag         LagChart      `json:"lag"`
	Failing     []FailingItem `json:"failing"`
	// FailedBatchesTruncated is true when more than the newest 1000 failed
	// batches exist and only those were grouped. The uncovered-peer item is
	// omitted in that case because a failing spoke's batch may be older than
	// the cap.
	FailedBatchesTruncated bool        `json:"failed_batches_truncated"`
	Topology               []TopoSpoke `json:"topology"`
	TopologyCounts         []Bucket    `json:"topology_counts"` // under 5s, 5-30s, 30s-5m, failing, disconnected
	Rates                  Rates       `json:"rates"`
	FurthestBehind         []SpokeRow  `json:"furthest_behind"` // five rows
	Hub                    HubHealth   `json:"hub"`
}

// ---- Performance ----------------------------------------------------------

// Stage is one segment of the latency bar.
type Stage struct {
	Key     string  `json:"key"` // capture | batching | network | hub_queue | apply | delivery
	Label   string  `json:"label"`
	Seconds float64 `json:"seconds"`
}

// Latency is "where a change spends its time". Stages the hub cannot time
// stay out of the slice; Complete says whether all six are present.
type Latency struct {
	P50      []Stage `json:"p50"`
	P99      []Stage `json:"p99"`
	P50Total float64 `json:"p50_total_seconds"`
	P99Total float64 `json:"p99_total_seconds"`
	Complete bool    `json:"complete"`
	Insight  string  `json:"insight"` // one sentence, generated from the numbers
}

// HeatRow is one row of a heat map: a name and one value per column.
type HeatRow struct {
	Name   string  `json:"name"`
	Values []int64 `json:"values"`
	Total  int64   `json:"total"`
}

// Heat is a labelled matrix: changes per channel by hour, conflicts per table by zone.
type Heat struct {
	Columns []string  `json:"columns"`
	Rows    []HeatRow `json:"rows"`
	Total   int64     `json:"total"`
	Insight string    `json:"insight"`
}

// ApplyTimes is "batch apply time at hub".
type ApplyTimes struct {
	Batches       int64    `json:"batches"`
	Buckets       []Bucket `json:"buckets"` // <10ms 10-50 50-100 .1-.5s .5-1s 1-5s >5s
	FastPathShare *float64 `json:"fast_path_share"`
	FastPathNote  string   `json:"fast_path_note"`
}

// StatementStat is one entry of "slowest statements".
type StatementStat struct {
	Text      string  `json:"text"` // normalised, truncated, no literals
	Calls     int64   `json:"calls"`
	MeanMs    float64 `json:"mean_ms"`
	TotalSecs float64 `json:"total_seconds"`
}

// DBPressure is "hub database pressure".
type DBPressure struct {
	Source          string          `json:"source"`
	CommitQueueP99  *float64        `json:"commit_queue_p99_ms"`
	LockWaitsPerMin *float64        `json:"lock_waits_per_min"`
	CacheHit        *float64        `json:"cache_hit"`  // 0..1
	Statements      []StatementStat `json:"statements"` // empty when pg_stat_statements is missing
}

// CaptureCost is "capture cost on spokes". Agents report only a mean per
// call per spoke in /hello telemetry (capture_mean_ms); there are no
// percentiles and no per-table breakdown.
type CaptureCost struct {
	MeanMs *float64    `json:"mean_ms"`
	Tables []TableCost `json:"tables"`
}

// TableCost is the capture cost of one table.
type TableCost struct {
	Table  string  `json:"table"`
	MeanMs float64 `json:"mean_ms"`
	Note   string  `json:"note"`
}

// NetworkRow is one spoke in "network, heaviest spokes".
type NetworkRow struct {
	Spoke         string   `json:"spoke"`
	SentTodayRows int64    `json:"sent_today_rows"` // rows pushed today, not bytes
	Compression   *float64 `json:"compression"`     // ratio; not reported, null
	RTTMs         *float64 `json:"rtt_ms"`
	RetryRate     *float64 `json:"retry_rate"`
	Timeouts      *int64   `json:"timeouts"`
}

// CapacityItem is one bar of "capacity".
type CapacityItem struct {
	Key    string   `json:"key"` // apply_throughput | disk | spokes | retention
	Label  string   `json:"label"`
	Value  string   `json:"value"`  // already formatted: "9,880 of 14,000 rows/s"
	Ratio  float64  `json:"ratio"`  // 0..1 for the bar
	Marker *float64 `json:"marker"` // 0..1 warning line
	Note   string   `json:"note"`
	Level  string   `json:"level"` // ok | warn | error
}

// Performance is GET /console/api/performance?range=.
type Performance struct {
	GeneratedAt    time.Time      `json:"generated_at"`
	Range          Range          `json:"range"`
	Latency        Latency        `json:"latency"`
	ChangesByHour  Heat           `json:"changes_by_hour"`  // rows are channels; per-table hourly counts are not stored
	ChangesByTable []Bucket       `json:"changes_by_table"` // per day, from hs_outbox
	Conflicts      Heat           `json:"conflicts"`        // rows are tables, columns are zones
	ApplyTimes     ApplyTimes     `json:"apply_times"`
	DB             DBPressure     `json:"db"`
	Capture        CaptureCost    `json:"capture"`
	Network        []NetworkRow   `json:"network"`
	Capacity       []CapacityItem `json:"capacity"`
}

// ---- Spokes ---------------------------------------------------------------

// SpokeRow is one row of the spoke list and of "furthest behind".
type SpokeRow struct {
	ID              string     `json:"id"`
	Zone            string     `json:"zone"`
	Tags            []string   `json:"tags"`
	State           string     `json:"state"`
	StateDetail     string     `json:"state_detail"` // "can't apply 3 changes", "clock off 3.4s"
	LagSeconds      float64    `json:"lag_seconds"`
	LagSeries       []Point    `json:"lag_series"`     // last 6 hours
	WaitingToHub    *int64     `json:"waiting_to_hub"` // null until the agent reports telemetry backlog_rows
	WaitingToSpoke  int64      `json:"waiting_to_spoke"`
	LastSeen        *time.Time `json:"last_seen"`
	LastSeenSeconds *float64   `json:"last_seen_seconds"`
	AgentVersion    string     `json:"agent_version"`
	SchemaVersion   *int       `json:"schema_version"`
}

// ConfigRollout is the third fleet card.
type ConfigRollout struct {
	Version   int64      `json:"version"`
	Applied   *int       `json:"applied"` // null: the hub does not record per-node config version
	Waiting   int        `json:"waiting"`
	AppliedAt *time.Time `json:"applied_at"`
}

// Fleet is the strip of three cards above the spoke list.
type Fleet struct {
	AgentVersions  []Bucket      `json:"agent_versions"`
	LatestAgent    string        `json:"latest_agent"`
	SchemaVersions []Bucket      `json:"schema_versions"`
	LatestSchema   int           `json:"latest_schema"`
	Config         ConfigRollout `json:"config"`
}

// SpokesPage is GET /console/api/spokes?filter=&q=&zone=&limit=&offset=.
// filter is one of all failing behind disconnected old_agent.
type SpokesPage struct {
	Total  int            `json:"total"`
	Counts map[string]int `json:"counts"`
	Fleet  Fleet          `json:"fleet"`
	Zones  []string       `json:"zones"`
	Rows   []SpokeRow     `json:"rows"`
}

// ---- Spoke detail ---------------------------------------------------------

// ColumnCompare is one line of the failing-change comparison table. Local is
// empty when the hub cannot see the spoke's row, which is the normal case
// today: only the incoming side is shown then and LocalKnown is false.
type ColumnCompare struct {
	Column     string `json:"column"`
	Incoming   string `json:"incoming"`
	Local      string `json:"local"`
	LocalKnown bool   `json:"local_known"`
	Differs    bool   `json:"differs"`
}

// FailingChange is the "failing change" panel of one spoke.
type FailingChange struct {
	BatchID         string          `json:"batch_id"`
	Channel         string          `json:"channel"`
	Table           string          `json:"table"`
	Summary         string          `json:"summary"` // plain sentence for a human
	Error           string          `json:"error"`   // sanitized hs_batch.last_error
	Attempts        int             `json:"attempts"`
	MaxAttempts     int             `json:"max_attempts"`
	QueuedBehind    int             `json:"queued_behind"`
	SameErrorSpokes int             `json:"same_error_spokes"`
	Compare         []ColumnCompare `json:"compare"`
	Since           time.Time       `json:"since"`
}

// Queue is one channel of one spoke.
type Queue struct {
	Channel   string `json:"channel"`
	Direction string `json:"direction"` // "to hub" | "from hub" | "both"
	Behind    int64  `json:"behind"`
	State     string `json:"state"` // ok | blocked | idle | paced
}

// Event is one line of the spoke event log.
type Event struct {
	T       time.Time `json:"t"`
	Level   string    `json:"level"` // inf | wrn | err
	Message string    `json:"message"`
}

// AgentHealth is the right-hand "agent" panel. Every gauge is null until agents
// report it in /hello telemetry and stays null when the report is stale.
type AgentHealth struct {
	UptimeSeconds        *float64 `json:"uptime_seconds"`
	DiskFreeBytes        *int64   `json:"disk_free_bytes"`
	DiskTotalBytes       *int64   `json:"disk_total_bytes"`
	OutboxRows           *int64   `json:"outbox_rows"`
	OutboxDaysKept       *float64 `json:"outbox_days_kept"`
	CaptureMeanMs        *float64 `json:"capture_mean_ms"`
	MemoryBytes          *int64   `json:"memory_bytes"`
	Compression          string   `json:"compression"`
	OldestOpenTxnSeconds *float64 `json:"oldest_open_txn_seconds"`
	Goroutines           *int64   `json:"goroutines"`
	DBBytes              *int64   `json:"db_bytes"`
}

// SpokeDetail is GET /console/api/spokes/{id}.
type SpokeDetail struct {
	Row                SpokeRow   `json:"row"`
	LagSince           *time.Time `json:"lag_since"`
	LagTrend           string     `json:"lag_trend"` // rising | flat | falling
	RTTMs              *float64   `json:"rtt_ms"`
	ClockOffsetSeconds *float64   `json:"clock_offset_seconds"`
	ClockLimitSeconds  float64    `json:"clock_limit_seconds"`
	ChangesSentToday   *int64     `json:"changes_sent_today"` // null until the agent reports sent_today_rows
	ChangesRecvToday   int64      `json:"changes_received_today"`
	Retries            *int64     `json:"retries"`
	Timeouts           *int64     `json:"timeouts"`
	TelemetryAt        *time.Time `json:"telemetry_at"`
	// Per-stage means over the agent's 5 minute window (agent-side), the retry
	// rate (retries_total / attempts_total, 0..1) and the seconds the agent
	// spent answered 429 channel_busy in that window. Null when not reported.
	PushMeanMs   *float64       `json:"push_mean_ms"`
	PullMeanMs   *float64       `json:"pull_mean_ms"`
	ApplyMeanMs  *float64       `json:"apply_mean_ms"`
	RetryRate    *float64       `json:"retry_rate"`
	PacedSeconds *float64       `json:"paced_seconds"`
	PushError    *PushError     `json:"push_error"`   // hub rejected this spoke's push; null when none
	PushSkipped  *PushSkipped   `json:"push_skipped"` // last push from this spoke had unrouted rows skipped; null when none
	Failing      *FailingChange `json:"failing"`
	Agent        AgentHealth    `json:"agent"`
	LagSend      []Point        `json:"lag_send"`
	LagReceive   []Point        `json:"lag_receive"`
	Queues       []Queue        `json:"queues"`
	QueueNote    string         `json:"queue_note"`
	Events       []Event        `json:"events"`
	Token        TokenInfo      `json:"token"`
}

// PushError is the hub's record of a rejected push from this spoke (D-037):
// apply_failed, too_large or bad_batch. It disappears with the next push the
// hub accepts. The message is the hub's sanitised error text, no row data.
type PushError struct {
	At      *time.Time `json:"at"`
	Code    string     `json:"code"`
	Message string     `json:"message"`
	Channel string     `json:"channel"`
}

// PushSkipped is the hub's record of a push from this spoke that had rows
// skipped because their table had no enabled route to the hub. The batch was
// still acknowledged; the message is the hub's sanitised text, no row data.
type PushSkipped struct {
	At      *time.Time `json:"at"`
	Code    string     `json:"code"`
	Message string     `json:"message"`
	Channel string     `json:"channel"`
	Tables  []string   `json:"tables"`
	Rows    int64      `json:"rows"`
}

// TokenInfo is the token state shown on the spoke page (never the token).
type TokenInfo struct {
	PreviousValidUntil *time.Time `json:"previous_valid_until"`
	GraceSeconds       *float64   `json:"grace_seconds"`
}

// ---- Errors and conflicts ------------------------------------------------

// ErrorGroup is one line of the Errors page: spokes with the same error are grouped.
type ErrorGroup struct {
	Kind    string    `json:"kind"`
	Title   string    `json:"title"`
	Detail  string    `json:"detail"`
	Channel string    `json:"channel"`
	Table   string    `json:"table"`
	Spokes  []string  `json:"spokes"`
	Batches []string  `json:"batches"`
	First   time.Time `json:"first"`
	Last    time.Time `json:"last"`
	Count   int       `json:"count"`
}

// DeadLetter is one hs_dead_letter entry (rows are not included).
type DeadLetter struct {
	ID       int64     `json:"id"`
	At       time.Time `json:"at"`
	BatchID  string    `json:"batch_id"`
	CommitNo int64     `json:"commit_no"`
	Error    string    `json:"error"`
	Rows     int       `json:"rows"`
}

// ErrorsPage is GET /console/api/errors.
type ErrorsPage struct {
	Groups      []ErrorGroup `json:"groups"`
	DeadLetters []DeadLetter `json:"dead_letters"`
	// FailedBatchesTruncated is true when more than the newest 1000 failed
	// batches exist; each group's Count and First only cover those newest rows.
	FailedBatchesTruncated bool `json:"failed_batches_truncated"`
}

// ConflictRow is one hs_conflict_log entry.
type ConflictRow struct {
	ID       int64             `json:"id"`
	At       time.Time         `json:"at"`
	Table    string            `json:"table"`
	PK       map[string]string `json:"pk"`
	Origin   string            `json:"origin"`
	Decision string            `json:"decision"` // incoming_won | local_won
	Fields   []ColumnCompare   `json:"fields"`   // only the columns that differ
}

// ConflictsPage is GET /console/api/conflicts?table=&origin=&limit=&before=.
type ConflictsPage struct {
	Total int64         `json:"total_in_range"`
	Rows  []ConflictRow `json:"rows"`
	Next  int64         `json:"next_before"` // 0 when there is no more
}

// ---- Config ---------------------------------------------------------------

// ConfigState is GET /console/api/config: the live sync config.
type ConfigState struct {
	Version   int64           `json:"version"`
	YAML      string          `json:"yaml"` // normalised rendering of what is live
	AppliedBy string          `json:"applied_by"`
	AppliedAt *time.Time      `json:"applied_at"`
	Tables    []ConfigTable   `json:"tables"`
	Channels  []ConfigChannel `json:"channels"`
	Routes    []ConfigRoute   `json:"routes"`
	// Known lists application tables found in the hub catalog that are not
	// synced yet, with their primary key, so the editor can offer them.
	Known []KnownTable `json:"known"`
}

// ConfigTable is one synced table.
type ConfigTable struct {
	Name    string   `json:"name"`
	Channel string   `json:"channel"`
	Capture string   `json:"capture"` // row | statement
	Key     []string `json:"key"`
	Sync    bool     `json:"sync"`
}

// ConfigChannel is one channel.
type ConfigChannel struct {
	Name            string `json:"name"`
	Priority        int    `json:"priority"`
	MaxRows         int    `json:"max_rows"`
	MaxBytes        int64  `json:"max_bytes"`
	ReservedWorkers int    `json:"reserved_workers"`
	Enabled         bool   `json:"enabled"`
}

// ConfigRoute is one route.
type ConfigRoute struct {
	Tables []string `json:"tables"`
	From   string   `json:"from"`
	To     string   `json:"to"`
	Filter string   `json:"filter"`
	LWW    bool     `json:"lww"`
}

// KnownTable is a catalog table that can be added to the config.
type KnownTable struct {
	Name string   `json:"name"`
	Key  []string `json:"key"`
}

// PlanRequest is the body of POST /console/api/config/plan and /apply.
type PlanRequest struct {
	YAML    string `json:"yaml"`
	Confirm bool   `json:"confirm"` // apply only: acknowledge risky changes
}

// PlanChange is one line of "what applying does".
type PlanChange struct {
	Verb   string `json:"verb"`   // add | set | remove
	Object string `json:"object"` // channel | table | route
	Key    string `json:"key"`
	Text   string `json:"text"` // plain sentence: "bulk batch size 20,000 to 50,000 rows"
	Risky  bool   `json:"risky"`
}

// PlanCheck is one line of "checks".
type PlanCheck struct {
	Severity string `json:"severity"` // pass | warning | error
	Code     string `json:"code"`
	Table    string `json:"table"`
	Text     string `json:"text"`
}

// PlanResult is the answer of plan and apply.
type PlanResult struct {
	Valid        bool         `json:"valid"` // false when the YAML does not parse or validate; Error says why
	Error        string       `json:"error"`
	Changes      []PlanChange `json:"changes"`
	Checks       []PlanCheck  `json:"checks"`
	Blocked      bool         `json:"blocked"` // an error check prevents applying
	NeedsConfirm bool         `json:"needs_confirm"`
	Backfills    []string     `json:"backfills"`
	Hash         string       `json:"hash"`
	NewVersion   int64        `json:"new_version"` // set by apply
	Applied      bool         `json:"applied"`
}

// ---- Writes ---------------------------------------------------------------

// NewSpokeRequest is the body of POST /console/api/spokes.
type NewSpokeRequest struct {
	ID   string   `json:"id"`
	Zone string   `json:"zone"`
	Tags []string `json:"tags"`
}

// InstallSnippets are the three tabs of "add a spoke".
type InstallSnippets struct {
	Docker  string `json:"docker"`
	Systemd string `json:"systemd"`
	Windows string `json:"windows"`
}

// NewSpokeResult is shown once: the token is not stored in clear and cannot be read again.
type NewSpokeResult struct {
	ID        string          `json:"id"`
	Token     string          `json:"token"`
	Install   InstallSnippets `json:"install"`
	Checklist []string        `json:"checklist"`
}

// RotateResult is the answer of POST /spokes/{id}/rotate-token.
type RotateResult struct {
	Token              string     `json:"token"`
	PreviousValidUntil *time.Time `json:"previous_valid_until"`
}

// ActionRequest is the optional body of spoke and batch actions.
type ActionRequest struct {
	Confirm bool `json:"confirm"`
}

// SettingsView is GET /console/api/settings: read-only hub settings plus the
// security check, so an admin sees what the hub runs with.
type SettingsView struct {
	Build               Build           `json:"build"`
	Listen              string          `json:"listen"`
	ConsoleListen       string          `json:"console_listen"`
	TLS                 bool            `json:"tls"`
	ApplyWorkers        int             `json:"apply_workers"`
	OnRowError          string          `json:"on_row_error"`
	MaxOutboxAgeSeconds float64         `json:"max_outbox_age_seconds"`
	TokenGraceSeconds   float64         `json:"token_grace_seconds"`
	LagTargetSeconds    float64         `json:"lag_target_seconds"`
	Security            []SecurityIssue `json:"security"`
}

// SecurityIssue mirrors admin security check.
type SecurityIssue struct {
	Severity string `json:"severity"`
	Code     string `json:"code"`
	Text     string `json:"text"`
}

// LoginRequest is the body of POST /console/api/login.
type LoginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// CredentialsRequest is the body of POST /console/api/credentials: change the
// password and optionally the username.
type CredentialsRequest struct {
	CurrentPassword string `json:"current_password"`
	NewUsername     string `json:"new_username"` // empty keeps the current one
	NewPassword     string `json:"new_password"` // at least 12 characters
}

// ErrorBody is the error envelope of every non-2xx answer.
type ErrorBody struct {
	Error struct {
		Code    string `json:"code"` // unauthorized | forbidden | bad_request | not_found | conflict | busy | internal
		Message string `json:"message"`
	} `json:"error"`
}
