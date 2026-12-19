// Package store implements the read side of the Hubsync console that comes
// straight from the hub database: the spoke list and detail, the errors page,
// conflicts and the fleet snapshot.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	tokenauth "hubsync/internal/auth"
	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/route"
	sqlfs "hubsync/sql"
)

const (
	defaultLagTarget         = 30 * time.Second
	defaultDisconnectedAfter = 60 * time.Second
	defaultMaxAttempts       = 10
	maxCompareValueRunes     = 200
	maxErrorRunes            = 1000
	// Caps for console views that read history tables with no natural per-row
	// bound (dead letters, failed batches, a spoke's batch events). Each keeps
	// one admin-pool request and its JSON answer bounded.
	maxDeadLetters    = 200
	maxErrorBatches   = 1000
	maxSpokeEvents    = 200
	queueNote         = "spoke-to-hub lag is reported by agents in hello telemetry when available; otherwise lag is hub-to-spoke only."
	clockLimitSeconds = 2.0
)

var (
	sqlMeta            = sqlfs.Must("console_store_meta.sql")
	sqlNodes           = sqlfs.Must("console_store_nodes.sql")
	sqlChannels        = sqlfs.Must("console_store_channels.sql")
	sqlDirections      = sqlfs.Must("console_store_directions.sql")
	sqlOpenBatches     = sqlfs.Must("console_store_open_batches.sql")
	sqlCursors         = sqlfs.Must("console_store_cursors.sql")
	sqlLag             = sqlfs.Must("console_store_lag.sql")
	sqlBacklog         = sqlfs.Must("console_store_backlog.sql")
	sqlPeerBatches     = sqlfs.Must("console_store_peer_batches.sql")
	sqlQueuedBehind    = sqlfs.Must("console_store_queued_behind.sql")
	sqlMetaValue       = sqlfs.Must("console_store_meta_value.sql")
	sqlFailedBatches   = sqlfs.Must("console_store_failed_batches.sql")
	sqlDeadLetters     = sqlfs.Must("console_store_dead_letters.sql")
	sqlConflictsCount  = sqlfs.Must("console_store_conflicts_count.sql")
	sqlConflicts       = sqlfs.Must("console_store_conflicts.sql")
	sqlPeerConflicts   = sqlfs.Must("console_store_peer_conflicts.sql")
	sqlChangesToday    = sqlfs.Must("console_store_changes_today.sql")
	sqlBatchContent    = sqlfs.Must("outbox_batch_content.sql")
	sqlStandardStrings = sqlfs.Must("standard_conforming_strings_on.sql")
)

// Options configures a Store. Zero values select the defaults noted below.
type Options struct {
	Clock             clock.Clock   // default clock.Real{}
	LagTarget         time.Duration // default 30s
	DisconnectedAfter time.Duration // default 60s
	MaxAttempts       int           // default 10 (agent default)
	TokenGrace        time.Duration // hub.token_grace; used for TokenInfo.GraceSeconds
	History           dto.History   // optional; nil yields empty series
	Log               *slog.Logger  // default slog.Default()
}

// Store reads console views from the hub database. It is safe for concurrent
// use; all state lives in Postgres and the injected History.
type Store struct {
	pool              *pgxpool.Pool
	clk               clock.Clock
	lagTarget         time.Duration
	disconnectedAfter time.Duration
	maxAttempts       int
	tokenGrace        time.Duration
	history           dto.History
	log               *slog.Logger
}

// New returns a Store backed by pool.
func New(pool *pgxpool.Pool, o Options) *Store {
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.LagTarget <= 0 {
		o.LagTarget = defaultLagTarget
	}
	if o.DisconnectedAfter <= 0 {
		o.DisconnectedAfter = defaultDisconnectedAfter
	}
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = defaultMaxAttempts
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &Store{
		pool:              pool,
		clk:               o.Clock,
		lagTarget:         o.LagTarget,
		disconnectedAfter: o.DisconnectedAfter,
		maxAttempts:       o.MaxAttempts,
		tokenGrace:        o.TokenGrace,
		history:           o.History,
		log:               o.Log,
	}
}

type storeMeta struct {
	hubSchema     int
	configVersion int64
}

type nodeInfo struct {
	ID            string
	Status        string
	SchemaVersion *int
	LastSeen      *time.Time
	CreatedAt     time.Time
	Zone          string
	Tags          []string
	AgentVersion  string
}

type channelInfo struct {
	Channel  string
	Priority int
	Enabled  bool
}

type batchInfo struct {
	ID         string
	Peer       string
	Channel    string
	FromNo     int64
	ToNo       int64
	TxnCount   int
	RowCount   int
	Status     string
	Attempts   int
	LastError  *string
	CreatedAt  time.Time
	AckedAt    *time.Time
	FirstTable string
}

type cursorInfo struct {
	AckedNo   int64
	UpdatedAt time.Time
}

type channelDir struct {
	ToHub   bool
	FromHub bool
}

type keyPC struct {
	peer    string
	channel string
}

type channelState struct {
	channel       string
	direction     string
	priority      int
	enabled       bool
	lag           float64
	backlog       int64
	cursorAcked   int64
	cursorUpdated *time.Time
	openBatch     *batchInfo
	queueState    string
}

type spokeInfo struct {
	node           nodeInfo
	channels       map[string]*channelState
	order          []string
	failing        []batchInfo
	lag            float64
	waitingToSpoke int64
	telemetry      *Telemetry // fresh report only; nil when absent or stale
	pushError      *pushErrorRecord
	pushSkipped    *pushSkippedRecord
}

type storeData struct {
	meta   storeMeta
	spokes map[string]*spokeInfo
	ids    []string
}

func (s *Store) check() error {
	if s == nil || s.pool == nil {
		return errors.New("console/store: nil pool")
	}
	return nil
}

func (s *Store) loadMeta(ctx context.Context) (storeMeta, error) {
	rows, err := s.pool.Query(ctx, sqlMeta)
	if err != nil {
		return storeMeta{}, fmt.Errorf("console/store: read hs_meta: %w", err)
	}
	defer rows.Close()
	var meta storeMeta
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return storeMeta{}, fmt.Errorf("console/store: scan hs_meta: %w", err)
		}
		switch key {
		case "schema_version":
			v, err := strconv.Atoi(strings.TrimSpace(value))
			if err != nil {
				return storeMeta{}, fmt.Errorf("console/store: invalid schema_version: %w", err)
			}
			meta.hubSchema = v
		case "config_version":
			v, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
			if err != nil {
				return storeMeta{}, fmt.Errorf("console/store: invalid config_version: %w", err)
			}
			meta.configVersion = v
		}
	}
	if err := rows.Err(); err != nil {
		return storeMeta{}, fmt.Errorf("console/store: read hs_meta rows: %w", err)
	}
	return meta, nil
}

func (s *Store) loadData(ctx context.Context) (*storeData, error) {
	meta, err := s.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	nodes, err := s.loadNodes(ctx)
	if err != nil {
		return nil, err
	}
	channels, err := s.loadChannels(ctx)
	if err != nil {
		return nil, err
	}
	dirs, err := s.loadDirections(ctx)
	if err != nil {
		return nil, err
	}
	openBatches, err := s.loadOpenBatches(ctx)
	if err != nil {
		return nil, err
	}
	cursors, err := s.loadCursors(ctx)
	if err != nil {
		return nil, err
	}
	lags, err := s.loadLag(ctx)
	if err != nil {
		return nil, err
	}
	backlogs, err := s.loadBacklog(ctx)
	if err != nil {
		return nil, err
	}

	data := &storeData{
		meta:   meta,
		spokes: make(map[string]*spokeInfo, len(nodes)),
		ids:    make([]string, 0, len(nodes)),
	}
	for _, n := range nodes {
		si := &spokeInfo{
			node:     n,
			channels: make(map[string]*channelState),
		}
		data.spokes[n.ID] = si
		data.ids = append(data.ids, n.ID)
	}
	telemetries, err := ReadFleetTelemetry(ctx, s.pool)
	if err != nil {
		return nil, fmt.Errorf("console/store: load telemetry: %w", err)
	}
	telemetryNow := s.clk.Now().UTC()
	staleAfter := 3 * s.disconnectedAfter
	for id, tel := range telemetries {
		si := data.spokes[id]
		if si == nil || !tel.Fresh(telemetryNow, staleAfter) {
			continue
		}
		fresh := tel
		si.telemetry = &fresh
	}
	pushErrors, err := readPushErrors(ctx, s.pool)
	if err != nil {
		return nil, err
	}
	for id, rec := range pushErrors {
		if si := data.spokes[id]; si != nil {
			si.pushError = rec
		}
	}
	pushSkipped, err := readPushSkipped(ctx, s.pool)
	if err != nil {
		return nil, err
	}
	for id, rec := range pushSkipped {
		if si := data.spokes[id]; si != nil {
			si.pushSkipped = rec
		}
	}
	ensureChannel := func(spokeID, channel string, priority int, enabled bool) *channelState {
		si := data.spokes[spokeID]
		if si == nil {
			return nil
		}
		ch := si.channels[channel]
		if ch == nil {
			d := dirs[channel]
			ch = &channelState{
				channel:   channel,
				direction: directionString(d.ToHub, d.FromHub),
				priority:  priority,
				enabled:   enabled,
			}
			si.channels[channel] = ch
			si.order = append(si.order, channel)
		}
		return ch
	}
	for _, spi := range data.ids {
		for _, c := range channels {
			ensureChannel(spi, c.Channel, c.Priority, c.Enabled)
		}
	}
	for k, cur := range cursors {
		ch := ensureUnknownChannel(data, k, channels, dirs)
		if ch == nil {
			continue
		}
		ch.cursorAcked = cur.AckedNo
		u := cur.UpdatedAt
		ch.cursorUpdated = &u
	}
	for i := range openBatches {
		b := openBatches[i]
		if data.spokes[b.Peer] == nil {
			continue
		}
		ch := ensureUnknownChannel(data, keyPC{peer: b.Peer, channel: b.Channel}, channels, dirs)
		if ch == nil {
			continue
		}
		bc := b
		ch.openBatch = &bc
	}
	for k, lag := range lags {
		ch := ensureUnknownChannel(data, k, channels, dirs)
		if ch == nil {
			continue
		}
		ch.lag = lag
	}
	for k, backlog := range backlogs {
		ch := ensureUnknownChannel(data, k, channels, dirs)
		if ch == nil {
			continue
		}
		ch.backlog = backlog
	}

	for _, spi := range data.ids {
		si := data.spokes[spi]
		sort.Slice(si.order, func(i, j int) bool {
			a, b := si.channels[si.order[i]], si.channels[si.order[j]]
			if a.priority != b.priority {
				return a.priority < b.priority
			}
			return a.channel < b.channel
		})
		for _, name := range si.order {
			ch := si.channels[name]
			ch.queueState = channelQueueState(ch.enabled, ch.openBatch, ch.backlog)
			if ch.lag > si.lag {
				si.lag = ch.lag
			}
			if ch.backlog > 0 {
				si.waitingToSpoke += ch.backlog
			}
			if ch.openBatch != nil && batchIsFailing(ch.openBatch) {
				si.failing = append(si.failing, *ch.openBatch)
			}
		}
		sort.Slice(si.failing, func(i, j int) bool {
			if si.failing[i].Channel != si.failing[j].Channel {
				return si.failing[i].Channel < si.failing[j].Channel
			}
			return si.failing[i].ID < si.failing[j].ID
		})
	}
	sort.Strings(data.ids)
	return data, nil
}

func ensureUnknownChannel(data *storeData, k keyPC, channels []channelInfo, dirs map[string]channelDir) *channelState {
	si := data.spokes[k.peer]
	if si == nil {
		return nil
	}
	if ch := si.channels[k.channel]; ch != nil {
		return ch
	}
	var prio int
	enabled := true
	for _, c := range channels {
		if c.Channel == k.channel {
			prio = c.Priority
			enabled = c.Enabled
			break
		}
	}
	d := dirs[k.channel]
	ch := &channelState{
		channel:   k.channel,
		direction: directionString(d.ToHub, d.FromHub),
		priority:  prio,
		enabled:   enabled,
	}
	si.channels[k.channel] = ch
	si.order = append(si.order, k.channel)
	return ch
}

func directionString(toHub, fromHub bool) string {
	switch {
	case toHub && fromHub:
		return "both"
	case toHub:
		return "to hub"
	case fromHub:
		return "from hub"
	default:
		return "both"
	}
}

func batchIsFailing(b *batchInfo) bool {
	if b == nil {
		return false
	}
	if b.Status == "failed" {
		return true
	}
	return b.Attempts > 0 && b.LastError != nil && strings.TrimSpace(*b.LastError) != ""
}

func channelQueueState(enabled bool, b *batchInfo, backlog int64) string {
	if !enabled {
		return "idle"
	}
	if b != nil {
		if b.Status == "failed" || (b.Attempts > 0 && b.LastError != nil && strings.TrimSpace(*b.LastError) != "") {
			return "blocked"
		}
		if b.Status == "ready" || b.Status == "sent" {
			return "ok"
		}
	}
	if backlog > 0 {
		return "ok"
	}
	return "idle"
}

func (s *Store) loadNodes(ctx context.Context) ([]nodeInfo, error) {
	rows, err := s.pool.Query(ctx, sqlNodes)
	if err != nil {
		return nil, fmt.Errorf("console/store: read nodes: %w", err)
	}
	defer rows.Close()
	out := make([]nodeInfo, 0)
	for rows.Next() {
		var n nodeInfo
		var schema sql.NullInt32
		var lastSeen sql.NullTime
		var metaRaw, versionRaw string
		if err := rows.Scan(
			&n.ID, &n.Status, &schema, &lastSeen, &n.CreatedAt,
			&metaRaw, &versionRaw,
		); err != nil {
			return nil, fmt.Errorf("console/store: scan node: %w", err)
		}
		n.CreatedAt = n.CreatedAt.UTC()
		if schema.Valid {
			v := int(schema.Int32)
			n.SchemaVersion = &v
		}
		if lastSeen.Valid {
			v := lastSeen.Time.UTC()
			n.LastSeen = &v
		}
		n.Zone, n.Tags = parseNodeMeta(metaRaw)
		n.AgentVersion = strings.TrimSpace(versionRaw)
		if n.AgentVersion == "" {
			n.AgentVersion = "unknown"
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("console/store: read nodes rows: %w", err)
	}
	return out, nil
}

func (s *Store) loadChannels(ctx context.Context) ([]channelInfo, error) {
	rows, err := s.pool.Query(ctx, sqlChannels)
	if err != nil {
		return nil, fmt.Errorf("console/store: read channels: %w", err)
	}
	defer rows.Close()
	out := make([]channelInfo, 0)
	for rows.Next() {
		var c channelInfo
		var maxRows, maxBytes, reserved int64
		if err := rows.Scan(&c.Channel, &c.Priority, &maxRows, &maxBytes, &reserved, &c.Enabled); err != nil {
			return nil, fmt.Errorf("console/store: scan channel: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("console/store: read channels rows: %w", err)
	}
	return out, nil
}

func (s *Store) loadDirections(ctx context.Context) (map[string]channelDir, error) {
	rows, err := s.pool.Query(ctx, sqlDirections)
	if err != nil {
		return nil, fmt.Errorf("console/store: read directions: %w", err)
	}
	defer rows.Close()
	out := make(map[string]channelDir)
	for rows.Next() {
		var channel string
		var d channelDir
		if err := rows.Scan(&channel, &d.ToHub, &d.FromHub); err != nil {
			return nil, fmt.Errorf("console/store: scan direction: %w", err)
		}
		out[channel] = d
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("console/store: read directions rows: %w", err)
	}
	return out, nil
}

func (s *Store) loadOpenBatches(ctx context.Context) ([]batchInfo, error) {
	rows, err := s.pool.Query(ctx, sqlOpenBatches)
	if err != nil {
		return nil, fmt.Errorf("console/store: read open batches: %w", err)
	}
	defer rows.Close()
	return scanBatches(rows)
}

func scanBatches(rows pgx.Rows) ([]batchInfo, error) {
	out := make([]batchInfo, 0)
	for rows.Next() {
		var b batchInfo
		var id uuid.UUID
		var lastErr sql.NullString
		var acked sql.NullTime
		if err := rows.Scan(
			&id, &b.Peer, &b.Channel, &b.FromNo, &b.ToNo, &b.TxnCount, &b.RowCount,
			&b.Status, &b.Attempts, &lastErr, &b.CreatedAt, &acked, &b.FirstTable,
		); err != nil {
			return nil, fmt.Errorf("console/store: scan batch: %w", err)
		}
		b.ID = id.String()
		b.CreatedAt = b.CreatedAt.UTC()
		if lastErr.Valid {
			v := lastErr.String
			b.LastError = &v
		}
		if acked.Valid {
			v := acked.Time.UTC()
			b.AckedAt = &v
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("console/store: read batch rows: %w", err)
	}
	return out, nil
}

func (s *Store) loadCursors(ctx context.Context) (map[keyPC]cursorInfo, error) {
	rows, err := s.pool.Query(ctx, sqlCursors)
	if err != nil {
		return nil, fmt.Errorf("console/store: read cursors: %w", err)
	}
	defer rows.Close()
	out := make(map[keyPC]cursorInfo)
	for rows.Next() {
		var k keyPC
		var c cursorInfo
		if err := rows.Scan(&k.peer, &k.channel, &c.AckedNo, &c.UpdatedAt); err != nil {
			return nil, fmt.Errorf("console/store: scan cursor: %w", err)
		}
		c.UpdatedAt = c.UpdatedAt.UTC()
		out[k] = c
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("console/store: read cursors rows: %w", err)
	}
	return out, nil
}

func (s *Store) loadLag(ctx context.Context) (map[keyPC]float64, error) {
	now := s.clk.Now().UTC()
	rows, err := s.pool.Query(ctx, sqlLag, now)
	if err != nil {
		return nil, fmt.Errorf("console/store: read lag: %w", err)
	}
	defer rows.Close()
	out := make(map[keyPC]float64)
	for rows.Next() {
		var k keyPC
		var v float64
		if err := rows.Scan(&k.peer, &k.channel, &v); err != nil {
			return nil, fmt.Errorf("console/store: scan lag: %w", err)
		}
		out[k] = v
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("console/store: read lag rows: %w", err)
	}
	return out, nil
}

func (s *Store) loadBacklog(ctx context.Context) (map[keyPC]int64, error) {
	rows, err := s.pool.Query(ctx, sqlBacklog)
	if err != nil {
		return nil, fmt.Errorf("console/store: read backlog: %w", err)
	}
	defer rows.Close()
	out := make(map[keyPC]int64)
	for rows.Next() {
		var k keyPC
		var v int64
		if err := rows.Scan(&k.peer, &k.channel, &v); err != nil {
			return nil, fmt.Errorf("console/store: scan backlog: %w", err)
		}
		out[k] = v
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("console/store: read backlog rows: %w", err)
	}
	return out, nil
}

func (s *Store) historySpokeLag(id string) (total, send, receive []dto.Point) {
	if s.history == nil {
		return []dto.Point{}, []dto.Point{}, []dto.Point{}
	}
	t, sd, rc := s.history.SpokeLag(id, dto.Range6h)
	if t == nil {
		t = []dto.Point{}
	}
	if sd == nil {
		sd = []dto.Point{}
	}
	if rc == nil {
		rc = []dto.Point{}
	}
	return t, sd, rc
}

func (s *Store) buildRow(si *spokeInfo, now time.Time, hubSchema int) dto.SpokeRow {
	var rtt, paced *float64
	var waitingToHub *int64
	if si.telemetry != nil {
		rtt = copyFloat64(si.telemetry.RTTMs)
		paced = copyFloat64(si.telemetry.PacedSeconds)
		waitingToHub = copyInt64(si.telemetry.BacklogRows)
	}
	in := classifyInput{
		Status:            si.node.Status,
		SchemaVersion:     si.node.SchemaVersion,
		HubSchema:         hubSchema,
		HasFailing:        len(si.failing) > 0,
		LastSeen:          si.node.LastSeen,
		Now:               now,
		DisconnectedAfter: s.disconnectedAfter,
		LagSeconds:        si.lag,
		LagTarget:         s.lagTarget,
		RTTMs:             rtt,
		PacedSeconds:      paced,
		PushError:         si.pushError,
	}
	for _, b := range si.failing {
		in.FailingChanges += b.RowCount
	}
	state, detail := classifySpoke(in)
	var lastSeen *time.Time
	var lastSeenSec *float64
	if si.node.LastSeen != nil {
		t := *si.node.LastSeen
		lastSeen = &t
		age := now.Sub(t).Seconds()
		if age < 0 {
			age = 0
		}
		lastSeenSec = &age
	}
	var schemaVersion *int
	if si.node.SchemaVersion != nil {
		v := *si.node.SchemaVersion
		schemaVersion = &v
	}
	lagSeries, _, _ := s.historySpokeLag(si.node.ID)
	tags := si.node.Tags
	if tags == nil {
		tags = []string{}
	}
	return dto.SpokeRow{
		ID:              si.node.ID,
		Zone:            si.node.Zone,
		Tags:            tags,
		State:           state,
		StateDetail:     detail,
		LagSeconds:      si.lag,
		LagSeries:       lagSeries,
		WaitingToHub:    waitingToHub,
		WaitingToSpoke:  si.waitingToSpoke,
		LastSeen:        lastSeen,
		LastSeenSeconds: lastSeenSec,
		AgentVersion:    si.node.AgentVersion,
		SchemaVersion:   schemaVersion,
	}
}

func copyInt64(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func copyFloat64(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func telemetryLagSend(t *Telemetry) *float64 {
	if t == nil || len(t.Lag) == 0 {
		return nil
	}
	var maxAge int64
	for _, lag := range t.Lag {
		if lag.OldestAgeS > maxAge {
			maxAge = lag.OldestAgeS
		}
	}
	v := float64(maxAge)
	return &v
}

func agentHealthFromTelemetry(t *Telemetry) dto.AgentHealth {
	if t == nil {
		return dto.AgentHealth{}
	}
	out := dto.AgentHealth{
		DiskFreeBytes:  copyInt64(t.DiskFreeBytes),
		DiskTotalBytes: copyInt64(t.DiskTotalBytes),
		OutboxRows:     copyInt64(t.OutboxRows),
		CaptureMeanMs:  copyFloat64(t.CaptureMeanMs),
		MemoryBytes:    copyInt64(t.MemoryBytes),
		Compression:    t.Compression,
		Goroutines:     copyInt64(t.Goroutines),
		DBBytes:        copyInt64(t.DBBytes),
	}
	if t.UptimeS != nil {
		v := float64(*t.UptimeS)
		out.UptimeSeconds = &v
	}
	if t.OutboxOldestAgeS != nil {
		v := float64(*t.OutboxOldestAgeS) / 86400.0
		out.OutboxDaysKept = &v
	}
	if t.OldestOpenTxnAgeS != nil {
		v := float64(*t.OldestOpenTxnAgeS)
		out.OldestOpenTxnSeconds = &v
	}
	return out
}

func stateRank(state string) int {
	switch state {
	case dto.StateFailing:
		return 0
	case dto.StateSchemaBehind:
		return 1
	case dto.StateBlocked:
		return 2
	case dto.StateDisabled:
		return 3
	case dto.StateNeedsLoad:
		return 4
	case dto.StateLoading:
		return 5
	case dto.StateDisconnected:
		return 6
	case dto.StateSlowLink:
		return 7
	case dto.StatePaced:
		return 8
	case dto.StateBehind:
		return 9
	default:
		return 10
	}
}

func sortRows(rows []dto.SpokeRow) {
	sort.Slice(rows, func(i, j int) bool {
		ri, rj := stateRank(rows[i].State), stateRank(rows[j].State)
		if ri != rj {
			return ri < rj
		}
		return rows[i].ID < rows[j].ID
	})
}

func (s *Store) loadAll(ctx context.Context) (*storeData, []dto.SpokeRow, error) {
	data, err := s.loadData(ctx)
	if err != nil {
		return nil, nil, err
	}
	now := s.clk.Now().UTC()
	rows := make([]dto.SpokeRow, 0, len(data.ids))
	for _, id := range data.ids {
		rows = append(rows, s.buildRow(data.spokes[id], now, data.meta.hubSchema))
	}
	sortRows(rows)
	return data, rows, nil
}

// Fleet returns one fleet snapshot and every spoke row unpaginated.
func (s *Store) Fleet(ctx context.Context) (dto.FleetSnapshot, []dto.SpokeRow, error) {
	if err := s.check(); err != nil {
		return dto.FleetSnapshot{}, nil, err
	}
	data, rows, err := s.loadAll(ctx)
	if err != nil {
		return dto.FleetSnapshot{}, nil, err
	}
	now := s.clk.Now().UTC()
	snap := dto.FleetSnapshot{
		At:            now,
		ConfigVersion: data.meta.configVersion,
		Spokes:        make([]dto.SpokeSample, 0, len(rows)),
	}
	for _, r := range rows {
		var si *spokeInfo
		if data != nil {
			si = data.spokes[r.ID]
		}
		var send *float64
		worst := r.LagSeconds
		if si != nil {
			send = telemetryLagSend(si.telemetry)
			if send != nil && *send > worst {
				worst = *send
			}
		}
		snap.Spokes = append(snap.Spokes, dto.SpokeSample{
			ID:                r.ID,
			Zone:              r.Zone,
			State:             r.State,
			LagSeconds:        worst,
			LagSendSeconds:    send,
			LagReceiveSeconds: r.LagSeconds,
			WaitingToHub:      r.WaitingToHub,
			WaitingToSpoke:    r.WaitingToSpoke,
		})
	}
	return snap, rows, nil
}

// FleetRows is the unpaginated spoke list used by the Overview and insight
// sampler; Fleet returns the same rows together with the snapshot sample.
func (s *Store) FleetRows(ctx context.Context) ([]dto.SpokeRow, error) {
	_, rows, err := s.Fleet(ctx)
	return rows, err
}

// Spokes returns the filtered, paginated spoke list and the fleet strip.
func (s *Store) Spokes(ctx context.Context, q dto.SpokeQuery) (dto.SpokesPage, error) {
	if err := s.check(); err != nil {
		return dto.SpokesPage{}, err
	}
	data, rows, err := s.loadAll(ctx)
	if err != nil {
		return dto.SpokesPage{}, err
	}
	fleet := buildFleet(rows, data.meta.configVersion)
	counts := computeCounts(rows, fleet.LatestAgent)

	switch q.Filter {
	case "", "all", "failing", "behind", "disconnected", "old_agent":
	default:
		return dto.SpokesPage{}, fmt.Errorf("%w: invalid filter %q", dto.ErrInvalid, q.Filter)
	}
	search := strings.ToLower(strings.TrimSpace(q.Search))
	filtered := make([]dto.SpokeRow, 0, len(rows))
	for _, r := range rows {
		if !matchesFilter(r, q.Filter, fleet.LatestAgent) {
			continue
		}
		if q.Zone != "" && r.Zone != q.Zone {
			continue
		}
		if search != "" && !matchesSearch(r, search) {
			continue
		}
		filtered = append(filtered, r)
	}
	total := len(filtered)
	offset := q.Offset
	if offset < 0 {
		offset = 0
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	if offset > total {
		offset = total
	}
	end := offset + limit
	if end > total {
		end = total
	}
	pageRows := make([]dto.SpokeRow, 0, end-offset)
	if offset < end {
		pageRows = append(pageRows, filtered[offset:end]...)
	}
	zoneSet := make(map[string]struct{})
	for _, r := range rows {
		zoneSet[r.Zone] = struct{}{}
	}
	zones := sortedSet(zoneSet)
	return dto.SpokesPage{
		Total:  total,
		Counts: counts,
		Fleet:  fleet,
		Zones:  zones,
		Rows:   pageRows,
	}, nil
}

func computeCounts(rows []dto.SpokeRow, latestAgent string) map[string]int {
	counts := map[string]int{
		"all":          len(rows),
		"failing":      0,
		"behind":       0,
		"disconnected": 0,
		"old_agent":    0,
	}
	for _, r := range rows {
		switch r.State {
		case dto.StateFailing:
			counts["failing"]++
		case dto.StateBehind, dto.StatePaced:
			counts["behind"]++
		case dto.StateDisconnected:
			counts["disconnected"]++
		}
		if r.AgentVersion != latestAgent {
			counts["old_agent"]++
		}
	}
	return counts
}

func matchesFilter(r dto.SpokeRow, filter, latestAgent string) bool {
	switch filter {
	case "", "all":
		return true
	case "failing":
		return r.State == dto.StateFailing
	case "behind":
		return r.State == dto.StateBehind || r.State == dto.StatePaced
	case "disconnected":
		return r.State == dto.StateDisconnected
	case "old_agent":
		return r.AgentVersion != latestAgent
	default:
		return false
	}
}

func matchesSearch(r dto.SpokeRow, search string) bool {
	if strings.Contains(strings.ToLower(r.ID), search) ||
		strings.Contains(strings.ToLower(r.Zone), search) {
		return true
	}
	for _, t := range r.Tags {
		if strings.Contains(strings.ToLower(t), search) {
			return true
		}
	}
	return false
}

func buildFleet(rows []dto.SpokeRow, configVersion int64) dto.Fleet {
	agentCounts := make(map[string]int)
	schemaCounts := make(map[string]int)
	latestSchema := 0
	for _, r := range rows {
		agent := r.AgentVersion
		if agent == "" {
			agent = "unknown"
		}
		agentCounts[agent]++
		if r.SchemaVersion == nil {
			schemaCounts["unknown"]++
		} else {
			schemaCounts[strconv.Itoa(*r.SchemaVersion)]++
			if *r.SchemaVersion > latestSchema {
				latestSchema = *r.SchemaVersion
			}
		}
	}
	agentLabels := make([]string, 0, len(agentCounts))
	for label := range agentCounts {
		agentLabels = append(agentLabels, label)
	}
	sort.Slice(agentLabels, func(i, j int) bool {
		return compareVersions(agentLabels[i], agentLabels[j]) < 0
	})
	agentBuckets := make([]dto.Bucket, 0, len(agentLabels))
	latestAgent := ""
	for _, label := range agentLabels {
		agentBuckets = append(agentBuckets, dto.Bucket{Label: label, Count: agentCounts[label]})
		if label != "unknown" {
			if latestAgent == "" || compareVersions(label, latestAgent) > 0 {
				latestAgent = label
			}
		}
	}
	if latestAgent == "" {
		latestAgent = "unknown"
	}
	schemaLabels := make([]string, 0, len(schemaCounts))
	for label := range schemaCounts {
		schemaLabels = append(schemaLabels, label)
	}
	sort.Slice(schemaLabels, func(i, j int) bool {
		ni, erri := strconv.Atoi(schemaLabels[i])
		nj, errj := strconv.Atoi(schemaLabels[j])
		if erri == nil && errj == nil {
			return ni < nj
		}
		if erri == nil {
			return true
		}
		if errj == nil {
			return false
		}
		return schemaLabels[i] < schemaLabels[j]
	})
	schemaBuckets := make([]dto.Bucket, 0, len(schemaLabels))
	for _, label := range schemaLabels {
		schemaBuckets = append(schemaBuckets, dto.Bucket{Label: label, Count: schemaCounts[label]})
	}
	return dto.Fleet{
		AgentVersions:  agentBuckets,
		LatestAgent:    latestAgent,
		SchemaVersions: schemaBuckets,
		LatestSchema:   latestSchema,
		Config: dto.ConfigRollout{
			Version: configVersion,
			Applied: nil,
			Waiting: 0,
		},
	}
}

func compareVersions(a, b string) int {
	if a == b {
		return 0
	}
	as := strings.Split(a, ".")
	bs := strings.Split(b, ".")
	for i := 0; i < len(as) || i < len(bs); i++ {
		var ap, bp string
		if i < len(as) {
			ap = as[i]
		}
		if i < len(bs) {
			bp = bs[i]
		}
		an, aerr := strconv.Atoi(ap)
		bn, berr := strconv.Atoi(bp)
		if aerr == nil && berr == nil {
			if an != bn {
				if an < bn {
					return -1
				}
				return 1
			}
			continue
		}
		if ap < bp {
			return -1
		}
		if ap > bp {
			return 1
		}
	}
	return 0
}

func (s *Store) firstBatchRow(ctx context.Context, peer, channel string, fromNo, toNo int64) (string, []byte, error) {
	r := route.NewRouter(s.pool)
	if err := r.Refresh(ctx); err != nil {
		return "", nil, fmt.Errorf("console/store: refresh router: %w", err)
	}
	pred, predArgs, err := r.Predicate(peer, channel)
	if err != nil {
		return "", nil, fmt.Errorf("console/store: routing predicate: %w", err)
	}
	query := strings.Replace(sqlBatchContent, "/* routing_predicate */", pred, 1) + "\nLIMIT 1"
	args := make([]any, 0, 3+len(predArgs))
	args = append(args, channel, fromNo, toNo)
	args = append(args, predArgs...)
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return "", nil, fmt.Errorf("console/store: begin batch content read: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, sqlStandardStrings); err != nil {
		return "", nil, fmt.Errorf("console/store: pin standard_conforming_strings: %w", err)
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return "", nil, fmt.Errorf("console/store: read batch content: %w", err)
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return "", nil, fmt.Errorf("console/store: read batch content rows: %w", err)
		}
		return "", nil, nil
	}
	var commitNo, seq int64
	var origin, tableName, op string
	var pk, rowData []byte
	if err := rows.Scan(&commitNo, &seq, &origin, &tableName, &op, &pk, &rowData); err != nil {
		return "", nil, fmt.Errorf("console/store: scan batch content: %w", err)
	}
	if err := rows.Err(); err != nil {
		return "", nil, fmt.Errorf("console/store: batch content rows: %w", err)
	}
	return tableName, append([]byte(nil), rowData...), nil
}

func (s *Store) loadPeerBatches(ctx context.Context, peer string) ([]batchInfo, error) {
	rows, err := s.pool.Query(ctx, sqlPeerBatches, peer, maxSpokeEvents)
	if err != nil {
		return nil, fmt.Errorf("console/store: read peer batches: %w", err)
	}
	defer rows.Close()
	return scanBatches(rows)
}

func (s *Store) queuedBehind(ctx context.Context, channel string, toNo int64) (int64, error) {
	var n int64
	if err := s.pool.QueryRow(ctx, sqlQueuedBehind, channel, toNo).Scan(&n); err != nil {
		return 0, fmt.Errorf("console/store: read queued behind: %w", err)
	}
	return n, nil
}

func (s *Store) tokenInfo(ctx context.Context, id string) (dto.TokenInfo, error) {
	var value string
	err := s.pool.QueryRow(ctx, sqlMetaValue, tokenauth.PrevKey(id)).Scan(&value)
	if errors.Is(err, pgx.ErrNoRows) {
		return dto.TokenInfo{}, nil
	}
	if err != nil {
		return dto.TokenInfo{}, fmt.Errorf("console/store: read token_prev: %w", err)
	}
	prev, err := tokenauth.ParsePrevious(value)
	if err != nil {
		s.log.Warn("console store: ignoring malformed token_prev", "node_id", id)
		return dto.TokenInfo{}, nil
	}
	exp := prev.Expires.UTC()
	info := dto.TokenInfo{PreviousValidUntil: &exp}
	if s.clk.Now().UTC().Before(exp) {
		grace := s.tokenGrace.Seconds()
		info.GraceSeconds = &grace
	}
	return info, nil
}

func (s *Store) changesReceivedToday(ctx context.Context, id string, now time.Time) (int64, error) {
	y, m, d := now.UTC().Date()
	start := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	var n int64
	if err := s.pool.QueryRow(ctx, sqlChangesToday, id, start).Scan(&n); err != nil {
		return 0, fmt.Errorf("console/store: read changes today: %w", err)
	}
	return n, nil
}

func (s *Store) sameErrorSpokes(data *storeData, selfID, errText string) int {
	norm := normalizeError(errText)
	if norm == "" {
		return 0
	}
	peers := make(map[string]struct{})
	for id, si := range data.spokes {
		if id == selfID {
			continue
		}
		for _, ch := range si.channels {
			if ch.openBatch == nil || ch.openBatch.LastError == nil {
				continue
			}
			if normalizeError(*ch.openBatch.LastError) == norm {
				peers[id] = struct{}{}
				break
			}
		}
	}
	return len(peers)
}

func (s *Store) buildEvents(ctx context.Context, data *storeData, si *spokeInfo) ([]dto.Event, error) {
	events := make([]dto.Event, 0)
	batches, err := s.loadPeerBatches(ctx, si.node.ID)
	if err != nil {
		return nil, err
	}
	for _, b := range batches {
		errText := ""
		if b.LastError != nil {
			errText = *b.LastError
		}
		switch {
		case b.Status == "failed":
			msg := fmt.Sprintf("batch %s failed", b.ID)
			if b.Attempts > 0 {
				msg = fmt.Sprintf("batch %s failed after %d attempts", b.ID, b.Attempts)
			}
			if summary := failingSummary(b.FirstTable, errText); summary != "" {
				msg += ": " + summary
			}
			events = append(events, dto.Event{T: b.CreatedAt, Level: "err", Message: msg})
		case b.Status == "acked" && b.Attempts > 0:
			t := b.CreatedAt
			if b.AckedAt != nil {
				t = *b.AckedAt
			}
			events = append(events, dto.Event{
				T:       t,
				Level:   "inf",
				Message: fmt.Sprintf("batch %s acked after %d failed attempts", b.ID, b.Attempts),
			})
		}
	}
	rows, err := s.pool.Query(ctx, sqlPeerConflicts, si.node.ID)
	if err != nil {
		return nil, fmt.Errorf("console/store: read peer conflicts: %w", err)
	}
	for rows.Next() {
		var at time.Time
		var table, decision string
		if err := rows.Scan(&at, &table, &decision); err != nil {
			rows.Close()
			return nil, fmt.Errorf("console/store: scan peer conflict: %w", err)
		}
		events = append(events, dto.Event{
			T:       at.UTC(),
			Level:   "wrn",
			Message: fmt.Sprintf("conflict on %s: %s", table, decision),
		})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("console/store: read peer conflicts rows: %w", err)
	}
	rows.Close()

	if si.pushSkipped != nil {
		at := si.node.CreatedAt
		if si.pushSkipped.At != nil {
			at = *si.pushSkipped.At
		}
		events = append(events, dto.Event{
			T:       at.UTC(),
			Level:   "wrn",
			Message: pushSkippedDetail(si.pushSkipped),
		})
	}

	if !si.node.CreatedAt.IsZero() {
		events = append(events, dto.Event{
			T:       si.node.CreatedAt,
			Level:   "inf",
			Message: "spoke registered",
		})
	}
	if si.node.Status != "" && si.node.Status != "active" {
		level := "inf"
		if si.node.Status == "blocked" || si.node.Status == "disabled" {
			level = "wrn"
		}
		events = append(events, dto.Event{
			T:       si.node.CreatedAt,
			Level:   level,
			Message: "node status " + si.node.Status,
		})
	}
	sort.Slice(events, func(i, j int) bool {
		if !events[i].T.Equal(events[j].T) {
			return events[i].T.After(events[j].T)
		}
		return events[i].Message < events[j].Message
	})
	if len(events) > maxSpokeEvents {
		events = events[:maxSpokeEvents]
	}
	return events, nil
}

func lagTrend(total []dto.Point) string {
	if len(total) < 2 {
		return "flat"
	}
	last := total[len(total)-1].V
	prev := total[len(total)-2].V
	switch {
	case last > prev:
		return "rising"
	case last < prev:
		return "falling"
	default:
		return "flat"
	}
}

func columnCompareIncoming(rowData []byte) []dto.ColumnCompare {
	obj := parseJSONObject(rowData)
	if len(obj) == 0 {
		return []dto.ColumnCompare{}
	}
	cols := make([]string, 0, len(obj))
	for k := range obj {
		cols = append(cols, k)
	}
	sort.Strings(cols)
	out := make([]dto.ColumnCompare, 0, len(cols))
	for _, col := range cols {
		val := truncateRunes(formatJSONValue(obj[col]), maxCompareValueRunes)
		out = append(out, dto.ColumnCompare{
			Column:     col,
			Incoming:   val,
			Local:      "",
			LocalKnown: false,
			Differs:    false,
		})
	}
	return out
}

// SpokeDetail returns the full spoke page data or dto.ErrNotFound.
func (s *Store) SpokeDetail(ctx context.Context, id string) (dto.SpokeDetail, error) {
	if err := s.check(); err != nil {
		return dto.SpokeDetail{}, err
	}
	if id == "" || id == "hub" {
		return dto.SpokeDetail{}, fmt.Errorf("%w: %s", dto.ErrNotFound, id)
	}
	data, rows, err := s.loadAll(ctx)
	if err != nil {
		return dto.SpokeDetail{}, err
	}
	si := data.spokes[id]
	if si == nil {
		return dto.SpokeDetail{}, fmt.Errorf("%w: %s", dto.ErrNotFound, id)
	}
	now := s.clk.Now().UTC()
	var row dto.SpokeRow
	for _, r := range rows {
		if r.ID == id {
			row = r
			break
		}
	}
	total, send, receive := s.historySpokeLag(id)
	var lagSince *time.Time
	if s.history != nil {
		if since := s.history.Since(); !since.IsZero() {
			t := since.UTC()
			lagSince = &t
		}
	}
	tel := si.telemetry
	queues := make([]dto.Queue, 0, len(si.order))
	for _, name := range si.order {
		ch := si.channels[name]
		behind := ch.backlog
		state := ch.queueState
		if tel != nil && ch.direction == "to hub" {
			if lag, ok := tel.Lag[ch.channel]; ok {
				behind = lag.PendingTxns
				state = channelQueueState(ch.enabled, ch.openBatch, behind)
			}
		}
		queues = append(queues, dto.Queue{
			Channel:   ch.channel,
			Direction: ch.direction,
			Behind:    behind,
			State:     state,
		})
	}

	var pushErrDTO *dto.PushError
	if si.pushError != nil {
		pushErrDTO = si.pushError.dto()
	}
	var pushSkippedDTO *dto.PushSkipped
	if si.pushSkipped != nil {
		pushSkippedDTO = si.pushSkipped.dto()
	}
	var failing *dto.FailingChange
	if len(si.failing) > 0 {
		b := si.failing[0]
		errText := ""
		if b.LastError != nil {
			errText = *b.LastError
		}
		table := b.FirstTable
		cutTable, rowData, err := s.firstBatchRow(ctx, id, b.Channel, b.FromNo, b.ToNo)
		if err != nil {
			return dto.SpokeDetail{}, err
		}
		if cutTable != "" {
			table = cutTable
		}
		queued, err := s.queuedBehind(ctx, b.Channel, b.ToNo)
		if err != nil {
			return dto.SpokeDetail{}, err
		}
		failing = &dto.FailingChange{
			BatchID:         b.ID,
			Channel:         b.Channel,
			Table:           table,
			Summary:         failingSummary(table, errText),
			Error:           sanitizeDisplay(errText, maxErrorRunes),
			Attempts:        b.Attempts,
			MaxAttempts:     s.maxAttempts,
			QueuedBehind:    int(queued),
			SameErrorSpokes: s.sameErrorSpokes(data, id, errText),
			Compare:         columnCompareIncoming(rowData),
			Since:           b.CreatedAt,
		}
	}

	events, err := s.buildEvents(ctx, data, si)
	if err != nil {
		return dto.SpokeDetail{}, err
	}
	tok, err := s.tokenInfo(ctx, id)
	if err != nil {
		return dto.SpokeDetail{}, err
	}
	recvToday, err := s.changesReceivedToday(ctx, id, now)
	if err != nil {
		return dto.SpokeDetail{}, err
	}
	var rttMs, pushMs, pullMs, applyMs, retryPct, pacedSec, clockOffset *float64
	var sentToday, retriesCount, timeoutsCount *int64
	var telemetryAt *time.Time
	agent := dto.AgentHealth{}
	if tel != nil {
		rttMs = copyFloat64(tel.RTTMs)
		sentToday = copyInt64(tel.SentTodayRows)
		retriesCount = copyInt64(tel.Retries)
		timeoutsCount = copyInt64(tel.Timeouts)
		pushMs, pullMs, applyMs = copyFloat64(tel.PushMeanMs), copyFloat64(tel.PullMeanMs), copyFloat64(tel.ApplyMeanMs)
		retryPct = tel.RetryRate()
		pacedSec = copyFloat64(tel.PacedSeconds)
		if tel.ClockOffsetMs != nil {
			v := float64(*tel.ClockOffsetMs) / 1000
			clockOffset = &v
		}
		if tel.At != nil {
			at := tel.At.UTC()
			telemetryAt = &at
		}
		agent = agentHealthFromTelemetry(tel)
	}
	return dto.SpokeDetail{
		Row:                row,
		LagSince:           lagSince,
		LagTrend:           lagTrend(total),
		RTTMs:              rttMs,
		ClockOffsetSeconds: clockOffset, // clock_offset_ms in the telemetry report, measured by the hub at hello
		ClockLimitSeconds:  clockLimitSeconds,
		ChangesSentToday:   sentToday,
		ChangesRecvToday:   recvToday,
		Retries:            retriesCount,
		Timeouts:           timeoutsCount,
		TelemetryAt:        telemetryAt,
		PushMeanMs:         pushMs,
		PullMeanMs:         pullMs,
		ApplyMeanMs:        applyMs,
		RetryRate:          retryPct,
		PacedSeconds:       pacedSec,
		PushError:          pushErrDTO,
		PushSkipped:        pushSkippedDTO,
		Failing:            failing,
		Agent:              agent,
		LagSend:            send,
		LagReceive:         receive,
		Queues:             queues,
		QueueNote:          queueNote,
		Events:             events,
		Token:              tok,
	}, nil
}

// Errors groups failed batches by normalised error and channel, and lists
// dead letters without their row payloads.
func (s *Store) Errors(ctx context.Context) (dto.ErrorsPage, error) {
	if err := s.check(); err != nil {
		return dto.ErrorsPage{}, err
	}
	rows, err := s.pool.Query(ctx, sqlFailedBatches, maxErrorBatches+1)
	if err != nil {
		return dto.ErrorsPage{}, fmt.Errorf("console/store: read failed batches: %w", err)
	}
	failed := make([]failedBatch, 0)
	for rows.Next() {
		var id uuid.UUID
		var fb failedBatch
		var fromNo, toNo int64
		var rowCount, attempts int
		var acked sql.NullTime
		if err := rows.Scan(&id, &fb.Peer, &fb.Channel, &fromNo, &toNo, &rowCount,
			&attempts, &fb.Error, &fb.CreatedAt, &acked, &fb.Table); err != nil {
			rows.Close()
			return dto.ErrorsPage{}, fmt.Errorf("console/store: scan failed batch: %w", err)
		}
		fb.BatchID = id.String()
		fb.CreatedAt = fb.CreatedAt.UTC()
		failed = append(failed, fb)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return dto.ErrorsPage{}, fmt.Errorf("console/store: read failed batches rows: %w", err)
	}
	rows.Close()
	failedBatchesTruncated := len(failed) > maxErrorBatches
	if failedBatchesTruncated {
		failed = failed[:maxErrorBatches]
	}

	deadRows, err := s.pool.Query(ctx, sqlDeadLetters, maxDeadLetters)
	if err != nil {
		return dto.ErrorsPage{}, fmt.Errorf("console/store: read dead letters: %w", err)
	}
	defer deadRows.Close()
	dead := make([]dto.DeadLetter, 0)
	for deadRows.Next() {
		var d dto.DeadLetter
		var id uuid.UUID
		if err := deadRows.Scan(&d.ID, &d.At, &id, &d.CommitNo, &d.Error, &d.Rows); err != nil {
			return dto.ErrorsPage{}, fmt.Errorf("console/store: scan dead letter: %w", err)
		}
		d.At = d.At.UTC()
		d.BatchID = id.String()
		d.Error = sanitizeDisplay(d.Error, maxErrorRunes)
		dead = append(dead, d)
	}
	if err := deadRows.Err(); err != nil {
		return dto.ErrorsPage{}, fmt.Errorf("console/store: read dead letters rows: %w", err)
	}
	pushErrs, err := readPushErrors(ctx, s.pool)
	if err != nil {
		return dto.ErrorsPage{}, err
	}
	pushSkips, err := readPushSkipped(ctx, s.pool)
	if err != nil {
		return dto.ErrorsPage{}, err
	}
	groups := append(groupFailedBatches(failed), pushErrorGroups(pushErrs)...)
	groups = append(groups, pushSkippedGroups(pushSkips)...)
	sort.SliceStable(groups, func(i, j int) bool { return groups[i].First.After(groups[j].First) })
	return dto.ErrorsPage{
		Groups:                 groups,
		DeadLetters:            dead,
		FailedBatchesTruncated: failedBatchesTruncated,
	}, nil
}

func rangeDuration(r dto.Range) (time.Duration, bool) {
	switch r {
	case "":
		return 0, true
	case dto.Range1h:
		return time.Hour, true
	case dto.Range6h:
		return 6 * time.Hour, true
	case dto.Range24h:
		return 24 * time.Hour, true
	case dto.Range7d:
		return 7 * 24 * time.Hour, true
	default:
		return 0, false
	}
}

func convertPK(raw []byte) map[string]string {
	obj := parseJSONObject(raw)
	out := make(map[string]string, len(obj))
	for k, v := range obj {
		out[k] = formatJSONValue(v)
	}
	return out
}

// Conflicts returns a keyset-paginated page of hs_conflict_log rows.
func (s *Store) Conflicts(ctx context.Context, q dto.ConflictQuery) (dto.ConflictsPage, error) {
	if err := s.check(); err != nil {
		return dto.ConflictsPage{}, err
	}
	dur, ok := rangeDuration(q.Range)
	if !ok {
		return dto.ConflictsPage{}, fmt.Errorf("%w: invalid range %q", dto.ErrInvalid, q.Range)
	}
	var from *time.Time
	if q.Range != "" {
		t := s.clk.Now().UTC().Add(-dur)
		from = &t
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	var total int64
	if err := s.pool.QueryRow(ctx, sqlConflictsCount, q.Table, q.Origin, from).Scan(&total); err != nil {
		return dto.ConflictsPage{}, fmt.Errorf("console/store: count conflicts: %w", err)
	}
	rows, err := s.pool.Query(ctx, sqlConflicts, q.Table, q.Origin, from, q.Before, limit+1)
	if err != nil {
		return dto.ConflictsPage{}, fmt.Errorf("console/store: read conflicts: %w", err)
	}
	defer rows.Close()
	out := make([]dto.ConflictRow, 0, limit)
	for rows.Next() {
		var r dto.ConflictRow
		var pkRaw, localRaw, incomingRaw []byte
		if err := rows.Scan(
			&r.ID, &r.At, &r.Table, &pkRaw, &r.Origin, &r.Decision,
			&localRaw, &incomingRaw,
		); err != nil {
			return dto.ConflictsPage{}, fmt.Errorf("console/store: scan conflict: %w", err)
		}
		r.At = r.At.UTC()
		r.PK = convertPK(pkRaw)
		r.Fields = conflictFields(localRaw, incomingRaw)
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return dto.ConflictsPage{}, fmt.Errorf("console/store: read conflicts rows: %w", err)
	}
	var next int64
	if len(out) > limit {
		out = out[:limit]
		next = out[len(out)-1].ID
	}
	return dto.ConflictsPage{
		Total: total,
		Rows:  out,
		Next:  next,
	}, nil
}
