package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/db"
	"hubsync/internal/logging"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var (
	hubHelloSQL           = sqlfs.Must("hub_hello.sql")
	hubHelloStateSQL      = sqlfs.Must("hub_hello_state.sql")
	hubHelloStatusSQL     = sqlfs.Must("hub_hello_status.sql")
	hubTelemetryUpsertSQL = sqlfs.Must("hub_telemetry_upsert.sql")
	hubAgentVersionSQL    = sqlfs.Must("hub_hello_agent_version.sql")
	reAgentVersion        = regexp.MustCompile(`^[0-9A-Za-z._+-]{1,40}$`)
)

const (
	maxHelloBody          = 64 << 10
	maxTelemetryBytes     = 4 << 10
	maxTelemetryInt       = int64(1) << 60
	maxTelemetryFloat     = 1e12
	telemetryKeyPrefix    = "telemetry:"
	agentVersionKeyPrefix = "agent_version:"

	// directiveSkipOutboxDrain tells a reloading agent to run the snapshot
	// load without draining its local outbox first. It is advertised only
	// while the node is needs_load/loading and is set by an operator reload.
	directiveSkipOutboxDrain = "skip_outbox_drain"
)

func (s *Server) handleHello(w http.ResponseWriter, r *http.Request) {
	nodeID, ok := NodeFromContext(r.Context())
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
		return
	}

	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxHelloBody))
	dec.DisallowUnknownFields()
	var req wire.HelloRequest
	if err := dec.Decode(&req); err != nil {
		writeHelloDecodeError(w, err)
		return
	}
	var trailing struct{}
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		writeHelloDecodeError(w, err)
		return
	}
	if req.NodeID != nodeID {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "node_id does not match X-Node-Id"))
		return
	}
	if req.SchemaVersion < 0 || req.SchemaVersion > math.MaxInt32 {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid schema_version"))
		return
	}

	// Reject blocked/disabled nodes before touching hs_node so their periodic
	// /hello polls never refresh last_seen or defeat max_outbox_age eviction.
	if status, ok := nodeStatusFromContext(r.Context()); ok && (status == "blocked" || status == "disabled") {
		wire.WriteError(w, wire.Errorf(wire.ErrNodeBlocked, 0, "node is blocked"))
		return
	}

	releaseDB, ok := s.pools.tryAcquire(classControl)
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, dbClassBusyRetry, "hub busy"))
		return
	}
	defer releaseDB()

	now := s.clock.Now().UTC()
	var status, cfgRaw string
	var skipOutboxDrain bool
	err := db.InTx(r.Context(), s.pool, func(tx pgx.Tx) error {
		updated := false
		for range 2 {
			err := tx.QueryRow(r.Context(), hubHelloSQL, now, req.SchemaVersion, nodeID).Scan(&status)
			if err == nil {
				updated = true
				break
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			// Conditional UPDATE skipped the row (or it was removed); read the
			// current status to distinguish blocked/disabled from missing node.
			if err := tx.QueryRow(r.Context(), hubHelloStatusSQL, nodeID).Scan(&status); err != nil {
				return err
			}
			if status != "needs_load" && status != "loading" && status != "active" {
				return nil
			}
		}
		if !updated {
			return wire.Errorf(wire.ErrChannelBusy, dbClassBusyRetry, "node state changed")
		}
		// A pre-fix hub could leave a skip-drain override behind after a load
		// finished; once hello observes the node active, clear it so the next
		// automatic needs_load does not skip draining.
		if status == "active" {
			if _, err := tx.Exec(r.Context(), loadConsumeSkipDrainSQL, nodeID); err != nil {
				return fmt.Errorf("clear stale skip outbox drain: %w", err)
			}
		}
		// Read the override in a separate statement after the node UPDATE:
		// the UPDATE waits for any concurrent reload's row lock, so this
		// statement's snapshot sees a reload that cleared the override.
		if err := tx.QueryRow(r.Context(), hubHelloStateSQL, nodeID).Scan(&cfgRaw, &skipOutboxDrain); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
			return
		}
		var wireErr *wire.Error
		if errors.As(err, &wireErr) {
			wire.WriteError(w, err)
			return
		}
		s.log.Error("hello update failed", logging.KeyNodeID, nodeID, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: hello: %w", err))
		return
	}

	switch status {
	case "blocked", "disabled":
		wire.WriteError(w, wire.Errorf(wire.ErrNodeBlocked, 0, "node is blocked"))
		return
	case "needs_load", "loading", "active":
	default:
		s.log.Error("unknown node status", logging.KeyNodeID, nodeID, "status", status)
		wire.WriteError(w, fmt.Errorf("hub: unknown node status %q", status))
		return
	}

	cfgVersion, err := strconv.ParseInt(cfgRaw, 10, 64)
	if err != nil {
		s.log.Error("invalid config_version in hs_meta", logging.KeyNodeID, nodeID, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: config_version: %w", err))
		return
	}

	if !req.Clock.IsZero() && s.clockSkew != nil {
		s.clockSkew.WithLabelValues(nodeID).Set(req.Clock.Sub(now).Seconds())
	}

	s.storeAgentVersion(r.Context(), nodeID, req.AgentVersion)

	// Telemetry and per-channel lag are best effort: invalid or oversized
	// reports are ignored and a storage failure never fails the hello (D-027).
	if req.Telemetry != nil || len(req.Lag) > 0 {
		dropInvalidCallFields(s.log, nodeID, req.Telemetry)
		payload, ok := prepareTelemetryWithClock(req.Telemetry, req.Lag, now, clockOffset(req.Clock, now))
		if !ok {
			s.log.Debug("ignoring invalid hello telemetry", logging.KeyNodeID, nodeID)
		} else if _, err := s.pool.Exec(r.Context(), hubTelemetryUpsertSQL, telemetryKeyPrefix+nodeID, payload); err != nil {
			s.log.Debug("store hello telemetry failed", logging.KeyNodeID, nodeID, "error", err)
		}
	}

	directives := []string{}
	if req.ConfigVersion < cfgVersion {
		directives = append(directives, "config_changed")
	}
	if status == "needs_load" || status == "loading" {
		directives = append(directives, "reload_required")
		if skipOutboxDrain {
			directives = append(directives, directiveSkipOutboxDrain)
		}
	}
	resp := wire.HelloResponse{
		ServerTime:    now,
		ConfigVersion: cfgVersion,
		NodeStatus:    status,
		RetryAfterS:   map[string]int{},
		Directives:    directives,
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		s.log.Warn("write hello response failed", logging.KeyNodeID, nodeID, "error", err)
	}
}

func validTelemetry(t *wire.Telemetry) bool {
	ints := []*int64{
		t.UptimeS, t.DiskFreeBytes, t.DiskTotalBytes, t.DBBytes, t.OutboxRows,
		t.OutboxOldestAgeS, t.MemoryBytes, t.Goroutines, t.OldestOpenTxnAgeS,
		t.Retries, t.Timeouts, t.SentTodayRows, t.ReceivedTodayRows,
		t.BacklogRows, t.BacklogTxns,
	}
	for _, p := range ints {
		if p != nil && (*p < 0 || *p > maxTelemetryInt) {
			return false
		}
	}
	numbers := []*json.Number{t.CaptureMeanMs, t.RTTMs}
	for _, p := range numbers {
		if p == nil {
			continue
		}
		v, err := strconv.ParseFloat(p.String(), 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > maxTelemetryFloat {
			return false
		}
	}
	switch t.Compression {
	case "", "zstd", "gzip":
	default:
		return false
	}
	return true
}

// prepareTelemetry validates t and encodes it for hs_meta with the hub's
// receive time added as "at". ok is false when the telemetry must be ignored.
func prepareTelemetry(t *wire.Telemetry, at time.Time) (payload string, ok bool) {
	return prepareTelemetryReport(t, nil, at)
}

// prepareTelemetryReport is prepareTelemetry plus the optional per-channel
// lag reported in the same hello. Negative or oversized lag entries are
// dropped; a report with neither telemetry nor valid lag is ignored.
func prepareTelemetryReport(t *wire.Telemetry, lag map[string]wire.LagInfo, at time.Time) (payload string, ok bool) {
	return prepareTelemetryWithClock(t, lag, at, nil)
}

// prepareTelemetryWithClock is prepareTelemetryReport plus the hub-measured
// clock offset (agent clock minus hub clock, in whole milliseconds), stored as
// clock_offset_ms. The offset is never taken from the agent's telemetry. An
// absurd offset is dropped and the rest of the report is kept.
func prepareTelemetryWithClock(t *wire.Telemetry, lag map[string]wire.LagInfo, at time.Time, offset *time.Duration) (payload string, ok bool) {
	obj := map[string]json.RawMessage{}
	if t != nil {
		if !validTelemetry(t) {
			return "", false
		}
		raw, err := json.Marshal(t)
		if err != nil || len(raw) > maxTelemetryBytes {
			return "", false
		}
		if err := json.Unmarshal(raw, &obj); err != nil {
			return "", false
		}
	}
	if len(lag) > 0 {
		clean := make(map[string]wire.LagInfo, len(lag))
		for channel, info := range lag {
			if channel == "" || info.PendingTxns < 0 || info.OldestAgeS < 0 ||
				info.PendingTxns > maxTelemetryInt || info.OldestAgeS > maxTelemetryInt {
				continue
			}
			clean[channel] = info
		}
		if len(clean) > 0 {
			raw, err := json.Marshal(clean)
			if err != nil {
				return "", false
			}
			obj["lag"] = raw
		}
	}
	if t == nil && len(obj) == 0 {
		return "", false
	}
	if offset != nil && *offset > -maxClockOffset && *offset < maxClockOffset {
		obj["clock_offset_ms"] = json.RawMessage(strconv.FormatInt(offset.Milliseconds(), 10))
	}
	atRaw, err := json.Marshal(at.UTC())
	if err != nil {
		return "", false
	}
	obj["at"] = atRaw
	out, err := json.Marshal(obj)
	if err != nil || len(out) > maxTelemetryBytes {
		return "", false
	}
	return string(out), true
}

// maxClockOffset bounds the stored offset; beyond it the agent clock is
// garbage (unset, wrong epoch) and the value would only mislead.
const maxClockOffset = 366 * 24 * time.Hour

// clockOffset is agent clock minus hub clock, nil when the agent sent none.
func clockOffset(agentClock, hubNow time.Time) *time.Duration {
	if agentClock.IsZero() {
		return nil
	}
	d := agentClock.Sub(hubNow)
	return &d
}

// dropInvalidCallFields clears the per-stage latency, attempt and paced
// gauges (D-037) that are negative, not finite or too large. The rest of the
// report is unaffected; each drop is logged at DEBUG.
func dropInvalidCallFields(log *slog.Logger, nodeID string, t *wire.Telemetry) {
	if t == nil {
		return
	}
	for name, p := range map[string]**json.Number{
		"push_mean_ms": &t.PushMeanMs, "pull_mean_ms": &t.PullMeanMs, "apply_mean_ms": &t.ApplyMeanMs,
		"paced_seconds": &t.PacedSeconds,
	} {
		if *p == nil {
			continue
		}
		v, err := strconv.ParseFloat((*p).String(), 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > maxTelemetryFloat {
			log.Debug("dropping invalid telemetry field", logging.KeyNodeID, nodeID, "field", name)
			*p = nil
		}
	}
	for name, p := range map[string]**int64{"attempts_total": &t.AttemptsTotal, "retries_total": &t.RetriesTotal} {
		if *p != nil && (**p < 0 || **p > maxTelemetryInt) {
			log.Debug("dropping invalid telemetry field", logging.KeyNodeID, nodeID, "field", name)
			*p = nil
		}
	}
}

func validAgentVersion(v string) bool {
	return reAgentVersion.MatchString(v)
}

// storeAgentVersion persists the reported agent version best effort. A small
// per-server cache skips the write when the version did not change; on a cache
// miss it falls back to the upsert.
func (s *Server) storeAgentVersion(ctx context.Context, nodeID, version string) {
	if !validAgentVersion(version) {
		return
	}
	s.agentVersionMu.Lock()
	cached, ok := s.agentVersions[nodeID]
	s.agentVersionMu.Unlock()
	if ok && cached == version {
		return
	}
	if _, err := s.pool.Exec(ctx, hubAgentVersionSQL, agentVersionKeyPrefix+nodeID, version); err != nil {
		s.log.Debug("store hello agent version failed", logging.KeyNodeID, nodeID, "error", err)
		return
	}
	s.agentVersionMu.Lock()
	if s.agentVersions == nil {
		s.agentVersions = make(map[string]string)
	}
	s.agentVersions[nodeID] = version
	s.agentVersionMu.Unlock()
}

func writeHelloDecodeError(w http.ResponseWriter, err error) {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		wire.WriteError(w, wire.Errorf(wire.ErrTooLarge, 0, "hello body too large"))
		return
	}
	wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid hello body"))
}
