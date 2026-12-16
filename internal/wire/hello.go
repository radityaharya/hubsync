package wire

import (
	"bytes"
	"encoding/json"
	"time"
)

const maxHelloTelemetryBytes = 4 << 10

// HelloRequest is the body of POST /v1/hello.
type HelloRequest struct {
	NodeID        string             `json:"node_id"` // must equal X-Node-Id
	AgentVersion  string             `json:"agent_version"`
	SchemaVersion int64              `json:"schema_version"`
	ConfigVersion int64              `json:"config_version"`
	Clock         time.Time          `json:"clock"` // RFC 3339 UTC, agent Clock.Now()
	Lag           map[string]LagInfo `json:"lag"`   // per channel outbox lag
	Telemetry     *Telemetry         `json:"telemetry,omitempty"`
}

// Telemetry is the optional agent gauge report in POST /v1/hello (D-027).
// Every numeric field is optional; absent means unknown. The hub stores the
// latest report per node and ignores invalid or oversized telemetry.
type Telemetry struct {
	UptimeS          *int64 `json:"uptime_s,omitempty"`
	DiskFreeBytes    *int64 `json:"disk_free_bytes,omitempty"`
	DiskTotalBytes   *int64 `json:"disk_total_bytes,omitempty"`
	DBBytes          *int64 `json:"db_bytes,omitempty"`
	OutboxRows       *int64 `json:"outbox_rows,omitempty"`
	OutboxOldestAgeS *int64 `json:"outbox_oldest_age_s,omitempty"`
	// CaptureMeanMs is the mean time per call of the capture functions
	// since PostgreSQL last reset the function statistics, available when
	// track_functions allows it; omitted otherwise. No percentiles exist.
	CaptureMeanMs     *json.Number `json:"capture_mean_ms,omitempty"`
	MemoryBytes       *int64       `json:"memory_bytes,omitempty"`
	Goroutines        *int64       `json:"goroutines,omitempty"`
	OldestOpenTxnAgeS *int64       `json:"oldest_open_txn_age_s,omitempty"`
	Compression       string       `json:"compression,omitempty"`
	RTTMs             *json.Number `json:"rtt_ms,omitempty"`
	Retries           *int64       `json:"retries,omitempty"`
	Timeouts          *int64       `json:"timeouts,omitempty"`
	SentTodayRows     *int64       `json:"sent_today_rows,omitempty"`
	ReceivedTodayRows *int64       `json:"received_today_rows,omitempty"`
	BacklogRows       *int64       `json:"backlog_rows,omitempty"`
	BacklogTxns       *int64       `json:"backlog_txns,omitempty"`
}

// helloRequestWire is the strict top-level shape of HelloRequest with
// telemetry left raw so it can be decoded leniently.
type helloRequestWire struct {
	NodeID        string             `json:"node_id"`
	AgentVersion  string             `json:"agent_version"`
	SchemaVersion int64              `json:"schema_version"`
	ConfigVersion int64              `json:"config_version"`
	Clock         time.Time          `json:"clock"`
	Lag           map[string]LagInfo `json:"lag"`
	Telemetry     json.RawMessage    `json:"telemetry"`
}

// UnmarshalJSON keeps top-level decoding strict (unknown fields are rejected,
// matching the hub's DisallowUnknownFields) while decoding telemetry with a
// lenient inner decoder so a newer agent's extra gauges do not break an older
// hub. Malformed or over-4 KiB telemetry is ignored rather than failing the
// hello.
func (r *HelloRequest) UnmarshalJSON(data []byte) error {
	var aux helloRequestWire
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&aux); err != nil {
		return err
	}
	*r = HelloRequest{
		NodeID:        aux.NodeID,
		AgentVersion:  aux.AgentVersion,
		SchemaVersion: aux.SchemaVersion,
		ConfigVersion: aux.ConfigVersion,
		Clock:         aux.Clock,
		Lag:           aux.Lag,
	}
	if len(aux.Telemetry) != 0 {
		raw := bytes.TrimSpace(aux.Telemetry)
		if !bytes.Equal(raw, []byte("null")) && len(raw) <= maxHelloTelemetryBytes {
			var t Telemetry
			inner := json.NewDecoder(bytes.NewReader(raw))
			inner.UseNumber()
			if err := inner.Decode(&t); err == nil {
				r.Telemetry = &t
			}
		}
	}
	return nil
}

// LagInfo is the per-channel outbox lag reported in HelloRequest.
type LagInfo struct {
	PendingTxns int64 `json:"pending_txns"`
	OldestAgeS  int64 `json:"oldest_age_s"`
}

// HelloResponse is the body returned by POST /v1/hello.
type HelloResponse struct {
	ServerTime    time.Time      `json:"server_time"`
	ConfigVersion int64          `json:"config_version"`
	NodeStatus    string         `json:"node_status"`   // hs_node.status
	RetryAfterS   map[string]int `json:"retry_after_s"` // per channel; empty in M0
	Directives    []string       `json:"directives"`    // "reload_required" | "config_changed"; empty in M0 = []
}

// MarshalJSON encodes nil RetryAfterS and Directives as {} and [] rather than
// null, so clients and tests can always iterate them.
func (r HelloResponse) MarshalJSON() ([]byte, error) {
	retry := r.RetryAfterS
	if retry == nil {
		retry = map[string]int{}
	}
	directives := r.Directives
	if directives == nil {
		directives = []string{}
	}
	type alias struct {
		ServerTime    time.Time      `json:"server_time"`
		ConfigVersion int64          `json:"config_version"`
		NodeStatus    string         `json:"node_status"`
		RetryAfterS   map[string]int `json:"retry_after_s"`
		Directives    []string       `json:"directives"`
	}
	return json.Marshal(alias{
		ServerTime:    r.ServerTime,
		ConfigVersion: r.ConfigVersion,
		NodeStatus:    r.NodeStatus,
		RetryAfterS:   retry,
		Directives:    directives,
	})
}
