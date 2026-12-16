package wire

import (
	"encoding/json"
	"time"
)

// HelloRequest is the body of POST /v1/hello.
type HelloRequest struct {
	NodeID        string             `json:"node_id"` // must equal X-Node-Id
	AgentVersion  string             `json:"agent_version"`
	SchemaVersion int64              `json:"schema_version"`
	ConfigVersion int64              `json:"config_version"`
	Clock         time.Time          `json:"clock"` // RFC 3339 UTC, agent Clock.Now()
	Lag           map[string]LagInfo `json:"lag"`   // per channel; empty map in M0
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
