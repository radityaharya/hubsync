package hub

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/db"
	"hubsync/internal/logging"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var hubHelloSQL = sqlfs.Must("hub_hello.sql")

const maxHelloBody = 64 << 10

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

	now := s.clock.Now().UTC()
	var status, cfgRaw string
	err := db.InTx(r.Context(), s.pool, func(tx pgx.Tx) error {
		return tx.QueryRow(r.Context(), hubHelloSQL, now, req.SchemaVersion, nodeID).Scan(&status, &cfgRaw)
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
			return
		}
		s.log.Error("hello update failed", logging.KeyNodeID, nodeID, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: hello: %w", err))
		return
	}
	cfgVersion, err := strconv.ParseInt(cfgRaw, 10, 64)
	if err != nil {
		s.log.Error("invalid config_version in hs_meta", logging.KeyNodeID, nodeID, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: config_version: %w", err))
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

	if !req.Clock.IsZero() && s.clockSkew != nil {
		s.clockSkew.WithLabelValues(nodeID).Set(req.Clock.Sub(now).Seconds())
	}

	directives := []string{}
	if req.ConfigVersion < cfgVersion {
		directives = append(directives, "config_changed")
	}
	if status == "needs_load" || status == "loading" {
		directives = append(directives, "reload_required")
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

func writeHelloDecodeError(w http.ResponseWriter, err error) {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		wire.WriteError(w, wire.Errorf(wire.ErrTooLarge, 0, "hello body too large"))
		return
	}
	wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid hello body"))
}
