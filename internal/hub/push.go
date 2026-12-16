package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/apply"
	"hubsync/internal/logging"
	"hubsync/internal/wire"
)

// batchApplier is the part of *apply.Applier the push handler needs.
type batchApplier interface {
	Apply(ctx context.Context, peer string, dec *wire.Decoder) (apply.Result, error)
}

var _ batchApplier = (*apply.Applier)(nil)

var pushChannelPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)

const (
	defaultApplyWorkers = 4
	pushKeyBusyRetry    = time.Second
	pushWorkerBusyRetry = 2 * time.Second
)

type pushKey struct {
	node    string
	channel string
}

type pushResponse struct {
	Result string `json:"result"`
}

func (s *Server) handlePush(w http.ResponseWriter, r *http.Request) {
	nodeID, ok := NodeFromContext(r.Context())
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
		return
	}

	channel := r.URL.Query().Get("channel")
	if !pushChannelPattern.MatchString(channel) {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid channel"))
		return
	}

	if err := s.checkPushNode(r.Context(), nodeID); err != nil {
		wire.WriteError(w, err)
		return
	}

	key := pushKey{node: nodeID, channel: channel}
	if ok, retryAfter := s.enterPush(key); !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, retryAfter, "channel busy"))
		return
	}
	defer s.leavePush(key)

	enc, err := wire.ParseEncoding(r.Header.Get("Content-Encoding"))
	if err != nil {
		wire.WriteError(w, pushBodyError(err))
		return
	}
	body, err := wire.NewDecompressReader(r.Body, enc)
	if err != nil {
		wire.WriteError(w, pushBodyError(err))
		return
	}
	defer func() { _ = body.Close() }()

	limit := s.maxPushBody
	if limit <= 0 {
		limit = wire.MaxUncompressedBody
	}
	limited := http.MaxBytesReader(w, body, limit)
	dec := wire.NewDecoder(limited)

	h, err := dec.Header()
	if err != nil {
		wire.WriteError(w, pushBodyError(err))
		return
	}
	if h.Node != nodeID {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "header node does not match authenticated node"))
		return
	}
	if h.Channel != channel {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "header channel does not match channel"))
		return
	}
	batchID := h.BatchID.String()
	peer := h.Node

	if s.applier == nil {
		wire.WriteError(w, fmt.Errorf("hub: push: no applier configured"))
		return
	}
	start := s.pushNow()
	res, err := s.applier.Apply(r.Context(), nodeID, dec)
	elapsed := s.pushNow().Sub(start)
	if s.pushDuration != nil {
		s.pushDuration.WithLabelValues(channel).Observe(elapsed.Seconds())
	}
	if err != nil {
		s.recordPush(channel, "error")
		mapped := pushApplyError(err)
		s.log.Warn("push failed",
			logging.KeyNodeID, nodeID, logging.KeyPeer, peer,
			logging.KeyBatchID, batchID, logging.KeyChannel, channel, "error", mapped)
		wire.WriteError(w, mapped)
		return
	}

	var result string
	switch res {
	case apply.Applied:
		result = "applied"
	case apply.Duplicate:
		result = "duplicate"
	default:
		s.recordPush(channel, "error")
		wire.WriteError(w, fmt.Errorf("hub: push: unknown apply result"))
		return
	}

	s.recordPush(channel, result)
	s.log.Debug("push applied",
		logging.KeyNodeID, nodeID, logging.KeyPeer, peer,
		logging.KeyBatchID, batchID, logging.KeyChannel, channel, "result", result)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(pushResponse{Result: result}); err != nil {
		s.log.Warn("write push response failed",
			logging.KeyNodeID, nodeID, logging.KeyChannel, channel, "error", err)
	}
}

func (s *Server) checkPushNode(ctx context.Context, nodeID string) error {
	if s.lookup == nil {
		return fmt.Errorf("hub: push: no node lookup")
	}
	_, status, err := s.lookup.TokenHash(ctx, nodeID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized")
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return wire.Errorf(wire.ErrUnavailable, 0, "unavailable")
		}
		return fmt.Errorf("hub: push status lookup: %w", err)
	}
	switch status {
	case "active":
		return nil
	case "needs_load", "loading":
		return wire.Errorf(wire.ErrReloadRequired, 0, "node must load before pushing")
	case "blocked", "disabled":
		return wire.Errorf(wire.ErrNodeBlocked, 0, "node is blocked")
	default:
		return fmt.Errorf("hub: push: unknown node status")
	}
}

// enterPush admits one push per (node, channel) and one apply slot per
// configured worker without queueing.
func (s *Server) enterPush(key pushKey) (bool, time.Duration) {
	s.pushMu.Lock()
	defer s.pushMu.Unlock()
	if s.pushActive == nil {
		s.pushActive = make(map[pushKey]struct{})
	}
	if s.applySem == nil {
		workers := s.applyWorkers
		if workers <= 0 {
			workers = defaultApplyWorkers
		}
		s.applySem = make(chan struct{}, workers)
	}
	if _, busy := s.pushActive[key]; busy {
		return false, pushKeyBusyRetry
	}
	select {
	case s.applySem <- struct{}{}:
		s.pushActive[key] = struct{}{}
		return true, 0
	default:
		return false, pushWorkerBusyRetry
	}
}

func (s *Server) leavePush(key pushKey) {
	s.pushMu.Lock()
	defer s.pushMu.Unlock()
	delete(s.pushActive, key)
	select {
	case <-s.applySem:
	default:
	}
}

func (s *Server) recordPush(channel, result string) {
	if s.pushBatches != nil {
		s.pushBatches.WithLabelValues(channel, result).Inc()
	}
}

func (s *Server) pushNow() time.Time {
	if s.clock != nil {
		return s.clock.Now()
	}
	return time.Now().UTC()
}

// pushBodyError classifies errors while reading the batch body. A cut body or
// cancelled context is unavailable, never bad_batch (D-018).
func pushBodyError(err error) error {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		return wire.Errorf(wire.ErrTooLarge, 0, "batch body too large")
	}
	if errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return wire.Errorf(wire.ErrUnavailable, 0, "unavailable")
	}
	if status, _ := wire.Status(err); status != http.StatusInternalServerError {
		return err
	}
	return wire.Errorf(wire.ErrUnavailable, 0, "unavailable")
}

// pushApplyError classifies an apply failure without exposing row contents.
func pushApplyError(err error) error {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		return wire.Errorf(wire.ErrTooLarge, 0, "batch body too large")
	}
	if errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return wire.Errorf(wire.ErrUnavailable, 0, "unavailable")
	}
	if status, _ := wire.Status(err); status != http.StatusInternalServerError {
		return err
	}
	return wire.Errorf(wire.ErrApplyFailed, 0, "apply failed")
}
