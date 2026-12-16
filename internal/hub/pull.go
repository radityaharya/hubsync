package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/logging"
	"hubsync/internal/outbox"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var (
	hubPullSchemaVersionSQL = sqlfs.Must("hub_pull_schema_version.sql")
	hubPullAckPeerSQL       = sqlfs.Must("hub_pull_ack_peer.sql")
)

const (
	maxPullEmptyIterations = 100
	maxAckBodyBytes        = 64 << 10
)

type pullKey struct {
	node    string
	channel string
}

// pullRouter is the subset of *route.Router used by the pull handler.
type pullRouter interface {
	Refresh(ctx context.Context) error
	Predicate(peer, channel string) (string, []any, error)
}

// ackOwnerLookup finds the peer that owns a batch on the hub side.
type ackOwnerLookup interface {
	BatchPeer(ctx context.Context, id uuid.UUID) (string, error)
}

type sqlAckOwner struct {
	pool *pgxpool.Pool
}

func (o sqlAckOwner) BatchPeer(ctx context.Context, id uuid.UUID) (string, error) {
	if o.pool == nil {
		return "", errors.New("hub: nil pool")
	}
	var peer string
	err := o.pool.QueryRow(ctx, hubPullAckPeerSQL, id).Scan(&peer)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("%w: %s", outbox.ErrBatchNotFound, id)
	}
	if err != nil {
		return "", fmt.Errorf("hub: ack read batch peer: %w", err)
	}
	return peer, nil
}

// pullRowCounter is implemented by test cutters; the concrete outbox cutter
// exposes CountRows through the outbox package helper.
type pullRowCounter interface {
	CountRows(ctx context.Context, b *outbox.Batch) (int, error)
}

func countPullRows(ctx context.Context, c outbox.Cutter, b *outbox.Batch) (int, error) {
	if rc, ok := c.(pullRowCounter); ok {
		return rc.CountRows(ctx, b)
	}
	return outbox.CountRows(ctx, c, b)
}

func (s *Server) handlePull(w http.ResponseWriter, r *http.Request) {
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

	key := pullKey{node: nodeID, channel: channel}
	if ok, retryAfter := s.enterPull(key); !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, retryAfter, "channel busy"))
		return
	}
	defer s.leavePull(key)

	ctx := r.Context()
	if s.router == nil {
		wire.WriteError(w, fmt.Errorf("hub: pull: no router configured"))
		return
	}
	if s.pullOutbox == nil {
		wire.WriteError(w, fmt.Errorf("hub: pull: no outbox configured"))
		return
	}
	if err := s.router.Refresh(ctx); err != nil {
		s.log.Error("pull router refresh failed",
			logging.KeyNodeID, nodeID, logging.KeyChannel, channel, "error", err)
		wire.WriteError(w, pullWriteError(err))
		return
	}

	for i := 0; i < maxPullEmptyIterations; i++ {
		if err := ctx.Err(); err != nil {
			wire.WriteError(w, pullWriteError(err))
			return
		}
		b, err := s.pullOutbox.Next(ctx, nodeID, channel)
		if err != nil {
			s.log.Error("pull next batch failed",
				logging.KeyNodeID, nodeID, logging.KeyChannel, channel, "error", err)
			wire.WriteError(w, pullWriteError(err))
			return
		}
		if b == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		rows, err := countPullRows(ctx, s.pullOutbox, b)
		if err != nil {
			s.log.Error("pull count rows failed",
				logging.KeyNodeID, nodeID, logging.KeyBatchID, b.ID.String(),
				logging.KeyChannel, channel, "error", err)
			wire.WriteError(w, pullWriteError(err))
			return
		}
		if rows == 0 {
			if err := s.pullOutbox.Ack(ctx, b.ID); err != nil {
				s.log.Error("pull ack empty batch failed",
					logging.KeyNodeID, nodeID, logging.KeyBatchID, b.ID.String(),
					logging.KeyChannel, channel, "error", err)
				wire.WriteError(w, pullWriteError(err))
				return
			}
			s.log.Debug("empty routed batch acked",
				logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
				logging.KeyBatchID, b.ID.String(), logging.KeyChannel, channel)
			continue
		}

		schemaVersion, err := s.pullSchemaVersion(ctx)
		if err != nil {
			s.log.Error("pull schema version read failed",
				logging.KeyNodeID, nodeID, logging.KeyBatchID, b.ID.String(),
				logging.KeyChannel, channel, "error", err)
			wire.WriteError(w, pullWriteError(err))
			return
		}
		if err := s.pullOutbox.MarkSent(ctx, b.ID); err != nil {
			s.log.Error("pull mark sent failed",
				logging.KeyNodeID, nodeID, logging.KeyBatchID, b.ID.String(),
				logging.KeyChannel, channel, "error", err)
			wire.WriteError(w, pullWriteError(err))
			return
		}

		s.streamPullBatch(w, r, nodeID, channel, b, rows, schemaVersion)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) streamPullBatch(
	w http.ResponseWriter,
	r *http.Request,
	nodeID, channel string,
	b *outbox.Batch,
	rows int,
	schemaVersion int64,
) {
	ctx := r.Context()
	enc := wire.Negotiate(r.Header.Get("Accept-Encoding"), wire.EncZstd)
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Content-Encoding", string(enc))
	w.WriteHeader(http.StatusOK)

	abort := func(stage string, err error) {
		s.log.Warn("pull stream failed after response started",
			logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
			logging.KeyBatchID, b.ID.String(), logging.KeyChannel, channel,
			"stage", stage, "error", err)
		panic(http.ErrAbortHandler)
	}

	cw, err := wire.NewCompressWriter(w, enc)
	if err != nil {
		abort("compress writer", err)
	}
	encr := wire.NewEncoder(cw)
	hdr := &wire.Header{
		BatchID:       b.ID,
		Node:          s.nodeID,
		Channel:       channel,
		SchemaVersion: schemaVersion,
		FromNo:        b.FromNo,
		ToNo:          b.ToNo,
		TxnCount:      b.TxnCount,
		RowCount:      rows,
	}
	if err := encr.WriteHeader(hdr); err != nil {
		abort("write header", err)
	}
	if err := encr.Flush(); err != nil {
		abort("flush header", err)
	}
	if f, ok := cw.(interface{ Flush() error }); ok {
		if err := f.Flush(); err != nil {
			abort("flush compressor", err)
		}
	}
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}

	n, err := s.pullOutbox.Stream(ctx, b, encr)
	if err != nil {
		abort("stream rows", err)
	}
	if n != rows {
		abort("stream rows", fmt.Errorf("stream wrote %d rows, header row_count %d", n, rows))
	}
	if err := encr.Flush(); err != nil {
		abort("flush rows", err)
	}
	if err := cw.Close(); err != nil {
		abort("close compressor", err)
	}
}

func (s *Server) enterPull(key pullKey) (bool, time.Duration) {
	s.pullMu.Lock()
	defer s.pullMu.Unlock()
	if s.pullActive == nil {
		s.pullActive = make(map[pullKey]struct{})
	}
	if _, busy := s.pullActive[key]; busy {
		return false, time.Second
	}
	s.pullActive[key] = struct{}{}
	return true, 0
}

func (s *Server) leavePull(key pullKey) {
	s.pullMu.Lock()
	defer s.pullMu.Unlock()
	delete(s.pullActive, key)
}

func (s *Server) pullSchemaVersion(ctx context.Context) (int64, error) {
	if s.schemaVersionFunc != nil {
		return s.schemaVersionFunc(ctx)
	}
	var v int64
	if err := s.pool.QueryRow(ctx, hubPullSchemaVersionSQL).Scan(&v); err != nil {
		return 0, fmt.Errorf("hub: pull schema_version: %w", err)
	}
	return v, nil
}

// pullWriteError maps errors before the response status line to wire errors.
func pullWriteError(err error) error {
	switch {
	case errors.Is(err, outbox.ErrBatchNotFound), errors.Is(err, pgx.ErrNoRows):
		return wire.Errorf(wire.ErrNotFound, 0, "not_found")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, io.ErrUnexpectedEOF):
		return wire.Errorf(wire.ErrUnavailable, 0, "unavailable")
	}
	if status, _ := wire.Status(err); status != http.StatusInternalServerError {
		return err
	}
	return err
}

type ackRequest struct {
	BatchID string `json:"batch_id"`
	Result  string `json:"result"`
}

type ackResponse struct {
	Result string `json:"result"`
}

func (s *Server) handleAck(w http.ResponseWriter, r *http.Request) {
	nodeID, ok := NodeFromContext(r.Context())
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
		return
	}
	if s.pullOutbox == nil {
		wire.WriteError(w, fmt.Errorf("hub: ack: no outbox configured"))
		return
	}
	if s.ackOwner == nil {
		s.ackOwner = sqlAckOwner{pool: s.pool}
	}

	body := http.MaxBytesReader(w, r.Body, maxAckBodyBytes)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	var req ackRequest
	if err := dec.Decode(&req); err != nil {
		writeAckDecodeError(w, err)
		return
	}
	var trailing struct{}
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		writeAckDecodeError(w, err)
		return
	}
	if req.BatchID == "" || req.Result == "" {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid ack body"))
		return
	}
	if req.Result != "applied" && req.Result != "duplicate" {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid ack result"))
		return
	}
	id, err := uuid.Parse(req.BatchID)
	if err != nil {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid batch_id"))
		return
	}

	ctx := r.Context()
	peer, err := s.ackOwner.BatchPeer(ctx, id)
	if err != nil {
		if errors.Is(err, outbox.ErrBatchNotFound) || errors.Is(err, pgx.ErrNoRows) {
			wire.WriteError(w, wire.Errorf(wire.ErrNotFound, 0, "not_found"))
			return
		}
		s.log.Error("ack owner lookup failed",
			logging.KeyNodeID, nodeID, logging.KeyBatchID, id.String(), "error", err)
		wire.WriteError(w, pullWriteError(err))
		return
	}
	if peer != nodeID {
		wire.WriteError(w, wire.Errorf(wire.ErrNotFound, 0, "not_found"))
		return
	}
	if err := s.pullOutbox.Ack(ctx, id); err != nil {
		if errors.Is(err, outbox.ErrBatchNotFound) || errors.Is(err, pgx.ErrNoRows) {
			wire.WriteError(w, wire.Errorf(wire.ErrNotFound, 0, "not_found"))
			return
		}
		s.log.Error("ack batch failed",
			logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
			logging.KeyBatchID, id.String(), "error", err)
		wire.WriteError(w, pullWriteError(err))
		return
	}
	s.log.Debug("batch acked",
		logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
		logging.KeyBatchID, id.String(), "result", req.Result)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(ackResponse{Result: "ok"}); err != nil {
		s.log.Warn("write ack response failed",
			logging.KeyNodeID, nodeID, logging.KeyBatchID, id.String(), "error", err)
	}
}

func writeAckDecodeError(w http.ResponseWriter, err error) {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		wire.WriteError(w, wire.Errorf(wire.ErrTooLarge, 0, "ack body too large"))
		return
	}
	wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid ack body"))
}
