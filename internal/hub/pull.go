package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
	"hubsync/internal/logging"
	"hubsync/internal/outbox"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var (
	hubPullSchemaVersionSQL = sqlfs.Must("hub_pull_schema_version.sql")
	hubPullAckBatchSQL      = sqlfs.Must("hub_pull_ack_batch.sql")
)

const (
	maxPullEmptyIterations = 100
	maxAckBodyBytes        = 64 << 10
	defaultMaxAttempts     = 10
	maxAckErrorRunes       = 500
	pullWarnInterval       = time.Minute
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

// ackBatchInfo is the hs_batch metadata the ack endpoint needs.
type ackBatchInfo struct {
	Peer     string
	Channel  string
	Status   string
	Attempts int
}

// ackOwnerLookup finds the batch owner and state on the hub side.
type ackOwnerLookup interface {
	BatchInfo(ctx context.Context, id uuid.UUID) (ackBatchInfo, error)
}

type sqlAckOwner struct {
	pool *pgxpool.Pool
}

func (o sqlAckOwner) BatchInfo(ctx context.Context, id uuid.UUID) (ackBatchInfo, error) {
	if o.pool == nil {
		return ackBatchInfo{}, errors.New("hub: nil pool")
	}
	var info ackBatchInfo
	err := o.pool.QueryRow(ctx, hubPullAckBatchSQL, id).Scan(
		&info.Peer, &info.Channel, &info.Status, &info.Attempts,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return ackBatchInfo{}, fmt.Errorf("%w: %s", outbox.ErrBatchNotFound, id)
	}
	if err != nil {
		return ackBatchInfo{}, fmt.Errorf("hub: ack read batch: %w", err)
	}
	return info, nil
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

	releaseDB, ok := s.pools.tryAcquire(classPull)
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, dbClassBusyRetry, "hub busy"))
		return
	}
	defer releaseDB()

	maxDur := s.pullMaxDuration
	if maxDur <= 0 {
		maxDur = defaultPullMaxDuration
	}
	ctx, cancel := context.WithTimeout(r.Context(), maxDur)
	defer cancel()
	r = r.WithContext(ctx)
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
		// A failed batch whose attempts exceed max_attempts is blocked:
		// serve nothing until an operator retries (resets attempts) or
		// skips it. A failed batch within max_attempts is re-served so the
		// agent can retry it.
		if b.Status == "failed" && b.Attempts > s.pullMaxAttempts() {
			s.warnPullBlocked(nodeID, channel, b)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if outbox.SupportsStreamAtomic(s.pullOutbox) {
			// Read schema_version before entering StreamAtomic so handlePull
			// never acquires a second pool connection while holding the tx.
			schemaVersion, err := s.pullSchemaVersion(ctx)
			if err != nil {
				s.log.Error("pull schema version read failed",
					logging.KeyNodeID, nodeID, logging.KeyBatchID, b.ID.String(),
					logging.KeyChannel, channel, "error", err)
				wire.WriteError(w, pullWriteError(err))
				return
			}
			empty := false
			logged := false
			streamed := false
			err = outbox.StreamAtomic(ctx, s.pullOutbox, b, func(counts outbox.StreamCounts, markSent func() error, stream func(wire.RowWriter) (int, error)) error {
				if counts.Rows == 0 {
					empty = true
					return nil
				}
				if err := markSent(); err != nil {
					logged = true
					s.log.Error("pull mark sent failed",
						logging.KeyNodeID, nodeID, logging.KeyBatchID, b.ID.String(),
						logging.KeyChannel, channel, "error", err)
					return err
				}
				streamed = true
				s.streamPullBatch(w, r, nodeID, channel, b, counts.Rows, counts.Txns, schemaVersion, stream)
				return nil
			})
			if err != nil {
				if streamed {
					s.recordStreamAbort("pull", abortReasonError)
					s.log.Warn("pull stream failed after response started",
						logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
						logging.KeyBatchID, b.ID.String(), logging.KeyChannel, channel,
						"stage", "commit read tx", "error", err)
					panic(http.ErrAbortHandler)
				}
				if !logged {
					s.log.Error("pull count rows failed",
						logging.KeyNodeID, nodeID, logging.KeyBatchID, b.ID.String(),
						logging.KeyChannel, channel, "error", err)
				}
				wire.WriteError(w, pullWriteError(err))
				return
			}
			if empty {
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

		s.streamPullBatch(w, r, nodeID, channel, b, rows, b.TxnCount, schemaVersion, func(rw wire.RowWriter) (int, error) {
			return s.pullOutbox.Stream(ctx, b, rw)
		})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) streamPullBatch(
	w http.ResponseWriter,
	r *http.Request,
	nodeID, channel string,
	b *outbox.Batch,
	rows, txns int,
	schemaVersion int64,
	stream func(wire.RowWriter) (int, error),
) {
	maxDur := s.pullMaxDuration
	if maxDur <= 0 {
		maxDur = defaultPullMaxDuration
	}
	dw := newWriteWatchdog(w, time.Now(), maxDur, s.pullMinBytesPerSec)
	abort := func(stage string, err error) {
		if reason := dw.abortReason(); reason != "" {
			s.recordStreamAbort("pull", reason)
		} else {
			s.recordStreamAbort("pull", abortReasonError)
		}
		s.log.Warn("pull stream failed after response started",
			logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
			logging.KeyBatchID, b.ID.String(), logging.KeyChannel, channel,
			"stage", stage, "error", err)
		panic(http.ErrAbortHandler)
	}

	enc := wire.Negotiate(r.Header.Get("Accept-Encoding"), s.compression)
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Content-Encoding", string(enc))
	w.WriteHeader(http.StatusOK)

	cw, err := wire.NewCompressWriter(dw, enc)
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
		TxnCount:      txns,
		RowCount:      rows,
	}
	// Agents that predate the position guard decode headers strictly and
	// refuse the unknown field, so only agents that ask for it get the epoch.
	if wire.HasFeature(r.Header.Get(wire.HeaderFeatures), wire.FeatureEpoch) {
		hdr.Epoch = b.Epoch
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
	dw.Flush()

	n, err := stream(encr)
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
	_ = dw.rc.SetWriteDeadline(time.Time{})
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
	case errors.Is(err, outbox.ErrDeliveryGap):
		return wire.Errorf(wire.ErrReloadRequired, 0, "delivery gap; reload required")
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
	Error   string `json:"error,omitempty"`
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
	if req.Result != "applied" && req.Result != "duplicate" && req.Result != "failed" {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid ack result"))
		return
	}
	if req.Error != "" && req.Result != "failed" {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "error is only allowed with failed"))
		return
	}
	id, err := uuid.Parse(req.BatchID)
	if err != nil {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid batch_id"))
		return
	}

	releaseDB, ok := s.pools.tryAcquire(classPull)
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, dbClassBusyRetry, "hub busy"))
		return
	}
	defer releaseDB()

	ctx := r.Context()
	info, err := s.ackOwner.BatchInfo(ctx, id)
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
	if info.Peer != nodeID {
		wire.WriteError(w, wire.Errorf(wire.ErrNotFound, 0, "not_found"))
		return
	}

	if req.Result == "failed" {
		if info.Status == "acked" {
			s.countPullAck(info.Channel, "ok")
			s.log.Debug("failed ack for already acked batch",
				logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
				logging.KeyBatchID, id.String(), logging.KeyChannel, info.Channel,
				"attempts", info.Attempts, "result", "ok")
			s.writeAckResult(w, "ok")
			return
		}
		if info.Status == "failed" && info.Attempts > s.pullMaxAttempts() {
			s.log.Debug("failed ack for already blocked batch",
				logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
				logging.KeyBatchID, id.String(), logging.KeyChannel, info.Channel,
				"attempts", info.Attempts, "result", "blocked")
			s.writeAckResult(w, "blocked")
			return
		}
		// D-023: error text is truncated and stripped of control characters
		// before it reaches outbox.Fail; it is never logged above DEBUG.
		cause := errors.New(sanitizeAckError(req.Error))
		ferr := s.pullOutbox.Fail(ctx, id, cause)
		if errors.Is(ferr, outbox.ErrBatchBlocked) {
			s.countPullAck(info.Channel, "blocked")
			s.log.Debug("failed ack blocked batch",
				logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
				logging.KeyBatchID, id.String(), logging.KeyChannel, info.Channel,
				"attempts", info.Attempts+1, "result", "blocked")
			s.writeAckResult(w, "blocked")
			return
		}
		if ferr != nil {
			if errors.Is(ferr, outbox.ErrBatchNotFound) || errors.Is(ferr, pgx.ErrNoRows) {
				wire.WriteError(w, wire.Errorf(wire.ErrNotFound, 0, "not_found"))
				return
			}
			s.log.Error("failed ack fail batch failed",
				logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
				logging.KeyBatchID, id.String(), logging.KeyChannel, info.Channel,
				"error", ferr)
			wire.WriteError(w, pullWriteError(ferr))
			return
		}
		s.countPullAck(info.Channel, "failed")
		s.log.Debug("failed ack recorded",
			logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
			logging.KeyBatchID, id.String(), logging.KeyChannel, info.Channel,
			"attempts", info.Attempts+1, "result", "failed")
		s.writeAckResult(w, "failed")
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
	s.countPullAck(info.Channel, req.Result)
	s.log.Debug("batch acked",
		logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
		logging.KeyBatchID, id.String(), logging.KeyChannel, info.Channel,
		"attempts", info.Attempts, "result", req.Result)
	s.writeAckResult(w, "ok")
}

func (s *Server) writeAckResult(w http.ResponseWriter, result string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(ackResponse{Result: result}); err != nil {
		s.log.Warn("write ack response failed", "error", err)
	}
}

func (s *Server) pullMaxAttempts() int {
	if s.maxAttempts <= 0 {
		return defaultMaxAttempts
	}
	return s.maxAttempts
}

func (s *Server) countPullAck(channel, result string) {
	if s.pullBatches != nil {
		s.pullBatches.WithLabelValues(channel, result).Inc()
	}
	// Spec hubsync_batches_total: the agent's final answer for a batch the hub
	// sent. blocked is the same failed ack that reached the attempt limit, so
	// it counts once as failed; ok (already acked) is not a new outcome.
	switch result {
	case "applied", "duplicate":
		s.countBatch(channel, apply.DirectionSent, result)
	case "failed", "blocked":
		s.countBatch(channel, apply.DirectionSent, apply.ResultFailed)
	}
}

// sanitizeAckError strips control characters and truncates to 500 runes.
func sanitizeAckError(msg string) string {
	var b strings.Builder
	b.Grow(len(msg))
	for _, r := range msg {
		if unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
	}
	out := b.String()
	if utf8.RuneCountInString(out) > maxAckErrorRunes {
		out = string([]rune(out)[:maxAckErrorRunes])
	}
	return out
}

func (s *Server) warnPullBlocked(nodeID, channel string, b *outbox.Batch) {
	key := pullKey{node: nodeID, channel: channel}
	now := s.clock.Now()
	s.pullWarnMu.Lock()
	defer s.pullWarnMu.Unlock()
	if s.pullWarnAt == nil {
		s.pullWarnAt = make(map[pullKey]time.Time)
	}
	if last, ok := s.pullWarnAt[key]; ok && now.Sub(last) < pullWarnInterval {
		return
	}
	s.pullWarnAt[key] = now
	s.log.Warn("pull channel blocked by failed batch",
		logging.KeyNodeID, nodeID, logging.KeyPeer, nodeID,
		logging.KeyChannel, channel,
		logging.KeyBatchID, b.ID.String(),
		"attempts", b.Attempts)
}

func writeAckDecodeError(w http.ResponseWriter, err error) {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		wire.WriteError(w, wire.Errorf(wire.ErrTooLarge, 0, "ack body too large"))
		return
	}
	wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid ack body"))
}
