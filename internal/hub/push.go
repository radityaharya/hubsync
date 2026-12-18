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
	sqlfs "hubsync/sql"
)

// batchApplier is the part of *apply.Applier the push handler needs.
type batchApplier interface {
	Apply(ctx context.Context, peer string, dec *wire.Decoder) (apply.Result, error)
}

var _ batchApplier = (*apply.Applier)(nil)

var pushChannelPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)

const defaultApplyWorkers = 16

type pushResponse struct {
	Result string `json:"result"`
}

type byteCounter struct {
	r io.Reader
	n int64
}

func (c *byteCounter) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func (s *Server) handlePush(w http.ResponseWriter, r *http.Request) {
	nodeID, ok := NodeFromContext(r.Context())
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
		return
	}

	w, recordOutcome := s.watchPushOutcome(w, r, nodeID) // D-037: record or clear push_error:<node>
	defer recordOutcome()

	channel := r.URL.Query().Get("channel")
	if !pushChannelPattern.MatchString(channel) {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid channel"))
		return
	}

	if err := s.checkPushNode(r.Context(), nodeID); err != nil {
		wire.WriteError(w, err)
		return
	}

	if s.channelBacklogRejected(r.Context(), nodeID, channel) {
		if s.admission != nil {
			s.admission.noteResult(channel, "busy_backlog")
		}
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, channelBacklogRetry, "channel backlog over limit"))
		return
	}

	// Reject an already-busy channel before reading the body: reuploads of a
	// duplicate/retried push must not waste WAN bandwidth or spool disk. The
	// real admission acquire still happens after spooling.
	if busy, retryAfter := s.admission.Busy(nodeID, channel); busy {
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, retryAfter, "channel busy"))
		return
	}

	enc, err := wire.ParseEncoding(r.Header.Get("Content-Encoding"))
	if err != nil {
		wire.WriteError(w, pushBodyError(err))
		return
	}
	if s.applier == nil {
		wire.WriteError(w, fmt.Errorf("hub: push: no applier configured"))
		return
	}

	maxDuration := s.pushMaxDuration
	if maxDuration <= 0 {
		maxDuration = defaultPushMaxDuration
	}
	ctx, cancel := context.WithTimeout(r.Context(), maxDuration)
	defer cancel()

	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(maxDuration))
	defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()

	// Spool and validate the body before taking an admission slot: a slow or
	// hostile upload costs bounded memory/disk under deadlines, never an apply
	// worker, a database connection or a transaction.
	spool := newPushSpool(s.spoolDir)
	defer func() { _ = spool.cleanup() }()

	readWD := newReadWatchdog(w, r.Body, time.Now(), maxDuration, s.pushMinBytesPerSec)
	compressed := http.MaxBytesReader(w, readWD, s.maxCompressedBody)
	counted := &byteCounter{r: compressed}
	body, err := wire.NewDecompressReaderLimit(counted, enc, s.maxPushBody)
	if err != nil {
		wire.WriteError(w, pushBodyError(err))
		return
	}
	defer func() { _ = body.Close() }()

	readTimedOut := false
	failBody := func(err error) {
		if reason := readWD.abortReason(); reason != "" {
			readTimedOut = true
			s.recordStreamAbort("push", reason)
		}
		if readTimedOut {
			w.Header().Set("Connection", "close")
		}
		wire.WriteError(w, pushBodyError(err))
	}

	if err := s.copyPushBody(body, counted, spool, enc); err != nil {
		failBody(err)
		return
	}
	// Body fully received: clear the read deadline so keep-alive connections
	// are not left with an expiring deadline while apply runs.
	_ = rc.SetReadDeadline(time.Time{})

	reader, err := spool.Reader()
	if err != nil {
		wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "unavailable"))
		return
	}
	h, err := wire.NewDecoderLimit(reader, s.maxPushBody).Header()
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

	release, ok, retryAfter := s.admission.TryAcquire(nodeID, channel)
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, retryAfter, "channel busy"))
		return
	}
	defer release()

	releaseDB, ok := s.pools.tryAcquire(classApply)
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, dbClassBusyRetry, "hub busy"))
		return
	}
	defer releaseDB()

	reader, err = spool.Reader()
	if err != nil {
		wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "unavailable"))
		return
	}
	dec := wire.NewDecoderLimit(reader, s.maxPushBody)
	start := s.pushNow()
	res, err := s.applier.Apply(ctx, nodeID, dec)
	elapsed := s.pushNow().Sub(start)
	if s.pushDuration != nil {
		s.pushDuration.WithLabelValues(channel).Observe(elapsed.Seconds())
	}
	if err != nil {
		s.recordPush(channel, "error")
		mapped := pushApplyError(err)
		if apply.IsFinalFailure(mapped) {
			s.countBatch(channel, apply.DirectionReceived, apply.ResultFailed)
		}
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
	s.countBatch(channel, apply.DirectionReceived, result)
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

var hubChannelBacklogSQL = sqlfs.Must("hub_channel_backlog.sql")

// queryChannelBacklog returns the rows waiting in the hub outbox for one
// active store peer on channel: committed transactions above that store's
// acked_no, matching one peer's slice of metrics_peer_backlog. Other stores'
// cursors are deliberately not included: one slow store must never throttle
// every other store's pushes.
func (s *Server) queryChannelBacklog(ctx context.Context, nodeID, channel string) (int64, error) {
	if s.pool == nil {
		return 0, nil
	}
	var rows int64
	if err := s.pool.QueryRow(ctx, hubChannelBacklogSQL, nodeID, channel).Scan(&rows); err != nil {
		return 0, fmt.Errorf("hub: push: channel backlog: %w", err)
	}
	return rows, nil
}

// channelBacklogRejected reports whether the authenticated store's own hub
// outbox backlog on channel exceeds the configured limit. Results are cached
// per (store, channel) for channelBacklogCacheTTL; a saturated control pool or
// a failed lookup fails open here (the push still faces admission and its own
// DB class slot) so a metrics-style read can never stop pushes by itself.
func (s *Server) channelBacklogRejected(ctx context.Context, nodeID, channel string) bool {
	if s.channelBacklogLimit <= 0 || s.channelBacklog == nil {
		return false
	}
	rows, ok := s.channelBacklogRows(ctx, nodeID, channel)
	return ok && rows > s.channelBacklogLimit
}

func (s *Server) channelBacklogRows(ctx context.Context, nodeID, channel string) (int64, bool) {
	now := s.clock.Now()
	key := channelBacklogKey{nodeID: nodeID, channel: channel}
	s.channelBacklogMu.Lock()
	if entry, ok := s.channelBacklogCache[key]; ok && now.Before(entry.expires) {
		rows := entry.rows
		s.channelBacklogMu.Unlock()
		return rows, true
	}
	s.channelBacklogMu.Unlock()

	if s.pools != nil {
		rel, ok := s.pools.tryAcquireBestEffort(classControl)
		if !ok {
			return 0, false
		}
		defer rel()
	}
	rows, err := s.channelBacklog(ctx, nodeID, channel)
	if err != nil {
		s.log.Warn("channel backlog check failed",
			logging.KeyNodeID, nodeID, logging.KeyChannel, channel, "error", err)
		return 0, false
	}

	s.channelBacklogMu.Lock()
	if len(s.channelBacklogCache) > 1024 {
		for k, entry := range s.channelBacklogCache {
			if !now.Before(entry.expires) {
				delete(s.channelBacklogCache, k)
			}
		}
	}
	if s.channelBacklogCache == nil {
		s.channelBacklogCache = make(map[channelBacklogKey]channelBacklogEntry)
	}
	s.channelBacklogCache[key] = channelBacklogEntry{rows: rows, expires: now.Add(channelBacklogCacheTTL)}
	s.channelBacklogMu.Unlock()
	return rows, true
}

// maxRatioSlack is the decompressed size allowed before the ratio guard
// applies. Captured rows of repetitive text compress past 1000:1, so a few
// legitimate 1 MiB rows in one batch exceed any useful ratio; 64 MiB of spool
// costs less than the 1 GiB a 500:1 body may already expand to.
const maxRatioSlack = int64(64 << 20)

// copyPushBody streams the decompressed body into spool while enforcing the
// uncompressed size cap and the decompression-ratio guard.
func (s *Server) copyPushBody(body io.Reader, counted *byteCounter, spool *pushSpool, enc wire.Encoding) error {
	limit := s.maxPushBody
	if limit <= 0 {
		limit = wire.MaxUncompressedBody
	}
	buf := make([]byte, 32<<10)
	var out int64
	for {
		n, rerr := body.Read(buf)
		if n > 0 {
			out += int64(n)
			if out > limit {
				return wire.Errorf(wire.ErrTooLarge, 0, "batch body too large")
			}
			if s.maxDecompressionRatio > 0 {
				allowed := maxRatioSlack
				if counted.n > 0 {
					ratio := int64(s.maxDecompressionRatio)
					if counted.n > (1<<62)/ratio {
						allowed = 1 << 62
					} else if prod := ratio * counted.n; prod > allowed {
						allowed = prod
					}
				}
				if out > allowed {
					return wire.Errorf(wire.ErrTooLarge, 0, "batch body too large")
				}
			}
			if _, werr := spool.Write(buf[:n]); werr != nil {
				return werr
			}
		}
		if rerr == io.EOF {
			return nil
		}
		if rerr != nil {
			var maxErr *http.MaxBytesError
			if errors.As(rerr, &maxErr) || errors.Is(rerr, errStreamSlow) || enc == wire.EncIdentity {
				return rerr
			}
			return wire.DecompressError(rerr)
		}
	}
}

// nodeGateStatus reads the node status Auth already put in the context, or
// queries hs_node when the gate is called outside the Auth middleware.
func (s *Server) nodeGateStatus(ctx context.Context, nodeID string) (string, error) {
	status, ok := nodeStatusFromContext(ctx)
	if ok {
		return status, nil
	}
	if s.lookup == nil {
		return "", fmt.Errorf("hub: push: no node lookup")
	}
	_, status, err := s.controlLookup().TokenHash(ctx, nodeID)
	if err != nil {
		return "", pushLookupError(err)
	}
	return status, nil
}

// checkPushNode maps the node's status to a wire error for /v1/push. Pushing
// is allowed while needs_load or loading: a spoke being loaded may hold
// unpushed local writes to shared tables, and its loader drains them before
// taking the hub snapshot. Pulling still waits for the load to finish.
func (s *Server) checkPushNode(ctx context.Context, nodeID string) error {
	status, err := s.nodeGateStatus(ctx, nodeID)
	if err != nil {
		return err
	}
	return pushStatusError(status)
}

// checkPullNode maps the node's status to a wire error for /v1/pull.
func (s *Server) checkPullNode(ctx context.Context, nodeID string) error {
	status, err := s.nodeGateStatus(ctx, nodeID)
	if err != nil {
		return err
	}
	return pullStatusError(status)
}

func pushLookupError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized")
	}
	if status, _ := wire.Status(err); status == http.StatusTooManyRequests {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return wire.Errorf(wire.ErrUnavailable, 0, "unavailable")
	}
	return fmt.Errorf("hub: push status lookup: %w", err)
}

func pushStatusError(status string) error {
	switch status {
	case "active", "needs_load", "loading":
		return nil
	case "blocked", "disabled":
		return wire.Errorf(wire.ErrNodeBlocked, 0, "node is blocked")
	default:
		return fmt.Errorf("hub: push: unknown node status")
	}
}

func pullStatusError(status string) error {
	switch status {
	case "active":
		return nil
	case "needs_load", "loading":
		return wire.Errorf(wire.ErrReloadRequired, 0, "node must load before pulling")
	case "blocked", "disabled":
		return wire.Errorf(wire.ErrNodeBlocked, 0, "node is blocked")
	default:
		return fmt.Errorf("hub: pull: unknown node status")
	}
}

func (s *Server) recordPush(channel, result string) {
	if s.pushBatches != nil {
		s.pushBatches.WithLabelValues(channel, result).Inc()
	}
}

// countBatch increments the spec hubsync_batches_total counter. It never
// fails or blocks a batch; channel is a validated channel name.
func (s *Server) countBatch(channel, direction, result string) {
	if s.batches != nil {
		s.batches.WithLabelValues(channel, direction, result).Inc()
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
	if errors.Is(err, errStreamSlow) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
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
