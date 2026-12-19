package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/logging"
	"hubsync/internal/outbox"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var sqlAgentChannels = sqlfs.Must("agent_channels.sql")

const (
	hubPeer            = "hub"
	defaultMaxParallel = 2
	defaultCompression = "zstd"
	defaultMaxAttempts = 10
)

type channelLister interface {
	ListChannels(ctx context.Context) ([]string, error)
}

type metaChannelLister struct {
	q metaQuerier
}

func (m metaChannelLister) ListChannels(ctx context.Context) ([]string, error) {
	if m.q == nil {
		return nil, nil
	}
	rows, err := m.q.Query(ctx, sqlAgentChannels)
	if err != nil {
		return nil, fmt.Errorf("agent: query channels: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var channel string
		if err := rows.Scan(&channel); err != nil {
			return nil, fmt.Errorf("agent: scan channel: %w", err)
		}
		out = append(out, channel)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("agent: read channels: %w", err)
	}
	return out, nil
}

type pushResult string

const (
	pushResultAcked  pushResult = "acked"
	pushResultFailed pushResult = "failed"
	pushResultHeld   pushResult = "held"
	pushResultRetry  pushResult = "retry"
	pushResultEmpty  pushResult = "empty"
)

type channelBackoff struct {
	backoff  *Backoff
	until    time.Time
	hasUntil bool
}

type pushState struct {
	outbox      outbox.Cutter
	channels    channelLister
	maxParallel int
	maxAttempts int
	gate        *gate
	compression wire.Encoding
	rand        clock.Rand
	batches     *prometheus.CounterVec
	specBatches *prometheus.CounterVec // spec hubsync_batches_total
	rows        *prometheus.CounterVec

	mu      sync.Mutex
	backoff map[string]*channelBackoff
}

func buildPushState(o Options, clk clock.Clock, rnd clock.Rand, reg *prometheus.Registry) (*pushState, error) {
	var oc outbox.Cutter
	switch {
	case o.Outbox != nil:
		oc = o.Outbox
	case o.Pool != nil:
		oc = outbox.New(outbox.Options{
			Pool:        o.Pool,
			Clock:       clk,
			MaxAttempts: o.MaxAttempts,
			Routing:     pushRouting(o.NodeID),
		})
	}

	comp := o.Compression
	if comp == "" {
		comp = defaultCompression
	}
	enc, err := wire.ParseEncoding(comp)
	if err != nil {
		return nil, fmt.Errorf("agent: compression: %w", err)
	}

	maxParallel := o.MaxParallelChannels
	if maxParallel <= 0 {
		maxParallel = defaultMaxParallel
	}
	maxAttempts := o.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}

	var q metaQuerier
	if o.Pool != nil {
		q = o.Pool
	}

	batches := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_push_batches_total",
		Help: "Deprecated: use hubsync_batches_total{direction=\"sent\"}. Batches pushed, by channel and result.",
	}, []string{"channel", "result"})
	rows := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_push_rows_total",
		Help: "Rows pushed and acknowledged, by channel.",
	}, []string{"channel"})

	batches, err = registerCounterVec(reg, batches)
	if err != nil {
		return nil, err
	}
	rows, err = registerCounterVec(reg, rows)
	if err != nil {
		return nil, err
	}
	specBatches, err := apply.RegisterBatchesTotal(reg)
	if err != nil {
		return nil, fmt.Errorf("agent: %w", err)
	}

	return &pushState{
		outbox:      oc,
		channels:    metaChannelLister{q: q},
		maxParallel: maxParallel,
		maxAttempts: maxAttempts,
		gate:        newGate(maxParallel, clk),
		compression: enc,
		rand:        rnd,
		batches:     batches,
		specBatches: specBatches,
		rows:        rows,
		backoff:     make(map[string]*channelBackoff),
	}, nil
}

func registerCounterVec(reg *prometheus.Registry, cv *prometheus.CounterVec) (*prometheus.CounterVec, error) {
	if err := reg.Register(cv); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			if existing, ok := are.ExistingCollector.(*prometheus.CounterVec); ok {
				return existing, nil
			}
		}
		return nil, fmt.Errorf("agent: register metric: %w", err)
	}
	return cv, nil
}

type batchRowCounter interface {
	CountRows(ctx context.Context, b *outbox.Batch) (int, error)
}

func (a *Agent) countBatchRows(ctx context.Context, b *outbox.Batch) (int, error) {
	if rc, ok := a.push.outbox.(batchRowCounter); ok {
		return rc.CountRows(ctx, b)
	}
	return outbox.CountRows(ctx, a.push.outbox, b)
}

// PushChannel sends batches for one channel until the outbox has none left.
// It returns the number of batches POSTed and accepted by the hub.
func (a *Agent) PushChannel(ctx context.Context, channel string) (sent int, err error) {
	if a.push.outbox == nil {
		return 0, nil
	}
	for {
		sentOne, err := a.pushOne(ctx, channel)
		if sentOne {
			sent++
		}
		if err != nil {
			return sent, err
		}
		if !sentOne {
			return sent, nil
		}
	}
}

// pushOne sends at most one batch for channel. It returns sent=true when a
// batch was POSTed and acked; sent=false with a nil error means the outbox has
// nothing ready for this channel. Empty batches are acked and skipped without
// counting as sent.
func (a *Agent) pushOne(ctx context.Context, channel string) (sent bool, err error) {
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, fmt.Errorf("agent: push %s: %w", channel, ctxErr)
		}
		b, err := a.push.outbox.Next(ctx, hubPeer, channel)
		if err != nil {
			return false, fmt.Errorf("agent: push %s: next batch: %w", channel, err)
		}
		if b == nil {
			return false, nil
		}
		// A batch past max_attempts is blocked on the sending side too: do not
		// resend it or flip it back to sent until an operator retries (resets
		// attempts) or skips it. The hub pull path applies the same guard.
		if b.Status == "failed" && b.Attempts > a.push.maxAttempts {
			return false, fmt.Errorf("agent: push %s: batch %s blocked after %d attempts: %w",
				channel, b.ID, b.Attempts, outbox.ErrBatchBlocked)
		}
		if outbox.SupportsStreamAtomic(a.push.outbox) {
			empty, pushed, err := a.pushOneAtomic(ctx, channel, b)
			if err != nil {
				return false, err
			}
			if empty {
				continue
			}
			return pushed, nil
		}
		rows, err := a.countBatchRows(ctx, b)
		if err != nil {
			return false, fmt.Errorf("agent: push %s: count batch %s: %w", channel, b.ID, err)
		}
		if rows == 0 {
			if err := a.ackEmptyBatch(ctx, channel, b); err != nil {
				return false, err
			}
			continue
		}
		if err := a.push.outbox.MarkSent(ctx, b.ID); err != nil {
			return false, fmt.Errorf("agent: push %s: mark sent %s: %w", channel, b.ID, err)
		}
		res, sendErr := a.sendBatch(ctx, channel, b, rows)
		if sendErr != nil {
			a.recordPushFailure(channel, b, res, sendErr)
			return false, sendErr
		}
		return a.ackPushedBatch(ctx, channel, b, rows)
	}
}

type preparedPush struct {
	counts outbox.StreamCounts
	err    error
}

var errPushAborted = errors.New("agent: push aborted before streaming")

func (a *Agent) pushOneAtomic(ctx context.Context, channel string, b *outbox.Batch) (empty bool, sent bool, err error) {
	// Read schema_version before entering StreamAtomic so pushOneAtomic never
	// acquires a second pool connection while holding the transaction.
	schemaVersion, _, err := a.metaVersions(ctx)
	if err != nil {
		sendErr := fmt.Errorf("agent: push %s: read meta: %w", channel, err)
		a.recordPushFailure(channel, b, pushResultRetry, sendErr)
		return false, false, sendErr
	}

	prepared := make(chan preparedPush, 1)
	startWriter := make(chan *io.PipeWriter)
	done := make(chan struct{})

	var atomicErr error
	go func() {
		defer close(done)
		sentPrepared := false
		atomicErr = outbox.StreamAtomic(ctx, a.push.outbox, b, func(counts outbox.StreamCounts, markSent func() error, stream func(wire.RowWriter) (int, error)) error {
			if counts.Rows == 0 {
				prepared <- preparedPush{counts: counts}
				sentPrepared = true
				return nil
			}
			if err := markSent(); err != nil {
				return fmt.Errorf("mark sent %s: %w", b.ID, err)
			}
			prepared <- preparedPush{counts: counts}
			sentPrepared = true
			pw, ok := <-startWriter
			if !ok || pw == nil {
				return errPushAborted
			}
			werr := a.writeBatchBody(ctx, pw, channel, b, counts.Rows, counts.Txns, schemaVersion, stream)
			if werr != nil {
				_ = pw.CloseWithError(werr)
			} else {
				_ = pw.Close()
			}
			return werr
		})
		if !sentPrepared {
			prepared <- preparedPush{err: atomicErr}
		}
	}()

	started := false
	var abortOnce sync.Once
	abortBeforeStart := func() {
		abortOnce.Do(func() {
			if !started {
				close(startWriter)
				<-done
			}
		})
	}
	defer abortBeforeStart()

	p := <-prepared
	if p.err != nil {
		abortBeforeStart()
		return false, false, fmt.Errorf("agent: push %s: batch %s: %w", channel, b.ID, p.err)
	}
	if p.counts.Rows == 0 {
		// Wait for the goroutine to exit StreamAtomic so the REPEATABLE READ
		// transaction closes before Ack runs.
		started = true
		<-done
		if atomicErr != nil {
			return false, false, fmt.Errorf("agent: push %s: count batch %s: %w", channel, b.ID, atomicErr)
		}
		if err := a.ackEmptyBatch(ctx, channel, b); err != nil {
			return false, false, err
		}
		return true, false, nil
	}

	pr, pw := io.Pipe()
	req, err := a.newPushRequest(ctx, channel, pr)
	if err != nil {
		_ = pr.Close()
		_ = pw.Close()
		sendErr := fmt.Errorf("agent: push %s: build request: %w", channel, err)
		a.recordPushFailure(channel, b, pushResultRetry, sendErr)
		return false, false, sendErr
	}

	// Once pw is handed to the streaming goroutine, it writes the header and
	// rows, closes pw, and exits StreamAtomic immediately so the REPEATABLE
	// READ tx commits markSent and closes before client.Do waits for the hub's
	// response.
	startWriter <- pw
	started = true

	var finishOnce sync.Once
	finish := func() error {
		var bodyErr error
		finishOnce.Do(func() {
			_ = pr.CloseWithError(io.ErrClosedPipe)
			<-done
			bodyErr = atomicErr
		})
		return bodyErr
	}
	defer func() { _ = finish() }()

	res, sendErr := a.doPushRequest(ctx, channel, b, req, finish)
	if sendErr != nil {
		a.recordPushFailure(channel, b, res, sendErr)
		return false, false, sendErr
	}
	sent, err = a.ackPushedBatch(ctx, channel, b, p.counts.Rows)
	return false, sent, err
}

func (a *Agent) ackEmptyBatch(ctx context.Context, channel string, b *outbox.Batch) error {
	if err := a.push.outbox.Ack(ctx, b.ID); err != nil {
		return fmt.Errorf("agent: push %s: ack empty batch %s: %w", channel, b.ID, err)
	}
	a.countBatchResult(channel, pushResultEmpty)
	a.logger.Debug("empty batch acked",
		logging.KeyNodeID, a.nodeID,
		logging.KeyPeer, hubPeer,
		logging.KeyBatchID, b.ID.String(),
		logging.KeyChannel, channel,
	)
	return nil
}

func (a *Agent) recordPushFailure(channel string, b *outbox.Batch, res pushResult, sendErr error) {
	a.countBatchResult(channel, res)
	a.logger.Warn("push failed",
		logging.KeyNodeID, a.nodeID,
		logging.KeyPeer, hubPeer,
		logging.KeyBatchID, b.ID.String(),
		logging.KeyChannel, channel,
		"result", string(res),
		"error", sendErr,
	)
}

func (a *Agent) ackPushedBatch(ctx context.Context, channel string, b *outbox.Batch, rows int) (bool, error) {
	if err := a.push.outbox.Ack(ctx, b.ID); err != nil {
		a.countBatchResult(channel, pushResultRetry)
		a.logger.Warn("push ack failed",
			logging.KeyNodeID, a.nodeID,
			logging.KeyPeer, hubPeer,
			logging.KeyBatchID, b.ID.String(),
			logging.KeyChannel, channel,
			"error", err,
		)
		return false, fmt.Errorf("agent: push %s: ack batch %s: %w", channel, b.ID, err)
	}
	a.countBatchResult(channel, pushResultAcked)
	a.push.rows.WithLabelValues(channel).Add(float64(rows))
	a.addSentRows(int64(rows))
	a.logger.Info("batch pushed",
		logging.KeyNodeID, a.nodeID,
		logging.KeyPeer, hubPeer,
		logging.KeyBatchID, b.ID.String(),
		logging.KeyChannel, channel,
		"rows", rows,
	)
	return true, nil
}

func (a *Agent) countBatchResult(channel string, res pushResult) {
	if a.push.batches != nil {
		a.push.batches.WithLabelValues(channel, string(res)).Inc()
	}
	// Spec hubsync_batches_total: only final outcomes. A 200 answer is
	// applied (the agent does not read the hub's applied|duplicate body);
	// held, retry and empty batches are not outcomes.
	if a.push.specBatches != nil {
		switch res {
		case pushResultAcked:
			a.push.specBatches.WithLabelValues(channel, apply.DirectionSent, apply.ResultApplied).Inc()
		case pushResultFailed:
			a.push.specBatches.WithLabelValues(channel, apply.DirectionSent, apply.ResultFailed).Inc()
		}
	}
}

func (a *Agent) newPushRequest(ctx context.Context, channel string, body io.Reader) (*http.Request, error) {
	reqURL := a.baseURL + "/v1/push?channel=" + url.QueryEscape(channel)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, reqURL, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("X-Node-Id", a.nodeID)
	req.Header.Set("Content-Type", "application/x-ndjson")
	req.Header.Set("Content-Encoding", string(a.push.compression))
	req.Header.Set("User-Agent", "hubsync/"+a.version)
	return req, nil
}

func (a *Agent) doPushRequest(ctx context.Context, channel string, b *outbox.Batch, req *http.Request, finish func() error) (pushResult, error) {
	resp, err := a.client.Do(req)
	if err != nil {
		a.recordHubFailure(err)
		_ = finish()
		return pushResultRetry, fmt.Errorf("agent: push %s: post: %w", channel, err)
	}
	if resp.StatusCode == http.StatusOK {
		_ = resp.Body.Close()
		if werr := finish(); werr != nil {
			return pushResultRetry, fmt.Errorf("agent: push %s: stream batch %s: %w", channel, b.ID, werr)
		}
		return pushResultAcked, nil
	}
	perr := wire.DecodeError(resp)
	_ = resp.Body.Close()
	_ = finish()
	if perr == nil {
		perr = wire.Errorf(wire.ErrUnavailable, 0, "unexpected status %d", resp.StatusCode)
	}
	a.recordHubFailure(perr)
	return a.handlePushError(ctx, channel, b, perr)
}

func (a *Agent) sendBatch(ctx context.Context, channel string, b *outbox.Batch, rows int) (pushResult, error) {
	schemaVersion, _, err := a.metaVersions(ctx)
	if err != nil {
		return pushResultRetry, fmt.Errorf("agent: push %s: read meta: %w", channel, err)
	}

	pr, pw := io.Pipe()
	written := make(chan error, 1)
	go func() {
		werr := a.writeBatchBody(ctx, pw, channel, b, rows, b.TxnCount, schemaVersion, func(rw wire.RowWriter) (int, error) {
			return a.push.outbox.Stream(ctx, b, rw)
		})
		if werr != nil {
			_ = pw.CloseWithError(werr)
		} else {
			_ = pw.Close()
		}
		written <- werr
	}()

	var finishOnce sync.Once
	finish := func() error {
		var bodyErr error
		finishOnce.Do(func() {
			_ = pr.CloseWithError(io.ErrClosedPipe)
			bodyErr = <-written
		})
		return bodyErr
	}
	defer func() { _ = finish() }()

	req, err := a.newPushRequest(ctx, channel, pr)
	if err != nil {
		_ = finish()
		return pushResultRetry, fmt.Errorf("agent: push %s: build request: %w", channel, err)
	}
	return a.doPushRequest(ctx, channel, b, req, finish)
}

func (a *Agent) writeBatchBody(ctx context.Context, w io.Writer, channel string, b *outbox.Batch, rows, txns int, schemaVersion int64, stream func(wire.RowWriter) (int, error)) error {
	cw, err := wire.NewCompressWriter(w, a.push.compression)
	if err != nil {
		return err
	}
	enc := wire.NewEncoder(cw)
	hdr := &wire.Header{
		BatchID:       b.ID,
		Node:          a.nodeID,
		Channel:       channel,
		SchemaVersion: schemaVersion,
		FromNo:        b.FromNo,
		ToNo:          b.ToNo,
		TxnCount:      txns,
		RowCount:      rows,
		Epoch:         b.Epoch,
	}
	if err := enc.WriteHeader(hdr); err != nil {
		return err
	}
	// Push the header onto the wire before streaming rows so a mid-body
	// stream failure is always a truncated body, never a request that never
	// started (D-018).
	if err := enc.Flush(); err != nil {
		return err
	}
	if f, ok := cw.(interface{ Flush() error }); ok {
		if err := f.Flush(); err != nil {
			return err
		}
	}
	n, err := stream(enc)
	if err != nil {
		return fmt.Errorf("agent: stream batch %s: %w", b.ID, err)
	}
	if n != rows {
		return fmt.Errorf("agent: stream batch %s wrote %d rows, header row_count %d", b.ID, n, rows)
	}
	if err := enc.Flush(); err != nil {
		return err
	}
	if err := cw.Close(); err != nil {
		return err
	}
	return nil
}

func (a *Agent) handlePushError(ctx context.Context, channel string, b *outbox.Batch, perr error) (pushResult, error) {
	switch {
	case errors.Is(perr, wire.ErrBadBatch),
		errors.Is(perr, wire.ErrApplyFailed),
		errors.Is(perr, wire.ErrTooLarge):
		if ferr := a.push.outbox.Fail(ctx, b.ID, perr); ferr != nil {
			if errors.Is(ferr, outbox.ErrBatchBlocked) {
				return pushResultFailed, fmt.Errorf("agent: push %s: batch %s: %w (cause: %w)", channel, b.ID, ferr, perr)
			}
			return pushResultFailed, fmt.Errorf("agent: push %s: fail batch %s: %w", channel, b.ID, ferr)
		}
		return pushResultFailed, fmt.Errorf("agent: push %s: batch %s: %w", channel, b.ID, perr)
	case errors.Is(perr, wire.ErrSchemaMismatch), errors.Is(perr, wire.ErrReloadRequired):
		return pushResultHeld, fmt.Errorf("agent: push %s: batch %s: %w", channel, b.ID, perr)
	case errors.Is(perr, wire.ErrChannelBusy):
		return pushResultRetry, fmt.Errorf("agent: push %s: batch %s: %w", channel, b.ID, perr)
	default:
		return pushResultRetry, fmt.Errorf("agent: push %s: batch %s: %w", channel, b.ID, perr)
	}
}

// PushCycle reads enabled channels in priority order and runs PushChannel for
// up to MaxParallelChannels at once. Channel errors are joined for logging and
// do not cancel other channels. Run uses persistent per-channel workers
// instead; PushCycle remains a synchronous single pass for unit tests and
// tools.
func (a *Agent) PushCycle(ctx context.Context) error {
	if a.push.outbox == nil || a.push.channels == nil {
		return nil
	}
	channels, err := a.push.channels.ListChannels(ctx)
	if err != nil {
		return fmt.Errorf("agent: list channels: %w", err)
	}
	if len(channels) == 0 {
		return nil
	}
	maxParallel := a.push.maxParallel
	if maxParallel < 1 {
		maxParallel = 1
	}
	sem := make(chan struct{}, maxParallel)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var errs []error

outer:
	for _, channel := range channels {
		if ctx.Err() != nil {
			break
		}
		if !a.channelReady(channel) {
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break outer
		}
		if ctx.Err() != nil {
			<-sem
			break outer
		}
		wg.Add(1)
		go func(ch string) {
			defer wg.Done()
			defer func() { <-sem }()
			_, err := a.PushChannel(ctx, ch)
			if err != nil {
				if ctx.Err() == nil {
					a.recordChannelError(ch, err)
				}
				mu.Lock()
				errs = append(errs, fmt.Errorf("channel %s: %w", ch, err))
				mu.Unlock()
				return
			}
			a.resetChannelBackoff(ch)
		}(channel)
	}
	wg.Wait()
	return errors.Join(errs...)
}

// channelWorker is a persistent worker for one channel.
type channelWorker struct {
	priority int
	cancel   context.CancelFunc
	done     chan struct{}
}

// syncWorkers lists enabled channels and makes the set of persistent channel
// workers match it. Removed or disabled channels have their worker stopped;
// new channels get a worker. Must be called only from Run's goroutine.
func (a *Agent) syncWorkers(ctx context.Context) {
	if a.push.outbox == nil {
		return
	}
	channels, err := a.push.channels.ListChannels(ctx)
	if err != nil {
		a.logger.Warn("list channels failed",
			logging.KeyNodeID, a.nodeID,
			logging.KeyPeer, hubPeer,
			"error", err,
		)
		return
	}
	desired := make(map[string]int, len(channels))
	for i, ch := range channels {
		// ListChannels returns channels in priority order, so the position is
		// the priority rank used by the gate.
		desired[ch] = i
	}

	a.workersMu.Lock()
	defer a.workersMu.Unlock()
	if a.workers == nil {
		a.workers = make(map[string]*channelWorker)
	}

	var stopping []*channelWorker
	for ch, w := range a.workers {
		prio, ok := desired[ch]
		if ok && prio == w.priority {
			continue
		}
		delete(a.workers, ch)
		w.cancel()
		stopping = append(stopping, w)
	}
	for _, w := range stopping {
		<-w.done
	}

	for ch, prio := range desired {
		if _, ok := a.workers[ch]; ok {
			continue
		}
		wctx, cancel := context.WithCancel(ctx)
		w := &channelWorker{
			priority: prio,
			cancel:   cancel,
			done:     make(chan struct{}),
		}
		a.workers[ch] = w
		go func(ch string, prio int, wctx context.Context, done chan struct{}) {
			defer close(done)
			a.channelWorker(wctx, ch, prio)
		}(ch, prio, wctx, w.done)
	}
}

// stopWorkers cancels every persistent channel worker and waits for them to
// exit.
func (a *Agent) stopWorkers() {
	a.workersMu.Lock()
	defer a.workersMu.Unlock()
	for _, w := range a.workers {
		w.cancel()
	}
	for _, w := range a.workers {
		<-w.done
	}
	a.workers = nil
}

// channelWorker runs one channel forever until ctx ends. It holds a gate slot
// for exactly one batch, so a slow POST on this channel never blocks another
// channel's worker.
func (a *Agent) channelWorker(ctx context.Context, channel string, priority int) {
	for {
		if ctx.Err() != nil {
			return
		}
		if wait := a.channelWait(channel); wait > 0 {
			if err := a.sleeper.Sleep(ctx, wait); err != nil {
				return
			}
			continue
		}
		if err := a.push.gate.acquire(ctx, priority); err != nil {
			return
		}
		pushed, err := func() (bool, error) {
			defer a.push.gate.release()
			return a.pushOne(ctx, channel)
		}()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			a.recordChannelError(channel, err)
			a.logger.Warn("channel push failed",
				logging.KeyNodeID, a.nodeID,
				logging.KeyPeer, hubPeer,
				logging.KeyChannel, channel,
				"error", err,
			)
			continue
		}
		if pushed {
			a.resetChannelBackoff(channel)
		}

		pulledMore := false
		// After a push attempt (or when there is nothing to push), pull one
		// batch unless this channel is blocked after a poison batch (D-023).
		// Holding the gate for one batch lets higher-priority channels (and
		// promoted waiters) run between batches of a large pull backlog.
		if a.pull != nil && a.pull.applier != nil && !a.pullBlocked(channel) {
			if err := a.push.gate.acquire(ctx, priority); err != nil {
				return
			}
			var err error
			_, pulledMore, err = func() (int, bool, error) {
				defer a.push.gate.release()
				return a.pullOne(ctx, channel)
			}()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				a.recordChannelError(channel, err)
				a.logger.Warn("channel pull failed",
					logging.KeyNodeID, a.nodeID,
					logging.KeyPeer, hubPeer,
					logging.KeyChannel, channel,
					"error", err,
				)
				continue
			}
			a.resetChannelBackoff(channel)
		}
		if pushed || pulledMore {
			continue
		}
		if err := a.sleeper.Sleep(ctx, a.pollInterval); err != nil {
			return
		}
	}
}

func (a *Agent) channelStateLocked(channel string) *channelBackoff {
	if a.push.backoff == nil {
		a.push.backoff = make(map[string]*channelBackoff)
	}
	st := a.push.backoff[channel]
	if st == nil {
		st = &channelBackoff{backoff: NewBackoff(backoffMin, backoffMax, a.push.rand)}
		a.push.backoff[channel] = st
	}
	return st
}

func (a *Agent) channelReady(channel string) bool {
	return a.channelWait(channel) <= 0
}

func (a *Agent) channelWait(channel string) time.Duration {
	a.push.mu.Lock()
	defer a.push.mu.Unlock()
	st := a.push.backoff[channel]
	if st == nil || !st.hasUntil {
		return 0
	}
	wait := st.until.Sub(a.clock.Now())
	if wait <= 0 {
		return 0
	}
	return wait
}

func (a *Agent) recordChannelError(channel string, err error) {
	a.push.mu.Lock()
	defer a.push.mu.Unlock()
	st := a.channelStateLocked(channel)
	var wait time.Duration
	var we *wire.Error
	if errors.As(err, &we) && we.RetryAfter > 0 {
		wait = a.jitterRetryAfter(we.RetryAfter)
	} else {
		wait = st.backoff.Next()
	}
	st.until = a.clock.Now().Add(wait)
	st.hasUntil = true
}

func (a *Agent) resetChannelBackoff(channel string) {
	a.push.mu.Lock()
	defer a.push.mu.Unlock()
	st := a.push.backoff[channel]
	if st != nil {
		st.backoff.Reset()
		st.until = time.Time{}
		st.hasUntil = false
	}
}
