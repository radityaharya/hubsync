package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/logging"
	"hubsync/internal/wire"
)

// BatchApplier is the part of *apply.Applier the pull loop needs.
type BatchApplier interface {
	Apply(ctx context.Context, peer string, dec *wire.Decoder) (apply.Result, error)
}

const (
	pullBlockedWait      = 5 * time.Minute
	pullBlockedJitterMax = 30 * time.Second
	maxPullErrorRunes    = 500
)

type pullState struct {
	applier BatchApplier
	batches *prometheus.CounterVec
	spec    *prometheus.CounterVec // spec hubsync_batches_total

	mu           sync.Mutex
	blockedUntil map[string]time.Time
}

func buildPullState(o Options, log *slog.Logger, clk clock.Clock, reg *prometheus.Registry) (*pullState, error) {
	var ap BatchApplier
	switch {
	case o.Applier != nil:
		ap = o.Applier
	case o.Pool != nil:
		built, err := apply.New(apply.Options{Pool: o.Pool, Logger: log, Clock: clk, Registry: reg})
		if err != nil {
			return nil, fmt.Errorf("agent: applier: %w", err)
		}
		ap = built
	}
	batches := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_pull_batches_total",
		Help: "Deprecated: use hubsync_batches_total{direction=\"received\"}. Pulled batches handled by the agent, by channel and result.",
	}, []string{"channel", "result"})
	batches, err := registerCounterVec(reg, batches)
	if err != nil {
		return nil, err
	}
	spec, err := apply.RegisterBatchesTotal(reg)
	if err != nil {
		return nil, fmt.Errorf("agent: %w", err)
	}
	return &pullState{
		applier:      ap,
		batches:      batches,
		spec:         spec,
		blockedUntil: make(map[string]time.Time),
	}, nil
}

func (a *Agent) countPullResult(channel, result string) {
	if a.pull != nil && a.pull.batches != nil {
		a.pull.batches.WithLabelValues(channel, result).Inc()
	}
	// Spec hubsync_batches_total: final outcomes of batches received from the
	// hub. blocked is the same failed apply, so it counts once as failed.
	if a.pull != nil && a.pull.spec != nil {
		switch result {
		case "applied", "duplicate":
			a.pull.spec.WithLabelValues(channel, apply.DirectionReceived, result).Inc()
		case "failed", "blocked":
			a.pull.spec.WithLabelValues(channel, apply.DirectionReceived, apply.ResultFailed).Inc()
		}
	}
}

type pullAckRequest struct {
	BatchID string `json:"batch_id"`
	Result  string `json:"result"`
	Error   string `json:"error,omitempty"`
}

// PullChannel pulls and applies batches for one channel until the hub answers
// 204. It returns the number of batches applied and acknowledged.
func (a *Agent) PullChannel(ctx context.Context, channel string) (applied int, err error) {
	if a.pull == nil || a.pull.applier == nil {
		return 0, nil
	}
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return applied, fmt.Errorf("agent: pull %s: %w", channel, ctxErr)
		}
		if a.pullBlocked(channel) {
			return applied, nil
		}
		n, more, err := a.pullOne(ctx, channel)
		applied += n
		if err != nil {
			return applied, err
		}
		if !more {
			return applied, nil
		}
	}
}

// pullOne performs one GET /v1/pull. more reports whether another pull request
// should follow (a 200 batch was processed).
func (a *Agent) pullOne(ctx context.Context, channel string) (applied int, more bool, err error) {
	reqURL := a.baseURL + "/v1/pull?channel=" + url.QueryEscape(channel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return 0, false, fmt.Errorf("agent: pull %s: build request: %w", channel, err)
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("X-Node-Id", a.nodeID)
	req.Header.Set("Accept-Encoding", a.loadCompression())
	req.Header.Set("User-Agent", "hubsync/"+a.version)
	req.Header.Set(wire.HeaderFeatures, wire.FeatureEpoch)

	resp, err := a.client.Do(req)
	if err != nil {
		a.recordHubFailure(err)
		a.countPullResult(channel, "error")
		return 0, false, fmt.Errorf("agent: pull %s: get: %w", channel, err)
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusNoContent:
		return 0, false, nil
	case http.StatusOK:
	default:
		perr := wire.DecodeError(resp)
		if perr == nil {
			perr = wire.Errorf(wire.ErrUnavailable, 0, "unexpected status %d", resp.StatusCode)
		}
		a.recordHubFailure(perr)
		a.countPullResult(channel, "error")
		return 0, false, fmt.Errorf("agent: pull %s: %w", channel, perr)
	}

	enc, err := wire.ParseEncoding(resp.Header.Get("Content-Encoding"))
	if err != nil {
		a.countPullResult(channel, "error")
		return 0, false, fmt.Errorf("agent: pull %s: content-encoding: %w", channel, err)
	}
	dr, err := wire.NewDecompressReader(resp.Body, enc)
	if err != nil {
		a.countPullResult(channel, "error")
		return 0, false, fmt.Errorf("agent: pull %s: decompress: %w", channel, err)
	}
	defer func() { _ = dr.Close() }()

	dec := wire.NewDecoder(dr)
	hdr, err := dec.Header()
	if err != nil {
		a.countPullResult(channel, "error")
		return 0, false, fmt.Errorf("agent: pull %s: header: %w", channel, err)
	}

	res, err := a.pull.applier.Apply(ctx, hubPeer, dec)
	if err != nil {
		if shouldSendFailedAck(ctx, err) {
			return a.pullApplyFailed(ctx, channel, hdr.BatchID, err)
		}
		a.countPullResult(channel, "error")
		return 0, false, fmt.Errorf("agent: pull %s: apply batch %s: %w", channel, hdr.BatchID, err)
	}
	var result string
	switch res {
	case apply.Applied:
		result = "applied"
		a.addReceivedRows(int64(hdr.RowCount))
	case apply.Duplicate:
		result = "duplicate"
	default:
		a.countPullResult(channel, "error")
		return 0, false, fmt.Errorf("agent: pull %s: batch %s: unknown apply result %q", channel, hdr.BatchID, res)
	}

	ackResult, err := a.sendAck(ctx, channel, hdr.BatchID, result, "")
	if err != nil {
		a.countPullResult(channel, "error")
		return 0, false, err
	}
	if ackResult != "ok" {
		a.countPullResult(channel, "error")
		return 0, false, fmt.Errorf("agent: pull %s: ack %s: unexpected result %q", channel, hdr.BatchID, ackResult)
	}
	a.countPullResult(channel, result)
	a.logger.Debug("batch pulled",
		logging.KeyNodeID, a.nodeID,
		logging.KeyPeer, hubPeer,
		logging.KeyBatchID, hdr.BatchID.String(),
		logging.KeyChannel, channel,
		"result", result,
	)
	return 1, true, nil
}

// shouldSendFailedAck reports whether an applier error must be reported to
// the hub with a failed ack. Only apply_failed-class errors and position
// mismatches do (the latter would otherwise leave the hub batch "sent" and be
// re-streamed forever); schema mismatch, other bad batches, transient and
// cancellation errors stay as they were (hold/backoff, no ack).
func shouldSendFailedAck(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return errors.Is(err, wire.ErrApplyFailed) || errors.Is(err, apply.ErrPositionMismatch)
}

func (a *Agent) pullApplyFailed(ctx context.Context, channel string, batchID uuid.UUID, applyErr error) (int, bool, error) {
	msg := sanitizePullError(applyErr.Error())
	ackResult, ackErr := a.sendAck(ctx, channel, batchID, "failed", msg)
	if ackErr != nil {
		a.countPullResult(channel, "error")
		return 0, false, fmt.Errorf("agent: pull %s: failed ack %s: %w", channel, batchID, ackErr)
	}
	switch ackResult {
	case "failed":
		a.countPullResult(channel, "failed")
		return 0, false, fmt.Errorf("agent: pull %s: batch %s: apply failed: %w", channel, batchID, applyErr)
	case "blocked":
		a.countPullResult(channel, "blocked")
		wait := a.blockPullChannel(channel)
		a.logger.Error("channel blocked",
			logging.KeyNodeID, a.nodeID,
			logging.KeyPeer, hubPeer,
			logging.KeyBatchID, batchID.String(),
			logging.KeyChannel, channel,
			"wait", wait,
		)
		return 0, false, fmt.Errorf("agent: pull %s: batch %s blocked: %w", channel, batchID, applyErr)
	case "ok":
		// The hub already acked this batch (for example an operator skipped
		// it); do not fail, let the loop pull the next batch.
		a.countPullResult(channel, "ok")
		return 0, true, nil
	default:
		a.countPullResult(channel, "error")
		return 0, false, fmt.Errorf("agent: pull %s: failed ack %s: unknown result %q", channel, batchID, ackResult)
	}
}

// sanitizePullError strips control characters and truncates to 500 runes.
func sanitizePullError(msg string) string {
	var b strings.Builder
	b.Grow(len(msg))
	for _, r := range msg {
		if unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
	}
	out := b.String()
	if utf8.RuneCountInString(out) > maxPullErrorRunes {
		out = string([]rune(out)[:maxPullErrorRunes])
	}
	return out
}

func (a *Agent) pullBlocked(channel string) bool {
	if a.pull == nil {
		return false
	}
	a.pull.mu.Lock()
	defer a.pull.mu.Unlock()
	until, ok := a.pull.blockedUntil[channel]
	if !ok {
		return false
	}
	if !a.clock.Now().Before(until) {
		delete(a.pull.blockedUntil, channel)
		return false
	}
	return true
}

func (a *Agent) blockPullChannel(channel string) time.Duration {
	wait := pullBlockedWait
	if a.push != nil && a.push.rand != nil && pullBlockedJitterMax > 0 {
		wait += time.Duration(a.push.rand.Int64N(int64(pullBlockedJitterMax) + 1))
	}
	a.pull.mu.Lock()
	if a.pull.blockedUntil == nil {
		a.pull.blockedUntil = make(map[string]time.Time)
	}
	a.pull.blockedUntil[channel] = a.clock.Now().Add(wait)
	a.pull.mu.Unlock()
	return wait
}

func (a *Agent) sendAck(ctx context.Context, channel string, batchID uuid.UUID, result, errText string) (string, error) {
	payload, err := json.Marshal(pullAckRequest{BatchID: batchID.String(), Result: result, Error: errText})
	if err != nil {
		return "", fmt.Errorf("agent: pull %s: encode ack %s: %w", channel, batchID, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+"/v1/ack", bytes.NewReader(payload))
	if err != nil {
		return "", fmt.Errorf("agent: pull %s: build ack request: %w", channel, err)
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("X-Node-Id", a.nodeID)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "hubsync/"+a.version)

	resp, err := a.client.Do(req)
	if err != nil {
		a.recordHubFailure(err)
		return "", fmt.Errorf("agent: pull %s: ack %s: post: %w", channel, batchID, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		perr := wire.DecodeError(resp)
		if perr == nil {
			perr = wire.Errorf(wire.ErrUnavailable, 0, "unexpected status %d", resp.StatusCode)
		}
		a.recordHubFailure(perr)
		return "", fmt.Errorf("agent: pull %s: ack %s: %w", channel, batchID, perr)
	}
	var out struct {
		Result string `json:"result"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<10)).Decode(&out); err != nil {
		return "", fmt.Errorf("agent: pull %s: decode ack %s response: %w", channel, batchID, err)
	}
	if out.Result == "" {
		return "", fmt.Errorf("agent: pull %s: ack %s: empty result", channel, batchID)
	}
	return out.Result, nil
}
