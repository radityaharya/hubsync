package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"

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

type pullState struct {
	applier BatchApplier
	batches *prometheus.CounterVec
}

func buildPullState(o Options, log *slog.Logger, clk clock.Clock, reg *prometheus.Registry) (*pullState, error) {
	var ap BatchApplier
	switch {
	case o.Applier != nil:
		ap = o.Applier
	case o.Pool != nil:
		built, err := apply.New(apply.Options{Pool: o.Pool, Logger: log, Clock: clk})
		if err != nil {
			return nil, fmt.Errorf("agent: applier: %w", err)
		}
		ap = built
	}
	batches := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_pull_batches_total",
		Help: "Pulled batches handled by the agent, by channel and result.",
	}, []string{"channel", "result"})
	batches, err := registerCounterVec(reg, batches)
	if err != nil {
		return nil, err
	}
	return &pullState{applier: ap, batches: batches}, nil
}

func (a *Agent) countPullResult(channel, result string) {
	if a.pull != nil && a.pull.batches != nil {
		a.pull.batches.WithLabelValues(channel, result).Inc()
	}
}

type pullAckRequest struct {
	BatchID string `json:"batch_id"`
	Result  string `json:"result"`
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
	req.Header.Set("Accept-Encoding", "zstd, gzip")
	req.Header.Set("User-Agent", "hubsync/"+a.version)

	resp, err := a.client.Do(req)
	if err != nil {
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
		a.countPullResult(channel, "error")
		return 0, false, fmt.Errorf("agent: pull %s: apply batch %s: %w", channel, hdr.BatchID, err)
	}
	var result string
	switch res {
	case apply.Applied:
		result = "applied"
	case apply.Duplicate:
		result = "duplicate"
	default:
		a.countPullResult(channel, "error")
		return 0, false, fmt.Errorf("agent: pull %s: batch %s: unknown apply result %q", channel, hdr.BatchID, res)
	}

	if err := a.sendAck(ctx, channel, hdr.BatchID, result); err != nil {
		a.countPullResult(channel, "error")
		return 0, false, err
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

func (a *Agent) sendAck(ctx context.Context, channel string, batchID uuid.UUID, result string) error {
	payload, err := json.Marshal(pullAckRequest{BatchID: batchID.String(), Result: result})
	if err != nil {
		return fmt.Errorf("agent: pull %s: encode ack %s: %w", channel, batchID, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+"/v1/ack", bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("agent: pull %s: build ack request: %w", channel, err)
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("X-Node-Id", a.nodeID)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "hubsync/"+a.version)

	resp, err := a.client.Do(req)
	if err != nil {
		return fmt.Errorf("agent: pull %s: ack %s: post: %w", channel, batchID, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		perr := wire.DecodeError(resp)
		if perr == nil {
			perr = wire.Errorf(wire.ErrUnavailable, 0, "unexpected status %d", resp.StatusCode)
		}
		return fmt.Errorf("agent: pull %s: ack %s: %w", channel, batchID, perr)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}
