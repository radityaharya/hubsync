package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/db"
	"hubsync/internal/load"
	"hubsync/internal/logging"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var (
	loadTxSetupSQL          = sqlfs.Must("load_tx_setup.sql")
	loadDeferConstraintsSQL = sqlfs.Must("load_defer_constraints.sql")
	loadAgentNodeStatusSQL  = sqlfs.Must("load_node_set_status.sql")
)

const (
	maxLoadBeginResponse = 4 << 20
)

func needsLoad(resp *wire.HelloResponse) bool {
	if resp == nil {
		return false
	}
	if resp.NodeStatus == "needs_load" || resp.NodeStatus == "loading" {
		return true
	}
	for _, d := range resp.Directives {
		if d == "reload_required" {
			return true
		}
	}
	return false
}

func (a *Agent) loadRetryWait(err error) time.Duration {
	var we *wire.Error
	if errors.As(err, &we) && we.RetryAfter > 0 {
		return we.RetryAfter
	}
	if a.pollInterval > 0 {
		return a.pollInterval
	}
	return defaultPollInterval
}

type loadMetrics struct {
	rows   *prometheus.CounterVec
	second prometheus.Histogram
}

func newLoadMetrics(reg *prometheus.Registry) (*loadMetrics, error) {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	rowsVec := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_load_rows_total",
		Help: "Rows copied into a spoke during a snapshot load, by table.",
	}, []string{"table"})
	if err := reg.Register(rowsVec); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
			if !ok {
				return nil, fmt.Errorf("agent: register load rows metric: %w", err)
			}
			rowsVec = existing
		} else {
			return nil, fmt.Errorf("agent: register load rows metric: %w", err)
		}
	}
	seconds := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "hubsync_load_seconds",
		Help:    "Time spent executing one snapshot load on a spoke.",
		Buckets: prometheus.DefBuckets,
	})
	if err := reg.Register(seconds); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(prometheus.Histogram)
			if !ok {
				return nil, fmt.Errorf("agent: register load seconds metric: %w", err)
			}
			seconds = existing
		} else {
			return nil, fmt.Errorf("agent: register load seconds metric: %w", err)
		}
	}
	return &loadMetrics{rows: rowsVec, second: seconds}, nil
}

// Load runs the spoke side of the snapshot load (spec section 9): ask the hub
// for a load snapshot, then in ONE local transaction truncate the hub-owned
// tables, COPY each table streamed from the hub, commit, tell the hub the load
// is finished and mark the local node active. Workers must be stopped.
func (a *Agent) Load(ctx context.Context) error {
	a.stopWorkers()
	pool, ok := a.meta.(*pgxpool.Pool)
	if !ok || pool == nil {
		return errors.New("agent: load: no database configured")
	}
	start := a.clock.Now()
	metrics, err := newLoadMetrics(a.registry)
	if err != nil {
		return err
	}
	defer func() {
		metrics.second.Observe(a.clock.Now().Sub(start).Seconds())
	}()

	begin, err := a.loadBegin(ctx)
	if err != nil {
		return err
	}
	if begin.LoadID == "" || begin.Snapshot == "" {
		return errors.New("agent: load: hub returned empty load_id or snapshot")
	}

	truncateParts := make([]string, 0, len(begin.Tables))
	for _, t := range begin.Tables {
		q, err := load.QuoteTable(t.Table)
		if err != nil {
			return fmt.Errorf("agent: load: %w", err)
		}
		truncateParts = append(truncateParts, q)
	}

	err = db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, loadTxSetupSQL); err != nil {
			return fmt.Errorf("agent: load: set applying: %w", err)
		}
		if _, err := tx.Exec(ctx, loadDeferConstraintsSQL); err != nil {
			return fmt.Errorf("agent: load: defer constraints: %w", err)
		}
		if len(truncateParts) > 0 {
			if _, err := tx.Exec(ctx, "TRUNCATE TABLE "+strings.Join(truncateParts, ", ")); err != nil {
				return fmt.Errorf("agent: load: truncate: %w", err)
			}
		}
		for _, t := range begin.Tables {
			if err := a.loadCopyTable(ctx, tx, begin.LoadID, begin.Snapshot, t.Table, metrics.rows); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	if err := a.loadFinish(ctx, begin.LoadID); err != nil {
		return err
	}
	if _, err := pool.Exec(ctx, loadAgentNodeStatusSQL, a.nodeID, "active"); err != nil {
		return fmt.Errorf("agent: load: set local node active: %w", err)
	}
	a.logger.Info("load complete",
		logging.KeyNodeID, a.nodeID,
		"load_id", begin.LoadID,
		"tables", len(begin.Tables),
	)
	return nil
}

func (a *Agent) loadBegin(ctx context.Context) (*wire.LoadBeginResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+"/v1/load/begin", nil)
	if err != nil {
		return nil, fmt.Errorf("agent: load begin: %w", err)
	}
	a.setLoadHeaders(req)
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("agent: load begin: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return nil, fmt.Errorf("agent: load begin: %w", wire.DecodeError(resp))
	}
	out, err := wire.DecodeLoadBeginResponse(io.LimitReader(resp.Body, maxLoadBeginResponse))
	if err != nil {
		return nil, fmt.Errorf("agent: load begin: %w", err)
	}
	return out, nil
}

func (a *Agent) loadFinish(ctx context.Context, loadID string) error {
	payload, err := json.Marshal(wire.LoadFinishRequest{LoadID: loadID})
	if err != nil {
		return fmt.Errorf("agent: load finish: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+"/v1/load/finish", bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("agent: load finish: %w", err)
	}
	a.setLoadHeaders(req)
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return fmt.Errorf("agent: load finish: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("agent: load finish: %w", wire.DecodeError(resp))
	}
	return nil
}

func (a *Agent) setLoadHeaders(req *http.Request) {
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("X-Node-Id", a.nodeID)
	req.Header.Set("User-Agent", "hubsync/"+a.version)
}

func (a *Agent) loadCompression() string {
	if a.push != nil && a.push.compression != "" {
		return string(a.push.compression)
	}
	return defaultCompression
}

func (a *Agent) loadCopyTable(ctx context.Context, tx pgx.Tx, loadID, snapshot, table string, rows *prometheus.CounterVec) error {
	reqURL := a.baseURL + "/v1/load/" + url.PathEscape(table) + "?snapshot=" + url.QueryEscape(snapshot)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return fmt.Errorf("agent: load %s: build request: %w", table, err)
	}
	a.setLoadHeaders(req)
	req.Header.Set("X-Load-Id", loadID)
	req.Header.Set("Accept-Encoding", a.loadCompression())

	resp, err := a.client.Do(req)
	if err != nil {
		return fmt.Errorf("agent: load %s: %w", table, err)
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		perr := wire.DecodeError(resp)
		_ = resp.Body.Close()
		if perr == nil {
			perr = wire.Errorf(wire.ErrUnavailable, 0, "unexpected status %d", resp.StatusCode)
		}
		return fmt.Errorf("agent: load %s: %w", table, perr)
	}
	cols, err := parseLoadColumns(resp.Header.Get("X-Columns"))
	if err != nil {
		_ = resp.Body.Close()
		return fmt.Errorf("agent: load %s: %w", table, err)
	}
	enc, err := wire.ParseEncoding(resp.Header.Get("Content-Encoding"))
	if err != nil {
		_ = resp.Body.Close()
		return fmt.Errorf("agent: load %s: %w", table, err)
	}
	dr, err := wire.NewDecompressReader(resp.Body, enc)
	if err != nil {
		_ = resp.Body.Close()
		return fmt.Errorf("agent: load %s: %w", table, err)
	}
	defer func() {
		_ = dr.Close()
		_ = resp.Body.Close()
	}()

	copySQL, err := buildAgentCopySQL(table, cols)
	if err != nil {
		return fmt.Errorf("agent: load %s: %w", table, err)
	}
	tag, err := tx.Conn().PgConn().CopyFrom(ctx, dr, copySQL)
	if err != nil {
		return fmt.Errorf("agent: load %s: copy: %w", table, err)
	}
	if rows != nil {
		rows.WithLabelValues(table).Add(float64(tag.RowsAffected()))
	}
	return nil
}

func parseLoadColumns(header string) ([]string, error) {
	if strings.TrimSpace(header) == "" {
		return nil, errors.New("missing X-Columns header")
	}
	parts := strings.Split(header, ",")
	cols := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			return nil, errors.New("empty column in X-Columns header")
		}
		cols = append(cols, p)
	}
	return cols, nil
}

func buildAgentCopySQL(table string, cols []string) (string, error) {
	q, err := load.QuoteTable(table)
	if err != nil {
		return "", err
	}
	quoted := make([]string, len(cols))
	for i, c := range cols {
		quoted[i] = load.QuoteColumn(c)
	}
	return "COPY " + q + " (" + strings.Join(quoted, ", ") + ") FROM STDIN (FORMAT csv)", nil
}
