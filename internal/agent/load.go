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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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
	loadLocalGroupSQL       = sqlfs.Must("load_local_group.sql")
	loadLockTablesSQL       = sqlfs.Must("load_lock_tables.sql")
	loadLockTimeoutSQL      = sqlfs.Must("load_lock_timeout.sql")
	loadLockTimeoutResetSQL = sqlfs.Must("load_lock_timeout_reset.sql")
	loadDrainChannelsSQL    = sqlfs.Must("load_drain_channels.sql")
	loadDrainCutoffSQL      = sqlfs.Must("load_drain_cutoff.sql")
	loadDrainCursorSQL      = sqlfs.Must("load_drain_cursor.sql")
)

const (
	maxLoadBeginResponse = 4 << 20
	loadTrailerRows      = "X-Load-Rows"
	loadTrailerBytes     = "X-Load-Bytes"
	maxLoadDrainReads    = 64
	// maxLoadDrainPasses bounds the unlocked drain loop. Each pass drains the
	// loaded tables' channels to a fixed cutoff; repeating catches writes to
	// loaded tables that committed while the previous pass pushed, without
	// letting a continuously written loaded table keep the load from ever
	// taking its locks. The locked drain then handles only the residual.
	maxLoadDrainPasses = 4

	// directiveSkipOutboxDrain is set in /v1/hello when an operator reload
	// asked to load without draining the local outbox first.
	directiveSkipOutboxDrain = "skip_outbox_drain"
)

type loadOptions struct {
	skipOutboxDrain bool
}

func hasDirective(resp *wire.HelloResponse, name string) bool {
	if resp == nil {
		return false
	}
	for _, d := range resp.Directives {
		if d == name {
			return true
		}
	}
	return false
}

func isLoadLockTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55P03"
}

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
		return a.jitterRetryAfter(we.RetryAfter)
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

// Load runs the spoke side of the snapshot load (spec section 9). It first
// narrows the loaded tables down from the synced config, then drains pending
// local outbox channels to fixed cutoffs without holding table locks (up to
// maxLoadDrainPasses), takes ACCESS EXCLUSIVE locks on the loaded tables in
// one local transaction with a short lock timeout that is reset once the locks
// are held, drains each channel again to a new fixed cutoff while writers on
// the loaded tables are blocked, asks the hub for a snapshot (which now
// includes those pushes), truncates the locked tables and COPYs each table
// streamed from the hub.
//
// Drain cutoffs count only transactions with outbox rows for the loaded tables
// above the local hub cursor. A channel shared with a busy store->hub-only
// table therefore cannot inflate the locked phase with that table's backlog;
// the locked drain only covers loaded-table transactions that committed since
// the last unlocked pass (plus interleaved rows needed to push them and at
// most one batch overshoot), while loaded-table writers are blocked. The
// unlocked loop is a bounded number of passes rather than an unbounded drain:
// aborting the locked phase by a timer would just release locks and retry
// while the same local writes still need to reach the hub.
//
// Holding the locks from before the second drain until commit keeps
// application writers from committing a row between the drain and the
// snapshot; writers blocked on the lock run after commit and capture normally.
// Workers must be stopped.
func (a *Agent) Load(ctx context.Context) error {
	return a.load(ctx, loadOptions{})
}

func (a *Agent) load(ctx context.Context, opts loadOptions) error {
	a.stopWorkers()
	pool, ok := a.meta.(*pgxpool.Pool)
	if !ok || pool == nil {
		return errors.New("agent: load: no database configured")
	}
	if a.push == nil || a.push.outbox == nil {
		return errors.New("agent: load: no outbox configured")
	}
	start := a.clock.Now()
	metrics, err := newLoadMetrics(a.registry)
	if err != nil {
		return err
	}
	defer func() {
		metrics.second.Observe(a.clock.Now().Sub(start).Seconds())
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	if pool.Config().MaxConns < 2 {
		return errors.New("agent: load: database pool needs at least 2 connections to drain the outbox under table locks")
	}

	// Make the local hs_table/hs_route rows match the hub so the lock list is
	// complete; load/begin below verifies the hub did not return any other table.
	if err := a.SyncConfig(ctx); err != nil {
		return fmt.Errorf("agent: load: sync config: %w", err)
	}

	var group string
	if err := pool.QueryRow(ctx, loadLocalGroupSQL, a.nodeID).Scan(&group); err != nil {
		return fmt.Errorf("agent: load: read local node group: %w", err)
	}
	lockTables, err := queryLoadNames(ctx, pool, loadLockTablesSQL, group)
	if err != nil {
		return fmt.Errorf("agent: load: read local load tables: %w", err)
	}

	// First drain without table locks: clears a large backlog without blocking
	// application writers, bounded both by per-channel cutoffs read before each
	// pass and by the pass count.
	if !opts.skipOutboxDrain {
		for range maxLoadDrainPasses {
			sent, err := a.drainLoadChannels(ctx, pool, lockTables)
			if err != nil {
				return err
			}
			if sent == 0 {
				break
			}
		}
	}

	var begin *wire.LoadBeginResponse
	err = db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, loadLockTimeoutSQL); err != nil {
			return fmt.Errorf("agent: load: set lock timeout: %w", err)
		}
		if err := lockLoadTables(ctx, tx, lockTables); err != nil {
			return err
		}
		// Bound only lock acquisition: TRUNCATE, COPY and deferred constraint
		// checks at commit may wait on other tables without a 2s abort.
		if _, err := tx.Exec(ctx, loadLockTimeoutResetSQL); err != nil {
			return fmt.Errorf("agent: load: reset lock timeout: %w", err)
		}
		// Writers to the loaded tables are blocked now. Drain again to a new
		// fixed cutoff on the pool while this transaction holds only the table
		// locks, so hs_txn/hs_outbox/hs_cursor are not locked for the COPY.
		if !opts.skipOutboxDrain {
			if _, err := a.drainLoadChannels(ctx, pool, lockTables); err != nil {
				return err
			}
		}

		begin, err = a.loadBegin(ctx)
		if err != nil {
			return err
		}
		if begin.LoadID == "" || begin.Snapshot == "" {
			return errors.New("agent: load: hub returned empty load_id or snapshot")
		}
		if err := verifyLoadTablesLocked(lockTables, begin.Tables); err != nil {
			return err
		}

		truncateParts := make([]string, 0, len(begin.Tables))
		for _, t := range begin.Tables {
			q, err := load.QuoteTable(t.Table)
			if err != nil {
				return fmt.Errorf("agent: load: %w", err)
			}
			truncateParts = append(truncateParts, q)
		}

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

// drainLoadChannels drains every channel of the loaded tables to a fixed
// per-channel commit-number cutoff covering only transactions with outbox rows
// for the loaded tables above the hub cursor. Queries run as short statements
// on the pool so the load transaction does not keep access-share locks on
// hs_* rows while a long COPY runs (the caller has either no locks or only the
// loaded user-table locks, which block new writes to those tables). It returns
// the number of batches sent across all channels.
func (a *Agent) drainLoadChannels(ctx context.Context, pool *pgxpool.Pool, lockTables []string) (int, error) {
	channels, err := queryLoadChannels(ctx, pool, loadDrainChannelsSQL, lockTables, hubPeer)
	if err != nil {
		return 0, fmt.Errorf("agent: load: read drain channels: %w", err)
	}
	totalSent := 0
	for _, channel := range channels {
		var cutoff int64
		if err := pool.QueryRow(ctx, loadDrainCutoffSQL, channel, lockTables, hubPeer).Scan(&cutoff); err != nil {
			return totalSent, fmt.Errorf("agent: load: read drain cutoff for %s: %w", channel, err)
		}
		if cutoff <= 0 {
			continue
		}
		sent, err := a.pushChannelTo(ctx, pool, channel, cutoff)
		totalSent += sent
		if err != nil {
			return totalSent, fmt.Errorf("agent: load: drain channel %s: %w", channel, err)
		}
	}
	return totalSent, nil
}

// pushChannelTo sends batches for channel until its local hub cursor reaches
// cutoff. A batch may include transactions committed after cutoff, so the
// cursor can overshoot by at most one batch; it always advances past the
// previous cursor. If the outbox has no batch while the cursor is still below
// cutoff, it returns a clear error instead of looping.
func (a *Agent) pushChannelTo(ctx context.Context, pool *pgxpool.Pool, channel string, cutoff int64) (sent int, err error) {
	if a.push.outbox == nil || cutoff <= 0 {
		return 0, nil
	}
	readCursor := func() (int64, error) {
		var acked int64
		if err := pool.QueryRow(ctx, loadDrainCursorSQL, hubPeer, channel).Scan(&acked); err != nil {
			return 0, err
		}
		return acked, nil
	}
	for {
		acked, err := readCursor()
		if err != nil {
			return sent, fmt.Errorf("read cursor: %w", err)
		}
		if acked >= cutoff {
			return sent, nil
		}
		sentOne, err := a.pushOne(ctx, channel)
		if sentOne {
			sent++
		}
		if err != nil {
			return sent, err
		}
		if !sentOne {
			acked, rerr := readCursor()
			if rerr != nil {
				return sent, fmt.Errorf("read cursor: %w", rerr)
			}
			if acked >= cutoff {
				return sent, nil
			}
			return sent, fmt.Errorf("cursor acked_no %d is below drain cutoff %d but no outbox batch is ready", acked, cutoff)
		}
	}
}

type loadQueryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func queryLoadNames(ctx context.Context, q loadQueryer, query string, args ...any) ([]string, error) {
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out = append(out, name)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func queryLoadChannels(ctx context.Context, q loadQueryer, query string, tables []string, peer string) ([]string, error) {
	if len(tables) == 0 {
		return nil, nil
	}
	return queryLoadNames(ctx, q, query, tables, peer)
}

func lockLoadTables(ctx context.Context, tx pgx.Tx, tables []string) error {
	if len(tables) == 0 {
		return nil
	}
	quoted := make([]string, 0, len(tables))
	for _, table := range tables {
		q, err := load.QuoteTable(table)
		if err != nil {
			return fmt.Errorf("agent: load: %w", err)
		}
		quoted = append(quoted, q)
	}
	if _, err := tx.Exec(ctx, "LOCK TABLE "+strings.Join(quoted, ", ")+" IN ACCESS EXCLUSIVE MODE"); err != nil {
		return fmt.Errorf("agent: load: lock tables: %w", err)
	}
	return nil
}

func verifyLoadTablesLocked(locked []string, tables []wire.LoadTable) error {
	lockedSet := make(map[string]bool, len(locked))
	for _, table := range locked {
		lockedSet[table] = true
	}
	for _, t := range tables {
		if !lockedSet[t.Table] {
			return fmt.Errorf("agent: load: hub returned table %s that is not in the local load routes; refusing to truncate", t.Table)
		}
	}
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
	cols, err := parseLoadColumnsHeader(resp.Header)
	if err != nil {
		_ = resp.Body.Close()
		return fmt.Errorf("agent: load %s: %w", table, err)
	}
	stream, err := openLoadTableStream(resp)
	if err != nil {
		_ = resp.Body.Close()
		return fmt.Errorf("agent: load %s: %w", table, err)
	}
	defer func() { _ = stream.Close() }()

	copySQL, err := buildAgentCopySQL(table, cols)
	if err != nil {
		return fmt.Errorf("agent: load %s: %w", table, err)
	}
	tag, err := tx.Conn().PgConn().CopyFrom(ctx, stream, copySQL)
	if err != nil {
		// pgx reports a failed source reader to the server (CopyFail) and returns
		// the server's error, so the Go error type of the read failure is lost.
		// A cut or corrupt table stream is a transport problem: surface it as such.
		if rerr := stream.readErr(); rerr != nil {
			return fmt.Errorf("agent: load %s: %w: table stream: %w", table, wire.ErrUnavailable, rerr)
		}
		return fmt.Errorf("agent: load %s: copy: %w", table, err)
	}
	if err := stream.Verify(tag.RowsAffected()); err != nil {
		return fmt.Errorf("agent: load %s: %w", table, err)
	}
	if rows != nil {
		rows.WithLabelValues(table).Add(float64(tag.RowsAffected()))
	}
	return nil
}

// loadTableStream is one table's HTTP response stream. It decompresses the
// body and verifies the integrity trailers (row and decompressed byte counts)
// once the COPY has consumed it.
type loadTableStream struct {
	resp   *http.Response
	reader *loadTableReader
}

func openLoadTableStream(resp *http.Response) (*loadTableStream, error) {
	enc, err := wire.ParseEncoding(resp.Header.Get("Content-Encoding"))
	if err != nil {
		return nil, err
	}
	dr, err := wire.NewDecompressReader(resp.Body, enc)
	if err != nil {
		return nil, err
	}
	return &loadTableStream{
		resp: resp,
		reader: &loadTableReader{
			body: resp.Body,
			r:    dr,
		},
	}, nil
}

func (s *loadTableStream) Read(p []byte) (int, error) { return s.reader.Read(p) }

func (s *loadTableStream) Close() error { return s.reader.Close() }

// readErr is the first non-EOF error the table stream returned to the COPY, or
// nil. It is never io.EOF (D-018: io.ErrUnexpectedEOF stays what it is).
func (s *loadTableStream) readErr() error { return s.reader.firstErr() }

// Verify drains the body (so the client has parsed the trailers), then checks
// that the trailers are present and match the rows COPYed and the decompressed
// bytes read. A missing or mismatching trailer is a transport-class error: the
// table stream was cut or altered and must not be committed.
func (s *loadTableStream) Verify(rowsCopied int64) error {
	if err := drainLoadBody(s.resp.Body); err != nil {
		return err
	}
	rowsRaw := strings.TrimSpace(s.resp.Trailer.Get(loadTrailerRows))
	bytesRaw := strings.TrimSpace(s.resp.Trailer.Get(loadTrailerBytes))
	if rowsRaw == "" || bytesRaw == "" {
		return fmt.Errorf("%w: load table stream missing integrity trailers", wire.ErrUnavailable)
	}
	wantRows, err := strconv.ParseInt(rowsRaw, 10, 64)
	if err != nil || wantRows < 0 {
		return fmt.Errorf("%w: invalid %s trailer %q", wire.ErrUnavailable, loadTrailerRows, rowsRaw)
	}
	wantBytes, err := strconv.ParseInt(bytesRaw, 10, 64)
	if err != nil || wantBytes < 0 {
		return fmt.Errorf("%w: invalid %s trailer %q", wire.ErrUnavailable, loadTrailerBytes, bytesRaw)
	}
	if wantRows != rowsCopied {
		return fmt.Errorf("%w: load table rows copied %d != trailer %d", wire.ErrUnavailable, rowsCopied, wantRows)
	}
	if got := s.reader.bytesRead(); got != wantBytes {
		return fmt.Errorf("%w: load table bytes read %d != trailer %d", wire.ErrUnavailable, got, wantBytes)
	}
	return nil
}

// drainLoadBody consumes the terminator and trailers of a response whose
// compressed payload has been fully decoded. Any leftover byte is trailing
// data, not a clean end.
func drainLoadBody(body io.Reader) error {
	var buf [1]byte
	for i := 0; i < maxLoadDrainReads; i++ {
		n, err := body.Read(buf[:])
		if n > 0 {
			return fmt.Errorf("%w: trailing data after load table stream", wire.ErrUnavailable)
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%w: read load table trailer: %w", wire.ErrUnavailable, err)
		}
	}
	return fmt.Errorf("%w: load table trailer did not end", wire.ErrUnavailable)
}

// loadTableReader owns the decompress decoder and the response body. Close
// closes the response body first so an in-flight Read blocked on the network
// returns, then takes the lock (waiting for that Read to leave the decoder)
// before closing the decoder. This keeps Close safe against pgx CopyFrom's
// reader goroutine on the context-cancel path.
type loadTableReader struct {
	mu     sync.Mutex
	body   io.ReadCloser
	r      io.ReadCloser
	closed bool
	n      int64
	err    error // first read error other than io.EOF
}

var errLoadReaderClosed = errors.New("agent: load: table stream closed")

func (l *loadTableReader) Read(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, errLoadReaderClosed
	}
	n, err := l.r.Read(p)
	l.n += int64(n)
	if err != nil && !errors.Is(err, io.EOF) && l.err == nil {
		l.err = err
	}
	return n, err
}

func (l *loadTableReader) firstErr() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

func (l *loadTableReader) Close() error {
	bodyErr := l.body.Close()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	decErr := l.r.Close()
	if bodyErr != nil {
		return bodyErr
	}
	return decErr
}

func (l *loadTableReader) bytesRead() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.n
}

const loadColumnsJSONHeader = "X-Columns-JSON"

// parseLoadColumnsHeader reads the table column names from X-Columns-JSON
// when the hub sent it, falling back to the legacy comma-separated X-Columns
// header for older hubs.
func parseLoadColumnsHeader(h http.Header) ([]string, error) {
	if raw := h.Get(loadColumnsJSONHeader); raw != "" {
		var cols []string
		if err := json.Unmarshal([]byte(raw), &cols); err != nil {
			return nil, fmt.Errorf("invalid %s header: %w", loadColumnsJSONHeader, err)
		}
		if len(cols) == 0 {
			return nil, fmt.Errorf("empty %s header", loadColumnsJSONHeader)
		}
		for _, c := range cols {
			if c == "" {
				return nil, fmt.Errorf("empty column in %s header", loadColumnsJSONHeader)
			}
			if strings.IndexByte(c, 0) >= 0 {
				return nil, fmt.Errorf("NUL byte in column name in %s header", loadColumnsJSONHeader)
			}
		}
		return cols, nil
	}
	return parseLoadColumns(h.Get("X-Columns"))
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
		if strings.IndexByte(p, 0) >= 0 {
			return nil, errors.New("NUL byte in column name in X-Columns header")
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
		q, err := load.QuoteColumnChecked(c)
		if err != nil {
			return "", err
		}
		quoted[i] = q
	}
	return "COPY " + q + " (" + strings.Join(quoted, ", ") + ") FROM STDIN (FORMAT csv)", nil
}
