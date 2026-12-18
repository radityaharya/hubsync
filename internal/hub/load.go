package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/load"
	"hubsync/internal/logging"
	"hubsync/internal/nodestate"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var (
	loadNodeForUpdateSQL     = sqlfs.Must("load_node_for_update.sql")
	loadNodeSetStatusSQL     = sqlfs.Must("load_node_set_status.sql")
	loadExportSnapshotSQL    = sqlfs.Must("load_export_snapshot.sql")
	loadChannelsSQL          = sqlfs.Must("load_channels.sql")
	loadTablesSQL            = sqlfs.Must("load_tables.sql")
	loadColumnsSQL           = sqlfs.Must("load_columns.sql")
	loadPKColsSQL            = sqlfs.Must("load_pk_cols.sql")
	loadPinStringsSQL        = sqlfs.Must("load_standard_conforming_strings.sql")
	loadCursorUpsertSQL      = sqlfs.Must("load_cursor_upsert.sql")
	loadDeleteOpenBatchesSQL = sqlfs.Must("load_delete_open_batches.sql")
	loadConsumeSkipDrainSQL  = sqlfs.Must("hub_load_consume_skip_outbox_drain.sql")
)

const (
	maxLoadFinishBody = 64 << 10
	loadBusyRetry     = 5 * time.Second
	loadReleaseWait   = 5 * time.Second
)

// loadBeginNodeStatus validates the node status for POST /v1/load/begin and
// returns the status to store while the load runs.
func loadBeginNodeStatus(status string) (string, error) {
	switch status {
	case "needs_load", "loading":
		return "loading", nil
	case "active":
		return "", wire.Errorf(wire.ErrBadBatch, 0, "node already active")
	case "blocked", "disabled":
		return "", wire.Errorf(wire.ErrNodeBlocked, 0, "node is blocked")
	default:
		return "", fmt.Errorf("hub: load: unknown node status %q", status)
	}
}

// loadFinishNodeStatus validates the node status for POST /v1/load/finish
// against the node lifecycle state machine. Only a node still in loading may
// transition to active; any operator status change made while the load ran is
// preserved.
func loadFinishNodeStatus(status string) (nodestate.State, error) {
	cur, err := nodestate.Parse(status)
	if err != nil {
		return "", fmt.Errorf("hub: load finish: %w", err)
	}
	switch cur {
	case nodestate.Loading:
		if err := nodestate.Transition(cur, nodestate.Active); err != nil {
			return "", fmt.Errorf("hub: load finish: %w", err)
		}
		return nodestate.Active, nil
	case nodestate.Blocked, nodestate.Disabled:
		return "", wire.Errorf(wire.ErrNodeBlocked, 0, "node is blocked")
	case nodestate.NeedsLoad:
		return "", wire.Errorf(wire.ErrReloadRequired, 0, "reload required")
	case nodestate.Active:
		return "", wire.Errorf(wire.ErrBadBatch, 0, "node already active")
	default:
		return "", fmt.Errorf("hub: load finish: unexpected node status %q", status)
	}
}

// loadRegistryError maps a load.Registry error onto the protocol error
// envelope.
func loadRegistryError(err error) error {
	if errors.Is(err, load.ErrBusy) {
		return wire.Errorf(wire.ErrChannelBusy, loadBusyRetry, "too many concurrent loads")
	}
	return err
}

// heldSnapshot owns the dedicated pool connection and REPEATABLE READ
// transaction that exports and holds a load snapshot.
type heldSnapshot struct {
	conn    *pgxpool.Conn
	tx      pgx.Tx
	release func()
}

func (h *heldSnapshot) Release(ctx context.Context) {
	if h == nil {
		return
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), loadReleaseWait)
	defer cancel()
	if h.tx != nil {
		_ = h.tx.Rollback(rctx)
	}
	if h.conn != nil {
		h.conn.Release()
	}
	if h.release != nil {
		h.release()
	}
}

func (s *Server) handleLoadBegin(w http.ResponseWriter, r *http.Request) {
	nodeID, ok := NodeFromContext(r.Context())
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
		return
	}
	if s.loads == nil || s.pool == nil {
		wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "unavailable"))
		return
	}
	releaseDB, ok := s.pools.tryAcquire(classPull)
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, dbClassBusyRetry, "hub busy"))
		return
	}
	bequeathed := false
	defer func() {
		if !bequeathed {
			releaseDB()
		}
	}()
	ctx := r.Context()

	var nodeGroup string
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		var status string
		if err := tx.QueryRow(ctx, loadNodeForUpdateSQL, nodeID).Scan(&status, &nodeGroup); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized")
			}
			return fmt.Errorf("read hs_node: %w", err)
		}
		next, err := loadBeginNodeStatus(status)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, loadNodeSetStatusSQL, nodeID, next); err != nil {
			return fmt.Errorf("set node status: %w", err)
		}
		return nil
	})
	if err != nil {
		var we *wire.Error
		if !errors.As(err, &we) {
			s.log.Error("load begin node check failed", logging.KeyNodeID, nodeID, "error", err)
		}
		wire.WriteError(w, err)
		return
	}

	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		s.log.Error("load begin acquire connection failed", logging.KeyNodeID, nodeID, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load begin: acquire: %w", err))
		return
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		conn.Release()
		s.log.Error("load begin snapshot transaction failed", logging.KeyNodeID, nodeID, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load begin: begin snapshot: %w", err))
		return
	}
	held := &heldSnapshot{conn: conn, tx: tx, release: releaseDB}
	cleanup := func() { held.Release(context.Background()) }

	var snapshot string
	if err := tx.QueryRow(ctx, loadExportSnapshotSQL).Scan(&snapshot); err != nil {
		cleanup()
		s.log.Error("load begin export snapshot failed", logging.KeyNodeID, nodeID, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load begin: export snapshot: %w", err))
		return
	}
	channels, err := loadChannelsForNode(ctx, tx, nodeGroup)
	if err != nil {
		cleanup()
		s.log.Error("load begin channels query failed", logging.KeyNodeID, nodeID, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load begin: channels: %w", err))
		return
	}
	tables, tableMap, err := loadTablePlan(ctx, tx, nodeGroup)
	if err != nil {
		cleanup()
		s.log.Error("load begin tables query failed", logging.KeyNodeID, nodeID, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load begin: tables: %w", err))
		return
	}

	sess, err := s.loads.Begin(ctx, load.BeginSpec{
		NodeID:   nodeID,
		Snapshot: snapshot,
		Channels: channels,
		Tables:   tableMap,
	}, held)
	if err != nil {
		cleanup()
		// cleanup already released the class slot; bequeathed stays false so
		// the defer's second call is a no-op (release is sync.Once).
		mapped := loadRegistryError(err)
		if errors.Is(mapped, wire.ErrChannelBusy) {
			s.log.Warn("load begin busy", logging.KeyNodeID, nodeID)
		} else {
			s.log.Error("load begin registry failed", logging.KeyNodeID, nodeID, "error", err)
		}
		wire.WriteError(w, mapped)
		return
	}
	bequeathed = true

	resp := wire.LoadBeginResponse{
		LoadID:   sess.ID,
		Snapshot: snapshot,
		Channels: channels,
		Tables:   tables,
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		s.log.Warn("write load begin response failed", logging.KeyNodeID, nodeID, "load_id", sess.ID, "error", err)
	}
}

func loadChannelsForNode(ctx context.Context, tx pgx.Tx, nodeGroup string) (map[string]int64, error) {
	rows, err := tx.Query(ctx, loadChannelsSQL, nodeGroup)
	if err != nil {
		return nil, fmt.Errorf("query channels: %w", err)
	}
	defer rows.Close()
	out := make(map[string]int64)
	for rows.Next() {
		var channel string
		var k int64
		if err := rows.Scan(&channel, &k); err != nil {
			return nil, fmt.Errorf("scan channel: %w", err)
		}
		out[channel] = k
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read channels: %w", err)
	}
	return out, nil
}

func loadTablePlan(ctx context.Context, tx pgx.Tx, nodeGroup string) ([]wire.LoadTable, map[string]string, error) {
	rows, err := tx.Query(ctx, loadTablesSQL, nodeGroup)
	if err != nil {
		return nil, nil, fmt.Errorf("query tables: %w", err)
	}
	defer rows.Close()
	tables := make([]wire.LoadTable, 0)
	tableMap := make(map[string]string)
	for rows.Next() {
		var table, filter string
		if err := rows.Scan(&table, &filter); err != nil {
			return nil, nil, fmt.Errorf("scan table: %w", err)
		}
		tables = append(tables, wire.LoadTable{Table: table, Filter: filter})
		tableMap[table] = filter
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("read tables: %w", err)
	}
	return tables, tableMap, nil
}

func (s *Server) handleLoadTable(w http.ResponseWriter, r *http.Request) {
	nodeID, ok := NodeFromContext(r.Context())
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
		return
	}
	if s.loads == nil || s.pool == nil {
		wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "unavailable"))
		return
	}
	releaseDB, ok := s.pools.tryAcquire(classPull)
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, dbClassBusyRetry, "hub busy"))
		return
	}
	defer releaseDB()
	ctx := r.Context()

	loadID := strings.TrimSpace(r.Header.Get("X-Load-Id"))
	if loadID == "" {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "missing X-Load-Id"))
		return
	}
	snapshot := r.URL.Query().Get("snapshot")
	if !load.ValidSnapshotID(snapshot) {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid snapshot"))
		return
	}
	sess, err := s.loads.Lookup(ctx, loadID, nodeID)
	if err != nil {
		if errors.Is(err, load.ErrNotFound) {
			wire.WriteError(w, wire.Errorf(wire.ErrReloadRequired, 0, "load session expired or unknown"))
			return
		}
		s.log.Error("load table lookup failed", logging.KeyNodeID, nodeID, "load_id", loadID, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load table: lookup: %w", err))
		return
	}
	if snapshot != sess.Snapshot {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "snapshot does not match load"))
		return
	}
	table := chi.URLParam(r, "table")
	filter, ok := sess.Tables[table]
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrNotFound, 0, "unknown table"))
		return
	}
	schema, name, err := load.SplitTableName(table)
	if err != nil {
		wire.WriteError(w, wire.Errorf(wire.ErrNotFound, 0, "unknown table"))
		return
	}

	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		s.log.Error("load table acquire connection failed", logging.KeyNodeID, nodeID, logging.KeyTable, table, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load table: acquire: %w", err))
		return
	}
	defer conn.Release()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		s.log.Error("load table begin transaction failed", logging.KeyNodeID, nodeID, logging.KeyTable, table, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load table: begin: %w", err))
		return
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if _, err := tx.Exec(ctx, "SET TRANSACTION SNAPSHOT '"+snapshot+"'"); err != nil {
		s.log.Error("load table import snapshot failed", logging.KeyNodeID, nodeID, logging.KeyTable, table, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load table: snapshot: %w", err))
		return
	}
	if _, err := tx.Exec(ctx, loadPinStringsSQL); err != nil {
		s.log.Error("load table pin strings failed", logging.KeyNodeID, nodeID, logging.KeyTable, table, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load table: standard_conforming_strings: %w", err))
		return
	}
	cols, err := loadTableColumns(ctx, tx, schema, name)
	if err != nil {
		s.log.Error("load table columns failed", logging.KeyNodeID, nodeID, logging.KeyTable, table, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load table: columns: %w", err))
		return
	}
	pkCols, err := loadTablePKCols(ctx, tx, schema, name)
	if err != nil {
		s.log.Error("load table pk columns failed", logging.KeyNodeID, nodeID, logging.KeyTable, table, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load table: pk columns: %w", err))
		return
	}
	copySQL, err := buildLoadCopySQL(schema, name, cols, pkCols, filter, nodeID)
	if err != nil {
		s.log.Error("load table build query failed", logging.KeyNodeID, nodeID, logging.KeyTable, table, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: load table: query: %w", err))
		return
	}

	enc := wire.Negotiate(r.Header.Get("Accept-Encoding"), s.compression)
	cw, err := wire.NewCompressWriter(w, enc)
	if err != nil {
		wire.WriteError(w, fmt.Errorf("hub: load table: compression: %w", err))
		return
	}
	colsJSON := marshalLoadColumnsJSON(cols)
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set(loadColumnsJSONHeader, string(colsJSON))
	if legacyLoadColumnsSafe(cols) {
		w.Header().Set("X-Columns", strings.Join(cols, ","))
	}
	if enc != wire.EncIdentity {
		w.Header().Set("Content-Encoding", string(enc))
	}
	// Integrity end markers: the row count and decompressed byte count of the
	// whole table stream. Both are sent as HTTP trailers after the last byte so
	// a stream truncated at a compression frame boundary cannot look complete.
	w.Header().Set("Trailer", loadTrailerRows+", "+loadTrailerBytes)
	w.WriteHeader(http.StatusOK)
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}

	counted := &loadByteCounter{w: cw}
	tag, copyErr := tx.Conn().PgConn().CopyTo(ctx, counted, copySQL)
	if copyErr == nil {
		copyErr = cw.Close()
	}
	if copyErr != nil {
		s.log.Warn("load table stream failed", logging.KeyNodeID, nodeID, logging.KeyTable, table, "error", copyErr)
		// The response body is already streaming; abort the connection instead
		// of ending the chunked body cleanly, so the agent cannot mistake a
		// truncated table for a complete one (D-018).
		panic(http.ErrAbortHandler)
	}
	w.Header().Set(loadTrailerRows, strconv.FormatInt(tag.RowsAffected(), 10))
	w.Header().Set(loadTrailerBytes, strconv.FormatInt(counted.n, 10))
}

const (
	loadTrailerRows  = "X-Load-Rows"
	loadTrailerBytes = "X-Load-Bytes"

	// loadColumnsJSONHeader carries the table's column names as a JSON string
	// array so names containing commas or surrounding whitespace survive.
	// The value is pure ASCII (DEL, control and non-ASCII escaped as \uXXXX)
	// because net/http rejects header values with DEL and proxies may rewrite
	// non-ASCII bytes. X-Columns stays for older agents when the legacy comma
	// list is lossless.
	loadColumnsJSONHeader = "X-Columns-JSON"
)

// marshalLoadColumnsJSON encodes column names as a JSON string array with
// every byte outside printable ASCII escaped as \uXXXX (UTF-16 surrogate pairs
// above U+FFFF), keeping the header value valid for net/http and safe in
// transit.
func marshalLoadColumnsJSON(cols []string) []byte {
	var b strings.Builder
	b.WriteByte('[')
	for i, col := range cols {
		if i > 0 {
			b.WriteByte(',')
		}
		writeJSONASCIIString(&b, col)
	}
	b.WriteByte(']')
	return []byte(b.String())
}

func writeJSONASCIIString(b *strings.Builder, s string) {
	b.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"':
			b.WriteString(`\"`)
		case r == '\\':
			b.WriteString(`\\`)
		case r == '\b':
			b.WriteString(`\b`)
		case r == '\f':
			b.WriteString(`\f`)
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\r':
			b.WriteString(`\r`)
		case r == '\t':
			b.WriteString(`\t`)
		case r < 0x20 || r == 0x7f:
			_, _ = fmt.Fprintf(b, `\u%04x`, r)
		case r > 0xffff:
			r -= 0x10000
			_, _ = fmt.Fprintf(b, `\u%04x\u%04x`, 0xD800+(r>>10), 0xDC00+(r&0x3FF))
		case r > 0x7f:
			_, _ = fmt.Fprintf(b, `\u%04x`, r)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
}

func legacyLoadColumnsSafe(cols []string) bool {
	for _, c := range cols {
		if c == "" || strings.ContainsRune(c, ',') || strings.TrimSpace(c) != c {
			return false
		}
		for _, r := range c {
			if r < 0x20 || r == 0x7f {
				return false
			}
		}
	}
	return true
}

// loadByteCounter counts the uncompressed CSV bytes written to the
// compression writer for the integrity trailer.
type loadByteCounter struct {
	w io.Writer
	n int64
}

func (c *loadByteCounter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

func loadTableColumns(ctx context.Context, tx pgx.Tx, schema, name string) ([]string, error) {
	rows, err := tx.Query(ctx, loadColumnsSQL, schema, name)
	if err != nil {
		return nil, fmt.Errorf("query pg_attribute: %w", err)
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return nil, fmt.Errorf("scan column: %w", err)
		}
		cols = append(cols, col)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read columns: %w", err)
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("no columns for %s.%s", schema, name)
	}
	return cols, nil
}

// loadTablePKCols returns the primary key columns of schema.name in index
// order, so load filters over o.pk see the same JSON key a captured row has.
func loadTablePKCols(ctx context.Context, tx pgx.Tx, schema, name string) ([]string, error) {
	rows, err := tx.Query(ctx, loadPKColsSQL, schema, name)
	if err != nil {
		return nil, fmt.Errorf("query pk columns: %w", err)
	}
	defer rows.Close()
	var pk []string
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return nil, fmt.Errorf("scan pk column: %w", err)
		}
		pk = append(pk, col)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read pk columns: %w", err)
	}
	return pk, nil
}

// buildLoadCopySQL builds the CSV COPY query for one load table. The route
// filter is evaluated over a lateral to_jsonb(t) row shaped like an outbox row
// (o.row_data, o.pk built from the table primary key, o.op='I') with :target
// replaced by the node id.
func buildLoadCopySQL(schema, name string, cols, pkCols []string, filter, nodeID string) (string, error) {
	quotedTable := pgx.Identifier{schema, name}.Sanitize()
	quotedCols := make([]string, len(cols))
	for i, col := range cols {
		q, err := load.QuoteColumnChecked(col)
		if err != nil {
			return "", fmt.Errorf("column %q: %w", col, err)
		}
		quotedCols[i] = "t." + q
	}
	var b strings.Builder
	b.WriteString("COPY (SELECT ")
	b.WriteString(strings.Join(quotedCols, ", "))
	b.WriteString(" FROM ")
	b.WriteString(quotedTable)
	b.WriteString(" t")
	if strings.TrimSpace(filter) != "" {
		rewritten, err := load.RewriteFilter(filter, nodeID)
		if err != nil {
			return "", fmt.Errorf("filter: %w", err)
		}
		pkExpr := "'{}'::jsonb"
		if len(pkCols) > 0 {
			parts := make([]string, 0, len(pkCols)*2)
			for _, col := range pkCols {
				parts = append(parts,
					"'"+strings.ReplaceAll(col, "'", "''")+"'",
					"t."+pgx.Identifier{col}.Sanitize(),
				)
			}
			pkExpr = "jsonb_build_object(" + strings.Join(parts, ", ") + ")"
		}
		b.WriteString(", LATERAL (SELECT to_jsonb(t) AS row_data, ")
		b.WriteString(pkExpr)
		b.WriteString(" AS pk, 'I'::text AS op) o WHERE (")
		b.WriteString(rewritten)
		b.WriteString(")")
	}
	b.WriteString(") TO STDOUT (FORMAT csv)")
	return b.String(), nil
}

func (s *Server) handleLoadFinish(w http.ResponseWriter, r *http.Request) {
	nodeID, ok := NodeFromContext(r.Context())
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
		return
	}
	if s.loads == nil || s.pool == nil {
		wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "unavailable"))
		return
	}
	req, err := wire.DecodeLoadFinishRequest(http.MaxBytesReader(w, r.Body, maxLoadFinishBody))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			wire.WriteError(w, wire.Errorf(wire.ErrTooLarge, 0, "load finish body too large"))
			return
		}
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid load finish body"))
		return
	}
	if req.LoadID == "" {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "load_id required"))
		return
	}
	releaseDB, ok := s.pools.tryAcquire(classPull)
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, dbClassBusyRetry, "hub busy"))
		return
	}
	defer releaseDB()
	ctx := r.Context()

	err = s.loads.Finish(ctx, req.LoadID, nodeID, func(sess *load.Session) error {
		txErr := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
			var status, nodeGroup string
			if err := tx.QueryRow(ctx, loadNodeForUpdateSQL, nodeID).Scan(&status, &nodeGroup); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized")
				}
				return fmt.Errorf("read hs_node: %w", err)
			}
			_ = nodeGroup
			next, err := loadFinishNodeStatus(status)
			if err != nil {
				return err
			}
			// Retire any pre-reload open batches before advancing cursors and
			// activating the node, so stop-and-wait never replays stale
			// pre-snapshot ranges or stays locked out by a failed batch.
			if _, err := tx.Exec(ctx, loadDeleteOpenBatchesSQL, nodeID); err != nil {
				return fmt.Errorf("delete open batches: %w", err)
			}
			// A successful load consumes an operator skip-drain override so
			// later loads drain normally.
			if _, err := tx.Exec(ctx, loadConsumeSkipDrainSQL, nodeID); err != nil {
				return fmt.Errorf("clear skip outbox drain: %w", err)
			}
			now := s.clock.Now()
			for channel, k := range sess.Channels {
				if _, err := tx.Exec(ctx, loadCursorUpsertSQL, nodeID, channel, k, now); err != nil {
					return fmt.Errorf("upsert cursor %s: %w", channel, err)
				}
			}
			if _, err := tx.Exec(ctx, loadNodeSetStatusSQL, nodeID, string(next)); err != nil {
				return fmt.Errorf("set node active: %w", err)
			}
			return nil
		})
		if txErr != nil {
			var we *wire.Error
			if errors.As(txErr, &we) {
				s.loads.Abort(context.WithoutCancel(ctx), req.LoadID, nodeID)
			}
			return txErr
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, load.ErrNotFound) {
			wire.WriteError(w, wire.Errorf(wire.ErrNotFound, 0, "load not found"))
			return
		}
		var we *wire.Error
		if !errors.As(err, &we) {
			s.log.Error("load finish transaction failed", logging.KeyNodeID, nodeID, "load_id", req.LoadID, "error", err)
		}
		wire.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}
