// Package apply applies one received batch to the local database in one
// transaction. The v1 applier always uses the sequential path: one statement
// per staged row in (commit_no, seq) order.
package apply

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/logging"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var (
	txSetupSQL          = sqlfs.Must("apply_tx_setup.sql")
	deferConstraintsSQL = sqlfs.Must("apply_defer_constraints.sql")
	insertAppliedSQL    = sqlfs.Must("apply_insert_applied.sql")
	analyzeStageSQL     = sqlfs.Must("apply_analyze_stage.sql")
	declareCursorSQL    = sqlfs.Must("apply_declare_cursor.sql")
	fetchCursorSQL      = sqlfs.Must("apply_fetch_cursor.sql")
	tableRegisteredSQL  = sqlfs.Must("apply_table_registered.sql")
	pkColsSQL           = sqlfs.Must("apply_pk_cols.sql")
	columnsSQL          = sqlfs.Must("apply_columns.sql")
)

const (
	defaultWorkMem   = "64MB"
	analyzeThreshold = 10000
)

// Options configures an Applier.
type Options struct {
	Pool    *pgxpool.Pool
	Logger  *slog.Logger
	Clock   clock.Clock
	WorkMem string // default "64MB", applied transaction-locally
}

// Result is the outcome of applying one batch.
type Result string

const (
	Applied   Result = "applied"
	Duplicate Result = "duplicate"
)

// Applier applies batches to one local database. It caches table metadata
// from the catalog; the cache is invalidated on a schema mismatch.
type Applier struct {
	pool    *pgxpool.Pool
	log     *slog.Logger
	workMem string

	mu     sync.RWMutex
	tables map[string]*tableMeta
}

var errDuplicateBatch = errors.New("apply: duplicate batch")

// New validates options and returns an Applier. It does not query the database.
func New(o Options) (*Applier, error) {
	if o.Pool == nil {
		return nil, errors.New("apply: pool required")
	}
	workMem := o.WorkMem
	if workMem == "" {
		workMem = defaultWorkMem
	}
	log := o.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Applier{
		pool:    o.Pool,
		log:     log,
		workMem: workMem,
		tables:  make(map[string]*tableMeta),
	}, nil
}

type stagedRow struct {
	commitNo  int64
	seq       int64
	tableName string
	op        string
	pk        string
	rowData   string
}

type tableMeta struct {
	schema     string
	table      string
	quoted     string // sanitized schema.table
	pkCols     []string
	pkQuoted   []string
	pkSet      map[string]struct{}
	localSet   map[string]struct{}
	writable   []string // attnum order, excluding generated and dropped
	upsertBase string   // everything before the conflict action
	deleteSQL  string
}

// Apply applies ONE batch from dec in ONE transaction (spec section 8). The
// second delivery of the same (peer, batch_id) rolls back before staging and
// returns Duplicate.
func (a *Applier) Apply(ctx context.Context, peer string, dec *wire.Decoder) (Result, error) {
	h, err := dec.Header()
	if err != nil {
		return "", fmt.Errorf("apply: header: %w", err)
	}

	err = db.InTx(ctx, a.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, txSetupSQL, a.workMem); err != nil {
			return fmt.Errorf("apply: setup transaction: %w", err)
		}
		if _, err := tx.Exec(ctx, deferConstraintsSQL); err != nil {
			return fmt.Errorf("apply: defer constraints: %w", err)
		}

		tag, err := tx.Exec(ctx, insertAppliedSQL, peer, h.BatchID)
		if err != nil {
			return fmt.Errorf("apply: insert applied batch: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return errDuplicateBatch
		}

		src := &decoderCopySource{dec: dec}
		copied, err := tx.CopyFrom(ctx,
			pgx.Identifier{"hs_stage"},
			[]string{"commit_no", "seq", "origin", "table_name", "op", "pk", "row_data"},
			src)
		if err != nil {
			if src.Err() != nil {
				return fmt.Errorf("apply: copy rows: %w", src.Err())
			}
			return fmt.Errorf("apply: copy rows: %w", err)
		}
		if src.Err() != nil {
			return fmt.Errorf("apply: copy rows: %w", src.Err())
		}
		if copied != int64(h.RowCount) {
			return fmt.Errorf("%w: header row_count %d but staged %d rows", wire.ErrBadBatch, h.RowCount, copied)
		}

		if h.RowCount > analyzeThreshold {
			if _, err := tx.Exec(ctx, analyzeStageSQL); err != nil {
				return fmt.Errorf("apply: analyze stage: %w", err)
			}
		}

		if err := a.applyStagedRows(ctx, tx); err != nil {
			return err
		}
		return nil
	})
	if errors.Is(err, errDuplicateBatch) {
		a.log.Debug("batch duplicate", logging.KeyPeer, peer, logging.KeyBatchID, h.BatchID.String())
		return Duplicate, nil
	}
	if err != nil {
		if errors.Is(err, wire.ErrSchemaMismatch) {
			a.invalidateTables()
		}
		return "", classifyError(err)
	}
	a.log.Debug("batch applied", logging.KeyPeer, peer, logging.KeyBatchID, h.BatchID.String(), "rows", h.RowCount)
	return Applied, nil
}

func (a *Applier) applyStagedRows(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, declareCursorSQL); err != nil {
		return fmt.Errorf("apply: declare cursor: %w", err)
	}
	for {
		rows, err := tx.Query(ctx, fetchCursorSQL)
		if err != nil {
			return fmt.Errorf("apply: fetch staged rows: %w", err)
		}
		chunk := make([]stagedRow, 0, 1000)
		for rows.Next() {
			var r stagedRow
			if err := rows.Scan(&r.commitNo, &r.seq, &r.tableName, &r.op, &r.pk, &r.rowData); err != nil {
				rows.Close()
				return fmt.Errorf("apply: scan staged row: %w", err)
			}
			chunk = append(chunk, r)
		}
		rowsErr := rows.Err()
		rows.Close()
		if rowsErr != nil {
			return fmt.Errorf("apply: fetch staged rows: %w", rowsErr)
		}
		if len(chunk) == 0 {
			return nil
		}
		for _, r := range chunk {
			if err := a.applyRow(ctx, tx, r); err != nil {
				return err
			}
		}
	}
}

func (a *Applier) applyRow(ctx context.Context, tx pgx.Tx, r stagedRow) error {
	meta, err := a.metaFor(ctx, tx, r.tableName)
	if err != nil {
		return err
	}

	if _, err := validateObjectKeys(meta, r.tableName, []byte(r.pk)); err != nil {
		return err
	}
	rowKeys, err := validateObjectKeys(meta, r.tableName, []byte(r.rowData))
	if err != nil {
		return err
	}

	var stmt, arg string
	switch r.op {
	case "I", "U":
		stmt, err = meta.upsertSQL(rowKeys)
		if err != nil {
			return err
		}
		arg = r.rowData
	case "D":
		stmt = meta.deleteSQL
		arg = r.pk
	default:
		return fmt.Errorf("%w: invalid op %q", wire.ErrBadBatch, r.op)
	}
	if _, err := tx.Exec(ctx, stmt, arg); err != nil {
		return fmt.Errorf("apply: table %s: %w", r.tableName, err)
	}
	return nil
}

func (a *Applier) metaFor(ctx context.Context, tx pgx.Tx, tableName string) (*tableMeta, error) {
	a.mu.RLock()
	m := a.tables[tableName]
	a.mu.RUnlock()
	if m != nil {
		return m, nil
	}
	m, err := loadTableMeta(ctx, tx, tableName)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	a.tables[tableName] = m
	a.mu.Unlock()
	return m, nil
}

func (a *Applier) invalidateTables() {
	a.mu.Lock()
	a.tables = make(map[string]*tableMeta)
	a.mu.Unlock()
}

func loadTableMeta(ctx context.Context, tx pgx.Tx, tableName string) (*tableMeta, error) {
	var registered bool
	if err := tx.QueryRow(ctx, tableRegisteredSQL, tableName).Scan(&registered); err != nil {
		return nil, fmt.Errorf("apply: check table registration: %w", err)
	}
	if !registered {
		return nil, fmt.Errorf("%w: unregistered table %s", wire.ErrBadBatch, tableName)
	}

	schema, table, err := splitTableName(tableName)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", wire.ErrBadBatch, err)
	}

	pkRows, err := tx.Query(ctx, pkColsSQL, schema, table)
	if err != nil {
		return nil, fmt.Errorf("apply: read primary key: %w", err)
	}
	var pkCols []string
	for pkRows.Next() {
		var name string
		if err := pkRows.Scan(&name); err != nil {
			pkRows.Close()
			return nil, fmt.Errorf("apply: scan primary key: %w", err)
		}
		pkCols = append(pkCols, name)
	}
	if err := pkRows.Err(); err != nil {
		pkRows.Close()
		return nil, fmt.Errorf("apply: read primary key: %w", err)
	}
	pkRows.Close()

	colRows, err := tx.Query(ctx, columnsSQL, schema, table)
	if err != nil {
		return nil, fmt.Errorf("apply: read %s columns: %w", tableName, err)
	}
	localSet := make(map[string]struct{})
	var writable []string
	for colRows.Next() {
		var name string
		var generated bool
		if err := colRows.Scan(&name, &generated); err != nil {
			colRows.Close()
			return nil, fmt.Errorf("apply: scan %s columns: %w", tableName, err)
		}
		localSet[name] = struct{}{}
		if !generated {
			writable = append(writable, name)
		}
	}
	if err := colRows.Err(); err != nil {
		colRows.Close()
		return nil, fmt.Errorf("apply: read %s columns: %w", tableName, err)
	}
	colRows.Close()

	if len(localSet) == 0 {
		return nil, fmt.Errorf("%w: local table %s missing", wire.ErrApplyFailed, tableName)
	}
	if len(pkCols) == 0 {
		return nil, fmt.Errorf("%w: table %s has no primary key", wire.ErrApplyFailed, tableName)
	}

	m := &tableMeta{
		schema:   schema,
		table:    table,
		quoted:   pgx.Identifier{schema, table}.Sanitize(),
		pkCols:   pkCols,
		pkQuoted: make([]string, len(pkCols)),
		pkSet:    make(map[string]struct{}, len(pkCols)),
		localSet: localSet,
		writable: writable,
	}
	for i, c := range pkCols {
		m.pkQuoted[i] = pgx.Identifier{c}.Sanitize()
		m.pkSet[c] = struct{}{}
	}
	m.deleteSQL = buildDeleteSQL(m)
	return m, nil
}

func buildDeleteSQL(m *tableMeta) string {
	right := make([]string, len(m.pkQuoted))
	for i, q := range m.pkQuoted {
		right[i] = "r." + q
	}
	return fmt.Sprintf(
		"DELETE FROM %s WHERE (%s) = (SELECT %s FROM jsonb_populate_record(NULL::%s, $1::jsonb) AS r)",
		m.quoted, strings.Join(m.pkQuoted, ", "), strings.Join(right, ", "), m.quoted)
}

func (m *tableMeta) upsertSQL(present map[string]json.RawMessage) (string, error) {
	cols := make([]string, 0, len(m.writable))
	for _, c := range m.writable {
		if _, ok := present[c]; ok {
			cols = append(cols, c)
		}
	}
	if len(cols) == 0 {
		return "", fmt.Errorf("%w: row has no writable columns", wire.ErrApplyFailed)
	}
	quotedCols := make([]string, len(cols))
	selectExprs := make([]string, len(cols))
	setExprs := make([]string, 0, len(cols))
	for i, c := range cols {
		q := pgx.Identifier{c}.Sanitize()
		quotedCols[i] = q
		selectExprs[i] = "r." + q
		if _, isPK := m.pkSet[c]; !isPK {
			setExprs = append(setExprs, q+" = EXCLUDED."+q)
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "INSERT INTO %s (%s) SELECT %s FROM jsonb_populate_record(NULL::%s, $1::jsonb) AS r ON CONFLICT (%s) ",
		m.quoted,
		strings.Join(quotedCols, ", "),
		strings.Join(selectExprs, ", "),
		m.quoted,
		strings.Join(m.pkQuoted, ", "))
	if len(setExprs) == 0 {
		b.WriteString("DO NOTHING")
	} else {
		b.WriteString("DO UPDATE SET ")
		b.WriteString(strings.Join(setExprs, ", "))
	}
	return b.String(), nil
}

func validateObjectKeys(m *tableMeta, tableName string, raw []byte) (map[string]json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("%w: table %s: invalid row object", wire.ErrBadBatch, tableName)
	}
	if len(obj) == 0 {
		return obj, nil
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if _, ok := m.localSet[k]; !ok {
			return nil, fmt.Errorf("%w: table %s: unknown column %q", wire.ErrSchemaMismatch, tableName, k)
		}
	}
	return obj, nil
}

func splitTableName(name string) (string, string, error) {
	parts := strings.Split(name, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("table name %q is not schema-qualified", name)
	}
	return parts[0], parts[1], nil
}

func classifyError(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		// Never include PgError.Detail or Message: they can contain row values.
		return fmt.Errorf("apply: %w: postgres %s", wire.ErrApplyFailed, pgErr.Code)
	}
	return err
}

// decoderCopySource streams rows from a wire.Decoder into COPY hs_stage. PK
// and Row stay JSON text; numbers are never decoded.
type decoderCopySource struct {
	dec *wire.Decoder
	row *wire.Row
	err error
}

func (s *decoderCopySource) Next() bool {
	if s.err != nil {
		return false
	}
	r, err := s.dec.Next()
	if err == io.EOF {
		s.row = nil
		return false
	}
	if err != nil {
		s.err = err
		s.row = nil
		return false
	}
	s.row = r
	return true
}

func (s *decoderCopySource) Values() ([]any, error) {
	if s.err != nil {
		return nil, s.err
	}
	if s.row == nil {
		return nil, errors.New("apply: copy source: no current row")
	}
	r := s.row
	return []any{
		r.C,
		r.Seq,
		r.Origin,
		r.T,
		r.Op,
		string(r.PK),
		string(r.Row),
	}, nil
}

func (s *decoderCopySource) Err() error {
	return s.err
}
