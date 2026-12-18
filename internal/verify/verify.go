// Package verify compares two Hubsync databases (hub and one node) table by
// table: row counts and order-independent checksums over hash-partitioned
// primary key ranges, plus the first differing keys per table.
//
// Both sides are read inside REPEATABLE READ READ ONLY transactions, so a
// compare never writes to either database. Each transaction pins the session
// GUCs that affect to_jsonb/text rendering, so equal values hash the same even
// when the two databases default to different TimeZone or formatting settings.
// Primary keys are kept as JSON text end to end and row contents are never
// returned, only row md5s and pk values.
package verify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	sqlfs "hubsync/sql"
)

const (
	// DefaultRanges is the number of hash buckets used when Options.Ranges is 0.
	DefaultRanges = 64
	// MaxDifferingKeys is the maximum number of differing primary keys listed
	// per table.
	MaxDifferingKeys = 20

	// ReasonOnlyHub means the key exists on side A (the hub) only.
	ReasonOnlyHub = "only_hub"
	// ReasonOnlyNode means the key exists on side B (the node) only.
	ReasonOnlyNode = "only_node"
	// ReasonChanged means the key exists on both sides with a different row md5.
	ReasonChanged = "changed"

	keyPageSize = 1000
)

var (
	sqlTables          = sqlfs.Must("verify_tables.sql")
	sqlHSTablePK       = sqlfs.Must("verify_hs_table_pk.sql")
	sqlRelation        = sqlfs.Must("verify_relation.sql")
	sqlCatalogPK       = sqlfs.Must("verify_catalog_pk.sql")
	sqlBucketsTmpl     = sqlfs.Must("verify_buckets.sql")
	sqlKeysTmpl        = sqlfs.Must("verify_bucket_keys.sql")
	sqlHasFidelityText = sqlfs.Must("verify_has_fx_text.sql")
)

// Options configures Compare.
type Options struct {
	// Tables is a list of schema-qualified (or public-defaulted) table names.
	// Empty means every table in the hub's hs_table, ordered by table_name.
	Tables []string
	// Ranges is the number of hash buckets over the primary key space.
	// Zero uses DefaultRanges.
	Ranges int
	// Where is an optional SQL boolean predicate over the table (alias t),
	// applied to both databases. It is operator-supplied and rejects the
	// comment and statement separators that sync config filters reject.
	Where string
}

// ValidateOptions checks Options without a database. It does not default
// Ranges; Compare applies DefaultRanges for zero.
func ValidateOptions(o Options) error {
	if o.Ranges < 0 {
		return fmt.Errorf("verify: ranges must be at least 1 (got %d)", o.Ranges)
	}
	for _, t := range o.Tables {
		if _, _, _, err := parseTable(t); err != nil {
			return fmt.Errorf("verify: %w", err)
		}
	}
	if err := validateWhere(o.Where); err != nil {
		return err
	}
	return nil
}

func validateWhere(where string) error {
	w := strings.TrimSpace(where)
	if w == "" {
		return nil
	}
	for _, bad := range []string{";", "--", "/*"} {
		if strings.Contains(w, bad) {
			return fmt.Errorf("verify: where must not contain %q", bad)
		}
	}
	return nil
}

// BucketIndex maps a hashtextextended() value to a bucket in [0, ranges).
// SQL computes the same mapping server-side in sql/verify_buckets.sql.
func BucketIndex(hash int64, ranges int) int {
	if ranges <= 0 {
		return 0
	}
	mag := uint64(hash) //nolint:gosec // reinterpret bits so MinInt64 can be negated safely below
	if hash < 0 {
		// Negate in uint64 so MinInt64 does not overflow back to negative.
		mag = -mag
	}
	return int(mag % uint64(ranges)) //nolint:gosec // remainder is below ranges, so it fits in int
}

// Compare reads both databases in REPEATABLE READ READ ONLY transactions and
// compares the requested tables. Differences are reported in the returned
// Report; only database/query failures return an error. A table missing on a
// side is a Report entry with Error.
func Compare(ctx context.Context, a, b *pgxpool.Pool, o Options) (Report, error) {
	if a == nil || b == nil {
		return Report{}, errors.New("verify: both database pools are required")
	}
	if err := ValidateOptions(o); err != nil {
		return Report{}, err
	}
	opts := o
	if opts.Ranges == 0 {
		opts.Ranges = DefaultRanges
	}
	opts.Where = strings.TrimSpace(opts.Where)

	var rep Report
	txOpts := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	err := db.InTxOpts(ctx, a, txOpts, func(txA pgx.Tx) error {
		if err := pinSessionRendering(ctx, txA); err != nil {
			return fmt.Errorf("verify: hub session: %w", err)
		}
		return db.InTxOpts(ctx, b, txOpts, func(txB pgx.Tx) error {
			if err := pinSessionRendering(ctx, txB); err != nil {
				return fmt.Errorf("verify: node session: %w", err)
			}
			tables := opts.Tables
			if len(tables) == 0 {
				rows, err := txA.Query(ctx, sqlTables)
				if err != nil {
					return fmt.Errorf("verify: list hub hs_table: %w", err)
				}
				for rows.Next() {
					var name string
					if err := rows.Scan(&name); err != nil {
						rows.Close()
						return fmt.Errorf("verify: scan hs_table: %w", err)
					}
					tables = append(tables, name)
				}
				if err := rows.Err(); err != nil {
					rows.Close()
					return fmt.Errorf("verify: read hs_table: %w", err)
				}
				rows.Close()
			}
			for _, raw := range tables {
				schema, name, key, err := parseTable(raw)
				if err != nil {
					return err
				}
				tr, err := compareTable(ctx, txA, txB, schema, name, key, opts)
				if err != nil {
					return err
				}
				rep.Tables = append(rep.Tables, tr)
			}
			return nil
		})
	})
	if err != nil {
		return Report{}, err
	}
	return rep, nil
}

// pinSessionRendering makes to_jsonb(t), jsonb_build_object(...) and ::text in
// the verify SQL independent of the two databases' default session GUCs.
// TimeZone, DateStyle, IntervalStyle, extra_float_digits, bytea_output and
// lc_monetary all change how PostgreSQL renders values as JSON or text, which
// would otherwise produce false checksum and primary-key diffs between a hub
// and a node configured with different defaults.
func pinSessionRendering(ctx context.Context, tx pgx.Tx) error {
	for _, stmt := range []string{
		"SET LOCAL TimeZone = 'UTC'",
		"SET LOCAL DateStyle = 'ISO, MDY'",
		"SET LOCAL IntervalStyle = 'postgres'",
		"SET LOCAL extra_float_digits = '1'",
		"SET LOCAL bytea_output = 'hex'",
		"SET LOCAL lc_monetary = 'C'",
		// Generated primary-key literals quote column names; keep backslashes
		// literal so a legal identifier such as "a\b" renders the same on both.
		"SET LOCAL standard_conforming_strings = 'on'",
	} {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("%s: %w", stmt, err)
		}
	}
	return nil
}

type tableMeta struct {
	schema string
	name   string
	key    string
	pk     []string
}

// loadTableMeta reads pk_cols from hs_table, falling back to the catalog
// primary key when there is no hs_table row (or no hs_table).
func loadTableMeta(ctx context.Context, tx pgx.Tx, schema, name, key string) (pk []string, exists bool, err error) {
	var relkind string
	err = tx.QueryRow(ctx, sqlRelation, schema, name).Scan(&relkind)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read relation catalog: %w", err)
	}
	if relkind != "r" {
		return nil, true, fmt.Errorf("relation %s is not an ordinary table (relkind %q)", key, relkind)
	}

	// A missing hs_table relation aborts the surrounding transaction, so probe
	// it inside a savepoint that can be rolled back before falling back to the
	// catalog primary key.
	nested, err := tx.Begin(ctx)
	if err != nil {
		return nil, true, fmt.Errorf("read hs_table: begin savepoint: %w", err)
	}
	err = nested.QueryRow(ctx, sqlHSTablePK, key).Scan(&pk)
	if err == nil {
		if cerr := nested.Commit(ctx); cerr != nil {
			return nil, true, fmt.Errorf("read hs_table: release savepoint: %w", cerr)
		}
	} else {
		var pgErr *pgconn.PgError
		missingHSTable := errors.Is(err, pgx.ErrNoRows) ||
			(errors.As(err, &pgErr) && pgErr.Code == "42P01")
		if rerr := nested.Rollback(ctx); rerr != nil && !errors.Is(rerr, pgx.ErrTxClosed) {
			return nil, true, fmt.Errorf("read hs_table: rollback savepoint: %w", rerr)
		}
		if !missingHSTable {
			return nil, true, fmt.Errorf("read hs_table: %w", err)
		}
		pk = nil
	}
	if len(pk) == 0 {
		pk, err = catalogPK(ctx, tx, schema, name)
		if err != nil {
			return nil, true, err
		}
	}
	if len(pk) == 0 {
		return nil, true, fmt.Errorf("table %s has no primary key", key)
	}
	return pk, true, nil
}

func catalogPK(ctx context.Context, tx pgx.Tx, schema, name string) ([]string, error) {
	rows, err := tx.Query(ctx, sqlCatalogPK, schema, name)
	if err != nil {
		return nil, fmt.Errorf("read primary key columns: %w", err)
	}
	defer rows.Close()
	var pk []string
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return nil, fmt.Errorf("scan primary key column: %w", err)
		}
		pk = append(pk, col)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read primary key columns: %w", err)
	}
	return pk, nil
}

func parseTable(raw string) (schema, name, key string, err error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", "", "", errors.New("table name is empty")
	}
	if strings.IndexByte(raw, 0) >= 0 {
		return "", "", "", errors.New("table name contains a NUL byte")
	}
	parts := strings.Split(raw, ".")
	switch len(parts) {
	case 1:
		schema, name = "public", parts[0]
	case 2:
		schema, name = parts[0], parts[1]
	default:
		return "", "", "", fmt.Errorf("table name %q is not schema.table", raw)
	}
	if schema == "" || name == "" {
		return "", "", "", fmt.Errorf("table name %q is not schema.table", raw)
	}
	return schema, name, schema + "." + name, nil
}

func compareTable(ctx context.Context, txA, txB pgx.Tx, schema, name, key string, o Options) (TableReport, error) {
	tr := TableReport{Table: key}

	pkA, existsA, errA := loadTableMeta(ctx, txA, schema, name, key)
	pkB, existsB, errB := loadTableMeta(ctx, txB, schema, name, key)
	switch {
	case errA != nil:
		tr.Error = errA.Error()
		return tr, nil
	case errB != nil:
		tr.Error = errB.Error()
		return tr, nil
	case !existsA && !existsB:
		tr.Error = "table does not exist on both hub and node"
		return tr, nil
	case !existsA:
		tr.Error = "table does not exist on hub"
		return tr, nil
	case !existsB:
		tr.Error = "table does not exist on node"
		return tr, nil
	}
	if !slices.Equal(pkA, pkB) {
		tr.Error = fmt.Sprintf("primary key differs: hub %v, node %v", pkA, pkB)
		return tr, nil
	}

	pkExpr := buildPKExpr(pkA)
	// hs_fx_text (migration 00007) adds the exact text of values to_jsonb
	// changes (float -0, jsonb null, XML declaration). During a rolling upgrade
	// one side may not have it yet: then both sides compare without it, which
	// is the pre-00007 comparison, rather than failing the whole table.
	fxA, errFA := hasFidelityText(ctx, txA)
	fxB, errFB := hasFidelityText(ctx, txB)
	if errFA != nil || errFB != nil {
		return tr, fmt.Errorf("verify: %s: probe hs_fx_text: %w", key, errors.Join(errFA, errFB))
	}
	bucketsTmpl, keysTmpl := sqlBucketsTmpl, sqlKeysTmpl
	if !fxA || !fxB {
		bucketsTmpl = withoutFidelityText(bucketsTmpl)
		keysTmpl = withoutFidelityText(keysTmpl)
	}
	bucketSQL := buildTableSQL(bucketsTmpl, schema, name, pkExpr, o.Where)
	aggA, rowsA, err := queryBuckets(ctx, txA, bucketSQL, o.Ranges)
	if err != nil {
		return tr, fmt.Errorf("verify: %s on hub: %w", key, err)
	}
	aggB, rowsB, err := queryBuckets(ctx, txB, bucketSQL, o.Ranges)
	if err != nil {
		return tr, fmt.Errorf("verify: %s on node: %w", key, err)
	}
	tr.RowsA, tr.RowsB = rowsA, rowsB

	for i := 0; i < o.Ranges; i++ {
		a := aggA[i]
		b := aggB[i]
		if a.count == b.count && a.md5 == b.md5 {
			continue
		}
		rm := RangeMismatch{
			Range:  i,
			CountA: a.count,
			CountB: b.count,
			MD5A:   a.md5,
			MD5B:   b.md5,
		}
		low, high := a.low, a.high
		if a.count == 0 {
			low, high = b.low, b.high
		}
		if low != "" {
			rm.KeyLow = json.RawMessage(low)
		}
		if high != "" {
			rm.KeyHigh = json.RawMessage(high)
		}
		tr.Ranges = append(tr.Ranges, rm)
	}

	if len(tr.Ranges) > 0 {
		keysSQL := buildTableSQL(keysTmpl, schema, name, pkExpr, o.Where)
		for _, rm := range tr.Ranges {
			if len(tr.Keys) >= MaxDifferingKeys {
				break
			}
			diffs, err := diffBucketKeys(ctx, txA, txB, keysSQL, o.Ranges, rm.Range, MaxDifferingKeys-len(tr.Keys))
			if err != nil {
				return tr, fmt.Errorf("verify: %s keys: %w", key, err)
			}
			tr.Keys = append(tr.Keys, diffs...)
		}
	}

	tr.Equal = tr.Error == "" && len(tr.Ranges) == 0
	return tr, nil
}

type bucketAgg struct {
	count int64
	low   string
	high  string
	md5   string
}

func queryBuckets(ctx context.Context, tx pgx.Tx, sqlText string, ranges int) (agg []bucketAgg, total int64, err error) {
	agg = make([]bucketAgg, ranges)
	rows, err := tx.Query(ctx, sqlText, ranges)
	if err != nil {
		return nil, 0, fmt.Errorf("read bucket checksums: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var bucket, count int64
		var low, high, md5 string
		if err := rows.Scan(&bucket, &count, &low, &high, &md5); err != nil {
			return nil, 0, fmt.Errorf("scan bucket checksum: %w", err)
		}
		if bucket < 0 || bucket >= int64(ranges) {
			return nil, 0, fmt.Errorf("bucket %d outside [0, %d)", bucket, ranges)
		}
		agg[int(bucket)] = bucketAgg{count: count, low: low, high: high, md5: md5}
		total += count
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read bucket checksums: %w", err)
	}
	return agg, total, nil
}

func buildPKExpr(pkCols []string) string {
	var b strings.Builder
	b.WriteString("jsonb_build_object(")
	for i, c := range pkCols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('\'')
		b.WriteString(strings.ReplaceAll(c, "'", "''"))
		b.WriteString("', t.")
		b.WriteString(pgx.Identifier{c}.Sanitize())
	}
	b.WriteByte(')')
	return b.String()
}

// hasFidelityText reports whether the database has hs_fx_text (migration 00007).
func hasFidelityText(ctx context.Context, tx pgx.Tx) (bool, error) {
	var ok bool
	if err := tx.QueryRow(ctx, sqlHasFidelityText).Scan(&ok); err != nil {
		return false, err
	}
	return ok, nil
}

// withoutFidelityText drops the hs_fx_text column from a verify template.
func withoutFidelityText(tmpl string) string {
	return strings.ReplaceAll(tmpl, "hs_fx_text(t)::text AS fx_text", "NULL::text AS fx_text")
}

func buildTableSQL(tmpl, schema, name, pkExpr, where string) string {
	whereClause := ""
	if w := strings.TrimSpace(where); w != "" {
		whereClause = "WHERE (" + w + ")"
	}
	// Single pass: a legal identifier may itself contain placeholder text such
	// as /*where*/, and must not be rewritten by a later replacement.
	return strings.NewReplacer(
		"/*table*/", pgx.Identifier{schema, name}.Sanitize(),
		"/*pk_expr*/", pkExpr,
		"/*where*/", whereClause,
	).Replace(tmpl)
}

type keyRow struct {
	pk  string
	md5 string
}

type keyIter struct {
	ctx    context.Context
	tx     pgx.Tx
	sql    string
	ranges int
	bucket int
	cursor *string
	buf    []keyRow
	idx    int
	done   bool
}

func (it *keyIter) next() (keyRow, bool, error) {
	for it.idx >= len(it.buf) {
		if it.done {
			return keyRow{}, false, nil
		}
		var cursorArg any
		if it.cursor != nil {
			cursorArg = *it.cursor
		}
		rows, err := it.tx.Query(it.ctx, it.sql, it.ranges, it.bucket, cursorArg, keyPageSize)
		if err != nil {
			return keyRow{}, false, fmt.Errorf("read bucket keys: %w", err)
		}
		buf := it.buf[:0]
		for rows.Next() {
			var r keyRow
			if err := rows.Scan(&r.pk, &r.md5); err != nil {
				rows.Close()
				return keyRow{}, false, fmt.Errorf("scan bucket key: %w", err)
			}
			buf = append(buf, r)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return keyRow{}, false, fmt.Errorf("read bucket keys: %w", err)
		}
		rows.Close()
		it.buf = buf
		it.idx = 0
		if len(buf) == 0 {
			it.done = true
			return keyRow{}, false, nil
		}
		last := buf[len(buf)-1].pk
		it.cursor = &last
		if len(buf) < keyPageSize {
			it.done = true
		}
	}
	r := it.buf[it.idx]
	it.idx++
	return r, true, nil
}

func diffBucketKeys(ctx context.Context, txA, txB pgx.Tx, sqlText string, ranges, bucket, limit int) ([]KeyDiff, error) {
	if limit <= 0 {
		return nil, nil
	}
	itA := &keyIter{ctx: ctx, tx: txA, sql: sqlText, ranges: ranges, bucket: bucket}
	itB := &keyIter{ctx: ctx, tx: txB, sql: sqlText, ranges: ranges, bucket: bucket}

	a, aOK, err := itA.next()
	if err != nil {
		return nil, err
	}
	b, bOK, err := itB.next()
	if err != nil {
		return nil, err
	}
	var out []KeyDiff
	add := func(pk, reason string) {
		out = append(out, KeyDiff{PK: json.RawMessage(pk), Reason: reason})
	}
	for len(out) < limit && (aOK || bOK) {
		switch {
		case aOK && !bOK:
			add(a.pk, ReasonOnlyHub)
			a, aOK, err = itA.next()
		case !aOK && bOK:
			add(b.pk, ReasonOnlyNode)
			b, bOK, err = itB.next()
		case a.pk == b.pk:
			if a.md5 != b.md5 {
				add(a.pk, ReasonChanged)
			}
			a, aOK, err = itA.next()
			if err == nil {
				b, bOK, err = itB.next()
			}
		case a.pk < b.pk:
			add(a.pk, ReasonOnlyHub)
			a, aOK, err = itA.next()
		default:
			add(b.pk, ReasonOnlyNode)
			b, bOK, err = itB.next()
		}
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
