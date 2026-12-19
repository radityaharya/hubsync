package sim

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/load"
	"hubsync/internal/route"
)

type Violation struct {
	Invariant string
	Detail    string
}

type Invariant interface {
	Name() string // "I1_spoke_rows_on_hub" ...
	Check(ctx context.Context, w *World) ([]Violation, error)
}

// LWWClockSkewBound is the documented clock skew bound (spec §10): NTP keeps
// nodes within 2 s and an alert fires above it. The LWW convergence invariant
// enforces exact shared-table convergence while node clocks stay inside this
// bound; skew beyond it is itself reported as a violation rather than silently
// tolerated.
const LWWClockSkewBound = 2 * time.Second

// Invariants returns the 7 invariants of spec §12 in fixed order plus the
// LWW convergence check added for clock-skew simulations.
func Invariants() []Invariant {
	return []Invariant{
		namedInvariant{name: "I1_spoke_rows_on_hub", check: checkI1},
		namedInvariant{name: "I2_hub_rows_on_spokes", check: checkI2},
		namedInvariant{name: "I3_shared_tables_identical", check: checkI3},
		namedInvariant{name: "I4_commit_order_whole_txn", check: checkI4},
		namedInvariant{name: "I5_no_stuck_batch", check: checkI5},
		namedInvariant{name: "I6_conflict_log_explains_lww", check: checkI6},
		namedInvariant{name: "I7_old_partitions_droppable", check: checkI7},
		namedInvariant{name: "I8_lww_convergence", check: checkI8},
	}
}

type namedInvariant struct {
	name  string
	check func(context.Context, *World) ([]Violation, error)
}

func (n namedInvariant) Name() string { return n.name }

func (n namedInvariant) Check(ctx context.Context, w *World) ([]Violation, error) {
	return n.check(ctx, w)
}

var rrReadOnly = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}

func withReadTx(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) error {
	return db.InTxOpts(ctx, pool, rrReadOnly, fn)
}

type tableInfo struct {
	Name    string
	Channel string
	PKCols  []string
}

type routeInfo struct {
	Table     string
	FromGroup string
	ToGroup   string
	Filter    string
	LWW       bool
}

type controlInfo struct {
	Tables map[string]tableInfo
	Order  []string
	Routes []routeInfo
}

func loadControl(ctx context.Context, pool *pgxpool.Pool) (controlInfo, error) {
	ctl := controlInfo{Tables: make(map[string]tableInfo)}
	err := withReadTx(ctx, pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, invTablesSQL)
		if err != nil {
			return fmt.Errorf("read hs_table: %w", err)
		}
		for rows.Next() {
			var t tableInfo
			if err := rows.Scan(&t.Name, &t.Channel, &t.PKCols); err != nil {
				rows.Close()
				return fmt.Errorf("scan hs_table: %w", err)
			}
			if len(t.PKCols) == 0 {
				pk, err := catalogPKCols(ctx, tx, t.Name)
				if err != nil {
					rows.Close()
					return err
				}
				t.PKCols = pk
			}
			ctl.Tables[t.Name] = t
			ctl.Order = append(ctl.Order, t.Name)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("read hs_table rows: %w", err)
		}
		rows.Close()
		sort.Strings(ctl.Order)

		routes, err := tx.Query(ctx, invRoutesSQL)
		if err != nil {
			return fmt.Errorf("read hs_route: %w", err)
		}
		defer routes.Close()
		for routes.Next() {
			var r routeInfo
			if err := routes.Scan(&r.Table, &r.FromGroup, &r.ToGroup, &r.Filter, &r.LWW); err != nil {
				return fmt.Errorf("scan hs_route: %w", err)
			}
			ctl.Routes = append(ctl.Routes, r)
		}
		if err := routes.Err(); err != nil {
			return fmt.Errorf("read hs_route rows: %w", err)
		}
		return nil
	})
	if err != nil {
		return controlInfo{}, fmt.Errorf("sim: load control tables: %w", err)
	}
	return ctl, nil
}

func catalogPKCols(ctx context.Context, tx pgx.Tx, table string) ([]string, error) {
	schema, name, err := load.SplitTableName(table)
	if err != nil {
		return nil, fmt.Errorf("sim: %w", err)
	}
	rows, err := tx.Query(ctx, invCatalogPKSQL, schema, name)
	if err != nil {
		return nil, fmt.Errorf("sim: read catalog pk for %s: %w", table, err)
	}
	defer rows.Close()
	var pk []string
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return nil, fmt.Errorf("sim: scan catalog pk for %s: %w", table, err)
		}
		pk = append(pk, col)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sim: read catalog pk rows for %s: %w", table, err)
	}
	return pk, nil
}

func (c controlInfo) pkFor(table string) ([]string, error) {
	t, ok := c.Tables[table]
	if !ok {
		return nil, fmt.Errorf("table %s is not in hs_table", table)
	}
	if len(t.PKCols) == 0 {
		return nil, fmt.Errorf("table %s has no primary key columns in hs_table", table)
	}
	return t.PKCols, nil
}

func tablesWithRoute(ctl controlInfo, match func(routeInfo) bool) []string {
	seen := make(map[string]bool)
	for _, r := range ctl.Routes {
		if match(r) {
			seen[r.Table] = true
		}
	}
	var out []string
	for _, table := range ctl.Order {
		if seen[table] {
			out = append(out, table)
		}
	}
	return out
}

// keyJSONExpr builds jsonb_build_object('col', alias."col", ...).
func keyJSONExpr(alias string, cols []string) string {
	parts := make([]string, 0, len(cols)*2)
	for _, col := range cols {
		lit := "'" + strings.ReplaceAll(col, "'", "''") + "'"
		parts = append(parts, lit, alias+"."+pgx.Identifier{col}.Sanitize())
	}
	return "jsonb_build_object(" + strings.Join(parts, ", ") + ")"
}

func tableFromClause(table string) (string, error) {
	schema, name, err := load.SplitTableName(table)
	if err != nil {
		return "", fmt.Errorf("sim: %w", err)
	}
	return pgx.Identifier{schema, name}.Sanitize() + " AS t", nil
}

func sourceClause(table string, pkCols []string, filter, nodeID string) (from, where string, err error) {
	from, err = tableFromClause(table)
	if err != nil {
		return "", "", err
	}
	if strings.TrimSpace(filter) == "" {
		return from, "", nil
	}
	rewritten, err := load.RewriteFilter(filter, nodeID)
	if err != nil {
		return "", "", fmt.Errorf("sim: evaluate filter for %s: %w", table, err)
	}
	pkExpr := "'{}'::jsonb"
	if len(pkCols) > 0 {
		pkExpr = keyJSONExpr("t", pkCols)
	}
	from += ", LATERAL (SELECT to_jsonb(t) AS row_data, " + pkExpr + " AS pk, 'I'::text AS op) AS o"
	where = " WHERE (" + rewritten + ")"
	return from, where, nil
}

func buildDigestSQL(table string, pkCols []string, filter, nodeID string) (string, error) {
	from, where, err := sourceClause(table, pkCols, filter, nodeID)
	if err != nil {
		return "", err
	}
	pk := keyJSONExpr("t", pkCols)
	return fmt.Sprintf(
		"SELECT count(*)::bigint, coalesce(md5(string_agg(md5(to_jsonb(t)::text), '' ORDER BY %s)), '') FROM %s%s",
		pk, from, where), nil
}

func buildKeySQL(table string, pkCols []string, filter, nodeID string) (string, error) {
	from, where, err := sourceClause(table, pkCols, filter, nodeID)
	if err != nil {
		return "", err
	}
	pk := keyJSONExpr("t", pkCols)
	return fmt.Sprintf(
		"SELECT k.pk, k.row_md5 FROM (SELECT (%s)::text AS pk, md5(to_jsonb(t)::text) AS row_md5 FROM %s%s) AS k ORDER BY k.pk COLLATE \"C\"",
		pk, from, where), nil
}

type tableDigest struct {
	Count int64
	MD5   string
}

func runDigest(ctx context.Context, pool *pgxpool.Pool, query string) (tableDigest, error) {
	var d tableDigest
	err := withReadTx(ctx, pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, query).Scan(&d.Count, &d.MD5); err != nil {
			return fmt.Errorf("digest query: %w", err)
		}
		return nil
	})
	if err != nil {
		return tableDigest{}, err
	}
	return d, nil
}

type keyRow struct {
	PK  string
	MD5 string
}

type keyIter interface {
	next() (keyRow, bool, error)
}

type sliceKeyIter struct {
	rows []keyRow
	i    int
}

func newSliceKeyIter(rows []keyRow) *sliceKeyIter {
	return &sliceKeyIter{rows: rows}
}

func (s *sliceKeyIter) next() (keyRow, bool, error) {
	if s.i >= len(s.rows) {
		return keyRow{}, false, nil
	}
	r := s.rows[s.i]
	s.i++
	return r, true, nil
}

type pgKeyIter struct {
	rows pgx.Rows
}

func (p *pgKeyIter) next() (keyRow, bool, error) {
	if !p.rows.Next() {
		if err := p.rows.Err(); err != nil {
			return keyRow{}, false, fmt.Errorf("read key rows: %w", err)
		}
		return keyRow{}, false, nil
	}
	var r keyRow
	if err := p.rows.Scan(&r.PK, &r.MD5); err != nil {
		return keyRow{}, false, fmt.Errorf("scan key row: %w", err)
	}
	return r, true, nil
}

func keyViolation(invariant, table, key, reason string) *Violation {
	return &Violation{
		Invariant: invariant,
		Detail:    fmt.Sprintf("table=%s key=%s reason=%s", table, key, reason),
	}
}

func firstSubsetViolation(invariant, table string, sub, sup keyIter) (*Violation, error) {
	subRow, subOK, err := sub.next()
	if err != nil {
		return nil, err
	}
	supRow, supOK, err := sup.next()
	if err != nil {
		return nil, err
	}
	for subOK {
		for supOK && supRow.PK < subRow.PK {
			supRow, supOK, err = sup.next()
			if err != nil {
				return nil, err
			}
		}
		switch {
		case !supOK || supRow.PK > subRow.PK:
			return keyViolation(invariant, table, subRow.PK, "missing on hub"), nil
		}
		if supRow.MD5 != subRow.MD5 {
			return keyViolation(invariant, table, subRow.PK, "differs on hub"), nil
		}
		subRow, subOK, err = sub.next()
		if err != nil {
			return nil, err
		}
		supRow, supOK, err = sup.next()
		if err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func firstEqualViolation(invariant, table, node string, want, got keyIter) (*Violation, error) {
	wantRow, wantOK, err := want.next()
	if err != nil {
		return nil, err
	}
	gotRow, gotOK, err := got.next()
	if err != nil {
		return nil, err
	}
	for wantOK || gotOK {
		switch {
		case wantOK && !gotOK:
			return keyViolation(invariant, table, wantRow.PK, "missing on "+node), nil
		case !wantOK && gotOK:
			return keyViolation(invariant, table, gotRow.PK, "unexpected on "+node), nil
		case wantRow.PK == gotRow.PK:
			if wantRow.MD5 != gotRow.MD5 {
				return keyViolation(invariant, table, wantRow.PK, "differs on "+node), nil
			}
			wantRow, wantOK, err = want.next()
			if err != nil {
				return nil, err
			}
			gotRow, gotOK, err = got.next()
			if err != nil {
				return nil, err
			}
		case wantRow.PK < gotRow.PK:
			return keyViolation(invariant, table, wantRow.PK, "missing on "+node), nil
		default:
			return keyViolation(invariant, table, gotRow.PK, "unexpected on "+node), nil
		}
	}
	return nil, nil
}

// compareTableStreams opens a REPEATABLE READ read-only transaction on each
// pool, streams the two ordered key/md5 queries side by side, and returns the
// first violation from fn. Rows are never accumulated in memory.
func compareTableStreams(
	ctx context.Context,
	poolA *pgxpool.Pool,
	queryA string,
	poolB *pgxpool.Pool,
	queryB string,
	fn func(a, b keyIter) (*Violation, error),
) (*Violation, error) {
	var out *Violation
	err := withReadTx(ctx, poolA, func(txA pgx.Tx) error {
		rowsA, err := txA.Query(ctx, queryA)
		if err != nil {
			return fmt.Errorf("query side A: %w", err)
		}
		defer rowsA.Close()
		return withReadTx(ctx, poolB, func(txB pgx.Tx) error {
			rowsB, err := txB.Query(ctx, queryB)
			if err != nil {
				return fmt.Errorf("query side B: %w", err)
			}
			defer rowsB.Close()
			v, err := fn(&pgKeyIter{rows: rowsA}, &pgKeyIter{rows: rowsB})
			if err != nil {
				return err
			}
			out = v
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

type nodeRef struct {
	ID    string
	Group string
	Pool  *pgxpool.Pool
	IsHub bool
}

func worldNodes(w *World) []nodeRef {
	if w == nil || w.Hub == nil || w.Hub.Pool == nil {
		return nil
	}
	nodes := []nodeRef{{ID: w.Hub.ID, Group: w.Hub.Group, Pool: w.Hub.Pool, IsHub: true}}
	for _, s := range w.Spokes {
		if s == nil || s.Pool == nil {
			continue
		}
		nodes = append(nodes, nodeRef{ID: s.ID, Group: s.Group, Pool: s.Pool})
	}
	return nodes
}

func checkI1(ctx context.Context, w *World) ([]Violation, error) {
	nodes := worldNodes(w)
	if len(nodes) == 0 || len(nodes) == 1 {
		return nil, nil
	}
	hub := nodes[0]
	ctl, err := loadControl(ctx, hub.Pool)
	if err != nil {
		return nil, err
	}
	tables := tablesWithRoute(ctl, func(r routeInfo) bool {
		return r.FromGroup == "store" && r.ToGroup == "hub"
	})
	var vs []Violation
	for _, table := range tables {
		pk, err := ctl.pkFor(table)
		if err != nil {
			return nil, fmt.Errorf("sim: I1: %w", err)
		}
		spokeSQL, err := buildKeySQL(table, pk, "", "")
		if err != nil {
			return nil, fmt.Errorf("sim: I1: %w", err)
		}
		hubSQL, err := buildKeySQL(table, pk, "", "")
		if err != nil {
			return nil, fmt.Errorf("sim: I1: %w", err)
		}
		for _, spoke := range nodes[1:] {
			spoke := spoke
			v, err := compareTableStreams(ctx, spoke.Pool, spokeSQL, hub.Pool, hubSQL,
				func(sub, sup keyIter) (*Violation, error) {
					return firstSubsetViolation("I1_spoke_rows_on_hub", table, sub, sup)
				})
			if err != nil {
				return nil, fmt.Errorf("sim: I1 table %s spoke %s: %w", table, spoke.ID, err)
			}
			if v != nil {
				v.Detail = "node=" + spoke.ID + " " + v.Detail
				vs = append(vs, *v)
			}
		}
	}
	return vs, nil
}

func checkI2(ctx context.Context, w *World) ([]Violation, error) {
	nodes := worldNodes(w)
	if len(nodes) == 0 || len(nodes) == 1 {
		return nil, nil
	}
	hub := nodes[0]
	ctl, err := loadControl(ctx, hub.Pool)
	if err != nil {
		return nil, err
	}
	var vs []Violation
	for _, spoke := range nodes[1:] {
		status, err := nodeStatus(ctx, hub.Pool, spoke.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("sim: I2 read status for %s: %w", spoke.ID, err)
		}
		if status != "active" {
			continue
		}
		group := spoke.Group
		if group == "" {
			group = "store"
		}
		routeByTable := make(map[string]routeInfo)
		for _, r := range ctl.Routes {
			if r.FromGroup == "hub" && r.ToGroup == group {
				routeByTable[r.Table] = r
			}
		}
		for _, table := range ctl.Order {
			r, ok := routeByTable[table]
			if !ok {
				continue
			}
			pk, err := ctl.pkFor(table)
			if err != nil {
				return nil, fmt.Errorf("sim: I2: %w", err)
			}
			hubDigestSQL, err := buildDigestSQL(table, pk, r.Filter, spoke.ID)
			if err != nil {
				return nil, fmt.Errorf("sim: I2: %w", err)
			}
			spokeDigestSQL, err := buildDigestSQL(table, pk, "", "")
			if err != nil {
				return nil, fmt.Errorf("sim: I2: %w", err)
			}
			dh, err := runDigest(ctx, hub.Pool, hubDigestSQL)
			if err != nil {
				return nil, fmt.Errorf("sim: I2 %s on hub: %w", table, err)
			}
			ds, err := runDigest(ctx, spoke.Pool, spokeDigestSQL)
			if err != nil {
				return nil, fmt.Errorf("sim: I2 %s on %s: %w", table, spoke.ID, err)
			}
			if dh == ds {
				continue
			}
			hubKeySQL, err := buildKeySQL(table, pk, r.Filter, spoke.ID)
			if err != nil {
				return nil, fmt.Errorf("sim: I2: %w", err)
			}
			spokeKeySQL, err := buildKeySQL(table, pk, "", "")
			if err != nil {
				return nil, fmt.Errorf("sim: I2: %w", err)
			}
			v, err := compareTableStreams(ctx, hub.Pool, hubKeySQL, spoke.Pool, spokeKeySQL,
				func(want, got keyIter) (*Violation, error) {
					return firstEqualViolation("I2_hub_rows_on_spokes", table, spoke.ID, want, got)
				})
			if err != nil {
				return nil, fmt.Errorf("sim: I2 table %s spoke %s: %w", table, spoke.ID, err)
			}
			if v == nil {
				return nil, fmt.Errorf("sim: I2 table %s spoke %s: digests differ (%d/%s vs %d/%s) but no key difference found",
					table, spoke.ID, dh.Count, dh.MD5, ds.Count, ds.MD5)
			}
			vs = append(vs, *v)
		}
	}
	return vs, nil
}

func checkI3(ctx context.Context, w *World) ([]Violation, error) {
	nodes := worldNodes(w)
	if len(nodes) == 0 || len(nodes) == 1 {
		return nil, nil
	}
	hub := nodes[0]
	ctl, err := loadControl(ctx, hub.Pool)
	if err != nil {
		return nil, err
	}
	lwwTables := tablesWithRoute(ctl, func(r routeInfo) bool { return r.LWW })
	var vs []Violation
	for _, table := range lwwTables {
		pk, err := ctl.pkFor(table)
		if err != nil {
			return nil, fmt.Errorf("sim: I3: %w", err)
		}
		hubDigestSQL, err := buildDigestSQL(table, pk, "", "")
		if err != nil {
			return nil, fmt.Errorf("sim: I3: %w", err)
		}
		ref, err := runDigest(ctx, hub.Pool, hubDigestSQL)
		if err != nil {
			return nil, fmt.Errorf("sim: I3 %s on hub: %w", table, err)
		}
		hubKeySQL, err := buildKeySQL(table, pk, "", "")
		if err != nil {
			return nil, fmt.Errorf("sim: I3: %w", err)
		}
		for _, node := range nodes[1:] {
			spokeDigestSQL, err := buildDigestSQL(table, pk, "", "")
			if err != nil {
				return nil, fmt.Errorf("sim: I3: %w", err)
			}
			got, err := runDigest(ctx, node.Pool, spokeDigestSQL)
			if err != nil {
				return nil, fmt.Errorf("sim: I3 %s on %s: %w", table, node.ID, err)
			}
			if ref == got {
				continue
			}
			spokeKeySQL, err := buildKeySQL(table, pk, "", "")
			if err != nil {
				return nil, fmt.Errorf("sim: I3: %w", err)
			}
			nodeID := node.ID
			v, err := compareTableStreams(ctx, hub.Pool, hubKeySQL, node.Pool, spokeKeySQL,
				func(want, got keyIter) (*Violation, error) {
					return firstEqualViolation("I3_shared_tables_identical", table, nodeID, want, got)
				})
			if err != nil {
				return nil, fmt.Errorf("sim: I3 table %s node %s: %w", table, node.ID, err)
			}
			if v == nil {
				return nil, fmt.Errorf("sim: I3 table %s node %s: digests differ but no key difference found", table, node.ID)
			}
			vs = append(vs, *v)
		}
	}
	return vs, nil
}

func nodeStatus(ctx context.Context, hubPool *pgxpool.Pool, nodeID string) (string, error) {
	var status string
	if err := hubPool.QueryRow(ctx, invNodeStatusSQL, nodeID).Scan(&status); err != nil {
		return "", err
	}
	return status, nil
}

func activeNodes(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	var out []string
	err := withReadTx(ctx, pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, invActiveNodesSQL)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return err
			}
			out = append(out, id)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func maxCommitByChannel(ctx context.Context, pool *pgxpool.Pool) (map[string]int64, error) {
	out := make(map[string]int64)
	err := withReadTx(ctx, pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, invChannelsMaxCommitSQL)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var channel string
			var maxNo int64
			if err := rows.Scan(&channel, &maxNo); err != nil {
				return err
			}
			out[channel] = maxNo
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func cursorAcked(ctx context.Context, pool *pgxpool.Pool, peer, channel string) (int64, error) {
	var acked int64
	err := withReadTx(ctx, pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, invCursorAckedSQL, peer, channel).Scan(&acked)
		if errors.Is(err, pgx.ErrNoRows) {
			acked = 0
			return nil
		}
		return err
	})
	if err != nil {
		return 0, err
	}
	return acked, nil
}

func routedChannelsFor(ctl controlInfo, fromGroup, toGroup string) map[string]bool {
	out := make(map[string]bool)
	for _, r := range ctl.Routes {
		if r.FromGroup != fromGroup || r.ToGroup != toGroup {
			continue
		}
		if t, ok := ctl.Tables[r.Table]; ok && t.Channel != "" {
			out[t.Channel] = true
		}
	}
	return out
}

func checkI5(ctx context.Context, w *World) ([]Violation, error) {
	nodes := worldNodes(w)
	if len(nodes) == 0 {
		return nil, nil
	}
	hub := nodes[0]
	ctl, err := loadControl(ctx, hub.Pool)
	if err != nil {
		return nil, err
	}
	var hubPeers []string
	hubPeers, err = activeNodes(ctx, hub.Pool)
	if err != nil {
		return nil, fmt.Errorf("sim: I5 active nodes: %w", err)
	}
	// Check every spoke before the hub. Once the workload has stopped no spoke
	// commits new transactions, so a spoke's max commit and its acked cursor
	// are stable. If all spokes are acked, the hub has applied and acked their
	// transactions; checking the hub last therefore also sees every relay the
	// hub created. Checking the hub first can race a hub apply that commits
	// between the hub check and the spokes' checks and return clean too early,
	// before other stores have pulled the relayed row.
	order := make([]nodeRef, 0, len(nodes))
	order = append(order, nodes[1:]...)
	order = append(order, nodes[0])
	var vs []Violation
	for _, node := range order {
		node := node
		type batchRow struct {
			id, peer, channel, status string
			fromNo, toNo              int64
		}
		err := withReadTx(ctx, node.Pool, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, invOpenBatchesSQL)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var b batchRow
				if err := rows.Scan(&b.id, &b.peer, &b.channel, &b.status, &b.fromNo, &b.toNo); err != nil {
					return err
				}
				vs = append(vs, Violation{
					Invariant: "I5_no_stuck_batch",
					Detail: fmt.Sprintf("node=%s table=hs_batch key=%s peer=%s channel=%s status=%s",
						node.ID, b.id, b.peer, b.channel, b.status),
				})
			}
			return rows.Err()
		})
		if err != nil {
			return nil, fmt.Errorf("sim: I5 open batches on %s: %w", node.ID, err)
		}

		maxByChannel, err := maxCommitByChannel(ctx, node.Pool)
		if err != nil {
			return nil, fmt.Errorf("sim: I5 max commit on %s: %w", node.ID, err)
		}
		peers := []string{"hub"}
		peerGroup := "hub"
		if node.IsHub {
			peers = hubPeers
			peerGroup = "store"
		}
		if len(peers) == 0 {
			continue
		}
		fromGroup := node.Group
		if fromGroup == "" {
			if node.IsHub {
				fromGroup = "hub"
			} else {
				fromGroup = "store"
			}
		}
		routed := routedChannelsFor(ctl, fromGroup, peerGroup)
		for _, peer := range peers {
			for channel, maxNo := range maxByChannel {
				if maxNo <= 0 || !routed[channel] {
					continue
				}
				acked, err := cursorAcked(ctx, node.Pool, peer, channel)
				if err != nil {
					return nil, fmt.Errorf("sim: I5 cursor %s/%s on %s: %w", peer, channel, node.ID, err)
				}
				if acked < maxNo {
					vs = append(vs, Violation{
						Invariant: "I5_no_stuck_batch",
						Detail: fmt.Sprintf("node=%s table=hs_cursor key=%s/%s acked_no=%d max_commit_no=%d",
							node.ID, peer, channel, acked, maxNo),
					})
				}
			}
		}
	}
	return vs, nil
}

type partitionRef struct {
	parent string
	child  string
}

func loadPartitions(ctx context.Context, pool *pgxpool.Pool) ([]partitionRef, time.Time, error) {
	var out []partitionRef
	var today time.Time
	err := withReadTx(ctx, pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, invTodaySQL).Scan(&today); err != nil {
			return fmt.Errorf("read database utc date: %w", err)
		}
		rows, err := tx.Query(ctx, invPartitionsSQL)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var p partitionRef
			if err := rows.Scan(&p.parent, &p.child); err != nil {
				return err
			}
			out = append(out, p)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, time.Time{}, err
	}
	today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)
	return out, today, nil
}

func partitionDay(parent, child string) (time.Time, bool) {
	if !strings.HasPrefix(child, parent+"_") {
		return time.Time{}, false
	}
	digits := strings.TrimPrefix(child, parent+"_")
	if len(digits) != 8 {
		return time.Time{}, false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return time.Time{}, false
		}
	}
	day, err := time.ParseInLocation("20060102", digits, time.UTC)
	if err != nil {
		return time.Time{}, false
	}
	return day, true
}

func notDroppableReason(ctx context.Context, node nodeRef, day time.Time) (string, error) {
	endOfDay := day.AddDate(0, 0, 1)
	var openOld bool
	err := withReadTx(ctx, node.Pool, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, invOldOpenTxSQL, endOfDay).Scan(&openOld)
	})
	if err != nil {
		return "", fmt.Errorf("check open transactions: %w", err)
	}
	if openOld {
		return "open transaction started before end of day", nil
	}

	type txnDayRow struct {
		channel   string
		nullCount int64
		maxCommit int64
	}
	var rows []txnDayRow
	err = withReadTx(ctx, node.Pool, func(tx pgx.Tx) error {
		r, err := tx.Query(ctx, invTxnDaySQL, day)
		if err != nil {
			return err
		}
		defer r.Close()
		for r.Next() {
			var row txnDayRow
			if err := r.Scan(&row.channel, &row.nullCount, &row.maxCommit); err != nil {
				return err
			}
			rows = append(rows, row)
		}
		return r.Err()
	})
	if err != nil {
		return "", fmt.Errorf("read hs_txn day %s: %w", day.Format("2006-01-02"), err)
	}
	if len(rows) == 0 {
		return "", nil
	}

	peers := []string{"hub"}
	if node.IsHub {
		peers, err = activeNodes(ctx, node.Pool)
		if err != nil {
			return "", fmt.Errorf("read active nodes: %w", err)
		}
	}
	for _, row := range rows {
		if row.nullCount > 0 {
			return fmt.Sprintf("channel %s has a transaction with null commit_no", row.channel), nil
		}
		if len(peers) == 0 {
			if row.maxCommit > 0 {
				return fmt.Sprintf("channel %s max_commit_no=%d has no active peer", row.channel, row.maxCommit), nil
			}
			continue
		}
		var minAcked int64
		for i, peer := range peers {
			acked, err := cursorAcked(ctx, node.Pool, peer, row.channel)
			if err != nil {
				return "", fmt.Errorf("read cursor %s/%s: %w", peer, row.channel, err)
			}
			if i == 0 || acked < minAcked {
				minAcked = acked
			}
		}
		if row.maxCommit > minAcked {
			return fmt.Sprintf("channel %s max_commit_no=%d exceeds min_acked_no=%d",
				row.channel, row.maxCommit, minAcked), nil
		}
	}
	return "", nil
}

func checkI7(ctx context.Context, w *World) ([]Violation, error) {
	nodes := worldNodes(w)
	if len(nodes) == 0 {
		return nil, nil
	}
	var vs []Violation
	for _, node := range nodes {
		parts, today, err := loadPartitions(ctx, node.Pool)
		if err != nil {
			return nil, fmt.Errorf("sim: I7 partitions on %s: %w", node.ID, err)
		}
		for _, p := range parts {
			day, ok := partitionDay(p.parent, p.child)
			if !ok {
				continue
			}
			// At least one full day in the past (UTC) according to the
			// database's clock, which also stamps hs_txn.day and the
			// partitions themselves: the whole day ended before today's UTC
			// date.
			if !day.Before(today) {
				continue
			}
			reason, err := notDroppableReason(ctx, node, day)
			if err != nil {
				return nil, fmt.Errorf("sim: I7 day %s on %s: %w", day.Format("2006-01-02"), node.ID, err)
			}
			if reason == "" {
				continue
			}
			vs = append(vs, Violation{
				Invariant: "I7_old_partitions_droppable",
				Detail: fmt.Sprintf("node=%s table=%s key=%s day=%s reason=%s",
					node.ID, p.parent, p.child, day.Format("2006-01-02"), reason),
			})
		}
	}
	return vs, nil
}

type appliedBatch struct {
	peer      string
	batchID   string
	appliedAt time.Time
	channel   string
	fromNo    int64
	toNo      int64
	senderID  string
}

type senderBatchRange struct {
	batchID string
	fromNo  int64
	toNo    int64
	status  string
}

type i4GroupKey struct {
	receiver string
	sender   string
	channel  string
}

func i4Violation(receiver, peer, channel, batchID, prevBatchID string) Violation {
	detail := fmt.Sprintf("node=%s peer=%s channel=%s batch=%s", receiver, peer, channel, batchID)
	if prevBatchID != "" {
		detail += " prev_batch=" + prevBatchID
	}
	return Violation{Invariant: "I4_commit_order_whole_txn", Detail: detail}
}

func loadAppliedBatches(ctx context.Context, pool *pgxpool.Pool) ([]appliedBatch, error) {
	var out []appliedBatch
	err := withReadTx(ctx, pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, invAppliedBatchesSQL)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var a appliedBatch
			if err := rows.Scan(&a.peer, &a.batchID, &a.appliedAt); err != nil {
				return err
			}
			out = append(out, a)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func loadSenderBatch(ctx context.Context, pool *pgxpool.Pool, batchID string) (appliedBatch, string, string, error) {
	var b appliedBatch
	var txnCount int
	var status string
	var createdAt time.Time
	err := withReadTx(ctx, pool, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, invSenderBatchSQL, batchID).Scan(
			&b.channel, &b.peer, &b.fromNo, &b.toNo, &txnCount, &status, &createdAt)
	})
	if err != nil {
		return appliedBatch{}, "", "", err
	}
	return b, status, b.channel, nil
}

func loadSenderTxnNos(ctx context.Context, pool *pgxpool.Pool, channel string) (map[int64]bool, error) {
	out := make(map[int64]bool)
	err := withReadTx(ctx, pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, invSenderTxnNosSQL, channel)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var no int64
			if err := rows.Scan(&no); err != nil {
				return err
			}
			out[no] = true
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func loadSenderBatches(ctx context.Context, pool *pgxpool.Pool, peer, channel string) ([]senderBatchRange, error) {
	var out []senderBatchRange
	err := withReadTx(ctx, pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, invSenderBatchesSQL, peer, channel)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var b senderBatchRange
			if err := rows.Scan(&b.batchID, &b.fromNo, &b.toNo, &b.status); err != nil {
				return err
			}
			out = append(out, b)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

type senderCursor struct {
	channel string
	ackedNo int64
}

func loadSenderCursors(ctx context.Context, pool *pgxpool.Pool, peer string) ([]senderCursor, error) {
	var out []senderCursor
	err := withReadTx(ctx, pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, invSenderCursorsSQL, peer)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var c senderCursor
			if err := rows.Scan(&c.channel, &c.ackedNo); err != nil {
				return err
			}
			out = append(out, c)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func firstNonEmptyBatch(ctx context.Context, sender nodeRef, receiverID, channel string, router *route.Router, batches []senderBatchRange, fromNo, toNo int64) (string, error) {
	for _, b := range batches {
		if b.fromNo < fromNo || b.toNo > toNo || b.toNo <= b.fromNo {
			continue
		}
		n, err := routedRowsForBatch(ctx, sender, receiverID, channel, router, b)
		if err != nil {
			return "", err
		}
		if n > 0 {
			return b.batchID, nil
		}
	}
	return "", nil
}

// rangesCover reports whether the sender's acked, empty-routed batches bridge
// start..end with no hole. A batch that routed zero rows to this receiver is
// acked by the sender without a receiver hs_applied_batch row; a batch that
// routed rows and is missing from the receiver is a violation.
func rangesCover(batches []senderBatchRange, start, end int64, isEmpty func(senderBatchRange) (bool, error)) (bool, error) {
	if start == end {
		return true, nil
	}
	if start > end {
		return false, nil
	}
	cur := start
	for steps := 0; cur < end && steps <= len(batches); steps++ {
		advanced := false
		for _, b := range batches {
			if b.fromNo != cur || b.status != "acked" {
				continue
			}
			if b.toNo > end || b.toNo <= cur {
				continue
			}
			empty, err := isEmpty(b)
			if err != nil {
				return false, err
			}
			if !empty {
				return false, nil
			}
			cur = b.toNo
			advanced = true
			break
		}
		if !advanced {
			return false, nil
		}
	}
	return cur == end, nil
}

func routedRowsForBatch(ctx context.Context, sender nodeRef, receiverID, channel string, router *route.Router, b senderBatchRange) (int64, error) {
	query := invBatchRoutedSQL
	args := []any{channel, b.fromNo, b.toNo}
	if sender.IsHub {
		if router == nil {
			return 0, errors.New("missing router for hub sender")
		}
		pred, predArgs, err := router.Predicate(receiverID, channel)
		if err != nil {
			return 0, err
		}
		query = strings.Replace(invBatchRoutedSQL, "/* routing_predicate */", pred, 1)
		args = append(args, predArgs...)
	}
	var n int64
	err := withReadTx(ctx, sender.Pool, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, query, args...).Scan(&n)
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

func checkI4(ctx context.Context, w *World) ([]Violation, error) {
	nodes := worldNodes(w)
	if len(nodes) == 0 {
		return nil, nil
	}
	byID := make(map[string]nodeRef, len(nodes))
	for _, n := range nodes {
		byID[n.ID] = n
	}
	var vs []Violation
	groups := make(map[i4GroupKey][]appliedBatch)
	for _, receiver := range nodes {
		applied, err := loadAppliedBatches(ctx, receiver.Pool)
		if err != nil {
			return nil, fmt.Errorf("sim: I4 applied batches on %s: %w", receiver.ID, err)
		}
		for _, a := range applied {
			sender, ok := byID[a.peer]
			if !ok {
				vs = append(vs, i4Violation(receiver.ID, a.peer, "?", a.batchID, ""))
				continue
			}
			info, _, channel, err := loadSenderBatch(ctx, sender.Pool, a.batchID)
			if errors.Is(err, pgx.ErrNoRows) {
				vs = append(vs, i4Violation(receiver.ID, a.peer, "?", a.batchID, ""))
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("sim: I4 sender batch %s on %s: %w", a.batchID, sender.ID, err)
			}
			if info.peer != receiver.ID {
				vs = append(vs, i4Violation(receiver.ID, a.peer, channel, a.batchID, ""))
				continue
			}
			a.channel = channel
			a.fromNo = info.fromNo
			a.toNo = info.toNo
			a.senderID = sender.ID
			key := i4GroupKey{receiver: receiver.ID, sender: sender.ID, channel: channel}
			groups[key] = append(groups[key], a)
		}
	}

	keys := make([]i4GroupKey, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].receiver != keys[j].receiver {
			return keys[i].receiver < keys[j].receiver
		}
		if keys[i].sender != keys[j].sender {
			return keys[i].sender < keys[j].sender
		}
		return keys[i].channel < keys[j].channel
	})
	txnCache := make(map[string]map[int64]bool)
	senderBatchesCache := make(map[string][]senderBatchRange)
	routers := make(map[string]*route.Router)
	for _, key := range keys {
		entries := groups[key]
		sort.SliceStable(entries, func(i, j int) bool {
			if !entries[i].appliedAt.Equal(entries[j].appliedAt) {
				return entries[i].appliedAt.Before(entries[j].appliedAt)
			}
			if entries[i].fromNo != entries[j].fromNo {
				return entries[i].fromNo < entries[j].fromNo
			}
			return entries[i].batchID < entries[j].batchID
		})
		sender := byID[key.sender]
		txKey := key.sender + "\x00" + key.channel
		nos, ok := txnCache[txKey]
		if !ok {
			var err error
			nos, err = loadSenderTxnNos(ctx, sender.Pool, key.channel)
			if err != nil {
				return nil, fmt.Errorf("sim: I4 commit numbers on %s/%s: %w", sender.ID, key.channel, err)
			}
			txnCache[txKey] = nos
		}
		bKey := key.sender + "\x00" + key.receiver + "\x00" + key.channel
		allBatches, ok := senderBatchesCache[bKey]
		if !ok {
			var err error
			allBatches, err = loadSenderBatches(ctx, sender.Pool, key.receiver, key.channel)
			if err != nil {
				return nil, fmt.Errorf("sim: I4 sender batches on %s/%s/%s: %w", sender.ID, key.receiver, key.channel, err)
			}
			senderBatchesCache[bKey] = allBatches
		}

		router := routers[key.sender]
		if sender.IsHub && router == nil {
			router = route.NewRouter(sender.Pool)
			if err := router.Refresh(ctx); err != nil {
				return nil, fmt.Errorf("sim: I4 router refresh on %s: %w", sender.ID, err)
			}
			routers[key.sender] = router
		}
		emptyCache := make(map[string]bool)
		emptyLookup := func(b senderBatchRange) (bool, error) {
			cacheKey := fmt.Sprintf("%s|%d|%d", b.batchID, b.fromNo, b.toNo)
			if v, ok := emptyCache[cacheKey]; ok {
				return v, nil
			}
			n, err := routedRowsForBatch(ctx, sender, key.receiver, key.channel, router, b)
			if err != nil {
				return false, err
			}
			emptyCache[cacheKey] = n == 0
			return n == 0, nil
		}
		var prev *appliedBatch
		for i := range entries {
			cur := &entries[i]
			if cur.fromNo < 0 || cur.toNo <= cur.fromNo {
				vs = append(vs, i4Violation(key.receiver, cur.peer, key.channel, cur.batchID, ""))
				prev = cur
				continue
			}
			if !nos[cur.toNo] {
				vs = append(vs, i4Violation(key.receiver, cur.peer, key.channel, cur.batchID, ""))
			}
			if cur.fromNo != 0 && !nos[cur.fromNo] {
				prevID := ""
				if prev != nil {
					prevID = prev.batchID
				}
				vs = append(vs, i4Violation(key.receiver, cur.peer, key.channel, cur.batchID, prevID))
			}
			if prev == nil {
				covered, err := rangesCover(allBatches, 0, cur.fromNo, emptyLookup)
				if err != nil {
					return nil, fmt.Errorf("sim: I4 routed rows on %s/%s: %w", sender.ID, key.channel, err)
				}
				if !covered {
					vs = append(vs, i4Violation(key.receiver, cur.peer, key.channel, cur.batchID, ""))
				}
			} else {
				switch {
				case cur.fromNo <= prev.fromNo:
					vs = append(vs, i4Violation(key.receiver, cur.peer, key.channel, cur.batchID, prev.batchID))
				case cur.fromNo < prev.toNo:
					vs = append(vs, i4Violation(key.receiver, cur.peer, key.channel, cur.batchID, prev.batchID))
				case cur.fromNo > prev.toNo:
					covered, err := rangesCover(allBatches, prev.toNo, cur.fromNo, emptyLookup)
					if err != nil {
						return nil, fmt.Errorf("sim: I4 routed rows on %s/%s: %w", sender.ID, key.channel, err)
					}
					if !covered {
						vs = append(vs, i4Violation(key.receiver, cur.peer, key.channel, cur.batchID, prev.batchID))
					}
				}
			}
			prev = cur
		}
		acked, err := cursorAcked(ctx, sender.Pool, key.receiver, key.channel)
		if err != nil {
			return nil, fmt.Errorf("sim: I4 cursor on %s/%s: %w", sender.ID, key.channel, err)
		}
		if len(entries) > 0 && acked > entries[len(entries)-1].toNo {
			last := entries[len(entries)-1]
			covered, err := rangesCover(allBatches, last.toNo, acked, emptyLookup)
			if err != nil {
				return nil, fmt.Errorf("sim: I4 routed rows on %s/%s: %w", sender.ID, key.channel, err)
			}
			if !covered {
				vs = append(vs, i4Violation(key.receiver, last.peer, key.channel, last.batchID, ""))
			}
		}
	}

	// Channels with an acked prefix but no applied batches at all must consist
	// only of empty-routed sender batches.
	for _, receiver := range nodes {
		for _, sender := range nodes {
			if sender.ID == receiver.ID {
				continue
			}
			cursors, err := loadSenderCursors(ctx, sender.Pool, receiver.ID)
			if err != nil {
				return nil, fmt.Errorf("sim: I4 cursors on %s for %s: %w", sender.ID, receiver.ID, err)
			}
			for _, c := range cursors {
				key := i4GroupKey{receiver: receiver.ID, sender: sender.ID, channel: c.channel}
				if _, ok := groups[key]; ok {
					continue
				}
				router := routers[sender.ID]
				if sender.IsHub && router == nil {
					router = route.NewRouter(sender.Pool)
					if err := router.Refresh(ctx); err != nil {
						return nil, fmt.Errorf("sim: I4 router refresh on %s: %w", sender.ID, err)
					}
					routers[sender.ID] = router
				}
				allBatches, err := loadSenderBatches(ctx, sender.Pool, receiver.ID, c.channel)
				if err != nil {
					return nil, fmt.Errorf("sim: I4 sender batches on %s/%s/%s: %w", sender.ID, receiver.ID, c.channel, err)
				}
				emptyCache := make(map[string]bool)
				emptyLookup := func(b senderBatchRange) (bool, error) {
					cacheKey := fmt.Sprintf("%s|%d|%d", b.batchID, b.fromNo, b.toNo)
					if v, ok := emptyCache[cacheKey]; ok {
						return v, nil
					}
					n, err := routedRowsForBatch(ctx, sender, receiver.ID, c.channel, router, b)
					if err != nil {
						return false, err
					}
					emptyCache[cacheKey] = n == 0
					return n == 0, nil
				}
				covered, err := rangesCover(allBatches, 0, c.ackedNo, emptyLookup)
				if err != nil {
					return nil, fmt.Errorf("sim: I4 routed rows on %s/%s: %w", sender.ID, c.channel, err)
				}
				if !covered {
					batchID, err := firstNonEmptyBatch(ctx, sender, receiver.ID, c.channel, router, allBatches, 0, c.ackedNo)
					if err != nil {
						return nil, fmt.Errorf("sim: I4 routed rows on %s/%s: %w", sender.ID, c.channel, err)
					}
					peer := sender.ID
					if sender.IsHub {
						peer = "hub"
					}
					vs = append(vs, i4Violation(receiver.ID, peer, c.channel, batchID, ""))
				}
			}
		}
	}
	return vs, nil
}

type lwwVersion struct {
	updatedAt time.Time
	updatedBy string
}

type lwwVersionJSON struct {
	UpdatedAt json.RawMessage `json:"updated_at"`
	UpdatedBy json.RawMessage `json:"updated_by"`
}

func parseLWWVersion(raw []byte) (lwwVersion, error) {
	var obj lwwVersionJSON
	if err := json.Unmarshal(raw, &obj); err != nil {
		return lwwVersion{}, fmt.Errorf("parse lww row json: %w", err)
	}
	if len(obj.UpdatedAt) == 0 || bytes.Equal(bytes.TrimSpace(obj.UpdatedAt), []byte("null")) {
		return lwwVersion{}, errors.New("missing updated_at")
	}
	var atStr string
	if err := json.Unmarshal(obj.UpdatedAt, &atStr); err != nil {
		return lwwVersion{}, fmt.Errorf("parse updated_at: %w", err)
	}
	at, err := time.Parse(time.RFC3339Nano, atStr)
	if err != nil {
		return lwwVersion{}, fmt.Errorf("parse updated_at time: %w", err)
	}
	if len(obj.UpdatedBy) == 0 || bytes.Equal(bytes.TrimSpace(obj.UpdatedBy), []byte("null")) {
		return lwwVersion{}, errors.New("missing updated_by")
	}
	var by string
	if err := json.Unmarshal(obj.UpdatedBy, &by); err != nil {
		return lwwVersion{}, fmt.Errorf("parse updated_by: %w", err)
	}
	return lwwVersion{updatedAt: at, updatedBy: by}, nil
}

// lwwDecision is an independent implementation of the spec §8 last-write-wins
// rule: timestamp first, then updated_by in unsigned byte order (COLLATE "C").
func lwwDecision(local, incoming lwwVersion) string {
	switch {
	case incoming.updatedAt.After(local.updatedAt):
		return "incoming_won"
	case incoming.updatedAt.Before(local.updatedAt):
		return "local_won"
	case bytes.Compare([]byte(incoming.updatedBy), []byte(local.updatedBy)) > 0:
		return "incoming_won"
	default:
		return "local_won"
	}
}

func lwwVersionAtLeast(final, incoming lwwVersion) bool {
	if final.updatedAt.After(incoming.updatedAt) {
		return true
	}
	if final.updatedAt.Before(incoming.updatedAt) {
		return false
	}
	return bytes.Compare([]byte(final.updatedBy), []byte(incoming.updatedBy)) >= 0
}

type conflictLogRow struct {
	id       int64
	table    string
	pk       string
	origin   string
	decision string
	localRow []byte
	incoming []byte
}

func i6Violation(nodeID, table, pk, decision string) Violation {
	return Violation{
		Invariant: "I6_conflict_log_explains_lww",
		Detail: fmt.Sprintf("node=%s table=%s key=%s decision=%s",
			nodeID, table, pk, decision),
	}
}

func buildRowByPKSQL(table string, pkCols []string) (string, error) {
	from, err := tableFromClause(table)
	if err != nil {
		return "", err
	}
	tableIdent := strings.TrimSuffix(from, " AS t")
	if tableIdent == from {
		return "", fmt.Errorf("unexpected table clause %q", from)
	}
	left := make([]string, len(pkCols))
	right := make([]string, len(pkCols))
	for i, col := range pkCols {
		q := pgx.Identifier{col}.Sanitize()
		left[i] = "t." + q
		right[i] = "r." + q
	}
	return fmt.Sprintf(
		"SELECT to_jsonb(t)::text FROM %s WHERE (%s) = (SELECT %s FROM jsonb_populate_record(NULL::%s, $1::jsonb) AS r)",
		from, strings.Join(left, ", "), strings.Join(right, ", "), tableIdent), nil
}

func checkI6(ctx context.Context, w *World) ([]Violation, error) {
	nodes := worldNodes(w)
	if len(nodes) == 0 {
		return nil, nil
	}
	ctl, err := loadControl(ctx, nodes[0].Pool)
	if err != nil {
		return nil, err
	}
	lwwTables := make(map[string]bool)
	for _, r := range ctl.Routes {
		if r.LWW {
			lwwTables[r.Table] = true
		}
	}
	var vs []Violation
	for _, node := range nodes {
		node := node
		err := withReadTx(ctx, node.Pool, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, invConflictLogSQL)
			if err != nil {
				return fmt.Errorf("read hs_conflict_log: %w", err)
			}
			var conflicts []conflictLogRow
			for rows.Next() {
				var c conflictLogRow
				var localRaw, incomingRaw string
				if err := rows.Scan(&c.id, &c.table, &c.pk, &c.origin, &c.decision, &localRaw, &incomingRaw); err != nil {
					rows.Close()
					return fmt.Errorf("scan hs_conflict_log: %w", err)
				}
				c.localRow = []byte(localRaw)
				c.incoming = []byte(incomingRaw)
				conflicts = append(conflicts, c)
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return fmt.Errorf("read hs_conflict_log: %w", err)
			}
			rows.Close()

			for _, c := range conflicts {
				if !lwwTables[c.table] {
					vs = append(vs, i6Violation(node.ID, c.table, c.pk, c.decision))
					continue
				}
				local, lerr := parseLWWVersion(c.localRow)
				incoming, ierr := parseLWWVersion(c.incoming)
				if lerr != nil || ierr != nil {
					vs = append(vs, i6Violation(node.ID, c.table, c.pk, c.decision))
					continue
				}
				if got := lwwDecision(local, incoming); got != c.decision {
					vs = append(vs, i6Violation(node.ID, c.table, c.pk, c.decision))
					continue
				}
				if c.decision != "incoming_won" {
					continue
				}
				pkCols, err := ctl.pkFor(c.table)
				if err != nil {
					vs = append(vs, i6Violation(node.ID, c.table, c.pk, c.decision))
					continue
				}
				query, err := buildRowByPKSQL(c.table, pkCols)
				if err != nil {
					return fmt.Errorf("build final row query for %s: %w", c.table, err)
				}
				var finalRaw string
				found := true
				if err := tx.QueryRow(ctx, query, c.pk).Scan(&finalRaw); err != nil {
					if errors.Is(err, pgx.ErrNoRows) {
						found = false
					} else {
						return fmt.Errorf("read final row for %s: %w", c.table, err)
					}
				}
				if !found {
					vs = append(vs, i6Violation(node.ID, c.table, c.pk, c.decision))
					continue
				}
				final, ferr := parseLWWVersion([]byte(finalRaw))
				if ferr != nil || !lwwVersionAtLeast(final, incoming) {
					vs = append(vs, i6Violation(node.ID, c.table, c.pk, c.decision))
				}
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("sim: I6 on %s: %w", node.ID, err)
		}
	}
	return vs, nil
}

// checkI8 verifies last-write-wins convergence across all nodes and enforces
// the documented clock-skew bound. Shared rows must be byte-identical once the
// system is quiescent; clock skew within LWWClockSkewBound is allowed (the
// LWW rule decides the winner deterministically), while skew larger than the
// bound is reported as a violation instead of being tolerated.
func checkI8(ctx context.Context, w *World) ([]Violation, error) {
	nodes := worldNodes(w)
	if len(nodes) == 0 || len(nodes) == 1 {
		return nil, nil
	}
	hub := nodes[0]
	ctl, err := loadControl(ctx, hub.Pool)
	if err != nil {
		return nil, err
	}
	lwwTables := tablesWithRoute(ctl, func(r routeInfo) bool { return r.LWW })
	if len(lwwTables) == 0 {
		return nil, nil
	}
	var vs []Violation
	if w != nil {
		if skew := w.MaxAbsClockSkew(); skew > LWWClockSkewBound {
			vs = append(vs, Violation{
				Invariant: "I8_lww_convergence",
				Detail: fmt.Sprintf("clock_skew=%s bound=%s exceeds documented LWW bound",
					skew, LWWClockSkewBound),
			})
		}
	}
	for _, table := range lwwTables {
		pk, err := ctl.pkFor(table)
		if err != nil {
			return nil, fmt.Errorf("sim: I8: %w", err)
		}
		hubDigestSQL, err := buildDigestSQL(table, pk, "", "")
		if err != nil {
			return nil, fmt.Errorf("sim: I8: %w", err)
		}
		ref, err := runDigest(ctx, hub.Pool, hubDigestSQL)
		if err != nil {
			return nil, fmt.Errorf("sim: I8 %s on hub: %w", table, err)
		}
		hubKeySQL, err := buildKeySQL(table, pk, "", "")
		if err != nil {
			return nil, fmt.Errorf("sim: I8: %w", err)
		}
		for _, node := range nodes[1:] {
			nodeDigestSQL, err := buildDigestSQL(table, pk, "", "")
			if err != nil {
				return nil, fmt.Errorf("sim: I8: %w", err)
			}
			got, err := runDigest(ctx, node.Pool, nodeDigestSQL)
			if err != nil {
				return nil, fmt.Errorf("sim: I8 %s on %s: %w", table, node.ID, err)
			}
			if ref == got {
				continue
			}
			nodeKeySQL, err := buildKeySQL(table, pk, "", "")
			if err != nil {
				return nil, fmt.Errorf("sim: I8: %w", err)
			}
			nodeID := node.ID
			v, err := compareTableStreams(ctx, hub.Pool, hubKeySQL, node.Pool, nodeKeySQL,
				func(want, got keyIter) (*Violation, error) {
					return firstEqualViolation("I8_lww_convergence", table, nodeID, want, got)
				})
			if err != nil {
				return nil, fmt.Errorf("sim: I8 table %s node %s: %w", table, node.ID, err)
			}
			if v == nil {
				return nil, fmt.Errorf("sim: I8 table %s node %s: digests differ but no key difference found", table, node.ID)
			}
			vs = append(vs, *v)
		}
	}
	return vs, nil
}

// CaptureCompleteness checks that hub and spoke tables agree after quiescence
// (spec §12 invariants I1, I2, I3 and the LWW convergence bound). It is the
// checker used by the adversarial capture-completeness scenarios.
func CaptureCompleteness(ctx context.Context, w *World) ([]Violation, error) {
	invs := []Invariant{
		namedInvariant{name: "I1_spoke_rows_on_hub", check: checkI1},
		namedInvariant{name: "I2_hub_rows_on_spokes", check: checkI2},
		namedInvariant{name: "I3_shared_tables_identical", check: checkI3},
		namedInvariant{name: "I8_lww_convergence", check: checkI8},
	}
	return checkInvariants(ctx, w, invs)
}
