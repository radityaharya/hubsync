package sim

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/load"
)

type Violation struct {
	Invariant string
	Detail    string
}

type Invariant interface {
	Name() string // "I1_spoke_rows_on_hub" ...
	Check(ctx context.Context, w *World) ([]Violation, error)
}

// Invariants returns the 7 invariants of spec §12 in fixed order. I4 and I6
// remain M3 stubs until relay and last-write-wins land.
func Invariants() []Invariant {
	return []Invariant{
		namedInvariant{name: "I1_spoke_rows_on_hub", check: checkI1},
		namedInvariant{name: "I2_hub_rows_on_spokes", check: checkI2},
		namedInvariant{name: "I3_shared_tables_identical", check: checkI3},
		// TODO(M3): each receiver applied each channel's transactions in the origin's commit order, each transaction whole.
		stubInvariant{name: "I4_commit_order_whole_txn"},
		namedInvariant{name: "I5_no_stuck_batch", check: checkI5},
		// TODO(M3): hs_conflict_log explains every LWW decision.
		stubInvariant{name: "I6_conflict_log_explains_lww"},
		namedInvariant{name: "I7_old_partitions_droppable", check: checkI7},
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

type stubInvariant struct {
	name string
}

func (s stubInvariant) Name() string { return s.name }

func (s stubInvariant) Check(ctx context.Context, w *World) ([]Violation, error) {
	return nil, nil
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

func sourceClause(table, filter, nodeID string) (from, where string, err error) {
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
	from += ", LATERAL (SELECT to_jsonb(t) AS row_data, NULL::jsonb AS pk, 'I'::text AS op) AS o"
	where = " WHERE (" + rewritten + ")"
	return from, where, nil
}

func buildDigestSQL(table string, pkCols []string, filter, nodeID string) (string, error) {
	from, where, err := sourceClause(table, filter, nodeID)
	if err != nil {
		return "", err
	}
	pk := keyJSONExpr("t", pkCols)
	return fmt.Sprintf(
		"SELECT count(*)::bigint, coalesce(md5(string_agg(md5(to_jsonb(t)::text), '' ORDER BY %s)), '') FROM %s%s",
		pk, from, where), nil
}

func buildKeySQL(table string, pkCols []string, filter, nodeID string) (string, error) {
	from, where, err := sourceClause(table, filter, nodeID)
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
	var vs []Violation
	for _, node := range nodes {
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

func loadPartitions(ctx context.Context, pool *pgxpool.Pool) ([]partitionRef, error) {
	var out []partitionRef
	err := withReadTx(ctx, pool, func(tx pgx.Tx) error {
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
		return nil, err
	}
	return out, nil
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
	if len(nodes) == 0 || w.Clock == nil {
		return nil, nil
	}
	now := w.Clock.Now().UTC()
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	var vs []Violation
	for _, node := range nodes {
		parts, err := loadPartitions(ctx, node.Pool)
		if err != nil {
			return nil, fmt.Errorf("sim: I7 partitions on %s: %w", node.ID, err)
		}
		for _, p := range parts {
			day, ok := partitionDay(p.parent, p.child)
			if !ok {
				continue
			}
			// At least one full day in the past (UTC): the whole day ended
			// before today's UTC date.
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
