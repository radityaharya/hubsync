package apply

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

// Relay (spec section 8): on the hub, after the data steps, the applier copies
// the relay rows of each relay table into hs_outbox with their original origin
// and calls hs_register once per channel touched, so the hub transaction takes
// the hub commit ticket.
//
// Non-LWW tables normally relay each collapsed staged row (last change per
// primary key) verbatim: op, pk, row_data and origin exactly as capture would
// have written them, except the row is inserted by the applier rather than by a
// trigger.
// A non-LWW table with a secondary unique or exclusion constraint is applied
// sequentially (intermediate states can matter, for example a unique-value
// swap), so its whole staged stream is relayed in commit/seq order instead of
// being collapsed; the receiving store's sequential path replays the same
// states.
//
// LWW tables relay rows whose incoming version took effect with their original
// origin; when an incoming row loses at the hub (local_won), the hub's winning
// row is relayed with origin = the hub node id so the sender converges. The
// relayed row_data is always the post-apply local row (to_jsonb of the final
// row in the table, passed through hs_fx_merge so it carries the same value
// fidelity as a captured row), which is what the hub actually holds after
// apply. The test for "the incoming row took effect" still compares plain
// to_jsonb on both sides on purpose: the incoming row is rebuilt by
// jsonb_populate_record, which turns a JSON null into SQL NULL, so comparing
// merged rows would call every such row a local win. The plain compare is
// blind to -0, a JSON null and an XML declaration on both sides alike, which
// only matters for a tie in version, where the contents are taken to be equal. Deletes
// on LWW tables are rejected by the apply step itself, so no LWW delete can be
// relayed.

const storeNodeGroup = "store"

var (
	relayTableChannelSQL = sqlfs.Must("apply_relay_table_channel.sql")
	relayRoutesSQL       = sqlfs.Must("apply_relay_routes.sql")
	relayInsertSQL       = sqlfs.Must("apply_relay_insert.sql")
	relayStreamSQL       = sqlfs.Must("apply_relay_stream.sql")
	relayRegisterSQL     = sqlfs.Must("apply_relay_register.sql")
	relayMaxTxnRowsSQL   = sqlfs.Must("apply_relay_max_txn_rows.sql")
)

type relayRoute struct {
	fromGroup string
	toGroup   string
}

// isRelayRoute reports whether a route row makes its table a relay table:
// the hub relays a store->store route (spec section 6).
func isRelayRoute(fromGroup, toGroup string) bool {
	return fromGroup == storeNodeGroup && toGroup == storeNodeGroup
}

func anyRelayRoute(routes []relayRoute) bool {
	for _, r := range routes {
		if isRelayRoute(r.fromGroup, r.toGroup) {
			return true
		}
	}
	return false
}

// relayChannelForTable reads the table's channel from hs_table.
func relayChannelForTable(ctx context.Context, tx pgx.Tx, tableName string) (string, error) {
	var channel string
	if err := tx.QueryRow(ctx, relayTableChannelSQL, tableName).Scan(&channel); err != nil {
		return "", fmt.Errorf("apply: read table channel: %w", err)
	}
	return channel, nil
}

// relayRouteForTable reports whether an enabled store->store route exists for
// the table.
func relayRouteForTable(ctx context.Context, tx pgx.Tx, tableName string) (bool, error) {
	rows, err := tx.Query(ctx, relayRoutesSQL, tableName)
	if err != nil {
		return false, fmt.Errorf("apply: read relay routes: %w", err)
	}
	defer rows.Close()
	var routes []relayRoute
	for rows.Next() {
		var r relayRoute
		if err := rows.Scan(&r.fromGroup, &r.toGroup); err != nil {
			return false, fmt.Errorf("apply: scan relay route: %w", err)
		}
		routes = append(routes, r)
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("apply: read relay routes: %w", err)
	}
	return anyRelayRoute(routes), nil
}

type relayCount struct {
	channel string
	table   string
	rows    int64
}

// applyRelay writes relay rows for every relay table present in hs_stage and
// registers each channel once. It must run inside the apply transaction after
// the data steps.
func (a *Applier) applyRelay(ctx context.Context, tx pgx.Tx) ([]relayCount, error) {
	if !a.relay {
		return nil, nil
	}
	tables, err := stagedTables(ctx, tx)
	if err != nil {
		return nil, err
	}

	channelRows := make(map[string]int64)
	channelBytes := make(map[string]int64)
	var counts []relayCount
	for _, name := range tables {
		meta, err := a.metaFor(ctx, tx, name)
		if err != nil {
			return nil, err
		}
		if !meta.Relay {
			continue
		}
		if meta.channel == "" {
			return nil, fmt.Errorf("apply: relay table %s has no channel", name)
		}
		stmt := string(relayInsertSQL)
		if meta.LWW {
			stmt = buildLWWRelaySQL(meta)
		} else if meta.secondaryConstraint {
			// The hub applied this table sequentially because a secondary
			// unique or exclusion constraint makes intermediate states matter
			// (for example a swap of two unique values). Collapsing to the last
			// change per key would drop the intermediate states the receiver
			// needs to replay the same sequence; relay the whole staged stream.
			stmt = string(relayStreamSQL)
		} else if meta.pkTyped {
			stmt = buildRelaySQL(meta)
		}
		var n, bytes int64
		if err := tx.QueryRow(ctx, stmt, name, meta.channel).Scan(&n, &bytes); err != nil {
			return nil, fmt.Errorf("apply: relay table %s: %w", name, err)
		}
		if n == 0 {
			continue
		}
		channelRows[meta.channel] += n
		channelBytes[meta.channel] += bytes
		counts = append(counts, relayCount{channel: meta.channel, table: name, rows: n})
	}
	if len(counts) == 0 {
		return nil, nil
	}

	channels := make([]string, 0, len(channelRows))
	for channel := range channelRows {
		channels = append(channels, channel)
	}
	sort.Strings(channels)

	var maxRows int64
	if err := tx.QueryRow(ctx, relayMaxTxnRowsSQL).Scan(&maxRows); err != nil {
		return nil, fmt.Errorf("apply: read max_txn_rows: %w", err)
	}
	var total int64
	for _, channel := range channels {
		n := channelRows[channel]
		if n > maxRows {
			return nil, fmt.Errorf("%w: relayed %d rows in channel %s exceeds max_txn_rows %d",
				wire.ErrApplyFailed, n, channel, maxRows)
		}
		total += n
	}
	if total > maxRows {
		return nil, fmt.Errorf("%w: relayed %d rows exceeds max_txn_rows %d",
			wire.ErrApplyFailed, total, maxRows)
	}
	for _, channel := range channels {
		n := channelRows[channel]
		if n == 0 {
			continue
		}
		if _, err := tx.Exec(ctx, relayRegisterSQL, channel, n, channelBytes[channel]); err != nil {
			return nil, fmt.Errorf("apply: register relayed rows for channel %s: %w", channel, err)
		}
	}
	return counts, nil
}

// buildLWWRelaySQL builds the per-table relay insert for a last-write-wins
// table. A key whose incoming row took effect (post-apply local version equals
// the incoming version and content) is relayed with its original origin, so
// ordinary rows never go back to their origin. A key whose incoming row lost
// at the hub (local_won: local version is greater, or equal with different
// content) relays the hub's winning row with origin = the hub node id, so the
// sender receives the winning row and converges. row_data is always the
// post-apply local row.
func buildLWWRelaySQL(m *tableMeta) string {
	keySelects := make([]string, len(m.pkCols))
	pkLeft := make([]string, len(m.pkCols))
	pkRight := make([]string, len(m.pkCols))
	for i, c := range m.pkCols {
		q := m.pkQuoted[i]
		keySelects[i] = fidelityColExpr("r", c, "l.row_data") + fmt.Sprintf(" AS k%d", i)
		pkLeft[i] = "t." + q
		pkRight[i] = fmt.Sprintf("i.k%d", i)
	}
	return fmt.Sprintf(`WITH last AS (
  %s
), inc AS (
  SELECT l.origin, l.table_name, l.op, l.pk, l.commit_no, l.seq,
         r.updated_at, r.updated_by, to_jsonb(r) AS inc_row, %s
    FROM last l, LATERAL jsonb_populate_record(NULL::%s, l.row_data) r
), relayed AS (
  SELECT i.commit_no, i.seq, i.origin, i.table_name, i.op, i.pk, hs_fx_merge(t, to_jsonb(t)) AS row_data, 0 AS branch
    FROM inc i
    JOIN %s t ON (%s) = (%s)
   WHERE i.op <> 'D'
     AND t.updated_at = i.updated_at
     AND t.updated_by COLLATE "C" = i.updated_by COLLATE "C"
     AND to_jsonb(t) IS NOT DISTINCT FROM i.inc_row
  UNION ALL
  SELECT i.commit_no, i.seq,
         coalesce(nullif(current_setting('hubsync.node_id', true), ''), 'hub'),
         i.table_name, 'U', i.pk, hs_fx_merge(t, to_jsonb(t)), 1
    FROM inc i
    JOIN %s t ON (%s) = (%s)
   WHERE i.op <> 'D'
     AND ((t.updated_at, t.updated_by COLLATE "C") > (i.updated_at, i.updated_by COLLATE "C")
          OR ((t.updated_at, t.updated_by COLLATE "C") = (i.updated_at, i.updated_by COLLATE "C")
              AND to_jsonb(t) IS DISTINCT FROM i.inc_row))
),
ins AS (
INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
SELECT $2, origin, table_name, op, pk, row_data
  FROM relayed
 ORDER BY commit_no, seq, branch
RETURNING pg_column_size(row_data) AS sz
)
SELECT count(*)::bigint, coalesce(sum(sz), 0)::bigint FROM ins`,
		m.stageCollapse().lwwLastPerKey("origin", "table_name", "op", "pk", "row_data", "commit_no", "seq"),
		strings.Join(keySelects, ", "),
		m.quoted,
		m.quoted,
		strings.Join(pkLeft, ", "),
		strings.Join(pkRight, ", "),
		m.quoted,
		strings.Join(pkLeft, ", "),
		strings.Join(pkRight, ", "))
}
