package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/db"
	sqlfs "hubsync/sql"
)

var (
	// ErrTombstoneRetentionInvalid is returned when --older-than is not positive.
	ErrTombstoneRetentionInvalid = errors.New("admin: lww purge-tombstones: --older-than must be positive")
	// ErrTombstoneNotHub is returned when purge-tombstones runs on a spoke.
	ErrTombstoneNotHub = errors.New("admin: lww purge-tombstones requires the hub database")

	adminLWWTablesSQL      = sqlfs.Must("admin_lww_tables.sql")
	adminLWWPeerCursorsSQL = sqlfs.Must("admin_lww_peer_cursors.sql")
	adminLWWApplyingOnSQL  = sqlfs.Must("admin_lww_applying_on.sql")
	adminLWWIdentitySQL    = sqlfs.Must("admin_rewind_local_identity.sql")
	adminLWWPinStringsSQL  = sqlfs.Must("admin_lww_pin_strings.sql")
)

// defaultMaxOutboxAge mirrors the hub.max_outbox_age default when the caller
// does not supply one (the CLI passes cfg.Hub.MaxOutboxAge).
const defaultMaxOutboxAge = 168 * time.Hour

// PurgeTombstonesOptions controls PurgeTombstones.
type PurgeTombstonesOptions struct {
	OlderThan time.Duration
	Confirm   bool // false = dry run (default)
	By        string
	Clock     clock.Clock
	// MaxOutboxAge marks disabled/blocked store peers whose last_seen (or
	// created_at) is older than now minus this duration as stale. A stale peer
	// still holds the floor unless its acked cursor is below
	// purge_watermark:<channel>, which forces a delivery-gap load before
	// incremental delivery resumes. Zero selects defaultMaxOutboxAge (168h).
	MaxOutboxAge time.Duration
}

// PurgeTombstonesResult reports tombstone candidates and what was done.
type PurgeTombstonesResult struct {
	Scanned     int
	WouldDelete int
	Deleted     int64
	Refused     int
	Refusals    map[string]int // reason -> count
}

type lwwTableRef struct {
	name    string
	schema  string
	table   string
	channel string
	pkCols  []string
}

type tombstoneCandidate struct {
	table     lwwTableRef
	pk        string
	deletedAt time.Time
	updatedAt time.Time
	updatedBy string
}

// PurgeTombstones hard-deletes LWW tombstones older than OlderThan only when
// every store peer that still expects incremental delivery has passed the hub
// commit that carried the deletion: active peers always count; disabled and
// blocked peers count while within MaxOutboxAge, and a stale one still counts
// unless its cursor is below purge_watermark:<channel> so the cutter will
// force a needs_load before it can consume incremental rows (needs_load and
// loading peers take a fresh snapshot and never count). It refuses (skips and
// counts) rows whose deletion commit cannot be proven from retained
// hs_outbox/hs_txn history, or whose deletion commit is still ahead of a
// counted peer's acked cursor. It is a dry run
// unless Confirm is true. Deletes run in one transaction with
// hubsync.applying='on', so capture triggers do not emit them and the
// hs_lww_nodelete trigger allows them.
func PurgeTombstones(ctx context.Context, pool *pgxpool.Pool, opts PurgeTombstonesOptions) (PurgeTombstonesResult, error) {
	if opts.OlderThan <= 0 {
		return PurgeTombstonesResult{}, ErrTombstoneRetentionInvalid
	}
	if pool == nil {
		return PurgeTombstonesResult{}, errors.New("admin: lww purge-tombstones: nil pool")
	}
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	now := opts.Clock.Now().UTC()
	cutoff := now.Add(-opts.OlderThan)
	maxOutboxAge := opts.MaxOutboxAge
	if maxOutboxAge <= 0 {
		maxOutboxAge = defaultMaxOutboxAge
	}
	floorCutoff := now.Add(-maxOutboxAge)
	res := PurgeTombstonesResult{Refusals: make(map[string]int)}

	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		res = PurgeTombstonesResult{Refusals: make(map[string]int)}

		if _, err := tx.Exec(ctx, adminLWWPinStringsSQL); err != nil {
			return fmt.Errorf("pin standard_conforming_strings: %w", err)
		}

		var localNode string
		var hasHubNode, hasHubCursor bool
		if err := tx.QueryRow(ctx, adminLWWIdentitySQL).
			Scan(&localNode, &hasHubNode, &hasHubCursor); err != nil {
			return fmt.Errorf("identify local node: %w", err)
		}
		if localNode != "hub" {
			return fmt.Errorf("%w: local node is %q", ErrTombstoneNotHub, localNode)
		}

		tables, err := loadLWWTableRefs(ctx, tx)
		if err != nil {
			return err
		}
		type peerBound struct {
			hasPeers bool
			minAcked int64
			blocker  string
		}
		bounds := make(map[string]peerBound)
		boundFor := func(channel string) (peerBound, error) {
			if b, ok := bounds[channel]; ok {
				return b, nil
			}
			b := peerBound{minAcked: int64(^uint64(0) >> 1)}
			rows, err := tx.Query(ctx, adminLWWPeerCursorsSQL, channel, localNode, floorCutoff)
			if err != nil {
				return b, fmt.Errorf("read peer cursors for channel %s: %w", channel, err)
			}
			for rows.Next() {
				var peer string
				var acked int64
				if err := rows.Scan(&peer, &acked); err != nil {
					rows.Close()
					return b, fmt.Errorf("scan peer cursor: %w", err)
				}
				if !b.hasPeers || acked < b.minAcked {
					b.minAcked = acked
					b.blocker = peer
				}
				b.hasPeers = true
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return b, fmt.Errorf("read peer cursors for channel %s: %w", channel, err)
			}
			rows.Close()
			bounds[channel] = b
			return b, nil
		}

		refuse := func(reason string) {
			res.Refused++
			res.Refusals[reason]++
		}

		var safe []tombstoneCandidate
		for _, tbl := range tables {
			deleteCommitSQL, err := buildTombstoneDeleteCommitSQL(tbl)
			if err != nil {
				return fmt.Errorf("build deletion-commit proof for %s: %w", tbl.name, err)
			}
			candidates, err := loadTombstoneCandidates(ctx, tx, tbl, cutoff)
			if err != nil {
				return err
			}
			for _, cand := range candidates {
				res.Scanned++
				var commitNo *int64
				if err := tx.QueryRow(ctx, deleteCommitSQL,
					cand.table.name, cand.pk, cand.updatedAt, cand.updatedBy).Scan(&commitNo); err != nil {
					return fmt.Errorf("find deletion commit for %s: %w", cand.table.name, err)
				}
				if commitNo == nil {
					refuse("delete_commit_not_retained")
					continue
				}
				bound, err := boundFor(cand.table.channel)
				if err != nil {
					return err
				}
				if bound.hasPeers && bound.minAcked < *commitNo {
					refuse("peer_unacked:" + bound.blocker)
					continue
				}
				safe = append(safe, cand)
			}
		}
		res.WouldDelete = len(safe)
		if !opts.Confirm || len(safe) == 0 {
			return nil
		}
		if _, err := tx.Exec(ctx, adminLWWApplyingOnSQL); err != nil {
			return fmt.Errorf("set applying on: %w", err)
		}
		for _, cand := range safe {
			stmt, err := buildTombstoneDeleteSQL(cand.table)
			if err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, stmt, cand.pk, cutoff, cand.updatedAt, cand.updatedBy)
			if err != nil {
				return fmt.Errorf("delete tombstone from %s: %w", cand.table.name, err)
			}
			res.Deleted += tag.RowsAffected()
		}
		return nil
	})
	if err != nil {
		return PurgeTombstonesResult{}, fmt.Errorf("admin: lww purge-tombstones: %w", err)
	}
	if opts.Confirm && res.Deleted > 0 {
		slog.Default().Warn("admin: lww purge-tombstones",
			"by", opts.By,
			"older_than", opts.OlderThan.String(),
			"deleted", res.Deleted,
			"refused", res.Refused)
	}
	return res, nil
}

func loadLWWTableRefs(ctx context.Context, tx pgx.Tx) ([]lwwTableRef, error) {
	rows, err := tx.Query(ctx, adminLWWTablesSQL)
	if err != nil {
		return nil, fmt.Errorf("read LWW tables: %w", err)
	}
	defer rows.Close()
	var out []lwwTableRef
	for rows.Next() {
		var r lwwTableRef
		if err := rows.Scan(&r.name, &r.channel, &r.pkCols); err != nil {
			return nil, fmt.Errorf("scan LWW table: %w", err)
		}
		schema, name, err := parseTableName(r.name)
		if err != nil {
			return nil, fmt.Errorf("LWW table %q: %w", r.name, err)
		}
		r.schema, r.table = schema, name
		if len(r.pkCols) == 0 {
			pk, err := catalogPKCols(ctx, tx, r.name)
			if err != nil {
				return nil, err
			}
			r.pkCols = pk
		}
		if len(r.pkCols) == 0 {
			return nil, fmt.Errorf("LWW table %s has no primary key columns", r.name)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read LWW tables: %w", err)
	}
	return out, nil
}

// buildTombstoneDeleteCommitSQL finds the latest hub commit that carried a
// tombstone's deletion. The candidate pk is rendered in the admin session's
// TimeZone while the retained outbox pk was rendered when captured, so
// timestamptz (and other non-canonical text) keys cannot be compared as JSON
// text; decode both sides to the table's primary-key column types instead,
// keeping JSON-null jsonb keys as the JSON null literal via apply.PKColExpr.
func buildTombstoneDeleteCommitSQL(tbl lwwTableRef) (string, error) {
	if len(tbl.pkCols) == 0 {
		return "", errors.New("table has no primary key columns")
	}
	quoted := pgx.Identifier{tbl.schema, tbl.table}.Sanitize()
	matches := make([]string, 0, len(tbl.pkCols))
	for _, col := range tbl.pkCols {
		matches = append(matches, fmt.Sprintf("%s = %s",
			apply.PKColExpr("r_outbox", col, "o.pk"),
			apply.PKColExpr("r_candidate", col, "$2::jsonb")))
	}
	return fmt.Sprintf(`WITH proof AS MATERIALIZED (
  SELECT o.pk, o.day, o.txid, o.channel
    FROM hs_outbox o
   WHERE o.table_name = $1
     AND o.row_data->>'deleted_at' IS NOT NULL
     AND (o.row_data->>'updated_at')::timestamptz = $3::timestamptz
     AND o.row_data->>'updated_by' = $4
)
SELECT max(t.commit_no)::bigint
  FROM proof o
  JOIN hs_txn t ON t.day = o.day AND t.txid = o.txid AND t.channel = o.channel
 CROSS JOIN jsonb_populate_record(NULL::%s, o.pk) AS r_outbox
 CROSS JOIN jsonb_populate_record(NULL::%s, $2::jsonb) AS r_candidate
 WHERE %s
   AND t.commit_no IS NOT NULL`,
		quoted, quoted, strings.Join(matches, " AND ")), nil
}

func buildTombstoneCandidatesSQL(tbl lwwTableRef) string {
	quoted := pgx.Identifier{tbl.schema, tbl.table}.Sanitize()
	var keyParts, orderParts []string
	for _, col := range tbl.pkCols {
		q := pgx.Identifier{col}.Sanitize()
		lit := quoteSQLString(col)
		keyParts = append(keyParts, lit, "t."+q)
		orderParts = append(orderParts, "t."+q)
	}
	return fmt.Sprintf(`SELECT jsonb_build_object(%s)::text, t.deleted_at, t.updated_at, t.updated_by
  FROM %s AS t
 WHERE t.deleted_at IS NOT NULL
   AND t.deleted_at < $1::timestamptz
 ORDER BY %s`, strings.Join(keyParts, ", "), quoted, strings.Join(orderParts, ", "))
}

func loadTombstoneCandidates(ctx context.Context, tx pgx.Tx, tbl lwwTableRef, cutoff time.Time) ([]tombstoneCandidate, error) {
	rows, err := tx.Query(ctx, buildTombstoneCandidatesSQL(tbl), cutoff)
	if err != nil {
		return nil, fmt.Errorf("read tombstones of %s: %w", tbl.name, err)
	}
	defer rows.Close()
	var out []tombstoneCandidate
	for rows.Next() {
		c := tombstoneCandidate{table: tbl}
		if err := rows.Scan(&c.pk, &c.deletedAt, &c.updatedAt, &c.updatedBy); err != nil {
			return nil, fmt.Errorf("scan tombstone of %s: %w", tbl.name, err)
		}
		if !json.Valid([]byte(c.pk)) {
			return nil, fmt.Errorf("tombstone pk of %s is not valid JSON", tbl.name)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read tombstones of %s: %w", tbl.name, err)
	}
	return out, nil
}

func buildTombstoneDeleteSQL(tbl lwwTableRef) (string, error) {
	if len(tbl.pkCols) == 0 {
		return "", errors.New("table has no primary key columns")
	}
	quoted := pgx.Identifier{tbl.schema, tbl.table}.Sanitize()
	var left, right []string
	for _, col := range tbl.pkCols {
		q := pgx.Identifier{col}.Sanitize()
		left = append(left, "t."+q)
		right = append(right, apply.PKColExpr("r", col, "$1::jsonb"))
	}
	return fmt.Sprintf(`DELETE FROM %s AS t
 USING jsonb_populate_record(NULL::%s, $1::jsonb) AS r
 WHERE (%s) = (%s)
   AND t.deleted_at < $2::timestamptz
   AND t.updated_at = $3::timestamptz
   AND t.updated_by = $4`,
		quoted, quoted, strings.Join(left, ", "), strings.Join(right, ", ")), nil
}

// SortedTombstoneRefusalReasons returns refusal reasons in deterministic order.
func SortedTombstoneRefusalReasons(m map[string]int) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
