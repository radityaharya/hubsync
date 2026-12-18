//go:build integration

package hub_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	"hubsync/internal/hub"
	"hubsync/internal/janitor"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

func TestHub_Hello_BlockedAndDisabledPreserveLastSeenAndSchemaVersion(t *testing.T) {
	ctx := context.Background()
	for _, status := range []string{"disabled", "blocked"} {
		t.Run(status+"_preserves_old_last_seen", func(t *testing.T) {
			env := newTestEnv(t)
			token := "token-" + status
			insertNode(t, env.pool, "store1", "store", status, hub.HashToken(token))

			oldSeen := env.clk.T.Add(-10 * 24 * time.Hour)
			const oldSchema = 10
			if _, err := env.pool.Exec(ctx,
				`UPDATE hs_node SET last_seen = $1, schema_version = $2 WHERE node_id = 'store1'`,
				oldSeen, oldSchema); err != nil {
				t.Fatalf("seed hs_node: %v", err)
			}

			rec := doHello(t, env.srv.Handler(), "store1", token, helloBody(t, "store1", 99))
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want 403: %s", rec.Code, rec.Body.String())
			}
			var envl wire.Envelope
			if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
				t.Fatalf("decode error envelope: %v", err)
			}
			if envl.Error.Code != "node_blocked" {
				t.Errorf("code = %q, want node_blocked", envl.Error.Code)
			}

			var gotStatus string
			var gotLastSeen *time.Time
			var gotSchema *int
			if err := env.pool.QueryRow(ctx,
				`SELECT status, last_seen, schema_version FROM hs_node WHERE node_id = 'store1'`).
				Scan(&gotStatus, &gotLastSeen, &gotSchema); err != nil {
				t.Fatalf("query hs_node: %v", err)
			}
			if gotStatus != status {
				t.Errorf("status = %q, want %q", gotStatus, status)
			}
			if gotLastSeen == nil || !gotLastSeen.Equal(oldSeen) {
				t.Errorf("last_seen = %v, want unchanged %v", gotLastSeen, oldSeen)
			}
			if gotSchema == nil || *gotSchema != oldSchema {
				t.Errorf("schema_version = %v, want unchanged %d", formatIntPtr(gotSchema), oldSchema)
			}

			// Verify the SQL statement itself also guards against updating
			// blocked/disabled nodes (e.g. if status changed after Auth read it).
			var sqlStatus, cfgRaw string
			var skipDrain bool
			err := env.pool.QueryRow(ctx, sqlfs.Must("hub_hello.sql"), env.clk.T, 100, "store1").
				Scan(&sqlStatus, &cfgRaw, &skipDrain)
			if !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("hub_hello.sql on %s node: err = %v (status=%q), want pgx.ErrNoRows", status, err, sqlStatus)
			}
			if err := env.pool.QueryRow(ctx,
				`SELECT last_seen, schema_version FROM hs_node WHERE node_id = 'store1'`).
				Scan(&gotLastSeen, &gotSchema); err != nil {
				t.Fatalf("query hs_node after direct SQL: %v", err)
			}
			if gotLastSeen == nil || !gotLastSeen.Equal(oldSeen) {
				t.Errorf("direct SQL modified last_seen to %v, want %v", gotLastSeen, oldSeen)
			}
			if gotSchema == nil || *gotSchema != oldSchema {
				t.Errorf("direct SQL modified schema_version to %v, want %d", formatIntPtr(gotSchema), oldSchema)
			}
		})

		t.Run(status+"_preserves_null_last_seen", func(t *testing.T) {
			env := newTestEnv(t)
			token := "token-null-" + status
			insertNode(t, env.pool, "store1", "store", status, hub.HashToken(token))

			rec := doHello(t, env.srv.Handler(), "store1", token, helloBody(t, "store1", 11))
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want 403: %s", rec.Code, rec.Body.String())
			}

			var gotLastSeen *time.Time
			var gotSchema *int
			if err := env.pool.QueryRow(ctx,
				`SELECT last_seen, schema_version FROM hs_node WHERE node_id = 'store1'`).
				Scan(&gotLastSeen, &gotSchema); err != nil {
				t.Fatalf("query hs_node: %v", err)
			}
			if gotLastSeen != nil {
				t.Errorf("last_seen = %v, want NULL", gotLastSeen)
			}
			if gotSchema != nil {
				t.Errorf("schema_version = %v, want NULL", *gotSchema)
			}
		})
	}
}

func TestHub_Hello_DisabledPollingDoesNotDefeatMarkOfflineAndPurge(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")

	var base time.Time
	if err := pool.QueryRow(ctx, `SELECT (now() AT TIME ZONE 'UTC')::date::timestamptz`).Scan(&base); err != nil {
		t.Fatalf("query db today: %v", err)
	}
	base = base.UTC().Add(12 * time.Hour)
	clk := &clock.Fake{T: base}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	srv, err := hub.New(hub.Options{
		NodeID:   "hub",
		Pool:     pool,
		Clock:    clk,
		Logger:   logger,
		Version:  "test",
		Registry: prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("hub.New: %v", err)
	}
	j, err := janitor.New(janitor.Options{
		Pool:         pool,
		Clock:        clk,
		Logger:       logger,
		DaysAhead:    3,
		MaxOutboxAge: 7 * 24 * time.Hour,
		LocalGroup:   "hub",
	})
	if err != nil {
		t.Fatalf("janitor.New: %v", err)
	}

	// Seed an old partition with an unacked transaction.
	oldDay := base.AddDate(0, 0, -2)
	if _, err := pool.Exec(ctx, `SELECT hs_ensure_partitions($1::date, 1)`, oldDay); err != nil {
		t.Fatalf("hs_ensure_partitions: %v", err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed tx: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', '10', true)`); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_trading', '1', true)`); err != nil {
		t.Fatalf("set rows_trading: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (day, channel, origin, table_name, op, pk, row_data)
		VALUES ($1::date, 'trading', 'hub', 'public.items', 'I', '{"id":1}', '{"id":1}')`, oldDay); err != nil {
		t.Fatalf("insert hs_outbox: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_txn (day, channel, row_count) VALUES ($1::date, 'trading', 1)`, oldDay); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed tx: %v", err)
	}

	// Seed a disabled and a blocked store whose last_seen is past max_outbox_age
	// and whose cursors sit behind the old partition.
	oldSeen := base.Add(-10 * 24 * time.Hour)
	for _, tc := range []struct {
		nodeID string
		status string
		token  string
	}{
		{"store-disabled", "disabled", "tok-disabled"},
		{"store-blocked", "blocked", "tok-blocked"},
	} {
		insertNode(t, pool, tc.nodeID, "store", tc.status, hub.HashToken(tc.token))
		if _, err := pool.Exec(ctx,
			`UPDATE hs_node SET last_seen = $1, schema_version = 10 WHERE node_id = $2`,
			oldSeen, tc.nodeID); err != nil {
			t.Fatalf("seed %s: %v", tc.nodeID, err)
		}
		if _, err := pool.Exec(ctx,
			`INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ($1, 'trading', 5)`,
			tc.nodeID); err != nil {
			t.Fatalf("seed cursor for %s: %v", tc.nodeID, err)
		}
	}

	// Simulate the still-running agents polling /v1/hello every 5 minutes.
	for range 3 {
		for _, tc := range []struct {
			nodeID string
			token  string
		}{
			{"store-disabled", "tok-disabled"},
			{"store-blocked", "tok-blocked"},
		} {
			rec := doHello(t, srv.Handler(), tc.nodeID, tc.token, helloBody(t, tc.nodeID, 11))
			if rec.Code != http.StatusForbidden {
				t.Fatalf("hello %s status = %d, want 403: %s", tc.nodeID, rec.Code, rec.Body.String())
			}
		}
		clk.Advance(5 * time.Minute)
	}

	nodes := []struct {
		nodeID string
		status string
		token  string
	}{
		{"store-disabled", "disabled", "tok-disabled"},
		{"store-blocked", "blocked", "tok-blocked"},
	}
	for _, tc := range nodes {
		var status string
		var lastSeen *time.Time
		if err := pool.QueryRow(ctx,
			`SELECT status, last_seen FROM hs_node WHERE node_id = $1`, tc.nodeID).
			Scan(&status, &lastSeen); err != nil {
			t.Fatalf("read %s: %v", tc.nodeID, err)
		}
		if status != tc.status {
			t.Errorf("%s status after hello polls = %q, want %q", tc.nodeID, status, tc.status)
		}
		if lastSeen == nil || !lastSeen.Equal(oldSeen) {
			t.Errorf("%s last_seen after hello polls = %v, want unchanged %v", tc.nodeID, lastSeen, oldSeen)
		}
	}

	// MarkOfflineNodes must not move blocked/disabled nodes to needs_load; they
	// stay blocked/disabled and leave the purge floor by age instead.
	evicted, err := j.MarkOfflineNodes(ctx)
	if err != nil {
		t.Fatalf("MarkOfflineNodes: %v", err)
	}
	if len(evicted) != 0 {
		t.Fatalf("MarkOfflineNodes = %v, want none", evicted)
	}
	for _, tc := range nodes {
		var status string
		if err := pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = $1`, tc.nodeID).
			Scan(&status); err != nil {
			t.Fatalf("read status of %s: %v", tc.nodeID, err)
		}
		if status != tc.status {
			t.Errorf("%s status after MarkOfflineNodes = %q, want %q", tc.nodeID, status, tc.status)
		}

		// Blocked/disabled nodes cannot start a load that would set them active.
		req := httptest.NewRequest(http.MethodPost, "/v1/load/begin", nil)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		req.Header.Set("X-Node-Id", tc.nodeID)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("load/begin for %s = %d, want 403: %s", tc.nodeID, rec.Code, rec.Body.String())
		}
		var envl wire.Envelope
		if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
			t.Fatalf("decode load/begin error: %v", err)
		}
		if envl.Error.Code != "node_blocked" {
			t.Errorf("load/begin error code for %s = %q, want node_blocked", tc.nodeID, envl.Error.Code)
		}
		if err := pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = $1`, tc.nodeID).
			Scan(&status); err != nil {
			t.Fatalf("read status of %s after load/begin: %v", tc.nodeID, err)
		}
		if status != tc.status {
			t.Errorf("%s status after load/begin = %q, want %q", tc.nodeID, status, tc.status)
		}
	}

	// Offline past max_outbox_age, the stale blocked/disabled peers no longer
	// hold the purge floor, so the old partition is eligible to drop.
	oldDayKey := oldDay.UTC().Format("2006-01-02")
	dropped, retained, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions after MarkOfflineNodes: %v", err)
	}
	if !slices.Contains(dropped, oldDayKey) {
		t.Fatalf("day %s not dropped after stale blocked/disabled left floor; dropped=%v retained=%v", oldDayKey, dropped, retained)
	}
}

func TestHub_Hello_UpdatableStatusesStillUpdateLastSeenAndSchemaVersion(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		status     string
		wantStatus string
	}{
		{"active", "active"},
		{"loading", "loading"},
		{"needs_load", "loading"},
	}
	for _, tc := range cases {
		t.Run(tc.status, func(t *testing.T) {
			env := newTestEnv(t)
			token := "token-" + tc.status
			insertNode(t, env.pool, "store1", "store", tc.status, hub.HashToken(token))

			oldSeen := env.clk.T.Add(-10 * 24 * time.Hour)
			if _, err := env.pool.Exec(ctx,
				`UPDATE hs_node SET last_seen = $1, schema_version = 10 WHERE node_id = 'store1'`,
				oldSeen); err != nil {
				t.Fatalf("seed hs_node: %v", err)
			}

			rec := doHello(t, env.srv.Handler(), "store1", token, helloBody(t, "store1", 12))
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
			}

			var gotStatus string
			var gotLastSeen time.Time
			var gotSchema *int
			if err := env.pool.QueryRow(ctx,
				`SELECT status, last_seen, schema_version FROM hs_node WHERE node_id = 'store1'`).
				Scan(&gotStatus, &gotLastSeen, &gotSchema); err != nil {
				t.Fatalf("query hs_node: %v", err)
			}
			if gotStatus != tc.wantStatus {
				t.Errorf("status = %q, want %q", gotStatus, tc.wantStatus)
			}
			if !gotLastSeen.Equal(env.clk.T) {
				t.Errorf("last_seen = %v, want updated %v", gotLastSeen, env.clk.T)
			}
			if gotSchema == nil || *gotSchema != 12 {
				t.Errorf("schema_version = %v, want 12", formatIntPtr(gotSchema))
			}
		})
	}
}

func formatIntPtr(p *int) any {
	if p == nil {
		return nil
	}
	return *p
}
