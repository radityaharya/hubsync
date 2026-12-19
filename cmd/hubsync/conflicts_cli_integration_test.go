//go:build integration

package main

import (
	"context"
	"strings"
	"testing"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
)

func TestCLI_ConflictsAndDeadletterOps(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	cfg := cliHubConfig(t, dsn)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, q, args...); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	exec(`INSERT INTO hs_node (node_id, node_group, status) VALUES
		('hub', 'hub', 'active'), ('store1', 'store', 'active')`)
	exec(`CREATE TABLE public.customer (
		customer_id text PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`)
	exec(`INSERT INTO hs_channel (channel) VALUES ('shared')`)
	exec(`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.customer', 'shared', 'row', ARRAY['customer_id'])`)
	exec(`INSERT INTO hs_route (table_name, from_group, to_group, lww)
		VALUES ('public.customer', 'store', 'hub', true),
		       ('public.customer', 'store', 'store', true),
		       ('public.customer', 'hub', 'store', true)`)
	if err := admin.NewCaptureInstaller(pool).Install(ctx, "public.customer"); err != nil {
		t.Fatalf("install capture: %v", err)
	}
	one, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := one.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
		t.Fatalf("applying on: %v", err)
	}
	if _, err := one.Exec(ctx, `INSERT INTO public.customer (customer_id, name, updated_at, updated_by)
		VALUES ('c1', 'local', '2026-06-02T00:00:00Z', 'hub')`); err != nil {
		t.Fatalf("seed row: %v", err)
	}
	if err := one.Commit(ctx); err != nil {
		t.Fatalf("commit seed row: %v", err)
	}
	var cid int64
	err = pool.QueryRow(ctx, `
		INSERT INTO hs_conflict_log (table_name, pk, origin, decision, local_row, incoming)
		VALUES ('public.customer', '{"customer_id":"c1"}'::jsonb, 'store1', 'local_won',
		        '{"customer_id":"c1","name":"local","updated_at":"2026-06-02T00:00:00Z","updated_by":"hub","deleted_at":null}'::jsonb,
		        '{"customer_id":"c1","name":"incoming","updated_at":"2026-06-01T00:00:00Z","updated_by":"store1","deleted_at":null}'::jsonb)
		RETURNING id`).Scan(&cid)
	if err != nil {
		t.Fatalf("seed conflict: %v", err)
	}

	out, _, err := runCLI(t, cfg, newAdminConflictsListCmd(), "--limit", "5")
	if err != nil {
		t.Fatalf("conflicts list: %v", err)
	}
	if !strings.Contains(out, "public.customer") || !strings.Contains(out, "local_won") || strings.Contains(out, "incoming\"") {
		t.Errorf("conflicts list output = %q", out)
	}
	out, errOut, err := runCLI(t, cfg, newAdminConflictsShowCmd(), "1")
	if err != nil {
		t.Fatalf("conflicts show: %v", err)
	}
	if !strings.Contains(out, "local_won") || strings.Contains(out, `"name":"incoming"`) || errOut != "" {
		t.Errorf("conflicts show out=%q err=%q", out, errOut)
	}
	out, errOut, err = runCLI(t, cfg, newAdminConflictsShowCmd(), "1", "--rows")
	if err != nil {
		t.Fatalf("conflicts show --rows: %v", err)
	}
	if !strings.Contains(out, `"name": "incoming"`) || !strings.Contains(errOut, "business data") {
		t.Errorf("conflicts show --rows out=%q err=%q", out, errOut)
	}
	out, errOut, err = runCLI(t, cfg, newAdminConflictsAcceptCmd(), "1", "--by", "alice")
	if err != nil {
		t.Fatalf("conflicts accept: %v", err)
	}
	if !strings.Contains(out, "conflict 1 accepted") {
		t.Errorf("conflicts accept output = %q", out)
	}
	if !strings.Contains(errOut, `"audit":true`) || !strings.Contains(errOut, `"action":"conflict.accept"`) {
		t.Errorf("conflicts accept stderr missing audit event: %q", errOut)
	}
	var name, resolvedBy string
	if err := pool.QueryRow(ctx, `SELECT name FROM public.customer WHERE customer_id = 'c1'`).Scan(&name); err != nil {
		t.Fatalf("read accepted row: %v", err)
	}
	if name != "incoming" {
		t.Errorf("accepted row name = %q, want incoming", name)
	}
	if err := pool.QueryRow(ctx, `SELECT resolved_by FROM hs_conflict_log WHERE id = $1`, cid).Scan(&resolvedBy); err != nil {
		t.Fatalf("read resolution: %v", err)
	}
	if resolvedBy != "alice" {
		t.Errorf("resolved_by = %q, want alice", resolvedBy)
	}

	exec(`INSERT INTO hs_channel (channel) VALUES ('trading')`)
	exec(`CREATE TABLE public.items (id int PRIMARY KEY, name text NOT NULL)`)
	exec(`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.items', 'trading', 'row', ARRAY['id'])`)
	exec(`INSERT INTO hs_route (table_name, from_group, to_group)
		VALUES ('public.items', 'store', 'hub')`)
	var dlID int64
	err = pool.QueryRow(ctx, `
		INSERT INTO hs_dead_letter (batch_id, commit_no, error, rows)
		VALUES ('00000000-0000-0000-0000-000000000001', 3, 'apply: apply_failed',
		        '[{"c":3,"seq":1,"origin":"store1","t":"public.items","op":"I","pk":{"id":1},"row":{"id":1,"name":"ok"}}]'::jsonb)
		RETURNING id`).Scan(&dlID)
	if err != nil {
		t.Fatalf("seed dead letter: %v", err)
	}
	out, errOut, err = runCLI(t, cfg, newAdminDeadletterReplayCmd(), "1", "--by", "bob")
	if err != nil {
		t.Fatalf("deadletter replay: %v", err)
	}
	if !strings.Contains(out, "replayed") {
		t.Errorf("deadletter replay output = %q", out)
	}
	if !strings.Contains(errOut, `"audit":true`) || !strings.Contains(errOut, `"action":"deadletter.replay"`) {
		t.Errorf("deadletter replay stderr missing audit event: %q", errOut)
	}
	if err := pool.QueryRow(ctx, `SELECT resolved_by FROM hs_dead_letter WHERE id = $1`, dlID).Scan(&resolvedBy); err != nil {
		t.Fatalf("read replay resolution: %v", err)
	}
	if resolvedBy != "bob" {
		t.Errorf("deadletter resolved_by = %q, want bob", resolvedBy)
	}
	var dlID2 int64
	err = pool.QueryRow(ctx, `
		INSERT INTO hs_dead_letter (batch_id, commit_no, error, rows)
		VALUES ('00000000-0000-0000-0000-000000000001', 4, 'apply: apply_failed',
		        '[{"c":4,"seq":1,"origin":"store1","t":"public.items","op":"I","pk":{"id":2},"row":{"id":2,"name":"no"}}]'::jsonb)
		RETURNING id`).Scan(&dlID2)
	if err != nil {
		t.Fatalf("seed dead letter 2: %v", err)
	}
	out, errOut, err = runCLI(t, cfg, newAdminDeadletterDiscardCmd(), "2", "--by", "carol")
	if err != nil {
		t.Fatalf("deadletter discard: %v", err)
	}
	if !strings.Contains(out, "discarded") {
		t.Errorf("deadletter discard output = %q", out)
	}
	if !strings.Contains(errOut, `"audit":true`) || !strings.Contains(errOut, `"action":"deadletter.discard"`) {
		t.Errorf("deadletter discard stderr missing audit event: %q", errOut)
	}
	// Use a fixed clock-independent check: status recorded.
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM hs_dead_letter WHERE id = $1`, dlID2).Scan(&status); err != nil {
		t.Fatalf("read discard status: %v", err)
	}
	if status != admin.DeadLetterDiscarded {
		t.Errorf("dead letter status = %q, want discarded", status)
	}
}
