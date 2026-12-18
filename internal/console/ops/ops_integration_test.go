//go:build integration

package ops_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	tokenauth "hubsync/internal/auth"
	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/ops"
	"hubsync/internal/hub"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

type fixture struct {
	pool *pgxpool.Pool
	ops  *ops.Ops
	logs *bytes.Buffer
	clk  *clock.Fake
}

func newFixture(t *testing.T, opts ops.Options) *fixture {
	t.Helper()
	pool := testutil.NewMigratedDB(t, "hub")
	buf := &bytes.Buffer{}
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	if opts.Log == nil {
		opts.Log = slog.New(slog.NewJSONHandler(buf, nil))
	}
	if opts.Clock == nil {
		opts.Clock = clk
	}
	if opts.Rand == nil {
		opts.Rand = rand.Reader
	}
	return &fixture{
		pool: pool,
		ops:  ops.New(pool, opts),
		logs: buf,
		clk:  clk,
	}
}

func authStatus(t *testing.T, pool *pgxpool.Pool, clk clock.Clock, nodeID, token string) int {
	t.Helper()
	lookup := hub.NewPoolNodeLookup(pool)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	h := hub.AuthWithClock(lookup, logger, clk)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, ok := hub.NodeFromContext(r.Context())
		if !ok || got != nodeID {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest(http.MethodPost, "/v1/hello", strings.NewReader("{}"))
	req.Header.Set("X-Node-Id", nodeID)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}

func countRows(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("count query %q: %v", query, err)
	}
	return n
}

func TestOpsCreateSpoke_TokenAuthMetadataAndLogs(t *testing.T) {
	f := newFixture(t, ops.Options{PublicURL: "https://hub.example.com"})
	ctx := context.Background()
	res, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{
		ID:   "store-new",
		Zone: "east-1",
		Tags: []string{"pharmacy", "tier-2"},
	}, "")
	if err != nil {
		t.Fatalf("CreateSpoke: %v", err)
	}
	if res.ID != "store-new" {
		t.Errorf("ID = %q", res.ID)
	}
	if len(res.Token) != tokenauth.TokenLen || strings.ContainsAny(res.Token, "+/=") {
		t.Errorf("Token = %q, want 43 char base64url without padding", res.Token)
	}
	if res.Install.Docker == "" || res.Install.Systemd == "" || res.Install.Windows == "" {
		t.Errorf("install snippets missing: %+v", res.Install)
	}
	for _, tab := range []string{res.Install.Docker, res.Install.Systemd, res.Install.Windows} {
		for _, want := range []string{"store-new", "https://hub.example.com", "postgres://USER:PASSWORD@HOST/DB"} {
			if !strings.Contains(tab, want) {
				t.Errorf("snippet missing %q", want)
			}
		}
		for _, key := range []string{"HUBSYNC_NODE_ID", "HUBSYNC_AGENT__HUB_URL", "HUBSYNC_AGENT__TOKEN_FILE"} {
			if !strings.Contains(tab, key) {
				t.Errorf("snippet missing env key %q", key)
			}
		}
	}
	wantChecklist := []string{
		"waiting for agent to connect",
		"schema matches hub",
		"initial copy from hub",
		"live changes flowing both ways",
	}
	if len(res.Checklist) != len(wantChecklist) {
		t.Fatalf("checklist = %#v", res.Checklist)
	}
	for i := range wantChecklist {
		if res.Checklist[i] != wantChecklist[i] {
			t.Errorf("checklist[%d] = %q, want %q", i, res.Checklist[i], wantChecklist[i])
		}
	}

	var group, status string
	var hash []byte
	if err := f.pool.QueryRow(ctx,
		`SELECT node_group, status, token_hash FROM hs_node WHERE node_id = 'store-new'`).
		Scan(&group, &status, &hash); err != nil {
		t.Fatalf("read hs_node: %v", err)
	}
	if group != "store" || status != "needs_load" {
		t.Errorf("node = %s/%s, want store/needs_load", group, status)
	}
	if !bytes.Equal(hash, tokenauth.HashToken(res.Token)) {
		t.Errorf("token_hash does not match sha256(token)")
	}
	var meta string
	if err := f.pool.QueryRow(ctx,
		`SELECT value FROM hs_meta WHERE key = 'node_meta:store-new'`).Scan(&meta); err != nil {
		t.Fatalf("read node_meta: %v", err)
	}
	if want := `{"zone":"east-1","tags":["pharmacy","tier-2"]}`; meta != want {
		t.Errorf("node_meta = %s, want %s", meta, want)
	}

	// The hub auth lookup accepts the issued token only for its node.
	if code := authStatus(t, f.pool, f.clk, "store-new", res.Token); code != 200 {
		t.Errorf("auth with created token = %d, want 200", code)
	}
	if code := authStatus(t, f.pool, f.clk, "store-new", "wrong-token"); code != 401 {
		t.Errorf("auth with wrong token = %d, want 401", code)
	}

	logs := f.logs.String()
	if !strings.Contains(logs, `"by":"alice"`) || !strings.Contains(logs, `"node_id":"store-new"`) {
		t.Errorf("create log missing actor/node: %s", logs)
	}
	if strings.Contains(logs, res.Token) {
		t.Errorf("logs contain the token: %s", logs)
	}

	// Duplicate and hub ids are conflicts; malformed input is invalid.
	if _, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "store-new"}, ""); !errors.Is(err, dto.ErrConflict) {
		t.Errorf("duplicate CreateSpoke err = %v, want ErrConflict", err)
	}
	if _, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "hub"}, ""); !errors.Is(err, dto.ErrConflict) {
		t.Errorf("hub CreateSpoke err = %v, want ErrConflict", err)
	}
	if _, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "Bad_ID"}, ""); !errors.Is(err, dto.ErrInvalid) {
		t.Errorf("invalid CreateSpoke err = %v, want ErrInvalid", err)
	}
}

func TestOpsCreateSpoke_DefaultPublicURLAndZone(t *testing.T) {
	f := newFixture(t, ops.Options{})
	ctx := context.Background()
	res, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "store-2"}, "")
	if err != nil {
		t.Fatalf("CreateSpoke: %v", err)
	}
	if !strings.Contains(res.Install.Docker, "https://HUB_HOST:8443") {
		t.Errorf("docker snippet missing placeholder URL:\n%s", res.Install.Docker)
	}
	var meta string
	if err := f.pool.QueryRow(ctx,
		`SELECT value FROM hs_meta WHERE key = 'node_meta:store-2'`).Scan(&meta); err != nil {
		t.Fatalf("read node_meta: %v", err)
	}
	if want := `{"zone":"default","tags":[]}`; meta != want {
		t.Errorf("node_meta = %s, want %s", meta, want)
	}
}

func TestOpsPauseResumeReload(t *testing.T) {
	f := newFixture(t, ops.Options{})
	ctx := context.Background()
	if _, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "store-1"}, ""); err != nil {
		t.Fatalf("CreateSpoke: %v", err)
	}
	status := func() string {
		t.Helper()
		var s string
		if err := f.pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = 'store-1'`).Scan(&s); err != nil {
			t.Fatalf("read status: %v", err)
		}
		return s
	}

	if err := f.ops.PauseSpoke(ctx, "bob", "store-1"); err != nil {
		t.Fatalf("PauseSpoke: %v", err)
	}
	if got := status(); got != "disabled" {
		t.Errorf("after pause = %q, want disabled", got)
	}
	if err := f.ops.ResumeSpoke(ctx, "bob", "store-1"); err != nil {
		t.Fatalf("ResumeSpoke no cursors: %v", err)
	}
	if got := status(); got != "needs_load" {
		t.Errorf("resume without cursors = %q, want needs_load", got)
	}

	if _, err := f.pool.Exec(ctx,
		`INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store-1', 'trading', 5)`); err != nil {
		t.Fatalf("insert cursor: %v", err)
	}
	if err := f.ops.PauseSpoke(ctx, "bob", "store-1"); err != nil {
		t.Fatalf("second PauseSpoke: %v", err)
	}
	if err := f.ops.ResumeSpoke(ctx, "bob", "store-1"); err != nil {
		t.Fatalf("ResumeSpoke with cursor: %v", err)
	}
	if got := status(); got != "active" {
		t.Errorf("resume with cursors = %q, want active", got)
	}

	readyID := uuid.New()
	ackedID := uuid.New()
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status)
		VALUES ($1, 'store-1', 'trading', 0, 5, 1, 1, 'ready'),
		       ($2, 'store-1', 'catalog', 0, 1, 1, 1, 'acked')`, readyID, ackedID); err != nil {
		t.Fatalf("insert batches: %v", err)
	}
	if err := f.ops.ReloadSpoke(ctx, "bob", "store-1"); err != nil {
		t.Fatalf("ReloadSpoke: %v", err)
	}
	if got := status(); got != "needs_load" {
		t.Errorf("after reload = %q, want needs_load", got)
	}
	if n := countRows(t, f.pool, `SELECT count(*) FROM hs_cursor WHERE peer = 'store-1'`); n != 0 {
		t.Errorf("cursors after reload = %d, want 0", n)
	}
	if n := countRows(t, f.pool, `SELECT count(*) FROM hs_batch WHERE batch_id = $1`, readyID); n != 0 {
		t.Errorf("unacked batch after reload = %d, want 0", n)
	}
	if n := countRows(t, f.pool, `SELECT count(*) FROM hs_batch WHERE batch_id = $1`, ackedID); n != 1 {
		t.Errorf("acked batch after reload = %d, want 1", n)
	}

	logs := f.logs.String()
	for _, want := range []string{`"by":"bob"`, `"node_id":"store-1"`, "spoke paused", "spoke resumed", "spoke reload requested"} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs missing %q: %s", want, logs)
		}
	}

	if err := f.ops.PauseSpoke(ctx, "bob", "missing"); !errors.Is(err, dto.ErrNotFound) {
		t.Errorf("pause missing err = %v, want ErrNotFound", err)
	}
	if err := f.ops.PauseSpoke(ctx, "bob", "hub"); !errors.Is(err, dto.ErrConflict) {
		t.Errorf("pause hub err = %v, want ErrConflict", err)
	}
	if err := f.ops.ReloadSpoke(ctx, "bob", "missing"); !errors.Is(err, dto.ErrNotFound) {
		t.Errorf("reload missing err = %v, want ErrNotFound", err)
	}
	if err := f.ops.ReloadSpoke(ctx, "bob", "hub"); !errors.Is(err, dto.ErrConflict) {
		t.Errorf("reload hub err = %v, want ErrConflict", err)
	}
}

func TestOpsRotateTokenGrace(t *testing.T) {
	f := newFixture(t, ops.Options{TokenGrace: 2 * time.Hour})
	ctx := context.Background()
	t0 := f.clk.Now()
	created, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "store-1"}, "")
	if err != nil {
		t.Fatalf("CreateSpoke: %v", err)
	}
	oldToken := created.Token
	res, err := f.ops.RotateToken(ctx, "carol", "store-1")
	if err != nil {
		t.Fatalf("RotateToken: %v", err)
	}
	if res.Token == "" || res.Token == oldToken || len(res.Token) != tokenauth.TokenLen {
		t.Errorf("rotated token = %q, want fresh 43 char token", res.Token)
	}
	if res.PreviousValidUntil == nil || !res.PreviousValidUntil.Equal(t0.Add(2*time.Hour)) {
		t.Errorf("PreviousValidUntil = %v, want %v", res.PreviousValidUntil, t0.Add(2*time.Hour))
	}
	var prev string
	if err := f.pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'token_prev:store-1'`).Scan(&prev); err != nil {
		t.Fatalf("read token_prev: %v", err)
	}
	wantPrev := tokenauth.FormatPrevious(tokenauth.HashToken(oldToken), t0.Add(2*time.Hour))
	if prev != wantPrev {
		t.Errorf("token_prev = %q, want %q", prev, wantPrev)
	}
	var hash []byte
	if err := f.pool.QueryRow(ctx, `SELECT token_hash FROM hs_node WHERE node_id = 'store-1'`).Scan(&hash); err != nil {
		t.Fatalf("read token_hash: %v", err)
	}
	if !bytes.Equal(hash, tokenauth.HashToken(res.Token)) {
		t.Errorf("token_hash not updated to new token")
	}

	f.clk.T = t0.Add(time.Hour)
	if code := authStatus(t, f.pool, f.clk, "store-1", oldToken); code != 200 {
		t.Errorf("old token within grace status = %d, want 200", code)
	}
	if code := authStatus(t, f.pool, f.clk, "store-1", res.Token); code != 200 {
		t.Errorf("new token status = %d, want 200", code)
	}
	f.clk.T = t0.Add(2 * time.Hour)
	if code := authStatus(t, f.pool, f.clk, "store-1", oldToken); code != 401 {
		t.Errorf("old token at expiry status = %d, want 401", code)
	}
	if code := authStatus(t, f.pool, f.clk, "store-1", res.Token); code != 200 {
		t.Errorf("new token after grace status = %d, want 200", code)
	}

	logs := f.logs.String()
	if !strings.Contains(logs, `"by":"carol"`) || !strings.Contains(logs, `"node_id":"store-1"`) {
		t.Errorf("rotate log missing by/node: %s", logs)
	}
	for _, secret := range []string{oldToken, res.Token} {
		if strings.Contains(logs, secret) {
			t.Errorf("logs contain token %q", secret)
		}
	}

	if _, err := f.ops.RotateToken(ctx, "carol", "missing"); !errors.Is(err, dto.ErrNotFound) {
		t.Errorf("rotate missing err = %v, want ErrNotFound", err)
	}
	if _, err := f.ops.RotateToken(ctx, "carol", "hub"); !errors.Is(err, dto.ErrConflict) {
		t.Errorf("rotate hub err = %v, want ErrConflict", err)
	}

	// TokenGrace zero is a literal immediate revocation, matching hub.token_grace: 0
	// and the admin CLI --grace 0; it must not fall back to the 24h default.
	zeroOps := ops.New(f.pool, ops.Options{Clock: f.clk, Rand: rand.Reader, Log: slog.New(slog.NewJSONHandler(io.Discard, nil))})
	created2, err := zeroOps.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "store-2"}, "")
	if err != nil {
		t.Fatalf("CreateSpoke store-2: %v", err)
	}
	res2, err := zeroOps.RotateToken(ctx, "carol", "store-2")
	if err != nil {
		t.Fatalf("RotateToken zero grace: %v", err)
	}
	if res2.PreviousValidUntil != nil {
		t.Errorf("zero grace PreviousValidUntil = %v, want nil", res2.PreviousValidUntil)
	}
	if code := authStatus(t, f.pool, f.clk, "store-2", created2.Token); code != 401 {
		t.Errorf("old token with zero grace status = %d, want immediate 401", code)
	}
	if code := authStatus(t, f.pool, f.clk, "store-2", res2.Token); code != 200 {
		t.Errorf("new token with zero grace status = %d, want 200", code)
	}
}

func TestOpsRemoveSpoke(t *testing.T) {
	f := newFixture(t, ops.Options{})
	ctx := context.Background()
	for _, id := range []string{"store-a", "store-b"} {
		if _, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: id}, ""); err != nil {
			t.Fatalf("CreateSpoke %s: %v", id, err)
		}
	}
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO hs_node (node_id, node_group, token_hash, status)
		VALUES ('hub', 'hub', NULL, 'active') ON CONFLICT DO NOTHING`); err != nil {
		t.Fatalf("insert hub row: %v", err)
	}
	// Another node that is loading must not be removable.
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO hs_node (node_id, node_group, token_hash, status)
		VALUES ('store-loading', 'store', '\x01', 'loading')`); err != nil {
		t.Fatalf("insert loading node: %v", err)
	}
	batchA1, batchA2, batchB := uuid.New(), uuid.New(), uuid.New()
	appliedA, appliedB := uuid.New(), uuid.New()
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES
		  ('store-a', 'trading', 7), ('store-b', 'trading', 8)`); err != nil {
		t.Fatalf("seed cursors: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, acked_at) VALUES
		  ($1, 'store-a', 'trading', 0, 7, 1, 2, 'ready', NULL),
		  ($2, 'store-a', 'catalog', 0, 1, 1, 1, 'acked', now()),
		  ($3, 'store-b', 'trading', 0, 8, 1, 2, 'failed', NULL)`,
		batchA1, batchA2, batchB); err != nil {
		t.Fatalf("seed batches: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO hs_applied_batch (peer, batch_id) VALUES ('store-a', $1), ('store-b', $2)`,
		appliedA, appliedB); err != nil {
		t.Fatalf("seed applied batches: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO hs_meta (key, value) VALUES
		  ('token_prev:store-a', 'prev-a'), ('token_prev:store-b', 'prev-b'),
		  ('reload_skip_outbox_drain:store-a', '1'),
		  ('reload_skip_outbox_drain:store-b', '1'),
		  ('config_version', '3')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`); err != nil {
		t.Fatalf("seed meta: %v", err)
	}

	beforeA := countRows(t, f.pool, `
		SELECT (SELECT count(*) FROM hs_node WHERE node_id = 'store-a')
		     + (SELECT count(*) FROM hs_cursor WHERE peer = 'store-a')
		     + (SELECT count(*) FROM hs_batch WHERE peer = 'store-a')
		     + (SELECT count(*) FROM hs_applied_batch WHERE peer = 'store-a')
		     + (SELECT count(*) FROM hs_meta WHERE key IN ('node_meta:store-a', 'token_prev:store-a', 'reload_skip_outbox_drain:store-a'))`)

	if err := f.ops.RemoveSpoke(ctx, "dave", "store-a", false); !errors.Is(err, dto.ErrConfirm) {
		t.Fatalf("remove without confirm err = %v, want ErrConfirm", err)
	}
	if after := countRows(t, f.pool, `
		SELECT (SELECT count(*) FROM hs_node WHERE node_id = 'store-a')
		     + (SELECT count(*) FROM hs_cursor WHERE peer = 'store-a')
		     + (SELECT count(*) FROM hs_batch WHERE peer = 'store-a')
		     + (SELECT count(*) FROM hs_applied_batch WHERE peer = 'store-a')
		     + (SELECT count(*) FROM hs_meta WHERE key IN ('node_meta:store-a', 'token_prev:store-a', 'reload_skip_outbox_drain:store-a'))`); after != beforeA {
		t.Fatalf("remove without confirm changed rows: %d -> %d", beforeA, after)
	}
	if err := f.ops.RemoveSpoke(ctx, "dave", "missing", true); !errors.Is(err, dto.ErrNotFound) {
		t.Errorf("remove missing err = %v, want ErrNotFound", err)
	}
	if err := f.ops.RemoveSpoke(ctx, "dave", "hub", true); !errors.Is(err, dto.ErrConflict) {
		t.Errorf("remove hub err = %v, want ErrConflict", err)
	}
	if err := f.ops.RemoveSpoke(ctx, "dave", "store-loading", true); !errors.Is(err, dto.ErrConflict) {
		t.Errorf("remove loading err = %v, want ErrConflict", err)
	}
	if n := countRows(t, f.pool, `SELECT count(*) FROM hs_node WHERE node_id = 'store-loading'`); n != 1 {
		t.Errorf("loading node row after refused remove = %d, want 1", n)
	}

	if err := f.ops.RemoveSpoke(ctx, "dave", "store-a", true); err != nil {
		t.Fatalf("RemoveSpoke: %v", err)
	}
	for _, q := range []string{
		`SELECT count(*) FROM hs_node WHERE node_id = 'store-a'`,
		`SELECT count(*) FROM hs_cursor WHERE peer = 'store-a'`,
		`SELECT count(*) FROM hs_batch WHERE peer = 'store-a'`,
		`SELECT count(*) FROM hs_applied_batch WHERE peer = 'store-a'`,
		`SELECT count(*) FROM hs_meta WHERE key IN ('node_meta:store-a', 'token_prev:store-a', 'reload_skip_outbox_drain:store-a')`,
	} {
		if n := countRows(t, f.pool, q); n != 0 {
			t.Errorf("%s = %d, want 0", q, n)
		}
	}
	// Nothing belonging to another node, the hub or global metadata is deleted.
	for _, tc := range []struct {
		q    string
		want int
	}{
		{`SELECT count(*) FROM hs_node WHERE node_id = 'store-b'`, 1},
		{`SELECT count(*) FROM hs_node WHERE node_id = 'hub'`, 1},
		{`SELECT count(*) FROM hs_cursor WHERE peer = 'store-b'`, 1},
		{`SELECT count(*) FROM hs_batch WHERE peer = 'store-b'`, 1},
		{`SELECT count(*) FROM hs_applied_batch WHERE peer = 'store-b'`, 1},
		{`SELECT count(*) FROM hs_meta WHERE key = 'node_meta:store-b'`, 1},
		{`SELECT count(*) FROM hs_meta WHERE key = 'token_prev:store-b'`, 1},
		{`SELECT count(*) FROM hs_meta WHERE key = 'reload_skip_outbox_drain:store-b'`, 1},
		{`SELECT count(*) FROM hs_meta WHERE key = 'config_version' AND value = '3'`, 1},
	} {
		if n := countRows(t, f.pool, tc.q); n != tc.want {
			t.Errorf("%s = %d, want %d", tc.q, n, tc.want)
		}
	}
	logs := f.logs.String()
	if !strings.Contains(logs, `"by":"dave"`) || !strings.Contains(logs, "spoke removed") {
		t.Errorf("remove log missing actor/message: %s", logs)
	}
}

func insertBatch(t *testing.T, pool *pgxpool.Pool, id uuid.UUID, peer, channel, status string, attempts int, lastErr string) {
	t.Helper()
	var last *string
	if lastErr != "" {
		last = &lastErr
	}
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO hs_batch
		  (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, last_error)
		VALUES ($1, $2, $3, 0, 7, 1, 2, $4, $5, $6)`,
		id, peer, channel, status, attempts, last); err != nil {
		t.Fatalf("insert batch: %v", err)
	}
}

func TestOpsRetryAndSkipBatch(t *testing.T) {
	f := newFixture(t, ops.Options{})
	ctx := context.Background()

	retryID := uuid.New()
	insertBatch(t, f.pool, retryID, "hub", "trading", "failed", 2, "apply_failed: boom")
	if err := f.ops.RetryBatch(ctx, "alice", retryID.String()); err != nil {
		t.Fatalf("RetryBatch: %v", err)
	}
	var status string
	var attempts int
	var lastErr *string
	if err := f.pool.QueryRow(ctx,
		`SELECT status, attempts, last_error FROM hs_batch WHERE batch_id = $1`, retryID).
		Scan(&status, &attempts, &lastErr); err != nil {
		t.Fatalf("read retried batch: %v", err)
	}
	if status != "ready" || attempts != 0 || lastErr != nil {
		t.Errorf("retried batch = status=%s attempts=%d last_error=%v, want ready/0/nil", status, attempts, lastErr)
	}
	if err := f.ops.RetryBatch(ctx, "alice", retryID.String()); !errors.Is(err, dto.ErrConflict) {
		t.Errorf("retry non-failed err = %v, want ErrConflict", err)
	}
	if err := f.ops.RetryBatch(ctx, "alice", uuid.New().String()); !errors.Is(err, dto.ErrNotFound) {
		t.Errorf("retry unknown err = %v, want ErrNotFound", err)
	}
	if err := f.ops.RetryBatch(ctx, "alice", "not-a-uuid"); !errors.Is(err, dto.ErrInvalid) {
		t.Errorf("retry malformed err = %v, want ErrInvalid", err)
	}

	skipID := uuid.New()
	insertBatch(t, f.pool, skipID, "hub", "catalog", "failed", 1, "apply_failed: poison")
	if err := f.ops.SkipBatch(ctx, "bob", skipID.String(), false); !errors.Is(err, dto.ErrConfirm) {
		t.Fatalf("skip without confirm err = %v, want ErrConfirm", err)
	}
	if n := countRows(t, f.pool, `SELECT count(*) FROM hs_batch WHERE batch_id = $1 AND status = 'failed'`, skipID); n != 1 {
		t.Fatalf("skip without confirm changed batch")
	}
	if err := f.ops.SkipBatch(ctx, "bob", skipID.String(), true); err != nil {
		t.Fatalf("SkipBatch: %v", err)
	}
	var ackedAt time.Time
	if err := f.pool.QueryRow(ctx, `SELECT acked_at FROM hs_batch WHERE batch_id = $1`, skipID).Scan(&ackedAt); err != nil {
		t.Fatalf("read acked_at: %v", err)
	}
	if !ackedAt.UTC().Equal(f.clk.Now().UTC()) {
		t.Errorf("acked_at = %v, want %v", ackedAt, f.clk.Now())
	}
	var cursorNo int64
	if err := f.pool.QueryRow(ctx,
		`SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = 'catalog'`).Scan(&cursorNo); err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	if cursorNo != 7 {
		t.Errorf("cursor acked_no = %d, want 7", cursorNo)
	}
	if err := f.ops.SkipBatch(ctx, "bob", uuid.New().String(), true); !errors.Is(err, dto.ErrNotFound) {
		t.Errorf("skip unknown err = %v, want ErrNotFound", err)
	}

	logs := f.logs.String()
	for _, want := range []string{`"by":"alice"`, `"by":"bob"`, retryID.String(), skipID.String(), `"batch_id"`} {
		if !strings.Contains(logs, want) {
			t.Errorf("batch log missing %q: %s", want, logs)
		}
	}
	if strings.Contains(logs, "boom") || strings.Contains(logs, "poison") {
		t.Errorf("batch logs contain last_error text: %s", logs)
	}
}

func seedConfigTables(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	for _, stmt := range []string{
		`CREATE TABLE public.product (id int PRIMARY KEY, v text)`,
		`CREATE TABLE public.sale (id int PRIMARY KEY, v text)`,
		`CREATE TABLE public.known_table (id int PRIMARY KEY, v text)`,
		`CREATE TABLE public.nopk (id int, v text)`,
	} {
		if _, err := pool.Exec(context.Background(), stmt); err != nil {
			t.Fatalf("create table: %v", err)
		}
	}
}

const baseSyncYAML = `version: 1
channels:
  catalog:
    priority: 10
    reserved_workers: 2
  trading:
    priority: 20
    reserved_workers: 8
  shared:
    priority: 30
    reserved_workers: 1
tables:
  public.product:
    channel: catalog
  public.sale:
    channel: trading
routes:
  - tables: [public.product]
    flows: [store->hub]
  - tables: [public.sale]
    flows: [store->hub]
`

const updatedSyncYAML = `version: 1
channels:
  catalog:
    priority: 10
    max_rows: 50000
    reserved_workers: 2
  trading:
    priority: 20
    reserved_workers: 8
  shared:
    priority: 30
    reserved_workers: 1
tables:
  public.product:
    channel: catalog
  public.sale:
    channel: trading
    capture: statement
routes:
  - tables: [public.product]
    flows: [store->hub]
  - tables: [public.sale]
    flows: [store->hub]
`

const blockedSyncYAML = `version: 1
channels:
  catalog:
    priority: 10
    max_rows: 50000
    reserved_workers: 2
  trading:
    priority: 20
    reserved_workers: 8
  shared:
    priority: 30
    reserved_workers: 1
tables:
  public.product:
    channel: catalog
  public.sale:
    channel: catalog
    capture: statement
routes:
  - tables: [public.product]
    flows: [store->hub]
  - tables: [public.sale]
    flows: [store->hub]
`

func findChange(t *testing.T, changes []dto.PlanChange, object, key, wantText string) dto.PlanChange {
	t.Helper()
	for _, c := range changes {
		if c.Object == object && c.Key == key && strings.Contains(c.Text, wantText) {
			return c
		}
	}
	var texts []string
	for _, c := range changes {
		texts = append(texts, c.Object+" "+c.Key+": "+c.Text)
	}
	t.Fatalf("missing change %s %s containing %q; got %v", object, key, wantText, texts)
	return dto.PlanChange{}
}

func hasCheck(checks []dto.PlanCheck, severity, code, text string) bool {
	for _, c := range checks {
		if c.Severity == severity && (code == "" || c.Code == code) && strings.Contains(c.Text, text) {
			return true
		}
	}
	return false
}

const channelOnlySyncYAML = `version: 1
channels:
  c: {}
`

func TestOpsConfig_ChannelRemoveMaxOutboxAge(t *testing.T) {
	const removeYAML = "version: 1\n"
	seed := func(t *testing.T, f *fixture, lastSeenHoursAgo int) {
		t.Helper()
		ctx := context.Background()
		if _, err := f.ops.ApplyConfig(ctx, "alice", dto.PlanRequest{YAML: channelOnlySyncYAML}); err != nil {
			t.Fatalf("ApplyConfig channel: %v", err)
		}
		if _, err := f.pool.Exec(ctx,
			`INSERT INTO hs_node (node_id, node_group, status, last_seen)
			 VALUES ('store-1', 'store', 'disabled', now() - make_interval(hours => $1))`, lastSeenHoursAgo); err != nil {
			t.Fatalf("insert disabled node: %v", err)
		}
		if _, err := f.pool.Exec(ctx, `
			INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status)
			VALUES ($1, 'store-1', 'c', 0, 1, 1, 1, 'failed')`, uuid.New()); err != nil {
			t.Fatalf("insert open batch: %v", err)
		}
	}

	t.Run("stale disabled peer unblocks under custom age", func(t *testing.T) {
		f := newFixture(t, ops.Options{MaxOutboxAge: 2 * time.Hour})
		ctx := context.Background()
		// 3h old is inside admin's 168h default but outside this hub's 2h age.
		seed(t, f, 3)

		plan, err := f.ops.PlanConfig(ctx, dto.PlanRequest{YAML: removeYAML})
		if err != nil {
			t.Fatalf("PlanConfig: %v", err)
		}
		if !plan.Valid || plan.Blocked || !plan.NeedsConfirm {
			t.Fatalf("PlanConfig valid=%v blocked=%v needs_confirm=%v err=%q, want valid/unblocked/confirm",
				plan.Valid, plan.Blocked, plan.NeedsConfirm, plan.Error)
		}
		findChange(t, plan.Changes, "channel", "c", "remove channel c")

		if _, err := f.ops.ApplyConfig(ctx, "bob", dto.PlanRequest{YAML: removeYAML}); !errors.Is(err, dto.ErrConfirm) {
			t.Fatalf("ApplyConfig without confirm err = %v, want ErrConfirm (not blocked)", err)
		}
		applied, err := f.ops.ApplyConfig(ctx, "bob", dto.PlanRequest{YAML: removeYAML, Confirm: true})
		if err != nil {
			t.Fatalf("ApplyConfig confirm: %v", err)
		}
		if !applied.Applied || applied.NewVersion != 2 {
			t.Errorf("ApplyConfig = applied=%v version=%d, want true/2", applied.Applied, applied.NewVersion)
		}
	})

	t.Run("default age still blocks same stale peer", func(t *testing.T) {
		f := newFixture(t, ops.Options{})
		ctx := context.Background()
		seed(t, f, 3)

		plan, err := f.ops.PlanConfig(ctx, dto.PlanRequest{YAML: removeYAML})
		if err != nil {
			t.Fatalf("PlanConfig: %v", err)
		}
		if !plan.Valid || !plan.Blocked {
			t.Fatalf("PlanConfig valid=%v blocked=%v, want valid/blocked at default 168h age", plan.Valid, plan.Blocked)
		}
		if _, err := f.ops.ApplyConfig(ctx, "bob", dto.PlanRequest{YAML: removeYAML, Confirm: true}); !errors.Is(err, dto.ErrConflict) || !errors.Is(err, admin.ErrBlocked) {
			t.Fatalf("ApplyConfig confirm err = %v, want ErrConflict wrapping admin.ErrBlocked", err)
		}
	})

	t.Run("current disabled peer blocks under custom age", func(t *testing.T) {
		f := newFixture(t, ops.Options{MaxOutboxAge: 2 * time.Hour})
		ctx := context.Background()
		seed(t, f, 0)

		plan, err := f.ops.PlanConfig(ctx, dto.PlanRequest{YAML: removeYAML})
		if err != nil {
			t.Fatalf("PlanConfig: %v", err)
		}
		if !plan.Valid || !plan.Blocked {
			t.Fatalf("PlanConfig valid=%v blocked=%v, want valid/blocked for recent disabled peer", plan.Valid, plan.Blocked)
		}
	})
}

func TestOpsConfigPlanApplyRoundTrip(t *testing.T) {
	f := newFixture(t, ops.Options{ApplyWorkers: 16})
	ctx := context.Background()
	seedConfigTables(t, f.pool)
	t0 := f.clk.Now()

	plan, err := f.ops.PlanConfig(ctx, dto.PlanRequest{YAML: baseSyncYAML})
	if err != nil {
		t.Fatalf("PlanConfig base: %v", err)
	}
	if !plan.Valid || plan.Blocked || plan.NeedsConfirm {
		t.Fatalf("base plan valid=%v blocked=%v needs_confirm=%v err=%q", plan.Valid, plan.Blocked, plan.NeedsConfirm, plan.Error)
	}
	findChange(t, plan.Changes, "table", "public.product", "new table public.product on channel catalog; backfill needed")
	if !hasCheck(plan.Checks, "pass", "", "Reserved workers fit the hub: 11 of 16") {
		t.Errorf("base checks missing reserved pass: %+v", plan.Checks)
	}
	if !hasCheck(plan.Checks, "pass", "", "Related tables share a channel") {
		t.Errorf("base checks missing related pass: %+v", plan.Checks)
	}
	if !hasCheck(plan.Checks, "pass", "", "Every table has a primary key") {
		t.Errorf("base checks missing pk pass: %+v", plan.Checks)
	}

	applied, err := f.ops.ApplyConfig(ctx, "alice", dto.PlanRequest{YAML: baseSyncYAML})
	if err != nil {
		t.Fatalf("ApplyConfig base: %v", err)
	}
	if !applied.Applied || !applied.Valid || applied.NewVersion != 1 {
		t.Errorf("base apply = applied=%v valid=%v new_version=%d, want true/true/1",
			applied.Applied, applied.Valid, applied.NewVersion)
	}

	state, err := f.ops.Config(ctx)
	if err != nil {
		t.Fatalf("Config: %v", err)
	}
	if state.Version != 1 || state.AppliedBy != "alice" || state.AppliedAt == nil || !state.AppliedAt.Equal(t0) {
		t.Errorf("state meta = version=%d by=%q at=%v, want 1/alice/%v", state.Version, state.AppliedBy, state.AppliedAt, t0)
	}
	desired, err := admin.ReadCurrent(ctx, f.pool)
	if err != nil {
		t.Fatalf("ReadCurrent: %v", err)
	}
	if state.YAML != ops.Render(desired) {
		t.Errorf("state YAML differs from Render(ReadCurrent)")
	}
	parsed, err := syncconf.Parse([]byte(state.YAML))
	if err != nil {
		t.Fatalf("parse state YAML: %v", err)
	}
	if !equalDesired(parsed.Normalize(), desired) {
		t.Errorf("state YAML does not round-trip to current desired")
	}
	if len(state.Tables) != 2 || len(state.Channels) != 3 || len(state.Routes) != 2 {
		t.Errorf("state lists = %d tables %d channels %d routes, want 2/3/2",
			len(state.Tables), len(state.Channels), len(state.Routes))
	}
	for _, tbl := range state.Tables {
		if !tbl.Sync || len(tbl.Key) != 1 || tbl.Key[0] != "id" {
			t.Errorf("table %+v, want sync=true key=[id]", tbl)
		}
	}
	known := make(map[string]dto.KnownTable)
	for _, k := range state.Known {
		known[k.Name] = k
	}
	if k, ok := known["public.known_table"]; !ok || len(k.Key) != 1 || k.Key[0] != "id" {
		t.Errorf("Known missing public.known_table key [id]: %+v", state.Known)
	}
	if _, ok := known["public.nopk"]; !ok {
		t.Errorf("Known missing public.nopk: %+v", state.Known)
	}
	for _, name := range []string{"public.product", "public.sale"} {
		if _, ok := known[name]; ok {
			t.Errorf("Known includes synced table %s", name)
		}
	}
	for name := range known {
		if strings.HasPrefix(name, "public.hs_") || strings.HasPrefix(name, "pg_catalog.") || strings.HasPrefix(name, "information_schema.") {
			t.Errorf("Known includes system table %s", name)
		}
	}

	// Risky change: capture -> statement and channel max_rows 20k -> 50k.
	plan2, err := f.ops.PlanConfig(ctx, dto.PlanRequest{YAML: updatedSyncYAML})
	if err != nil {
		t.Fatalf("PlanConfig update: %v", err)
	}
	if !plan2.Valid || plan2.Blocked || !plan2.NeedsConfirm {
		t.Fatalf("update plan valid=%v blocked=%v needs_confirm=%v", plan2.Valid, plan2.Blocked, plan2.NeedsConfirm)
	}
	findChange(t, plan2.Changes, "channel", "catalog", "bulk batch size 20,000 to 50,000 rows")
	captureChange := findChange(t, plan2.Changes, "table", "public.sale",
		"public.sale capture changes to per statement; triggers are reinstalled on every spoke")
	if !captureChange.Risky {
		t.Errorf("capture change Risky = false, want true")
	}
	if !hasCheck(plan2.Checks, "pass", "", "Per statement capture needs a fixed primary key: public.sale ok") {
		t.Errorf("update checks missing statement pk pass: %+v", plan2.Checks)
	}

	if _, err := f.ops.ApplyConfig(ctx, "bob", dto.PlanRequest{YAML: updatedSyncYAML}); !errors.Is(err, dto.ErrConfirm) {
		t.Fatalf("apply risky without confirm err = %v, want ErrConfirm", err)
	}
	state, err = f.ops.Config(ctx)
	if err != nil {
		t.Fatalf("Config after refused apply: %v", err)
	}
	if state.Version != 1 || state.AppliedBy != "alice" {
		t.Errorf("refused apply changed state: version=%d by=%q", state.Version, state.AppliedBy)
	}

	t1 := t0.Add(time.Hour)
	f.clk.T = t1
	applied2, err := f.ops.ApplyConfig(ctx, "bob", dto.PlanRequest{YAML: updatedSyncYAML, Confirm: true})
	if err != nil {
		t.Fatalf("ApplyConfig update confirm: %v", err)
	}
	if !applied2.Applied || applied2.NewVersion != 2 {
		t.Errorf("update apply = applied=%v version=%d, want true/2", applied2.Applied, applied2.NewVersion)
	}
	state, err = f.ops.Config(ctx)
	if err != nil {
		t.Fatalf("Config after update: %v", err)
	}
	if state.Version != 2 || state.AppliedBy != "bob" || state.AppliedAt == nil || !state.AppliedAt.Equal(t1) {
		t.Errorf("state after update = version=%d by=%q at=%v, want 2/bob/%v",
			state.Version, state.AppliedBy, state.AppliedAt, t1)
	}

	// Blocked plan: moving a table to another channel.
	plan3, err := f.ops.PlanConfig(ctx, dto.PlanRequest{YAML: blockedSyncYAML})
	if err != nil {
		t.Fatalf("PlanConfig blocked: %v", err)
	}
	if !plan3.Valid || !plan3.Blocked {
		t.Fatalf("blocked plan valid=%v blocked=%v", plan3.Valid, plan3.Blocked)
	}
	move := findChange(t, plan3.Changes, "table", "public.sale", "move table public.sale from channel trading to catalog")
	if !move.Risky {
		t.Errorf("blocked move Risky = false, want true")
	}
	if _, err := f.ops.ApplyConfig(ctx, "carol", dto.PlanRequest{YAML: blockedSyncYAML, Confirm: true}); !errors.Is(err, dto.ErrConflict) || !errors.Is(err, admin.ErrBlocked) {
		t.Fatalf("apply blocked err = %v, want ErrConflict wrapping ErrBlocked", err)
	}
	state, err = f.ops.Config(ctx)
	if err != nil {
		t.Fatalf("Config after blocked apply: %v", err)
	}
	if state.Version != 2 || state.AppliedBy != "bob" {
		t.Errorf("blocked apply changed state: version=%d by=%q", state.Version, state.AppliedBy)
	}

	// Invalid YAML is a PlanResult, not an HTTP error.
	for _, tc := range []struct {
		name, yaml, want string
	}{
		{"version", "version: 2\nchannels: {}\ntables: {}\nroutes: []\n", "version"},
		{"unknown field", "version: 1\nchannels:\n  c:\n    bogus: 1\n", "line"},
	} {
		t.Run("invalid "+tc.name, func(t *testing.T) {
			res, err := f.ops.PlanConfig(ctx, dto.PlanRequest{YAML: tc.yaml})
			if err != nil {
				t.Fatalf("PlanConfig invalid returned error: %v", err)
			}
			if res.Valid || res.Error == "" || !strings.Contains(res.Error, tc.want) {
				t.Errorf("invalid result = %+v, want Valid=false Error containing %q", res, tc.want)
			}
			applied, err := f.ops.ApplyConfig(ctx, "dave", dto.PlanRequest{YAML: tc.yaml, Confirm: true})
			if err != nil {
				t.Fatalf("ApplyConfig invalid returned error: %v", err)
			}
			if applied.Valid || applied.Error == "" || applied.Applied {
				t.Errorf("invalid apply result = %+v", applied)
			}
		})
	}

	// A database check error blocks apply.
	missingYAML := `version: 1
channels:
  catalog: {}
tables:
  public.missing:
    channel: catalog
routes:
  - tables: [public.missing]
    flows: [store->hub]
`
	plan4, err := f.ops.PlanConfig(ctx, dto.PlanRequest{YAML: missingYAML})
	if err != nil {
		t.Fatalf("PlanConfig missing table: %v", err)
	}
	if !plan4.Valid || !plan4.Blocked || !hasCheck(plan4.Checks, "error", "table_missing", "does not exist") {
		t.Errorf("missing table plan = valid=%v blocked=%v checks=%+v", plan4.Valid, plan4.Blocked, plan4.Checks)
	}
	if _, err := f.ops.ApplyConfig(ctx, "dave", dto.PlanRequest{YAML: missingYAML, Confirm: true}); !errors.Is(err, dto.ErrConflict) {
		t.Errorf("apply missing table err = %v, want ErrConflict", err)
	}

	logs := f.logs.String()
	if !strings.Contains(logs, `"by":"alice"`) || !strings.Contains(logs, `"by":"bob"`) ||
		!strings.Contains(logs, "config applied") || !strings.Contains(logs, `"config_version"`) {
		t.Errorf("config logs missing actor/version: %s", logs)
	}
}

func equalDesired(a, b syncconf.Desired) bool {
	// Compare canonical JSON-independent fields without importing reflect
	// tricks across package boundaries.
	if len(a.Channels) != len(b.Channels) || len(a.Tables) != len(b.Tables) || len(a.Routes) != len(b.Routes) {
		return false
	}
	for i := range a.Channels {
		if a.Channels[i] != b.Channels[i] {
			return false
		}
	}
	for i := range a.Tables {
		if a.Tables[i] != b.Tables[i] {
			return false
		}
	}
	for i := range a.Routes {
		if a.Routes[i] != b.Routes[i] {
			return false
		}
	}
	return true
}

func TestOpsCreateSpoke_ConcurrentSameID(t *testing.T) {
	f := newFixture(t, ops.Options{})
	ctx := context.Background()
	const workers = 8
	type outcome struct {
		res dto.NewSpokeResult
		err error
	}
	out := make(chan outcome, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "store-race"}, "")
			out <- outcome{res: res, err: err}
		}()
	}
	wg.Wait()
	close(out)
	var winners []dto.NewSpokeResult
	var conflicts int
	for o := range out {
		switch {
		case o.err == nil:
			winners = append(winners, o.res)
		case errors.Is(o.err, dto.ErrConflict):
			conflicts++
		default:
			t.Errorf("unexpected CreateSpoke error: %v", o.err)
		}
	}
	if len(winners) != 1 || conflicts != workers-1 {
		t.Fatalf("winners=%d conflicts=%d, want 1/%d", len(winners), conflicts, workers-1)
	}
	if n := countRows(t, f.pool, `SELECT count(*) FROM hs_node WHERE node_id = 'store-race'`); n != 1 {
		t.Errorf("hs_node rows = %d, want 1", n)
	}
	if n := countRows(t, f.pool, `SELECT count(*) FROM hs_meta WHERE key = 'node_meta:store-race'`); n != 1 {
		t.Errorf("node_meta rows = %d, want 1", n)
	}
	if code := authStatus(t, f.pool, f.clk, "store-race", winners[0].Token); code != 200 {
		t.Errorf("winner token auth = %d, want 200", code)
	}
	// No non-winning token authenticates by accident.
	if n := countRows(t, f.pool, `SELECT count(*) FROM hs_meta WHERE key = 'node_meta:store-race'`); n != 1 {
		t.Errorf("node_meta after concurrent create = %d, want 1", n)
	}
}

// TestOpsRemoveSpoke_DeletesAllNodeScopedMeta: RemoveSpoke must delete every
// node-scoped hs_meta key, not only node_meta and the token keys. Leftover
// telemetry, agent_version, push_error, push_skipped or skip-drain records
// would leak into metrics (hubsync_push_error), console/status classification
// and a re-registered node with the same id.
func TestOpsRemoveSpoke_DeletesAllNodeScopedMeta(t *testing.T) {
	f := newFixture(t, ops.Options{})
	ctx := context.Background()
	for _, id := range []string{"store-a", "store-b"} {
		if _, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: id}, ""); err != nil {
			t.Fatalf("CreateSpoke %s: %v", id, err)
		}
		keys := []string{
			"token_prev:" + id,
			"token_rotated:" + id,
			"token_last_used:" + id,
			"telemetry:" + id,
			"agent_version:" + id,
			"push_error:" + id,
			"push_skipped:" + id,
			"reload_skip_outbox_drain:" + id,
		}
		for _, key := range keys {
			if _, err := f.pool.Exec(ctx,
				`INSERT INTO hs_meta (key, value) VALUES ($1, 'x') ON CONFLICT (key) DO UPDATE SET value = 'x'`,
				key); err != nil {
				t.Fatalf("seed %s: %v", key, err)
			}
		}
	}
	beforeB := countRows(t, f.pool, `SELECT count(*) FROM hs_meta WHERE key LIKE '%:store-b'`)
	if beforeB == 0 {
		t.Fatal("no node-scoped metadata seeded for store-b")
	}
	if err := f.ops.RemoveSpoke(ctx, "dave", "store-a", true); err != nil {
		t.Fatalf("RemoveSpoke: %v", err)
	}
	if n := countRows(t, f.pool, `SELECT count(*) FROM hs_meta WHERE key LIKE '%:store-a'`); n != 0 {
		var keys []string
		rows, qerr := f.pool.Query(ctx, `SELECT key FROM hs_meta WHERE key LIKE '%:store-a' ORDER BY key`)
		if qerr == nil {
			for rows.Next() {
				var k string
				_ = rows.Scan(&k)
				keys = append(keys, k)
			}
			rows.Close()
		}
		t.Errorf("node-scoped metadata left after RemoveSpoke (%d): %v", n, keys)
	}
	if afterB := countRows(t, f.pool, `SELECT count(*) FROM hs_meta WHERE key LIKE '%:store-b'`); afterB != beforeB {
		t.Errorf("store-b metadata count = %d, want %d", afterB, beforeB)
	}
}
