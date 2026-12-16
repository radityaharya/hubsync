//go:build integration

package admin_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

func migratedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := testutil.NewDB(t)
	if err := db.Migrate(context.Background(), pool, "up"); err != nil {
		t.Fatalf("db.Migrate: %v", err)
	}
	return pool
}

func seqReader(start byte) *bytes.Reader {
	b := make([]byte, 32)
	for i := range b {
		b[i] = start + byte(i)
	}
	return bytes.NewReader(b)
}

type nodeRow struct {
	group  string
	hash   []byte
	status string
}

func readNode(t *testing.T, pool *pgxpool.Pool, nodeID string) (nodeRow, error) {
	t.Helper()
	var r nodeRow
	var hashIsNull bool
	err := pool.QueryRow(context.Background(),
		`SELECT node_group, token_hash, token_hash IS NULL, status FROM hs_node WHERE node_id = $1`,
		nodeID).Scan(&r.group, &r.hash, &hashIsNull, &r.status)
	if hashIsNull {
		r.hash = nil
	}
	return r, err
}

func TestAdmin_RegisterNode_Store(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()

	token, err := admin.RegisterNode(ctx, pool, "store1", "store", seqReader(0))
	if err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	if len(token) != 43 {
		t.Fatalf("token length = %d, want 43", len(token))
	}
	const wantToken = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
	if token != wantToken {
		t.Fatalf("token = %q, want %q", token, wantToken)
	}

	row, err := readNode(t, pool, "store1")
	if err != nil {
		t.Fatalf("read node: %v", err)
	}
	if row.group != "store" {
		t.Errorf("group = %q, want store", row.group)
	}
	if row.status != "needs_load" {
		t.Errorf("status = %q, want needs_load", row.status)
	}
	sum := sha256.Sum256([]byte(token))
	if !bytes.Equal(row.hash, sum[:]) {
		t.Errorf("token_hash = %x, want sha256(token) %x", row.hash, sum[:])
	}
	if bytes.Equal(row.hash, []byte(token)) {
		t.Errorf("token_hash stores the raw token")
	}
}

func TestAdmin_RegisterNode_DuplicateLeavesHash(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()

	token, err := admin.RegisterNode(ctx, pool, "store1", "store", seqReader(0))
	if err != nil {
		t.Fatalf("first RegisterNode: %v", err)
	}
	first, err := readNode(t, pool, "store1")
	if err != nil {
		t.Fatalf("read node: %v", err)
	}

	token2, err := admin.RegisterNode(ctx, pool, "store1", "store", seqReader(64))
	if !errors.Is(err, admin.ErrNodeExists) {
		t.Fatalf("second RegisterNode err = %v, want ErrNodeExists", err)
	}
	if token2 != "" {
		t.Errorf("second token = %q, want empty", token2)
	}

	second, err := readNode(t, pool, "store1")
	if err != nil {
		t.Fatalf("read node after duplicate: %v", err)
	}
	if !bytes.Equal(first.hash, second.hash) {
		t.Errorf("hash changed: %x -> %x", first.hash, second.hash)
	}
	sum := sha256.Sum256([]byte(token))
	if !bytes.Equal(second.hash, sum[:]) {
		t.Errorf("hash no longer matches first token")
	}
}

func TestAdmin_RegisterNode_Hub(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()

	token, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil)
	if err != nil {
		t.Fatalf("RegisterNode hub: %v", err)
	}
	if token != "" {
		t.Errorf("hub token = %q, want empty", token)
	}
	row, err := readNode(t, pool, "hub")
	if err != nil {
		t.Fatalf("read hub node: %v", err)
	}
	if row.group != "hub" {
		t.Errorf("group = %q, want hub", row.group)
	}
	if row.status != "active" {
		t.Errorf("status = %q, want active", row.status)
	}
	if row.hash != nil {
		t.Errorf("token_hash = %x, want NULL", row.hash)
	}
}

func TestAdmin_RegisterNodeWithToken_ComposeToken(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()

	raw, err := os.ReadFile("../../deploy/secrets/store1.token")
	if err != nil {
		t.Fatalf("read compose token: %v", err)
	}
	token := strings.TrimRight(string(raw), "\r\n\t ")
	if err := admin.RegisterNodeWithToken(ctx, pool, "store1", "store", token); err != nil {
		t.Fatalf("RegisterNodeWithToken: %v", err)
	}
	row, err := readNode(t, pool, "store1")
	if err != nil {
		t.Fatalf("read node: %v", err)
	}
	sum := sha256.Sum256([]byte(token))
	if !bytes.Equal(row.hash, sum[:]) {
		t.Errorf("token_hash = %x, want %x", row.hash, sum[:])
	}
	if row.status != "needs_load" {
		t.Errorf("status = %q, want needs_load", row.status)
	}
}

func TestAdmin_RegisterNode_ConcurrentDouble(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()

	type result struct {
		token string
		err   error
	}
	results := make([]result, 2)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			tok, err := admin.RegisterNode(ctx, pool, "store9", "store", seqReader(byte(i*64)))
			results[i] = result{token: tok, err: err}
		}(i)
	}
	close(start)
	wg.Wait()

	var wins int
	var winnerToken string
	for _, r := range results {
		switch {
		case r.err == nil:
			wins++
			winnerToken = r.token
		case errors.Is(r.err, admin.ErrNodeExists):
		default:
			t.Errorf("unexpected error: %v", r.err)
		}
	}
	if wins != 1 {
		t.Fatalf("wins = %d, want 1 (results: %+v)", wins, results)
	}
	row, err := readNode(t, pool, "store9")
	if err != nil {
		t.Fatalf("read node: %v", err)
	}
	sum := sha256.Sum256([]byte(winnerToken))
	if !bytes.Equal(row.hash, sum[:]) {
		t.Errorf("stored hash = %x, want winner hash %x", row.hash, sum[:])
	}
}
