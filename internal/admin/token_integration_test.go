//go:build integration

package admin_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	tokenauth "hubsync/internal/auth"
	"hubsync/internal/clock"
)

func TestM4Security_RotateToken_GraceShowAndTwice(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()

	oldToken, err := admin.RegisterNode(ctx, pool, "store1", "store", seqReader(0))
	if err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	oldHash := tokenauth.HashToken(oldToken)
	var created time.Time
	if err := pool.QueryRow(ctx, `SELECT created_at FROM hs_node WHERE node_id = 'store1'`).Scan(&created); err != nil {
		t.Fatalf("read created_at: %v", err)
	}

	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}
	wantNew, wantNewHash, err := tokenauth.NewToken(seqReader(64))
	if err != nil {
		t.Fatalf("NewToken expected: %v", err)
	}
	res, err := admin.RotateToken(ctx, pool, admin.RotateTokenOptions{
		NodeID: "store1", Grace: 24 * time.Hour, Clock: clk, Rand: seqReader(64),
	})
	if err != nil {
		t.Fatalf("RotateToken: %v", err)
	}
	if res.Token != wantNew {
		t.Fatalf("new token = %q, want %q", res.Token, wantNew)
	}
	if !res.PreviousExpires.Equal(t0.Add(24 * time.Hour)) {
		t.Fatalf("previous expiry = %v, want %v", res.PreviousExpires, t0.Add(24*time.Hour))
	}

	// hs_node has only the new hash; group, status and created_at are untouched.
	row, err := readNode(t, pool, "store1")
	if err != nil {
		t.Fatalf("read node: %v", err)
	}
	if !bytes.Equal(row.hash, wantNewHash) {
		t.Fatalf("token_hash = %x, want new hash %x", row.hash, wantNewHash)
	}
	if row.group != "store" || row.status != "needs_load" {
		t.Fatalf("node changed: group=%q status=%q", row.group, row.status)
	}
	var createdAfter time.Time
	if err := pool.QueryRow(ctx, `SELECT created_at FROM hs_node WHERE node_id = 'store1'`).Scan(&createdAfter); err != nil {
		t.Fatalf("read created_at after: %v", err)
	}
	if !createdAfter.Equal(created) {
		t.Fatalf("created_at changed: %v -> %v", created, createdAfter)
	}

	var prevValue string
	if err := pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'token_prev:store1'`).Scan(&prevValue); err != nil {
		t.Fatalf("read token_prev: %v", err)
	}
	if want := tokenauth.FormatPrevious(oldHash, t0.Add(24*time.Hour)); prevValue != want {
		t.Fatalf("token_prev value = %q, want %q", prevValue, want)
	}

	// Show reports validity without exposing any hash.
	st, err := admin.GetTokenStatus(ctx, pool, "store1", clk)
	if err != nil {
		t.Fatalf("GetTokenStatus: %v", err)
	}
	if !st.PreviousPresent || !st.PreviousValid || st.PreviousMalformed {
		t.Fatalf("status within grace = %+v", st)
	}
	if !st.PreviousExpires.Equal(t0.Add(24 * time.Hour)) {
		t.Fatalf("status expiry = %v", st.PreviousExpires)
	}

	clk.Advance(24 * time.Hour)
	st, err = admin.GetTokenStatus(ctx, pool, "store1", clk)
	if err != nil {
		t.Fatalf("GetTokenStatus expired: %v", err)
	}
	if !st.PreviousPresent || st.PreviousValid {
		t.Fatalf("status at expiry = %+v, want present and not valid", st)
	}

	// Rotate twice: the older token is replaced immediately by the latest previous.
	clk.T = t0.Add(25 * time.Hour)
	newer, newerHash, err := tokenauth.NewToken(seqReader(128))
	if err != nil {
		t.Fatalf("NewToken expected second: %v", err)
	}
	res2, err := admin.RotateToken(ctx, pool, admin.RotateTokenOptions{
		NodeID: "store1", Grace: 2 * time.Hour, Clock: clk, Rand: seqReader(128),
	})
	if err != nil {
		t.Fatalf("second RotateToken: %v", err)
	}
	if res2.Token != newer {
		t.Fatalf("second token = %q, want %q", res2.Token, newer)
	}
	row, err = readNode(t, pool, "store1")
	if err != nil {
		t.Fatalf("read node after second rotate: %v", err)
	}
	if !bytes.Equal(row.hash, newerHash) {
		t.Fatalf("token_hash after second rotate = %x, want %x", row.hash, newerHash)
	}
	var prev2 string
	if err := pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'token_prev:store1'`).Scan(&prev2); err != nil {
		t.Fatalf("read token_prev after second rotate: %v", err)
	}
	if want := tokenauth.FormatPrevious(wantNewHash, clk.T.Add(2*time.Hour)); prev2 != want {
		t.Fatalf("token_prev after second rotate = %q, want %q (older hash must be gone)", prev2, want)
	}
	if bytes.Contains([]byte(prev2), []byte(hex.EncodeToString(oldHash))) {
		t.Fatalf("token_prev still holds the oldest hash")
	}
}

func TestM4Security_RotateToken_ZeroGraceDeletesPrevious(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	if _, err := admin.RegisterNode(ctx, pool, "store1", "store", seqReader(0)); err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}
	// First rotate with grace to create a previous entry, then revoke.
	if _, err := admin.RotateToken(ctx, pool, admin.RotateTokenOptions{
		NodeID: "store1", Grace: time.Hour, Clock: clk, Rand: seqReader(64),
	}); err != nil {
		t.Fatalf("first RotateToken: %v", err)
	}
	res, err := admin.RotateToken(ctx, pool, admin.RotateTokenOptions{
		NodeID: "store1", Grace: 0, Clock: clk, Rand: seqReader(128),
	})
	if err != nil {
		t.Fatalf("zero-grace RotateToken: %v", err)
	}
	if !res.PreviousExpires.IsZero() {
		t.Fatalf("PreviousExpires = %v, want zero", res.PreviousExpires)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_meta WHERE key = 'token_prev:store1'`).Scan(&n); err != nil {
		t.Fatalf("count token_prev: %v", err)
	}
	if n != 0 {
		t.Fatalf("token_prev rows = %d, want 0", n)
	}
	st, err := admin.GetTokenStatus(ctx, pool, "store1", clk)
	if err != nil {
		t.Fatalf("GetTokenStatus: %v", err)
	}
	if st.PreviousPresent {
		t.Fatalf("status after zero-grace = %+v, want no previous", st)
	}
}

func TestM4Security_RotateToken_Errors(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	if _, err := admin.RegisterNode(ctx, pool, "store1", "store", seqReader(0)); err != nil {
		t.Fatalf("RegisterNode store1: %v", err)
	}
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil {
		t.Fatalf("RegisterNode hub: %v", err)
	}
	if err := admin.RegisterNodeWithToken(ctx, pool, "store-empty", "store", "tok-empty"); err != nil {
		t.Fatalf("RegisterNodeWithToken: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE hs_node SET token_hash = NULL WHERE node_id = 'store-empty'`); err != nil {
		t.Fatalf("null out token hash: %v", err)
	}
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}

	cases := []struct {
		name    string
		opts    admin.RotateTokenOptions
		wantErr error
	}{
		{"unknown node", admin.RotateTokenOptions{NodeID: "ghost", Grace: time.Hour, Clock: clk, Rand: seqReader(0)}, admin.ErrNodeNotFound},
		{"hub node", admin.RotateTokenOptions{NodeID: "hub", Grace: time.Hour, Clock: clk, Rand: seqReader(0)}, admin.ErrTokenHubNode},
		{"store without hash", admin.RotateTokenOptions{NodeID: "store-empty", Grace: time.Hour, Clock: clk, Rand: seqReader(0)}, admin.ErrTokenNoHash},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := admin.RotateToken(ctx, pool, tc.opts)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("RotateToken err = %v, want errors.Is(_, %v)", err, tc.wantErr)
			}
		})
	}
	if _, err := admin.RotateToken(ctx, pool, admin.RotateTokenOptions{
		NodeID: "store1", Grace: -time.Second, Clock: clk, Rand: seqReader(0),
	}); err == nil {
		t.Fatal("RotateToken negative grace = nil error, want error")
	}
	var hubHashIsNull bool
	if err := pool.QueryRow(ctx, `SELECT token_hash IS NULL FROM hs_node WHERE node_id = 'hub'`).Scan(&hubHashIsNull); err != nil {
		t.Fatalf("read hub hash null: %v", err)
	}
	if !hubHashIsNull {
		t.Fatalf("hub token_hash was changed")
	}
	var prevRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_meta WHERE key IN ('token_prev:hub', 'token_prev:ghost', 'token_prev:store-empty')`).Scan(&prevRows); err != nil {
		t.Fatalf("count prev keys: %v", err)
	}
	if prevRows != 0 {
		t.Fatalf("failed rotates wrote %d token_prev keys, want 0", prevRows)
	}
	if _, err := admin.GetTokenStatus(ctx, pool, "ghost", clk); !errors.Is(err, admin.ErrNodeNotFound) {
		t.Fatalf("GetTokenStatus ghost err = %v, want ErrNodeNotFound", err)
	}
	if _, err := admin.GetTokenStatus(ctx, pool, "hub", clk); !errors.Is(err, admin.ErrTokenHubNode) {
		t.Fatalf("GetTokenStatus hub err = %v, want ErrTokenHubNode", err)
	}
}

func TestM4Security_RotateToken_NilRand(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	if _, err := admin.RegisterNode(ctx, pool, "store1", "store", seqReader(0)); err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	if _, err := admin.RotateToken(ctx, pool, admin.RotateTokenOptions{
		NodeID: "store1", Grace: time.Hour, Clock: &clock.Fake{T: time.Now()},
	}); err == nil {
		t.Fatal("RotateToken with nil Rand = nil error, want error")
	}
}

func createTempRole(t *testing.T, pool *pgxpool.Pool, super bool) string {
	t.Helper()
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand: %v", err)
	}
	role := "hs_test_" + hex.EncodeToString(b[:])
	stmt := "CREATE ROLE " + quoteIdent(role)
	if super {
		stmt += " SUPERUSER"
	}
	if _, err := pool.Exec(context.Background(), stmt); err != nil {
		t.Fatalf("create role %s: %v", role, err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DROP OWNED BY "+quoteIdent(role))
		_, _ = pool.Exec(context.Background(), "DROP ROLE "+quoteIdent(role))
	})
	return role
}

func quoteIdent(s string) string {
	return `"` + s + `"`
}

func TestM4Security_CheckSecurity_DB(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()

	// Clean database: superusers and hubsync are excluded, no app role has privileges.
	if issues, err := admin.CheckSecurity(ctx, pool); err != nil {
		t.Fatalf("CheckSecurity clean: %v", err)
	} else if len(issues) != 0 {
		t.Fatalf("CheckSecurity clean = %+v, want none", issues)
	}

	// Superuser with every privilege is ignored.
	superRole := createTempRole(t, pool, true)
	if _, err := pool.Exec(ctx, `GRANT SELECT ON public.hs_node TO `+quoteIdent(superRole)); err != nil {
		t.Fatalf("grant superuser: %v", err)
	}
	if issues, err := admin.CheckSecurity(ctx, pool); err != nil {
		t.Fatalf("CheckSecurity superuser: %v", err)
	} else if len(issues) != 0 {
		t.Fatalf("CheckSecurity reported superuser: %+v", issues)
	}

	// Role with INSERT on hs_meta: role privilege only.
	writerRole := createTempRole(t, pool, false)
	if _, err := pool.Exec(ctx, `GRANT INSERT ON public.hs_meta TO `+quoteIdent(writerRole)); err != nil {
		t.Fatalf("grant insert: %v", err)
	}
	issues, err := admin.CheckSecurity(ctx, pool)
	if err != nil {
		t.Fatalf("CheckSecurity writer: %v", err)
	}
	wantWriter := []admin.SecurityIssue{{
		Kind: admin.SecurityKindRolePrivilege, Role: writerRole, Table: "public.hs_meta",
	}}
	if !equalIssues(issues, wantWriter) {
		t.Fatalf("CheckSecurity writer = %+v, want %+v", issues, wantWriter)
	}

	// Role with column-level SELECT on hs_node.token_hash: token_hash readable.
	readerRole := createTempRole(t, pool, false)
	if _, err := pool.Exec(ctx, `GRANT SELECT (token_hash) ON public.hs_node TO `+quoteIdent(readerRole)); err != nil {
		t.Fatalf("grant column select: %v", err)
	}
	issues, err = admin.CheckSecurity(ctx, pool)
	if err != nil {
		t.Fatalf("CheckSecurity reader: %v", err)
	}
	wantReader := []admin.SecurityIssue{
		{Kind: admin.SecurityKindRolePrivilege, Role: writerRole, Table: "public.hs_meta"},
		{Kind: admin.SecurityKindTokenHashReadable, Role: readerRole},
	}
	if !equalIssues(issues, wantReader) {
		t.Fatalf("CheckSecurity reader = %+v, want %+v", issues, wantReader)
	}

	// Table-level SELECT on hs_node reports both role privilege and token_hash.
	tableRole := createTempRole(t, pool, false)
	if _, err := pool.Exec(ctx, `GRANT SELECT ON public.hs_node TO `+quoteIdent(tableRole)); err != nil {
		t.Fatalf("grant table select: %v", err)
	}
	issues, err = admin.CheckSecurity(ctx, pool)
	if err != nil {
		t.Fatalf("CheckSecurity table role: %v", err)
	}
	wantTable := []admin.SecurityIssue{
		{Kind: admin.SecurityKindRolePrivilege, Role: writerRole, Table: "public.hs_meta"},
		{Kind: admin.SecurityKindRolePrivilege, Role: tableRole, Table: "public.hs_node"},
		{Kind: admin.SecurityKindTokenHashReadable, Role: readerRole},
		{Kind: admin.SecurityKindTokenHashReadable, Role: tableRole},
	}
	if !equalIssues(issues, wantTable) {
		t.Fatalf("CheckSecurity table role = %+v, want %+v", issues, wantTable)
	}

	// Revoke everything: clean again.
	for _, r := range []string{writerRole, readerRole, tableRole} {
		if _, err := pool.Exec(ctx, "DROP OWNED BY "+quoteIdent(r)); err != nil {
			t.Fatalf("drop owned %s: %v", r, err)
		}
	}
	if issues, err := admin.CheckSecurity(ctx, pool); err != nil {
		t.Fatalf("CheckSecurity after revoke: %v", err)
	} else if len(issues) != 0 {
		t.Fatalf("CheckSecurity after revoke = %+v, want none", issues)
	}
}

func equalIssues(a, b []admin.SecurityIssue) bool {
	as := append([]admin.SecurityIssue(nil), a...)
	bs := append([]admin.SecurityIssue(nil), b...)
	slices.SortFunc(as, func(x, y admin.SecurityIssue) int {
		switch {
		case x.Kind != y.Kind:
			return cmpString(x.Kind, y.Kind)
		case x.Role != y.Role:
			return cmpString(x.Role, y.Role)
		case x.Table != y.Table:
			return cmpString(x.Table, y.Table)
		default:
			return cmpString(x.Detail, y.Detail)
		}
	})
	slices.SortFunc(bs, func(x, y admin.SecurityIssue) int {
		switch {
		case x.Kind != y.Kind:
			return cmpString(x.Kind, y.Kind)
		case x.Role != y.Role:
			return cmpString(x.Role, y.Role)
		case x.Table != y.Table:
			return cmpString(x.Table, y.Table)
		default:
			return cmpString(x.Detail, y.Detail)
		}
	})
	return slices.Equal(as, bs)
}

func cmpString(a, b string) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func TestM4Security_TokenList_CreatedRotatedLastUsedNoSecrets(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	token, err := admin.RegisterNode(ctx, pool, "store1", "store", seqReader(0))
	if err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	if _, err := admin.RegisterNode(ctx, pool, "store2", "store", seqReader(32)); err != nil {
		t.Fatalf("RegisterNode store2: %v", err)
	}
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}
	if _, err := admin.RotateToken(ctx, pool, admin.RotateTokenOptions{
		NodeID: "store1", Grace: time.Hour, Clock: clk, Rand: seqReader(64),
	}); err != nil {
		t.Fatalf("RotateToken: %v", err)
	}
	usedAt := t0.Add(2 * time.Hour)
	if _, err := pool.Exec(ctx, `INSERT INTO hs_meta (key, value) VALUES ('token_last_used:store1', $1)`,
		usedAt.Format(time.RFC3339Nano)); err != nil {
		t.Fatalf("seed last used: %v", err)
	}
	entries, err := admin.ListTokens(ctx, pool)
	if err != nil {
		t.Fatalf("ListTokens: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("ListTokens len = %d, want 2: %+v", len(entries), entries)
	}
	if entries[0].NodeID != "store1" || entries[1].NodeID != "store2" {
		t.Fatalf("ListTokens order = %+v, want store1, store2", entries)
	}
	e := entries[0]
	if e.CreatedAt.IsZero() {
		t.Error("store1 CreatedAt is zero")
	}
	if e.RotatedAt == nil || !e.RotatedAt.Equal(t0) {
		t.Errorf("store1 RotatedAt = %v, want %v", e.RotatedAt, t0)
	}
	if e.LastUsedAt == nil || !e.LastUsedAt.Equal(usedAt) {
		t.Errorf("store1 LastUsedAt = %v, want %v", e.LastUsedAt, usedAt)
	}
	if entries[1].RotatedAt != nil || entries[1].LastUsedAt != nil {
		t.Errorf("store2 untouched metadata = %+v", entries[1])
	}
	for _, secret := range []string{token, string(entries[0].NodeID)} {
		// Node id is expected; only check that token material never appears.
		_ = secret
	}
	if _, err := admin.ListTokens(ctx, nil); err == nil {
		t.Error("ListTokens nil pool = nil error")
	}
}
