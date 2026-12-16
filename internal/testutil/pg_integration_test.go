//go:build integration

package testutil

import (
	"context"
	"net/url"
	"testing"
)

func TestNewDB_UsesExternalServerWhenDSNSet(t *testing.T) {
	ctx := context.Background()

	// Obtain the DSN of the current testutil server and point HS_PG_DSN at its
	// maintenance database so NewDB must take the external-server path.
	base := NewDB(t)
	u, err := url.Parse(DSN(t, base))
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	u.Path = "/postgres"
	t.Setenv("HS_PG_DSN", u.String())
	// Registered before t.Setenv's cleanup so it runs after the env is restored.
	t.Cleanup(resetForTest)
	resetForTest()

	a, b := NewDB(t), NewDB(t)
	if DSN(t, a) == DSN(t, b) {
		t.Fatal("DSNs should differ")
	}
	if _, err := a.Exec(ctx, "CREATE TABLE only_in_a (id int)"); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := b.QueryRow(ctx, "SELECT count(*) FROM pg_tables WHERE tablename='only_in_a'").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatal("databases are not isolated")
	}
}

func TestWithDB(t *testing.T) {
	tests := []struct {
		name string
		dsn  string
		want string
	}{
		{
			name: "password and query string",
			dsn:  "postgres://postgres:postgres@127.0.0.1:55432/postgres?sslmode=disable",
			want: "postgres://postgres:postgres@127.0.0.1:55432/hs_abc123?sslmode=disable",
		},
		{
			name: "no password or query",
			dsn:  "postgres://postgres@127.0.0.1:5432/postgres",
			want: "postgres://postgres@127.0.0.1:5432/hs_abc123",
		},
		{
			name: "query with extra params",
			dsn:  "postgres://u:p%40ss@db.example:5432/other?sslmode=disable&connect_timeout=5",
			want: "postgres://u:p%40ss@db.example:5432/hs_abc123?sslmode=disable&connect_timeout=5",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := withDB(tt.dsn, "hs_abc123"); got != tt.want {
				t.Fatalf("withDB(%q) = %q, want %q", tt.dsn, got, tt.want)
			}
		})
	}
}
