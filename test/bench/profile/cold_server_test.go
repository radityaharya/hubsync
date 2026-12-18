//go:build integration && bench

package profile_test

import (
	"context"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/db"
)

const coldDBName = "hs_stmt_profile_cold"

// coldDSN rewrites the path of HS_PG_DSN to the named database.
func coldDSN(t *testing.T) string {
	t.Helper()
	base := os.Getenv("HS_PG_DSN")
	if base == "" {
		t.Skip("HS_PG_DSN not set; cold restart experiment needs the shared throwaway server")
	}
	u, err := url.Parse(base)
	if err != nil {
		t.Fatalf("parse HS_PG_DSN: %v", err)
	}
	u.Path = "/" + coldDBName
	return u.String()
}

// TestStmtProfile_ColdServerPrepare seeds a fixed database and leaves it behind
// for a server restart, so the next phase measures a truly cold shared_buffers.
// Run with HS_PROFILE_COLD_PHASE=prepare, restart the Postgres container, then
// run with HS_PROFILE_COLD_PHASE=measure.
func TestStmtProfile_ColdServerPrepare(t *testing.T) {
	if os.Getenv("HS_PROFILE_COLD_PHASE") != "prepare" {
		t.Skip("set HS_PROFILE_COLD_PHASE=prepare to run the cold-server prepare phase")
	}
	ctx := context.Background()
	base := os.Getenv("HS_PG_DSN")
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("admin connect: %v", err)
	}
	defer func() { _ = admin.Close(ctx) }()
	if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+coldDBName+" WITH (FORCE)"); err != nil {
		t.Fatalf("drop old cold db: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+coldDBName); err != nil {
		t.Fatalf("create cold db: %v", err)
	}

	dsn := coldDSN(t)
	pool, err := db.NewPool(ctx, dsn, db.PoolOptions{})
	if err != nil {
		t.Fatalf("open cold pool: %v", err)
	}
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		pool.Close()
		t.Fatalf("migrate cold db: %v", err)
	}
	for _, stmt := range []string{
		"ALTER DATABASE " + coldDBName + " SET hubsync.node_id = 'bench-store'",
		"ALTER DATABASE " + coldDBName + " SET hubsync.max_txn_rows = '500000'",
		"ALTER DATABASE " + coldDBName + " SET hubsync.cross_channel = 'reject'",
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			pool.Close()
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	pool.Close()

	pool, err = db.NewPool(ctx, dsn, db.PoolOptions{})
	if err != nil {
		t.Fatalf("reopen cold pool: %v", err)
	}
	createProfileTable(t, pool, profileBare)
	createProfileTable(t, pool, profileCap)
	seedProfileTable(t, pool, profileBare)
	seedProfileTable(t, pool, profileCap)
	installStatementCapture(t, pool, profileCap)
	pool.Close()
	t.Logf("prepared %s; restart the Postgres container, then run phase=measure", coldDBName)
}

// TestStmtProfile_ColdServerMeasure runs the first UPDATE after a server
// restart and logs it against the warm reps that follow.
func TestStmtProfile_ColdServerMeasure(t *testing.T) {
	if os.Getenv("HS_PROFILE_COLD_PHASE") != "measure" {
		t.Skip("set HS_PROFILE_COLD_PHASE=measure to run the cold-server measure phase")
	}
	ctx := context.Background()
	dsn := coldDSN(t)
	pool, err := db.NewPool(ctx, dsn, db.PoolOptions{})
	if err != nil {
		t.Fatalf("open cold pool: %v", err)
	}
	defer pool.Close()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer conn.Release()

	bareSQL := workloadSQL(profileBare, "all")
	capSQL := workloadSQL(profileCap, "all")
	firstCap := timeUpdateConn(t, conn, capSQL)
	firstBare := timeUpdateConn(t, conn, bareSQL)
	t.Logf("cold-server first captured: %.3f ms wal=%dB load1=%.1f", firstCap.ms, firstCap.walByte, firstCap.l1)
	t.Logf("cold-server first bare: %.3f ms wal=%dB load1=%.1f", firstBare.ms, firstBare.walByte, firstBare.l1)
	for i := 0; i < 4; i++ {
		c := timeUpdateConn(t, conn, capSQL)
		b := timeUpdateConn(t, conn, bareSQL)
		t.Logf("warm rep %d: captured=%.3f ms bare=%.3f ms ratio=%.2fx load1=%.1f",
			i+1, c.ms, b.ms, c.ms/b.ms, c.l1)
	}
}
