//go:build integration

package testutil

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"hubsync/internal/db"
)

// PGVersion returns $HS_PG_VERSION or "18".
func PGVersion() string {
	if v := os.Getenv("HS_PG_VERSION"); v != "" {
		return v
	}
	return "18"
}

var (
	once    sync.Once
	baseDSN string
	baseErr error
)

func startContainer() {
	ctx := context.Background()
	c, err := postgres.Run(ctx, "postgres:"+PGVersion()+"-alpine",
		postgres.WithDatabase("postgres"),
		postgres.WithUsername("postgres"),
		postgres.WithPassword("postgres"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(90*time.Second)),
	)
	if err != nil {
		baseErr = fmt.Errorf("start postgres container: %w", err)
		return
	}
	baseDSN, baseErr = c.ConnectionString(ctx, "sslmode=disable")
}

func withDB(dsn, name string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return dsn
	}
	u.Path = "/" + name
	return u.String()
}

// NewDB returns a pool on a fresh database inside one container shared per test binary.
func NewDB(t testing.TB) *pgxpool.Pool {
	t.Helper()
	once.Do(startContainer)
	if baseErr != nil {
		t.Fatalf("testutil: %v", baseErr)
	}
	ctx := context.Background()
	var b [6]byte
	_, _ = rand.Read(b[:])
	name := "hs_" + hex.EncodeToString(b[:])

	admin, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatalf("testutil: admin connect: %v", err)
	}
	defer func() { _ = admin.Close(ctx) }()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatalf("testutil: create database: %v", err)
	}

	pool, err := db.NewPool(ctx, withDB(baseDSN, name), db.PoolOptions{})
	if err != nil {
		t.Fatalf("testutil: pool: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		a, err := pgx.Connect(context.Background(), baseDSN)
		if err != nil {
			return
		}
		defer func() { _ = a.Close(context.Background()) }()
		_, _ = a.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
	})
	return pool
}

// NewMigratedDB creates a fresh database, migrates it up, and sets the
// per-database hubsync.node_id, max_txn_rows and cross_channel settings for
// nodeID. The returned pool is recreated after ALTER DATABASE so its
// connections see the settings.
func NewMigratedDB(t testing.TB, nodeID string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	pool := NewDB(t)
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("testutil: migrate up: %v", err)
	}

	var dbName string
	if err := pool.QueryRow(ctx, "SELECT current_database()").Scan(&dbName); err != nil {
		t.Fatalf("testutil: current_database: %v", err)
	}
	ident := pgx.Identifier{dbName}.Sanitize()
	lit := "'" + strings.ReplaceAll(nodeID, "'", "''") + "'"
	for _, stmt := range []string{
		"ALTER DATABASE " + ident + " SET hubsync.node_id = " + lit,
		"ALTER DATABASE " + ident + " SET hubsync.max_txn_rows = '500000'",
		"ALTER DATABASE " + ident + " SET hubsync.cross_channel = 'reject'",
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("testutil: %s: %v", stmt, err)
		}
	}
	dsn := DSN(t, pool)
	pool.Close()

	newPool, err := db.NewPool(ctx, dsn, db.PoolOptions{})
	if err != nil {
		t.Fatalf("testutil: reopen migrated pool: %v", err)
	}
	t.Cleanup(newPool.Close)
	return newPool
}

// DSN returns the connection string of the pool's database.
func DSN(t testing.TB, pool *pgxpool.Pool) string {
	t.Helper()
	return pool.Config().ConnString()
}
