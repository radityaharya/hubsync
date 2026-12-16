//go:build integration

package testutil

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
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

	pool, err := pgxpool.New(ctx, withDB(baseDSN, name))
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

// DSN returns the connection string of the pool's database.
func DSN(t testing.TB, pool *pgxpool.Pool) string {
	t.Helper()
	return pool.Config().ConnString()
}
