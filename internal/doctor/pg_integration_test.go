//go:build integration

package doctor_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/clock"
	"hubsync/internal/config"
	"hubsync/internal/db"
	"hubsync/internal/doctor"
	"hubsync/internal/testutil"
)

func hubCfg(dsn string) *config.Config {
	cfg := config.Default()
	cfg.NodeID = "hub"
	cfg.Role = config.RoleHub
	cfg.DatabaseURL = dsn
	cfg.Hub.InsecurePlaintext = true
	return cfg
}

func findCheck(t *testing.T, rep doctor.Report, name string) doctor.Check {
	t.Helper()
	for _, c := range rep.Checks {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("check %q not found in %+v", name, rep.Checks)
	return doctor.Check{}
}

func TestDoctorIntegration_DBChecksHealthyOnMigratedDB(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	pg, err := doctor.OpenPG(ctx, testutil.DSN(t, pool))
	if err != nil {
		t.Fatalf("OpenPG: %v", err)
	}
	defer pg.Close()

	rep := doctor.Run(ctx, hubCfg(testutil.DSN(t, pool)), doctor.Env{
		Clock:           clock.Real{},
		DB:              pg,
		BinaryMigration: doctor.BinaryMigrationVersion(),
		StatFS:          doctor.RealStatFS,
	})
	if rep.ExitCode() != 0 {
		t.Fatalf("ExitCode = %d, want 0: %+v", rep.ExitCode(), rep.Checks)
	}
	for _, name := range []string{
		"database", "server_version", "privileges", "schema", "capture",
		"capture_functions", "max_connections", "track_functions", "timeouts",
		"pg_stat_statements", "applying_role", "prepared_transactions",
	} {
		c := findCheck(t, rep, name)
		if c.Status != doctor.StatusOK {
			t.Errorf("check %s = %+v, want ok", name, c)
		}
	}
	dbCheck := findCheck(t, rep, "database")
	if !strings.Contains(dbCheck.Detail, "reachable") {
		t.Errorf("database detail = %q, want latency", dbCheck.Detail)
	}
	server := findCheck(t, rep, "server_version")
	if !strings.Contains(server.Detail, "wal_level=") {
		t.Errorf("server_version detail = %q, want wal_level reported", server.Detail)
	}
	prep := findCheck(t, rep, "prepared_transactions")
	if !strings.Contains(prep.Detail, "max_prepared_transactions=") {
		t.Errorf("prepared_transactions detail = %q, want max_prepared_transactions reported", prep.Detail)
	}
}

func TestDoctorIntegration_SchemaFailsOnUnmigratedDB(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)
	dsn := testutil.DSN(t, pool)
	pg, err := doctor.OpenPG(ctx, dsn)
	if err != nil {
		t.Fatalf("OpenPG: %v", err)
	}
	defer pg.Close()

	rep := doctor.Run(ctx, hubCfg(dsn), doctor.Env{
		Clock:           clock.Real{},
		DB:              pg,
		BinaryMigration: doctor.BinaryMigrationVersion(),
		StatFS:          doctor.RealStatFS,
	})
	if rep.ExitCode() != 2 {
		t.Fatalf("ExitCode = %d, want 2: %+v", rep.ExitCode(), rep.Checks)
	}
	schema := findCheck(t, rep, "schema")
	if schema.Status != doctor.StatusFail || !strings.Contains(schema.Detail, "missing") {
		t.Errorf("schema = %+v, want fail listing missing hs_ tables", schema)
	}
	priv := findCheck(t, rep, "privileges")
	if priv.Status != doctor.StatusOK {
		t.Errorf("privileges = %+v, want ok because the test role can create tables", priv)
	}
}

func TestDoctorIntegration_UnmigratedDBReadOnlyAndClear(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)
	dsn := testutil.DSN(t, pool)
	var gooseBefore bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('public.goose_db_version') IS NOT NULL`).Scan(&gooseBefore); err != nil {
		t.Fatalf("check goose_db_version before doctor: %v", err)
	}
	if gooseBefore {
		t.Fatal("fresh database already has goose_db_version")
	}
	pg, err := doctor.OpenPG(ctx, dsn)
	if err != nil {
		t.Fatalf("OpenPG: %v", err)
	}
	defer pg.Close()

	rep := doctor.Run(ctx, hubCfg(dsn), doctor.Env{
		Clock:           clock.Real{},
		DB:              pg,
		BinaryMigration: doctor.BinaryMigrationVersion(),
		StatFS:          doctor.RealStatFS,
	})
	if rep.ExitCode() != 2 {
		t.Fatalf("ExitCode = %d, want 2: %+v", rep.ExitCode(), rep.Checks)
	}
	var gooseTable bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('public.goose_db_version') IS NOT NULL`).Scan(&gooseTable); err != nil {
		t.Fatalf("check goose_db_version after doctor: %v", err)
	}
	if gooseTable {
		t.Error("doctor created goose_db_version on an unmigrated database")
	}
	schema := findCheck(t, rep, "schema")
	if schema.Status != doctor.StatusFail ||
		!strings.Contains(schema.Detail, "missing hs_ tables") ||
		!strings.Contains(schema.Detail, "database migration 0") {
		t.Errorf("schema = %+v, want fail for missing hs_ tables at migration 0", schema)
	}
	capture := findCheck(t, rep, "capture")
	if capture.Status != doctor.StatusFail ||
		!strings.Contains(capture.Detail, "hs_table table is missing") ||
		!strings.Contains(capture.Fix, "admin migrate up") {
		t.Errorf("capture = %+v, want clear fail naming the missing hs_table and migrate up", capture)
	}
	applying := findCheck(t, rep, "applying_role")
	if applying.Status != doctor.StatusFail ||
		!strings.Contains(applying.Detail, "hs_meta table is missing") ||
		!strings.Contains(applying.Fix, "admin migrate up") {
		t.Errorf("applying_role = %+v, want clear fail naming the missing hs_meta and migrate up", applying)
	}
	for _, c := range rep.Checks {
		if strings.Contains(c.Detail, "SQLSTATE") || strings.Contains(c.Detail, "ERROR:") {
			t.Errorf("check %s leaks a raw SQL error: %+v", c.Name, c)
		}
	}
}

func TestDoctorIntegration_SchemaFailsWhenMigrationBehind(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if err := db.Migrate(ctx, pool, "down"); err != nil {
		t.Fatalf("migrate down: %v", err)
	}
	dsn := testutil.DSN(t, pool)
	pg, err := doctor.OpenPG(ctx, dsn)
	if err != nil {
		t.Fatalf("OpenPG: %v", err)
	}
	defer pg.Close()

	rep := doctor.Run(ctx, hubCfg(dsn), doctor.Env{
		Clock:           clock.Real{},
		DB:              pg,
		BinaryMigration: doctor.BinaryMigrationVersion(),
		StatFS:          doctor.RealStatFS,
	})
	if rep.ExitCode() != 2 {
		t.Fatalf("ExitCode = %d, want 2: %+v", rep.ExitCode(), rep.Checks)
	}
	schema := findCheck(t, rep, "schema")
	if schema.Status != doctor.StatusFail || !strings.Contains(schema.Detail, "migration") {
		t.Errorf("schema = %+v, want fail mentioning migration version", schema)
	}
}

func TestDoctorIntegration_SchemaFailsWhenTableMissing(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if _, err := pool.Exec(ctx, `DROP TABLE public.hs_conflict_log`); err != nil {
		t.Fatalf("drop table: %v", err)
	}
	dsn := testutil.DSN(t, pool)
	pg, err := doctor.OpenPG(ctx, dsn)
	if err != nil {
		t.Fatalf("OpenPG: %v", err)
	}
	defer pg.Close()

	rep := doctor.Run(ctx, hubCfg(dsn), doctor.Env{
		Clock:           clock.Real{},
		DB:              pg,
		BinaryMigration: doctor.BinaryMigrationVersion(),
		StatFS:          doctor.RealStatFS,
	})
	schema := findCheck(t, rep, "schema")
	if schema.Status != doctor.StatusFail || !strings.Contains(schema.Detail, "hs_conflict_log") {
		t.Errorf("schema = %+v, want fail naming hs_conflict_log", schema)
	}
}

func TestDoctorIntegration_TimeoutsWarnFromDatabaseSettings(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	var dbName string
	if err := pool.QueryRow(ctx, `SELECT current_database()`).Scan(&dbName); err != nil {
		t.Fatalf("current_database: %v", err)
	}
	stmt := "ALTER DATABASE " + pgx.Identifier{dbName}.Sanitize() + " SET statement_timeout = '5s'"
	if _, err := pool.Exec(ctx, stmt); err != nil {
		t.Fatalf("%s: %v", stmt, err)
	}
	dsn := testutil.DSN(t, pool)
	pg, err := doctor.OpenPG(ctx, dsn)
	if err != nil {
		t.Fatalf("OpenPG: %v", err)
	}
	defer pg.Close()

	rep := doctor.Run(ctx, hubCfg(dsn), doctor.Env{
		Clock:           clock.Real{},
		DB:              pg,
		BinaryMigration: doctor.BinaryMigrationVersion(),
		StatFS:          doctor.RealStatFS,
	})
	timeouts := findCheck(t, rep, "timeouts")
	if timeouts.Status != doctor.StatusWarn || !strings.Contains(timeouts.Detail, "statement_timeout") {
		t.Errorf("timeouts = %+v, want warn for statement_timeout=5s", timeouts)
	}
	if rep.ExitCode() != 1 {
		t.Errorf("ExitCode = %d, want 1 for warnings only: %+v", rep.ExitCode(), rep.Checks)
	}
}

func TestDoctorIntegration_MaxConnectionsExceededFails(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	pg, err := doctor.OpenPG(ctx, dsn)
	if err != nil {
		t.Fatalf("OpenPG: %v", err)
	}
	defer pg.Close()
	settings, err := pg.Settings(ctx)
	if err != nil {
		t.Fatalf("Settings: %v", err)
	}
	cfg := hubCfg(dsn)
	cfg.Hub.ApplyWorkers = settings.MaxConnections // +8 headroom exceeds max_connections

	rep := doctor.Run(ctx, cfg, doctor.Env{
		Clock:           clock.Real{},
		DB:              pg,
		BinaryMigration: doctor.BinaryMigrationVersion(),
		StatFS:          doctor.RealStatFS,
	})
	mc := findCheck(t, rep, "max_connections")
	if mc.Status != doctor.StatusFail || !strings.Contains(mc.Detail, "max_connections") {
		t.Errorf("max_connections = %+v, want fail", mc)
	}
	if rep.ExitCode() != 2 {
		t.Errorf("ExitCode = %d, want 2", rep.ExitCode())
	}
}

func TestDoctorIntegration_ApplyingRoleMissingWarns(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if _, err := pool.Exec(ctx, `DELETE FROM hs_meta WHERE key = 'applying_role'`); err != nil {
		t.Fatalf("delete applying_role: %v", err)
	}
	dsn := testutil.DSN(t, pool)
	pg, err := doctor.OpenPG(ctx, dsn)
	if err != nil {
		t.Fatalf("OpenPG: %v", err)
	}
	defer pg.Close()
	rep := doctor.Run(ctx, hubCfg(dsn), doctor.Env{
		Clock:           clock.Real{},
		DB:              pg,
		BinaryMigration: doctor.BinaryMigrationVersion(),
		StatFS:          doctor.RealStatFS,
	})
	c := findCheck(t, rep, "applying_role")
	if c.Status != doctor.StatusWarn || !strings.Contains(c.Detail, "applying_role") {
		t.Errorf("applying_role = %+v, want warn about missing key", c)
	}
	if rep.ExitCode() != 1 {
		t.Errorf("ExitCode = %d, want 1", rep.ExitCode())
	}
}
