package db

import (
	"context"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"hubsync/migrations"
	sqlfs "hubsync/sql"
)

var syncSchemaVersionSQL = sqlfs.Must("db_sync_schema_version.sql")

// Migrate runs embedded migrations on pool. dir is "up" (all), "down" (one step), "reset" (down to 0).
//
// After up and down it sets hs_meta.schema_version to the resulting goose
// version (spec section 10 step 6), so /hello and the console report the real
// schema even when `admin init` wrote an older value. The write is a separate,
// idempotent statement after goose finishes (goose commits each migration in
// its own transaction); a failed write is returned and the next run repairs it.
// reset drops hs_meta, so nothing is written.
func Migrate(ctx context.Context, pool *pgxpool.Pool, dir string) error {
	sqlDB := stdlib.OpenDBFromPool(pool)
	defer func() { _ = sqlDB.Close() }()

	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("db: migrate: session locker: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, migrations.FS,
		goose.WithSessionLocker(locker))
	if err != nil {
		return fmt.Errorf("db: migrate: provider: %w", err)
	}

	switch dir {
	case "up":
		_, err = provider.Up(ctx)
	case "down":
		_, err = provider.Down(ctx)
	case "reset":
		_, err = provider.DownTo(ctx, 0)
	default:
		return fmt.Errorf("db: migrate: unknown direction %q", dir)
	}
	if err != nil {
		return fmt.Errorf("db: migrate %s: %w", dir, err)
	}
	if dir == "reset" {
		return nil
	}
	return syncSchemaVersionMeta(ctx, pool)
}

// syncSchemaVersionMeta copies the goose version into hs_meta.schema_version.
// Version 0 (a down from the first migration) means hs_meta is gone.
func syncSchemaVersionMeta(ctx context.Context, pool *pgxpool.Pool) error {
	v, err := MigrationVersion(ctx, pool)
	if err != nil {
		return err
	}
	if v == 0 {
		return nil
	}
	if _, err := pool.Exec(ctx, syncSchemaVersionSQL, strconv.FormatInt(v, 10)); err != nil {
		return fmt.Errorf("db: migrate: set hs_meta schema_version: %w", err)
	}
	return nil
}

// MigrationVersion returns the highest migration version recorded in the database.
func MigrationVersion(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	sqlDB := stdlib.OpenDBFromPool(pool)
	defer func() { _ = sqlDB.Close() }()

	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, migrations.FS)
	if err != nil {
		return 0, fmt.Errorf("db: migration version: provider: %w", err)
	}
	v, err := provider.GetDBVersion(ctx)
	if err != nil {
		return 0, fmt.Errorf("db: migration version: %w", err)
	}
	return v, nil
}
