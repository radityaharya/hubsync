package doctor

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	sqlfs "hubsync/sql"
)

var (
	doctorSettingsSQL         = sqlfs.Must("doctor_settings.sql")
	doctorPrivilegesSQL       = sqlfs.Must("doctor_privileges.sql")
	doctorHSTablesSQL         = sqlfs.Must("doctor_hs_tables.sql")
	doctorMigrationVersionSQL = sqlfs.Must("doctor_migration_version.sql")
	doctorPGStatStatementsSQL = sqlfs.Must("doctor_pg_stat_statements.sql")
	doctorApplyingRoleSQL     = sqlfs.Must("doctor_applying_role.sql")
	doctorPreparedXactsSQL    = sqlfs.Must("doctor_prepared_xacts.sql")
)

// isUndefinedTable reports whether err is PostgreSQL's undefined_table error.
// Checked on an unmigrated database where the table doctor probes (hs_meta,
// goose_db_version) does not exist yet.
func isUndefinedTable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "42P01"
}

// PG implements DB over a pgx pool. Unlike db.NewPool it does not ping or run
// AfterConnect DDL on open, so doctor never writes to the database and the
// database check measures the real connection and ping latency.
type PG struct {
	pool *pgxpool.Pool
}

var _ DB = (*PG)(nil)

// OpenPG parses dsn and creates a lazy pool. The first query connects.
func OpenPG(ctx context.Context, dsn string) (*PG, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("doctor: parse database dsn: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("doctor: create database pool: %w", err)
	}
	return &PG{pool: pool}, nil
}

// Close releases the pool's connections.
func (p *PG) Close() {
	if p != nil && p.pool != nil {
		p.pool.Close()
	}
}

// Ping checks that a database connection is usable.
func (p *PG) Ping(ctx context.Context) error {
	if err := p.pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping: %w", err)
	}
	return nil
}

// Settings reads the PostgreSQL settings the checks need.
func (p *PG) Settings(ctx context.Context) (Settings, error) {
	rows, err := p.pool.Query(ctx, doctorSettingsSQL)
	if err != nil {
		return Settings{}, fmt.Errorf("read pg_settings: %w", err)
	}
	defer rows.Close()

	var s Settings
	foundVersion := false
	for rows.Next() {
		var name, setting, unit string
		if err := rows.Scan(&name, &setting, &unit); err != nil {
			return Settings{}, fmt.Errorf("scan pg_settings: %w", err)
		}
		switch name {
		case "server_version_num":
			n, err := strconv.Atoi(setting)
			if err != nil {
				return Settings{}, fmt.Errorf("parse server_version_num %q: %w", setting, err)
			}
			s.ServerVersionNum = n
			foundVersion = true
		case "wal_level":
			s.WalLevel = setting
		case "max_connections":
			n, err := strconv.Atoi(setting)
			if err != nil {
				return Settings{}, fmt.Errorf("parse max_connections %q: %w", setting, err)
			}
			s.MaxConnections = n
		case "max_prepared_transactions":
			n, err := strconv.Atoi(setting)
			if err != nil {
				return Settings{}, fmt.Errorf("parse max_prepared_transactions %q: %w", setting, err)
			}
			s.MaxPreparedTransactions = n
		case "track_functions":
			s.TrackFunctions = setting
		case "statement_timeout":
			ms, err := parseDurationMS(setting, unit)
			if err != nil {
				return Settings{}, fmt.Errorf("parse statement_timeout: %w", err)
			}
			s.StatementTimeoutMS = ms
		case "idle_in_transaction_session_timeout":
			ms, err := parseDurationMS(setting, unit)
			if err != nil {
				return Settings{}, fmt.Errorf("parse idle_in_transaction_session_timeout: %w", err)
			}
			s.IdleInTransactionSessionTimeoutMS = ms
		}
	}
	if err := rows.Err(); err != nil {
		return Settings{}, fmt.Errorf("read pg_settings: %w", err)
	}
	if !foundVersion {
		return Settings{}, errors.New("pg_settings returned no server_version_num")
	}
	var prepared int64
	if err := p.pool.QueryRow(ctx, doctorPreparedXactsSQL).Scan(&prepared); err != nil {
		return Settings{}, fmt.Errorf("count pg_prepared_xacts: %w", err)
	}
	s.PreparedXacts = int(prepared)
	return s, nil
}

func parseDurationMS(setting, unit string) (int64, error) {
	n, err := strconv.ParseInt(setting, 10, 64)
	if err != nil {
		f, ferr := strconv.ParseFloat(setting, 64)
		if ferr != nil {
			return 0, fmt.Errorf("invalid duration %q: %w", setting, err)
		}
		n = int64(f)
	}
	switch unit {
	case "", "ms":
		return n, nil
	case "us":
		return n / 1000, nil
	case "s":
		return n * 1000, nil
	case "min":
		return n * 60 * 1000, nil
	case "h":
		return n * 60 * 60 * 1000, nil
	case "d":
		return n * 24 * 60 * 60 * 1000, nil
	default:
		return 0, fmt.Errorf("unsupported unit %q for setting %q", unit, setting)
	}
}

// Privileges reports whether the current role can create tables in schema
// public.
func (p *PG) Privileges(ctx context.Context) (Privileges, error) {
	var canCreate bool
	if err := p.pool.QueryRow(ctx, doctorPrivilegesSQL).Scan(&canCreate); err != nil {
		return Privileges{}, fmt.Errorf("read schema privileges: %w", err)
	}
	return Privileges{CanCreateSchema: canCreate}, nil
}

// HSTables lists the expected hubsync control tables and which are missing.
func (p *PG) HSTables(ctx context.Context) (HSTables, error) {
	rows, err := p.pool.Query(ctx, doctorHSTablesSQL)
	if err != nil {
		return HSTables{}, fmt.Errorf("list hs_ tables: %w", err)
	}
	defer rows.Close()

	var out HSTables
	for rows.Next() {
		var name string
		var present bool
		if err := rows.Scan(&name, &present); err != nil {
			return HSTables{}, fmt.Errorf("scan hs_ tables: %w", err)
		}
		if present {
			out.Present = append(out.Present, name)
		} else {
			out.Missing = append(out.Missing, name)
		}
	}
	if err := rows.Err(); err != nil {
		return HSTables{}, fmt.Errorf("list hs_ tables: %w", err)
	}
	return out, nil
}

// MigrationVersion returns the highest migration version recorded in the
// database. It reads goose_db_version directly instead of using the goose
// provider, which creates and seeds the table when it is missing; doctor must
// not write to the database. A missing goose_db_version means version 0.
func (p *PG) MigrationVersion(ctx context.Context) (int64, error) {
	var v int64
	if err := p.pool.QueryRow(ctx, doctorMigrationVersionSQL).Scan(&v); err != nil {
		if isUndefinedTable(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("read migration version: %w", err)
	}
	return v, nil
}

// Capture runs the same capture verification as admin capture verify.
func (p *PG) Capture(ctx context.Context) ([]admin.Drift, error) {
	drifts, err := admin.NewCaptureInstaller(p.pool).Verify(ctx)
	if err != nil {
		if isUndefinedTable(err) {
			return nil, errHSTableMissing
		}
		return nil, err
	}
	return drifts, nil
}

// ApplyingRole returns hs_meta.applying_role, or "" when the key is absent.
// A missing hs_meta table is reported as errHSMetaMissing.
func (p *PG) ApplyingRole(ctx context.Context) (string, error) {
	var role string
	if err := p.pool.QueryRow(ctx, doctorApplyingRoleSQL).Scan(&role); err != nil {
		if isUndefinedTable(err) {
			return "", errHSMetaMissing
		}
		return "", fmt.Errorf("read hs_meta applying_role: %w", err)
	}
	return role, nil
}

// PGStatStatements reports pg_stat_statements availability.
func (p *PG) PGStatStatements(ctx context.Context) (PGStatStatements, error) {
	var out PGStatStatements
	err := p.pool.QueryRow(ctx, doctorPGStatStatementsSQL).Scan(&out.Installed, &out.Available)
	if err != nil {
		return PGStatStatements{}, fmt.Errorf("read pg_stat_statements availability: %w", err)
	}
	return out, nil
}
