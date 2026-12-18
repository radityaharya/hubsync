package main

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/spf13/cobra"

	"hubsync/internal/agent"
	"hubsync/internal/clock"
	"hubsync/internal/config"
	"hubsync/internal/doctor"
)

type doctorDeps struct {
	clock   clock.Clock
	openDB  func(context.Context, string) (doctor.DB, func(), error)
	newHTTP func(caFile, certFile, keyFile string) (doctor.HTTPDoer, func(), error)
	statFS  func(string) (doctor.DiskInfo, error)
}

func newDoctorCmd() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "doctor",
		Short: "Preflight checks for a hub or agent configuration",
		Long: `Run read-only preflight checks against the configuration, the database and
(for agents) the hub before starting a hubsync process.

Checks include: config validity; role; database reachability and latency;
PostgreSQL version (minimum 14) and wal_level; connection privileges; hs_
control tables and migration version; capture verify drift and the stale
function body reminder; max_connections headroom for the hub database pool
(apply_workers plus isolated pull, hello/auth and admin pools);
track_functions and pg_stat_statements (informational); statement and idle
transaction timeouts that could break long applies; for agents, hub /readyz
reachability over TLS, clock skew from the Date header, token file permissions
and token acceptance through the read-only GET /v1/config endpoint; free disk
space on agent.data_dir when set; and the hub console configuration.

Every check prints a fix hint when action is needed. Row contents and tokens are
never printed.

Exit codes: 0 all checks ok, 1 warnings only, 2 any failure.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			code, err := runDoctor(ctx, adminConfigPath(cmd), os.Environ(), asJSON, cmd.OutOrStdout(), realDoctorDeps())
			if err != nil {
				return fmt.Errorf("doctor: %w", err)
			}
			if code != 0 {
				os.Exit(code)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "write the report as JSON")
	return cmd
}

func realDoctorDeps() doctorDeps {
	return doctorDeps{
		clock: clock.Real{},
		openDB: func(ctx context.Context, dsn string) (doctor.DB, func(), error) {
			pg, err := doctor.OpenPG(ctx, dsn)
			if err != nil {
				return nil, nil, err
			}
			return pg, pg.Close, nil
		},
		newHTTP: func(caFile, certFile, keyFile string) (doctor.HTTPDoer, func(), error) {
			c, err := agent.NewHTTPClientWithClientCert(caFile, certFile, keyFile)
			if err != nil {
				return nil, nil, err
			}
			return c, c.CloseIdleConnections, nil
		},
		statFS: doctor.RealStatFS,
	}
}

func runDoctor(ctx context.Context, path string, environ []string, asJSON bool, out io.Writer, deps doctorDeps) (int, error) {
	if deps.clock == nil {
		deps.clock = clock.Real{}
	}
	cfgCheck, cfg := doctor.CheckConfig(path, environ)
	if cfg == nil {
		rep := doctor.Report{Checks: []doctor.Check{cfgCheck}}
		if err := writeDoctorReport(out, rep, asJSON); err != nil {
			return 1, err
		}
		return rep.ExitCode(), nil
	}

	env := doctor.Env{
		Clock:           deps.clock,
		BinaryMigration: doctor.BinaryMigrationVersion(),
		StatFS:          deps.statFS,
	}
	if deps.openDB == nil {
		env.DBErr = fmt.Errorf("database opener unavailable")
	} else {
		dbh, closeFn, err := deps.openDB(ctx, cfg.DatabaseURL)
		switch {
		case err != nil:
			env.DBErr = scrubDSN(err, cfg.DatabaseURL)
		case dbh == nil:
			env.DBErr = fmt.Errorf("database handle unavailable")
		default:
			env.DB = dbh
			if closeFn != nil {
				defer closeFn()
			}
		}
	}
	if cfg.Role == config.RoleAgent && deps.newHTTP != nil {
		client, closeHTTP, err := deps.newHTTP(cfg.Agent.TLSCAFile, cfg.Agent.TLSClientCertFile, cfg.Agent.TLSClientKeyFile)
		if err != nil {
			env.HTTPErr = err
		} else {
			env.HTTP = client
			if closeHTTP != nil {
				defer closeHTTP()
			}
		}
	}

	rep := doctor.Run(ctx, cfg, env)
	rep.Checks = append([]doctor.Check{cfgCheck}, rep.Checks...)
	rep.NodeID = cfg.NodeID
	rep.Role = string(cfg.Role)
	if err := writeDoctorReport(out, rep, asJSON); err != nil {
		return 1, err
	}
	return rep.ExitCode(), nil
}

func writeDoctorReport(out io.Writer, rep doctor.Report, asJSON bool) error {
	if out == nil {
		out = io.Discard
	}
	if asJSON {
		if err := rep.WriteJSON(out); err != nil {
			return fmt.Errorf("write report: %w", err)
		}
		return nil
	}
	if err := rep.WriteText(out); err != nil {
		return fmt.Errorf("write report: %w", err)
	}
	return nil
}
