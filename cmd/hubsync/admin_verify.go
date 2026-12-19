package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spf13/cobra"

	"hubsync/internal/db"
	"hubsync/internal/verify"
)

type verifyFlagValues struct {
	hubDSN  string
	nodeDSN string
	node    string
	tables  []string
	ranges  int
	where   string
	sample  int
	asJSON  bool
}

func newAdminVerifyCmd() *cobra.Command {
	var f verifyFlagValues
	cmd := &cobra.Command{
		Use:   "verify",
		Short: "Compare row counts and per-key-range checksums between hub and node",
		Long: `Compare row counts and per-key-range checksums between the hub database
and one node database.

Both databases are read in REPEATABLE READ READ ONLY transactions; nothing is
modified. Both transactions pin TimeZone (UTC) and the other session GUCs that
affect how values render in JSON and text, so equal rows hash the same
regardless of each database's defaults. The key space of each table is split
into hash buckets computed by SQL from the primary key, so both sides agree on
the ranges without exchanging boundaries. For differing buckets the first 20
differing primary keys are reported as JSON; row contents are never printed.

--where takes an operator-supplied SQL boolean expression over the table
(alias t), for example --where "t.store_id = 1". It is applied to both sides.
Automatic route filters are not applied in this milestone. --sample must be 0
(full compare). DSNs come from --hub-dsn/--node-dsn or from
HUBSYNC_VERIFY_HUB_DSN/HUBSYNC_VERIFY_NODE_DSN and are never printed.

Exit codes: 0 all tables equal, 3 differences found, 1 error.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			code, err := runAdminVerify(cmd, f)
			if err != nil {
				return err
			}
			if code != 0 {
				os.Exit(code)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&f.hubDSN, "hub-dsn", "", "hub PostgreSQL DSN (default $HUBSYNC_VERIFY_HUB_DSN)")
	cmd.Flags().StringVar(&f.nodeDSN, "node-dsn", "", "node PostgreSQL DSN (default $HUBSYNC_VERIFY_NODE_DSN)")
	cmd.Flags().StringVar(&f.node, "node", "", "node id shown in the report")
	cmd.Flags().StringArrayVar(&f.tables, "table", nil, "schema-qualified table to compare (repeatable; default: every table in the hub's hs_table)")
	cmd.Flags().IntVar(&f.ranges, "ranges", verify.DefaultRanges, "number of primary-key hash ranges")
	cmd.Flags().StringVar(&f.where, "where", "", "SQL boolean filter over the table (alias t), applied to both databases")
	cmd.Flags().IntVar(&f.sample, "sample", 0, "rows to sample (only 0 = full compare is supported)")
	cmd.Flags().BoolVar(&f.asJSON, "json", false, "write the report as JSON")
	return cmd
}

func resolveVerifyFlags(f verifyFlagValues, getenv func(string) string) (verifyFlagValues, error) {
	if f.hubDSN == "" {
		f.hubDSN = getenv("HUBSYNC_VERIFY_HUB_DSN")
	}
	if f.nodeDSN == "" {
		f.nodeDSN = getenv("HUBSYNC_VERIFY_NODE_DSN")
	}
	switch {
	case f.hubDSN == "":
		return f, errors.New("admin verify: --hub-dsn or HUBSYNC_VERIFY_HUB_DSN is required")
	case f.nodeDSN == "":
		return f, errors.New("admin verify: --node-dsn or HUBSYNC_VERIFY_NODE_DSN is required")
	case f.ranges < 1:
		return f, fmt.Errorf("admin verify: --ranges must be at least 1 (got %d)", f.ranges)
	case f.sample != 0:
		return f, fmt.Errorf("admin verify: --sample must be 0 for a full compare (got %d)", f.sample)
	}
	if err := verify.ValidateOptions(verify.Options{
		Tables: f.tables,
		Ranges: f.ranges,
		Where:  f.where,
	}); err != nil {
		return f, fmt.Errorf("admin verify: %w", err)
	}
	return f, nil
}

func runAdminVerify(cmd *cobra.Command, f verifyFlagValues) (int, error) {
	rf, err := resolveVerifyFlags(f, os.Getenv)
	if err != nil {
		return 1, err
	}
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}

	hubPool, err := openVerifyPool(ctx, "hub", rf.hubDSN)
	if err != nil {
		return 1, err
	}
	defer hubPool.Close()
	nodePool, err := openVerifyPool(ctx, "node", rf.nodeDSN)
	if err != nil {
		return 1, err
	}
	defer nodePool.Close()

	rep, err := verify.Compare(ctx, hubPool, nodePool, verify.Options{
		Tables: rf.tables,
		Ranges: rf.ranges,
		Where:  rf.where,
	})
	if err != nil {
		return 1, fmt.Errorf("admin verify: %w", err)
	}
	rep.Node = rf.node
	out := cmd.OutOrStdout()
	if rf.asJSON {
		if err := rep.WriteJSON(out); err != nil {
			return 1, fmt.Errorf("admin verify: %w", err)
		}
	} else {
		if err := rep.WriteText(out); err != nil {
			return 1, fmt.Errorf("admin verify: %w", err)
		}
	}
	return verifyExitCode(rep, nil), nil
}

func openVerifyPool(ctx context.Context, label, dsn string) (*pgxpool.Pool, error) {
	pool, err := db.NewPool(ctx, dsn, db.PoolOptions{WithoutStage: true})
	if err != nil {
		return nil, fmt.Errorf("admin verify: open %s database: %w", label, scrubDSN(err, dsn))
	}
	return pool, nil
}

// scrubDSN removes the DSN, its password and its host from an error string so
// connection failures can be printed without leaking connection details.
func scrubDSN(err error, dsn string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if dsn != "" {
		msg = strings.ReplaceAll(msg, dsn, "[redacted]")
		if u, perr := url.Parse(dsn); perr == nil {
			if u.User != nil {
				if pw, ok := u.User.Password(); ok && pw != "" {
					msg = strings.ReplaceAll(msg, pw, "[redacted]")
				}
			}
			if u.Host != "" {
				msg = strings.ReplaceAll(msg, u.Host, "[redacted-host]")
			}
		}
	}
	return errors.New(msg)
}

// verifyExitCode maps a report and error to the CLI exit code: 0 all equal,
// 3 differences, 1 error (including a table that could not be compared).
func verifyExitCode(rep verify.Report, err error) int {
	if err != nil {
		return 1
	}
	for _, t := range rep.Tables {
		if t.Error != "" {
			return 1
		}
	}
	if rep.Equal() {
		return 0
	}
	return 3
}
