package main

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/config"
	"hubsync/internal/db"
)

type discoverFlags struct {
	schema string
	yaml   bool
}

type discoverFetch func(context.Context, *config.Config, admin.DiscoverOptions) (admin.DiscoverResult, error)

func newAdminTablesCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "tables",
		Short: "Inspect the application tables of the connected database",
	}
	cmd.AddCommand(newAdminTablesDiscoverCmd())
	return cmd
}

func newAdminTablesDiscoverCmd() *cobra.Command {
	var f discoverFlags
	cmd := &cobra.Command{
		Use:   "discover",
		Short: "Propose a sync.yaml skeleton from the database catalog",
		Long: `Read the catalog of the database named by the config (read-only) and propose
a sync.yaml skeleton for one schema.

Tables with a primary key become entries. Tables connected by foreign keys
share one channel, because a foreign key may not cross channels; unconnected
tables go to the channel "general". Capture is "row" everywhere; a table whose
statistics (pg_stat_user_tables inserts plus updates per day) suggest bulk
writes gets a "statement candidate" comment only, never the mode itself.

Tables hubsync cannot replicate are listed with the reason: no primary key,
partitioned parent, unlogged, inherited or inheritance parent, GENERATED ALWAYS
AS IDENTITY columns, or a name that is not a lower-case identifier.

Routes are left as a commented TODO block: only you know which side owns each
table. Without --yaml a review table is printed; with --yaml only the skeleton
is written, ready for "> sync.yaml". Fill in the routes, then check the file
with "hubsync admin plan -f sync.yaml".`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin tables discover: %w", err)
			}
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			return runDiscover(ctx, cfg, f, cmd.OutOrStdout(), fetchDiscover)
		},
	}
	cmd.Flags().StringVar(&f.schema, "schema", "public", "schema to scan")
	cmd.Flags().BoolVar(&f.yaml, "yaml", false, "print the sync.yaml skeleton instead of the review table")
	return cmd
}

func fetchDiscover(ctx context.Context, cfg *config.Config, opt admin.DiscoverOptions) (admin.DiscoverResult, error) {
	pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{MaxConns: 2, WithoutStage: true})
	if err != nil {
		return admin.DiscoverResult{}, fmt.Errorf("admin tables discover: open database: %w", err)
	}
	defer pool.Close()
	res, err := admin.Discover(ctx, pool, opt)
	if err != nil {
		return admin.DiscoverResult{}, fmt.Errorf("admin tables discover: %w", err)
	}
	return res, nil
}

func runDiscover(ctx context.Context, cfg *config.Config, f discoverFlags, out io.Writer, fetch discoverFetch) error {
	if strings.TrimSpace(f.schema) == "" {
		return fmt.Errorf("admin tables discover: --schema must not be empty")
	}
	res, err := fetch(ctx, cfg, admin.DiscoverOptions{Schema: f.schema})
	if err != nil {
		return err
	}
	if f.yaml {
		if _, err := io.WriteString(out, res.YAML()); err != nil {
			return fmt.Errorf("admin tables discover: write output: %w", err)
		}
		return nil
	}
	return writeDiscoverTable(out, res)
}

func writeDiscoverTable(out io.Writer, res admin.DiscoverResult) error {
	var b strings.Builder
	if len(res.Tables) == 0 {
		fmt.Fprintf(&b, "no tables found in schema %s\n", res.Schema)
	} else {
		tw := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "TABLE\tPRIMARY KEY\tCHANNEL\tCAPTURE\tWRITES/DAY\tNOTES")
		eligible := 0
		for _, t := range res.Tables {
			if !t.Eligible {
				_, _ = fmt.Fprintf(tw, "%s\t-\t-\t-\t-\tnot replicated: %s\n", t.Name, strings.Join(t.Reasons, "; "))
				continue
			}
			eligible++
			notes := "-"
			switch {
			case t.StatementCandidate:
				notes = "statement candidate"
			case len(t.Notes) > 0:
				notes = fmt.Sprintf("%d %s, see --yaml", len(t.Notes), map[bool]string{true: "note", false: "notes"}[len(t.Notes) == 1])
			}
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", t.Name, strings.Join(t.PK, ","), t.Channel, t.Capture,
				strconv.FormatInt(t.WritesPerDay, 10), notes)
		}
		if err := tw.Flush(); err != nil {
			return fmt.Errorf("admin tables discover: write table: %w", err)
		}
		fmt.Fprintf(&b, "\n%d of %d tables can be replicated in %d channels. Skeleton for sync.yaml: hubsync admin tables discover --schema %s --yaml > sync.yaml\n",
			eligible, len(res.Tables), len(res.Channels), res.Schema)
	}
	if _, err := io.WriteString(out, b.String()); err != nil {
		return fmt.Errorf("admin tables discover: write output: %w", err)
	}
	return nil
}
