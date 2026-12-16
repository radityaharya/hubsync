package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

var version = "dev"

func main() {
	if err := newRootCmd().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:     "hubsync",
		Short:   "Hub-and-spoke PostgreSQL sync engine",
		Version: version,
	}
	root.PersistentFlags().String("config", "", "path to config file (default $HUBSYNC_CONFIG or /etc/hubsync/config.yaml)")
	root.AddCommand(
		stubCmd("hub", "Run the hub HTTP server"),
		stubCmd("agent", "Run the spoke agent"),
		newAdminCmd(),
	)
	return root
}

func stubCmd(use, short string) *cobra.Command {
	return &cobra.Command{
		Use:   use,
		Short: short,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return fmt.Errorf("%s: not implemented", cmd.Name())
		},
	}
}
