package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

var version = "dev"

func main() {
	startPprof()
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
		newHubCmd(),
		newAgentCmd(),
		newAdminCmd(),
		newDoctorCmd(),
	)
	registerDX(root)
	return root
}
