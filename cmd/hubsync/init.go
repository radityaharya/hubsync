package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"

	"hubsync/internal/config"
)

const (
	placeholderDatabaseURL = "postgres://hubsync@127.0.0.1:5432/hubsync?sslmode=verify-full"
	placeholderHubURL      = "https://hub.example.com"
	commentColumn          = 36
)

var initNodeIDRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

type initFlags struct {
	dir         string
	nodeID      string
	databaseURL string
	hubURL      string
	force       bool
}

func newInitCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Write a commented starter config for a hub or an agent",
	}
	cmd.AddCommand(newInitRoleCmd(config.RoleHub), newInitRoleCmd(config.RoleAgent))
	return cmd
}

func newInitRoleCmd(role config.Role) *cobra.Command {
	var f initFlags
	long := `Write DIR/config.yaml with every key at its default and a one-line comment
for each, then print the next three commands. It never overwrites an existing
file unless --force is given; a refused run writes nothing.
`
	if role == config.RoleAgent {
		long += `
Also creates DIR/token, an empty file with mode 0600, for the token printed by
"hubsync admin node register". An existing token file is never replaced, even
with --force. Once the token is in, restrict the file with: chmod 0400 DIR/token`
	} else {
		long += `
The hub needs TLS: put tls.crt and tls.key in DIR (the config names them
relative to itself), or change hub.tls_cert_file and hub.tls_key_file.`
	}
	cmd := &cobra.Command{
		Use:   string(role),
		Short: "Write a starter " + string(role) + " config.yaml",
		Long:  long,
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runInit(role, f, cmd.OutOrStdout())
		},
	}
	cmd.Flags().StringVar(&f.dir, "dir", ".", "directory to write into (created when missing)")
	cmd.Flags().StringVar(&f.databaseURL, "database-url", "", "PostgreSQL connection URL (default: a placeholder to edit)")
	cmd.Flags().BoolVar(&f.force, "force", false, "replace an existing config.yaml")
	if role == config.RoleAgent {
		cmd.Flags().StringVar(&f.nodeID, "node-id", "", "node id of this spoke, the one you register on the hub (required)")
		cmd.Flags().StringVar(&f.hubURL, "hub-url", "", "https URL of the hub (default: a placeholder to edit)")
	} else {
		cmd.Flags().StringVar(&f.nodeID, "node-id", "", "must be \"hub\" when given")
		cmd.Flags().StringVar(&f.hubURL, "hub-url", "", "")
		_ = cmd.Flags().MarkHidden("hub-url")
	}
	return cmd
}

func initHint(cause, fix string) error {
	return &hintedError{hint: hint{Cause: cause, Fix: fix}, err: errors.New(cause)}
}

func validateInit(role config.Role, f initFlags) error {
	if role == config.RoleHub {
		if f.hubURL != "" {
			return initHint("--hub-url only applies to an agent config", "drop --hub-url, or run: hubsync init agent")
		}
		if f.nodeID != "" && f.nodeID != "hub" {
			return initHint(`a hub config always has node id "hub"`, "drop --node-id")
		}
		return nil
	}
	switch {
	case f.nodeID == "":
		return initHint("--node-id is required for an agent",
			"pick the node id you will register on the hub: hubsync init agent --node-id store-017")
	case f.nodeID == "hub":
		return initHint(`node id "hub" is reserved for the hub`, "pick another --node-id for the agent")
	case !initNodeIDRE.MatchString(f.nodeID):
		return initHint(fmt.Sprintf(`node id %q is not valid: use lower-case letters, digits, "-" and "_"`, f.nodeID),
			"for example --node-id store-017")
	}
	if f.hubURL != "" {
		// The loader's own rules, so init and the first start agree.
		cfg := config.Default()
		cfg.NodeID, cfg.Role, cfg.DatabaseURL = f.nodeID, config.RoleAgent, "x"
		cfg.Agent.HubURL, cfg.Agent.Token = f.hubURL, "x"
		if err := cfg.Validate(); err != nil {
			if h, ok := hintFor(err); ok {
				return &hintedError{hint: h, err: err}
			}
			return fmt.Errorf("init: --hub-url: %w", err)
		}
	}
	return nil
}

func runInit(role config.Role, f initFlags, out io.Writer) error {
	if err := validateInit(role, f); err != nil {
		return err
	}
	if f.dir == "" {
		f.dir = "."
	}
	cfgPath := filepath.Join(f.dir, "config.yaml")
	tokenPath := filepath.Join(f.dir, "token")

	refuse := func(path string) error {
		return initHint("refusing to overwrite "+path, "use --force to replace it, or choose another --dir")
	}
	if _, err := os.Stat(cfgPath); err == nil && !f.force {
		return refuse(cfgPath)
	}
	tokenExists := false
	if role == config.RoleAgent {
		if _, err := os.Stat(tokenPath); err == nil {
			tokenExists = true
			if !f.force {
				return refuse(tokenPath)
			}
		}
	}

	if err := os.MkdirAll(f.dir, 0o750); err != nil {
		return fmt.Errorf("init: create %s: %w", f.dir, err)
	}
	doc, err := renderStarterConfig(role, f)
	if err != nil {
		return err
	}
	// Create the token placeholder before touching config.yaml so a failure
	// there (for example a dangling symlink at token) leaves an existing
	// config untouched. If replacing the config then fails, remove the
	// placeholder we just created.
	createdToken := false
	if role == config.RoleAgent && !tokenExists {
		if err := writeSecretFile(tokenPath, nil, false); err != nil {
			return err
		}
		createdToken = true
	}
	if err := writeSecretFile(cfgPath, []byte(doc), f.force); err != nil {
		if createdToken {
			_ = os.Remove(tokenPath)
		}
		return err
	}
	var msg strings.Builder
	fmt.Fprintf(&msg, "wrote %s (mode 0600)\n", cfgPath)
	if createdToken {
		fmt.Fprintf(&msg, "wrote %s (empty placeholder, mode 0600)\n", tokenPath)
	}
	writeInitNextSteps(&msg, role, f, cfgPath, tokenPath)
	if _, err := io.WriteString(out, msg.String()); err != nil {
		return fmt.Errorf("init: write output: %w", err)
	}
	return nil
}

// writeSecretFile writes through a mode-0600 temporary sibling and installs it
// atomically: an existing file is never truncated and its wider mode is never
// visible on the new contents.
func writeSecretFile(path string, data []byte, replace bool) error {
	dir := filepath.Dir(path)
	fh, err := os.CreateTemp(dir, ".hubsync-init-*") //nolint:gosec // path is the operator's --dir plus a fixed name
	if err != nil {
		return fmt.Errorf("init: write %s: %w", path, err)
	}
	tmpPath := fh.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := fh.Chmod(0o600); err != nil {
		_ = fh.Close()
		return fmt.Errorf("init: write %s: %w", path, err)
	}
	if _, err := fh.Write(data); err != nil {
		_ = fh.Close()
		return fmt.Errorf("init: write %s: %w", path, err)
	}
	if err := fh.Close(); err != nil {
		return fmt.Errorf("init: write %s: %w", path, err)
	}
	if replace {
		if err := os.Rename(tmpPath, path); err != nil { //nolint:gosec // path is the operator's --dir plus a fixed name
			return fmt.Errorf("init: write %s: %w", path, err)
		}
		committed = true
		return nil
	}
	if err := os.Link(tmpPath, path); err != nil { //nolint:gosec // path is the operator's --dir plus a fixed name
		if errors.Is(err, os.ErrExist) {
			return initHint("refusing to overwrite "+path, "use --force to replace it, or choose another --dir")
		}
		return fmt.Errorf("init: write %s: %w", path, err)
	}
	if err := os.Remove(tmpPath); err != nil {
		return fmt.Errorf("init: write %s: remove temporary file: %w", path, err)
	}
	committed = true
	return nil
}

func writeInitNextSteps(out *strings.Builder, role config.Role, f initFlags, cfgPath, tokenPath string) {
	fmt.Fprintln(out)
	if role == config.RoleAgent {
		fmt.Fprintf(out, "Before step 1, put this node's token in %s (every command loads the config, and the loader rejects an empty token file). On the hub, register the node and save the token it prints:\n", tokenPath)
		fmt.Fprintf(out, "  hubsync admin node register --node %s --group store > TOKEN_FILE   # then copy it here and: chmod 0400 %s\n", f.nodeID, tokenPath)
	} else {
		fmt.Fprintf(out, "Before step 1, put tls.crt and tls.key in %s (every command loads the config, and the loader checks both files exist), or point hub.tls_cert_file and hub.tls_key_file elsewhere.\n", f.dir)
	}
	if f.databaseURL == "" {
		fmt.Fprintf(out, "Edit database_url in %s first: it holds a placeholder.\n", cfgPath)
	}
	start := "hubsync hub"
	if role == config.RoleAgent {
		start = "hubsync agent"
	}
	fmt.Fprintln(out, "\nNext:")
	steps := [][2]string{
		{"hubsync admin init --config " + cfgPath, "migrate the database and register this node"},
		{"hubsync doctor --config " + cfgPath, "preflight checks"},
		{start + " --config " + cfgPath, "start"},
	}
	width := 0
	for _, st := range steps {
		width = max(width, len(st[0]))
	}
	for i, st := range steps {
		fmt.Fprintf(out, "  %d. %-*s  # %s\n", i+1, width, st[0], st[1])
	}
}

// ---- starter config ------------------------------------------------------

type cfgWriter struct{ b strings.Builder }

func yamlScalar(v string) string {
	out, err := yaml.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%q", v)
	}
	return strings.TrimRight(string(out), "\n")
}

func durationText(d time.Duration) string {
	switch {
	case d == 0:
		return "0s"
	case d%time.Hour == 0:
		return fmt.Sprintf("%dh", d/time.Hour)
	case d%time.Minute == 0:
		return fmt.Sprintf("%dm", d/time.Minute)
	case d%time.Second == 0:
		return fmt.Sprintf("%ds", d/time.Second)
	default:
		return d.String()
	}
}

// kv writes "indent key: value   # comment"; an empty-valued optional key is
// written commented out with an example.
func (w *cfgWriter) kv(indent int, key, value, comment string) {
	line := strings.Repeat("  ", indent) + key + ": " + value
	pad := commentColumn - len(line)
	if pad < 2 {
		pad = 2
	}
	w.b.WriteString(line + strings.Repeat(" ", pad) + "# " + comment + "\n")
}

func (w *cfgWriter) optional(indent int, key, example, comment string) {
	w.kv(indent, "# "+key, example, comment)
}

func (w *cfgWriter) raw(s string) { w.b.WriteString(s) }

func renderStarterConfig(role config.Role, f initFlags) (string, error) {
	d := config.Default()
	w := &cfgWriter{}
	dbURL := f.databaseURL
	if dbURL == "" {
		dbURL = placeholderDatabaseURL
	}
	nodeID := "hub"
	if role == config.RoleAgent {
		nodeID = f.nodeID
	}
	w.raw("# hubsync " + string(role) + " configuration, written by `hubsync init " + string(role) + "`.\n")
	w.raw("# Every key is shown at its default; edit what you need. Environment variables override\n")
	w.raw("# any key: HUBSYNC_ + the key in upper case, __ between levels (HUBSYNC_HUB__LISTEN).\n\n")
	w.kv(0, "node_id", yamlScalar(nodeID), map[config.Role]string{
		config.RoleHub:   `the hub's node id is always "hub"`,
		config.RoleAgent: `this spoke's node id; register the same id on the hub`,
	}[role])
	w.kv(0, "role", string(role), "hub | agent")
	w.kv(0, "database_url", yamlScalar(dbURL), "PostgreSQL of this node; use sslmode=verify-full in production")
	w.optional(0, "database_url_file", "/etc/hubsync/database_url", "read the URL from this file instead of database_url (set exactly one of the two)")
	w.kv(0, "compression", d.Compression, "zstd | gzip")
	w.raw("log:\n")
	w.kv(1, "level", d.Log.Level, "debug | info | warn | error")
	w.kv(1, "format", d.Log.Format, "json | text")
	switch role {
	case config.RoleHub:
		writeHubSection(w, d.Hub)
	case config.RoleAgent:
		hubURL := f.hubURL
		if hubURL == "" {
			hubURL = placeholderHubURL
		}
		writeAgentSection(w, d.Agent, hubURL)
	}
	return w.b.String(), nil
}

func writeHubSection(w *cfgWriter, h config.HubConfig) {
	w.raw("hub:\n")
	w.kv(1, "listen", yamlScalar(h.Listen), "public API for agents; TLS only")
	w.kv(1, "admin_listen", yamlScalar(h.AdminListen), "/metrics, /healthz, /readyz and the console; never expose publicly")
	w.kv(1, "tls_cert_file", "tls.crt", "PEM certificate; a relative path starts at this file's directory")
	w.kv(1, "tls_key_file", "tls.key", "PEM private key for tls_cert_file")
	w.optional(1, "tls_client_ca_file", "/etc/hubsync/client-ca.pem", "optional CA bundle for agent mTLS (requires hub TLS)")
	w.kv(1, "insecure_plaintext", fmt.Sprint(h.InsecurePlaintext), "serve plain HTTP instead of TLS (in-process tests only)")
	w.kv(1, "token_grace", durationText(h.TokenGrace), "how long the previous token stays valid after a rotation; 0 revokes immediately")
	w.kv(1, "apply_workers", fmt.Sprint(h.ApplyWorkers), "concurrent batches applied from spokes")
	w.kv(1, "pull_pool_size", fmt.Sprint(h.PullPoolSize), "database request slots reserved for pull, ack and load")
	w.kv(1, "hello_pool_size", fmt.Sprint(h.HelloPoolSize), "database request slots reserved for hello, config and auth")
	w.kv(1, "admin_pool_size", fmt.Sprint(h.AdminPoolSize), "database request slots reserved for the console and admin handlers")
	w.kv(1, "push_min_bytes_per_sec", fmt.Sprint(h.PushMinBytesPerSec), "minimum sustained upload bytes/s before a slow /v1/push is aborted")
	w.kv(1, "push_max_duration", durationText(h.PushMaxDuration), "maximum time one /v1/push request may take, including apply")
	w.kv(1, "pull_min_bytes_per_sec", fmt.Sprint(h.PullMinBytesPerSec), "minimum sustained download bytes/s before a slow /v1/pull is aborted")
	w.kv(1, "pull_max_duration", durationText(h.PullMaxDuration), "maximum time one /v1/pull request may take")
	w.optional(1, "spool_dir", "/var/lib/hubsync/spool", "directory for bounded push spool files; empty uses the system temp dir")
	w.kv(1, "max_compressed_body", fmt.Sprint(h.MaxCompressedBody), "compressed /v1/push body cap in bytes, enforced before decompression")
	w.kv(1, "max_uncompressed_body", fmt.Sprint(h.MaxUncompressedBody), "decompressed batch body cap in bytes")
	w.kv(1, "max_decompression_ratio", fmt.Sprint(h.MaxDecompressionRatio), "maximum decompressed-to-compressed size ratio for /v1/push bodies; 0 disables")
	w.kv(1, "channel_backlog_limit", fmt.Sprint(h.ChannelBacklogLimit), "one store's unacked hub-outbox rows on a channel before that store's push gets 429 channel_busy")
	w.kv(1, "max_outbox_age", durationText(h.MaxOutboxAge), "a spoke offline longer than this needs a reload (minimum 24h)")
	w.kv(1, "max_concurrent_loads", fmt.Sprint(h.MaxConcurrentLoads), "initial loads running at once; more get 429")
	w.kv(1, "load_ttl", durationText(h.LoadTTL), "an initial load not finished in this time is released")
	w.kv(1, "on_row_error", h.OnRowError, "block | dead_letter: what a row that cannot be applied does")
	w.kv(1, "lww_max_future_skew", durationText(h.LWWMaxFutureSkew), "reject LWW rows stamped further ahead; 0 disables")
	w.raw("  console:\n")
	c := h.Console
	w.kv(2, "enabled", fmt.Sprint(c.Enabled), "serve the web console")
	w.optional(2, "listen", `""`, "empty: served on admin_listen under /console/")
	w.kv(2, "environment", yamlScalar(c.Environment), "label in the console sidebar")
	w.kv(2, "lag_target", durationText(c.LagTarget), "lag above this shows a spoke as behind; must be greater than 0")
	w.optional(2, "public_url", "https://hub.example.com", "base URL in install snippets; empty uses the request host")
	w.optional(2, "trusted_proxies", "[10.0.0.0/8]", "CIDR list whose X-Forwarded-Proto and X-Forwarded-For headers are trusted")
	w.kv(2, "allow_plaintext_remote", fmt.Sprint(c.AllowPlaintextRemote), "allow plaintext console on a non-loopback listener (exposes credentials)")
}

func writeAgentSection(w *cfgWriter, a config.AgentConfig, hubURL string) {
	w.raw("agent:\n")
	w.kv(1, "hub_url", yamlScalar(hubURL), "https URL of the hub; TLS is never disabled")
	w.kv(1, "token_file", "token", "file holding this node's token; mode 0400; relative paths start here")
	w.optional(1, "tls_ca_file", "/etc/hubsync/ca.pem", "extra PEM CA bundle trusted for the hub certificate")
	w.optional(1, "tls_client_cert_file", "/etc/hubsync/client.crt", "optional client certificate for hub mTLS")
	w.optional(1, "tls_client_key_file", "/etc/hubsync/client.key", "optional client key paired with tls_client_cert_file")
	w.kv(1, "admin_listen", yamlScalar(a.AdminListen), "/healthz, /readyz and /metrics; keep it on localhost")
	w.kv(1, "insecure_plaintext", fmt.Sprint(a.InsecurePlaintext), "allow an http:// hub_url (in-process tests only)")
	w.kv(1, "poll_interval", durationText(a.PollInterval), "how often the agent asks the hub for work (minimum 100ms)")
	w.kv(1, "max_parallel_channels", fmt.Sprint(a.MaxParallelChannels), "channels synced at the same time")
	w.kv(1, "max_attempts", fmt.Sprint(a.MaxAttempts), "failed tries before a batch blocks its channel")
	w.kv(1, "on_row_error", yamlScalar(a.OnRowError), "block | dead_letter: what a hub-to-spoke row that cannot be applied does")
	w.optional(1, "data_dir", "/var/lib/postgresql/data", "PostgreSQL data directory, only to report free disk space")
}
