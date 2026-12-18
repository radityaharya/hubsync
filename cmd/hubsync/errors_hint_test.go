package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"hubsync/internal/config"
	"hubsync/internal/db"
	"hubsync/internal/syncconf"
)

// dxHint asserts the exact cause and fix text for err.
func dxHint(t *testing.T, err error, wantCause, wantFix string) {
	t.Helper()
	h, ok := hintFor(err)
	if !ok {
		t.Fatalf("no hint for error: %v", err)
	}
	if h.Cause != wantCause {
		t.Errorf("cause:\n got  %q\n want %q", h.Cause, wantCause)
	}
	if h.Fix != wantFix {
		t.Errorf("fix:\n got  %q\n want %q", h.Fix, wantFix)
	}
	if strings.Contains(h.Cause, "\n") || strings.Contains(h.Fix, "\n") {
		t.Errorf("cause and fix must each be one line: %q / %q", h.Cause, h.Fix)
	}
}

func dxAgentYAML(extra string) string {
	return "node_id: store-1\nrole: agent\ndatabase_url: postgres://u@127.0.0.1:5432/db\nagent:\n  hub_url: https://hub.example.com\n" + extra
}

func dxParse(t *testing.T, doc string) error {
	t.Helper()
	_, err := config.Parse([]byte(doc), nil, t.TempDir())
	if err == nil {
		t.Fatalf("config.Parse accepted:\n%s", doc)
	}
	return err
}

func TestDX4_Hint_MissingConfig(t *testing.T) {
	_, err := config.Load("/nonexistent/hub.yaml", nil)
	dxHint(t, fmt.Errorf("hub: load config /nonexistent/hub.yaml: %w", err),
		"config file /nonexistent/hub.yaml not found",
		"pass --config FILE or set HUBSYNC_CONFIG; create a starter file with: hubsync init hub --dir DIR")

	_, err = config.Load(defaultConfigPath, nil)
	if err == nil {
		t.Skip("/etc/hubsync/config.yaml exists on this machine")
	}
	dxHint(t, fmt.Errorf("doctor: %w", err),
		"config file /etc/hubsync/config.yaml not found (the default when --config and HUBSYNC_CONFIG are unset)",
		"pass --config FILE or set HUBSYNC_CONFIG; create a starter file with: hubsync init hub --dir DIR")
}

func TestDX4_Hint_WrongRole(t *testing.T) {
	cases := []struct {
		name, err, cause, fix string
	}{
		{"agent config for hub", `hub: config role is "agent", want "hub"`,
			`this config has role "agent" but the command needs role "hub"`,
			`pass the hub config with --config, or run "hubsync agent" to start this agent config`},
		{"hub config for agent", `agent: config role is "hub", want "agent"`,
			`this config has role "hub" but the command needs role "agent"`,
			`pass an agent config with --config, or run "hubsync hub" to start this hub config`},
		{"status", `status: config role is "agent", want "hub"`,
			`this config has role "agent" but the command needs role "hub"`,
			`pass the hub config with --config, or run "hubsync agent" to start this agent config`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { dxHint(t, errors.New(tc.err), tc.cause, tc.fix) })
	}
	// the real error from runHub
	cfg := config.Default()
	cfg.Role = config.RoleAgent
	err := runHub(context.Background(), cfg, nil, nil)
	dxHint(t, err, `this config has role "agent" but the command needs role "hub"`,
		`pass the hub config with --config, or run "hubsync agent" to start this agent config`)
}

func TestDX4_Hint_DatabaseUnreachable(t *testing.T) {
	_, err := db.NewPool(context.Background(), "postgres://hubsync:s3cr3t@127.0.0.1:1/appdb?sslmode=disable&connect_timeout=2", db.PoolOptions{})
	if err == nil {
		t.Fatal("connected to port 1")
	}
	wrapped := fmt.Errorf("admin: open database: %w", err)
	dxHint(t, wrapped, "cannot connect to the database at 127.0.0.1:1: connection refused",
		"check database_url in the config file and that PostgreSQL is running and reachable from this host")
	h, _ := hintFor(wrapped)
	if strings.Contains(h.Cause+h.Fix, "s3cr3t") {
		t.Errorf("hint leaks the password: %+v", h)
	}

	dxHint(t, fmt.Errorf("db: ping: %w", &pgconn.PgError{Code: "28P01", Message: "password authentication failed for user \"hubsync\""}),
		"PostgreSQL rejected the login (password authentication failed)",
		"check the user and password in database_url (or database_url_file)")
	dxHint(t, fmt.Errorf("db: ping: %w", &pgconn.PgError{Code: "3D000", Message: `database "appdb" does not exist`}),
		`database "appdb" does not exist`,
		"create it (createdb appdb) or fix the database name in database_url")
	dxHint(t, errors.New("db: parse dsn: cannot parse `postgres://hubsync:xxxxx@host:%zz/db`: failed to parse as URL"),
		"database_url is not a valid connection string",
		"use postgres://USER:PASSWORD@HOST:5432/DB?sslmode=verify-full")
}

func TestDX4_Hint_MigrationsNotApplied(t *testing.T) {
	err := fmt.Errorf("status: read fleet: %w", &pgconn.PgError{Code: "42P01", Message: `relation "hs_node" does not exist`})
	dxHint(t, err, `the hubsync tables are missing in this database (relation "hs_node" does not exist)`,
		`run "hubsync admin migrate up" first, or "hubsync admin init" on a new node`)
	// an application table that is missing is not our business
	if _, ok := hintFor(&pgconn.PgError{Code: "42P01", Message: `relation "orders" does not exist`}); ok {
		t.Errorf("hint given for a missing application table")
	}
}

func TestDX4_Hint_TokenFile(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "token")
	err := dxParse(t, dxAgentYAML("  token_file: "+missing+"\n"))
	dxHint(t, err, "agent.token_file "+missing+" cannot be read: no such file or directory",
		`write the token printed by "hubsync admin node register" into it and chmod 0400`)

	empty := filepath.Join(dir, "empty")
	if werr := os.WriteFile(empty, nil, 0o600); werr != nil {
		t.Fatal(werr)
	}
	err = dxParse(t, dxAgentYAML("  token_file: "+empty+"\n"))
	dxHint(t, err, "token file "+empty+" is empty",
		`write the token printed by "hubsync admin node register" into it and chmod 0400`)

	dxHint(t, errors.New("config: invalid: agent.token_file: open /etc/hubsync/token: permission denied"),
		"agent.token_file /etc/hubsync/token cannot be read: permission denied",
		"make it readable by the user that runs hubsync: chmod 0400 and chown it to that user")

	err = dxParse(t, dxAgentYAML(""))
	dxHint(t, err, "agent.token_file is not set",
		`set agent.token_file to a file holding the token from "hubsync admin node register"`)
}

func TestDX4_TokenFileModeWarning(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "token")
	if err := os.WriteFile(p, []byte("tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok := tokenFileWarning(p); ok {
		t.Errorf("mode 0600 must not warn")
	}
	if err := os.Chmod(p, 0o400); err != nil {
		t.Fatal(err)
	}
	if _, ok := tokenFileWarning(p); ok {
		t.Errorf("mode 0400 must not warn")
	}
	for _, tc := range []struct {
		mode  os.FileMode
		cause string
	}{
		{0o644, "readable by other users (mode 0644)"},
		{0o640, "readable by other users (mode 0640)"},
		{0o604, "readable by other users (mode 0604)"},
		{0o0440, "readable by other users (mode 0440)"},
		{0o0040, "readable by other users (mode 0040)"},
		{0o004, "readable by other users (mode 0004)"},
		{0o620, "accessible by other users (mode 0620)"},
		{0o602, "accessible by other users (mode 0602)"},
	} {
		t.Run(tc.mode.String(), func(t *testing.T) {
			if err := os.Chmod(p, tc.mode); err != nil { //nolint:gosec // wide mode on purpose
				t.Fatal(err)
			}
			h, ok := tokenFileWarning(p)
			if !ok {
				t.Fatalf("mode %04o must warn", tc.mode)
			}
			if want := "token file " + p + " is " + tc.cause; h.Cause != want {
				t.Errorf("cause = %q, want %q", h.Cause, want)
			}
			if want := "chmod 0400 " + p; h.Fix != want {
				t.Errorf("fix = %q, want %q", h.Fix, want)
			}
		})
	}
	if _, ok := tokenFileWarning(filepath.Join(dir, "absent")); ok {
		t.Errorf("a missing file is the config loader's error, not a mode warning")
	}
}

func TestDX4_Hint_HubURL(t *testing.T) {
	dir := t.TempDir()
	tok := filepath.Join(dir, "token")
	if err := os.WriteFile(tok, []byte("t"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := "node_id: store-1\nrole: agent\ndatabase_url: postgres://u@127.0.0.1:5432/db\nagent:\n  token_file: " + tok + "\n  hub_url: "
	wantFix := "set agent.hub_url to https://HOST[:PORT], for example https://hub.example.com:8443"
	for _, u := range []string{"hub.example.com", "hub.example.com:8443", "//hub.example.com"} {
		t.Run(u, func(t *testing.T) {
			dxHint(t, dxParse(t, base+u+"\n"), "agent.hub_url needs a scheme: write https://HOST[:PORT]", wantFix)
		})
	}
	dxHint(t, dxParse(t, base+"ftp://hub.example.com\n"), `agent.hub_url must use https://, not "ftp://"`, wantFix)
	dxHint(t, dxParse(t, base+"http://hub.example.com\n"), "agent.hub_url uses plain http://, which agents refuse",
		"use https:// (TLS is mandatory); insecure_plaintext is only for in-process tests")
}

func TestDX4_Hint_TLSFiles(t *testing.T) {
	dir := t.TempDir()
	hubBase := "node_id: hub\nrole: hub\ndatabase_url: postgres://u@127.0.0.1:5432/db\nhub:\n"
	fix := "point it at a readable PEM file (relative paths start at the config file's directory)"
	key := filepath.Join(dir, "tls.key")
	if err := os.WriteFile(key, []byte("k"), 0o600); err != nil {
		t.Fatal(err)
	}
	cert := filepath.Join(dir, "absent.crt")
	err := dxParse(t, hubBase+"  tls_cert_file: "+cert+"\n  tls_key_file: "+key+"\n")
	dxHint(t, err, "hub.tls_cert_file "+cert+" cannot be read: no such file or directory", fix)

	tok := filepath.Join(dir, "token")
	if werr := os.WriteFile(tok, []byte("t"), 0o600); werr != nil {
		t.Fatal(werr)
	}
	ca := filepath.Join(dir, "ca.pem")
	err = dxParse(t, dxAgentYAML("  token_file: "+tok+"\n  tls_ca_file: "+ca+"\n"))
	dxHint(t, err, "agent.tls_ca_file "+ca+" cannot be read: no such file or directory", fix)

	_, err = tls.LoadX509KeyPair(filepath.Join(dir, "no.crt"), key)
	dxHint(t, fmt.Errorf("hub: load TLS key pair: %w", err),
		"the hub TLS certificate or key cannot be loaded: open "+filepath.Join(dir, "no.crt")+": no such file or directory",
		"check hub.tls_cert_file and hub.tls_key_file: readable PEM files that belong together")

	dxHint(t, fmt.Errorf("agent: read CA file: %w", &os.PathError{Op: "open", Path: "/etc/ca.pem", Err: os.ErrPermission}),
		"agent.tls_ca_file /etc/ca.pem cannot be read: permission denied", fix)
	dxHint(t, errors.New("agent: parse CA file /etc/ca.pem: no certificates found"),
		"agent.tls_ca_file /etc/ca.pem holds no PEM certificates",
		"point agent.tls_ca_file at the PEM bundle that signed the hub certificate")
}

func TestDX4_Hint_PortInUse(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("cannot listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	addr := ln.Addr().String()
	_, port, _ := net.SplitHostPort(addr)
	_, err = net.Listen("tcp", addr)
	if err == nil {
		t.Fatal("second listen succeeded")
	}
	dxHint(t, fmt.Errorf("hub: listen %s: %w", addr, err),
		"cannot listen on "+addr+" (hub.listen): address already in use",
		"stop the other process (see: ss -ltnp | grep :"+port+") or change hub.listen in the config file")
	dxHint(t, fmt.Errorf("hub: listen admin %s: %w", addr, err),
		"cannot listen on "+addr+" (hub.admin_listen): address already in use",
		"stop the other process (see: ss -ltnp | grep :"+port+") or change hub.admin_listen in the config file")
	dxHint(t, fmt.Errorf("agent: listen admin %s: %w", addr, err),
		"cannot listen on "+addr+" (agent.admin_listen): address already in use",
		"stop the other process (see: ss -ltnp | grep :"+port+") or change agent.admin_listen in the config file")
}

func TestDX4_Hint_CaptureNotInstalled(t *testing.T) {
	dxHint(t, fmt.Errorf("admin backfill: %w", &pgconn.PgError{Code: "42883", Message: "function hs_register() does not exist"}),
		"the hubsync capture functions are missing in this database (function hs_register() does not exist)",
		`run "hubsync admin migrate up" to install them`)
	dxHint(t, errors.New("admin capture verify: 3 drift(s) found"),
		"capture does not match the sync config: 3 drift(s) found (listed above)",
		`run "hubsync admin capture install --all", then "hubsync admin capture verify"`)
	dxHint(t, errors.New("admin capture install: table is not registered in hs_table (tables are registered by hubsync admin apply): no rows in result set"),
		"the table is not registered in hs_table, so capture cannot be installed",
		`add it to sync.yaml and run "hubsync admin apply -f sync.yaml" first`)
	if _, ok := hintFor(&pgconn.PgError{Code: "42883", Message: "function lower(integer) does not exist"}); ok {
		t.Errorf("hint given for an unrelated missing function")
	}
}

func TestDX4_Hint_UnknownKey(t *testing.T) {
	_, err := syncconf.Parse([]byte("version: 1\nchannels:\n  trading: {}\ntables:\n  public.sale:\n    chanel: trading\n"))
	if err == nil {
		t.Fatal("syncconf accepted an unknown key")
	}
	dxHint(t, fmt.Errorf("parse sync config sync.yaml: %w", err),
		`sync.yaml line 6: unknown key "chanel" in a table entry`,
		`did you mean "channel"? Keys allowed here: channel, capture, owner_key`)

	_, err = syncconf.Parse([]byte("version: 1\nchannels:\n  trading: {}\ntables: {}\nroutes:\n  - tables: []\n    flow: [store->hub]\n"))
	if err == nil {
		t.Fatal("syncconf accepted an unknown key")
	}
	dxHint(t, err, `sync.yaml line 7: unknown key "flow" in a route`,
		`did you mean "flows"? Keys allowed here: tables, flows, filter, lww, enabled`)

	_, err = syncconf.Parse([]byte("version: 1\nzzz: 1\nchannels: {}\ntables: {}\nqqq: 2\n"))
	if err == nil {
		t.Fatal("syncconf accepted unknown keys")
	}
	dxHint(t, err, `sync.yaml line 2: unknown key "zzz" at the top level (and 1 more)`,
		"Keys allowed here: version, channels, tables, routes")

	err = dxParse(t, "node_id: hub\nrole: hub\ndatabase_url: postgres://u@h/db\nhub:\n  aply_workers: 4\n")
	dxHint(t, err, `config file line 5: unknown key "aply_workers" under hub`,
		`did you mean "apply_workers"? Keys allowed here: listen, admin_listen, tls_cert_file, tls_key_file, tls_client_ca_file, insecure_plaintext, apply_workers, channel_backlog_limit, max_outbox_age, max_concurrent_loads, load_ttl, on_row_error, lww_max_future_skew, token_grace, push_min_bytes_per_sec, push_max_duration, pull_min_bytes_per_sec, pull_max_duration, spool_dir, max_compressed_body, max_uncompressed_body, max_decompression_ratio, pull_pool_size, hello_pool_size, admin_pool_size, console`)
}

func TestDX4_Friendly_WrapsAndKeepsOriginal(t *testing.T) {
	orig := fmt.Errorf("hub: %w", errors.New(`config role is "agent", want "hub"`))
	got := friendlyWith(orig, func(string) string { return "" })
	var he *hintedError
	if !errors.As(got, &he) {
		t.Fatalf("not hinted: %v", got)
	}
	want := "error: this config has role \"agent\" but the command needs role \"hub\"\n  fix: pass the hub config with --config, or run \"hubsync agent\" to start this agent config"
	if got.Error() != want {
		t.Errorf("Error() =\n%s\nwant\n%s", got.Error(), want)
	}
	if errors.Unwrap(got) != orig {
		t.Errorf("hinted error does not unwrap to the original")
	}
	dbg := friendlyWith(orig, func(k string) string {
		if k == debugEnvVar {
			return "1"
		}
		return ""
	})
	if !strings.Contains(dbg.Error(), "\n  detail: hub: config role is") {
		t.Errorf("the debug variable should append the original error:\n%s", dbg.Error())
	}
	plain := errors.New("something unexpected")
	if got := friendlyWith(plain, func(string) string { return "" }); got != plain {
		t.Errorf("unknown errors must pass through unchanged, got %v", got)
	}
	if friendlyWith(nil, nil) != nil {
		t.Errorf("nil must stay nil")
	}
	if again := friendlyWith(got, func(string) string { return "" }); again != got {
		t.Errorf("already hinted error was wrapped twice")
	}
}

func TestDX4_RegisterDX_WrapsRunAndKeepsExitContract(t *testing.T) {
	root := newRootCmd()
	if !root.SilenceErrors {
		t.Errorf("root must silence cobra's own error print: main prints the error once")
	}
	sub, _, err := root.Find([]string{"hub"})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HUBSYNC_CONFIG", filepath.Join(t.TempDir(), "absent.yaml"))
	root.SetArgs([]string{"hub"})
	root.SetOut(&strings.Builder{})
	var errOut strings.Builder
	root.SetErr(&errOut)
	execErr := root.Execute()
	if execErr == nil {
		t.Fatal("hub with a missing config succeeded")
	}
	if !strings.HasPrefix(execErr.Error(), "error: config file ") || !strings.Contains(execErr.Error(), "\n  fix: ") {
		t.Errorf("error = %q", execErr.Error())
	}
	if !sub.SilenceUsage {
		t.Errorf("usage must be silenced when a hint is given")
	}
	if strings.Contains(errOut.String(), "Usage:") {
		t.Errorf("usage printed for a hinted error:\n%s", errOut.String())
	}
}

// Regression: the first name chosen for the switch, HUBSYNC_DEBUG, starts with
// the prefix the config loader reserves, so setting it made every command fail
// with "unknown environment variable". The switch must not collide with it.
func TestDX4_DebugEnvVarIsNotRejectedByConfigLoader(t *testing.T) {
	doc := "node_id: hub\nrole: hub\ndatabase_url: postgres://u@h/db\nhub:\n  insecure_plaintext: true\n"
	if _, err := config.Parse([]byte(doc), []string{debugEnvVar + "=1"}, t.TempDir()); err != nil {
		t.Fatalf("config loader rejects %s: %v", debugEnvVar, err)
	}
	if strings.HasPrefix(debugEnvVar, "HUBSYNC_") {
		t.Fatalf("%s uses the HUBSYNC_ prefix reserved for config keys", debugEnvVar)
	}
}
