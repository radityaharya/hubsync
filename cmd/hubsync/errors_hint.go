package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"reflect"
	"regexp"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/spf13/cobra"

	"hubsync/internal/config"
	"hubsync/internal/syncconf"
)

// hint is the operator-facing form of an error: what is wrong and what to do.
// Each part is one line.
type hint struct {
	Cause string
	Fix   string
}

// debugEnvVar, when set to anything, makes a hinted error also print the
// original error. It must not start with HUBSYNC_: the config loader rejects
// every such variable that is not a config key.
const debugEnvVar = "HS_DEBUG"

// hintedError replaces a raw error on the way out of a command. Error() is the
// two-line message the operator sees; Unwrap returns the original so
// errors.Is and errors.As keep working. HS_DEBUG=1 appends the original.
type hintedError struct {
	hint  hint
	err   error
	debug bool
}

func (e *hintedError) Error() string {
	s := "error: " + e.hint.Cause + "\n  fix: " + e.hint.Fix
	if e.debug {
		s += "\n  detail: " + strings.ReplaceAll(e.err.Error(), "\n", " | ")
	}
	return s
}

func (e *hintedError) Unwrap() error { return e.err }

// friendlyWith returns err unchanged when no hint applies, and otherwise a
// *hintedError. getenv is os.Getenv in production.
func friendlyWith(err error, getenv func(string) string) error {
	if err == nil {
		return nil
	}
	var he *hintedError
	if errors.As(err, &he) {
		return err
	}
	h, ok := hintFor(err)
	if !ok {
		return err
	}
	debug := false
	if getenv != nil {
		debug = getenv(debugEnvVar) != ""
	}
	return &hintedError{hint: h, err: err, debug: debug}
}

var (
	reOneLine = regexp.MustCompile(`\s+`)

	reRole        = regexp.MustCompile(`config role is "(\w+)", want "(\w+)"`)
	reConfigRead  = regexp.MustCompile(`config: read (\S+): `)
	reUnknownKey  = regexp.MustCompile(`line (\d+): field (\S+) not found in type ([A-Za-z]+\.[A-Za-z]+)`)
	reUnknownEnv  = regexp.MustCompile(`(HUBSYNC_[A-Z0-9_]+): unknown environment variable`)
	reTokenOpen   = regexp.MustCompile(`agent\.token_file: open (.+?): (no such file or directory|permission denied)`)
	reTokenEmpty  = regexp.MustCompile(`agent\.token_file: secret file (.+?) is empty`)
	reURLScheme   = regexp.MustCompile(`agent\.hub_url: scheme must be https \(got "([^"]*)"\)`)
	reTLSStat     = regexp.MustCompile(`(hub\.tls_cert_file|hub\.tls_key_file|agent\.tls_ca_file): must exist and be readable: stat (.+?): (no such file or directory|permission denied)`)
	reTLSPair     = regexp.MustCompile(`hub: load TLS key pair: (.+)`)
	reCARead      = regexp.MustCompile(`agent: read CA file: open (.+?): (no such file or directory|permission denied)`)
	reCAParse     = regexp.MustCompile(`agent: parse CA file (.+?): no certificates found`)
	reListen      = regexp.MustCompile(`(hub|agent): listen( admin)? (\S+): `)
	reDrift       = regexp.MustCompile(`admin capture verify: (\d+) drift\(s\) found`)
	reDatabaseNam = regexp.MustCompile(`database "([^"]+)"`)
)

const (
	fixConfigFlag = "pass --config FILE or set HUBSYNC_CONFIG; create a starter file with: hubsync init hub --dir DIR"
	fixTokenWrite = `write the token printed by "hubsync admin node register" into it and chmod 0400`
	fixHubURL     = "set agent.hub_url to https://HOST[:PORT], for example https://hub.example.com:8443"
	fixTLSFile    = "point it at a readable PEM file (relative paths start at the config file's directory)"
	fixDatabase   = "check database_url in the config file and that PostgreSQL is running and reachable from this host"
)

// hintFor maps the known operator mistakes to a hint. It never includes a
// database URL, password or token in its text.
func hintFor(err error) (hint, bool) {
	if err == nil {
		return hint{}, false
	}
	var he *hintedError
	if errors.As(err, &he) {
		return he.hint, true
	}
	msg := err.Error()
	for _, rule := range hintRules {
		if h, ok := rule(err, msg); ok {
			h.Cause = reOneLine.ReplaceAllString(strings.TrimSpace(h.Cause), " ")
			h.Fix = reOneLine.ReplaceAllString(strings.TrimSpace(h.Fix), " ")
			return h, true
		}
	}
	return hint{}, false
}

var hintRules = []func(error, string) (hint, bool){
	hintUnknownKey,
	hintWrongRole,
	hintTokenFile,
	hintHubURL,
	hintTLSFiles,
	hintPortInUse,
	hintPostgresError,
	hintCapture,
	hintDatabaseConnect,
	hintConfigMissing,
	hintMisc,
}

type yamlKind struct {
	typ   reflect.Type
	label string
	where string
}

var yamlKinds = map[string]yamlKind{
	"config.Config":        {reflect.TypeFor[config.Config](), "config file", "at the top level"},
	"config.LogConfig":     {reflect.TypeFor[config.LogConfig](), "config file", "under log"},
	"config.AgentConfig":   {reflect.TypeFor[config.AgentConfig](), "config file", "under agent"},
	"config.HubConfig":     {reflect.TypeFor[config.HubConfig](), "config file", "under hub"},
	"config.ConsoleConfig": {reflect.TypeFor[config.ConsoleConfig](), "config file", "under hub.console"},
	"syncconf.File":        {reflect.TypeFor[syncconf.File](), "sync.yaml", "at the top level"},
	"syncconf.ChannelSpec": {reflect.TypeFor[syncconf.ChannelSpec](), "sync.yaml", "in a channel entry"},
	"syncconf.TableSpec":   {reflect.TypeFor[syncconf.TableSpec](), "sync.yaml", "in a table entry"},
	"syncconf.RouteSpec":   {reflect.TypeFor[syncconf.RouteSpec](), "sync.yaml", "in a route"},
}

func yamlKeys(t reflect.Type) []string {
	var keys []string
	for i := 0; i < t.NumField(); i++ {
		tag := strings.Split(t.Field(i).Tag.Get("yaml"), ",")[0]
		if tag == "" || tag == "-" {
			continue
		}
		keys = append(keys, tag)
	}
	return keys
}

func editDistance(a, b string) int {
	prev := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur := make([]int, len(b)+1)
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev = cur
	}
	return prev[len(b)]
}

func hintUnknownKey(_ error, msg string) (hint, bool) {
	all := reUnknownKey.FindAllStringSubmatch(msg, -1)
	if len(all) == 0 {
		return hint{}, false
	}
	first := all[0]
	kind, ok := yamlKinds[first[3]]
	if !ok {
		return hint{}, false
	}
	keys := yamlKeys(kind.typ)
	cause := fmt.Sprintf("%s line %s: unknown key %q %s", kind.label, first[1], first[2], kind.where)
	if len(all) > 1 {
		cause += fmt.Sprintf(" (and %d more)", len(all)-1)
	}
	fix := "Keys allowed here: " + strings.Join(keys, ", ")
	best, bestDist := "", 3
	for _, k := range keys {
		if d := editDistance(first[2], k); d < bestDist {
			best, bestDist = k, d
		}
	}
	if best != "" {
		fix = fmt.Sprintf("did you mean %q? %s", best, fix)
	}
	return hint{cause, fix}, true
}

func hintWrongRole(_ error, msg string) (hint, bool) {
	m := reRole.FindStringSubmatch(msg)
	if m == nil {
		return hint{}, false
	}
	got, want := m[1], m[2]
	cause := fmt.Sprintf("this config has role %q but the command needs role %q", got, want)
	var fix string
	switch {
	case want == "hub" && got == "agent":
		fix = `pass the hub config with --config, or run "hubsync agent" to start this agent config`
	case want == "agent" && got == "hub":
		fix = `pass an agent config with --config, or run "hubsync hub" to start this hub config`
	default:
		fix = fmt.Sprintf("pass a config whose role is %q with --config", want)
	}
	return hint{cause, fix}, true
}

func hintTokenFile(_ error, msg string) (hint, bool) {
	if m := reTokenOpen.FindStringSubmatch(msg); m != nil {
		cause := fmt.Sprintf("agent.token_file %s cannot be read: %s", m[1], m[2])
		if m[2] == "permission denied" {
			return hint{cause, "make it readable by the user that runs hubsync: chmod 0400 and chown it to that user"}, true
		}
		return hint{cause, fixTokenWrite}, true
	}
	if m := reTokenEmpty.FindStringSubmatch(msg); m != nil {
		return hint{"token file " + m[1] + " is empty", fixTokenWrite}, true
	}
	if strings.Contains(msg, "agent.token_file: token required") {
		return hint{"agent.token_file is not set", `set agent.token_file to a file holding the token from "hubsync admin node register"`}, true
	}
	return hint{}, false
}

func hintHubURL(_ error, msg string) (hint, bool) {
	switch {
	case strings.Contains(msg, "agent.hub_url: required"):
		return hint{"agent.hub_url is not set", fixHubURL}, true
	case strings.Contains(msg, "agent.hub_url: missing host"):
		return hint{"agent.hub_url needs a scheme: write https://HOST[:PORT]", fixHubURL}, true
	case strings.Contains(msg, "agent.hub_url: invalid URL"):
		return hint{"agent.hub_url is not a valid URL", fixHubURL}, true
	case strings.Contains(msg, "agent.hub_url: http requires insecure_plaintext"):
		return hint{"agent.hub_url uses plain http://, which agents refuse",
			"use https:// (TLS is mandatory); insecure_plaintext is only for in-process tests"}, true
	}
	if m := reURLScheme.FindStringSubmatch(msg); m != nil {
		if m[1] == "" {
			return hint{"agent.hub_url needs a scheme: write https://HOST[:PORT]", fixHubURL}, true
		}
		return hint{fmt.Sprintf("agent.hub_url must use https://, not %q", m[1]+"://"), fixHubURL}, true
	}
	return hint{}, false
}

func hintTLSFiles(_ error, msg string) (hint, bool) {
	if m := reTLSStat.FindStringSubmatch(msg); m != nil {
		return hint{fmt.Sprintf("%s %s cannot be read: %s", m[1], m[2], m[3]), fixTLSFile}, true
	}
	if m := reCARead.FindStringSubmatch(msg); m != nil {
		return hint{fmt.Sprintf("agent.tls_ca_file %s cannot be read: %s", m[1], m[2]), fixTLSFile}, true
	}
	if m := reCAParse.FindStringSubmatch(msg); m != nil {
		return hint{fmt.Sprintf("agent.tls_ca_file %s holds no PEM certificates", m[1]),
			"point agent.tls_ca_file at the PEM bundle that signed the hub certificate"}, true
	}
	if m := reTLSPair.FindStringSubmatch(msg); m != nil {
		return hint{"the hub TLS certificate or key cannot be loaded: " + m[1],
			"check hub.tls_cert_file and hub.tls_key_file: readable PEM files that belong together"}, true
	}
	return hint{}, false
}

func hintPortInUse(err error, msg string) (hint, bool) {
	m := reListen.FindStringSubmatch(msg)
	if m == nil {
		return hint{}, false
	}
	inUse, denied := errors.Is(err, syscall.EADDRINUSE), errors.Is(err, syscall.EACCES)
	if !inUse && !denied {
		return hint{}, false
	}
	key := "hub.listen"
	switch {
	case m[1] == "agent":
		key = "agent.admin_listen"
	case m[2] != "":
		key = "hub.admin_listen"
	}
	addr := m[3]
	if denied {
		return hint{fmt.Sprintf("cannot listen on %s (%s): permission denied", addr, key),
			"use a port above 1023 in " + key + ", or grant the binary CAP_NET_BIND_SERVICE"}, true
	}
	_, port, splitErr := net.SplitHostPort(addr)
	if splitErr != nil {
		port = addr
	}
	return hint{fmt.Sprintf("cannot listen on %s (%s): address already in use", addr, key),
		fmt.Sprintf("stop the other process (see: ss -ltnp | grep :%s) or change %s in the config file", port, key)}, true
}

func hintPostgresError(err error, _ string) (hint, bool) {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) {
		return hint{}, false
	}
	switch pg.Code {
	case "28P01":
		return hint{"PostgreSQL rejected the login (password authentication failed)",
			"check the user and password in database_url (or database_url_file)"}, true
	case "28000":
		return hint{"PostgreSQL rejected the login (this user or host is not allowed)",
			"check the user in database_url and the server's pg_hba.conf"}, true
	case "3D000":
		name := "the database"
		if m := reDatabaseNam.FindStringSubmatch(pg.Message); m != nil {
			name = m[1]
			return hint{fmt.Sprintf("database %q does not exist", name),
				fmt.Sprintf("create it (createdb %s) or fix the database name in database_url", name)}, true
		}
		return hint{name + " does not exist", "create it (createdb NAME) or fix the database name in database_url"}, true
	case "42P01":
		if strings.Contains(pg.Message, `relation "hs_`) || strings.Contains(pg.Message, `.hs_`) {
			return hint{fmt.Sprintf("the hubsync tables are missing in this database (%s)", pg.Message),
				`run "hubsync admin migrate up" first, or "hubsync admin init" on a new node`}, true
		}
	case "42883":
		if strings.HasPrefix(pg.Message, "function hs_") {
			return hint{fmt.Sprintf("the hubsync capture functions are missing in this database (%s)", pg.Message),
				`run "hubsync admin migrate up" to install them`}, true
		}
	}
	return hint{}, false
}

func hintCapture(_ error, msg string) (hint, bool) {
	if m := reDrift.FindStringSubmatch(msg); m != nil {
		return hint{fmt.Sprintf("capture does not match the sync config: %s drift(s) found (listed above)", m[1]),
			`run "hubsync admin capture install --all", then "hubsync admin capture verify"`}, true
	}
	if strings.Contains(msg, "table is not registered in hs_table") {
		return hint{"the table is not registered in hs_table, so capture cannot be installed",
			`add it to sync.yaml and run "hubsync admin apply -f sync.yaml" first`}, true
	}
	return hint{}, false
}

func hintDatabaseConnect(err error, msg string) (hint, bool) {
	if strings.Contains(msg, "db: parse dsn") {
		return hint{"database_url is not a valid connection string",
			"use postgres://USER:PASSWORD@HOST:5432/DB?sslmode=verify-full"}, true
	}
	var ce *pgconn.ConnectError
	if !errors.As(err, &ce) {
		return hint{}, false
	}
	target := "the database server"
	if ce.Config != nil && ce.Config.Host != "" {
		target = fmt.Sprintf("%s:%d", ce.Config.Host, ce.Config.Port)
	}
	var dns *net.DNSError
	var nerr net.Error
	reason, fix := "connection failed", fixDatabase
	switch {
	case errors.Is(err, syscall.ECONNREFUSED):
		reason = "connection refused"
	case errors.As(err, &dns):
		reason = "host name does not resolve"
	case errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &nerr) && nerr.Timeout()):
		reason = "timed out"
	case strings.Contains(strings.ToLower(msg), "tls") || strings.Contains(msg, "sslmode"):
		reason = "TLS negotiation failed"
		fix = "check sslmode in database_url and the server's TLS setup"
	}
	return hint{fmt.Sprintf("cannot connect to the database at %s: %s", target, reason), fix}, true
}

func hintConfigMissing(err error, msg string) (hint, bool) {
	m := reConfigRead.FindStringSubmatch(msg)
	if m == nil {
		return hint{}, false
	}
	path := m[1]
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if path == defaultConfigPath {
			return hint{"config file " + path + " not found (the default when --config and HUBSYNC_CONFIG are unset)", fixConfigFlag}, true
		}
		return hint{"config file " + path + " not found", fixConfigFlag}, true
	case errors.Is(err, fs.ErrPermission):
		return hint{"config file " + path + " cannot be read: permission denied",
			"make it readable by the user that runs hubsync"}, true
	}
	return hint{}, false
}

func hintMisc(_ error, msg string) (hint, bool) {
	if strings.Contains(msg, "database_url: exactly one of database_url and database_url_file is required") {
		return hint{"database_url is not set, or both database_url and database_url_file are set",
			"set exactly one of database_url and database_url_file in the config file"}, true
	}
	if m := reUnknownEnv.FindStringSubmatch(msg); m != nil {
		return hint{"environment variable " + m[1] + " is not a hubsync setting",
			"unset it, or spell it HUBSYNC_ + the config key in upper case with __ between levels, e.g. HUBSYNC_HUB__LISTEN"}, true
	}
	return hint{}, false
}

// tokenFileWarning reports an agent token file that group or other users can
// access. A missing or unreadable file is the config loader's error, not a
// warning.
func tokenFileWarning(path string) (hint, bool) {
	if path == "" {
		return hint{}, false
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return hint{}, false
	}
	perm := info.Mode().Perm()
	if perm&0o077 == 0 {
		return hint{}, false
	}
	access := "accessible"
	if perm&0o044 != 0 {
		access = "readable"
	}
	return hint{
		Cause: fmt.Sprintf("token file %s is %s by other users (mode %04o)", path, access, perm),
		Fix:   "chmod 0400 " + path,
	}, true
}

// wrapFriendly puts the hint translation around every command's RunE and
// silences usage output when a hint was produced. Exit codes are untouched:
// the wrapped error still makes main exit 1, and commands that call os.Exit
// keep doing so.
func wrapFriendly(c *cobra.Command) {
	if orig := c.RunE; orig != nil {
		c.RunE = func(cmd *cobra.Command, args []string) error {
			if cmd.Name() == "agent" && cmd.Parent() != nil && cmd.Parent().Parent() == nil {
				warnTokenMode(cmd)
			}
			err := orig(cmd, args)
			f := friendlyWith(err, os.Getenv)
			var he *hintedError
			if errors.As(f, &he) {
				cmd.SilenceUsage = true
			}
			return f
		}
	}
	for _, sub := range c.Commands() {
		wrapFriendly(sub)
	}
}

// warnTokenMode prints a one-time warning before `hubsync agent` starts when
// the token file is readable by other users. It stays silent when the config
// cannot be loaded: the command reports that itself.
func warnTokenMode(cmd *cobra.Command) {
	cfg, err := config.Load(adminConfigPath(cmd), os.Environ())
	if err != nil || cfg.Role != config.RoleAgent {
		return
	}
	if h, ok := tokenFileWarning(cfg.Agent.TokenFile); ok {
		_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "warning: %s\n  fix: %s\n", h.Cause, h.Fix)
	}
}

// registerDX adds the developer and operator experience commands (status,
// init, admin tables discover) and turns on friendly error hints for every
// command. main.go calls it once, after the other commands are added.
func registerDX(root *cobra.Command) {
	root.AddCommand(newStatusCmd(), newInitCmd())
	if adminCmd, _, err := root.Find([]string{"admin"}); err == nil && adminCmd != root {
		adminCmd.AddCommand(newAdminTablesCmd())
	}
	// main prints the returned error once; cobra's own "Error:" line would
	// repeat it. Usage is silenced per command when a hint was produced.
	root.SilenceErrors = true
	wrapFriendly(root)
}
