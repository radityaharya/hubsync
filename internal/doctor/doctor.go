// Package doctor implements read-only preflight checks for hubsync hub and
// agent deployments. Each check returns a name, status, detail and an optional
// fix hint; Run assembles the report and the CLI maps it to an exit code.
package doctor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/config"
	"hubsync/migrations"
)

// Status is the outcome of one check.
type Status string

const (
	StatusOK   Status = "ok"
	StatusWarn Status = "warn"
	StatusFail Status = "fail"
)

// Check is one doctor check result.
type Check struct {
	Name   string `json:"name"`
	Status Status `json:"status"`
	Detail string `json:"detail"`
	Fix    string `json:"fix,omitempty"`
}

// Report is the full doctor result for one node.
type Report struct {
	NodeID string  `json:"node_id,omitempty"`
	Role   string  `json:"role,omitempty"`
	Checks []Check `json:"checks"`
}

// ExitCode maps the report to the CLI exit code: 2 for any fail, 1 for
// warnings only and 0 when every check is ok.
func (r Report) ExitCode() int {
	code := 0
	for _, c := range r.Checks {
		switch c.Status {
		case StatusFail:
			return 2
		case StatusWarn:
			code = 1
		}
	}
	return code
}

// WriteText writes the report as one line per check, with a fix line when
// the check has a fix hint.
func (r Report) WriteText(w io.Writer) error {
	if r.NodeID != "" || r.Role != "" {
		if _, err := fmt.Fprintf(w, "node: %s role: %s\n", r.NodeID, r.Role); err != nil {
			return fmt.Errorf("doctor: write report: %w", err)
		}
	}
	for _, c := range r.Checks {
		if _, err := fmt.Fprintf(w, "[%-4s] %s: %s\n", strings.ToUpper(string(c.Status)), c.Name, c.Detail); err != nil {
			return fmt.Errorf("doctor: write report: %w", err)
		}
		if c.Fix != "" {
			if _, err := fmt.Fprintf(w, "         fix: %s\n", c.Fix); err != nil {
				return fmt.Errorf("doctor: write report: %w", err)
			}
		}
	}
	return nil
}

// WriteJSON writes the report as indented JSON followed by a newline.
func (r Report) WriteJSON(w io.Writer) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return fmt.Errorf("doctor: encode report: %w", err)
	}
	b = append(b, '\n')
	if _, err := w.Write(b); err != nil {
		return fmt.Errorf("doctor: write report: %w", err)
	}
	return nil
}

// Settings are the PostgreSQL settings the doctor checks inspect.
type Settings struct {
	ServerVersionNum                  int
	WalLevel                          string
	MaxConnections                    int
	TrackFunctions                    string
	StatementTimeoutMS                int64
	IdleInTransactionSessionTimeoutMS int64
	MaxPreparedTransactions           int
	PreparedXacts                     int
}

// Privileges is the connection privilege summary for the hubsync role.
type Privileges struct {
	CanCreateSchema bool
}

// HSTables lists the expected hubsync control tables and which are missing.
type HSTables struct {
	Present []string
	Missing []string
}

// PGStatStatements reports pg_stat_statements availability.
type PGStatStatements struct {
	Installed bool
	Available bool
}

// ServerDate is the Date header returned by the hub.
type ServerDate struct {
	Time time.Time
	OK   bool
}

// DiskInfo is the free and total size of the filesystem holding a directory.
type DiskInfo struct {
	Total uint64
	Free  uint64
}

// DB is the read-only database surface used by the doctor checks.
type DB interface {
	Ping(ctx context.Context) error
	Settings(ctx context.Context) (Settings, error)
	Privileges(ctx context.Context) (Privileges, error)
	HSTables(ctx context.Context) (HSTables, error)
	MigrationVersion(ctx context.Context) (int64, error)
	Capture(ctx context.Context) ([]admin.Drift, error)
	PGStatStatements(ctx context.Context) (PGStatStatements, error)
	ApplyingRole(ctx context.Context) (string, error)
}

// HTTPDoer is the HTTP client surface used by the agent checks.
type HTTPDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Env carries the injectable dependencies for Run.
type Env struct {
	Clock           clock.Clock
	DB              DB
	DBErr           error
	HTTP            HTTPDoer
	HTTPErr         error
	StatFS          func(path string) (DiskInfo, error)
	BinaryMigration int64
}

// CheckConfig loads, validates and reports on the config file.
func CheckConfig(path string, environ []string) (Check, *config.Config) {
	cfg, err := config.Load(path, environ)
	if err != nil {
		return Check{
			Name:   "config",
			Status: StatusFail,
			Detail: err.Error(),
			Fix:    fmt.Sprintf("fix the configuration in %s (or point --config / HUBSYNC_CONFIG at the right file) and its secret files", path),
		}, nil
	}
	return Check{
		Name:   "config",
		Status: StatusOK,
		Detail: fmt.Sprintf("config %s valid (role=%s node_id=%s)", path, cfg.Role, cfg.NodeID),
	}, cfg
}

// CheckRole reports the configured role and node id.
func CheckRole(cfg *config.Config) Check {
	if cfg == nil {
		return Check{Name: "role", Status: StatusFail, Detail: "config is missing", Fix: "fix the configuration file first"}
	}
	switch cfg.Role {
	case config.RoleHub, config.RoleAgent:
		return Check{Name: "role", Status: StatusOK, Detail: fmt.Sprintf("role=%s node_id=%s", cfg.Role, cfg.NodeID)}
	default:
		return Check{
			Name:   "role",
			Status: StatusFail,
			Detail: fmt.Sprintf("role %q is not hub or agent", cfg.Role),
			Fix:    "set role: hub or role: agent in the configuration file",
		}
	}
}

// CheckDatabase pings the database and reports the latency.
func CheckDatabase(ctx context.Context, db DB, clk clock.Clock) Check {
	if clk == nil {
		clk = clock.Real{}
	}
	start := clk.Now()
	err := db.Ping(ctx)
	latency := clk.Now().Sub(start)
	if err != nil {
		return Check{
			Name:   "database",
			Status: StatusFail,
			Detail: fmt.Sprintf("cannot connect: %v", err),
			Fix:    "check database_url, DNS, firewall, TLS settings and that PostgreSQL is running",
		}
	}
	if latency < 0 {
		latency = 0
	}
	return Check{
		Name:   "database",
		Status: StatusOK,
		Detail: fmt.Sprintf("reachable in %s", latency.Round(time.Microsecond)),
	}
}

func checkDatabaseUnavailable(err error) Check {
	detail := "database connection unavailable"
	if err != nil {
		detail = "database connection failed: " + err.Error()
	}
	return Check{
		Name:   "database",
		Status: StatusFail,
		Detail: detail,
		Fix:    "check database_url, DNS, firewall, TLS settings and that PostgreSQL is running",
	}
}

// CheckServer checks the PostgreSQL server version (minimum 14) and reports
// wal_level without requiring any particular setting.
func CheckServer(s Settings, err error) Check {
	if err != nil {
		return Check{
			Name:   "server_version",
			Status: StatusFail,
			Detail: fmt.Sprintf("read PostgreSQL settings: %v", err),
			Fix:    "check the database role privileges and that PostgreSQL is reachable",
		}
	}
	ver := formatServerVersion(s.ServerVersionNum)
	if s.ServerVersionNum < 140000 {
		return Check{
			Name:   "server_version",
			Status: StatusFail,
			Detail: fmt.Sprintf("PostgreSQL %s (server_version_num=%d) is below the minimum 14; wal_level=%s", ver, s.ServerVersionNum, s.WalLevel),
			Fix:    "upgrade to PostgreSQL 14 or newer",
		}
	}
	return Check{
		Name:   "server_version",
		Status: StatusOK,
		Detail: fmt.Sprintf("PostgreSQL %s (server_version_num=%d); wal_level=%s (reported, not required)", ver, s.ServerVersionNum, s.WalLevel),
	}
}

func formatServerVersion(num int) string {
	if num <= 0 {
		return "unknown"
	}
	if num >= 100000 {
		return fmt.Sprintf("%d.%d", num/10000, num%10000)
	}
	return fmt.Sprintf("%d.%d.%d", num/10000, (num/100)%100, num%100)
}

// CheckPrivileges checks that the connection can create the hubsync tables or
// that the tables already exist.
func CheckPrivileges(p Privileges, h HSTables, privErr, hsErr error) Check {
	if privErr != nil {
		return Check{
			Name:   "privileges",
			Status: StatusFail,
			Detail: fmt.Sprintf("read schema privileges: %v", privErr),
			Fix:    "check the database role and pg_catalog privileges",
		}
	}
	if hsErr != nil {
		return Check{
			Name:   "privileges",
			Status: StatusFail,
			Detail: fmt.Sprintf("list hs_ tables: %v", hsErr),
			Fix:    "run hubsync admin migrate up and check connection privileges",
		}
	}
	if len(h.Missing) == 0 {
		return Check{
			Name:   "privileges",
			Status: StatusOK,
			Detail: fmt.Sprintf("hubsync tables exist (%d present)", len(h.Present)),
		}
	}
	if p.CanCreateSchema {
		return Check{
			Name:   "privileges",
			Status: StatusOK,
			Detail: fmt.Sprintf("hs_ tables not yet created; role can CREATE in schema public (missing: %s)", strings.Join(h.Missing, ", ")),
		}
	}
	return Check{
		Name:   "privileges",
		Status: StatusFail,
		Detail: fmt.Sprintf("hs_ tables missing (%s) and the role lacks CREATE on schema public", strings.Join(h.Missing, ", ")),
		Fix:    "GRANT CREATE ON SCHEMA public TO the hubsync role, or run hubsync admin migrate up as the owner role",
	}
}

// CheckSchema checks that the hubsync control tables exist and that the
// database migration version equals the binary's embedded version.
func CheckSchema(h HSTables, dbVersion, binVersion int64, hsErr, versionErr error) Check {
	if hsErr != nil {
		return Check{
			Name:   "schema",
			Status: StatusFail,
			Detail: fmt.Sprintf("list hs_ tables: %v", hsErr),
			Fix:    "run hubsync admin migrate up",
		}
	}
	if versionErr != nil {
		return Check{
			Name:   "schema",
			Status: StatusFail,
			Detail: fmt.Sprintf("read migration version: %v", versionErr),
			Fix:    "run hubsync admin migrate up and check goose_db_version",
		}
	}
	if len(h.Missing) > 0 {
		return Check{
			Name:   "schema",
			Status: StatusFail,
			Detail: fmt.Sprintf("missing hs_ tables: %s (database migration %d, binary %d)", strings.Join(h.Missing, ", "), dbVersion, binVersion),
			Fix:    "run hubsync admin migrate up",
		}
	}
	switch {
	case dbVersion < binVersion:
		return Check{
			Name:   "schema",
			Status: StatusFail,
			Detail: fmt.Sprintf("database migration version %d is behind binary version %d", dbVersion, binVersion),
			Fix:    "run hubsync admin migrate up",
		}
	case dbVersion > binVersion:
		return Check{
			Name:   "schema",
			Status: StatusFail,
			Detail: fmt.Sprintf("database migration version %d is ahead of binary version %d", dbVersion, binVersion),
			Fix:    "upgrade the hubsync binary to match the database schema",
		}
	}
	total := len(h.Present) + len(h.Missing)
	return Check{
		Name:   "schema",
		Status: StatusOK,
		Detail: fmt.Sprintf("all %d hs_ tables present; migration version %d current", total, dbVersion),
	}
}

// Sentinels returned by the PG adapter when the database has not been
// migrated yet, so the checks report a clear action instead of a raw SQL
// error or the "old install" warning.
var (
	errHSTableMissing = errors.New("hs_table table is missing")
	errHSMetaMissing  = errors.New("hs_meta table is missing")
)

// CheckCapture reports capture verify drift, reusing the admin capture
// installer's verification logic.
func CheckCapture(drifts []admin.Drift, err error) Check {
	if errors.Is(err, errHSTableMissing) {
		return Check{
			Name:   "capture",
			Status: StatusFail,
			Detail: "hs_table table is missing; capture is not installed",
			Fix:    "run hubsync admin migrate up, then hubsync admin capture install --all",
		}
	}
	if err != nil {
		return Check{
			Name:   "capture",
			Status: StatusFail,
			Detail: fmt.Sprintf("capture verify failed: %v", err),
			Fix:    "run hubsync admin migrate up, then hubsync admin capture install --all",
		}
	}
	if len(drifts) > 0 {
		const maxShown = 5
		shown := drifts
		if len(shown) > maxShown {
			shown = shown[:maxShown]
		}
		parts := make([]string, 0, len(shown))
		hasOrphan := false
		for _, d := range drifts {
			if d.Kind == "orphan_trigger" {
				hasOrphan = true
				break
			}
		}
		for _, d := range shown {
			parts = append(parts, fmt.Sprintf("%s: %s", d.Table, d.Kind))
		}
		more := ""
		if len(drifts) > maxShown {
			more = fmt.Sprintf(" (+%d more)", len(drifts)-maxShown)
		}
		fix := "run hubsync admin capture install --all (or --table T for each listed table), then re-run hubsync doctor"
		if hasOrphan {
			fix = "run hubsync admin capture install --all for registered tables, and hubsync admin capture remove --table T for orphan triggers on unregistered tables, then re-run hubsync doctor"
		}
		return Check{
			Name:   "capture",
			Status: StatusFail,
			Detail: fmt.Sprintf("%d capture drift(s): %s%s", len(drifts), strings.Join(parts, "; "), more),
			Fix:    fix,
		}
	}
	return Check{
		Name:   "capture",
		Status: StatusOK,
		Detail: "no drift: triggers, mode and key columns match hs_table",
	}
}

// CheckCaptureFunctions reminds operators that capture verify does not compare
// generated function bodies.
func CheckCaptureFunctions() Check {
	return Check{
		Name:   "capture_functions",
		Status: StatusOK,
		Detail: "capture verify does not compare function bodies; re-run hubsync admin capture install --all after a release or table schema migration",
		Fix:    "hubsync admin capture install --all",
	}
}

// CheckApplyingRole reports whether hs_meta records the hubsync role allowed to
// use hubsync.applying='on'. A missing key is an old install: capture still
// uses the previous fallback (any role) and admin init should be re-run.
func CheckApplyingRole(role string, err error) Check {
	if errors.Is(err, errHSMetaMissing) {
		return Check{
			Name:   "applying_role",
			Status: StatusFail,
			Detail: "hs_meta table is missing; applying_role is not recorded",
			Fix:    "run hubsync admin migrate up, then hubsync admin init",
		}
	}
	if err != nil {
		return Check{
			Name:   "applying_role",
			Status: StatusFail,
			Detail: fmt.Sprintf("read hs_meta applying_role: %v", err),
			Fix:    "check the database role privileges and that PostgreSQL is reachable",
		}
	}
	if strings.TrimSpace(role) == "" {
		return Check{
			Name:   "applying_role",
			Status: StatusWarn,
			Detail: "hs_meta.applying_role is missing; hubsync.applying='on' is honoured for every role",
			Fix:    "run hubsync admin init (idempotent) to record the hubsync role for the applying guard",
		}
	}
	return Check{
		Name:   "applying_role",
		Status: StatusOK,
		Detail: fmt.Sprintf("hs_meta.applying_role=%s; applying='on' honoured only for that role", role),
	}
}

// CheckMaxConnections compares max_connections with the hub's database pool
// target (apply, pull, hello/auth, admin and background headroom).
func CheckMaxConnections(s Settings, err error, cfg *config.Config) Check {
	if err != nil {
		return Check{
			Name:   "max_connections",
			Status: StatusFail,
			Detail: fmt.Sprintf("read PostgreSQL settings: %v", err),
			Fix:    "check the database role privileges and that PostgreSQL is reachable",
		}
	}
	if cfg == nil || cfg.Role != config.RoleHub {
		return Check{
			Name:   "max_connections",
			Status: StatusOK,
			Detail: "not applicable for role agent",
		}
	}
	need := cfg.Hub.DBPoolConns()
	if s.MaxConnections < need {
		return Check{
			Name:   "max_connections",
			Status: StatusFail,
			Detail: fmt.Sprintf("max_connections=%d is below hub database pool size=%d (apply_workers=%d plus isolated pools)", s.MaxConnections, need, cfg.Hub.ApplyWorkers),
			Fix:    fmt.Sprintf("raise PostgreSQL max_connections to at least %d or lower hub.apply_workers / pool sizes", need),
		}
	}
	return Check{
		Name:   "max_connections",
		Status: StatusOK,
		Detail: fmt.Sprintf("max_connections=%d covers hub database pool size=%d", s.MaxConnections, need),
	}
}

// CheckTrackFunctions reports whether capture_mean_ms telemetry can be
// collected. The check is informational and never warns or fails.
func CheckTrackFunctions(s Settings, err error) Check {
	if err != nil {
		return Check{
			Name:   "track_functions",
			Status: StatusFail,
			Detail: fmt.Sprintf("read PostgreSQL settings: %v", err),
			Fix:    "check the database role privileges and that PostgreSQL is reachable",
		}
	}
	tf := s.TrackFunctions
	if tf == "" {
		tf = "off"
	}
	if tf == "pl" || tf == "all" {
		return Check{
			Name:   "track_functions",
			Status: StatusOK,
			Detail: fmt.Sprintf("track_functions=%s; capture_mean_ms telemetry available", tf),
		}
	}
	return Check{
		Name:   "track_functions",
		Status: StatusOK,
		Detail: fmt.Sprintf("track_functions=%s; capture_mean_ms telemetry absent (requires pl or all)", tf),
		Fix:    "ALTER SYSTEM SET track_functions = 'pl'; SELECT pg_reload_conf() (optional, needed for capture_mean_ms)",
	}
}

// CheckTimeouts warns when statement_timeout or a very short
// idle_in_transaction_session_timeout could break long apply transactions.
func CheckTimeouts(s Settings, err error) Check {
	if err != nil {
		return Check{
			Name:   "timeouts",
			Status: StatusFail,
			Detail: fmt.Sprintf("read PostgreSQL settings: %v", err),
			Fix:    "check the database role privileges and that PostgreSQL is reachable",
		}
	}
	var problems []string
	if s.StatementTimeoutMS > 0 {
		problems = append(problems,
			fmt.Sprintf("statement_timeout=%dms can cancel long apply statements", s.StatementTimeoutMS))
	}
	if s.IdleInTransactionSessionTimeoutMS > 0 && s.IdleInTransactionSessionTimeoutMS < 60000 {
		problems = append(problems,
			fmt.Sprintf("idle_in_transaction_session_timeout=%dms is shorter than the 60s starting point and can drop long apply transactions", s.IdleInTransactionSessionTimeoutMS))
	}
	if len(problems) > 0 {
		return Check{
			Name:   "timeouts",
			Status: StatusWarn,
			Detail: strings.Join(problems, "; "),
			Fix:    "set statement_timeout = 0 and idle_in_transaction_session_timeout = '60s' on the hubsync role or database, then reconnect",
		}
	}
	return Check{
		Name:   "timeouts",
		Status: StatusOK,
		Detail: fmt.Sprintf("statement_timeout=%dms idle_in_transaction_session_timeout=%dms", s.StatementTimeoutMS, s.IdleInTransactionSessionTimeoutMS),
	}
}

// CheckPreparedTransactions warns when prepared transactions are enabled or
// present: the commit ticket holds the advisory lock from PREPARE TRANSACTION
// until COMMIT/ROLLBACK PREPARED and stalls every capturing commit.
func CheckPreparedTransactions(s Settings, err error) Check {
	if err != nil {
		return Check{
			Name:   "prepared_transactions",
			Status: StatusFail,
			Detail: fmt.Sprintf("read PostgreSQL settings: %v", err),
			Fix:    "check the database role privileges and that PostgreSQL is reachable",
		}
	}
	if s.MaxPreparedTransactions > 0 || s.PreparedXacts > 0 {
		return Check{
			Name:   "prepared_transactions",
			Status: StatusWarn,
			Detail: fmt.Sprintf("max_prepared_transactions=%d; %d prepared transaction(s) in pg_prepared_xacts; PREPARE TRANSACTION stalls all capturing commits until COMMIT/ROLLBACK PREPARED",
				s.MaxPreparedTransactions, s.PreparedXacts),
			Fix: "set max_prepared_transactions = 0 (requires a PostgreSQL restart) and COMMIT PREPARED or ROLLBACK PREPARED existing pg_prepared_xacts entries",
		}
	}
	return Check{
		Name:   "prepared_transactions",
		Status: StatusOK,
		Detail: fmt.Sprintf("max_prepared_transactions=%d; no prepared transactions", s.MaxPreparedTransactions),
	}
}

// CheckPGStatStatements reports whether pg_stat_statements is present. The
// check is informational and never warns or fails.
func CheckPGStatStatements(p PGStatStatements, err error) Check {
	if err != nil {
		return Check{
			Name:   "pg_stat_statements",
			Status: StatusFail,
			Detail: fmt.Sprintf("read pg_stat_statements availability: %v", err),
			Fix:    "check the database role privileges and that PostgreSQL is reachable",
		}
	}
	if p.Installed {
		return Check{
			Name:   "pg_stat_statements",
			Status: StatusOK,
			Detail: "pg_stat_statements installed",
		}
	}
	if p.Available {
		return Check{
			Name:   "pg_stat_statements",
			Status: StatusOK,
			Detail: "pg_stat_statements available but not installed",
			Fix:    "add pg_stat_statements to shared_preload_libraries, restart PostgreSQL, then CREATE EXTENSION pg_stat_statements (optional)",
		}
	}
	return Check{
		Name:   "pg_stat_statements",
		Status: StatusOK,
		Detail: "pg_stat_statements not available on this server",
		Fix:    "install the postgresql-contrib package for pg_stat_statements (optional)",
	}
}

// CheckHubReachable probes GET /readyz on the hub URL. The HTTP client built
// by the adapter performs TLS verification. The returned ServerDate is parsed
// from the response Date header for CheckClockSkew.
func CheckHubReachable(ctx context.Context, doer HTTPDoer, hubURL string, doerErr error) (Check, ServerDate) {
	const name = "hub_reachability"
	if doerErr != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("build HTTP client: %v", doerErr),
			Fix:    "check agent.tls_ca_file and file permissions",
		}, ServerDate{}
	}
	if doer == nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: "HTTP client unavailable",
			Fix:    "check agent.tls_ca_file and the agent configuration",
		}, ServerDate{}
	}
	target := strings.TrimRight(hubURL, "/") + "/readyz"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("build request: %v", err),
			Fix:    "check agent.hub_url",
		}, ServerDate{}
	}
	resp, err := doer.Do(req)
	if err != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("GET /readyz failed: %v", err),
			Fix:    "check agent.hub_url, DNS, firewall and TLS trust (agent.tls_ca_file)",
		}, ServerDate{}
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	var date ServerDate
	if raw := resp.Header.Get("Date"); raw != "" {
		if t, err := http.ParseTime(raw); err == nil {
			date = ServerDate{Time: t, OK: true}
		}
	}
	if resp.StatusCode != http.StatusOK {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("GET /readyz returned status %d", resp.StatusCode),
			Fix:    "check the hub is running and its database is reachable (hub /readyz pings the database)",
		}, date
	}
	return Check{
		Name:   name,
		Status: StatusOK,
		Detail: fmt.Sprintf("hub reachable (GET /readyz status %d)", resp.StatusCode),
	}, date
}

// CheckClockSkew compares the local clock with the hub's Date header.
func CheckClockSkew(date ServerDate, local time.Time) Check {
	const name = "clock_skew"
	const warnAfter = 5 * time.Second
	const failAfter = 60 * time.Second
	if !date.OK {
		return Check{
			Name:   name,
			Status: StatusWarn,
			Detail: "server Date header missing; clock skew could not be checked",
			Fix:    "check that the hub or proxy sends a Date header and sync clocks with NTP/chrony",
		}
	}
	diff := local.Sub(date.Time)
	direction := "ahead of"
	abs := diff
	if diff < 0 {
		direction = "behind"
		abs = -diff
	}
	skew := abs.Round(time.Second)
	if abs > failAfter {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("local clock is %s %s hub Date header (threshold 60s)", skew, direction),
			Fix:    "sync clocks on hub and spoke with NTP/chrony",
		}
	}
	if abs > warnAfter {
		return Check{
			Name:   name,
			Status: StatusWarn,
			Detail: fmt.Sprintf("local clock is %s %s hub Date header (threshold 5s)", skew, direction),
			Fix:    "sync clocks on hub and spoke with NTP/chrony",
		}
	}
	return Check{
		Name:   name,
		Status: StatusOK,
		Detail: fmt.Sprintf("clock skew %s (within 5s)", skew),
	}
}

// CheckTokenFile checks that the agent token file is a non-empty regular file,
// owner-readable and not world-readable.
func CheckTokenFile(path string) Check {
	const name = "token_file"
	if path == "" {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: "agent.token_file is not set",
			Fix:    "set agent.token_file to a mode 0400 token file",
		}
	}
	info, err := os.Stat(path)
	if err != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("cannot stat %s: %v", path, err),
			Fix:    fmt.Sprintf("create the token file %s with mode 0400 and check agent.token_file", path),
		}
	}
	if !info.Mode().IsRegular() {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("%s is not a regular file", path),
			Fix:    fmt.Sprintf("point agent.token_file at a regular file with mode 0400 (%s)", path),
		}
	}
	if info.Size() == 0 {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("token file %s is empty", path),
			Fix:    fmt.Sprintf("write the node token to %s with mode 0400", path),
		}
	}
	perm := info.Mode().Perm()
	if perm&0o400 == 0 {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("%s mode %04o is not readable by the owner", path, perm),
			Fix:    fmt.Sprintf("chmod 0400 %s", path),
		}
	}
	if perm&0o004 != 0 {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("%s is world-readable (mode %04o)", path, perm),
			Fix:    fmt.Sprintf("chmod 0400 %s", path),
		}
	}
	if perm&0o077 != 0 {
		return Check{
			Name:   name,
			Status: StatusWarn,
			Detail: fmt.Sprintf("%s has group or other permissions (mode %04o); spec recommends 0400", path, perm),
			Fix:    fmt.Sprintf("chmod 0400 %s", path),
		}
	}
	return Check{
		Name:   name,
		Status: StatusOK,
		Detail: fmt.Sprintf("%s mode %04o", path, perm),
	}
}

// CheckTokenAuth verifies that the hub accepts the node token using the
// read-only GET /v1/config?since=0 endpoint. The token is never included in
// the result.
func CheckTokenAuth(ctx context.Context, doer HTTPDoer, cfg *config.Config, doerErr error) Check {
	const name = "token_auth"
	if doerErr != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("build HTTP client: %v", doerErr),
			Fix:    "check agent.tls_ca_file and file permissions",
		}
	}
	if doer == nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: "HTTP client unavailable",
			Fix:    "check agent.tls_ca_file and the agent configuration",
		}
	}
	if cfg == nil || cfg.Agent.Token == "" {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: "agent token is empty",
			Fix:    "write the node token to agent.token_file with mode 0400",
		}
	}
	target := strings.TrimRight(cfg.Agent.HubURL, "/") + "/v1/config?since=0"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("build request: %v", err),
			Fix:    "check agent.hub_url",
		}
	}
	req.Header.Set("Authorization", "Bearer "+cfg.Agent.Token)
	req.Header.Set("X-Node-Id", cfg.NodeID)
	resp, err := doer.Do(req)
	if err != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("GET /v1/config failed: %v", err),
			Fix:    "check hub reachability and agent.tls_ca_file",
		}
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK, http.StatusNotModified:
		return Check{
			Name:   name,
			Status: StatusOK,
			Detail: fmt.Sprintf("token accepted (GET /v1/config status %d)", resp.StatusCode),
		}
	case http.StatusUnauthorized:
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("hub rejected the token (401 unauthorized) for node %s", cfg.NodeID),
			Fix:    "check agent.token_file and that the hub hs_node row matches node_id; rotate the token if needed",
		}
	case http.StatusForbidden:
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("hub returned 403 for node %s (blocked or disabled)", cfg.NodeID),
			Fix:    "check hs_node.status on the hub",
		}
	default:
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("GET /v1/config returned status %d", resp.StatusCode),
			Fix:    "check hub logs and the hubsync version on both sides",
		}
	}
}

// CheckDiskFree checks free space on the agent data_dir filesystem when set.
func CheckDiskFree(dataDir string, statFS func(string) (DiskInfo, error)) Check {
	const name = "disk_free"
	const failFreeBytes = 512 << 20
	const warnFreeBytes = 2 << 30
	if dataDir == "" {
		return Check{
			Name:   name,
			Status: StatusOK,
			Detail: "agent.data_dir is not set; disk check skipped",
		}
	}
	if statFS == nil {
		statFS = RealStatFS
	}
	d, err := statFS(dataDir)
	if err != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("statfs %s: %v", dataDir, err),
			Fix:    "check that agent.data_dir exists, is readable and is the PostgreSQL data directory",
		}
	}
	detail := fmt.Sprintf("%s free of %s on %s", formatBytes(d.Free), formatBytes(d.Total), dataDir)
	if d.Free < failFreeBytes {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: detail,
			Fix:    "free disk space on the data_dir filesystem or move PostgreSQL data; under 512 MiB free will break writes",
		}
	}
	if d.Free < warnFreeBytes || (d.Total > 0 && d.Free < d.Total/10) {
		return Check{
			Name:   name,
			Status: StatusWarn,
			Detail: detail,
			Fix:    "free disk space on the data_dir filesystem or move PostgreSQL data",
		}
	}
	return Check{
		Name:   name,
		Status: StatusOK,
		Detail: detail,
	}
}

func formatBytes(n uint64) string {
	const gib = 1 << 30
	if n >= gib {
		return fmt.Sprintf("%.1f GiB", float64(n)/float64(gib))
	}
	const mib = 1 << 20
	return fmt.Sprintf("%.0f MiB", float64(n)/float64(mib))
}

// CheckConsole reports the web console configuration for a hub.
func CheckConsole(cfg *config.Config) Check {
	const name = "console"
	if cfg == nil || cfg.Role != config.RoleHub {
		return Check{
			Name:   name,
			Status: StatusOK,
			Detail: "not applicable for role agent",
		}
	}
	c := cfg.Hub.Console
	if !c.Enabled {
		return Check{
			Name:   name,
			Status: StatusOK,
			Detail: "console disabled",
		}
	}
	parts := []string{"console enabled", "environment=" + c.Environment}
	if c.Listen != "" {
		parts = append(parts, "listen="+c.Listen)
	} else {
		parts = append(parts, "listen=(admin listener)")
	}
	if c.PublicURL != "" {
		parts = append(parts, "public_url="+c.PublicURL)
	} else {
		parts = append(parts, "public_url is not set (uses request host)")
	}
	if listen, risky := cfg.ConsolePlaintextRemote(); risky {
		if c.AllowPlaintextRemote {
			return Check{
				Name:   name,
				Status: StatusWarn,
				Detail: strings.Join(parts, " ") + fmt.Sprintf("; plaintext console on non-loopback listener %q (hub.console.allow_plaintext_remote is true)", listen),
				Fix:    "bind hub.admin_listen or hub.console.listen to 127.0.0.1, give the console listener TLS with hub.tls_* files, or keep the override only on a trusted private network",
			}
		}
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: strings.Join(parts, " ") + fmt.Sprintf("; console would serve plaintext on non-loopback listener %q and the hub will refuse to start", listen),
			Fix:    "bind hub.admin_listen or hub.console.listen to 127.0.0.1, give the console listener TLS with hub.tls_* files, or explicitly set hub.console.allow_plaintext_remote: true",
		}
	}
	if c.PublicURL != "" {
		return Check{
			Name:   name,
			Status: StatusOK,
			Detail: strings.Join(parts, " "),
		}
	}
	return Check{
		Name:   name,
		Status: StatusOK,
		Detail: strings.Join(parts, " "),
		Fix:    "set hub.console.public_url when the hub is behind a reverse proxy so install snippets use the public URL",
	}
}

// BinaryMigrationVersion returns the highest embedded migration version of
// this binary.
func BinaryMigrationVersion() int64 {
	entries, err := migrations.FS.ReadDir(".")
	if err != nil {
		return 0
	}
	var max int64
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".sql") {
			continue
		}
		prefix, _, ok := strings.Cut(name, "_")
		if !ok {
			continue
		}
		v, err := strconv.ParseInt(prefix, 10, 64)
		if err != nil {
			continue
		}
		if v > max {
			max = v
		}
	}
	return max
}

func notApplicable(name, role string) Check {
	return Check{
		Name:   name,
		Status: StatusOK,
		Detail: "not applicable for role " + role,
	}
}

func dbSkippedChecks() []Check {
	fail := func(name string) Check {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: "not run: database unavailable",
			Fix:    "fix the database connection first and re-run hubsync doctor",
		}
	}
	return []Check{
		fail("server_version"),
		fail("privileges"),
		fail("schema"),
		fail("capture"),
		CheckCaptureFunctions(),
		fail("max_connections"),
		fail("track_functions"),
		fail("timeouts"),
		fail("pg_stat_statements"),
		fail("applying_role"),
		fail("prepared_transactions"),
	}
}

// Run executes every applicable check for cfg and returns the report.
func Run(ctx context.Context, cfg *config.Config, env Env) Report {
	if env.Clock == nil {
		env.Clock = clock.Real{}
	}
	if env.StatFS == nil {
		env.StatFS = RealStatFS
	}
	if cfg == nil {
		return Report{Checks: []Check{{
			Name:   "config",
			Status: StatusFail,
			Detail: "config is missing",
			Fix:    "provide a configuration file with --config",
		}}}
	}

	rep := Report{NodeID: cfg.NodeID, Role: string(cfg.Role)}
	rep.Checks = append(rep.Checks, CheckRole(cfg))

	if env.DB == nil {
		rep.Checks = append(rep.Checks, checkDatabaseUnavailable(env.DBErr))
		rep.Checks = append(rep.Checks, dbSkippedChecks()...)
	} else {
		ping := CheckDatabase(ctx, env.DB, env.Clock)
		rep.Checks = append(rep.Checks, ping)
		if ping.Status == StatusFail {
			rep.Checks = append(rep.Checks, dbSkippedChecks()...)
		} else {
			s, serr := env.DB.Settings(ctx)
			priv, perr := env.DB.Privileges(ctx)
			hs, herr := env.DB.HSTables(ctx)
			mv, mverr := env.DB.MigrationVersion(ctx)
			drifts, derr := env.DB.Capture(ctx)
			pgs, pgerr := env.DB.PGStatStatements(ctx)
			applyingRole, arerr := env.DB.ApplyingRole(ctx)
			rep.Checks = append(rep.Checks,
				CheckServer(s, serr),
				CheckPrivileges(priv, hs, perr, herr),
				CheckSchema(hs, mv, env.BinaryMigration, herr, mverr),
				CheckCapture(drifts, derr),
				CheckCaptureFunctions(),
				CheckMaxConnections(s, serr, cfg),
				CheckTrackFunctions(s, serr),
				CheckTimeouts(s, serr),
				CheckPGStatStatements(pgs, pgerr),
				CheckApplyingRole(applyingRole, arerr),
				CheckPreparedTransactions(s, serr),
			)
		}
	}

	if cfg.Role == config.RoleAgent {
		reach, date := CheckHubReachable(ctx, env.HTTP, cfg.Agent.HubURL, env.HTTPErr)
		rep.Checks = append(rep.Checks,
			reach,
			CheckClockSkew(date, env.Clock.Now()),
			CheckTokenFile(cfg.Agent.TokenFile),
			CheckTokenAuth(ctx, env.HTTP, cfg, env.HTTPErr),
		)
	} else {
		for _, name := range []string{"hub_reachability", "clock_skew", "token_file", "token_auth"} {
			rep.Checks = append(rep.Checks, notApplicable(name, string(cfg.Role)))
		}
	}
	if cfg.Role == config.RoleAgent {
		rep.Checks = append(rep.Checks, agentTLSChecks(cfg, env.Clock.Now())...)
	} else {
		rep.Checks = append(rep.Checks, hubTLSChecks(cfg, env.Clock.Now())...)
	}
	rep.Checks = append(rep.Checks, CheckDiskFree(cfg.Agent.DataDir, env.StatFS))
	rep.Checks = append(rep.Checks, CheckConsole(cfg))
	return rep
}
