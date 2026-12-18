package doctor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/config"
)

type fakeDB struct {
	pingErr       error
	settings      Settings
	settingsErr   error
	privileges    Privileges
	privilegesErr error
	hs            HSTables
	hsErr         error
	migration     int64
	migrationErr  error
	drifts        []admin.Drift
	captureErr    error
	pgStat        PGStatStatements
	pgStatErr     error
	applyingRole  string
	applyingErr   error
}

func (f *fakeDB) Ping(context.Context) error { return f.pingErr }

func (f *fakeDB) Settings(context.Context) (Settings, error) {
	return f.settings, f.settingsErr
}

func (f *fakeDB) Privileges(context.Context) (Privileges, error) {
	return f.privileges, f.privilegesErr
}

func (f *fakeDB) HSTables(context.Context) (HSTables, error) { return f.hs, f.hsErr }

func (f *fakeDB) MigrationVersion(context.Context) (int64, error) {
	return f.migration, f.migrationErr
}

func (f *fakeDB) Capture(context.Context) ([]admin.Drift, error) { return f.drifts, f.captureErr }

func (f *fakeDB) PGStatStatements(context.Context) (PGStatStatements, error) {
	return f.pgStat, f.pgStatErr
}

func (f *fakeDB) ApplyingRole(context.Context) (string, error) {
	return f.applyingRole, f.applyingErr
}

type fakeDoer struct {
	fn   func(*http.Request) (*http.Response, error)
	reqs []*http.Request
}

func (f *fakeDoer) Do(req *http.Request) (*http.Response, error) {
	f.reqs = append(f.reqs, req)
	return f.fn(req)
}

func testResponse(status int, date string) *http.Response {
	h := make(http.Header)
	if date != "" {
		h.Set("Date", date)
	}
	return &http.Response{
		StatusCode: status,
		Header:     h,
		Body:       io.NopCloser(strings.NewReader("ok")),
	}
}

type seqClock struct {
	times []time.Time
	i     int
}

func (c *seqClock) Now() time.Time {
	if c.i >= len(c.times) {
		return c.times[len(c.times)-1]
	}
	t := c.times[c.i]
	if c.i < len(c.times)-1 {
		c.i++
	}
	return t
}

func assertCheck(t *testing.T, c Check, wantStatus Status, wantDetail, wantFix string) {
	t.Helper()
	if c.Status != wantStatus {
		t.Errorf("%s status = %q, want %q (detail %q fix %q)", c.Name, c.Status, wantStatus, c.Detail, c.Fix)
	}
	if !strings.Contains(c.Detail, wantDetail) {
		t.Errorf("%s detail = %q, want substring %q", c.Name, c.Detail, wantDetail)
	}
	if wantFix == "" {
		if c.Fix != "" {
			t.Errorf("%s fix = %q, want empty", c.Name, c.Fix)
		}
		return
	}
	if !strings.Contains(c.Fix, wantFix) {
		t.Errorf("%s fix = %q, want substring %q", c.Name, c.Fix, wantFix)
	}
}

const validHubYAML = `node_id: hub
role: hub
database_url: postgres://hubsync@127.0.0.1:5432/pos?sslmode=disable
hub:
  insecure_plaintext: true
`

func TestDoctor_CheckConfig(t *testing.T) {
	dir := t.TempDir()
	valid := filepath.Join(dir, "hub.yaml")
	if err := os.WriteFile(valid, []byte(validHubYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(bad, []byte("node_id: hub\nrole: nonsense\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(dir, "missing.yaml")

	tests := []struct {
		name       string
		path       string
		environ    []string
		wantStatus Status
		wantCfg    bool
		wantDetail string
	}{
		{name: "valid hub config", path: valid, wantStatus: StatusOK, wantCfg: true, wantDetail: "role=hub"},
		{name: "missing file", path: missing, wantStatus: StatusFail, wantDetail: "config"},
		{name: "invalid yaml values", path: bad, wantStatus: StatusFail, wantDetail: "role"},
		{name: "unknown env var", path: valid, environ: []string{"HUBSYNC_NOT_A_KEY=1"}, wantStatus: StatusFail, wantDetail: "unknown environment variable"},
		{name: "env override", path: valid, environ: []string{"HUBSYNC_NODE_ID=hub2"}, wantStatus: StatusFail, wantDetail: "node_id"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := tc.environ
			if env == nil {
				env = []string{}
			}
			c, cfg := CheckConfig(tc.path, env)
			if c.Name != "config" {
				t.Errorf("name = %q, want config", c.Name)
			}
			if c.Status != tc.wantStatus {
				t.Errorf("status = %q, want %q (detail %q)", c.Status, tc.wantStatus, c.Detail)
			}
			if !strings.Contains(c.Detail, tc.wantDetail) {
				t.Errorf("detail = %q, want substring %q", c.Detail, tc.wantDetail)
			}
			if tc.wantCfg != (cfg != nil) {
				t.Errorf("config returned = %v, want %v", cfg != nil, tc.wantCfg)
			}
			if tc.wantStatus == StatusFail && c.Fix == "" {
				t.Errorf("failed config check has no fix hint")
			}
		})
	}
}

func TestDoctor_CheckRole(t *testing.T) {
	tests := []struct {
		name       string
		cfg        *config.Config
		wantStatus Status
		wantDetail string
	}{
		{name: "hub", cfg: &config.Config{Role: config.RoleHub, NodeID: "hub"}, wantStatus: StatusOK, wantDetail: "role=hub"},
		{name: "agent", cfg: &config.Config{Role: config.RoleAgent, NodeID: "store-017"}, wantStatus: StatusOK, wantDetail: "role=agent node_id=store-017"},
		{name: "invalid", cfg: &config.Config{Role: "other", NodeID: "x"}, wantStatus: StatusFail, wantDetail: "role"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckRole(tc.cfg)
			if c.Name != "role" {
				t.Errorf("name = %q", c.Name)
			}
			if c.Status != tc.wantStatus || !strings.Contains(c.Detail, tc.wantDetail) {
				t.Errorf("CheckRole = %+v, want %s detail %q", c, tc.wantStatus, tc.wantDetail)
			}
			if tc.wantStatus == StatusFail && c.Fix == "" {
				t.Error("failed role check has no fix hint")
			}
		})
	}
}

func TestDoctor_CheckDatabase(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name       string
		db         *fakeDB
		clock      clock.Clock
		wantStatus Status
		wantDetail string
	}{
		{
			name:       "reachable with latency",
			db:         &fakeDB{},
			clock:      &seqClock{times: []time.Time{t0, t0.Add(12 * time.Millisecond)}},
			wantStatus: StatusOK,
			wantDetail: "12ms",
		},
		{
			name:       "unreachable",
			db:         &fakeDB{pingErr: errors.New("connection refused")},
			clock:      &seqClock{times: []time.Time{t0}},
			wantStatus: StatusFail,
			wantDetail: "connection refused",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckDatabase(context.Background(), tc.db, tc.clock)
			if c.Name != "database" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, func() string {
				if tc.wantStatus == StatusFail {
					return "database_url"
				}
				return ""
			}())
		})
	}
}

func TestDoctor_CheckServer(t *testing.T) {
	tests := []struct {
		name       string
		settings   Settings
		err        error
		wantStatus Status
		wantDetail string
		wantFix    string
	}{
		{
			name:       "pg18 ok reports wal_level",
			settings:   Settings{ServerVersionNum: 180004, WalLevel: "replica"},
			wantStatus: StatusOK,
			wantDetail: "PostgreSQL 18.4",
		},
		{
			name:       "pg14 minimum ok",
			settings:   Settings{ServerVersionNum: 140000, WalLevel: "minimal"},
			wantStatus: StatusOK,
			wantDetail: "PostgreSQL 14.0",
		},
		{
			name:       "pg13 below minimum fails",
			settings:   Settings{ServerVersionNum: 130009, WalLevel: "replica"},
			wantStatus: StatusFail,
			wantDetail: "PostgreSQL 13.9",
			wantFix:    "PostgreSQL 14",
		},
		{
			name:       "settings read error fails",
			err:        errors.New("permission denied"),
			wantStatus: StatusFail,
			wantDetail: "permission denied",
			wantFix:    "privileges",
		},
		{
			name:       "unknown version fails",
			settings:   Settings{ServerVersionNum: 0},
			wantStatus: StatusFail,
			wantDetail: "unknown",
			wantFix:    "PostgreSQL 14",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckServer(tc.settings, tc.err)
			if c.Name != "server_version" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
			if tc.settings.WalLevel != "" && tc.wantStatus == StatusOK && !strings.Contains(c.Detail, "wal_level="+tc.settings.WalLevel) {
				t.Errorf("detail = %q, want wal_level reported", c.Detail)
			}
		})
	}
}

func TestDoctor_CheckPrivileges(t *testing.T) {
	all := HSTables{Present: []string{"hs_meta", "hs_node"}}
	missing := HSTables{Present: []string{"hs_meta"}, Missing: []string{"hs_node"}}
	tests := []struct {
		name       string
		priv       Privileges
		hs         HSTables
		privErr    error
		hsErr      error
		wantStatus Status
		wantDetail string
		wantFix    string
	}{
		{name: "tables exist", priv: Privileges{}, hs: all, wantStatus: StatusOK, wantDetail: "exist"},
		{name: "missing tables but can create", priv: Privileges{CanCreateSchema: true}, hs: missing, wantStatus: StatusOK, wantDetail: "CREATE"},
		{name: "missing tables and cannot create", priv: Privileges{}, hs: missing, wantStatus: StatusFail, wantDetail: "CREATE", wantFix: "GRANT CREATE"},
		{name: "privilege query error", privErr: errors.New("boom"), hs: all, wantStatus: StatusFail, wantDetail: "boom", wantFix: "privileges"},
		{name: "hs tables query error", hsErr: errors.New("no hs_table"), priv: Privileges{CanCreateSchema: true}, wantStatus: StatusFail, wantDetail: "no hs_table", wantFix: "migrate"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckPrivileges(tc.priv, tc.hs, tc.privErr, tc.hsErr)
			if c.Name != "privileges" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
		})
	}
}

func TestDoctor_CheckSchema(t *testing.T) {
	all := HSTables{Present: []string{"hs_meta", "hs_node"}}
	missing := HSTables{Present: []string{"hs_meta"}, Missing: []string{"hs_node"}}
	tests := []struct {
		name       string
		hs         HSTables
		dbVersion  int64
		binVersion int64
		hsErr      error
		versionErr error
		wantStatus Status
		wantDetail string
		wantFix    string
	}{
		{name: "current", hs: all, dbVersion: 5, binVersion: 5, wantStatus: StatusOK, wantDetail: "migration version 5"},
		{name: "missing tables", hs: missing, dbVersion: 5, binVersion: 5, wantStatus: StatusFail, wantDetail: "hs_node", wantFix: "admin migrate up"},
		{name: "behind migration", hs: all, dbVersion: 4, binVersion: 5, wantStatus: StatusFail, wantDetail: "4", wantFix: "admin migrate up"},
		{name: "ahead migration", hs: all, dbVersion: 6, binVersion: 5, wantStatus: StatusFail, wantDetail: "6", wantFix: "upgrade"},
		{name: "hs list error", hsErr: errors.New("relation hs_table missing"), hs: all, dbVersion: 5, binVersion: 5, wantStatus: StatusFail, wantDetail: "relation hs_table missing", wantFix: "admin migrate up"},
		{name: "version read error", versionErr: errors.New("no goose table"), hs: all, dbVersion: 0, binVersion: 5, wantStatus: StatusFail, wantDetail: "no goose table", wantFix: "admin migrate up"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckSchema(tc.hs, tc.dbVersion, tc.binVersion, tc.hsErr, tc.versionErr)
			if c.Name != "schema" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
		})
	}
}

func TestDoctor_CheckCapture(t *testing.T) {
	tests := []struct {
		name       string
		drifts     []admin.Drift
		err        error
		wantStatus Status
		wantDetail string
		wantFix    string
	}{
		{name: "no drift", wantStatus: StatusOK, wantDetail: "no drift"},
		{
			name: "drift fails",
			drifts: []admin.Drift{
				{Table: "public.items", Kind: "missing_trigger", Detail: "hs_cap_row"},
			},
			wantStatus: StatusFail,
			wantDetail: "missing_trigger",
			wantFix:    "capture install",
		},
		{
			name: "orphan trigger fails with capture remove hint",
			drifts: []admin.Drift{
				{Table: "public.orphan", Kind: "orphan_trigger", Detail: "hs_cap_row"},
			},
			wantStatus: StatusFail,
			wantDetail: "orphan_trigger",
			wantFix:    "capture remove",
		},
		{
			name:       "hs_table missing on unmigrated database",
			err:        errHSTableMissing,
			wantStatus: StatusFail,
			wantDetail: "hs_table table is missing",
			wantFix:    "admin migrate up",
		},
		{
			name:       "verify error fails",
			err:        errors.New("hs_table missing"),
			wantStatus: StatusFail,
			wantDetail: "hs_table missing",
			wantFix:    "capture",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckCapture(tc.drifts, tc.err)
			if c.Name != "capture" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
		})
	}

	rem := CheckCaptureFunctions()
	if rem.Name != "capture_functions" || rem.Status != StatusOK {
		t.Errorf("CheckCaptureFunctions = %+v, want ok capture_functions", rem)
	}
	if !strings.Contains(rem.Detail, "function bodies") {
		t.Errorf("capture_functions detail = %q, want stale function body reminder", rem.Detail)
	}
}

func TestDoctor_CheckMaxConnections(t *testing.T) {
	hubCfg := &config.Config{Role: config.RoleHub, Hub: config.HubConfig{ApplyWorkers: 16}}
	agentCfg := &config.Config{Role: config.RoleAgent}
	tests := []struct {
		name       string
		settings   Settings
		err        error
		cfg        *config.Config
		wantStatus Status
		wantDetail string
		wantFix    string
	}{
		{name: "hub enough headroom", settings: Settings{MaxConnections: 38}, cfg: hubCfg, wantStatus: StatusOK, wantDetail: "38"},
		{name: "hub below headroom fails", settings: Settings{MaxConnections: 20}, cfg: hubCfg, wantStatus: StatusFail, wantDetail: "20", wantFix: "max_connections"},
		{name: "agent not applicable", settings: Settings{MaxConnections: 5}, cfg: agentCfg, wantStatus: StatusOK, wantDetail: "not applicable"},
		{name: "settings error fails", err: errors.New("boom"), cfg: hubCfg, wantStatus: StatusFail, wantDetail: "boom", wantFix: "privileges"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckMaxConnections(tc.settings, tc.err, tc.cfg)
			if c.Name != "max_connections" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
		})
	}
}

func TestDoctor_CheckTrackFunctions(t *testing.T) {
	tests := []struct {
		name       string
		settings   Settings
		err        error
		wantStatus Status
		wantDetail string
		wantFix    string
	}{
		{name: "pl enabled", settings: Settings{TrackFunctions: "pl"}, wantStatus: StatusOK, wantDetail: "pl"},
		{name: "all enabled", settings: Settings{TrackFunctions: "all"}, wantStatus: StatusOK, wantDetail: "all"},
		{name: "off is info with fix", settings: Settings{TrackFunctions: "off"}, wantStatus: StatusOK, wantDetail: "off", wantFix: "track_functions"},
		{name: "settings error fails", err: errors.New("boom"), wantStatus: StatusFail, wantDetail: "boom", wantFix: "privileges"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckTrackFunctions(tc.settings, tc.err)
			if c.Name != "track_functions" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
		})
	}
}

func TestDoctor_CheckTimeouts(t *testing.T) {
	tests := []struct {
		name       string
		settings   Settings
		err        error
		wantStatus Status
		wantDetail string
		wantFix    string
	}{
		{
			name:       "disabled and spec idle timeout ok",
			settings:   Settings{StatementTimeoutMS: 0, IdleInTransactionSessionTimeoutMS: 60000},
			wantStatus: StatusOK,
			wantDetail: "60000ms",
		},
		{
			name:       "statement timeout warns",
			settings:   Settings{StatementTimeoutMS: 5000, IdleInTransactionSessionTimeoutMS: 60000},
			wantStatus: StatusWarn,
			wantDetail: "statement_timeout",
			wantFix:    "statement_timeout",
		},
		{
			name:       "short idle timeout warns",
			settings:   Settings{StatementTimeoutMS: 0, IdleInTransactionSessionTimeoutMS: 5000},
			wantStatus: StatusWarn,
			wantDetail: "idle_in_transaction_session_timeout",
			wantFix:    "idle_in_transaction_session_timeout",
		},
		{
			name:       "settings error fails",
			err:        errors.New("boom"),
			wantStatus: StatusFail,
			wantDetail: "boom",
			wantFix:    "privileges",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckTimeouts(tc.settings, tc.err)
			if c.Name != "timeouts" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
		})
	}
}

func TestDoctor_CheckPGStatStatements(t *testing.T) {
	tests := []struct {
		name       string
		p          PGStatStatements
		err        error
		wantStatus Status
		wantDetail string
		wantFix    string
	}{
		{name: "installed", p: PGStatStatements{Installed: true, Available: true}, wantStatus: StatusOK, wantDetail: "installed"},
		{name: "available not installed is info", p: PGStatStatements{Available: true}, wantStatus: StatusOK, wantDetail: "available", wantFix: "shared_preload_libraries"},
		{name: "absent is info", p: PGStatStatements{}, wantStatus: StatusOK, wantDetail: "not available", wantFix: "postgresql-contrib"},
		{name: "query error fails", err: errors.New("boom"), wantStatus: StatusFail, wantDetail: "boom", wantFix: "privileges"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckPGStatStatements(tc.p, tc.err)
			if c.Name != "pg_stat_statements" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
		})
	}
}

func TestDoctor_CheckHubReachable(t *testing.T) {
	tests := []struct {
		name       string
		doer       func() (*fakeDoer, error)
		doerErr    error
		wantStatus Status
		wantDetail string
		wantFix    string
		wantDate   bool
	}{
		{
			name: "200 with date",
			doer: func() (*fakeDoer, error) {
				return &fakeDoer{fn: func(req *http.Request) (*http.Response, error) {
					if req.URL.Path != "/readyz" {
						t.Errorf("path = %q, want /readyz", req.URL.Path)
					}
					return testResponse(200, "Wed, 16 Dec 2026 10:00:00 GMT"), nil
				}}, nil
			},
			wantStatus: StatusOK,
			wantDetail: "200",
			wantDate:   true,
		},
		{
			name: "unavailable 503",
			doer: func() (*fakeDoer, error) {
				return &fakeDoer{fn: func(*http.Request) (*http.Response, error) {
					return testResponse(503, ""), nil
				}}, nil
			},
			wantStatus: StatusFail,
			wantDetail: "503",
			wantFix:    "/readyz",
		},
		{
			name: "network or TLS error",
			doer: func() (*fakeDoer, error) {
				return &fakeDoer{fn: func(*http.Request) (*http.Response, error) {
					return nil, errors.New("tls: failed to verify certificate")
				}}, nil
			},
			wantStatus: StatusFail,
			wantDetail: "tls",
			wantFix:    "tls_ca_file",
		},
		{
			name:       "client build error",
			doerErr:    errors.New("bad CA file"),
			wantStatus: StatusFail,
			wantDetail: "bad CA file",
			wantFix:    "tls_ca_file",
		},
		{
			name:       "nil client",
			wantStatus: StatusFail,
			wantDetail: "HTTP client",
			wantFix:    "tls_ca_file",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var doer HTTPDoer
			if tc.doer != nil {
				d, err := tc.doer()
				if err != nil {
					t.Fatal(err)
				}
				doer = d
			}
			c, date := CheckHubReachable(context.Background(), doer, "https://hub.example.com", tc.doerErr)
			if c.Name != "hub_reachability" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
			if date.OK != tc.wantDate {
				t.Errorf("has date = %v, want %v", date.OK, tc.wantDate)
			}
		})
	}
}

func TestDoctor_CheckClockSkew(t *testing.T) {
	server := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name       string
		date       ServerDate
		local      time.Time
		wantStatus Status
		wantDetail string
	}{
		{name: "zero skew", date: ServerDate{Time: server, OK: true}, local: server, wantStatus: StatusOK, wantDetail: "0s"},
		{name: "4s ok", date: ServerDate{Time: server, OK: true}, local: server.Add(4 * time.Second), wantStatus: StatusOK, wantDetail: "4s"},
		{name: "6s ahead warns", date: ServerDate{Time: server, OK: true}, local: server.Add(6 * time.Second), wantStatus: StatusWarn, wantDetail: "6s"},
		{name: "10s behind warns", date: ServerDate{Time: server, OK: true}, local: server.Add(-10 * time.Second), wantStatus: StatusWarn, wantDetail: "10s"},
		{name: "61s ahead fails", date: ServerDate{Time: server, OK: true}, local: server.Add(61 * time.Second), wantStatus: StatusFail, wantDetail: "1m1s"},
		{name: "61s behind fails", date: ServerDate{Time: server, OK: true}, local: server.Add(-61 * time.Second), wantStatus: StatusFail, wantDetail: "1m1s"},
		{name: "missing date warns", date: ServerDate{}, local: server, wantStatus: StatusWarn, wantDetail: "Date"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckClockSkew(tc.date, tc.local)
			if c.Name != "clock_skew" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, func() string {
				if tc.wantStatus != StatusOK {
					return "NTP"
				}
				return ""
			}())
		})
	}
}

func TestDoctor_CheckTokenFile(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, mode os.FileMode, content string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
		return p
	}
	tests := []struct {
		name       string
		path       string
		wantStatus Status
		wantDetail string
		wantFix    string
	}{
		{name: "0400 ok", path: write("t400", 0o400, "token"), wantStatus: StatusOK, wantDetail: "0400"},
		{name: "0600 ok", path: write("t600", 0o600, "token"), wantStatus: StatusOK, wantDetail: "0600"},
		{name: "0644 world readable fails", path: write("t644", 0o644, "token"), wantStatus: StatusFail, wantDetail: "world-readable", wantFix: "chmod 0400"},
		{name: "0440 group readable warns", path: write("t440", 0o440, "token"), wantStatus: StatusWarn, wantDetail: "0440", wantFix: "chmod 0400"},
		{name: "0200 not owner readable fails", path: write("t200", 0o200, "token"), wantStatus: StatusFail, wantDetail: "readable", wantFix: "chmod 0400"},
		{name: "empty token fails", path: write("tempty", 0o400, ""), wantStatus: StatusFail, wantDetail: "empty", wantFix: "token"},
		{name: "missing file fails", path: filepath.Join(dir, "missing"), wantStatus: StatusFail, wantDetail: "missing", wantFix: "0400"},
		{name: "directory fails", path: dir, wantStatus: StatusFail, wantDetail: "regular", wantFix: "0400"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckTokenFile(tc.path)
			if c.Name != "token_file" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
		})
	}
}

func TestDoctor_CheckTokenAuth(t *testing.T) {
	cfg := &config.Config{
		NodeID: "store-017",
		Role:   config.RoleAgent,
		Agent:  config.AgentConfig{HubURL: "https://hub.example.com", Token: "top-secret-token"},
	}
	tests := []struct {
		name       string
		doer       func() (*fakeDoer, error)
		doerErr    error
		cfg        *config.Config
		wantStatus Status
		wantDetail string
		wantFix    string
	}{
		{
			name: "200 accepted and request headers set",
			doer: func() (*fakeDoer, error) {
				return &fakeDoer{fn: func(req *http.Request) (*http.Response, error) {
					if req.URL.Path != "/v1/config" || req.URL.Query().Get("since") != "0" {
						t.Errorf("url = %q, want /v1/config?since=0", req.URL.String())
					}
					if got := req.Header.Get("Authorization"); got != "Bearer top-secret-token" {
						t.Errorf("Authorization = %q, want bearer token", got)
					}
					if got := req.Header.Get("X-Node-Id"); got != "store-017" {
						t.Errorf("X-Node-Id = %q, want store-017", got)
					}
					return testResponse(200, ""), nil
				}}, nil
			},
			cfg:        cfg,
			wantStatus: StatusOK,
			wantDetail: "200",
		},
		{
			name: "304 accepted",
			doer: func() (*fakeDoer, error) {
				return &fakeDoer{fn: func(*http.Request) (*http.Response, error) {
					return testResponse(304, ""), nil
				}}, nil
			},
			cfg:        cfg,
			wantStatus: StatusOK,
			wantDetail: "304",
		},
		{
			name: "401 rejected fails without leaking token",
			doer: func() (*fakeDoer, error) {
				return &fakeDoer{fn: func(*http.Request) (*http.Response, error) {
					return testResponse(401, ""), nil
				}}, nil
			},
			cfg:        cfg,
			wantStatus: StatusFail,
			wantDetail: "401",
			wantFix:    "token_file",
		},
		{
			name: "403 blocked fails",
			doer: func() (*fakeDoer, error) {
				return &fakeDoer{fn: func(*http.Request) (*http.Response, error) {
					return testResponse(403, ""), nil
				}}, nil
			},
			cfg:        cfg,
			wantStatus: StatusFail,
			wantDetail: "403",
			wantFix:    "hs_node",
		},
		{
			name: "500 unexpected fails",
			doer: func() (*fakeDoer, error) {
				return &fakeDoer{fn: func(*http.Request) (*http.Response, error) {
					return testResponse(500, ""), nil
				}}, nil
			},
			cfg:        cfg,
			wantStatus: StatusFail,
			wantDetail: "500",
			wantFix:    "logs",
		},
		{
			name: "request error fails",
			doer: func() (*fakeDoer, error) {
				return &fakeDoer{fn: func(*http.Request) (*http.Response, error) {
					return nil, errors.New("connection refused")
				}}, nil
			},
			cfg:        cfg,
			wantStatus: StatusFail,
			wantDetail: "connection refused",
			wantFix:    "hub",
		},
		{
			name:       "client build error fails",
			doerErr:    errors.New("bad CA"),
			cfg:        cfg,
			wantStatus: StatusFail,
			wantDetail: "bad CA",
			wantFix:    "tls_ca_file",
		},
		{
			name:       "nil client fails",
			cfg:        cfg,
			wantStatus: StatusFail,
			wantDetail: "HTTP client",
			wantFix:    "tls_ca_file",
		},
		{
			name: "empty token fails without request",
			doer: func() (*fakeDoer, error) {
				return &fakeDoer{fn: func(*http.Request) (*http.Response, error) {
					t.Error("unexpected HTTP request with empty token")
					return testResponse(200, ""), nil
				}}, nil
			},
			cfg: &config.Config{
				NodeID: "store-017",
				Role:   config.RoleAgent,
				Agent:  config.AgentConfig{HubURL: "https://hub.example.com"},
			},
			wantStatus: StatusFail,
			wantDetail: "token",
			wantFix:    "token_file",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var doer *fakeDoer
			var httpDoer HTTPDoer
			if tc.doer != nil {
				d, err := tc.doer()
				if err != nil {
					t.Fatal(err)
				}
				doer = d
				httpDoer = d
			}
			c := CheckTokenAuth(context.Background(), httpDoer, tc.cfg, tc.doerErr)
			if c.Name != "token_auth" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
			if strings.Contains(c.Detail, "top-secret-token") || strings.Contains(c.Fix, "top-secret-token") {
				t.Errorf("check leaked token: %+v", c)
			}
			if doer != nil {
				for _, req := range doer.reqs {
					if got := req.Header.Get("Authorization"); got == "Bearer " {
						t.Errorf("empty bearer header sent")
					}
				}
			}
		})
	}
}

func TestDoctor_CheckDiskFree(t *testing.T) {
	tests := []struct {
		name       string
		dataDir    string
		stat       func(string) (DiskInfo, error)
		wantStatus Status
		wantDetail string
		wantFix    string
	}{
		{name: "not configured", dataDir: "", wantStatus: StatusOK, wantDetail: "data_dir"},
		{
			name:       "plenty free",
			dataDir:    "/var/lib/postgresql",
			stat:       func(string) (DiskInfo, error) { return DiskInfo{Total: 100 << 30, Free: 50 << 30}, nil },
			wantStatus: StatusOK,
			wantDetail: "50.0 GiB",
		},
		{
			name:       "low absolute free warns",
			dataDir:    "/var/lib/postgresql",
			stat:       func(string) (DiskInfo, error) { return DiskInfo{Total: 100 << 30, Free: 1 << 30}, nil },
			wantStatus: StatusWarn,
			wantDetail: "1.0 GiB",
			wantFix:    "free disk space",
		},
		{
			name:       "low ratio warns",
			dataDir:    "/var/lib/postgresql",
			stat:       func(string) (DiskInfo, error) { return DiskInfo{Total: 100 << 30, Free: 5 << 30}, nil },
			wantStatus: StatusWarn,
			wantDetail: "5.0 GiB",
			wantFix:    "free disk space",
		},
		{
			name:       "critically low fails",
			dataDir:    "/var/lib/postgresql",
			stat:       func(string) (DiskInfo, error) { return DiskInfo{Total: 100 << 30, Free: 200 << 20}, nil },
			wantStatus: StatusFail,
			wantDetail: "200 MiB",
			wantFix:    "free disk space",
		},
		{
			name:       "stat error fails",
			dataDir:    "/missing",
			stat:       func(string) (DiskInfo, error) { return DiskInfo{}, errors.New("no such dir") },
			wantStatus: StatusFail,
			wantDetail: "no such dir",
			wantFix:    "data_dir",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckDiskFree(tc.dataDir, tc.stat)
			if c.Name != "disk_free" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
		})
	}
}

func TestDoctor_CheckConsole(t *testing.T) {
	tests := []struct {
		name       string
		cfg        *config.Config
		wantStatus Status
		wantDetail string
		wantFix    string
	}{
		{
			name: "hub console enabled with public url",
			cfg: &config.Config{Role: config.RoleHub, Hub: config.HubConfig{Console: config.ConsoleConfig{
				Enabled: true, Environment: "prod", PublicURL: "https://ops.example.com",
			}}},
			wantStatus: StatusOK,
			wantDetail: "public_url",
		},
		{
			name: "hub console enabled without public url is info",
			cfg: &config.Config{Role: config.RoleHub, Hub: config.HubConfig{Console: config.ConsoleConfig{
				Enabled: true, Environment: "prod",
			}}},
			wantStatus: StatusOK,
			wantDetail: "enabled",
			wantFix:    "public_url",
		},
		{
			name: "hub console non-loopback plaintext fails",
			cfg: &config.Config{Role: config.RoleHub, Hub: config.HubConfig{AdminListen: ":9090",
				Console: config.ConsoleConfig{Enabled: true, Environment: "prod"}}},
			wantStatus: StatusFail,
			wantDetail: "refuse to start",
			wantFix:    "allow_plaintext_remote",
		},
		{
			name: "hub console non-loopback plaintext override warns",
			cfg: &config.Config{Role: config.RoleHub, Hub: config.HubConfig{AdminListen: ":9090",
				Console: config.ConsoleConfig{Enabled: true, Environment: "prod", AllowPlaintextRemote: true}}},
			wantStatus: StatusWarn,
			wantDetail: "allow_plaintext_remote",
			wantFix:    "127.0.0.1",
		},
		{
			name:       "hub console disabled",
			cfg:        &config.Config{Role: config.RoleHub, Hub: config.HubConfig{Console: config.ConsoleConfig{Enabled: false}}},
			wantStatus: StatusOK,
			wantDetail: "disabled",
		},
		{
			name:       "agent not applicable",
			cfg:        &config.Config{Role: config.RoleAgent},
			wantStatus: StatusOK,
			wantDetail: "not applicable",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckConsole(tc.cfg)
			if c.Name != "console" {
				t.Errorf("name = %q", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
		})
	}
}

func TestDoctor_ReportExitCodeAndFormat(t *testing.T) {
	tests := []struct {
		name   string
		checks []Check
		want   int
	}{
		{name: "empty", want: 0},
		{name: "all ok", checks: []Check{{Name: "a", Status: StatusOK}}, want: 0},
		{name: "warn", checks: []Check{{Name: "a", Status: StatusOK}, {Name: "b", Status: StatusWarn}}, want: 1},
		{name: "fail", checks: []Check{{Name: "a", Status: StatusWarn}, {Name: "b", Status: StatusFail}}, want: 2},
		{name: "fail wins over warn order", checks: []Check{{Name: "b", Status: StatusFail}, {Name: "a", Status: StatusWarn}}, want: 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rep := Report{Checks: tc.checks}
			if got := rep.ExitCode(); got != tc.want {
				t.Errorf("ExitCode = %d, want %d", got, tc.want)
			}
		})
	}

	rep := Report{NodeID: "store-1", Role: "agent", Checks: []Check{
		{Name: "config", Status: StatusOK, Detail: "valid"},
		{Name: "timeouts", Status: StatusWarn, Detail: "statement_timeout=5000ms", Fix: "set statement_timeout = 0"},
	}}
	var text bytes.Buffer
	if err := rep.WriteText(&text); err != nil {
		t.Fatalf("WriteText: %v", err)
	}
	s := text.String()
	for _, want := range []string{"node: store-1", "role: agent", "[OK", "config: valid", "[WARN", "fix: set statement_timeout = 0"} {
		if !strings.Contains(s, want) {
			t.Errorf("text output %q missing %q", s, want)
		}
	}

	var js bytes.Buffer
	if err := rep.WriteJSON(&js); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	var decoded Report
	if err := json.Unmarshal(js.Bytes(), &decoded); err != nil {
		t.Fatalf("decode JSON %q: %v", js.String(), err)
	}
	if decoded.NodeID != "store-1" || len(decoded.Checks) != 2 || decoded.Checks[1].Status != StatusWarn {
		t.Errorf("decoded report = %+v", decoded)
	}
}

func checkByName(t *testing.T, rep Report, name string) Check {
	t.Helper()
	for _, c := range rep.Checks {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("check %q not found in report %+v", name, rep.Checks)
	return Check{}
}

func TestDoctor_RunAgentAndHub(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	httpDate := now.Format(http.TimeFormat)
	allOK := func() *fakeDB {
		return &fakeDB{
			settings: Settings{
				ServerVersionNum:                  180004,
				WalLevel:                          "replica",
				MaxConnections:                    500,
				TrackFunctions:                    "pl",
				IdleInTransactionSessionTimeoutMS: 60000,
			},
			privileges:   Privileges{CanCreateSchema: true},
			hs:           HSTables{Present: []string{"hs_meta", "hs_node"}},
			migration:    5,
			pgStat:       PGStatStatements{Installed: true, Available: true},
			applyingRole: "hubsync",
		}
	}
	doer := &fakeDoer{fn: func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/readyz" {
			return testResponse(200, httpDate), nil
		}
		return testResponse(200, ""), nil
	}}
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte("tok"), 0o400); err != nil {
		t.Fatal(err)
	}

	agentCfg := config.Default()
	agentCfg.NodeID = "store-017"
	agentCfg.Role = config.RoleAgent
	agentCfg.DatabaseURL = "postgres://u@127.0.0.1/db"
	agentCfg.Agent = config.AgentConfig{
		HubURL: "https://hub.example.com", TokenFile: tokenPath, Token: "tok",
		PollInterval: 5 * time.Second, MaxParallelChannels: 2, MaxAttempts: 10, AdminListen: "127.0.0.1:9091",
	}
	agentRep := Run(context.Background(), agentCfg, Env{
		Clock:           &clock.Fake{T: now},
		DB:              allOK(),
		HTTP:            doer,
		BinaryMigration: 5,
	})
	if got := agentRep.ExitCode(); got != 0 {
		t.Errorf("agent report exit = %d, want 0: %+v", got, agentRep.Checks)
	}
	for _, name := range []string{
		"role", "database", "server_version", "privileges", "schema", "capture",
		"capture_functions", "max_connections", "track_functions", "timeouts",
		"pg_stat_statements", "hub_reachability", "clock_skew", "token_file",
		"token_auth", "disk_free", "console",
	} {
		c := checkByName(t, agentRep, name)
		if c.Status != StatusOK {
			t.Errorf("agent check %s = %+v, want ok", name, c)
		}
	}

	hubCfg := config.Default()
	hubCfg.NodeID = "hub"
	hubCfg.Role = config.RoleHub
	hubCfg.DatabaseURL = "postgres://u@127.0.0.1/db"
	hubCfg.Hub.InsecurePlaintext = true
	hubRep := Run(context.Background(), hubCfg, Env{
		Clock:           &clock.Fake{T: now},
		DB:              allOK(),
		BinaryMigration: 5,
	})
	if got := hubRep.ExitCode(); got != 0 {
		t.Errorf("hub report exit = %d, want 0: %+v", got, hubRep.Checks)
	}
	for _, name := range []string{"hub_reachability", "clock_skew", "token_file", "token_auth"} {
		c := checkByName(t, hubRep, name)
		if c.Status != StatusOK || !strings.Contains(c.Detail, "not applicable") {
			t.Errorf("hub check %s = %+v, want ok not applicable", name, c)
		}
	}
	c := checkByName(t, hubRep, "console")
	if c.Status != StatusOK || !strings.Contains(c.Detail, "enabled") {
		t.Errorf("hub console check = %+v, want enabled info", c)
	}
}

func TestDoctor_RunDatabaseUnavailableStillChecksAgent(t *testing.T) {
	cfg := config.Default()
	cfg.NodeID = "store-017"
	cfg.Role = config.RoleAgent
	cfg.Agent.HubURL = "https://hub.example.com"
	doer := &fakeDoer{fn: func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/readyz" {
			return testResponse(503, ""), nil
		}
		return testResponse(401, ""), nil
	}}
	rep := Run(context.Background(), cfg, Env{
		Clock:           &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)},
		DBErr:           errors.New("connection refused"),
		HTTP:            doer,
		BinaryMigration: 5,
	})
	if rep.ExitCode() != 2 {
		t.Errorf("exit = %d, want 2", rep.ExitCode())
	}
	dbCheck := checkByName(t, rep, "database")
	if dbCheck.Status != StatusFail || !strings.Contains(dbCheck.Detail, "connection refused") {
		t.Errorf("database check = %+v", dbCheck)
	}
	// Later checks still run: hub reachability fails, schema reports not run.
	if c := checkByName(t, rep, "hub_reachability"); c.Status != StatusFail {
		t.Errorf("hub_reachability = %+v, want fail", c)
	}
	if c := checkByName(t, rep, "schema"); c.Status != StatusFail {
		t.Errorf("schema = %+v, want fail when database is unavailable", c)
	}
}

func TestDoctor_BinaryMigrationVersion(t *testing.T) {
	if got := BinaryMigrationVersion(); got != 11 {
		t.Errorf("BinaryMigrationVersion = %d, want 11", got)
	}
}

func TestDoctor_CheckApplyingRole(t *testing.T) {
	t.Run("role recorded", func(t *testing.T) {
		c := CheckApplyingRole("hubsync", nil)
		assertCheck(t, c, StatusOK, "hubsync", "")
	})
	t.Run("old install warns", func(t *testing.T) {
		c := CheckApplyingRole("", nil)
		assertCheck(t, c, StatusWarn, "applying_role", "admin init")
	})
	t.Run("unmigrated database fails clearly", func(t *testing.T) {
		c := CheckApplyingRole("", errHSMetaMissing)
		assertCheck(t, c, StatusFail, "hs_meta table is missing", "admin migrate up")
	})
	t.Run("read error fails", func(t *testing.T) {
		c := CheckApplyingRole("", errors.New("boom"))
		assertCheck(t, c, StatusFail, "boom", "privileges")
	})
}

func TestDoctor_CheckPreparedTransactions(t *testing.T) {
	tests := []struct {
		name       string
		settings   Settings
		err        error
		wantStatus Status
		wantDetail string
	}{
		{
			name:       "disabled and empty",
			settings:   Settings{MaxPreparedTransactions: 0, PreparedXacts: 0},
			wantStatus: StatusOK,
			wantDetail: "max_prepared_transactions=0",
		},
		{
			name:       "max_prepared_transactions enabled warns",
			settings:   Settings{MaxPreparedTransactions: 10, PreparedXacts: 0},
			wantStatus: StatusWarn,
			wantDetail: "max_prepared_transactions=10",
		},
		{
			name:       "prepared xacts present warns",
			settings:   Settings{MaxPreparedTransactions: 10, PreparedXacts: 2},
			wantStatus: StatusWarn,
			wantDetail: "2 prepared transaction",
		},
		{
			name:       "settings error fails",
			err:        errors.New("boom"),
			wantStatus: StatusFail,
			wantDetail: "boom",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckPreparedTransactions(tc.settings, tc.err)
			wantFix := ""
			switch tc.wantStatus {
			case StatusWarn:
				wantFix = "max_prepared_transactions"
			case StatusFail:
				wantFix = "privileges"
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, wantFix)
		})
	}
}
