package main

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
	"hubsync/internal/doctor"
)

type fakeDoctorDB struct {
	settings      doctor.Settings
	settingsErr   error
	privileges    doctor.Privileges
	privilegesErr error
	hs            doctor.HSTables
	hsErr         error
	migration     int64
	migrationErr  error
	drifts        []admin.Drift
	captureErr    error
	pgStat        doctor.PGStatStatements
	pgStatErr     error
	applyingRole  string
	applyingErr   error
	pingErr       error
}

func (f *fakeDoctorDB) Ping(context.Context) error { return f.pingErr }

func (f *fakeDoctorDB) Settings(context.Context) (doctor.Settings, error) {
	return f.settings, f.settingsErr
}

func (f *fakeDoctorDB) Privileges(context.Context) (doctor.Privileges, error) {
	return f.privileges, f.privilegesErr
}

func (f *fakeDoctorDB) HSTables(context.Context) (doctor.HSTables, error) {
	return f.hs, f.hsErr
}

func (f *fakeDoctorDB) MigrationVersion(context.Context) (int64, error) {
	return f.migration, f.migrationErr
}

func (f *fakeDoctorDB) Capture(context.Context) ([]admin.Drift, error) {
	return f.drifts, f.captureErr
}

func (f *fakeDoctorDB) PGStatStatements(context.Context) (doctor.PGStatStatements, error) {
	return f.pgStat, f.pgStatErr
}

func (f *fakeDoctorDB) ApplyingRole(context.Context) (string, error) {
	return f.applyingRole, f.applyingErr
}

type fakeDoctorHTTP struct {
	fn func(*http.Request) (*http.Response, error)
}

func (f fakeDoctorHTTP) Do(req *http.Request) (*http.Response, error) { return f.fn(req) }

func doctorTestResponse(status int, date string) *http.Response {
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

func healthyDoctorDB() *fakeDoctorDB {
	return &fakeDoctorDB{
		settings: doctor.Settings{
			ServerVersionNum:                  180004,
			WalLevel:                          "replica",
			MaxConnections:                    500,
			TrackFunctions:                    "pl",
			IdleInTransactionSessionTimeoutMS: 60000,
		},
		privileges:   doctor.Privileges{CanCreateSchema: true},
		hs:           doctor.HSTables{Present: []string{"hs_meta", "hs_node"}},
		migration:    doctor.BinaryMigrationVersion(),
		pgStat:       doctor.PGStatStatements{Installed: true, Available: true},
		applyingRole: "postgres",
	}
}

const doctorHubYAML = `node_id: hub
role: hub
database_url: postgres://hubsync@127.0.0.1:5432/pos?sslmode=disable
hub:
  insecure_plaintext: true
`

func writeDoctorConfig(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestDoctorCmd_FlagsAndRegistration(t *testing.T) {
	root := newRootCmd()
	sub, _, err := root.Find([]string{"doctor"})
	if err != nil {
		t.Fatalf("find doctor on root: %v", err)
	}
	if sub.Name() != "doctor" {
		t.Errorf("subcommand name = %q, want doctor", sub.Name())
	}
	cmd := newDoctorCmd()
	if cmd.Use != "doctor" {
		t.Errorf("Use = %q, want doctor", cmd.Use)
	}
	f := cmd.Flags().Lookup("json")
	if f == nil {
		t.Fatal("flag --json is not defined")
	}
	if f.DefValue != "false" {
		t.Errorf("--json default = %q, want false", f.DefValue)
	}
	if err := cmd.ParseFlags([]string{"--json"}); err != nil {
		t.Fatalf("ParseFlags --json: %v", err)
	}
	if got, err := cmd.Flags().GetBool("json"); err != nil || !got {
		t.Errorf("--json = %v, %v; want true", got, err)
	}
}

func TestDoctorRun_ConfigFailureExits2(t *testing.T) {
	var out bytes.Buffer
	ctx := context.Background()
	code, err := runDoctor(ctx, filepath.Join(t.TempDir(), "missing.yaml"), []string{}, true, &out, doctorDeps{
		clock: clock.Real{},
		openDB: func(context.Context, string) (doctor.DB, func(), error) {
			t.Error("openDB must not be called when config failed")
			return nil, nil, nil
		},
	})
	if err != nil {
		t.Fatalf("runDoctor: %v", err)
	}
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	var rep doctor.Report
	if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
		t.Fatalf("decode JSON %q: %v", out.String(), err)
	}
	if len(rep.Checks) != 1 || rep.Checks[0].Name != "config" || rep.Checks[0].Status != doctor.StatusFail {
		t.Errorf("report = %+v, want single failed config check", rep)
	}
}

func TestDoctorRun_HubAllOK(t *testing.T) {
	path := writeDoctorConfig(t, doctorHubYAML)
	var out bytes.Buffer
	closed := false
	ctx := context.Background()
	code, err := runDoctor(ctx, path, []string{}, false, &out, doctorDeps{
		clock: clock.Real{},
		openDB: func(context.Context, string) (doctor.DB, func(), error) {
			return healthyDoctorDB(), func() { closed = true }, nil
		},
		statFS: func(string) (doctor.DiskInfo, error) {
			return doctor.DiskInfo{Total: 100 << 30, Free: 50 << 30}, nil
		},
	})
	if err != nil {
		t.Fatalf("runDoctor: %v", err)
	}
	if code != 0 {
		t.Errorf("exit code = %d, want 0; output:\n%s", code, out.String())
	}
	if !closed {
		t.Error("database close function was not called")
	}
	for _, want := range []string{"[OK", "config:", "database:", "schema:", "capture:", "console:"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output missing %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "[FAIL") || strings.Contains(out.String(), "[WARN") {
		t.Errorf("healthy output has warnings or failures:\n%s", out.String())
	}
}

func TestDoctorRun_JSONOutput(t *testing.T) {
	path := writeDoctorConfig(t, doctorHubYAML)
	var out bytes.Buffer
	code, err := runDoctor(context.Background(), path, []string{}, true, &out, doctorDeps{
		clock: clock.Real{},
		openDB: func(context.Context, string) (doctor.DB, func(), error) {
			return healthyDoctorDB(), nil, nil
		},
		statFS: func(string) (doctor.DiskInfo, error) {
			return doctor.DiskInfo{Total: 100 << 30, Free: 50 << 30}, nil
		},
	})
	if err != nil {
		t.Fatalf("runDoctor: %v", err)
	}
	if code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
	var rep doctor.Report
	if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
		t.Fatalf("decode JSON %q: %v", out.String(), err)
	}
	if rep.Role != "hub" || rep.NodeID != "hub" || len(rep.Checks) < 10 {
		t.Errorf("report = %+v", rep)
	}
}

func TestDoctorRun_StatusesMapToExitCodes(t *testing.T) {
	tests := []struct {
		name     string
		db       func() *fakeDoctorDB
		wantCode int
		wantText string
	}{
		{
			name: "warning only exits 1",
			db: func() *fakeDoctorDB {
				d := healthyDoctorDB()
				d.settings.IdleInTransactionSessionTimeoutMS = 5000
				return d
			},
			wantCode: 1,
			wantText: "[WARN",
		},
		{
			name: "failure exits 2",
			db: func() *fakeDoctorDB {
				d := healthyDoctorDB()
				d.settings.MaxConnections = 5
				return d
			},
			wantCode: 2,
			wantText: "[FAIL",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := writeDoctorConfig(t, doctorHubYAML)
			var out bytes.Buffer
			code, err := runDoctor(context.Background(), path, []string{}, false, &out, doctorDeps{
				clock: clock.Real{},
				openDB: func(context.Context, string) (doctor.DB, func(), error) {
					return tc.db(), nil, nil
				},
				statFS: func(string) (doctor.DiskInfo, error) {
					return doctor.DiskInfo{Total: 100 << 30, Free: 50 << 30}, nil
				},
			})
			if err != nil {
				t.Fatalf("runDoctor: %v", err)
			}
			if code != tc.wantCode {
				t.Errorf("exit code = %d, want %d; output:\n%s", code, tc.wantCode, out.String())
			}
			if !strings.Contains(out.String(), tc.wantText) {
				t.Errorf("output missing %q:\n%s", tc.wantText, out.String())
			}
		})
	}
}

func TestDoctorRun_DatabaseOpenErrorScrubsDSN(t *testing.T) {
	const secret = "s3cr3t-password"
	dsn := "postgres://hubsync:" + secret + "@db.internal:5432/pos?sslmode=require"
	yamlDoc := `node_id: hub
role: hub
database_url: ` + dsn + `
hub:
  insecure_plaintext: true
`
	path := writeDoctorConfig(t, yamlDoc)
	var out bytes.Buffer
	code, err := runDoctor(context.Background(), path, []string{}, false, &out, doctorDeps{
		clock: clock.Real{},
		openDB: func(context.Context, string) (doctor.DB, func(), error) {
			return nil, nil, errors.New("parse " + dsn + " failed for password " + secret)
		},
		statFS: func(string) (doctor.DiskInfo, error) {
			return doctor.DiskInfo{Total: 100 << 30, Free: 50 << 30}, nil
		},
	})
	if err != nil {
		t.Fatalf("runDoctor: %v", err)
	}
	if code != 2 {
		t.Errorf("exit code = %d, want 2", code)
	}
	for _, forbidden := range []string{dsn, secret, "db.internal"} {
		if strings.Contains(out.String(), forbidden) {
			t.Errorf("output leaked %q:\n%s", forbidden, out.String())
		}
	}
	if !strings.Contains(out.String(), "[FAIL") {
		t.Errorf("output missing failure:\n%s", out.String())
	}
}

func TestDoctorRun_AgentAgainstFakeHub(t *testing.T) {
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte("agent-token"), 0o400); err != nil {
		t.Fatal(err)
	}
	yamlDoc := `node_id: store-017
role: agent
database_url: postgres://hubsync@127.0.0.1:5432/pos?sslmode=disable
agent:
  hub_url: https://hub.example.com
  token_file: ` + tokenPath + `
  poll_interval: 5s
  max_parallel_channels: 2
  max_attempts: 10
`
	path := writeDoctorConfig(t, yamlDoc)
	date := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC).Format(http.TimeFormat)
	var out bytes.Buffer
	code, err := runDoctor(context.Background(), path, []string{}, false, &out, doctorDeps{
		clock: &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)},
		openDB: func(context.Context, string) (doctor.DB, func(), error) {
			return healthyDoctorDB(), nil, nil
		},
		newHTTP: func(string, string, string) (doctor.HTTPDoer, func(), error) {
			return fakeDoctorHTTP{fn: func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == "/readyz" {
					return doctorTestResponse(200, date), nil
				}
				if req.URL.Path == "/v1/config" {
					if req.Header.Get("Authorization") != "Bearer agent-token" {
						return doctorTestResponse(401, ""), nil
					}
					return doctorTestResponse(200, ""), nil
				}
				return doctorTestResponse(404, ""), nil
			}}, nil, nil
		},
		statFS: func(string) (doctor.DiskInfo, error) {
			return doctor.DiskInfo{Total: 100 << 30, Free: 50 << 30}, nil
		},
	})
	if err != nil {
		t.Fatalf("runDoctor: %v", err)
	}
	if code != 0 {
		t.Errorf("exit code = %d, want 0; output:\n%s", code, out.String())
	}
	for _, want := range []string{"hub_reachability:", "clock_skew:", "token_file:", "token_auth:"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output missing %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "agent-token") {
		t.Errorf("output leaked token:\n%s", out.String())
	}
}

func TestDoctorRun_PassesAgentClientCertToHTTP(t *testing.T) {
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte("agent-token"), 0o400); err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(dir, "client.crt")
	keyPath := filepath.Join(dir, "client.key")
	for path, mode := range map[string]os.FileMode{certPath: 0o644, keyPath: 0o600} {
		if err := os.WriteFile(path, []byte("test file"), mode); err != nil {
			t.Fatal(err)
		}
	}
	yamlDoc := `node_id: store-017
role: agent
database_url: postgres://hubsync@127.0.0.1:5432/pos?sslmode=disable
agent:
  hub_url: https://hub.example.com
  token_file: ` + tokenPath + `
  tls_client_cert_file: ` + certPath + `
  tls_client_key_file: ` + keyPath + `
  poll_interval: 5s
  max_parallel_channels: 2
  max_attempts: 10
`
	path := writeDoctorConfig(t, yamlDoc)
	date := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC).Format(http.TimeFormat)
	var gotCA, gotCert, gotKey string
	var out bytes.Buffer
	code, err := runDoctor(context.Background(), path, []string{}, false, &out, doctorDeps{
		clock: &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)},
		openDB: func(context.Context, string) (doctor.DB, func(), error) {
			return healthyDoctorDB(), nil, nil
		},
		newHTTP: func(caFile, certFile, keyFile string) (doctor.HTTPDoer, func(), error) {
			gotCA, gotCert, gotKey = caFile, certFile, keyFile
			return fakeDoctorHTTP{fn: func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == "/readyz" {
					return doctorTestResponse(200, date), nil
				}
				if req.URL.Path == "/v1/config" {
					return doctorTestResponse(200, ""), nil
				}
				return doctorTestResponse(404, ""), nil
			}}, nil, nil
		},
		statFS: func(string) (doctor.DiskInfo, error) {
			return doctor.DiskInfo{Total: 100 << 30, Free: 50 << 30}, nil
		},
	})
	if err != nil {
		t.Fatalf("runDoctor: %v", err)
	}
	if code != 0 {
		t.Errorf("exit code = %d, want 0; output:\n%s", code, out.String())
	}
	if gotCA != "" || gotCert != certPath || gotKey != keyPath {
		t.Errorf("newHTTP args = (%q, %q, %q), want (%q, %q, %q)", gotCA, gotCert, gotKey, "", certPath, keyPath)
	}
	if strings.Contains(out.String(), "agent-token") {
		t.Errorf("output leaked token:\n%s", out.String())
	}
}

func TestDoctorRun_HTTPClientBuildError(t *testing.T) {
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte("tok"), 0o400); err != nil {
		t.Fatal(err)
	}
	yamlDoc := `node_id: store-017
role: agent
database_url: postgres://hubsync@127.0.0.1:5432/pos?sslmode=disable
agent:
  hub_url: https://hub.example.com
  token_file: ` + tokenPath + `
  poll_interval: 5s
  max_parallel_channels: 2
  max_attempts: 10
`
	path := writeDoctorConfig(t, yamlDoc)
	var out bytes.Buffer
	code, err := runDoctor(context.Background(), path, []string{}, false, &out, doctorDeps{
		clock:  clock.Real{},
		openDB: func(context.Context, string) (doctor.DB, func(), error) { return healthyDoctorDB(), nil, nil },
		newHTTP: func(string, string, string) (doctor.HTTPDoer, func(), error) {
			return nil, nil, errors.New("bad CA file")
		},
		statFS: func(string) (doctor.DiskInfo, error) {
			return doctor.DiskInfo{Total: 100 << 30, Free: 50 << 30}, nil
		},
	})
	if err != nil {
		t.Fatalf("runDoctor: %v", err)
	}
	if code != 2 {
		t.Fatalf("exit code = %d, want 2; output:\n%s", code, out.String())
	}
	if !strings.Contains(out.String(), "bad CA file") {
		t.Errorf("output missing CA error:\n%s", out.String())
	}
}
