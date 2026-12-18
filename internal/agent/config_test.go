package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

type configHubRequest struct {
	Method   string
	Path     string
	RawQuery string
	Header   http.Header
}

type configHub struct {
	srv     *httptest.Server
	mu      sync.Mutex
	reqs    []configHubRequest
	respond func(n int, w http.ResponseWriter, r *http.Request)
}

func newConfigHub(t *testing.T, respond func(n int, w http.ResponseWriter, r *http.Request)) *configHub {
	t.Helper()
	h := &configHub{respond: respond}
	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.Body.Close()
		h.mu.Lock()
		h.reqs = append(h.reqs, configHubRequest{
			Method:   r.Method,
			Path:     r.URL.Path,
			RawQuery: r.URL.RawQuery,
			Header:   r.Header.Clone(),
		})
		n := len(h.reqs)
		h.mu.Unlock()
		h.respond(n, w, r)
	}))
	t.Cleanup(h.srv.Close)
	return h
}

func (h *configHub) URL() string { return h.srv.URL }

func (h *configHub) requests() []configHubRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]configHubRequest, len(h.reqs))
	copy(out, h.reqs)
	return out
}

type fakeConfigStore struct {
	mu        sync.Mutex
	old       []tableRow
	applied   []*wire.ConfigResponse
	applyErr  error
	callCount int
}

func (f *fakeConfigStore) applyConfig(ctx context.Context, cfg *wire.ConfigResponse, onPreRemove func(context.Context, []tableRow)) ([]tableRow, error) {
	f.mu.Lock()
	f.callCount++
	old := append([]tableRow(nil), f.old...)
	if f.applyErr != nil {
		err := f.applyErr
		f.mu.Unlock()
		return nil, err
	}
	f.applied = append(f.applied, cfg)
	removed := computeRemoved(old, cfg.Tables)
	f.mu.Unlock()
	if onPreRemove != nil && len(removed) > 0 {
		onPreRemove(ctx, removed)
	}
	return old, nil
}

func (f *fakeConfigStore) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.callCount
}

func (f *fakeConfigStore) appliedConfigs() []*wire.ConfigResponse {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*wire.ConfigResponse, len(f.applied))
	copy(out, f.applied)
	return out
}

type fakeCapture struct {
	mu          sync.Mutex
	installs    []string
	removes     []string
	installErrs map[string]error
	removeErrs  map[string]error
}

func (f *fakeCapture) Install(_ context.Context, table string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.installs = append(f.installs, table)
	if err := f.installErrs[table]; err != nil {
		return err
	}
	return nil
}

func (f *fakeCapture) Remove(_ context.Context, table string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removes = append(f.removes, table)
	if err := f.removeErrs[table]; err != nil {
		return err
	}
	return nil
}

func (f *fakeCapture) calls() (installs, removes []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.installs...), append([]string(nil), f.removes...)
}

func newConfigTestAgent(t *testing.T, hubURL string, store configStore, cap captureReconciler) *Agent {
	t.Helper()
	opts := testOptions(hubURL)
	if cap != nil {
		opts.Capture = cap
	}
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if store != nil {
		a.config.store = store
	}
	return a
}

func writeConfigOK(t *testing.T, w http.ResponseWriter, cfg *wire.ConfigResponse) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if err := wire.EncodeConfig(w, cfg); err != nil {
		t.Errorf("EncodeConfig: %v", err)
	}
}

func gaugeValue(t *testing.T, reg *prometheus.Registry, metricName, table string) (float64, bool) {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != metricName {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "table" && lp.GetValue() == table {
					if m.Gauge == nil {
						t.Fatalf("metric %s is not a gauge", metricName)
					}
					return m.Gauge.GetValue(), true
				}
			}
		}
	}
	return 0, false
}

func TestAgentConfig_304DoesNothing(t *testing.T) {
	hub := newConfigHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotModified)
	})
	store := &fakeConfigStore{}
	cap := &fakeCapture{}
	a := newConfigTestAgent(t, hub.URL(), store, cap)
	a.meta = &fakeMeta{rows: &fakeRows{rows: [][2]string{{"config_version", "4"}}}}

	if err := a.SyncConfig(context.Background()); err != nil {
		t.Fatalf("SyncConfig: %v", err)
	}
	if store.calls() != 0 {
		t.Errorf("store calls = %d, want 0", store.calls())
	}
	installs, removes := cap.calls()
	if len(installs) != 0 || len(removes) != 0 {
		t.Errorf("capture calls = install=%v remove=%v, want none", installs, removes)
	}
	reqs := hub.requests()
	if len(reqs) != 1 {
		t.Fatalf("requests = %d, want 1", len(reqs))
	}
	req := reqs[0]
	if req.Method != http.MethodGet || req.Path != "/v1/config" {
		t.Errorf("request = %s %s, want GET /v1/config", req.Method, req.Path)
	}
	if req.RawQuery != "since=4" {
		t.Errorf("query = %q, want since=4", req.RawQuery)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer "+testToken {
		t.Errorf("Authorization = %q", got)
	}
	if got := req.Header.Get("X-Node-Id"); got != "store1" {
		t.Errorf("X-Node-Id = %q", got)
	}
}

func TestAgentConfig_ReconcilesChangedTables(t *testing.T) {
	oldRow := func(table, mode string) tableRow {
		return tableRow{Table: table, Channel: "trading", CaptureMode: mode, PKCols: []string{"id"}}
	}
	tbl := func(table, mode string) wire.TableConfig {
		return wire.TableConfig{Table: table, Channel: "trading", CaptureMode: mode, PKCols: []string{"id"}}
	}
	tests := []struct {
		name        string
		old         []tableRow
		tables      []wire.TableConfig
		routeLWW    bool
		wantInstall []string
		wantRemove  []string
	}{
		{
			name:        "new table",
			tables:      []wire.TableConfig{tbl("public.a", "row")},
			wantInstall: []string{"public.a"},
		},
		{
			name:        "capture mode changed",
			old:         []tableRow{oldRow("public.a", "row")},
			tables:      []wire.TableConfig{tbl("public.a", "statement")},
			wantInstall: []string{"public.a"},
		},
		{
			name:     "unchanged",
			old:      []tableRow{oldRow("public.a", "row")},
			tables:   []wire.TableConfig{tbl("public.a", "row")},
			routeLWW: false,
		},
		{
			name:        "lww route turned on",
			old:         []tableRow{oldRow("public.a", "row")},
			tables:      []wire.TableConfig{tbl("public.a", "row")},
			routeLWW:    true,
			wantInstall: []string{"public.a"},
		},
		{
			name: "lww route turned off",
			old: []tableRow{{
				Table: "public.a", Channel: "trading", CaptureMode: "row", PKCols: []string{"id"}, LWW: true,
			}},
			tables:      []wire.TableConfig{tbl("public.a", "row")},
			routeLWW:    false,
			wantInstall: []string{"public.a"},
		},
		{
			name:       "removed",
			old:        []tableRow{oldRow("public.a", "row"), oldRow("public.b", "row")},
			tables:     []wire.TableConfig{tbl("public.a", "row")},
			wantRemove: []string{"public.b"},
		},
		{
			name:        "mixed",
			old:         []tableRow{oldRow("public.a", "row"), oldRow("public.b", "row")},
			tables:      []wire.TableConfig{tbl("public.a", "row"), tbl("public.c", "row")},
			wantInstall: []string{"public.c"},
			wantRemove:  []string{"public.b"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &wire.ConfigResponse{
				ConfigVersion: 7,
				Channels: []wire.ChannelConfig{{
					Channel: "trading", Priority: 20, MaxRows: 20000, MaxBytes: 33554432, ReservedWorkers: 8, Enabled: true,
				}},
				Tables: tt.tables,
				Routes: []wire.RouteConfig{{
					Table: "public.a", FromGroup: "store", ToGroup: "hub", Filter: "", LWW: tt.routeLWW, Enabled: true,
				}},
			}
			hub := newConfigHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
				writeConfigOK(t, w, cfg)
			})
			store := &fakeConfigStore{old: tt.old}
			cap := &fakeCapture{}
			a := newConfigTestAgent(t, hub.URL(), store, cap)

			if err := a.SyncConfig(context.Background()); err != nil {
				t.Fatalf("SyncConfig: %v", err)
			}
			applied := store.appliedConfigs()
			if len(applied) != 1 {
				t.Fatalf("applied configs = %d, want 1", len(applied))
			}
			if !reflect.DeepEqual(applied[0], cfg) {
				t.Errorf("applied config mismatch\ngot  %+v\nwant %+v", applied[0], cfg)
			}
			installs, removes := cap.calls()
			if !reflect.DeepEqual(installs, tt.wantInstall) {
				t.Errorf("installs = %v, want %v", installs, tt.wantInstall)
			}
			if !reflect.DeepEqual(removes, tt.wantRemove) {
				t.Errorf("removes = %v, want %v", removes, tt.wantRemove)
			}
		})
	}
}

func TestAgentConfig_FailingInstallKeepsConfigAndSetsGauge(t *testing.T) {
	cfg := &wire.ConfigResponse{
		ConfigVersion: 8,
		Channels:      []wire.ChannelConfig{},
		Tables: []wire.TableConfig{
			{Table: "public.a", Channel: "trading", CaptureMode: "row", PKCols: []string{"id"}},
			{Table: "public.b", Channel: "trading", CaptureMode: "row", PKCols: []string{"id"}},
		},
		Routes: []wire.RouteConfig{},
	}
	hub := newConfigHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		writeConfigOK(t, w, cfg)
	})
	store := &fakeConfigStore{}
	cap := &fakeCapture{installErrs: map[string]error{"public.a": errors.New("table does not exist")}}
	var logBuf strings.Builder
	opts := testOptions(hub.URL())
	opts.Capture = cap
	opts.Logger = slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	reg := prometheus.NewRegistry()
	opts.Registry = reg
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.config.store = store

	if err := a.SyncConfig(context.Background()); err != nil {
		t.Fatalf("SyncConfig: %v", err)
	}
	if len(store.appliedConfigs()) != 1 {
		t.Fatalf("config was rolled back despite install failure")
	}
	installs, _ := cap.calls()
	if !reflect.DeepEqual(installs, []string{"public.a", "public.b"}) {
		t.Errorf("installs = %v, want [public.a public.b]", installs)
	}
	if v, ok := gaugeValue(t, reg, "hubsync_capture_drift", "public.a"); !ok || v != 1 {
		t.Errorf("gauge public.a = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := gaugeValue(t, reg, "hubsync_capture_drift", "public.b"); !ok || v != 0 {
		t.Errorf("gauge public.b = (%v, %v), want (0, true)", v, ok)
	}
	logs := logBuf.String()
	if !strings.Contains(logs, `"level":"ERROR"`) || !strings.Contains(logs, `"table":"public.a"`) {
		t.Errorf("install failure not logged at Error with table: %s", logs)
	}
}

func TestAgentConfig_RetriesDriftedTablesOnNextSync(t *testing.T) {
	cfg := &wire.ConfigResponse{
		ConfigVersion: 8,
		Channels:      []wire.ChannelConfig{},
		Tables: []wire.TableConfig{
			{Table: "public.a", Channel: "trading", CaptureMode: "row", PKCols: []string{"id"}},
			{Table: "public.b", Channel: "trading", CaptureMode: "row", PKCols: []string{"id"}},
		},
		Routes: []wire.RouteConfig{},
	}
	hub := newConfigHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		writeConfigOK(t, w, cfg)
	})
	store := &fakeConfigStore{old: []tableRow{
		{Table: "public.a", Channel: "trading", CaptureMode: "row", PKCols: []string{"id"}},
		{Table: "public.b", Channel: "trading", CaptureMode: "row", PKCols: []string{"id"}},
	}}
	cap := &fakeCapture{installErrs: map[string]error{"public.a": errors.New("table does not exist")}}
	a := newConfigTestAgent(t, hub.URL(), store, cap)

	// First sync sees unchanged rows, so nothing is installed and no drift exists.
	if err := a.SyncConfig(context.Background()); err != nil {
		t.Fatalf("first SyncConfig: %v", err)
	}
	installs, _ := cap.calls()
	if len(installs) != 0 {
		t.Fatalf("installs on unchanged config = %v, want none", installs)
	}
	// Force a failure on a changed row, then retry with nothing changed.
	cfg.Tables[0].CaptureMode = "statement"
	cap.installErrs = map[string]error{"public.a": errors.New("table does not exist")}
	if err := a.SyncConfig(context.Background()); err != nil {
		t.Fatalf("second SyncConfig: %v", err)
	}
	cap.installErrs = nil
	if err := a.SyncConfig(context.Background()); err != nil {
		t.Fatalf("third SyncConfig: %v", err)
	}
	installs, _ = cap.calls()
	if !reflect.DeepEqual(installs, []string{"public.a", "public.a", "public.b"}) {
		t.Errorf("installs = %v, want [public.a public.a public.b]", installs)
	}
	if v, ok := gaugeValue(t, a.registry, "hubsync_capture_drift", "public.a"); !ok || v != 0 {
		t.Errorf("gauge public.a after retry = (%v, %v), want (0, true)", v, ok)
	}
}

func TestAgentConfig_CutBodyNoPartialConfig(t *testing.T) {
	hub := newConfigHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"config_version":1,"channels":[]`)
	})
	store := &fakeConfigStore{}
	cap := &fakeCapture{}
	a := newConfigTestAgent(t, hub.URL(), store, cap)

	err := a.SyncConfig(context.Background())
	if err == nil {
		t.Fatal("SyncConfig succeeded on a cut body")
	}
	if !errors.Is(err, wire.ErrBadBatch) {
		t.Errorf("error %v does not match ErrBadBatch", err)
	}
	if store.calls() != 0 {
		t.Errorf("store calls = %d, want 0", store.calls())
	}
	installs, removes := cap.calls()
	if len(installs) != 0 || len(removes) != 0 {
		t.Errorf("capture called for failed decode: install=%v remove=%v", installs, removes)
	}
}

func TestAgentConfig_StrictDecodeFailureLeavesConfigUnchanged(t *testing.T) {
	hub := newConfigHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"config_version":1,"channels":[],"tables":[],"routes":[],"unknown":true}`)
	})
	store := &fakeConfigStore{}
	cap := &fakeCapture{}
	a := newConfigTestAgent(t, hub.URL(), store, cap)

	err := a.SyncConfig(context.Background())
	if err == nil {
		t.Fatal("SyncConfig succeeded on unknown field")
	}
	if !errors.Is(err, wire.ErrBadBatch) {
		t.Errorf("error %v does not match ErrBadBatch", err)
	}
	if store.calls() != 0 {
		t.Errorf("store calls = %d, want 0", store.calls())
	}
	installs, removes := cap.calls()
	if len(installs) != 0 || len(removes) != 0 {
		t.Errorf("capture called after decode failure: install=%v remove=%v", installs, removes)
	}
}

func TestAgentConfig_ApplyErrorReturnsError(t *testing.T) {
	hub := newConfigHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		writeConfigOK(t, w, &wire.ConfigResponse{ConfigVersion: 2})
	})
	store := &fakeConfigStore{applyErr: errors.New("tx rollback")}
	cap := &fakeCapture{}
	a := newConfigTestAgent(t, hub.URL(), store, cap)

	err := a.SyncConfig(context.Background())
	if err == nil {
		t.Fatal("SyncConfig succeeded despite store error")
	}
	if !strings.Contains(err.Error(), "tx rollback") {
		t.Errorf("error = %v, want tx rollback cause", err)
	}
	installs, removes := cap.calls()
	if len(installs) != 0 || len(removes) != 0 {
		t.Errorf("capture called after apply error: install=%v remove=%v", installs, removes)
	}
}

func TestAgentConfig_Non200ReturnsError(t *testing.T) {
	hub := newConfigHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
	})
	store := &fakeConfigStore{}
	cap := &fakeCapture{}
	a := newConfigTestAgent(t, hub.URL(), store, cap)

	err := a.SyncConfig(context.Background())
	if err == nil {
		t.Fatal("SyncConfig succeeded on 503")
	}
	if !errors.Is(err, wire.ErrUnavailable) {
		t.Errorf("error %v does not match ErrUnavailable", err)
	}
	if store.calls() != 0 {
		t.Errorf("store calls = %d, want 0", store.calls())
	}
}

func TestAgentConfig_RunHookSyncsBeforeWorkers(t *testing.T) {
	tests := []struct {
		name        string
		directives  []string
		version     int64
		wantConfig  bool
		wantVersion string
	}{
		{"directive", []string{"config_changed"}, 0, true, "since=0"},
		{"version higher", []string{}, 3, true, "since=0"},
		{"equal no directive", []string{}, 0, false, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hub := newConfigHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/hello":
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(wire.HelloResponse{
						ServerTime:    time.Date(2026, 12, 16, 1, 2, 3, 0, time.UTC),
						ConfigVersion: tt.version,
						NodeStatus:    "active",
						RetryAfterS:   map[string]int{},
						Directives:    tt.directives,
					})
				case "/v1/config":
					w.WriteHeader(http.StatusNotModified)
				default:
					http.NotFound(w, r)
				}
			})
			store := &fakeConfigStore{}
			cap := &fakeCapture{}
			opts := testOptions(hub.URL())
			opts.Capture = cap
			sl := &recordSleeper{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			sl.onSleep = cancelAfter(cancel, 1)
			opts.Sleeper = sl
			opts.Clock = &clock.Fake{T: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)}
			a, err := New(opts)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			a.config.store = store
			if err := a.Run(ctx); err != nil {
				t.Fatalf("Run: %v", err)
			}
			reqs := hub.requests()
			var paths []string
			var configQuery string
			for _, req := range reqs {
				paths = append(paths, req.Path)
				if req.Path == "/v1/config" {
					configQuery = req.RawQuery
				}
			}
			if tt.wantConfig {
				if !reflect.DeepEqual(paths, []string{"/v1/hello", "/v1/config"}) {
					t.Errorf("request paths = %v, want [/v1/hello /v1/config]", paths)
				}
				if configQuery != tt.wantVersion {
					t.Errorf("config query = %q, want %q", configQuery, tt.wantVersion)
				}
			} else if !reflect.DeepEqual(paths, []string{"/v1/hello"}) {
				t.Errorf("request paths = %v, want [/v1/hello]", paths)
			}
		})
	}
}
