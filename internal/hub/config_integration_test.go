//go:build integration

package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/hub"
	"hubsync/internal/syncconf"
	"hubsync/internal/wire"
)

func doConfig(t *testing.T, h http.Handler, nodeID, token, query string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/v1/config"+query, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", nodeID)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func applyDeploySync(t *testing.T, env *testEnv) (syncconf.Desired, int64) {
	t.Helper()
	raw, err := os.ReadFile("../../deploy/sync.yaml")
	if err != nil {
		t.Fatalf("read deploy/sync.yaml: %v", err)
	}
	f, err := syncconf.Parse(raw)
	if err != nil {
		t.Fatalf("parse deploy/sync.yaml: %v", err)
	}
	schema, err := os.ReadFile("../../deploy/seed/schema_hub.sql")
	if err != nil {
		t.Fatalf("read deploy/seed/schema_hub.sql: %v", err)
	}
	if _, err := env.pool.Exec(context.Background(), string(schema)); err != nil {
		t.Fatalf("apply deploy/seed/schema_hub.sql: %v", err)
	}
	res, err := admin.Apply(context.Background(), env.pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("admin.Apply: %v", err)
	}
	return f.Normalize(), res.ConfigVersion
}

// wantConfigFromDesired builds the expected /v1/config answer. pk maps a table
// to the primary key columns that admin apply fills from the hub catalog.
func wantConfigFromDesired(d syncconf.Desired, version int64, pk map[string][]string) *wire.ConfigResponse {
	channels := make([]wire.ChannelConfig, 0, len(d.Channels))
	for _, c := range d.Channels {
		channels = append(channels, wire.ChannelConfig{
			Channel:         c.Channel,
			Priority:        c.Priority,
			MaxRows:         c.MaxRows,
			MaxBytes:        c.MaxBytes,
			ReservedWorkers: c.ReservedWorkers,
			Enabled:         c.Enabled,
		})
	}
	tables := make([]wire.TableConfig, 0, len(d.Tables))
	for _, t := range d.Tables {
		tables = append(tables, wire.TableConfig{
			Table:       t.Table,
			Channel:     t.Channel,
			CaptureMode: t.Capture,
			PKCols:      pk[t.Table],
		})
	}
	routes := make([]wire.RouteConfig, 0, len(d.Routes))
	for _, r := range d.Routes {
		routes = append(routes, wire.RouteConfig{
			Table:     r.Table,
			FromGroup: r.FromGroup,
			ToGroup:   r.ToGroup,
			Filter:    r.Filter,
			LWW:       r.LWW,
			Enabled:   r.Enabled,
		})
	}
	return &wire.ConfigResponse{
		ConfigVersion: version,
		Channels:      channels,
		Tables:        tables,
		Routes:        routes,
	}
}

func TestHubConfig_ReturnsAppliedSyncConfig(t *testing.T) {
	env := newTestEnv(t)
	const token = "config-token"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))

	desired, version := applyDeploySync(t, env)
	if version != 1 {
		t.Fatalf("config version = %d, want 1", version)
	}

	rec := doConfig(t, env.srv.Handler(), "store1", token, "?since=0")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	got, err := wire.DecodeConfig(bytes.NewReader(rec.Body.Bytes()))
	if err != nil {
		t.Fatalf("DecodeConfig: %v", err)
	}
	// pk_cols come from the catalog of the seeded hub schema (admin apply fills
	// them, see M2-pkcols): read them back instead of hard-coding them.
	pk := map[string][]string{}
	rows, err := env.pool.Query(context.Background(),
		`SELECT table_name, pk_cols FROM hs_table`)
	if err != nil {
		t.Fatalf("read hs_table pk_cols: %v", err)
	}
	for rows.Next() {
		var name string
		var cols []string
		if err := rows.Scan(&name, &cols); err != nil {
			t.Fatalf("scan hs_table pk_cols: %v", err)
		}
		pk[name] = cols
	}
	rows.Close()
	for name, cols := range pk {
		if len(cols) == 0 {
			t.Fatalf("hs_table.pk_cols for %s is empty after admin apply", name)
		}
	}
	want := wantConfigFromDesired(desired, version, pk)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("config mismatch\ngot  %+v\nwant %+v", got, want)
	}
}

func TestHubConfig_SinceCurrentReturns304(t *testing.T) {
	env := newTestEnv(t)
	const token = "config-token-304"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))
	_, version := applyDeploySync(t, env)

	rec := doConfig(t, env.srv.Handler(), "store1", token, "?since="+strconv.FormatInt(version, 10))
	if rec.Code != http.StatusNotModified {
		t.Fatalf("status = %d, want 304: %s", rec.Code, rec.Body.String())
	}
	if rec.Body.Len() != 0 {
		t.Errorf("304 body = %q, want empty", rec.Body.String())
	}

	rec = doConfig(t, env.srv.Handler(), "store1", token, "?since=0")
	if rec.Code != http.StatusOK {
		t.Fatalf("status with old since = %d, want 200", rec.Code)
	}
}

func TestHubConfig_InvalidSince(t *testing.T) {
	env := newTestEnv(t)
	const token = "config-token-bad"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))

	for _, q := range []string{"?since=abc", "?since=-1", "?since=1.5"} {
		t.Run(q, func(t *testing.T) {
			rec := doConfig(t, env.srv.Handler(), "store1", token, q)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body.String())
			}
			var envl wire.Envelope
			if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
				t.Fatalf("decode envelope: %v", err)
			}
			if envl.Error.Code != "bad_batch" {
				t.Errorf("code = %q, want bad_batch", envl.Error.Code)
			}
		})
	}
}

func TestHubConfig_MissingConfigVersionIsZero(t *testing.T) {
	env := newTestEnv(t)
	const token = "config-token-empty"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))

	// hs_meta has no config_version and no config rows: since=0 matches 0.
	rec := doConfig(t, env.srv.Handler(), "store1", token, "")
	if rec.Code != http.StatusNotModified {
		t.Fatalf("status = %d, want 304: %s", rec.Code, rec.Body.String())
	}

	rec = doConfig(t, env.srv.Handler(), "store1", token, "?since=5")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	got, err := wire.DecodeConfig(bytes.NewReader(rec.Body.Bytes()))
	if err != nil {
		t.Fatalf("DecodeConfig: %v", err)
	}
	if got.ConfigVersion != 0 {
		t.Errorf("config_version = %d, want 0", got.ConfigVersion)
	}
	if len(got.Channels) != 0 || len(got.Tables) != 0 || len(got.Routes) != 0 {
		t.Errorf("expected empty config, got %+v", got)
	}
}

func TestHubHello_ConfigChangedDirective(t *testing.T) {
	env := newTestEnv(t)
	const token = "hello-config-token"
	insertNode(t, env.pool, "store1", "store", "active", hub.HashToken(token))
	if _, err := env.pool.Exec(context.Background(),
		`INSERT INTO hs_meta (key, value) VALUES ('config_version', '3')`); err != nil {
		t.Fatalf("insert config_version: %v", err)
	}

	buildBody := func(configVersion int64) []byte {
		b, err := json.Marshal(wire.HelloRequest{
			NodeID:        "store1",
			AgentVersion:  "0.1.0",
			SchemaVersion: 1,
			ConfigVersion: configVersion,
			Clock:         time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC),
			Lag:           map[string]wire.LagInfo{},
		})
		if err != nil {
			t.Fatalf("marshal hello: %v", err)
		}
		return b
	}

	cases := []struct {
		name          string
		configVersion int64
		wantChanged   bool
	}{
		{"behind", 2, true},
		{"equal", 3, false},
		{"ahead", 4, false},
		{"zero", 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doHello(t, env.srv.Handler(), "store1", token, buildBody(tc.configVersion))
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
			}
			var resp wire.HelloResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode hello response: %v", err)
			}
			if resp.Directives == nil {
				t.Errorf("directives is nil, want non-nil slice")
			}
			has := false
			for _, d := range resp.Directives {
				if d == "config_changed" {
					has = true
				}
			}
			if has != tc.wantChanged {
				t.Errorf("config_changed = %v, want %v (directives=%v)", has, tc.wantChanged, resp.Directives)
			}
			if !tc.wantChanged && !bytes.Contains(rec.Body.Bytes(), []byte(`"directives":[]`)) {
				t.Errorf("expected directives to encode as []: %s", rec.Body.String())
			}
		})
	}
}
