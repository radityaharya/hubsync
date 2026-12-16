package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"hubsync/internal/wire"
)

func TestTLOAD_NeedsLoad(t *testing.T) {
	cases := []struct {
		name string
		resp *wire.HelloResponse
		want bool
	}{
		{"nil", nil, false},
		{"active", &wire.HelloResponse{NodeStatus: "active"}, false},
		{"needs_load", &wire.HelloResponse{NodeStatus: "needs_load"}, true},
		{"loading", &wire.HelloResponse{NodeStatus: "loading"}, true},
		{"reload directive on active", &wire.HelloResponse{NodeStatus: "active", Directives: []string{"reload_required"}}, true},
		{"blocked", &wire.HelloResponse{NodeStatus: "blocked"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := needsLoad(tc.resp); got != tc.want {
				t.Fatalf("needsLoad = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTLOAD_AgentLoadBeginDecodeStrict(t *testing.T) {
	valid := `{"load_id":"l1","snapshot":"00000003-0000000A-1","channels":{"catalog":9},"tables":[{"table":"public.product","filter":""}]}`
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/load/begin" || r.Method != http.MethodPost {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, valid)
	})
	a, err := New(testOptions(hub.URL()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	resp, err := a.loadBegin(context.Background())
	if err != nil {
		t.Fatalf("loadBegin: %v", err)
	}
	if resp.LoadID != "l1" || resp.Channels["catalog"] != 9 || len(resp.Tables) != 1 {
		t.Fatalf("resp = %+v", resp)
	}

	bad := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"load_id":"l1","snapshot":"S","channels":{},"tables":[],"extra":1}`)
	})
	a2, err := New(testOptions(bad.URL()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := a2.loadBegin(context.Background()); !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("loadBegin unknown field err = %v, want ErrBadBatch", err)
	}

	errHub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"error":{"code":"reload_required","message":"load"}}`)
	})
	a3, err := New(testOptions(errHub.URL()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := a3.loadBegin(context.Background()); !errors.Is(err, wire.ErrReloadRequired) {
		t.Fatalf("loadBegin 409 err = %v, want ErrReloadRequired", err)
	}
}

func TestTLOAD_AgentLoadFinishRequest(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer "+testToken {
			t.Errorf("Authorization = %q", got)
		}
		if got := r.Header.Get("X-Node-Id"); got != "store1" {
			t.Errorf("X-Node-Id = %q", got)
		}
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q", got)
		}
		w.WriteHeader(http.StatusOK)
	})
	a, err := New(testOptions(hub.URL()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.loadFinish(context.Background(), "load-xyz"); err != nil {
		t.Fatalf("loadFinish: %v", err)
	}
	reqs := hub.requests()
	if len(reqs) != 1 || reqs[0].Method != http.MethodPost || reqs[0].Path != "/v1/load/finish" {
		t.Fatalf("requests = %+v", reqs)
	}
	var req wire.LoadFinishRequest
	if err := json.Unmarshal(reqs[0].Body, &req); err != nil {
		t.Fatalf("decode finish body: %v", err)
	}
	if req.LoadID != "load-xyz" {
		t.Fatalf("load_id = %q", req.LoadID)
	}
}

func TestTLOAD_ParseLoadColumnsAndCopySQL(t *testing.T) {
	cols, err := parseLoadColumns("product_id, sku,name")
	if err != nil || strings.Join(cols, "|") != "product_id|sku|name" {
		t.Fatalf("parseLoadColumns = %v, %v", cols, err)
	}
	for _, bad := range []string{"", "   ", "a,,b", ",a"} {
		if _, err := parseLoadColumns(bad); err == nil {
			t.Errorf("parseLoadColumns(%q) = nil err", bad)
		}
	}
	q, err := buildAgentCopySQL("public.price", []string{"store_id", `weird"col`})
	if err != nil {
		t.Fatalf("buildAgentCopySQL: %v", err)
	}
	want := `COPY "public"."price" ("store_id", "weird""col") FROM STDIN (FORMAT csv)`
	if q != want {
		t.Fatalf("copy sql = %s, want %s", q, want)
	}
	if _, err := buildAgentCopySQL("a.b.c", []string{"x"}); err == nil {
		t.Fatal("buildAgentCopySQL accepted bad table name")
	}
}

func TestTLOAD_AgentLoadWithoutDatabase(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request %s", r.URL.Path)
	})
	a, err := New(testOptions(hub.URL()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.Load(context.Background()); err == nil {
		t.Fatal("Load without pool succeeded")
	}
}
