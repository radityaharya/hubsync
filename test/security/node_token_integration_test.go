//go:build integration

package security_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/hub"
	"hubsync/internal/logaudit"
	"hubsync/internal/testutil"
)

type hubEnv struct {
	h     http.Handler
	clk   *clock.Fake
	logs  *lockedBuffer
	pool  *pgxpool.Pool
	token map[string]string
}

type doFunc func(node, token string, hdr map[string]string, method, target string, body []byte) *httptest.ResponseRecorder

// newHub starts the real hub public handler on a fresh database with two store
// nodes. The clock is fake so rotation grace can be crossed exactly.
func newHub(t *testing.T) (*hubEnv, doFunc) {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil {
		t.Fatalf("register hub: %v", err)
	}
	e := &hubEnv{
		clk:   &clock.Fake{T: time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)},
		logs:  &lockedBuffer{},
		pool:  pool,
		token: map[string]string{},
	}
	for _, id := range []string{"store1", "store2"} {
		tok, err := admin.RegisterNode(ctx, pool, id, "store", rand.Reader)
		if err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
		e.token[id] = tok
	}
	srv, err := hub.New(hub.Options{
		NodeID: "hub", Pool: pool, Clock: e.clk, Logger: slogTo(e.logs),
		Version: "test", Registry: prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("hub.New: %v", err)
	}
	e.h = srv.Handler()
	do := func(node, token string, hdr map[string]string, method, target string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, bytes.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if node != "" {
			req.Header.Set("X-Node-Id", node)
		}
		req.Header.Set("Content-Type", "application/json")
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		e.h.ServeHTTP(rec, req)
		return rec
	}
	return e, do
}

func helloFor(node string) []byte {
	return []byte(`{"node_id":"` + node + `","agent_version":"0.1.0","schema_version":1,"config_version":0,` +
		`"clock":"2026-12-17T09:00:00Z","lag":{}}`)
}

// TestSec_NodeTokenAttackTable attacks POST /v1/hello with malformed and
// spoofed credentials. Every authentication failure must be a 401 with the
// same body, whichever part was wrong, and must never reach a handler.
func TestSec_NodeTokenAttackTable(t *testing.T) {
	t.Parallel()
	e, do := newHub(t)
	good1, good2 := e.token["store1"], e.token["store2"]
	lastChars := "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

	type attack struct {
		name   string
		node   string
		token  string
		hdr    map[string]string
		body   []byte
		status int
	}
	attacks := []attack{
		{"baseline store1", "store1", good1, nil, helloFor("store1"), 200},
		{"baseline store2", "store2", good2, nil, helloFor("store2"), 200},
		{"store1 token as store2 (X-Node-Id spoof)", "store2", good1, nil, helloFor("store2"), 401},
		{"store2 token as store1 (X-Node-Id spoof)", "store1", good2, nil, helloFor("store1"), 401},
		{"spoof header, body names the token owner", "store2", good1, nil, helloFor("store1"), 401},
		{"valid token, header store1, body store2", "store1", good1, nil, helloFor("store2"), 400},
		{"no token", "store1", "", nil, helloFor("store1"), 401},
		{"no node id", "", good1, nil, helloFor("store1"), 401},
		{"neither", "", "", nil, helloFor("store1"), 401},
		{"empty bearer value", "store1", "", map[string]string{"Authorization": "Bearer "}, helloFor("store1"), 401},
		{"bearer without space", "store1", "", map[string]string{"Authorization": "Bearer" + good1}, helloFor("store1"), 401},
		{"basic scheme", "store1", "", map[string]string{"Authorization": "Basic " + good1}, helloFor("store1"), 401},
		{"token scheme", "store1", "", map[string]string{"Authorization": "Token " + good1}, helloFor("store1"), 401},
		{"token in a query parameter", "store1", "", nil, helloFor("store1"), 401},
		{"token with trailing space", "store1", good1 + " ", nil, helloFor("store1"), 401},
		{"token with leading space", "store1", " " + good1, nil, helloFor("store1"), 401},
		{"token with trailing newline", "store1", good1 + "\n", nil, helloFor("store1"), 401},
		{"token with NUL suffix", "store1", good1 + "\x00", nil, helloFor("store1"), 401},
		{"token prefix", "store1", good1[:20], nil, helloFor("store1"), 401},
		{"token doubled", "store1", good1 + good1, nil, helloFor("store1"), 401},
		{"token upper-cased", "store1", strings.ToUpper(good1), nil, helloFor("store1"), 401},
		{"token with std base64 alphabet and padding", "store1", strings.NewReplacer("-", "+", "_", "/").Replace(good1) + "=", nil, helloFor("store1"), 401},
		{"hash of the token as token", "store1", fmt.Sprintf("%x", hub.HashToken(good1)), nil, helloFor("store1"), 401},
		{"60 KiB token", "store1", strings.Repeat("A", 60<<10), nil, helloFor("store1"), 401},
		{"node id upper case", "STORE1", good1, nil, helloFor("store1"), 401},
		{"node id with surrounding spaces is trimmed, body still checked", " store1 ", good1, nil, helloFor("store1"), 200},
		{"node id with newline", "store1\nX-Admin: 1", good1, nil, helloFor("store1"), 401},
		{"node id with NUL", "store1\x00", good1, nil, helloFor("store1"), 401},
		{"node id with path traversal", "../store1", good1, nil, helloFor("store1"), 401},
		{"node id with SQL", "store1' OR '1'='1", good1, nil, helloFor("store1"), 401},
		{"node id with LIKE wildcard", "store%", good1, nil, helloFor("store1"), 401},
		{"node id 10 KiB", strings.Repeat("a", 10<<10), good1, nil, helloFor("store1"), 401},
		{"node id of the hub itself (no token)", "hub", good1, nil, helloFor("hub"), 401},
		{"unknown node", "store99", good1, nil, helloFor("store99"), 401},
		{"unicode confusable node id", "stоre1", good1, nil, helloFor("store1"), 401},
	}
	for _, a := range attacks {
		t.Run(a.name, func(t *testing.T) {
			target := "/v1/hello"
			if a.name == "token in a query parameter" {
				target += "?token=" + good1 + "&access_token=" + good1
			}
			rec := do(a.node, a.token, a.hdr, http.MethodPost, target, a.body)
			if rec.Code != a.status {
				t.Fatalf("status = %d (%s), want %d", rec.Code, rec.Body.String(), a.status)
			}
		})
	}

	// Every authentication failure answers with byte-identical bodies.
	var ref string
	for _, a := range attacks {
		if a.status != 401 {
			continue
		}
		rec := do(a.node, a.token, a.hdr, http.MethodPost, "/v1/hello", a.body)
		if rec.Code != 401 {
			continue
		}
		if ref == "" {
			ref = rec.Body.String()
		}
		if rec.Body.String() != ref {
			t.Errorf("401 body for %q differs: %q vs %q (the response must not say which part failed)", a.name, rec.Body.String(), ref)
		}
		if rec.Header().Get("WWW-Authenticate") != "" && strings.Contains(strings.ToLower(rec.Header().Get("WWW-Authenticate")), "node") {
			t.Errorf("WWW-Authenticate leaks node information: %q", rec.Header().Get("WWW-Authenticate"))
		}
	}

	// No spelling of the 43-char token other than the canonical one works.
	// The hub hashes the token text and never decodes it, so the unused
	// trailing bits of base64 cannot give a second valid token. Repeated
	// wrong tokens from one address for one node are throttled (429) by the
	// failed-auth limiter, and the canonical token still authenticates.
	throttled := 0
	for i := 0; i < len(lastChars); i++ {
		variant := good1[:len(good1)-1] + string(lastChars[i])
		rec := do("store1", variant, nil, http.MethodPost, "/v1/hello", helloFor("store1"))
		switch {
		case variant == good1:
			if rec.Code != 200 {
				t.Errorf("canonical token: status = %d, want 200 even after failed attempts", rec.Code)
			}
		case rec.Code == 429:
			throttled++
		case rec.Code != 401:
			t.Errorf("last character %q: status = %d, want 401 or 429", lastChars[i], rec.Code)
		}
	}
	if throttled == 0 {
		t.Errorf("no wrong-token attempt was throttled after %d failures from one address", len(lastChars))
	}
}

// TestSec_NodeHeaderSmuggling: duplicated and mixed-case headers. The
// authenticated node is whichever X-Node-Id the middleware read, and every
// handler uses that same value (NodeFromContext), so a second header cannot
// make the hub authenticate one node and act as another.
func TestSec_NodeHeaderSmuggling(t *testing.T) {
	t.Parallel()
	e, _ := newHub(t)
	good1 := e.token["store1"]

	send := func(headers http.Header, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/hello", bytes.NewReader(body))
		for k, vs := range headers {
			for _, v := range vs {
				req.Header.Add(k, v)
			}
		}
		rec := httptest.NewRecorder()
		e.h.ServeHTTP(rec, req)
		return rec
	}
	bearer := "Bearer " + good1

	// store1's token, two X-Node-Id values: the first (store1) authenticates,
	// and the body must agree with the first.
	two := http.Header{"Authorization": {bearer}, "X-Node-Id": {"store1", "store2"}}
	if rec := send(two, helloFor("store1")); rec.Code != 200 {
		t.Errorf("[store1, store2] with body store1: status = %d, want 200 (first value is the identity)", rec.Code)
	}
	if rec := send(two, helloFor("store2")); rec.Code == 200 {
		t.Errorf("[store1, store2] with body store2 was accepted: a second header changed the acted-on node")
	}
	rev := http.Header{"Authorization": {bearer}, "X-Node-Id": {"store2", "store1"}}
	if rec := send(rev, helloFor("store1")); rec.Code == 200 {
		t.Errorf("[store2, store1] was accepted for store1's token")
	}
	// Two Authorization headers: the bad one first must not be overridden by the good one.
	if rec := send(http.Header{"Authorization": {"Bearer wrong", bearer}, "X-Node-Id": {"store1"}}, helloFor("store1")); rec.Code == 200 {
		t.Errorf("a valid second Authorization header rescued an invalid first one")
	}
	// Comma-joined values are one value, not two identities.
	if rec := send(http.Header{"Authorization": {bearer}, "X-Node-Id": {"store1, store2"}}, helloFor("store1")); rec.Code == 200 {
		t.Errorf(`"store1, store2" was accepted`)
	}
	// Headers that proxies use to carry an identity are not trusted.
	for _, h := range []string{"X-Forwarded-User", "X-Remote-User", "X-Original-Node-Id", "X-Node-Id-Override", "X-HTTP-Method-Override", "X-Forwarded-For"} {
		hd := http.Header{"Authorization": {"Bearer wrong"}, "X-Node-Id": {"store1"}, h: {"store1"}}
		if rec := send(hd, helloFor("store1")); rec.Code != 401 {
			t.Errorf("%s: status = %d, want 401", h, rec.Code)
		}
	}
}

// TestSec_NodeTokenRotationGrace crosses the grace window on a fake clock.
func TestSec_NodeTokenRotationGrace(t *testing.T) {
	t.Parallel()
	e, do := newHub(t)
	ctx := context.Background()
	p := e.pool

	old := e.token["store1"]
	rotate := func(grace time.Duration) string {
		t.Helper()
		res, err := admin.RotateToken(ctx, p, admin.RotateTokenOptions{NodeID: "store1", Grace: grace, Clock: e.clk, Rand: rand.Reader})
		if err != nil {
			t.Fatalf("RotateToken: %v", err)
		}
		return res.Token
	}
	check := func(name, node, tok string, want int) {
		t.Helper()
		if rec := do(node, tok, nil, http.MethodPost, "/v1/hello", helloFor(node)); rec.Code != want {
			t.Fatalf("%s: status = %d (%s), want %d", name, rec.Code, rec.Body.String(), want)
		}
	}

	t1 := rotate(time.Hour)
	check("old token inside grace", "store1", old, 200)
	check("new token", "store1", t1, 200)
	check("old token used as another node", "store2", old, 401)
	e.clk.Advance(time.Hour - time.Nanosecond)
	check("old token one nanosecond before expiry", "store1", old, 200)
	e.clk.Advance(time.Nanosecond)
	check("old token at the expiry instant", "store1", old, 401)
	check("new token after expiry", "store1", t1, 200)

	// Second rotation: the token from two rotations ago is dead at once.
	t2 := rotate(time.Hour)
	check("token from two rotations ago", "store1", old, 401)
	check("previous token", "store1", t1, 200)
	check("current token", "store1", t2, 200)

	// --grace 0 revokes at once.
	t3 := rotate(0)
	check("previous token after grace 0", "store1", t2, 401)
	check("current token after grace 0", "store1", t3, 200)

}

// TestSec_NodeBodySizeLimits: oversized bodies end in a 4xx, never a 5xx and
// never a hung handler, on every body-reading endpoint.
func TestSec_NodeBodySizeLimits(t *testing.T) {
	t.Parallel()
	e, do := newHub(t)
	tok := e.token["store1"]
	big := bytes.Repeat([]byte("A"), 2<<20)
	hugeJSON := []byte(`{"node_id":"store1","agent_version":"` + strings.Repeat("x", 2<<20) + `"}`)
	for _, c := range []struct {
		name, method, target string
		body                 []byte
	}{
		{"hello 2 MiB string", http.MethodPost, "/v1/hello", hugeJSON},
		{"hello 2 MiB garbage", http.MethodPost, "/v1/hello", big},
		{"ack 2 MiB", http.MethodPost, "/v1/ack", big},
		{"load finish 2 MiB", http.MethodPost, "/v1/load/finish", big},
		{"hello deeply nested", http.MethodPost, "/v1/hello", []byte(strings.Repeat("[", 200000))},
	} {
		t.Run(c.name, func(t *testing.T) {
			rec := do("store1", tok, nil, c.method, c.target, c.body)
			if rec.Code < 400 || rec.Code >= 500 {
				t.Fatalf("status = %d (%.120s), want a 4xx", rec.Code, rec.Body.String())
			}
			if rec.Body.Len() > 4096 {
				t.Errorf("error body is %d bytes", rec.Body.Len())
			}
		})
	}
}

// TestSec_NodeAuthLogHygiene: failures log a node id and a reason class only.
// The presented token and spoofed ids never appear, in any encoding.
func TestSec_NodeAuthLogHygiene(t *testing.T) {
	t.Parallel()
	e, do := newHub(t)
	const (
		canary  = "Canary-Bearer-Token-0123456789abcdef-XYZ"
		spoofID = "Canary-Spoof-Node\nlevel=ERROR msg=forged"
	)
	do("store1", canary, nil, http.MethodPost, "/v1/hello", helloFor("store1"))
	do("store2", e.token["store1"], nil, http.MethodPost, "/v1/hello", helloFor("store2"))
	do("store1", canary, map[string]string{"Authorization": "Bearer " + canary}, http.MethodPost, "/v1/hello", helloFor("store1"))
	do(spoofID, canary, nil, http.MethodPost, "/v1/hello", helloFor("store1"))
	do("nobody", canary, nil, http.MethodGet, "/v1/config", nil)
	do("store1", e.token["store1"], nil, http.MethodPost, "/v1/hello", helloFor("store1"))

	logs := e.logs.String()
	if !strings.Contains(logs, "auth failed") {
		t.Fatalf("no auth failure was logged, the test would pass vacuously: %q", logs)
	}
	logaudit.AssertNoRowData(t, logs, canary, e.token["store1"], e.token["store2"], "Canary-Spoof-Node", "level=ERROR msg=forged")
	logaudit.AssertNoCredentials(t, logs)
}

// TestSec_DisabledNodeCannotUseEndpoints probes every node endpoint with the
// valid token of a node an operator paused (status disabled).
func TestSec_DisabledNodeCannotUseEndpoints(t *testing.T) {
	t.Parallel()
	e, do := newHub(t)
	ctx := context.Background()
	if _, err := e.pool.Exec(ctx, `UPDATE hs_node SET status = 'disabled' WHERE node_id = 'store1'`); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pool.Exec(ctx, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '3')
		ON CONFLICT (key) DO UPDATE SET value = '3'`); err != nil {
		t.Fatal(err)
	}
	tok := e.token["store1"]
	for _, c := range []struct {
		name, method, target string
		body                 []byte
	}{
		{"hello", http.MethodPost, "/v1/hello", helloFor("store1")},
		{"pull", http.MethodGet, "/v1/pull?channel=c1", nil},
		{"load begin", http.MethodPost, "/v1/load/begin", nil},
	} {
		if rec := do("store1", tok, nil, c.method, c.target, c.body); rec.Code != http.StatusForbidden {
			t.Errorf("%s: a disabled node got %d, want 403", c.name, rec.Code)
		}
	}
	// GET /v1/config must refuse a paused or blocked node too. needs_load and
	// loading nodes still read it: they need the config to bootstrap.
	if rec := do("store1", tok, nil, http.MethodGet, "/v1/config", nil); rec.Code != http.StatusForbidden {
		t.Errorf("config: a disabled node got %d (body %.120q), want 403 node_blocked", rec.Code, rec.Body.String())
	}
	if _, err := e.pool.Exec(ctx, `UPDATE hs_node SET status = 'loading' WHERE node_id = 'store1'`); err != nil {
		t.Fatal(err)
	}
	if rec := do("store1", tok, nil, http.MethodGet, "/v1/config", nil); rec.Code != http.StatusOK {
		t.Errorf("config: a loading node got %d (body %.120q), want 200 (it needs the config to bootstrap)", rec.Code, rec.Body.String())
	}
}
