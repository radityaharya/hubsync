package hub

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

type fakeNode struct {
	hash   []byte
	status string
}

type fakeLookup struct {
	nodes map[string]fakeNode
	prev  map[string]previousEntry
	err   error
}

type previousEntry struct {
	hash    []byte
	expires time.Time
}

func (f fakeLookup) TokenHash(_ context.Context, nodeID string) ([]byte, string, error) {
	if f.err != nil {
		return nil, "", f.err
	}
	n, ok := f.nodes[nodeID]
	if !ok {
		return nil, "", pgx.ErrNoRows
	}
	return n.hash, n.status, nil
}

func (f fakeLookup) PreviousTokenHash(_ context.Context, nodeID string) ([]byte, time.Time, bool, error) {
	if f.err != nil {
		return nil, time.Time{}, false, f.err
	}
	p, ok := f.prev[nodeID]
	if !ok {
		return nil, time.Time{}, false, nil
	}
	return p.hash, p.expires, true, nil
}

func TestAuth_Table(t *testing.T) {
	const goodToken = "good-token-0123456789abcdef"
	goodHash := HashToken(goodToken)
	otherHash := HashToken("some-other-token")

	lookup := fakeLookup{nodes: map[string]fakeNode{
		"store1":    {hash: goodHash, status: "active"},
		"blocked1":  {hash: goodHash, status: "blocked"},
		"nullhash":  {hash: nil, status: "active"},
		"emptyhash": {hash: []byte{}, status: "active"},
		"othertok":  {hash: otherHash, status: "active"},
		"hub":       {hash: nil, status: "active"},
	}}
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		nodeID, ok := NodeFromContext(r.Context())
		if !ok {
			http.Error(w, "no node in context", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(nodeID))
	})
	h := Auth(lookup, logger)(next)

	const unauthorizedBody = `{"error":{"code":"unauthorized","message":"unauthorized"}}`

	cases := []struct {
		name       string
		authHeader string
		nodeHeader string
		wantStatus int
		wantBody   string
	}{
		{"missing auth header", "", "store1", http.StatusUnauthorized, unauthorizedBody},
		{"non-Bearer", "Basic " + goodToken, "store1", http.StatusUnauthorized, unauthorizedBody},
		{"empty bearer token", "Bearer ", "store1", http.StatusUnauthorized, unauthorizedBody},
		{"missing node id", "Bearer " + goodToken, "", http.StatusUnauthorized, unauthorizedBody},
		{"unknown node", "Bearer " + goodToken, "ghost", http.StatusUnauthorized, unauthorizedBody},
		{"NULL hash", "Bearer " + goodToken, "nullhash", http.StatusUnauthorized, unauthorizedBody},
		{"empty hash", "Bearer " + goodToken, "emptyhash", http.StatusUnauthorized, unauthorizedBody},
		{"hub node NULL hash", "Bearer " + goodToken, "hub", http.StatusUnauthorized, unauthorizedBody},
		{"wrong token for node", "Bearer not-the-token", "othertok", http.StatusUnauthorized, unauthorizedBody},
		{"token used with another node", "Bearer " + goodToken, "othertok", http.StatusUnauthorized, unauthorizedBody},
		{"correct token", "Bearer " + goodToken, "store1", http.StatusOK, "store1"},
		{"status not checked in middleware", "Bearer " + goodToken, "blocked1", http.StatusOK, "blocked1"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
			if tc.authHeader != "" {
				req.Header.Set("Authorization", tc.authHeader)
			}
			if tc.nodeHeader != "" {
				req.Header.Set("X-Node-Id", tc.nodeHeader)
			}
			h.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if got := rec.Body.String(); got != tc.wantBody {
				t.Fatalf("body = %q, want %q", got, tc.wantBody)
			}
		})
	}
}

func TestAuth_HubNodeNeverAuthenticates(t *testing.T) {
	// The hub row has node_group='hub' and a NULL token_hash. Even if a caller
	// somehow presents any token, a NULL hash can never match.
	lookup := fakeLookup{nodes: map[string]fakeNode{
		"hub": {hash: nil, status: "active"},
	}}
	h := Auth(lookup, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	)
	for _, token := range []string{"", "hub", "some-token"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Node-Id", "hub")
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("token %q: status = %d, want 401", token, rec.Code)
		}
		want := `{"error":{"code":"unauthorized","message":"unauthorized"}}`
		if rec.Body.String() != want {
			t.Fatalf("token %q: body = %q, want %q", token, rec.Body.String(), want)
		}
	}
}

func TestAuth_LookupErrorIsInternal(t *testing.T) {
	lookup := fakeLookup{err: context.DeadlineExceeded}
	h := Auth(lookup, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
	req.Header.Set("Authorization", "Bearer some-token")
	req.Header.Set("X-Node-Id", "store1")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "deadline") {
		t.Fatalf("internal error leaked: %s", rec.Body.String())
	}
}

type countingLookup struct {
	calls int
}

func (c *countingLookup) TokenHash(_ context.Context, _ string) ([]byte, string, error) {
	c.calls++
	return nil, "", pgx.ErrNoRows
}

func TestAuth_InvalidNodeIDRejectedBeforeLookup(t *testing.T) {
	const unauthorizedBody = `{"error":{"code":"unauthorized","message":"unauthorized"}}`
	const marker = "ZyxQ"

	cases := []struct {
		name       string
		nodeHeader string
		forbidden  []string
	}{
		{"oversized 1MB", strings.Repeat("a", 1<<20), []string{strings.Repeat("a", 64)}},
		{"newline", marker + "\nforged", []string{marker, "forged"}},
		{"quotes", marker + `"quoted`, []string{marker}},
		{"uppercase", "STORE1", []string{"STORE1"}},
		{"leading hyphen", "-store1", []string{"-store1"}},
		{"too long", strings.Repeat("b", 64), []string{strings.Repeat("b", 64)}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			lookup := &countingLookup{}
			h := Auth(lookup, logger)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}))

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
			req.Header.Set("Authorization", "Bearer some-token")
			req.Header.Set("X-Node-Id", tc.nodeHeader)
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
			if got := rec.Body.String(); got != unauthorizedBody {
				t.Fatalf("body = %q, want %q", got, unauthorizedBody)
			}
			if lookup.calls != 0 {
				t.Fatalf("lookup called %d times, want 0", lookup.calls)
			}
			logged := buf.String()
			for _, f := range tc.forbidden {
				if strings.Contains(logged, f) {
					t.Fatalf("raw X-Node-Id leaked into logs: %s", logged)
				}
			}
			if !strings.Contains(logged, "invalid X-Node-Id") {
				t.Fatalf("expected invalid X-Node-Id reason in logs: %s", logged)
			}
		})
	}
}

func TestAuth_MissingAuthInvalidNodeIDNotLogged(t *testing.T) {
	cases := []struct {
		name       string
		nodeHeader string
		wantNodeID string
		forbidden  string
	}{
		{"invalid node id", "ZyxQ\nforged", `"node_id":""`, "ZyxQ"},
		{"quoted node id", `ZyxQ"quoted`, `"node_id":""`, "ZyxQ"},
		{"uppercase node id", "STORE1", `"node_id":""`, "STORE1"},
		{"valid node id", "store1", `"node_id":"store1"`, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, nil))
			lookup := &countingLookup{}
			h := Auth(lookup, logger)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}))

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
			req.Header.Set("X-Node-Id", tc.nodeHeader)
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
			logged := buf.String()
			if !strings.Contains(logged, tc.wantNodeID) {
				t.Fatalf("log does not contain %s: %s", tc.wantNodeID, logged)
			}
			if tc.forbidden != "" && strings.Contains(logged, tc.forbidden) {
				t.Fatalf("raw X-Node-Id leaked into logs: %s", logged)
			}
		})
	}
}

func TestAuth_CanceledLookupLogsDebug(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	lookup := fakeLookup{err: context.Canceled}
	h := Auth(lookup, logger)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
	req.Header.Set("Authorization", "Bearer some-token")
	req.Header.Set("X-Node-Id", "store1")
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "canceled") {
		t.Fatalf("internal error leaked: %s", rec.Body.String())
	}
	logged := buf.String()
	if !strings.Contains(logged, `"level":"DEBUG"`) {
		t.Fatalf("expected DEBUG log for canceled lookup: %s", logged)
	}
	if strings.Contains(logged, `"level":"ERROR"`) {
		t.Fatalf("canceled lookup logged at ERROR: %s", logged)
	}
}

func TestAuth_TokenNeverLogged(t *testing.T) {
	const token = "super-secret-token-value-xyz"
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	lookup := fakeLookup{nodes: map[string]fakeNode{
		"store1": {hash: HashToken("a-different-token"), status: "active"},
		"nulls":  {hash: nil, status: "active"},
	}}
	h := Auth(lookup, logger)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	attempts := []struct {
		authHeader string
		nodeHeader string
	}{
		{"Bearer " + token, "store1"},
		{"Bearer " + token, "nulls"},
		{"Bearer " + token, "ghost"},
		{"Basic " + token, "store1"},
	}
	for _, a := range attempts {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
		req.Header.Set("Authorization", a.authHeader)
		req.Header.Set("X-Node-Id", a.nodeHeader)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	}

	logged := buf.String()
	if strings.Contains(logged, token) {
		t.Fatalf("token leaked into logs: %s", logged)
	}
	if !strings.Contains(logged, "store1") {
		t.Fatalf("expected node_id in logs, got: %s", logged)
	}
	if buf.Len() == 0 {
		t.Fatal("expected a log line for auth failures")
	}
	_ = wire.ErrUnauthorized
}

func TestAuth_PreviousTokenGrace_Table(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	const (
		current    = "current-token-aaaa"
		previous   = "previous-token-bbbb"
		otherCur   = "other-current-token-ccc"
		otherPrev  = "other-previous-token-ddd"
		oldest     = "oldest-token-eeee"
		unauthBody = `{"error":{"code":"unauthorized","message":"unauthorized"}}`
	)
	prevHash := HashToken(previous)
	prevExpiry := t0.Add(24 * time.Hour)

	cases := []struct {
		name       string
		advance    time.Duration
		node       string
		token      string
		wantStatus int
		wantBody   string
	}{
		{"current token", 0, "store1", current, http.StatusOK, "store1"},
		{"previous token within grace", time.Hour, "store1", previous, http.StatusOK, "store1"},
		{"previous token just before expiry", 24*time.Hour - time.Nanosecond, "store1", previous, http.StatusOK, "store1"},
		{"previous token at expiry", 24 * time.Hour, "store1", previous, http.StatusUnauthorized, unauthBody},
		{"previous token after expiry", 48 * time.Hour, "store1", previous, http.StatusUnauthorized, unauthBody},
		{"expired previous ignored, current still accepted", 72 * time.Hour, "store1", current, http.StatusOK, "store1"},
		{"previous token used with another node", 0, "store2", previous, http.StatusUnauthorized, unauthBody},
		{"current token used with another node", 0, "store2", current, http.StatusUnauthorized, unauthBody},
		{"other previous token with store1", 0, "store1", otherPrev, http.StatusUnauthorized, unauthBody},
		{"oldest token after two rotations", 0, "store1", oldest, http.StatusUnauthorized, unauthBody},
		{"hub row never authenticates even with a grace entry", 0, "hub", current, http.StatusUnauthorized, unauthBody},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := &clock.Fake{T: t0}
			lookup := fakeLookup{
				nodes: map[string]fakeNode{
					"store1": {hash: HashToken(current), status: "active"},
					"store2": {hash: HashToken(otherCur), status: "active"},
					"hub":    {hash: nil, status: "active"},
				},
				prev: map[string]previousEntry{
					"store1": {hash: prevHash, expires: prevExpiry},
					"store2": {hash: HashToken(otherPrev), expires: prevExpiry},
					"hub":    {hash: HashToken(current), expires: prevExpiry},
				},
			}
			clk.Advance(tc.advance)
			logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelDebug}))
			h := AuthWithClock(lookup, logger, clk)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				nodeID, ok := NodeFromContext(r.Context())
				if !ok {
					http.Error(w, "no node in context", http.StatusInternalServerError)
					return
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(nodeID))
			}))
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
			req.Header.Set("Authorization", "Bearer "+tc.token)
			req.Header.Set("X-Node-Id", tc.node)
			h.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if got := rec.Body.String(); got != tc.wantBody {
				t.Fatalf("body = %q, want %q", got, tc.wantBody)
			}
		})
	}
}

func TestAuth_FailedLogsOnlyNodeIDAndReason(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	const (
		token = "super-secret-canary-token-xyz"
		prev  = "super-secret-previous-canary-abc"
	)
	lookup := fakeLookup{
		nodes: map[string]fakeNode{"store1": {hash: HashToken("current"), status: "active"}},
		prev:  map[string]previousEntry{"store1": {hash: HashToken(prev), expires: t0.Add(-time.Minute)}},
	}
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	clk := &clock.Fake{T: t0}
	h := AuthWithClock(lookup, logger, clk)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	for _, tok := range []string{token, prev} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("X-Node-Id", "store1")
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	}
	logged := buf.String()
	for _, secret := range []string{
		token,
		prev,
		hex.EncodeToString(HashToken(token)),
		hex.EncodeToString(HashToken(prev)),
		hex.EncodeToString(HashToken("current")),
	} {
		if strings.Contains(logged, secret) {
			t.Fatalf("secret %q leaked into logs: %s", secret, logged)
		}
	}
	if !strings.Contains(logged, `"node_id":"store1"`) || !strings.Contains(logged, `"reason":"token mismatch"`) {
		t.Fatalf("expected node_id and reason class in logs: %s", logged)
	}
	if strings.Contains(strings.ToLower(logged), "hash") {
		t.Fatalf("logs mention hash: %s", logged)
	}
}

// countingStatusLookup counts TokenHash calls so a test can assert how many
// hs_node reads one request costs.
type countingStatusLookup struct {
	hash   []byte
	status string
	calls  int
}

func (c *countingStatusLookup) TokenHash(_ context.Context, _ string) ([]byte, string, error) {
	c.calls++
	return c.hash, c.status, nil
}

// The status that authentication read is reused by the push and pull
// handlers: one request costs exactly one hs_node lookup.
func TestAuth_StatusReusedOneLookupPerRequest(t *testing.T) {
	cases := []struct {
		name, status string
		wantCode     int
	}{
		{"active", "active", http.StatusNoContent},
		{"disabled is blocked", "disabled", http.StatusForbidden},
		{"needs_load must reload", "needs_load", http.StatusConflict},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newPushServer(t, nil, 1, tc.status)
			lookup := &countingStatusLookup{hash: HashToken(pushTestToken), status: tc.status}
			s.lookup = lookup
			s.handler = s.buildHandler()
			req := httptest.NewRequest(http.MethodGet, "/v1/pull?channel=trading", nil)
			req.Header.Set("Authorization", "Bearer "+pushTestToken)
			req.Header.Set("X-Node-Id", pushTestNode)
			rec := httptest.NewRecorder()
			func() {
				defer func() { _ = recover() }() // no router or outbox is configured for an active node
				s.handler.ServeHTTP(rec, req)
			}()
			if lookup.calls != 1 {
				t.Fatalf("hs_node lookups per request = %d, want 1", lookup.calls)
			}
			if tc.status != "active" && rec.Code != tc.wantCode {
				t.Fatalf("status %q: code = %d, want %d (%s)", tc.status, rec.Code, tc.wantCode, rec.Body.String())
			}
		})
	}
}

func TestSecurity_ClientCertMatchesNode(t *testing.T) {
	u, err := url.Parse("spiffe://hubsync/nodes/store-017")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		cert   *x509.Certificate
		nodeID string
		want   bool
	}{
		{"nil cert", nil, "store1", false},
		{"empty node", &x509.Certificate{Subject: pkix.Name{CommonName: "store1"}}, "", false},
		{"CN match", &x509.Certificate{Subject: pkix.Name{CommonName: "store1"}}, "store1", true},
		{"CN mismatch", &x509.Certificate{Subject: pkix.Name{CommonName: "store2"}}, "store1", false},
		{"DNS SAN match", &x509.Certificate{DNSNames: []string{"other", "store1"}}, "store1", true},
		{"DNS SAN mismatch", &x509.Certificate{DNSNames: []string{"store1.example.com"}}, "store1", false},
		{"URI SAN exact", &x509.Certificate{URIs: []*url.URL{u}}, "store-017", true},
		{"URI SAN mismatch", &x509.Certificate{URIs: []*url.URL{u}}, "store-018", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := certMatchesNode(tc.cert, tc.nodeID); got != tc.want {
				t.Fatalf("certMatchesNode = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSecurity_RequireNodeClientCert(t *testing.T) {
	handler := RequireNodeClientCert(slog.New(slog.NewTextHandler(io.Discard, nil)))(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))

	req := func(tlsState *tls.ConnectionState) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/v1/config", nil)
		r = r.WithContext(context.WithValue(r.Context(), nodeContextKey{}, "store1"))
		r.TLS = tlsState
		return r
	}
	cases := []struct {
		name string
		tls  *tls.ConnectionState
		want int
	}{
		{"missing tls", nil, http.StatusUnauthorized},
		{"no peer cert", &tls.ConnectionState{}, http.StatusUnauthorized},
		{"unverified cert", &tls.ConnectionState{PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{CommonName: "store1"}}}}, http.StatusUnauthorized},
		{"wrong node cert", &tls.ConnectionState{
			PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{CommonName: "store2"}}},
			VerifiedChains:   [][]*x509.Certificate{{{}}},
		}, http.StatusUnauthorized},
		{"matching verified cert", &tls.ConnectionState{
			PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{CommonName: "store1"}}},
			VerifiedChains:   [][]*x509.Certificate{{{}}},
		}, http.StatusNoContent},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req(tc.tls))
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
}
