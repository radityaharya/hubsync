package hub

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/wire"
)

type fakeNode struct {
	hash   []byte
	status string
}

type fakeLookup struct {
	nodes map[string]fakeNode
	err   error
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
