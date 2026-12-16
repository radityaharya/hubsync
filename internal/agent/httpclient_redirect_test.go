package agent

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// TestTLSAgent_RefusesHTTPSToHTTPRedirect: the agent's client must not follow a
// redirect from https to http (the request, bearer token included, would be
// resent in plaintext).
func TestTLSAgent_RefusesHTTPSToHTTPRedirect(t *testing.T) {
	var plainHits atomic.Int32
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		plainHits.Add(1)
		_, _ = io.WriteString(w, "ok")
	}))
	defer plain.Close()
	secure := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, plain.URL+"/v1/hello", http.StatusTemporaryRedirect)
	}))
	defer secure.Close()

	client, err := NewHTTPClient(writeServerCert(t, secure))
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, secure.URL+"/v1/hello", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer secret")
	resp, err := client.Do(req)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("client followed an https->http redirect")
	}
	if n := plainHits.Load(); n != 0 {
		t.Errorf("plaintext server got %d request(s)", n)
	}
}

func TestTLSAgent_FollowsHTTPSToHTTPSRedirect(t *testing.T) {
	secure := httptest.NewTLSServer(nil)
	defer secure.Close()
	secure.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/a" {
			http.Redirect(w, r, "/b", http.StatusTemporaryRedirect)
			return
		}
		_, _ = io.WriteString(w, "b")
	})
	client, err := NewHTTPClient(writeServerCert(t, secure))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Get(secure.URL + "/a") //nolint:noctx // loopback test server
	if err != nil {
		t.Fatalf("same-scheme redirect refused: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "b" {
		t.Errorf("body = %q, want b", body)
	}
}
