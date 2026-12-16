//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/config"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/ops"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func newConsoleTestConfig(dsn string) *config.Config {
	cfg := config.Default()
	cfg.NodeID = "hub"
	cfg.Role = config.RoleHub
	cfg.DatabaseURL = dsn
	cfg.Hub.InsecurePlaintext = true
	cfg.Hub.ApplyWorkers = 2
	cfg.Hub.Listen = "127.0.0.1:0"
	cfg.Hub.AdminListen = "127.0.0.1:0"
	cfg.Hub.Console.Environment = "test"
	return cfg
}

func swapStderrForTest(t *testing.T, path string) func() {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create stderr capture: %v", err)
	}
	old := os.Stderr
	os.Stderr = f
	var once sync.Once
	return func() {
		once.Do(func() {
			os.Stderr = old
			_ = f.Close()
		})
	}
}

func launchConsoleHub(t *testing.T, cfg *config.Config, logger *slog.Logger) (pubAddr, admAddr string, cancel context.CancelFunc, done chan error) {
	t.Helper()
	pubLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen public: %v", err)
	}
	admLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = pubLn.Close()
		t.Fatalf("listen admin: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done = make(chan error, 1)
	go func() {
		done <- runHub(ctx, cfg, logger, &hubListeners{public: pubLn, admin: admLn})
	}()
	return pubLn.Addr().String(), admLn.Addr().String(), cancel, done
}

func stopConsoleHub(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runHub returned %v, want nil", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("runHub did not stop after cancel")
	}
}

func waitAdminUp(t *testing.T, client *http.Client, adminURL string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		resp, err := client.Get(adminURL + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("admin listener %s did not answer /healthz: %v", adminURL, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func newConsoleClient() *http.Client {
	jar, _ := cookiejar.New(nil)
	return &http.Client{
		Timeout:   10 * time.Second,
		Jar:       jar,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
}

func doRequest(t *testing.T, client *http.Client, method, url string, body any, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		t.Fatalf("NewRequest %s %s: %v", method, url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read response %s %s: %v", method, url, err)
	}
	return resp, data
}

func parseInitialCreds(t *testing.T, stderrPath string, done <-chan error) (string, string) {
	t.Helper()
	const prefix = "hubsync console: initial login "
	deadline := time.Now().Add(20 * time.Second)
	for {
		data, err := os.ReadFile(stderrPath)
		if err == nil {
			var lines []string
			for _, line := range strings.Split(string(data), "\n") {
				if strings.HasPrefix(line, prefix) {
					lines = append(lines, line)
				}
			}
			if len(lines) > 0 {
				if len(lines) != 1 {
					t.Fatalf("initial credentials line appears %d times, want 1: %q", len(lines), lines)
				}
				fields := strings.Fields(lines[0])
				if len(fields) < 7 || fields[5] != "/" {
					t.Fatalf("initial credentials line %q is not parseable", lines[0])
				}
				return fields[4], fields[6]
			}
		}
		select {
		case err := <-done:
			t.Fatalf("hub exited before initial credentials were logged: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("initial credentials line not found in %s", stderrPath)
		}
	}
}

func TestConsoleWire_HubConsoleEndToEnd(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)
	cfg := newConsoleTestConfig(testutil.DSN(t, pool))

	stderrPath := t.TempDir() + "/stderr-1.log"
	restore1 := swapStderrForTest(t, stderrPath)
	t.Cleanup(restore1)
	logBuf := &syncBuffer{}
	logger := slog.New(slog.NewJSONHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	pubAddr, admAddr, cancel, done := launchConsoleHub(t, cfg, logger)
	adminURL := "http://" + admAddr
	pubURL := "http://" + pubAddr
	client := newConsoleClient()
	waitAdminUp(t, client, adminURL)

	user, initialPwd := parseInitialCreds(t, stderrPath, done)
	if user != "admin" {
		t.Errorf("initial username = %q, want admin", user)
	}
	if n := strings.Count(logBuf.String(), "console: initial credentials generated"); n != 1 {
		t.Fatalf("initial credentials WARN count = %d, want 1", n)
	}

	// Existing admin routes and public listener behavior.
	t.Run("admin routes and redirect", func(t *testing.T) {
		noRedirect := &http.Client{
			Timeout: 5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Transport: &http.Transport{DisableKeepAlives: true},
		}
		resp, _ := doRequest(t, noRedirect, http.MethodGet, adminURL+"/", nil, nil)
		if resp.StatusCode != http.StatusFound || resp.Header.Get("Location") != "/console/" {
			t.Errorf("GET admin / = %d Location %q, want 302 /console/", resp.StatusCode, resp.Header.Get("Location"))
		}
		for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
			resp, _ := doRequest(t, noRedirect, http.MethodGet, adminURL+path, nil, nil)
			if resp.StatusCode != http.StatusOK {
				t.Errorf("GET admin %s status = %d, want 200", path, resp.StatusCode)
			}
		}
		resp, body := doRequest(t, noRedirect, http.MethodGet, adminURL+"/console/", nil, nil)
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "Hubsync console is not built") {
			t.Errorf("GET admin /console/ = %d body %q, want built-in not-built page", resp.StatusCode, string(body))
		}
		for _, path := range []string{"/console/", "/console/api/login", "/console/api/me"} {
			resp, _ := doRequest(t, noRedirect, http.MethodGet, pubURL+path, nil, nil)
			if resp.StatusCode != http.StatusNotFound {
				t.Errorf("GET public %s status = %d, want 404", path, resp.StatusCode)
			}
		}
		resp, _ = doRequest(t, noRedirect, http.MethodGet, pubURL+"/healthz", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET public /healthz status = %d, want 200", resp.StatusCode)
		}
	})

	csrf := map[string]string{"X-Hubsync-Console": "1"}

	// Login with the generated first-run password.
	resp, body := doRequest(t, client, http.MethodPost, adminURL+"/console/api/login",
		dto.LoginRequest{Username: user, Password: initialPwd}, csrf)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("POST login status = %d body = %s, want 204", resp.StatusCode, body)
	}
	var me dto.Me
	resp, body = doRequest(t, client, http.MethodGet, adminURL+"/console/api/me", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET me status = %d body = %s, want 200", resp.StatusCode, body)
	}
	if err := json.Unmarshal(body, &me); err != nil {
		t.Fatalf("decode Me %q: %v", body, err)
	}
	if !me.MustChange || me.Username != user {
		t.Fatalf("Me = %+v, want username %q with must_change true", me, user)
	}
	if me.Build.Environment != "test" {
		t.Errorf("Me.Build.Environment = %q, want test", me.Build.Environment)
	}

	// Config and schema versions are read live from hs_meta.
	if _, err := pool.Exec(ctx, `INSERT INTO hs_meta (key, value) VALUES
		('config_version', '5'), ('schema_version', '3')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`); err != nil {
		t.Fatalf("seed hs_meta versions: %v", err)
	}
	_, body = doRequest(t, client, http.MethodGet, adminURL+"/console/api/me", nil, nil)
	if err := json.Unmarshal(body, &me); err != nil {
		t.Fatalf("decode Me after meta update %q: %v", body, err)
	}
	if me.Build.ConfigVersion != 5 || me.Build.SchemaVersion != 3 {
		t.Errorf("Me.Build versions = %d/%d, want 5/3 (live read)", me.Build.ConfigVersion, me.Build.SchemaVersion)
	}

	// Other endpoints are forbidden until the initial password is changed.
	resp, body = doRequest(t, client, http.MethodGet, adminURL+"/console/api/overview?range=24h", nil, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("GET overview before credentials change status = %d body = %s, want 403", resp.StatusCode, body)
	}
	var errBody dto.ErrorBody
	if err := json.Unmarshal(body, &errBody); err != nil {
		t.Fatalf("decode ErrorBody %q: %v", body, err)
	}
	if errBody.Error.Code != "forbidden" || errBody.Error.Message != "change the initial password" {
		t.Errorf("403 body = %+v, want forbidden/change the initial password", errBody)
	}

	newPassword := "changed-password-12345"
	resp, body = doRequest(t, client, http.MethodPost, adminURL+"/console/api/credentials",
		dto.CredentialsRequest{CurrentPassword: initialPwd, NewPassword: newPassword}, csrf)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("POST credentials status = %d body = %s, want 204", resp.StatusCode, body)
	}
	_, body = doRequest(t, client, http.MethodGet, adminURL+"/console/api/me", nil, nil)
	if err := json.Unmarshal(body, &me); err != nil {
		t.Fatalf("decode Me after credentials change %q: %v", body, err)
	}
	if me.MustChange {
		t.Error("Me.MustChange = true after credentials change, want false")
	}

	// Register one spoke through ops so SpokeDetail has a spoke to read.
	op := ops.New(pool, ops.Options{Clock: clock.Real{}})
	if _, err := op.CreateSpoke(ctx, "admin", dto.NewSpokeRequest{ID: "store-detail", Zone: "east"}, ""); err != nil {
		t.Fatalf("ops.CreateSpoke store-detail: %v", err)
	}

	getEndpoints := []struct {
		name string
		path string
		new  func() any
	}{
		{"overview", "/console/api/overview?range=24h", func() any { return &dto.Overview{} }},
		{"performance", "/console/api/performance?range=24h", func() any { return &dto.Performance{} }},
		{"spokes", "/console/api/spokes", func() any { return &dto.SpokesPage{} }},
		{"spoke detail", "/console/api/spokes/store-detail", func() any { return &dto.SpokeDetail{} }},
		{"errors", "/console/api/errors", func() any { return &dto.ErrorsPage{} }},
		{"conflicts", "/console/api/conflicts", func() any { return &dto.ConflictsPage{} }},
		{"config", "/console/api/config", func() any { return &dto.ConfigState{} }},
		{"settings", "/console/api/settings", func() any { return &dto.SettingsView{} }},
	}
	for _, tc := range getEndpoints {
		t.Run("GET "+tc.name, func(t *testing.T) {
			resp, body := doRequest(t, client, http.MethodGet, adminURL+tc.path, nil, nil)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("GET %s status = %d body = %s, want 200", tc.path, resp.StatusCode, body)
			}
			if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
				t.Errorf("GET %s Content-Type = %q, want application/json", tc.path, ct)
			}
			if err := json.Unmarshal(body, tc.new()); err != nil {
				t.Fatalf("decode %s %q: %v", tc.path, body, err)
			}
		})
	}

	// Create a spoke through the console API and check its token authenticates
	// against /v1/hello on the public listener.
	resp, body = doRequest(t, client, http.MethodPost, adminURL+"/console/api/spokes",
		dto.NewSpokeRequest{ID: "store-new", Zone: "east"}, csrf)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /console/api/spokes status = %d body = %s, want 201", resp.StatusCode, body)
	}
	var created dto.NewSpokeResult
	if err := json.Unmarshal(body, &created); err != nil {
		t.Fatalf("decode NewSpokeResult %q: %v", body, err)
	}
	if created.ID != "store-new" || created.Token == "" {
		t.Fatalf("NewSpokeResult = %+v, want id store-new with token", created)
	}
	helloReq := wire.HelloRequest{
		NodeID:        "store-new",
		AgentVersion:  "test",
		SchemaVersion: 3,
		ConfigVersion: 5,
		Clock:         time.Now().UTC(),
		Lag:           map[string]wire.LagInfo{},
	}
	resp, body = doRequest(t, &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}},
		http.MethodPost, pubURL+"/v1/hello", helloReq,
		map[string]string{
			"Authorization": "Bearer " + created.Token,
			"X-Node-Id":     "store-new",
		})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/hello with new token status = %d body = %s, want 200", resp.StatusCode, body)
	}

	client.CloseIdleConnections()
	stopConsoleHub(t, cancel, done)

	// Restart with the same database: no second initial-credentials line and
	// the changed password still works.
	stderrPath2 := t.TempDir() + "/stderr-2.log"
	restore1()
	restore2 := swapStderrForTest(t, stderrPath2)
	t.Cleanup(restore2)
	logBuf2 := &syncBuffer{}
	logger2 := slog.New(slog.NewJSONHandler(logBuf2, &slog.HandlerOptions{Level: slog.LevelDebug}))

	pubAddr2, admAddr2, cancel2, done2 := launchConsoleHub(t, cfg, logger2)
	adminURL2 := "http://" + admAddr2
	client2 := newConsoleClient()
	waitAdminUp(t, client2, adminURL2)

	if data, err := os.ReadFile(stderrPath2); err != nil {
		t.Fatalf("read second stderr: %v", err)
	} else if strings.Contains(string(data), "hubsync console: initial login") {
		t.Fatalf("restart logged initial credentials again: %q", string(data))
	}
	if strings.Contains(logBuf2.String(), "console: initial credentials generated") {
		t.Fatalf("restart logged initial credentials WARN again: %s", logBuf2.String())
	}

	resp, body = doRequest(t, client2, http.MethodPost, adminURL2+"/console/api/login",
		dto.LoginRequest{Username: user, Password: newPassword}, csrf)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("restart login with changed password status = %d body = %s, want 204", resp.StatusCode, body)
	}
	resp, body = doRequest(t, client2, http.MethodGet, adminURL2+"/console/api/me", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("restart GET me status = %d body = %s, want 200", resp.StatusCode, body)
	}
	if err := json.Unmarshal(body, &me); err != nil {
		t.Fatalf("restart decode Me %q: %v", body, err)
	}
	if me.MustChange {
		t.Error("restart Me.MustChange = true, want false")
	}
	_ = pubAddr2

	// Six wrong-password attempts: the sixth answers 429 with Retry-After.
	badClient := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	for i := 0; i < 5; i++ {
		resp, body = doRequest(t, badClient, http.MethodPost, adminURL2+"/console/api/login",
			dto.LoginRequest{Username: user, Password: "definitely-wrong-password"}, csrf)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("wrong login %d status = %d body = %s, want 401", i+1, resp.StatusCode, body)
		}
	}
	resp, body = doRequest(t, badClient, http.MethodPost, adminURL2+"/console/api/login",
		dto.LoginRequest{Username: user, Password: "definitely-wrong-password"}, csrf)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("sixth wrong login status = %d body = %s, want 429", resp.StatusCode, body)
	}
	if ra := resp.Header.Get("Retry-After"); ra == "" {
		t.Error("429 response missing Retry-After header")
	}
	if err := json.Unmarshal(body, &errBody); err != nil {
		t.Fatalf("decode 429 body %q: %v", body, err)
	}
	if errBody.Error.Code != "busy" {
		t.Errorf("429 body code = %q, want busy", errBody.Error.Code)
	}

	client2.CloseIdleConnections()
	stopConsoleHub(t, cancel2, done2)
}

func TestConsoleWire_HubConsoleOwnListenPlaintextWarns(t *testing.T) {
	pool := testutil.NewDB(t)
	cfg := newConsoleTestConfig(testutil.DSN(t, pool))

	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve console port: %v", err)
	}
	consoleAddr := probe.Addr().String()
	_ = probe.Close()
	cfg.Hub.Console.Listen = consoleAddr

	stderrPath := t.TempDir() + "/stderr-own.log"
	restore := swapStderrForTest(t, stderrPath)
	defer restore()
	logBuf := &syncBuffer{}
	logger := slog.New(slog.NewJSONHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	_, admAddr, cancel, done := launchConsoleHub(t, cfg, logger)
	adminURL := "http://" + admAddr
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}

	// Wait for the own console listener to answer.
	consoleURL := "http://" + consoleAddr
	deadline := time.Now().Add(15 * time.Second)
	for {
		resp, err := client.Get(consoleURL + "/console/")
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK && strings.Contains(string(body), "Hubsync console is not built") {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("console listener %s did not serve /console/: %v", consoleURL, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	waitAdminUp(t, client, adminURL)

	if !strings.Contains(logBuf.String(), "credentials travel in clear unless behind a TLS proxy") {
		t.Errorf("missing plaintext console warning in logs: %s", logBuf.String())
	}

	noRedirect := &http.Client{
		Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	for _, path := range []string{"/", "/console/"} {
		resp, _ := doRequest(t, noRedirect, http.MethodGet, adminURL+path, nil, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("admin %s status = %d, want 404 when console.listen is set", path, resp.StatusCode)
		}
	}
	resp, _ := doRequest(t, noRedirect, http.MethodGet, adminURL+"/healthz", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Errorf("admin /healthz status = %d, want 200", resp.StatusCode)
	}
	client.CloseIdleConnections()
	stopConsoleHub(t, cancel, done)
}
