//go:build smoke

package smoke

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	composeFile   = "../../deploy/docker-compose.yml"
	tlsCertFile   = "../../deploy/secrets/tls.crt"
	projectName   = "hubsync-smoke"
	hubBaseURL    = "https://127.0.0.1:18443"
	store1Admin   = "http://127.0.0.1:19091"
	store2Admin   = "http://127.0.0.1:19092"
	smokeTimeout  = 5 * time.Minute
	pollInterval  = 250 * time.Millisecond
	stackServices = "pg-hub pg-store1 pg-store2 hub-1 hub-2 lb toxiproxy"
	allServices   = "pg-hub pg-store1 pg-store2 hub-1 hub-2 lb toxiproxy agent-store1 agent-store2"
)

type composeCmd struct {
	file    string
	project string
}

func (c composeCmd) args(args ...string) []string {
	base := []string{"compose", "-f", c.file, "-p", c.project}
	return append(base, args...)
}

func (c composeCmd) run(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", c.args(args...)...) //nolint:gosec // docker CLI with test-controlled compose arguments
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("docker %s: %w\n%s", strings.Join(c.args(args...), " "), err, out)
	}
	return string(out), nil
}

func newCompose() composeCmd {
	return composeCmd{file: composeFile, project: projectName}
}

type smokeStack struct {
	comp  composeCmd
	tls   *http.Client
	plain *http.Client
}

var (
	stackOnce   sync.Once
	sharedStack *smokeStack
	stackErr    error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if os.Getenv("SMOKE_KEEP") == "1" {
		if code == 0 {
			fmt.Fprintf(os.Stderr, "SMOKE_KEEP=1: leaving compose stack %s running\n", projectName)
		}
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
		if out, err := newCompose().run(ctx, "down", "-v"); err != nil {
			fmt.Fprintf(os.Stderr, "compose down -v: %v\n%s", err, out)
		}
		cancel()
	}
	os.Exit(code)
}

// getStack brings the shared Compose stack up once (full registration flow from
// the runbooks) and returns it to every scenario. A failing test dumps service
// logs into test/smoke/out/ (relative "out" from the package directory).
func getStack(t *testing.T) *smokeStack {
	t.Helper()
	stackOnce.Do(func() {
		sharedStack, stackErr = bringUpStack()
	})
	if stackErr != nil {
		// bringUpStack returns no stack on failure; dump logs through a fresh
		// compose handle so the failing service's output is kept.
		ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
		dumpLogs(t, ctx, newCompose())
		cancel()
		t.Fatalf("bring up smoke stack: %v", stackErr)
	}
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
		defer cancel()
		dumpLogs(t, ctx, sharedStack.comp)
	})
	return sharedStack
}

func bringUpStack() (*smokeStack, error) {
	comp := newCompose()
	// Stays under the CI job budget so a stuck bring-up fails with logs
	// instead of the job being cancelled.
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	// 1. Start the databases only. They run the seed schemas on first start.
	if out, err := runUpRetry(ctx, comp, "300", "pg-hub", "pg-store1", "pg-store2"); err != nil {
		return nil, fmt.Errorf("compose up databases: %w\n%s", err, out)
	}

	// 2. Initialise every node database once, before any process opens its
	// connection pool, so the ALTER DATABASE hubsync.* settings are visible.
	for _, svc := range []string{"hub-1", "agent-store1", "agent-store2"} {
		out, err := comp.run(ctx, "run", "--rm", "--no-deps", "-T", svc, "admin", "init")
		if err != nil {
			return nil, fmt.Errorf("admin init %s: %w\n%s", svc, err, out)
		}
	}

	// 3. Bring up the hubs, load balancer and fault proxy.
	if out, err := runUpRetry(ctx, comp, "300", "hub-1", "hub-2", "lb", "toxiproxy"); err != nil {
		return nil, fmt.Errorf("compose up stack: %w\n%s", err, out)
	}
	if err := waitForSQL(ctx, comp, "pg-hub",
		`SELECT count(*) FROM hs_node WHERE node_id = 'hub'`, "1"); err != nil {
		return nil, fmt.Errorf("wait hub self node row: %w", err)
	}

	// 4. Register the two spoke nodes with the checked-in tokens.
	for _, node := range []string{"store1", "store2"} {
		exists, err := querySQL(ctx, comp, "pg-hub",
			fmt.Sprintf(`SELECT count(*) FROM hs_node WHERE node_id = '%s'`, node))
		if err != nil {
			return nil, fmt.Errorf("check node %s: %w", node, err)
		}
		if strings.TrimSpace(exists) == "0" {
			out, err := execHubsync(ctx, comp, "hub-1",
				"admin", "node", "register",
				"--node", node, "--group", "store",
				"--token-file", fmt.Sprintf("/etc/hubsync/secrets/%s.token", node),
			)
			if err != nil {
				return nil, fmt.Errorf("register %s: %w\n%s", node, err, out)
			}
		}
	}

	// 5. Apply the declarative sync config from deploy/sync.yaml on the hub.
	// --confirm acknowledges the store-targeting routes; it is a no-op when the
	// file is already applied. Capture on the hub is manual because the hub
	// does not run the agent config sync loop.
	if out, err := execHubsync(ctx, comp, "hub-1",
		"admin", "apply", "-f", "/etc/hubsync/sync.yaml", "--confirm"); err != nil {
		return nil, fmt.Errorf("admin apply sync.yaml: %w\n%s", err, out)
	}
	if out, err := execHubsync(ctx, comp, "hub-1", "admin", "capture", "install", "--all"); err != nil {
		return nil, fmt.Errorf("admin capture install --all on hub: %w\n%s", err, out)
	}

	// 6. Wait for the hub to be ready through lb, then start the agents.
	hubClient, err := buildHubClient()
	if err != nil {
		return nil, err
	}
	plain := &http.Client{Timeout: 5 * time.Second}
	if err := pollHTTP(ctx, hubClient, hubBaseURL+"/healthz", http.StatusOK); err != nil {
		return nil, fmt.Errorf("hub /healthz through lb: %w", err)
	}
	if err := pollHTTP(ctx, hubClient, hubBaseURL+"/readyz", http.StatusOK); err != nil {
		return nil, fmt.Errorf("hub /readyz through lb: %w", err)
	}
	if out, err := comp.run(ctx, "up", "-d", "--wait", "--wait-timeout", "300", "agent-store1", "agent-store2"); err != nil {
		return nil, fmt.Errorf("compose up agents: %w\n%s", err, out)
	}

	// 7. Both agents must complete /hello and report ready on their admin
	// listeners.
	if err := pollHTTP(ctx, plain, store1Admin+"/readyz", http.StatusOK); err != nil {
		return nil, fmt.Errorf("agent-store1 /readyz: %w", err)
	}
	if err := pollHTTP(ctx, plain, store2Admin+"/readyz", http.StatusOK); err != nil {
		return nil, fmt.Errorf("agent-store2 /readyz: %w", err)
	}
	if err := waitForSQL(ctx, comp, "pg-hub",
		`SELECT count(*) FROM hs_node WHERE node_id IN ('store1','store2') AND last_seen IS NOT NULL`, "2"); err != nil {
		return nil, fmt.Errorf("wait last_seen for both agents: %w", err)
	}

	// 8. Let both spokes finish their initial load, fetch the sync config,
	// reconcile capture triggers and become active.
	if err := waitForSQL(ctx, comp, "pg-hub",
		`SELECT count(*) FROM hs_node WHERE node_id IN ('store1','store2') AND status = 'active'`, "2"); err != nil {
		return nil, fmt.Errorf("wait active spokes: %w", err)
	}
	cfgVer, err := querySQL(ctx, comp, "pg-hub",
		`SELECT value FROM hs_meta WHERE key = 'config_version'`)
	if err != nil {
		return nil, fmt.Errorf("read hub config_version: %w", err)
	}
	cfgVer = strings.TrimSpace(cfgVer)
	wantConfig := fmt.Sprintf("%s|10|4", cfgVer)
	for _, svc := range []string{"pg-store1", "pg-store2"} {
		if err := waitForSQL(ctx, comp, svc,
			`SELECT coalesce((SELECT value FROM hs_meta WHERE key = 'config_version'), '') || '|' ||
			        (SELECT count(*) FROM hs_table) || '|' || (SELECT count(*) FROM hs_channel)`,
			wantConfig); err != nil {
			return nil, fmt.Errorf("wait config sync on %s: %w", svc, err)
		}
	}
	for _, svc := range []string{"hub-1", "agent-store1", "agent-store2"} {
		if err := waitExecOK(ctx, comp, svc, "/hubsync", "admin", "capture", "verify"); err != nil {
			return nil, fmt.Errorf("capture verify on %s: %w", svc, err)
		}
	}
	for _, svc := range []string{"pg-store1", "pg-store2"} {
		if err := waitForSQL(ctx, comp, svc, `SELECT count(*) FROM product`, "3"); err != nil {
			return nil, fmt.Errorf("wait initial product load on %s: %w", svc, err)
		}
	}

	return &smokeStack{comp: comp, tls: hubClient, plain: plain}, nil
}

func runUpRetry(ctx context.Context, comp composeCmd, waitTimeout string, services ...string) (string, error) {
	args := append([]string{"up", "-d", "--wait", "--wait-timeout", waitTimeout}, services...)
	var lastOut string
	var lastErr error
	for attempt := 0; attempt < 6; attempt++ {
		out, err := comp.run(ctx, args...)
		if err == nil {
			return out, nil
		}
		lastOut, lastErr = out, err
		if !portConflict(err, out) {
			return out, err
		}
		select {
		case <-ctx.Done():
			return lastOut, lastErr
		case <-time.After(10 * time.Second):
		}
	}
	return lastOut, lastErr
}

func portConflict(err error, out string) bool {
	text := strings.ToLower(out + " " + err.Error())
	return strings.Contains(text, "port is already allocated") ||
		strings.Contains(text, "address already in use")
}

func execHubsync(ctx context.Context, comp composeCmd, service string, args ...string) (string, error) {
	full := append([]string{"exec", "-T", service, "/hubsync"}, args...)
	return comp.run(ctx, full...)
}

func waitExecOK(ctx context.Context, comp composeCmd, service string, args ...string) error {
	var last string
	for {
		if ctx.Err() != nil {
			return fmt.Errorf("timeout waiting for %s %s: %s", service, strings.Join(args, " "), last)
		}
		out, err := comp.run(ctx, append([]string{"exec", "-T", service}, args...)...)
		if err == nil {
			return nil
		}
		last = strings.TrimSpace(out + " " + err.Error())
		select {
		case <-ctx.Done():
			return fmt.Errorf("timeout waiting for %s %s: %s", service, strings.Join(args, " "), last)
		case <-time.After(pollInterval):
		}
	}
}

func buildHubClient() (*http.Client, error) {
	pemData, err := os.ReadFile(tlsCertFile)
	if err != nil {
		return nil, fmt.Errorf("read dev TLS cert %s: %w", tlsCertFile, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pemData) {
		return nil, fmt.Errorf("parse dev TLS cert %s: no certificates found", tlsCertFile)
	}
	tr := &http.Transport{
		Proxy: nil,
		TLSClientConfig: &tls.Config{
			RootCAs:    roots,
			ServerName: "lb",
			MinVersion: tls.VersionTLS12,
		},
	}
	return &http.Client{Transport: tr, Timeout: 5 * time.Second}, nil
}

func newHubClient(t *testing.T) *http.Client {
	t.Helper()
	c, err := buildHubClient()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func pollHTTP(ctx context.Context, client *http.Client, url string, want int) error {
	var last string
	for {
		if ctx.Err() != nil {
			return fmt.Errorf("timeout waiting for %s: %s", url, last)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return fmt.Errorf("build request %s: %w", url, err)
		}
		resp, err := client.Do(req)
		if err != nil {
			last = err.Error()
		} else {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			_ = resp.Body.Close()
			if resp.StatusCode == want {
				return nil
			}
			last = fmt.Sprintf("status %d body %q", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("timeout waiting for %s: %s", url, last)
		case <-time.After(pollInterval):
		}
	}
}

func querySQL(ctx context.Context, comp composeCmd, service, sql string) (string, error) {
	out, err := comp.run(ctx, "exec", "-T", service, "psql", "-U", "postgres", "-d", "postgres", "-tAc", sql)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

func execSQL(ctx context.Context, comp composeCmd, service, sql string) (string, error) {
	out, err := comp.run(ctx, "exec", "-T", service, "psql", "-U", "postgres", "-d", "postgres",
		"-v", "ON_ERROR_STOP=1", "-c", sql)
	if err != nil {
		return out, fmt.Errorf("psql %s: %w", service, err)
	}
	return out, nil
}

func waitForSQL(ctx context.Context, comp composeCmd, service, sql, want string) error {
	_, err := waitForSQLMatch(ctx, comp, service, sql, pollInterval, func(got string) bool {
		return strings.TrimSpace(got) == want
	})
	return err
}

func waitForSQLMatch(ctx context.Context, comp composeCmd, service, sql string, interval time.Duration, match func(string) bool) (string, error) {
	var last string
	for {
		if ctx.Err() != nil {
			return last, fmt.Errorf("timeout waiting for SQL on %s %q (last %q)", service, sql, last)
		}
		got, err := querySQL(ctx, comp, service, sql)
		if err == nil {
			last = got
			if match(got) {
				return got, nil
			}
		} else {
			last = err.Error()
		}
		select {
		case <-ctx.Done():
			return last, fmt.Errorf("timeout waiting for SQL on %s %q (last %q)", service, sql, last)
		case <-time.After(interval):
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

func parseCount(raw string) (int64, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse count %q: %w", raw, err)
	}
	return n, nil
}

func dumpLogs(t *testing.T, ctx context.Context, comp composeCmd) {
	t.Helper()
	outDir := "out"
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Logf("create log dir %s: %v", outDir, err)
		return
	}
	for _, service := range strings.Fields(allServices) {
		out, err := comp.run(ctx, "logs", "--no-color", "--timestamps", service)
		if err != nil && out == "" {
			out = fmt.Sprintf("failed to fetch logs: %v\n", err)
		}
		path := filepath.Join(outDir, service+".log")
		if err := os.WriteFile(path, []byte(out), 0o644); err != nil {
			t.Logf("write %s: %v", path, err)
		}
	}
	if ps, err := comp.run(ctx, "ps"); err == nil {
		_ = os.WriteFile(filepath.Join(outDir, "compose-ps.log"), []byte(ps), 0o644)
	}
	t.Logf("dumped service logs to %s", outDir)
}
