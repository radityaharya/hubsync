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
	smokeTimeout  = 3 * time.Minute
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
	cmd := exec.CommandContext(ctx, "docker", c.args(args...)...)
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

func TestSmoke1_StackHealthAndHello(t *testing.T) {
	comp := newCompose()
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		if t.Failed() {
			dumpLogs(t, cleanupCtx, comp)
		}
		if os.Getenv("SMOKE_KEEP") == "1" {
			t.Logf("SMOKE_KEEP=1: leaving compose stack %s running", projectName)
			return
		}
		if _, err := comp.run(cleanupCtx, "down", "-v"); err != nil {
			t.Logf("compose down: %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), smokeTimeout)
	defer cancel()

	// 1. Bring up the data stores, hubs, load balancer and fault proxy first.
	// Agents start only after the nodes are registered, because an early hello
	// gets a 401 and waits five minutes before retrying.
	upArgs := append([]string{"up", "-d", "--wait", "--wait-timeout", "170"}, strings.Fields(stackServices)...)
	if out, err := comp.run(ctx, upArgs...); err != nil {
		t.Fatalf("compose up stack: %v\n%s", err, out)
	}

	// 2. Wait for hub migrations (hs_node table) and the hub's own row.
	if err := waitForSQL(ctx, comp, "pg-hub",
		`SELECT count(*) FROM hs_node WHERE node_id = 'hub'`, "1"); err != nil {
		t.Fatalf("wait hub self node row: %v", err)
	}

	// 3. Register store1 and store2 with the checked-in tokens.
	for _, node := range []string{"store1", "store2"} {
		exists, err := querySQL(ctx, comp, "pg-hub",
			fmt.Sprintf(`SELECT count(*) FROM hs_node WHERE node_id = '%s'`, node))
		if err != nil {
			t.Fatalf("check node %s: %v", node, err)
		}
		if strings.TrimSpace(exists) == "0" {
			out, err := comp.run(ctx, "exec", "-T", "hub-1", "/hubsync",
				"admin", "node", "register",
				"--node", node, "--group", "store",
				"--token-file", fmt.Sprintf("/etc/hubsync/secrets/%s.token", node),
			)
			if err != nil {
				t.Fatalf("register %s: %v\n%s", node, err, out)
			}
		}
	}

	// 4. Wait for the hub to be ready through lb, then start the agents.
	tlsClient := newHubClient(t)
	if err := pollHTTP(ctx, tlsClient, hubBaseURL+"/healthz", http.StatusOK); err != nil {
		t.Fatalf("hub /healthz through lb: %v", err)
	}
	if err := pollHTTP(ctx, tlsClient, hubBaseURL+"/readyz", http.StatusOK); err != nil {
		t.Fatalf("hub /readyz through lb: %v", err)
	}
	if out, err := comp.run(ctx, "up", "-d", "--wait", "--wait-timeout", "60", "agent-store1", "agent-store2"); err != nil {
		t.Fatalf("compose up agents: %v\n%s", err, out)
	}

	// 5. Both agents must complete /hello and report ready on their admin listener.
	plainClient := &http.Client{Timeout: 5 * time.Second}
	if err := pollHTTP(ctx, plainClient, store1Admin+"/readyz", http.StatusOK); err != nil {
		t.Fatalf("agent-store1 /readyz: %v", err)
	}
	if err := pollHTTP(ctx, plainClient, store2Admin+"/readyz", http.StatusOK); err != nil {
		t.Fatalf("agent-store2 /readyz: %v", err)
	}

	// 6. The hub must have recorded last_seen for both agents.
	if err := waitForSQL(ctx, comp, "pg-hub",
		`SELECT count(*) FROM hs_node WHERE node_id IN ('store1','store2') AND last_seen IS NOT NULL`, "2"); err != nil {
		t.Fatalf("wait last_seen for both agents: %v", err)
	}

	// 7. Exercise the checksum comparison harness against live node databases.
	// hs_channel is empty on every node in M0, so all three must agree.
	nodeChecksums := make(map[string]map[string]tableChecksum)
	for node, service := range map[string]string{
		"hub": "pg-hub", "store1": "pg-store1", "store2": "pg-store2",
	} {
		raw, err := querySQL(ctx, comp, service,
			`SELECT count(*) || '|' || md5(COALESCE(string_agg(row_to_json(c)::text, E'\n' ORDER BY channel), '')) FROM hs_channel c`)
		if err != nil {
			t.Fatalf("checksum hs_channel on %s: %v", node, err)
		}
		parts := strings.Split(strings.TrimSpace(raw), "|")
		if len(parts) != 2 {
			t.Fatalf("checksum %s output %q: want count|md5", node, raw)
		}
		count, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			t.Fatalf("checksum %s count %q: %v", node, parts[0], err)
		}
		nodeChecksums[node] = map[string]tableChecksum{
			"hs_channel": {RowCount: count, MD5: parts[1]},
		}
	}
	if mismatches := compareChecksums(nodeChecksums); len(mismatches) != 0 {
		t.Fatalf("checksum mismatches across nodes: %v", mismatches)
	}
}

// TestSmoke2_SaleAppearsOnHub checks that a sale inserted on store1 reaches the hub within 30s.
func TestSmoke2_SaleAppearsOnHub(t *testing.T) { t.Skip("pending M1..M3") }

// TestSmoke3_PriceChangeOnlyStore2 checks that a store2 price change on the hub reaches only store2.
func TestSmoke3_PriceChangeOnlyStore2(t *testing.T) { t.Skip("pending M1..M3") }

// TestSmoke4_StocktakeAppliedWhole checks that a 10,000-line stocktake and its adjustments apply as one transaction.
func TestSmoke4_StocktakeAppliedWhole(t *testing.T) { t.Skip("pending M1..M3") }

// TestSmoke5_SharedCustomerConverges checks LWW convergence and the loser recorded in hs_conflict_log.
func TestSmoke5_SharedCustomerConverges(t *testing.T) { t.Skip("pending M1..M3") }

// TestSmoke6_LinkCutCatchesUp checks that a 30s toxiproxy cut on store1 loses no writes after restore.
func TestSmoke6_LinkCutCatchesUp(t *testing.T) { t.Skip("pending M1..M3") }

// TestSmoke7_HubKillNoLossNoDuplicate checks that killing hub-1 mid-batch loses and duplicates nothing.
func TestSmoke7_HubKillNoLossNoDuplicate(t *testing.T) { t.Skip("pending M1..M3") }

// TestSmoke8_CrossNodeChecksums checks that row counts and per-table checksums match on every node.
func TestSmoke8_CrossNodeChecksums(t *testing.T) { t.Skip("pending M1..M3") }

func newHubClient(t *testing.T) *http.Client {
	t.Helper()
	pemData, err := os.ReadFile(tlsCertFile)
	if err != nil {
		t.Fatalf("read dev TLS cert %s: %v", tlsCertFile, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pemData) {
		t.Fatalf("parse dev TLS cert %s: no certificates found", tlsCertFile)
	}
	tr := &http.Transport{
		Proxy: nil,
		TLSClientConfig: &tls.Config{
			RootCAs:    roots,
			ServerName: "lb",
			MinVersion: tls.VersionTLS12,
		},
	}
	return &http.Client{Transport: tr, Timeout: 5 * time.Second}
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

func waitForSQL(ctx context.Context, comp composeCmd, service, sql, want string) error {
	var last string
	for {
		if ctx.Err() != nil {
			return fmt.Errorf("timeout waiting for SQL %q = %q (last %q)", sql, want, last)
		}
		got, err := querySQL(ctx, comp, service, sql)
		if err == nil {
			last = got
			if got == want {
				return nil
			}
		} else {
			last = err.Error()
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("timeout waiting for SQL %q = %q (last %q)", sql, want, last)
		case <-time.After(pollInterval):
		}
	}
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
