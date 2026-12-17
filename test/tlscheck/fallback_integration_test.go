//go:build integration

package tlscheck

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/testutil"
)

// runAgentLoop runs agent.Run (hello loop, retries) with a very short retry
// sleep until the returned stop function is called. Its log goes to the
// returned buffer.
func runAgentLoop(t testing.TB, pool *pgxpool.Pool, hubURL, caFile, token string) (a *agent.Agent, logs *syncBuf, stop func()) {
	t.Helper()
	client, err := agent.NewHTTPClient(caFile)
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	logs = &syncBuf{}
	a, err = agent.New(agent.Options{
		NodeID:       "store1",
		HubURL:       hubURL,
		Token:        token,
		HTTPClient:   client,
		Pool:         pool,
		Sleeper:      fastSleeper{d: 50 * time.Millisecond},
		Logger:       slog.New(slog.NewTextHandler(logs, nil)),
		Version:      "test",
		PollInterval: 50 * time.Millisecond,
		Registry:     prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("agent loop: %v", err)
				}
			case <-time.After(20 * time.Second):
				t.Error("agent loop did not stop")
			}
			client.CloseIdleConnections()
		})
	}
	t.Cleanup(stop)
	return a, logs, stop
}

// TestTTLS4_AgentNeverFallsBackToPlaintext runs the agent's retry loop against a
// hub that fails TLS verification in every way and asserts that every connection
// the hub side sees starts with a TLS handshake (first byte 0x16): the agent
// retries over TLS and never sends a plaintext HTTP request.
func TestTTLS4_AgentNeverFallsBackToPlaintext(t *testing.T) {
	hubPool, _ := hubDB(t)
	tok := registerNode(t, hubPool, "store1")
	spokePool := newSpokeDB(t, "store1")
	dir := t.TempDir()
	root := newRoot(t, "root")
	rootFile := writeFile(t, dir, "root.pem", root.certPEM(), 0o644)
	inter := root.newIntermediate(t, "inter")

	tests := []struct {
		name      string
		serve     func() *spyListener // returns the spy; the hub is started on it
		hubScheme string
		ca        string
		want      string
	}{
		{name: "self-signed hub cert, no tls_ca_file", hubScheme: "https", ca: "", want: "unknown authority",
			serve: func() *spyListener { return tlsSpy(t, hubPool, selfSigned(t, leafSpec{}), true) }},
		{name: "expired hub cert", hubScheme: "https", ca: rootFile, want: "expired or is not yet valid",
			serve: func() *spyListener {
				return tlsSpy(t, hubPool, root.issue(t, leafSpec{notBefore: ago(48), notAfter: ago(1)}), true)
			}},
		{name: "wrong SAN", hubScheme: "https", ca: rootFile, want: "certificate is valid for 10.0.0.1, not 127.0.0.1",
			serve: func() *spyListener {
				return tlsSpy(t, hubPool, root.issue(t, leafSpec{dns: []string{"other.example"}, ips: []net.IP{net.ParseIP("10.0.0.1")}}), true)
			}},
		{name: "intermediate not served", hubScheme: "https", ca: rootFile, want: "unknown authority",
			serve: func() *spyListener { return tlsSpy(t, hubPool, inter.issue(t, leafSpec{}), false) }},
		{name: "https URL against a plaintext hub", hubScheme: "https", ca: "", want: "server gave HTTP response to HTTPS client",
			serve: func() *spyListener {
				spy := &spyListener{Listener: listen(t)}
				startHubServer(t, hubPool, spy, nil)
				return spy
			}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			spy := tc.serve()
			before := lastSeen(t, hubPool, "store1")
			_, logs, stop := runAgentLoop(t, spokePool, tc.hubScheme+"://"+spy.Addr().String(), tc.ca, tok)
			waitFor(t, 20*time.Second, "several agent retries", func() (bool, string) {
				n, _, _, _ := spy.counts()
				return n >= 4, "connections so far: " + strconv.Itoa(n)
			})
			stop()
			accepted, tlsFirst, plaintext, firsts := spy.counts()
			if plaintext != 0 {
				t.Errorf("%d of %d connections began with plaintext bytes %v: the agent fell back to plaintext", plaintext, accepted, firsts)
			}
			if tlsFirst == 0 {
				t.Errorf("no connection began with a TLS handshake record (accepted %d)", accepted)
			}
			mustContain(t, "agent log", logs.String(), tc.want)
			if !lastSeen(t, hubPool, "store1").Equal(before) {
				t.Error("hub recorded a hello over a connection that must have failed")
			}
		})
	}
}

// tlsSpy serves a real hub on a spying listener.
func tlsSpy(t testing.TB, pool *pgxpool.Pool, b *bundle, withChain bool) *spyListener {
	t.Helper()
	spy := &spyListener{Listener: listen(t)}
	startHubServer(t, pool, spy, serverConfig(b, withChain))
	return spy
}

// TestTTLS4b_AgentRefusesHTTPSToHTTPRedirect: a hub, proxy or middlebox that
// answers an https request with a redirect to http:// must not make the agent
// resend the request (and its bearer token) in plaintext.
func TestTTLS4b_AgentRefusesHTTPSToHTTPRedirect(t *testing.T) {
	root := newRoot(t, "root")
	dir := t.TempDir()
	rootFile := writeFile(t, dir, "root.pem", root.certPEM(), 0o644)

	for _, code := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var plainHits atomic.Int32
			var sawAuth atomic.Bool
			plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				plainHits.Add(1)
				if r.Header.Get("Authorization") != "" {
					sawAuth.Store(true)
				}
				_, _ = io.WriteString(w, "{}")
			}))
			defer plain.Close()

			secure := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, plain.URL+r.URL.Path, code) //nolint:gosec // the redirect to a plaintext URL is the thing under test
			}))
			secure.TLS = serverConfig(root.issue(t, leafSpec{}), true)
			secure.StartTLS()
			defer secure.Close()

			err := helloOnce(t, secure.URL, rootFile, "secret-token")
			if err == nil {
				t.Error("hello succeeded through an https->http redirect")
			}
			if n := plainHits.Load(); n != 0 {
				t.Errorf("plaintext server received %d request(s) (bearer token seen: %v): the agent followed an https->http redirect", n, sawAuth.Load())
			}
		})
	}
}

// ---- spoke fixture ----------------------------------------------------------------

const saleDDL = `CREATE TABLE public.sale (
	site_id int NOT NULL,
	sale_id bigint NOT NULL,
	total   numeric(20,6) NOT NULL,
	note    text,
	PRIMARY KEY (site_id, sale_id)
)`

func mustExec(t testing.TB, p *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := p.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

// newSpokeDB makes a migrated spoke database with its own node row.
func newSpokeDB(t testing.TB, nodeID string) *pgxpool.Pool {
	t.Helper()
	p := testutil.NewMigratedDB(t, nodeID)
	mustExec(t, p, insertNodeSQL, nodeID, "store", nil, "active")
	return p
}

// registerSale registers channel trading and public.sale (row capture) on a node.
func registerSale(t testing.TB, p *pgxpool.Pool) {
	t.Helper()
	mustExec(t, p, saleDDL)
	mustExec(t, p, `INSERT INTO hs_channel (channel, priority) VALUES ('trading', 20) ON CONFLICT DO NOTHING`)
	mustExec(t, p, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.sale', 'trading', 'row', ARRAY['site_id','sale_id'])`)
	// The hub applies only tables routed from the pushing group to hub (D-037.1).
	mustExec(t, p, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.sale', 'store', 'hub')`)
}

func installCapture(t testing.TB, p *pgxpool.Pool) {
	t.Helper()
	if err := admin.NewCaptureInstaller(p).Install(context.Background(), "public.sale"); err != nil {
		t.Fatalf("capture install: %v", err)
	}
}

func countRows(t testing.TB, p *pgxpool.Pool, q string) int64 {
	t.Helper()
	var n int64
	if err := p.QueryRow(context.Background(), q).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func saleDigest(t testing.TB, p *pgxpool.Pool) (int64, string) {
	t.Helper()
	var n int64
	var sum string
	if err := p.QueryRow(context.Background(), `SELECT count(*), coalesce(md5(string_agg(to_jsonb(s)::text, '|' ORDER BY site_id, sale_id)), '')
		FROM public.sale s`).Scan(&n, &sum); err != nil {
		t.Fatal(err)
	}
	return n, sum
}

// TestTTLS6_OutboxKeptAndDrainedWhenCertIsFixed: while the hub's certificate is
// untrusted the agent keeps retrying, the spoke keeps capturing into hs_outbox and
// loses nothing; when the hub is restarted with a good certificate the same agent
// instance (no restart) pushes the backlog and the hub converges.
func TestTTLS6_OutboxKeptAndDrainedWhenCertIsFixed(t *testing.T) {
	hubPool, _ := hubDB(t)
	tok := registerNode(t, hubPool, "store1")
	spoke := newSpokeDB(t, "store1")
	registerSale(t, hubPool)
	registerSale(t, spoke)
	installCapture(t, spoke)
	mustExec(t, hubPool, `UPDATE hs_node SET status = 'active' WHERE node_id = 'store1'`)

	dir := t.TempDir()
	root := newRoot(t, "root")
	rootFile := writeFile(t, dir, "root.pem", root.certPEM(), 0o644)

	// Phase 1: the hub presents a self-signed certificate the agent does not trust.
	ln := listen(t)
	addr := ln.Addr().String()
	bad := startHubServer(t, hubPool, ln, serverConfig(selfSigned(t, leafSpec{}), true))
	a, logs, _ := runAgentLoop(t, spoke, "https://"+addr, rootFile, tok)
	waitFor(t, 20*time.Second, "the agent to report the untrusted certificate", func() (bool, string) {
		return strings.Contains(logs.String(), "x509: certificate signed by unknown authority"), logs.String()
	})
	mustExec(t, spoke, `INSERT INTO public.sale VALUES (1, 1, 10.5, 'a'), (1, 2, 20.25, 'b')`)
	mustExec(t, spoke, `INSERT INTO public.sale VALUES (1, 3, 30, 'c')`)
	time.Sleep(1500 * time.Millisecond) // several failed attempts with the data waiting
	if n := countRows(t, spoke, `SELECT count(*) FROM hs_outbox`); n == 0 {
		t.Fatal("spoke outbox is empty while the hub is unreachable: captured rows were not kept")
	}
	if n, _ := saleDigest(t, hubPool); n != 0 {
		t.Fatalf("hub has %d sale rows although no TLS connection could have succeeded", n)
	}
	if _, _, ok := a.LastHello(); ok {
		t.Fatal("agent reports a successful hello with an untrusted hub certificate")
	}
	if n := countRows(t, hubPool, `SELECT count(*) FROM hs_applied_batch`); n != 0 {
		t.Fatalf("hub applied %d batches over a failing TLS connection", n)
	}

	// Phase 2: "fix the certificate": restart the hub on the same address with a
	// certificate issued by the CA the agent trusts. The agent is not restarted.
	bad.stop(t)
	var ln2 net.Listener
	waitFor(t, 10*time.Second, "the old port to be free", func() (bool, string) {
		var err error
		ln2, err = net.Listen("tcp", addr)
		if err != nil {
			return false, err.Error()
		}
		return true, ""
	})
	startHubServer(t, hubPool, ln2, serverConfig(root.issue(t, leafSpec{}), true))
	waitFor(t, 60*time.Second, "the backlog to reach the hub", func() (bool, string) {
		sn, ss := saleDigest(t, spoke)
		hn, hs := saleDigest(t, hubPool)
		return sn == 3 && hn == 3 && ss == hs, "spoke " + strconv.FormatInt(sn, 10) + " rows, hub " + strconv.FormatInt(hn, 10) + " rows"
	})
	if _, _, ok := a.LastHello(); !ok {
		t.Error("agent never reported a successful hello after the certificate was fixed")
	}
	if sn, _ := saleDigest(t, spoke); sn != 3 {
		t.Errorf("spoke lost rows: %d, want 3", sn)
	}
}
