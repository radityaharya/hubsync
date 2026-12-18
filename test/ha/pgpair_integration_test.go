//go:build integration

package ha

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/admin"
	"hubsync/internal/db"
	"hubsync/internal/syncconf"
)

// haSyncYAML is the minimal two-channel configuration used by the HA tests:
// catalog is hub -> spoke and trading is spoke -> hub.
const haSyncYAML = `version: 1
channels:
  catalog:
    priority: 10
    reserved_workers: 2
  trading:
    priority: 20
    reserved_workers: 8
tables:
  public.product:
    channel: catalog
    capture: row
  public.price:
    channel: catalog
    capture: row
  public.sale:
    channel: trading
    capture: row
routes:
  - tables: [public.product]
    flows: [hub->store]
  - tables: [public.price]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target"
  - tables: [public.sale]
    flows: [store->hub]
`

var haSchemaDDL = []string{
	`CREATE TABLE public.product (
		product_id int    PRIMARY KEY,
		sku        text   NOT NULL,
		name       text   NOT NULL
	)`,
	`CREATE TABLE public.price (
		store_id   text   NOT NULL,
		product_id int    NOT NULL,
		amount     bigint NOT NULL,
		PRIMARY KEY (store_id, product_id)
	)`,
	`CREATE TABLE public.sale (
		site_id text   NOT NULL,
		sale_id bigint NOT NULL,
		total   bigint NOT NULL,
		qty     int    NOT NULL,
		PRIMARY KEY (site_id, sale_id)
	)`,
}

var haCaptureTables = []string{"public.product", "public.price", "public.sale"}

const (
	// Below the Linux ephemeral range (32768..60999): an outbound socket can
	// hold a port in that range for minutes (TIME_WAIT), and the restarted hub
	// must bind the same address again.
	haDefaultPortBase = 29930
	haDefaultPG       = "18"
	haHubDBName       = "hubsync"
	haStore1          = "store1"
	haStore2          = "store2"
	haReplUser        = "repl"
	haReplPassword    = "repl"
)

// haPair owns a dockerised streaming-replication pair (primary + physical
// standby) used only by the HA integration tests. Postgres major version
// follows HS_PG_VERSION (default 18, the same image major as
// scripts/itest-shared.sh). Replication is asynchronous: synchronous_commit is
// on locally, no synchronous_standby_names, so a kill can lose hub-origin WAL
// that never reached the standby.
type haPair struct {
	t           testing.TB
	basePort    int
	image       string
	network     string
	volume      string
	primaryName string
	standbyName string

	primaryAdminDSN  string
	standbyAdminDSN  string
	primaryHubDSN    string
	standbyHubDSN    string
	primaryKilled    bool
	standbyStarted   bool
	cleanupCompleted bool
}

func haEnvPositiveInt(t testing.TB, key string, def int) int {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		t.Fatalf("%s=%q is not a positive integer", key, raw)
	}
	return n
}

func haPGVersion() string {
	if v := strings.TrimSpace(os.Getenv("HS_PG_VERSION")); v != "" {
		return v
	}
	return haDefaultPG
}

func haDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func runDocker(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // test harness invokes the docker CLI with fixed arguments
	var out strings.Builder
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("docker %s: %w: %s",
			strings.Join(args, " "), err, strings.TrimSpace(out.String()))
	}
	return strings.TrimSpace(out.String()), nil
}

func haDocker(t testing.TB, timeout time.Duration, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out, err := runDocker(ctx, args...)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return out
}

// startHAPair starts the primary container and returns the pair. The standby
// is cloned later with cloneStandby, after the hub database has been
// bootstrapped, so the physical base backup includes all hub control state.
func startHAPair(t *testing.T) *haPair {
	t.Helper()
	base := haEnvPositiveInt(t, "HS_HA_PORT_BASE", haDefaultPortBase)
	if base < 1024 || base+3 > 65535 {
		t.Fatalf("HS_HA_PORT_BASE=%d must leave ports %d..%d usable", base, base, base+3)
	}
	p := &haPair{
		t:           t,
		basePort:    base,
		image:       "postgres:" + haPGVersion() + "-alpine",
		network:     fmt.Sprintf("hubsync-ha-%d", base),
		volume:      fmt.Sprintf("hubsync-ha-%d-standby-data", base),
		primaryName: fmt.Sprintf("hubsync-ha-%d-primary", base),
		standbyName: fmt.Sprintf("hubsync-ha-%d-standby", base),
	}
	host := "127.0.0.1"
	p.primaryAdminDSN = fmt.Sprintf("postgres://postgres:postgres@%s:%d/postgres?sslmode=disable", host, base)
	p.standbyAdminDSN = fmt.Sprintf("postgres://postgres:postgres@%s:%d/postgres?sslmode=disable", host, base+1)
	p.primaryHubDSN = fmt.Sprintf("postgres://postgres:postgres@%s:%d/%s?sslmode=disable", host, base, haHubDBName)
	p.standbyHubDSN = fmt.Sprintf("postgres://postgres:postgres@%s:%d/%s?sslmode=disable", host, base+1, haHubDBName)

	t.Cleanup(p.cleanup)
	haDocker(t, 5*time.Minute, "network", "create", p.network)
	haDocker(t, 5*time.Minute, "volume", "create", p.volume)

	p.runContainer(p.primaryName, 8*time.Minute,
		"--network", p.network,
		"--network-alias", "primary",
		"-p", fmt.Sprintf("127.0.0.1:%d:5432", base),
		"-e", "POSTGRES_USER=postgres",
		"-e", "POSTGRES_PASSWORD=postgres",
		"-e", "POSTGRES_DB=postgres",
		"-e", "PGDATA=/pgdata",
		p.image,
		"-c", "wal_level=replica",
		"-c", "max_wal_senders=10",
		"-c", "max_replication_slots=4",
		"-c", "wal_keep_size=256MB",
		"-c", "listen_addresses=*",
		"-c", "hot_standby=on",
		"-c", "max_connections=200",
		"-c", "fsync=off",
		"-c", "full_page_writes=off",
	)

	haWaitFor(t, 6*time.Minute, "primary postgres ready", func(ctx context.Context) (bool, string, error) {
		conn, err := pgx.Connect(ctx, p.primaryAdminDSN)
		if err != nil {
			return false, err.Error(), nil
		}
		defer func() { _ = conn.Close(context.Background()) }()
		var one int
		if err := conn.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
			return false, err.Error(), nil
		}
		return one == 1, "", nil
	})

	// Replication role and pg_hba: the official image initializes the cluster
	// with password auth from the host, but only local replication lines.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, p.primaryAdminDSN)
	if err != nil {
		t.Fatalf("connect primary admin: %v", err)
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(
		"CREATE ROLE %s WITH REPLICATION LOGIN PASSWORD '%s'", haReplUser, haReplPassword)); err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("create replication role: %v", err)
	}
	if _, err := conn.Exec(ctx, "SELECT pg_reload_conf()"); err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("reload primary config: %v", err)
	}
	_ = conn.Close(ctx)
	haDocker(t, 2*time.Minute, "exec", p.primaryName, "sh", "-c",
		fmt.Sprintf("printf '\\nhost replication %s 0.0.0.0/0 scram-sha-256\\nhost all all 0.0.0.0/0 scram-sha-256\\n' >> /pgdata/pg_hba.conf",
			haReplUser))
	conn, err = pgx.Connect(ctx, p.primaryAdminDSN)
	if err != nil {
		t.Fatalf("reconnect primary admin: %v", err)
	}
	if _, err := conn.Exec(ctx, "SELECT pg_reload_conf()"); err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("reload primary pg_hba: %v", err)
	}
	_ = conn.Close(ctx)
	return p
}

// runContainer starts a detached container. If docker-proxy fails with
// "address already in use" (another process holds a port, for example a
// custom HS_HA_PORT_BASE inside the ephemeral range), remove the
// half-created container and retry until the timeout.
func (p *haPair) runContainer(name string, timeout time.Duration, args ...string) {
	t := p.t
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Until(deadline))
		out, err := runDocker(ctx, append([]string{"run", "-d", "--name", name}, args...)...)
		cancel()
		if err == nil {
			return
		}
		msg := err.Error() + " " + out
		if !strings.Contains(msg, "address already in use") || !time.Now().Add(time.Second).Before(deadline) {
			t.Fatalf("%v", err)
		}
		rmCtx, cancelRm := context.WithTimeout(context.Background(), 30*time.Second)
		_, _ = runDocker(rmCtx, "rm", "-f", name)
		cancelRm()
		time.Sleep(time.Second)
	}
}

func (p *haPair) cleanup() {
	if p.cleanupCompleted {
		return
	}
	p.cleanupCompleted = true
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	for _, c := range []string{p.standbyName, p.primaryName} {
		_, _ = runDocker(ctx, "rm", "-f", c)
	}
	_, _ = runDocker(ctx, "volume", "rm", "-f", p.volume)
	_, _ = runDocker(ctx, "network", "rm", p.network)
}

// bootstrapHub creates and initializes the hub database on the primary and
// registers the spokes. It must run before cloneStandby so the base backup
// contains the full hub control state, node tokens and sync configuration.
func (p *haPair) bootstrapHub(spokeIDs []string) map[string]string {
	t := p.t
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	adminConn, err := pgx.Connect(ctx, p.primaryAdminDSN)
	if err != nil {
		t.Fatalf("connect primary admin: %v", err)
	}
	if _, err := adminConn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{haHubDBName}.Sanitize()); err != nil {
		_ = adminConn.Close(ctx)
		t.Fatalf("create hub database: %v", err)
	}
	_ = adminConn.Close(ctx)

	pool, err := db.NewPool(ctx, p.primaryHubDSN, db.PoolOptions{Logger: haDiscardLogger()})
	if err != nil {
		t.Fatalf("open hub database: %v", err)
	}
	defer pool.Close()

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("migrate hub: %v", err)
	}
	if err := admin.Init(ctx, pool, admin.InitOptions{NodeID: "hub", NodeGroup: "hub"}); err != nil {
		t.Fatalf("admin init hub: %v", err)
	}
	for _, ddl := range haSchemaDDL {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			t.Fatalf("create hub schema: %v", err)
		}
	}
	file, err := syncconf.Parse([]byte(haSyncYAML))
	if err != nil {
		t.Fatalf("parse sync config: %v", err)
	}
	if _, err := admin.Apply(ctx, pool, file, admin.ApplyOptions{Confirm: true}); err != nil {
		t.Fatalf("apply sync config: %v", err)
	}
	inst := admin.NewCaptureInstaller(pool)
	for _, table := range haCaptureTables {
		if err := inst.Install(ctx, table); err != nil {
			t.Fatalf("install hub capture on %s: %v", table, err)
		}
	}
	tokens := make(map[string]string, len(spokeIDs))
	for _, id := range spokeIDs {
		token, err := admin.RegisterNode(ctx, pool, id, "store", rand.Reader)
		if err != nil {
			t.Fatalf("register %s on hub: %v", id, err)
		}
		tokens[id] = token
	}
	if _, err := pool.Exec(ctx,
		`UPDATE hs_node SET status = 'active' WHERE node_group = 'store' AND node_id = ANY($1)`, spokeIDs); err != nil {
		t.Fatalf("activate spokes on hub: %v", err)
	}
	return tokens
}

// cloneStandby runs pg_basebackup into the standby volume and starts the
// physical standby. Async streaming: no synchronous_standby_names is set.
func (p *haPair) cloneStandby() {
	t := p.t
	t.Helper()
	if p.standbyStarted {
		t.Fatal("standby already started")
	}

	seed := strings.Join([]string{
		"set -e",
		"chown postgres:postgres /pgdata",
		"if command -v su-exec >/dev/null 2>&1; then RUNAS='su-exec postgres'; else RUNAS='gosu postgres'; fi",
		"eval \"$RUNAS pg_basebackup -h primary -p 5432 -U " + haReplUser + " -D /pgdata -Fp -Xs -R -P\"",
		"printf \"\\nprimary_conninfo = 'host=primary port=5432 user=" + haReplUser + " password=" + haReplPassword + " application_name=standby'\\n\" >> /pgdata/postgresql.auto.conf",
	}, "; ")
	haDocker(t, 10*time.Minute,
		"run", "--rm", "--user", "0:0",
		"--network", p.network,
		"-v", p.volume+":/pgdata",
		"-e", "PGPASSWORD="+haReplPassword,
		"--entrypoint", "sh",
		p.image,
		"-c", seed,
	)

	p.runContainer(p.standbyName, 8*time.Minute,
		"--network", p.network,
		"--network-alias", "standby",
		"-p", fmt.Sprintf("127.0.0.1:%d:5432", p.basePort+1),
		"-v", p.volume+":/pgdata",
		"-e", "PGDATA=/pgdata",
		p.image,
		"-c", "listen_addresses=*",
		"-c", "hot_standby=on",
		"-c", "max_connections=200",
		"-c", "fsync=off",
		"-c", "full_page_writes=off",
	)
	p.standbyStarted = true

	haWaitFor(t, 6*time.Minute, "standby in recovery and streaming", func(ctx context.Context) (bool, string, error) {
		conn, err := pgx.Connect(ctx, p.standbyAdminDSN)
		if err != nil {
			return false, err.Error(), nil
		}
		defer func() { _ = conn.Close(context.Background()) }()
		var inRecovery bool
		if err := conn.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery); err != nil {
			return false, err.Error(), nil
		}
		if !inRecovery {
			return false, "standby not in recovery", nil
		}
		var receiver string
		if err := conn.QueryRow(ctx, "SELECT coalesce((SELECT status FROM pg_stat_wal_receiver), '')").Scan(&receiver); err != nil {
			return false, err.Error(), nil
		}
		return receiver == "streaming", "wal receiver status=" + receiver, nil
	})
}

func (p *haPair) primaryLSN(ctx context.Context) (string, error) {
	conn, err := pgx.Connect(ctx, p.primaryAdminDSN)
	if err != nil {
		return "", fmt.Errorf("connect primary admin: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var lsn string
	if err := conn.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&lsn); err != nil {
		return "", fmt.Errorf("primary lsn: %w", err)
	}
	return lsn, nil
}

// waitReplicated waits until the standby's replayed LSN is at least target.
func (p *haPair) waitReplicated(t testing.TB, timeout time.Duration, target string) {
	t.Helper()
	haWaitFor(t, timeout, "standby replayed "+target, func(ctx context.Context) (bool, string, error) {
		conn, err := pgx.Connect(ctx, p.standbyAdminDSN)
		if err != nil {
			return false, err.Error(), nil
		}
		defer func() { _ = conn.Close(context.Background()) }()
		var ok bool
		if err := conn.QueryRow(ctx, "SELECT coalesce(pg_last_wal_replay_lsn() >= $1::pg_lsn, false)", target).Scan(&ok); err != nil {
			return false, err.Error(), nil
		}
		if ok {
			return true, "", nil
		}
		var replayed string
		if err := conn.QueryRow(ctx, "SELECT coalesce(pg_last_wal_replay_lsn()::text, '')").Scan(&replayed); err != nil {
			return false, err.Error(), nil
		}
		return false, "replayed=" + replayed + " target=" + target, nil
	})
}

// syncReplication captures the primary's current LSN and waits for the
// standby to replay it.
func (p *haPair) syncReplication(t testing.TB, timeout time.Duration) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	target, err := p.primaryLSN(ctx)
	if err != nil {
		t.Fatalf("read primary lsn: %v", err)
	}
	p.waitReplicated(t, timeout, target)
	return target
}

type haTableLock struct {
	conn *pgx.Conn
	tx   pgx.Tx
}

func (l *haTableLock) close() {
	if l == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = l.tx.Rollback(ctx)
	_ = l.conn.Close(ctx)
}

// lockSyncedTables holds ACCESS EXCLUSIVE locks on every synced table on the
// primary. It waits for in-flight applies to finish and then prevents any
// synced-table transaction from committing, so once syncReplication catches
// the current LSN, all committed data is on the standby and later spoke
// writes remain unacked in the spokes' outboxes for resend after failover.
func (p *haPair) lockSyncedTables() *haTableLock {
	t := p.t
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, p.primaryHubDSN)
	if err != nil {
		t.Fatalf("connect primary hub db for lock: %v", err)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("begin lock tx: %v", err)
	}
	if _, err := tx.Exec(ctx,
		`LOCK TABLE public.product, public.price, public.sale IN ACCESS EXCLUSIVE MODE`); err != nil {
		_ = tx.Rollback(ctx)
		_ = conn.Close(ctx)
		t.Fatalf("lock synced tables: %v", err)
	}
	lock := &haTableLock{conn: conn, tx: tx}
	t.Cleanup(lock.close)
	return lock
}

func (p *haPair) killPrimary() {
	t := p.t
	t.Helper()
	if p.primaryKilled {
		t.Fatal("primary already killed")
	}
	p.primaryKilled = true
	haDocker(t, time.Minute, "kill", p.primaryName)
	haWaitFor(t, 2*time.Minute, "primary container stopped", func(ctx context.Context) (bool, string, error) {
		out, err := runDocker(ctx, "inspect", "-f", "{{.State.Running}}", p.primaryName)
		if err != nil {
			return false, err.Error(), nil
		}
		return strings.TrimSpace(out) == "false", "running=" + strings.TrimSpace(out), nil
	})
}

// promote promotes the standby using SELECT pg_promote() and waits until it
// accepts writes as a primary.
func (p *haPair) promote() {
	t := p.t
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, p.standbyAdminDSN)
	if err != nil {
		t.Fatalf("connect standby admin: %v", err)
	}
	var promoted bool
	if err := conn.QueryRow(ctx, "SELECT pg_promote(true, 120)").Scan(&promoted); err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("pg_promote: %v", err)
	}
	if !promoted {
		_ = conn.Close(ctx)
		t.Fatal("pg_promote returned false")
	}
	_ = conn.Close(ctx)
	haWaitFor(t, 2*time.Minute, "standby promoted", func(ctx context.Context) (bool, string, error) {
		conn, err := pgx.Connect(ctx, p.standbyAdminDSN)
		if err != nil {
			return false, err.Error(), nil
		}
		defer func() { _ = conn.Close(context.Background()) }()
		var inRecovery bool
		if err := conn.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery); err != nil {
			return false, err.Error(), nil
		}
		return !inRecovery, "still in recovery", nil
	})

	pool, err := db.NewPool(ctx, p.standbyHubDSN, db.PoolOptions{Logger: haDiscardLogger()})
	if err != nil {
		t.Fatalf("open promoted hub database: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("ping promoted hub database: %v", err)
	}
	pool.Close()
}
