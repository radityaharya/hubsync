package sim

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/hub"
	"hubsync/internal/syncconf"
)

const (
	simDefaultSpokes   = 3
	simDefaultOps      = 20
	simDefaultDuration = 10 * time.Minute
	simPollInterval    = 25 * time.Millisecond
	simQuiesceTimeout  = 60 * time.Second
	// An injected drop or a hub restart can leave the target agent in
	// exponential full-jitter backoff (1s, then up to 2s, then up to 4s), during
	// which its channel workers issue no requests. The window is wide enough
	// for the triggered spoke write to reach the transport after that backoff.
	simFaultWait    = 5 * time.Second
	simReadyTimeout = 60 * time.Second
)

// DBConfig configures RunDB, the real-Postgres simulator.
type DBConfig struct {
	Seed           Seed
	Spokes         int           // number of spokes; <= 0 means 3
	SimDuration    time.Duration // simulated duration hint; default 10m
	WorkloadOps    int           // generated operations; <= 0 means 20
	QuiesceTimeout time.Duration // default 60s real time
	MinFiredRatio  float64       // minimum fired/planned fault ratio; default 0.75
	Out            io.Writer     // progress + failure report; default io.Discard
	DSN            string        // server DSN; empty reads HS_PG_DSN
}

func normalizeDBConfig(cfg DBConfig) (DBConfig, error) {
	if cfg.Spokes <= 0 {
		cfg.Spokes = simDefaultSpokes
	}
	if cfg.SimDuration <= 0 {
		cfg.SimDuration = simDefaultDuration
	}
	if cfg.WorkloadOps <= 0 {
		cfg.WorkloadOps = simDefaultOps
	}
	if cfg.QuiesceTimeout <= 0 {
		cfg.QuiesceTimeout = simQuiesceTimeout
	}
	if cfg.MinFiredRatio <= 0 {
		cfg.MinFiredRatio = DefaultMinFiredRatio
	}
	if cfg.Out == nil {
		cfg.Out = io.Discard
	}
	if cfg.DSN == "" {
		cfg.DSN = os.Getenv("HS_PG_DSN")
	}
	if cfg.DSN == "" {
		return DBConfig{}, errors.New("postgres DSN required (set DBConfig.DSN or HS_PG_DSN)")
	}
	return cfg, nil
}

type managedAgent struct {
	nodeID string
	token  string
	pool   *pgxpool.Pool
	hubURL string
	ft     *faultTransport

	mu      sync.Mutex
	current *agent.Agent
	cancel  context.CancelFunc
	done    chan error
	client  *http.Client
	running bool
	runs    int
}

type partitionRestart struct {
	target int
	record int
	ops    int
}

type dbEnv struct {
	cfg       DBConfig
	world     *World
	adminDSN  string
	createdMu sync.Mutex
	created   []string
	hub       *hub.Server
	hubCancel context.CancelFunc
	hubDone   chan error
	hubPub    net.Listener
	hubAdm    net.Listener
	hubURL    string
	agents    []*managedAgent

	partitionRestarts    map[int][]partitionRestart
	holdMu               sync.Mutex
	heldTxs              []heldTx
	asyncWG              sync.WaitGroup
	asyncMu              sync.Mutex
	asyncErrs            []error
	faults               FaultReport
	faultWait            time.Duration
	disableFaultFallback bool
	faultPlanOverride    []faultPlan
	triggerSeq           int
}

type heldTx struct {
	tx        pgx.Tx
	releaseAt int
	recordIdx int
	nodeID    string
	xid       int64
}

func newDBEnv(cfg DBConfig) (*dbEnv, error) {
	norm, err := normalizeDBConfig(cfg)
	if err != nil {
		return nil, err
	}
	w := NewWorld(Config{
		Seed:        norm.Seed,
		Spokes:      norm.Spokes,
		SimDuration: norm.SimDuration,
		Out:         norm.Out,
	})
	return &dbEnv{
		cfg:               norm,
		world:             w,
		adminDSN:          norm.DSN,
		partitionRestarts: make(map[int][]partitionRestart),
		faultWait:         simFaultWait,
	}, nil
}

// RunDB runs one seeded simulation against real Postgres: it provisions a hub
// and cfg.Spokes spoke databases, installs capture and routes, starts an
// in-process hub and agents, runs the seeded workload with injected faults,
// waits for quiescence (bounded real time), checks the invariants and reports
// which planned faults actually fired.
func RunDB(ctx context.Context, cfg DBConfig) Result {
	if cfg.Out == nil {
		cfg.Out = io.Discard
	}
	res := Result{Seed: cfg.Seed}
	_, _ = fmt.Fprintf(cfg.Out, "seed=%d\n", cfg.Seed)

	if err := ctx.Err(); err != nil {
		res.Err = fmt.Errorf("sim: seed %d: %w", cfg.Seed, err)
		return res
	}
	env, err := newDBEnv(cfg)
	if err != nil {
		res.Err = fmt.Errorf("sim: seed %d: %w", cfg.Seed, err)
		return res
	}
	return runDBEnv(ctx, env, res)
}

func runDBEnv(ctx context.Context, env *dbEnv, res Result) Result {
	res.Seed = env.cfg.Seed
	defer env.cleanup()

	if err := env.prepare(ctx); err != nil {
		res.Err = fmt.Errorf("sim: seed %d: %w", env.cfg.Seed, err)
		return res
	}
	if err := env.runWorkload(ctx); err != nil {
		res.Err = fmt.Errorf("sim: seed %d: %w", env.cfg.Seed, err)
		return res
	}
	qv, qerr := env.quiesce(ctx, env.cfg.QuiesceTimeout)
	if qerr != nil {
		res.Err = fmt.Errorf("sim: seed %d: %w", env.cfg.Seed, qerr)
		return res
	}
	vs, verr := checkInvariants(ctx, env.world, Invariants())
	if qv != nil {
		vs = append([]Violation{*qv}, vs...)
	}
	vs = append(vs, env.faultViolations()...)
	res.Violations = vs
	if verr != nil {
		res.Err = fmt.Errorf("sim: seed %d: %w", env.cfg.Seed, verr)
	}
	env.fillFaultResult(&res)
	for _, v := range vs {
		_, _ = fmt.Fprintf(env.cfg.Out, "FAIL seed=%d invariant=%s: %s\n", env.cfg.Seed, v.Invariant, v.Detail)
	}
	_, _ = fmt.Fprintln(env.cfg.Out, env.faultSummaryLine())
	return res
}

func (e *dbEnv) faultViolations() []Violation {
	return e.faults.CoverageViolations(e.cfg.MinFiredRatio)
}

func (e *dbEnv) fillFaultResult(res *Result) {
	res.FaultsFired = e.faults.Fired()
	res.FaultsPlanned = e.faults.Planned()
	res.FaultsMissed = e.faults.MissedKinds()
	res.Faults = append([]FaultRecord(nil), e.faults.Records...)
}

func (e *dbEnv) faultSummaryLine() string {
	return e.faults.SummaryLine(e.cfg.Seed)
}

func discardSimLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

const simSchemaProductDDL = `CREATE TABLE public.product (
	product_id int PRIMARY KEY,
	sku        text NOT NULL,
	name       text NOT NULL
)`

const simSchemaPriceDDL = `CREATE TABLE public.price (
	store_id   text NOT NULL,
	product_id int NOT NULL,
	amount     bigint NOT NULL,
	PRIMARY KEY (store_id, product_id)
)`

const simSchemaSaleDDL = `CREATE TABLE public.sale (
	site_id    text NOT NULL,
	sale_id    bigint NOT NULL,
	total      bigint NOT NULL,
	qty        int NOT NULL,
	PRIMARY KEY (site_id, sale_id)
)`

const simSchemaCustomerDDL = `CREATE TABLE public.customer (
	customer_id bigint PRIMARY KEY,
	name        text NOT NULL,
	updated_at  timestamptz NOT NULL,
	updated_by  text NOT NULL,
	deleted_at  timestamptz
)`

const simSchemaStocktakeDDL = `CREATE TABLE public.stocktake (
	store_id     text NOT NULL,
	stocktake_id bigint NOT NULL,
	status       text NOT NULL CHECK (status IN ('counting','posted','cancelled')),
	started_at   timestamptz NOT NULL DEFAULT now(),
	posted_at    timestamptz,
	PRIMARY KEY (store_id, stocktake_id)
)`

const simSchemaStocktakeLineDDL = `CREATE TABLE public.stocktake_line (
	store_id     text NOT NULL,
	stocktake_id bigint NOT NULL,
	line_no      int NOT NULL,
	item_id      bigint NOT NULL,
	counted_qty  int NOT NULL,
	counted_at   timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (store_id, stocktake_id, line_no),
	FOREIGN KEY (store_id, stocktake_id) REFERENCES public.stocktake (store_id, stocktake_id)
		DEFERRABLE INITIALLY IMMEDIATE
)`

const simSchemaStockAdjustmentDDL = `CREATE TABLE public.stock_adjustment (
	store_id      text NOT NULL,
	stocktake_id  bigint NOT NULL,
	adjustment_no int NOT NULL,
	item_id       bigint NOT NULL,
	qty_delta     int NOT NULL,
	at            timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (store_id, stocktake_id, adjustment_no),
	FOREIGN KEY (store_id, stocktake_id) REFERENCES public.stocktake (store_id, stocktake_id)
		DEFERRABLE INITIALLY IMMEDIATE
)`

const simSyncYAML = `version: 1
channels:
  catalog:
    priority: 10
  trading:
    priority: 20
  shared:
    priority: 30
    reserved_workers: 1
  stocktake:
    priority: 90
    max_rows: 2000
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
  public.customer:
    channel: shared
    capture: row
  public.stocktake:
    channel: stocktake
    capture: row
  public.stocktake_line:
    channel: stocktake
    capture: statement
  public.stock_adjustment:
    channel: stocktake
    capture: statement
routes:
  - tables: [public.product]
    flows: [hub->store]
  - tables: [public.price]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target"
  - tables: [public.sale, public.stocktake, public.stocktake_line, public.stock_adjustment]
    flows: [store->hub]
  - tables: [public.customer]
    flows: [store->hub, hub->store, store->store]
    lww: true
`

var simCaptureTables = []string{
	"public.product", "public.price", "public.sale",
	"public.customer", "public.stocktake", "public.stocktake_line", "public.stock_adjustment",
}

func (e *dbEnv) prepare(ctx context.Context) error {
	type nodeSpec struct {
		id    string
		group string
	}
	specs := make([]nodeSpec, 0, 1+len(e.world.Spokes))
	specs = append(specs, nodeSpec{id: "hub", group: "hub"})
	for _, spoke := range e.world.Spokes {
		specs = append(specs, nodeSpec{id: spoke.ID, group: spoke.Group})
	}
	pools := make([]*pgxpool.Pool, len(specs))
	errs := make([]error, len(specs))
	var wg sync.WaitGroup
	for i, spec := range specs {
		i, spec := i, spec
		wg.Add(1)
		go func() {
			defer wg.Done()
			pools[i], errs[i] = e.createNodeDB(ctx, spec.id, spec.group)
		}()
	}
	wg.Wait()
	e.world.Hub.Pool = pools[0]
	for i, spoke := range e.world.Spokes {
		spoke.Pool = pools[i+1]
	}
	for i, err := range errs {
		if err != nil && pools[i] != nil {
			pools[i].Close()
		}
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("create node database: %w", err)
	}
	hubPool := e.world.Hub.Pool

	tokens := make([]string, len(e.world.Spokes))
	for i, spoke := range e.world.Spokes {
		token, err := admin.RegisterNode(ctx, hubPool, spoke.ID, spoke.Group, crand.Reader)
		if err != nil {
			return fmt.Errorf("register node %s on hub: %w", spoke.ID, err)
		}
		tokens[i] = token
	}

	nodes := e.allNodes()
	for _, node := range nodes {
		if err := createSimSchema(ctx, node.Pool); err != nil {
			return fmt.Errorf("create schema on %s: %w", node.ID, err)
		}
	}
	if err := applySimConfig(ctx, hubPool); err != nil {
		return err
	}
	inst := admin.NewCaptureInstaller(hubPool)
	for _, table := range simCaptureTables {
		if err := inst.Install(ctx, table); err != nil {
			return fmt.Errorf("install hub capture on %s: %w", table, err)
		}
	}
	if err := e.startHub(hubPool); err != nil {
		return err
	}
	for i, spoke := range e.world.Spokes {
		baseClient, err := agent.NewHTTPClient("")
		if err != nil {
			return fmt.Errorf("agent HTTP client: %w", err)
		}
		ft := newFaultTransport(baseClient.Transport)
		baseClient.CloseIdleConnections()
		ma := &managedAgent{
			nodeID: spoke.ID,
			token:  tokens[i],
			pool:   spoke.Pool,
			hubURL: e.hubURL,
			ft:     ft,
		}
		e.agents = append(e.agents, ma)
		if err := e.startAgent(ma); err != nil {
			return err
		}
	}
	return e.waitReady(ctx, simReadyTimeout)
}

func (e *dbEnv) allNodes() []nodeRef {
	nodes := []nodeRef{}
	if e.world != nil && e.world.Hub != nil && e.world.Hub.Pool != nil {
		nodes = append(nodes, nodeRef{ID: e.world.Hub.ID, Group: e.world.Hub.Group, Pool: e.world.Hub.Pool, IsHub: true})
	}
	if e.world != nil {
		for _, s := range e.world.Spokes {
			if s == nil || s.Pool == nil {
				continue
			}
			nodes = append(nodes, nodeRef{ID: s.ID, Group: s.Group, Pool: s.Pool})
		}
	}
	return nodes
}

func (e *dbEnv) createNodeDB(ctx context.Context, nodeID, group string) (*pgxpool.Pool, error) {
	var b [8]byte
	if _, err := crand.Read(b[:]); err != nil {
		return nil, fmt.Errorf("generate database name: %w", err)
	}
	name := "hs_sim_" + hex.EncodeToString(b[:])
	conn, err := pgx.Connect(ctx, e.adminDSN)
	if err != nil {
		return nil, fmt.Errorf("connect admin database: %w", err)
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		_ = conn.Close(ctx)
		return nil, fmt.Errorf("create database %s: %w", name, err)
	}
	_ = conn.Close(ctx)
	e.createdMu.Lock()
	e.created = append(e.created, name)
	e.createdMu.Unlock()

	dsn, err := withDatabaseName(e.adminDSN, name)
	if err != nil {
		return nil, err
	}
	pool, err := db.NewPool(ctx, dsn, db.PoolOptions{Logger: discardSimLogger()})
	if err != nil {
		return nil, fmt.Errorf("open database %s: %w", name, err)
	}
	if err := db.Migrate(ctx, pool, "up"); err != nil {
		pool.Close()
		return nil, fmt.Errorf("migrate database %s: %w", name, err)
	}
	if err := admin.Init(ctx, pool, admin.InitOptions{NodeID: nodeID, NodeGroup: group}); err != nil {
		pool.Close()
		return nil, fmt.Errorf("init database %s: %w", name, err)
	}
	return pool, nil
}

func withDatabaseName(dsn, name string) (string, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return "", fmt.Errorf("parse database DSN: %w", err)
	}
	if u.Scheme == "" {
		return "", errors.New("database DSN must be a URL")
	}
	u.Path = "/" + name
	return u.String(), nil
}

func createSimSchema(ctx context.Context, pool *pgxpool.Pool) error {
	for _, ddl := range []string{
		simSchemaProductDDL, simSchemaPriceDDL, simSchemaSaleDDL,
		simSchemaCustomerDDL, simSchemaStocktakeDDL, simSchemaStocktakeLineDDL, simSchemaStockAdjustmentDDL,
	} {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}

func applySimConfig(ctx context.Context, hubPool *pgxpool.Pool) error {
	file, err := syncconf.Parse([]byte(simSyncYAML))
	if err != nil {
		return fmt.Errorf("parse sim sync config: %w", err)
	}
	if _, err := admin.Apply(ctx, hubPool, file, admin.ApplyOptions{Confirm: true}); err != nil {
		return fmt.Errorf("apply sim sync config: %w", err)
	}
	for _, stmt := range []string{
		`UPDATE hs_table SET pk_cols = ARRAY['product_id'] WHERE table_name = 'public.product'`,
		`UPDATE hs_table SET pk_cols = ARRAY['store_id','product_id'] WHERE table_name = 'public.price'`,
		`UPDATE hs_table SET pk_cols = ARRAY['site_id','sale_id'] WHERE table_name = 'public.sale'`,
		`UPDATE hs_table SET pk_cols = ARRAY['customer_id'] WHERE table_name = 'public.customer'`,
		`UPDATE hs_table SET pk_cols = ARRAY['store_id','stocktake_id'] WHERE table_name = 'public.stocktake'`,
		`UPDATE hs_table SET pk_cols = ARRAY['store_id','stocktake_id','line_no'] WHERE table_name = 'public.stocktake_line'`,
		`UPDATE hs_table SET pk_cols = ARRAY['store_id','stocktake_id','adjustment_no'] WHERE table_name = 'public.stock_adjustment'`,
	} {
		if _, err := hubPool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("set hs_table pk_cols: %w", err)
		}
	}
	return nil
}

func (e *dbEnv) startHub(pool *pgxpool.Pool) error {
	return e.startHubOn(pool, "127.0.0.1:0", "127.0.0.1:0")
}

func listenWithRetry(addr string) (net.Listener, error) {
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	var lastErr error
	for i := 0; i < 40; i++ {
		ln, err := net.Listen("tcp", addr)
		if err == nil {
			return ln, nil
		}
		lastErr = err
		time.Sleep(25 * time.Millisecond)
	}
	return nil, lastErr
}

func (e *dbEnv) startHubOn(pool *pgxpool.Pool, pubAddr, admAddr string) error {
	pub, err := listenWithRetry(pubAddr)
	if err != nil {
		return fmt.Errorf("hub public listen: %w", err)
	}
	adm, err := listenWithRetry(admAddr)
	if err != nil {
		_ = pub.Close()
		return fmt.Errorf("hub admin listen: %w", err)
	}
	srv, err := hub.New(hub.Options{
		NodeID:   "hub",
		Pool:     pool,
		Logger:   discardSimLogger(),
		Version:  "sim",
		Registry: prometheus.NewRegistry(),
	})
	if err != nil {
		_ = pub.Close()
		_ = adm.Close()
		return fmt.Errorf("hub.New: %w", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(runCtx, pub, adm, nil) }()
	e.hub = srv
	e.hubCancel = cancel
	e.hubDone = done
	e.hubPub = pub
	e.hubAdm = adm
	e.hubURL = "http://" + pub.Addr().String()
	return nil
}

// restartHub simulates a hub process restart on the same database: it
// terminates the hub's other database backends (so an apply in flight rolls
// back or loses its connection), stops the in-process hub server and starts a
// fresh one on the same listener addresses so agents reconnect unchanged.
func (e *dbEnv) restartHub(ctx context.Context) error {
	if e.hubPub == nil || e.hubAdm == nil {
		return errors.New("sim: restart hub: hub is not running")
	}
	pubAddr := e.hubPub.Addr().String()
	admAddr := e.hubAdm.Addr().String()
	_, _ = e.world.Hub.Pool.Exec(ctx, `SELECT count(*) FROM (
		SELECT pg_terminate_backend(pid)
		  FROM pg_stat_activity
		 WHERE datname = current_database()
		   AND pid <> pg_backend_pid()
		   AND state <> 'idle'
	) AS terminated`)
	if err := e.stopHub(); err != nil {
		return err
	}
	// Drop any pool connections that the simulated process kill left broken.
	e.world.Hub.Pool.Reset()
	if err := e.startHubOn(e.world.Hub.Pool, pubAddr, admAddr); err != nil {
		return err
	}
	if err := e.waitReady(ctx, simReadyTimeout); err != nil {
		return fmt.Errorf("hub not ready after restart: %w", err)
	}
	return nil
}

func (e *dbEnv) stopHub() error {
	if e.hubCancel == nil {
		return nil
	}
	cancel := e.hubCancel
	done := e.hubDone
	pub, adm := e.hubPub, e.hubAdm
	e.hubCancel = nil
	e.hubDone = nil
	e.hubPub = nil
	e.hubAdm = nil
	cancel()
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	var runErr error
	timedOut := false
	select {
	case runErr = <-done:
	case <-timer.C:
		timedOut = true
	}
	if pub != nil {
		_ = pub.Close()
	}
	if adm != nil {
		_ = adm.Close()
	}
	if timedOut {
		return errors.New("sim: hub did not stop within 20s")
	}
	if runErr != nil {
		return fmt.Errorf("sim: hub.Run: %w", runErr)
	}
	return nil
}

func (e *dbEnv) startAgent(m *managedAgent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.running {
		return nil
	}
	client := &http.Client{Transport: m.ft}
	ag, err := agent.New(agent.Options{
		NodeID:       m.nodeID,
		HubURL:       m.hubURL,
		Token:        m.token,
		HTTPClient:   client,
		Pool:         m.pool,
		Logger:       discardSimLogger(),
		Version:      "sim",
		PollInterval: simPollInterval,
		Registry:     prometheus.NewRegistry(),
	})
	if err != nil {
		return fmt.Errorf("sim: agent %s: %w", m.nodeID, err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ag.Run(runCtx) }()
	m.current = ag
	m.cancel = cancel
	m.done = done
	m.client = client
	m.running = true
	m.runs++
	return nil
}

func (m *managedAgent) isRunning() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.running
}

func (m *managedAgent) runState() (running bool, runs int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.running, m.runs
}

func (e *dbEnv) stopAgent(m *managedAgent) error {
	m.mu.Lock()
	if !m.running {
		m.mu.Unlock()
		return nil
	}
	cancel, done, client := m.cancel, m.done, m.client
	m.current = nil
	m.cancel = nil
	m.done = nil
	m.client = nil
	m.running = false
	m.mu.Unlock()

	cancel()
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	var runErr error
	timedOut := false
	select {
	case runErr = <-done:
	case <-timer.C:
		timedOut = true
	}
	if client != nil {
		client.CloseIdleConnections()
	}
	if timedOut {
		return fmt.Errorf("sim: agent %s did not stop within 15s", m.nodeID)
	}
	if runErr != nil {
		return fmt.Errorf("sim: agent %s run: %w", m.nodeID, runErr)
	}
	return nil
}

func (e *dbEnv) waitReady(ctx context.Context, timeout time.Duration) error {
	deadlineCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var lastDetail string
	for {
		ready, detail, err := e.readyState(deadlineCtx)
		if err == nil && ready {
			return nil
		}
		if err != nil {
			lastDetail = err.Error()
		} else {
			lastDetail = detail
		}
		select {
		case <-deadlineCtx.Done():
			if ctx.Err() != nil {
				return fmt.Errorf("sim: world not ready: %w", ctx.Err())
			}
			return fmt.Errorf("sim: world not ready within %s: %s", timeout, lastDetail)
		case <-ticker.C:
		}
	}
}

func (e *dbEnv) readyState(ctx context.Context) (bool, string, error) {
	hubPool := e.world.Hub.Pool
	var hubVersion int64
	if err := hubPool.QueryRow(ctx, simConfigVersionSQL).Scan(&hubVersion); err != nil {
		return false, "", err
	}
	for _, spoke := range e.world.Spokes {
		var status string
		err := hubPool.QueryRow(ctx, invNodeStatusSQL, spoke.ID).Scan(&status)
		if err != nil {
			return false, "", err
		}
		if status != "active" {
			return false, fmt.Sprintf("node %s status=%s", spoke.ID, status), nil
		}
		var localVersion int64
		if err := spoke.Pool.QueryRow(ctx, simConfigVersionSQL).Scan(&localVersion); err != nil {
			return false, "", err
		}
		if localVersion != hubVersion {
			return false, fmt.Sprintf("node %s config_version=%d want %d", spoke.ID, localVersion, hubVersion), nil
		}
	}
	ctl, err := loadControl(ctx, hubPool)
	if err != nil {
		return false, "", err
	}
	lwwTables := make(map[string]bool)
	for _, r := range ctl.Routes {
		if r.LWW {
			lwwTables[r.Table] = true
		}
	}
	wantCount := int64(0)
	// Count expected capture/touch triggers per registered table from the
	// hub's hs_table mode and enabled LWW routes.
	modeRows, err := hubPool.Query(ctx, simTableModesSQL)
	if err != nil {
		return false, "", err
	}
	modes := make(map[string]string)
	for modeRows.Next() {
		var table, mode string
		if err := modeRows.Scan(&table, &mode); err != nil {
			modeRows.Close()
			return false, "", err
		}
		modes[table] = mode
	}
	if err := modeRows.Err(); err != nil {
		modeRows.Close()
		return false, "", err
	}
	modeRows.Close()
	for table, mode := range modes {
		switch mode {
		case "statement":
			wantCount += 4
		default:
			wantCount += 2
		}
		if lwwTables[table] {
			wantCount += 2
		}
	}
	for _, node := range e.allNodes() {
		var n int64
		if err := node.Pool.QueryRow(ctx, simTriggerCountSQL).Scan(&n); err != nil {
			return false, "", err
		}
		if n < wantCount {
			return false, fmt.Sprintf("node %s has %d capture triggers, want at least %d", node.ID, n, wantCount), nil
		}
	}
	return true, "", nil
}

func (e *dbEnv) runWorkload(ctx context.Context) error {
	ops := GenerateWorkload(e.world, e.cfg.WorkloadOps)
	faults := e.faultPlanOverride
	if faults == nil {
		faults = generateFaultPlan(e.world, ops)
	}
	type scheduledFault struct {
		plan  faultPlan
		index int
	}
	e.faults = FaultReport{Records: make([]FaultRecord, len(faults))}
	faultsAt := make(map[int][]scheduledFault)
	for i, f := range faults {
		e.faults.Records[i] = FaultRecord{
			Kind:   f.Kind,
			AtOp:   f.AtOp,
			Target: f.Target,
			Detail: "planned; not applied",
		}
		faultsAt[f.AtOp] = append(faultsAt[f.AtOp], scheduledFault{plan: f, index: i})
	}
	restartPartition := func(r partitionRestart) error {
		a := e.agents[r.target]
		if err := e.startAgent(a); err != nil {
			return err
		}
		rec := &e.faults.Records[r.record]
		if !a.isRunning() {
			rec.Fired = false
			rec.Detail = fmt.Sprintf("partition: agent %s did not restart", a.nodeID)
			return nil
		}
		rec.Fired = true
		rec.Detail = fmt.Sprintf("partition: agent %s stopped for %d ops then restarted", a.nodeID, r.ops)
		return nil
	}
	var firstErr error
loop:
	for i, op := range ops {
		if err := ctx.Err(); err != nil {
			firstErr = fmt.Errorf("workload: %w", err)
			break
		}
		if restarts, ok := e.partitionRestarts[i]; ok {
			for _, r := range restarts {
				if err := restartPartition(r); err != nil {
					firstErr = err
					break loop
				}
			}
			delete(e.partitionRestarts, i)
		}
		if err := e.releaseHolds(i); err != nil {
			firstErr = fmt.Errorf("release held transaction at op %d: %w", i, err)
			break
		}
		for _, sf := range faultsAt[i] {
			if err := e.applyFault(ctx, sf.plan, sf.index); err != nil {
				rec := &e.faults.Records[sf.index]
				rec.Detail = fmt.Sprintf("%s: failed: %v", sf.plan.Kind, err)
				firstErr = fmt.Errorf("fault %s at op %d: %w", sf.plan.Kind, i, err)
				break loop
			}
		}
		if op.Kind == OpStocktake {
			e.launchStocktake(ctx, i, op)
			continue
		}
		if err := e.executeOp(ctx, op); err != nil {
			firstErr = fmt.Errorf("op %d (%s): %w", i, op.Kind, err)
			break
		}
	}
	var pending []int
	for idx := range e.partitionRestarts {
		pending = append(pending, idx)
	}
	sort.Ints(pending)
	for _, idx := range pending {
		for _, r := range e.partitionRestarts[idx] {
			if err := restartPartition(r); err != nil && firstErr == nil {
				firstErr = fmt.Errorf("restart partition at %d: %w", idx, err)
			}
		}
	}
	e.partitionRestarts = make(map[int][]partitionRestart)
	if err := e.releaseAllHolds(); err != nil && firstErr == nil {
		firstErr = err
	}
	e.asyncWG.Wait()
	if errs := e.takeAsyncErrs(); len(errs) > 0 {
		firstErr = errors.Join(firstErr, errors.Join(errs...))
	}
	for _, a := range e.agents {
		a.ft.disarm()
	}
	return firstErr
}

func (e *dbEnv) applyFault(ctx context.Context, f faultPlan, recIdx int) error {
	rec := &e.faults.Records[recIdx]
	if f.Kind == faultRestartHub {
		start := clock.Real{}.Now()
		if err := e.restartHub(ctx); err != nil {
			return err
		}
		rec.Fired = true
		rec.Detail = fmt.Sprintf("restart_hub: hub restarted, ready after %d ms", clock.Real{}.Now().Sub(start).Milliseconds())
		return nil
	}
	if f.Target < 0 || f.Target >= len(e.agents) {
		rec.Detail = fmt.Sprintf("%s: target %d out of range", f.Kind, f.Target)
		return nil
	}
	wait := e.faultWait
	if wait <= 0 {
		wait = simFaultWait
	}
	switch f.Kind {
	case faultPartition:
		a := e.agents[f.Target]
		if err := e.stopAgent(a); err != nil {
			return err
		}
		if a.isRunning() {
			rec.Detail = fmt.Sprintf("partition: agent %s still running after stop", a.nodeID)
			return nil
		}
		restartAt := f.AtOp + f.PartitionOps
		e.partitionRestarts[restartAt] = append(e.partitionRestarts[restartAt],
			partitionRestart{target: f.Target, record: recIdx, ops: f.PartitionOps})
		rec.Detail = fmt.Sprintf("partition: agent %s stopped at op %d, restart scheduled at op %d",
			a.nodeID, f.AtOp, restartAt)
		if e.world.Clock != nil {
			e.world.Clock.Advance(f.PartitionDuration)
		}
		return nil
	case faultKillRestart:
		return e.killAndRestart(ctx, f.Target, rec, wait)
	case faultDropResponse:
		return e.armAndWait(ctx, f.Target, armedFault{
			mode:       faultModeDropResponse,
			method:     f.Method,
			pathPrefix: f.PathPrefix,
		}, wait, rec)
	case faultDuplicateRequest:
		return e.armAndWait(ctx, f.Target, armedFault{
			mode:       faultModeDuplicateRequest,
			method:     f.Method,
			pathPrefix: f.PathPrefix,
		}, wait, rec)
	case faultCutResponse:
		return e.armAndWait(ctx, f.Target, armedFault{
			mode:       faultModeCutResponse,
			method:     f.Method,
			pathPrefix: f.PathPrefix,
			cutBytes:   f.CutBytes,
		}, wait, rec)
	case faultHoldTx:
		return e.startHeldTx(ctx, f.Target, f.AtOp+f.HoldOps, recIdx)
	case faultAbortAfterCapture:
		return e.abortAfterCapture(ctx, f.Target, f.KeyID, rec)
	default:
		rec.Detail = fmt.Sprintf("%s: unknown fault kind", f.Kind)
		return nil
	}
}

func (e *dbEnv) startHeldTx(ctx context.Context, target, releaseAt, recordIdx int) error {
	a := e.agents[target]
	tx, err := a.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin held transaction on %s: %w", a.nodeID, err)
	}
	var xid int64
	if err := tx.QueryRow(ctx, `SELECT txid_current()`).Scan(&xid); err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		return fmt.Errorf("open held transaction on %s: %w", a.nodeID, err)
	}
	e.holdMu.Lock()
	e.heldTxs = append(e.heldTxs, heldTx{
		tx:        tx,
		releaseAt: releaseAt,
		recordIdx: recordIdx,
		nodeID:    a.nodeID,
		xid:       xid,
	})
	e.holdMu.Unlock()
	rec := &e.faults.Records[recordIdx]
	rec.Detail = fmt.Sprintf("held tx opened on %s (xid %d), release at op %d", a.nodeID, xid, releaseAt)
	return nil
}

func (e *dbEnv) releaseHolds(beforeOp int) error {
	e.holdMu.Lock()
	var release []heldTx
	remaining := e.heldTxs[:0]
	for _, h := range e.heldTxs {
		if h.releaseAt <= beforeOp {
			release = append(release, h)
		} else {
			remaining = append(remaining, h)
		}
	}
	e.heldTxs = remaining
	e.holdMu.Unlock()
	return e.releaseHoldsAt(release, beforeOp)
}

func (e *dbEnv) releaseAllHolds() error {
	e.holdMu.Lock()
	txs := e.heldTxs
	e.heldTxs = nil
	e.holdMu.Unlock()
	if len(txs) == 0 {
		return nil
	}
	return e.releaseHoldsAt(txs, -1)
}

func (e *dbEnv) releaseHoldsAt(txs []heldTx, op int) error {
	var firstErr error
	for _, h := range txs {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := h.tx.Commit(ctx)
		cancel()
		rec := &e.faults.Records[h.recordIdx]
		if err != nil {
			rec.Fired = false
			rec.Detail = fmt.Sprintf("held tx on %s (xid %d) commit failed: %v", h.nodeID, h.xid, err)
			if firstErr == nil {
				firstErr = fmt.Errorf("commit held transaction: %w", err)
			}
			continue
		}
		rec.Fired = true
		if op >= 0 {
			rec.Detail = fmt.Sprintf("held tx opened on %s (xid %d) and released at op %d", h.nodeID, h.xid, op)
		} else {
			rec.Detail = fmt.Sprintf("held tx opened on %s (xid %d) and released at end of workload", h.nodeID, h.xid)
		}
	}
	return firstErr
}

func (e *dbEnv) abortAfterCapture(ctx context.Context, target int, keyID int64, rec *FaultRecord) error {
	pool := e.agents[target].pool
	storeID := e.agents[target].nodeID
	var before int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.hs_outbox`).Scan(&before); err != nil {
		return fmt.Errorf("abort_after_capture: count outbox on %s: %w", storeID, err)
	}
	// A trading transaction: capture runs, then the transaction rolls back.
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin abort sale transaction on %s: %w", storeID, err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO public.sale (site_id, sale_id, total, qty) VALUES ($1, $2, $3, $4)`,
		storeID, keyID, 4242, 2); err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		return fmt.Errorf("capture abort sale on %s: %w", storeID, err)
	}
	var saleRows, saleTxOutbox int64
	var saleXid string
	if err := tx.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&saleXid); err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		return fmt.Errorf("abort_after_capture: read sale txid on %s: %w", storeID, err)
	}
	if err := tx.QueryRow(ctx,
		`SELECT count(*) FROM public.sale WHERE site_id = $1 AND sale_id = $2`,
		storeID, keyID).Scan(&saleRows); err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		return fmt.Errorf("abort_after_capture: read sale row on %s: %w", storeID, err)
	}
	if err := tx.QueryRow(ctx,
		`SELECT count(*) FROM public.hs_outbox WHERE txid = pg_current_xact_id()`).Scan(&saleTxOutbox); err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		return fmt.Errorf("abort_after_capture: count sale outbox rows on %s: %w", storeID, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		return fmt.Errorf("rollback abort sale on %s: %w", storeID, err)
	}
	// A shared transaction: if it leaked, I3 would see it on the hub only.
	tx2, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin abort customer transaction on %s: %w", storeID, err)
	}
	if _, err := tx2.Exec(ctx,
		`INSERT INTO public.customer (customer_id, name, updated_at, updated_by, deleted_at)
		 VALUES ($1, $2, clock_timestamp(), current_setting('hubsync.node_id'), NULL)`,
		keyID, fmt.Sprintf("aborted-%d", keyID)); err != nil {
		_ = tx2.Rollback(context.WithoutCancel(ctx))
		return fmt.Errorf("capture abort customer on %s: %w", storeID, err)
	}
	var customerRows, customerTxOutbox int64
	var customerXid string
	if err := tx2.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&customerXid); err != nil {
		_ = tx2.Rollback(context.WithoutCancel(ctx))
		return fmt.Errorf("abort_after_capture: read customer txid on %s: %w", storeID, err)
	}
	if err := tx2.QueryRow(ctx,
		`SELECT count(*) FROM public.customer WHERE customer_id = $1`, keyID).Scan(&customerRows); err != nil {
		_ = tx2.Rollback(context.WithoutCancel(ctx))
		return fmt.Errorf("abort_after_capture: read customer row on %s: %w", storeID, err)
	}
	if err := tx2.QueryRow(ctx,
		`SELECT count(*) FROM public.hs_outbox WHERE txid = pg_current_xact_id()`).Scan(&customerTxOutbox); err != nil {
		_ = tx2.Rollback(context.WithoutCancel(ctx))
		return fmt.Errorf("abort_after_capture: count customer outbox rows on %s: %w", storeID, err)
	}
	if err := tx2.Rollback(ctx); err != nil {
		return fmt.Errorf("rollback abort customer on %s: %w", storeID, err)
	}
	var after, saleLeft, customerLeft, saleTxLeft, customerTxLeft int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.hs_outbox`).Scan(&after); err != nil {
		return fmt.Errorf("abort_after_capture: count outbox after rollback on %s: %w", storeID, err)
	}
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM public.sale WHERE site_id = $1 AND sale_id = $2`,
		storeID, keyID).Scan(&saleLeft); err != nil {
		return fmt.Errorf("abort_after_capture: check sale rollback on %s: %w", storeID, err)
	}
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM public.customer WHERE customer_id = $1`, keyID).Scan(&customerLeft); err != nil {
		return fmt.Errorf("abort_after_capture: check customer rollback on %s: %w", storeID, err)
	}
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM public.hs_outbox WHERE txid = $1::xid8`, saleXid).Scan(&saleTxLeft); err != nil {
		return fmt.Errorf("abort_after_capture: check sale outbox rollback on %s: %w", storeID, err)
	}
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM public.hs_outbox WHERE txid = $1::xid8`, customerXid).Scan(&customerTxLeft); err != nil {
		return fmt.Errorf("abort_after_capture: check customer outbox rollback on %s: %w", storeID, err)
	}
	if saleRows != 1 || saleTxOutbox == 0 || customerRows != 1 || customerTxOutbox == 0 {
		rec.Fired = false
		rec.Detail = fmt.Sprintf("abort_after_capture: capture not observed on %s (sale rows=%d tx_outbox=%d customer rows=%d tx_outbox=%d)",
			storeID, saleRows, saleTxOutbox, customerRows, customerTxOutbox)
		return nil
	}
	if saleLeft != 0 || customerLeft != 0 || saleTxLeft != 0 || customerTxLeft != 0 {
		rec.Fired = false
		rec.Detail = fmt.Sprintf("abort_after_capture: rollback not observed on %s (sale_rows=%d customer_rows=%d sale_tx_outbox=%d customer_tx_outbox=%d)",
			storeID, saleLeft, customerLeft, saleTxLeft, customerTxLeft)
		return nil
	}
	rec.Fired = true
	if after == before {
		rec.Detail = fmt.Sprintf("abort_after_capture: captured rows rolled back, outbox row count unchanged (%d)", before)
	} else {
		rec.Detail = fmt.Sprintf("abort_after_capture: captured rows rolled back, outbox rows for aborted tx absent (count %d -> %d)", before, after)
	}
	return nil
}

func waitTrigger(ch <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return false
	}
}

func faultModeName(m faultMode) string {
	switch m {
	case faultModeDropResponse:
		return string(faultDropResponse)
	case faultModeDuplicateRequest:
		return string(faultDuplicateRequest)
	case faultModeCutResponse:
		return string(faultCutResponse)
	default:
		return "request_fault"
	}
}

func faultRequestDesc(spec armedFault) string {
	return spec.method + " " + spec.pathPrefix
}

func isPushRequestFault(spec armedFault) bool {
	return spec.method == http.MethodPost && strings.HasPrefix(spec.pathPrefix, "/v1/push")
}

// triggerSpokeWrite inserts a small spoke-owned row so the target agent has
// an outbox transaction to push while a /v1/push fault is armed.
func (e *dbEnv) triggerSpokeWrite(ctx context.Context, target int) error {
	if target < 0 || target >= len(e.agents) {
		return nil
	}
	a := e.agents[target]
	if !a.isRunning() {
		return nil
	}
	e.triggerSeq++
	saleID := int64(700000000) + int64(e.triggerSeq)
	if _, err := a.pool.Exec(ctx,
		`INSERT INTO public.sale (site_id, sale_id, total, qty) VALUES ($1, $2, 1, 1)`,
		a.nodeID, saleID); err != nil {
		return fmt.Errorf("trigger spoke write on %s: %w", a.nodeID, err)
	}
	return nil
}

func (e *dbEnv) armAndWait(ctx context.Context, target int, spec armedFault, wait time.Duration, rec *FaultRecord) error {
	ft := e.agents[target].ft
	desc := faultRequestDesc(spec)
	name := faultModeName(spec.mode)
	trigger := ft.arm(spec)
	if isPushRequestFault(spec) {
		if err := e.triggerSpokeWrite(ctx, target); err != nil {
			ft.disarm()
			rec.Detail = fmt.Sprintf("armed %s %s: trigger write failed: %v", name, desc, err)
			return err
		}
	}
	if waitTrigger(trigger, wait) {
		rec.Fired = true
		rec.Detail = fmt.Sprintf("armed %s %s: triggered", name, desc)
		return nil
	}
	ft.disarm()
	if e.disableFaultFallback {
		rec.Detail = fmt.Sprintf("armed %s %s: no matching request within %s; pull fallback disabled", name, desc, wait)
		return nil
	}
	// If the agent had no matching request in flight, apply the same fault to
	// its next channel pull so the run still exercises the fault without
	// disturbing the hello loop.
	fallback := armedFault{
		mode:       spec.mode,
		method:     http.MethodGet,
		pathPrefix: "/v1/pull",
		cutBytes:   spec.cutBytes,
	}
	trigger = ft.arm(fallback)
	if waitTrigger(trigger, wait) {
		rec.Fired = true
		rec.Detail = fmt.Sprintf("armed %s %s: no matching request within %s; pull fallback GET /v1/pull triggered", name, desc, wait)
		return nil
	}
	ft.disarm()
	rec.Detail = fmt.Sprintf("armed %s %s: no matching request within %s; pull fallback not triggered", name, desc, wait)
	return nil
}

func (e *dbEnv) killAndRestart(ctx context.Context, target int, rec *FaultRecord, wait time.Duration) error {
	a := e.agents[target]
	ft := a.ft
	runningBefore, runsBefore := a.runState()
	// Try to kill right after the hub applied a pushed batch but before the
	// agent's local ack: drop the next /v1/push response, then restart.
	trigger := ft.arm(armedFault{
		mode:       faultModeDropResponse,
		method:     http.MethodPost,
		pathPrefix: "/v1/push",
	})
	if err := e.triggerSpokeWrite(ctx, target); err != nil {
		ft.disarm()
		return err
	}
	dropFired := waitTrigger(trigger, wait)
	if !dropFired {
		ft.disarm()
	}
	if err := e.stopAgent(a); err != nil {
		return err
	}
	stopped := !a.isRunning()
	if err := e.startAgent(a); err != nil {
		return err
	}
	runningAfter, runsAfter := a.runState()
	dropDetail := "drop response POST /v1/push: triggered"
	if !dropFired {
		dropDetail = "drop response POST /v1/push: not triggered (best effort)"
	}
	if !runningBefore || !stopped || !runningAfter || runsAfter <= runsBefore {
		rec.Fired = false
		rec.Detail = fmt.Sprintf("kill_restart: agent %s did not stop and restart (%s)", a.nodeID, dropDetail)
		return nil
	}
	rec.Fired = true
	rec.Detail = fmt.Sprintf("kill_restart: agent %s stopped and restarted; %s", a.nodeID, dropDetail)
	return nil
}

func (e *dbEnv) executeOp(ctx context.Context, op WorkloadOp) error {
	switch op.Kind {
	case OpProduct:
		sku := fmt.Sprintf("sku-%d-%d", op.KeyID, op.Value)
		name := fmt.Sprintf("product-%d-%d", op.KeyID, op.Value)
		if op.Update {
			_, err := e.world.Hub.Pool.Exec(ctx,
				`UPDATE public.product SET sku = $2, name = $3 WHERE product_id = $1`,
				op.KeyID, sku, name)
			if err != nil {
				return fmt.Errorf("update product: %w", err)
			}
			return nil
		}
		_, err := e.world.Hub.Pool.Exec(ctx,
			`INSERT INTO public.product (product_id, sku, name) VALUES ($1, $2, $3)`,
			op.KeyID, sku, name)
		if err != nil {
			return fmt.Errorf("insert product: %w", err)
		}
		return nil

	case OpPrice:
		if op.Spoke < 0 || op.Spoke >= len(e.world.Spokes) {
			return fmt.Errorf("price op spoke index %d out of range", op.Spoke)
		}
		storeID := e.world.Spokes[op.Spoke].ID
		if op.Update {
			_, err := e.world.Hub.Pool.Exec(ctx,
				`UPDATE public.price SET amount = $3 WHERE store_id = $1 AND product_id = $2`,
				storeID, op.KeyID, op.Value)
			if err != nil {
				return fmt.Errorf("update price: %w", err)
			}
			return nil
		}
		_, err := e.world.Hub.Pool.Exec(ctx,
			`INSERT INTO public.price (store_id, product_id, amount) VALUES ($1, $2, $3)`,
			storeID, op.KeyID, op.Value)
		if err != nil {
			return fmt.Errorf("insert price: %w", err)
		}
		return nil

	case OpSale:
		if op.Spoke < 0 || op.Spoke >= len(e.world.Spokes) {
			return fmt.Errorf("sale op spoke index %d out of range", op.Spoke)
		}
		siteID := e.world.Spokes[op.Spoke].ID
		pool := e.world.Spokes[op.Spoke].Pool
		if op.Update {
			_, err := pool.Exec(ctx,
				`UPDATE public.sale SET total = $3, qty = $4 WHERE site_id = $1 AND sale_id = $2`,
				siteID, op.KeyID, op.Value, op.Qty)
			if err != nil {
				return fmt.Errorf("update sale: %w", err)
			}
			return nil
		}
		_, err := pool.Exec(ctx,
			`INSERT INTO public.sale (site_id, sale_id, total, qty) VALUES ($1, $2, $3, $4)`,
			siteID, op.KeyID, op.Value, op.Qty)
		if err != nil {
			return fmt.Errorf("insert sale: %w", err)
		}
		return nil

	case OpCustomer:
		pool := e.world.Hub.Pool
		if op.Spoke >= 0 {
			if op.Spoke >= len(e.world.Spokes) {
				return fmt.Errorf("customer op spoke index %d out of range", op.Spoke)
			}
			pool = e.world.Spokes[op.Spoke].Pool
		} else if op.Spoke < -1 {
			return fmt.Errorf("customer op spoke index %d out of range", op.Spoke)
		}
		name := fmt.Sprintf("customer-%d-%d", op.KeyID, op.Value)
		if op.Update {
			_, err := pool.Exec(ctx,
				`INSERT INTO public.customer (customer_id, name, updated_at, updated_by, deleted_at)
				 VALUES ($1, $2, clock_timestamp(), current_setting('hubsync.node_id'),
				         CASE WHEN $3 THEN clock_timestamp() ELSE NULL END)
				 ON CONFLICT (customer_id) DO UPDATE
				 SET name = EXCLUDED.name,
				     deleted_at = CASE WHEN $3 THEN clock_timestamp() ELSE NULL END`,
				op.KeyID, name, op.Deleted)
			if err != nil {
				return fmt.Errorf("update customer: %w", err)
			}
			return nil
		}
		_, err := pool.Exec(ctx,
			`INSERT INTO public.customer (customer_id, name, updated_at, updated_by, deleted_at)
			 VALUES ($1, $2, clock_timestamp(), current_setting('hubsync.node_id'),
			         CASE WHEN $3 THEN clock_timestamp() ELSE NULL END)`,
			op.KeyID, name, op.Deleted)
		if err != nil {
			return fmt.Errorf("insert customer: %w", err)
		}
		return nil

	case OpStocktake:
		return e.executeStocktake(ctx, op)

	default:
		return fmt.Errorf("unknown op kind %q", op.Kind)
	}
}

func (e *dbEnv) launchStocktake(ctx context.Context, opIndex int, op WorkloadOp) {
	e.asyncWG.Add(1)
	go func() {
		defer e.asyncWG.Done()
		if err := e.executeStocktake(ctx, op); err != nil {
			e.asyncMu.Lock()
			e.asyncErrs = append(e.asyncErrs, fmt.Errorf("op %d (stocktake): %w", opIndex, err))
			e.asyncMu.Unlock()
		}
	}()
}

func (e *dbEnv) takeAsyncErrs() []error {
	e.asyncMu.Lock()
	defer e.asyncMu.Unlock()
	out := e.asyncErrs
	e.asyncErrs = nil
	return out
}

func (e *dbEnv) executeStocktake(ctx context.Context, op WorkloadOp) error {
	if op.Spoke < 0 || op.Spoke >= len(e.world.Spokes) {
		return fmt.Errorf("stocktake op spoke index %d out of range", op.Spoke)
	}
	pool := e.world.Spokes[op.Spoke].Pool
	storeID := e.world.Spokes[op.Spoke].ID
	if _, err := pool.Exec(ctx,
		`INSERT INTO public.stocktake (store_id, stocktake_id, status, started_at)
		 VALUES ($1, $2, 'counting', clock_timestamp())`,
		storeID, op.KeyID); err != nil {
		return fmt.Errorf("insert stocktake header: %w", err)
	}
	lineNo := 1
	totalLines := 0
	for _, chunk := range op.Chunks {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("stocktake chunks: %w", ctxErr)
		}
		if chunk <= 0 {
			continue
		}
		last := lineNo + chunk - 1
		if _, err := pool.Exec(ctx,
			`INSERT INTO public.stocktake_line (store_id, stocktake_id, line_no, item_id, counted_qty)
			 SELECT $1, $2, gs,
			        ((gs::bigint * 31 + $3) % 997) + 1,
			        ((gs::bigint * 7 + $3) % 50)::int
			   FROM generate_series($4::int, $5::int) AS gs`,
			storeID, op.KeyID, op.KeyID, lineNo, last); err != nil {
			return fmt.Errorf("insert stocktake_line chunk %d..%d: %w", lineNo, last, err)
		}
		lineNo = last + 1
		totalLines += chunk
	}
	if totalLines == 0 {
		totalLines = op.Lines
	}
	adjCount := totalLines / 10
	if adjCount < 1 {
		adjCount = 1
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin stocktake posting: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	tag, err := tx.Exec(ctx,
		`UPDATE public.stocktake SET status = 'posted', posted_at = clock_timestamp()
		  WHERE store_id = $1 AND stocktake_id = $2`,
		storeID, op.KeyID)
	if err != nil {
		return fmt.Errorf("post stocktake header: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("post stocktake header affected %d rows, want 1", tag.RowsAffected())
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO public.stock_adjustment (store_id, stocktake_id, adjustment_no, item_id, qty_delta, at)
		 SELECT $1, $2, gs,
		        ((gs::bigint * 31 + $3) % 997) + 1,
		        ((gs::bigint * 13 + $3) % 21 - 10)::int,
		        clock_timestamp()
		   FROM generate_series(1, $4::int) AS gs`,
		storeID, op.KeyID, op.KeyID, adjCount); err != nil {
		return fmt.Errorf("insert stocktake adjustments: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit stocktake posting: %w", err)
	}
	committed = true
	return nil
}

func (e *dbEnv) quiesce(ctx context.Context, timeout time.Duration) (*Violation, error) {
	if timeout <= 0 {
		timeout = simQuiesceTimeout
	}
	deadlineCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var lastDetail string
	for {
		vs, err := checkI5(deadlineCtx, e.world)
		if err == nil && len(vs) == 0 {
			return nil, nil
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("quiesce: %w", ctx.Err())
			}
			if deadlineCtx.Err() != nil {
				return &Violation{
					Invariant: "I5_no_stuck_batch",
					Detail:    "quiesce timeout: " + err.Error(),
				}, nil
			}
			return nil, fmt.Errorf("quiesce: %w", err)
		}
		lastDetail = vs[0].Detail
		select {
		case <-deadlineCtx.Done():
			if ctx.Err() != nil {
				return nil, fmt.Errorf("quiesce: %w", ctx.Err())
			}
			return &Violation{
				Invariant: "I5_no_stuck_batch",
				Detail:    "quiesce timeout after " + timeout.String() + ": " + lastDetail,
			}, nil
		case <-ticker.C:
		}
	}
}

func (e *dbEnv) stopAgents() {
	for _, a := range e.agents {
		_ = e.stopAgent(a)
	}
}

func (e *dbEnv) cleanup() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, a := range e.agents {
		_ = e.stopAgent(a)
	}
	_ = e.stopHub()
	if e.world != nil {
		if e.world.Hub != nil && e.world.Hub.Pool != nil {
			e.world.Hub.Pool.Close()
		}
		for _, s := range e.world.Spokes {
			if s != nil && s.Pool != nil {
				s.Pool.Close()
			}
		}
	}
	if len(e.created) == 0 {
		return
	}
	conn, err := pgx.Connect(ctx, e.adminDSN)
	if err != nil {
		return
	}
	for _, name := range e.created {
		_, _ = conn.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
	}
	_ = conn.Close(ctx)
}
