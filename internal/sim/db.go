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
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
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
	simFaultWait       = 300 * time.Millisecond
	simReadyTimeout    = 60 * time.Second
)

// DBConfig configures RunDB, the real-Postgres simulator.
type DBConfig struct {
	Seed           Seed
	Spokes         int           // number of spokes; <= 0 means 3
	SimDuration    time.Duration // simulated duration hint; default 10m
	WorkloadOps    int           // generated operations; <= 0 means 20
	QuiesceTimeout time.Duration // default 60s real time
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

	partitionRestarts map[int][]int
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
		partitionRestarts: make(map[int][]int),
	}, nil
}

// RunDB runs one seeded simulation against real Postgres: it provisions a hub
// and cfg.Spokes spoke databases, installs capture and routes, starts an
// in-process hub and agents, runs the seeded workload with injected faults,
// waits for quiescence (bounded real time) and checks the invariants.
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
	defer env.cleanup()

	if err := env.prepare(ctx); err != nil {
		res.Err = fmt.Errorf("sim: seed %d: %w", cfg.Seed, err)
		return res
	}
	if err := env.runWorkload(ctx); err != nil {
		res.Err = fmt.Errorf("sim: seed %d: %w", cfg.Seed, err)
		return res
	}
	qv, qerr := env.quiesce(ctx, env.cfg.QuiesceTimeout)
	if qerr != nil {
		res.Err = fmt.Errorf("sim: seed %d: %w", cfg.Seed, qerr)
		return res
	}
	vs, verr := checkInvariants(ctx, env.world, Invariants())
	if qv != nil {
		vs = append([]Violation{*qv}, vs...)
	}
	res.Violations = vs
	if verr != nil {
		res.Err = fmt.Errorf("sim: seed %d: %w", cfg.Seed, verr)
	}
	for _, v := range vs {
		_, _ = fmt.Fprintf(cfg.Out, "FAIL seed=%d invariant=%s: %s\n", cfg.Seed, v.Invariant, v.Detail)
	}
	return res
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

const simSyncYAML = `version: 1
channels:
  catalog:
    priority: 10
  trading:
    priority: 20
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

var simCaptureTables = []string{"public.product", "public.price", "public.sale"}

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
	for _, ddl := range []string{simSchemaProductDDL, simSchemaPriceDDL, simSchemaSaleDDL} {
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
	} {
		if _, err := hubPool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("set hs_table pk_cols: %w", err)
		}
	}
	return nil
}

func (e *dbEnv) startHub(pool *pgxpool.Pool) error {
	pub, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("hub public listen: %w", err)
	}
	adm, err := net.Listen("tcp", "127.0.0.1:0")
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
	return nil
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
	for _, node := range e.allNodes() {
		var n int64
		if err := node.Pool.QueryRow(ctx, simTriggerCountSQL).Scan(&n); err != nil {
			return false, "", err
		}
		if n < int64(len(simCaptureTables)*2) {
			return false, fmt.Sprintf("node %s has %d capture triggers", node.ID, n), nil
		}
	}
	return true, "", nil
}

func (e *dbEnv) runWorkload(ctx context.Context) error {
	ops := GenerateWorkload(e.world, e.cfg.WorkloadOps)
	faults := generateFaultPlan(e.world, ops)
	faultsAt := make(map[int][]faultPlan)
	for _, f := range faults {
		faultsAt[f.AtOp] = append(faultsAt[f.AtOp], f)
	}
	for i, op := range ops {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("workload: %w", err)
		}
		if targets, ok := e.partitionRestarts[i]; ok {
			for _, target := range targets {
				if err := e.startAgent(e.agents[target]); err != nil {
					return err
				}
			}
			delete(e.partitionRestarts, i)
		}
		for _, f := range faultsAt[i] {
			if err := e.applyFault(ctx, f); err != nil {
				return fmt.Errorf("fault %s at op %d: %w", f.Kind, i, err)
			}
		}
		if err := e.executeOp(ctx, op); err != nil {
			return fmt.Errorf("op %d (%s): %w", i, op.Kind, err)
		}
	}
	for idx, targets := range e.partitionRestarts {
		for _, target := range targets {
			if err := e.startAgent(e.agents[target]); err != nil {
				return fmt.Errorf("restart partition at %d: %w", idx, err)
			}
		}
	}
	e.partitionRestarts = make(map[int][]int)
	for _, a := range e.agents {
		a.ft.disarm()
	}
	return nil
}

func (e *dbEnv) applyFault(ctx context.Context, f faultPlan) error {
	if f.Target < 0 || f.Target >= len(e.agents) {
		return nil
	}
	switch f.Kind {
	case faultPartition:
		if err := e.stopAgent(e.agents[f.Target]); err != nil {
			return err
		}
		e.partitionRestarts[f.AtOp+f.PartitionOps] = append(e.partitionRestarts[f.AtOp+f.PartitionOps], f.Target)
		if e.world.Clock != nil {
			e.world.Clock.Advance(f.PartitionDuration)
		}
		return nil
	case faultKillRestart:
		return e.killAndRestart(f.Target)
	case faultDropResponse:
		return e.armAndWait(f.Target, armedFault{
			mode:       faultModeDropResponse,
			method:     f.Method,
			pathPrefix: f.PathPrefix,
		}, simFaultWait)
	case faultDuplicateRequest:
		return e.armAndWait(f.Target, armedFault{
			mode:       faultModeDuplicateRequest,
			method:     f.Method,
			pathPrefix: f.PathPrefix,
		}, simFaultWait)
	case faultCutResponse:
		return e.armAndWait(f.Target, armedFault{
			mode:       faultModeCutResponse,
			method:     f.Method,
			pathPrefix: f.PathPrefix,
			cutBytes:   f.CutBytes,
		}, simFaultWait)
	default:
		return nil
	}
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

func (e *dbEnv) armAndWait(target int, spec armedFault, wait time.Duration) error {
	ft := e.agents[target].ft
	trigger := ft.arm(spec)
	if waitTrigger(trigger, wait) {
		return nil
	}
	ft.disarm()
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
	if !waitTrigger(trigger, wait) {
		ft.disarm()
	}
	return nil
}

func (e *dbEnv) killAndRestart(target int) error {
	ft := e.agents[target].ft
	// Try to kill right after the hub applied a pushed batch but before the
	// agent's local ack: drop the next /v1/push response, then restart.
	trigger := ft.arm(armedFault{
		mode:       faultModeDropResponse,
		method:     http.MethodPost,
		pathPrefix: "/v1/push",
	})
	if !waitTrigger(trigger, simFaultWait) {
		ft.disarm()
	}
	if err := e.stopAgent(e.agents[target]); err != nil {
		return err
	}
	return e.startAgent(e.agents[target])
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

	default:
		return fmt.Errorf("unknown op kind %q", op.Kind)
	}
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
