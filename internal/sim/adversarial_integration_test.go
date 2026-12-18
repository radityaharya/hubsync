//go:build integration

package sim

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/console/ops"
	"hubsync/internal/janitor"
	"hubsync/internal/wire"
)

func adversarialSeeds(t *testing.T) []Seed {
	t.Helper()
	if v := strings.TrimSpace(os.Getenv("HS_SIM_SEED")); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil || n == 0 {
			t.Fatalf("HS_SIM_SEED=%q: want a positive integer", v)
		}
		return []Seed{Seed(n)}
	}
	n := 1
	if v := strings.TrimSpace(os.Getenv("HS_SIM_SEEDS")); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil || parsed < 1 {
			t.Fatalf("HS_SIM_SEEDS=%q: want a positive integer", v)
		}
		n = parsed
	}
	out := make([]Seed, n)
	for i := range out {
		out[i] = Seed(i + 1)
	}
	return out
}

func newAdversarialEnv(t *testing.T, seed Seed, spokes int) (*dbEnv, context.Context) {
	t.Helper()
	t.Setenv("HS_SIM_STOCKTAKE_LINES", "200")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	env, err := newDBEnv(DBConfig{
		Seed:           seed,
		Spokes:         spokes,
		WorkloadOps:    1,
		QuiesceTimeout: 45 * time.Second,
		DSN:            simTestDSN(t),
	})
	if err != nil {
		t.Fatalf("newDBEnv: %v", err)
	}
	t.Cleanup(env.cleanup)
	if err := env.prepare(ctx); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	return env, ctx
}

func waitUntil(t *testing.T, timeout time.Duration, what string, cond func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, err := cond()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func quiesceOK(t *testing.T, ctx context.Context, env *dbEnv, timeout time.Duration) {
	t.Helper()
	if v, err := env.quiesce(ctx, timeout); err != nil {
		t.Fatalf("quiesce: %v", err)
	} else if v != nil {
		t.Fatalf("quiesce violation: %+v", *v)
	}
}

func invariantViolations(ctx context.Context, w *World, names ...string) ([]Violation, error) {
	want := make(map[string]bool, len(names))
	for _, n := range names {
		want[n] = true
	}
	var invs []Invariant
	for _, inv := range Invariants() {
		if len(want) == 0 || want[inv.Name()] {
			invs = append(invs, inv)
		}
	}
	return checkInvariants(ctx, w, invs)
}

func requireNoViolations(t *testing.T, ctx context.Context, w *World, names ...string) {
	t.Helper()
	vs, err := invariantViolations(ctx, w, names...)
	if err != nil {
		t.Fatalf("check invariants: %v", err)
	}
	if len(vs) > 0 {
		t.Fatalf("invariant violations: %+v", vs)
	}
}

func waitCustomerName(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id int64, want string) {
	t.Helper()
	waitUntil(t, 20*time.Second, fmt.Sprintf("customer %d = %q", id, want), func() (bool, error) {
		var name string
		err := pool.QueryRow(ctx, `SELECT name FROM public.customer WHERE customer_id = $1`, id).Scan(&name)
		if err == pgx.ErrNoRows {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return name == want, nil
	})
}

func allNodesHaveCustomerName(t *testing.T, ctx context.Context, env *dbEnv, id int64, want string) {
	t.Helper()
	for _, n := range append([]*Node{env.world.Hub}, env.world.Spokes...) {
		waitCustomerName(t, ctx, n.Pool, id, want)
	}
}

func dbNowPlus(t *testing.T, pool *pgxpool.Pool, d time.Duration) time.Time {
	t.Helper()
	var ts time.Time
	if err := pool.QueryRow(context.Background(),
		`SELECT clock_timestamp() + make_interval(secs => $1)`, d.Seconds()).Scan(&ts); err != nil {
		t.Fatalf("read database clock: %v", err)
	}
	return ts.UTC()
}

// injectCapturedRow writes a transaction on pool that carries an outbox row as
// capture would have written it, but with the caller-chosen origin and row_data.
// It is used for hostile-spoke tests: the local node is allowed to tamper with
// its own database, while the hub must not let that harm other nodes' data.
func injectCapturedRow(t *testing.T, ctx context.Context, pool *pgxpool.Pool, origin, channel, table, op, pkJSON, rowJSON string) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin hostile injection: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("set applying on: %v", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO public.hs_outbox (channel, origin, table_name, op, pk, row_data)
		 VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb)`,
		channel, origin, table, op, pkJSON, rowJSON); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert hostile outbox row: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT hs_register($1, 1)`, channel); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("register hostile row: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit hostile injection: %v", err)
	}
}

// waitPushRejected waits until the hub records a push_error for node whose
// message contains want (a hub-side rejection of a hostile batch).
func waitPushRejected(t *testing.T, ctx context.Context, env *dbEnv, node, channel, want string) {
	t.Helper()
	waitUntil(t, 30*time.Second, fmt.Sprintf("hub rejects %s push on %s (%s)", node, channel, want), func() (bool, error) {
		var v string
		err := env.world.Hub.Pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = $1`, "push_error:"+node).Scan(&v)
		if err == pgx.ErrNoRows {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return strings.Contains(v, want) && strings.Contains(v, `"channel":"`+channel+`"`), nil
	})
}

// honestNodes is the hub plus every spoke except the hostile one.
func honestNodes(env *dbEnv, hostile string) []*Node {
	out := []*Node{env.world.Hub}
	for _, n := range env.world.Spokes {
		if n.ID != hostile {
			out = append(out, n)
		}
	}
	return out
}

func injectHostileCustomer(t *testing.T, ctx context.Context, pool *pgxpool.Pool, origin string, id int64, name string, updatedAt time.Time) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin hostile customer: %v", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
		t.Fatalf("set applying: %v", err)
	}
	var rowJSON string
	err = tx.QueryRow(ctx, `
		INSERT INTO public.customer (customer_id, name, updated_at, updated_by, deleted_at)
		VALUES ($1, $2, $3, $4, NULL)
		ON CONFLICT (customer_id) DO UPDATE
		SET name = EXCLUDED.name, updated_at = EXCLUDED.updated_at,
		    updated_by = EXCLUDED.updated_by, deleted_at = NULL
		RETURNING to_jsonb(customer)::text`, id, name, updatedAt, origin).Scan(&rowJSON)
	if err != nil {
		t.Fatalf("hostile customer write: %v", err)
	}
	pk := fmt.Sprintf(`{"customer_id":%d}`, id)
	if _, err := tx.Exec(ctx,
		`INSERT INTO public.hs_outbox (channel, origin, table_name, op, pk, row_data)
		 VALUES ('shared', $1, 'public.customer', 'U', $2::jsonb, $3::jsonb)`,
		origin, pk, rowJSON); err != nil {
		t.Fatalf("hostile customer outbox: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT hs_register('shared', 1)`); err != nil {
		t.Fatalf("register hostile customer: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit hostile customer: %v", err)
	}
}

func postRawBatch(t *testing.T, ctx context.Context, env *dbEnv, nodeIdx int, channel string, hdr wire.Header, rows []wire.Row) (int, string) {
	t.Helper()
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	hdr.Node = env.agents[nodeIdx].nodeID
	hdr.Channel = channel
	hdr.RowCount = len(rows)
	if err := enc.WriteHeader(&hdr); err != nil {
		t.Fatalf("write raw header: %v", err)
	}
	for i := range rows {
		if err := enc.WriteRow(&rows[i]); err != nil {
			t.Fatalf("write raw row: %v", err)
		}
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush raw batch: %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		env.hubURL+"/v1/push?channel="+url.QueryEscape(channel), bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("build push request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+env.agents[nodeIdx].token)
	req.Header.Set("X-Node-Id", env.agents[nodeIdx].nodeID)
	req.Header.Set("Content-Type", "application/x-ndjson")
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("hostile push: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return resp.StatusCode, strings.TrimSpace(string(body))
}

func putProduct(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id int64, value string) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		INSERT INTO public.product (product_id, sku, name) VALUES ($1, $2, $3)
		ON CONFLICT (product_id) DO UPDATE SET sku = EXCLUDED.sku, name = EXCLUDED.name`,
		id, "sku-"+value, value); err != nil {
		t.Fatalf("write product %d: %v", id, err)
	}
}

func productName(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id int64) (string, bool) {
	t.Helper()
	var name string
	err := pool.QueryRow(ctx, `SELECT name FROM public.product WHERE product_id = $1`, id).Scan(&name)
	if err == pgx.ErrNoRows {
		return "", false
	}
	if err != nil {
		t.Fatalf("read product %d: %v", id, err)
	}
	return name, true
}

func TestAdversarial_HostileOriginForgery(t *testing.T) {
	seeds := adversarialSeeds(t)
	for _, seed := range seeds {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			env, ctx := newAdversarialEnv(t, seed, 3)
			hostile := 0
			victim := 1
			hostileID := env.world.Spokes[hostile].ID
			victimID := env.world.Spokes[victim].ID

			putProduct(t, ctx, env.world.Hub.Pool, 1, "hub-product-1")
			quiesceOK(t, ctx, env, 30*time.Second)

			// Victim owns sale 424242; hostile must not be able to alter it on
			// the hub under the victim's identity.
			if _, err := env.world.Spokes[victim].Pool.Exec(ctx,
				`INSERT INTO public.sale (site_id, sale_id, total, qty) VALUES ($1, 424242, 100, 1)`,
				victimID); err != nil {
				t.Fatalf("seed victim sale: %v", err)
			}
			quiesceOK(t, ctx, env, 30*time.Second)

			// Forged origin on a spoke-owned row written by the hostile node.
			// The hub must reject the whole batch (origin != authenticated node).
			forgedSale := fmt.Sprintf(`{"site_id":%q,"sale_id":424243,"total":666,"qty":1}`, victimID)
			forgedPK := fmt.Sprintf(`{"site_id":%q,"sale_id":424243}`, victimID)
			injectCapturedRow(t, ctx, env.world.Spokes[hostile].Pool,
				victimID, "trading", "public.sale", "I", forgedPK, forgedSale)
			waitPushRejected(t, ctx, env, hostileID, "trading", "origin other than the authenticated node")

			putCustomer := func() {
				if _, err := env.world.Hub.Pool.Exec(ctx, `
					INSERT INTO public.customer (customer_id, name, updated_at, updated_by, deleted_at)
					VALUES (1, 'legit', clock_timestamp(), 'hub', NULL)
					ON CONFLICT (customer_id) DO UPDATE
					SET name = EXCLUDED.name, updated_at = clock_timestamp(),
					    updated_by = 'hub', deleted_at = NULL`); err != nil {
					t.Fatalf("seed customer: %v", err)
				}
			}
			putCustomer()
			allNodesHaveCustomerName(t, ctx, env, 1, "legit")

			// Forged origin on a shared LWW row: before the fix the hub applied
			// it and the router hid it from the forged origin's node. Now the
			// hub rejects the batch and no honest node changes.
			updatedAt := dbNowPlus(t, env.world.Hub.Pool, 30*time.Second)
			injectHostileCustomer(t, ctx, env.world.Spokes[hostile].Pool, victimID, 1, "forged", updatedAt)
			waitPushRejected(t, ctx, env, hostileID, "shared", "origin other than the authenticated node")

			var hubForged int
			if err := env.world.Hub.Pool.QueryRow(ctx,
				`SELECT count(*) FROM public.sale WHERE site_id = $1 AND sale_id = 424243`,
				victimID).Scan(&hubForged); err != nil {
				t.Fatalf("read forged sale: %v", err)
			}
			if hubForged != 0 {
				t.Fatalf("hostile node %s altered %s's sale row through forged origin", hostileID, victimID)
			}
			// Honest nodes keep the legitimate shared row; the hostile node's
			// own tampered copy is its problem (its channel is blocked).
			putCustomer()
			for _, n := range honestNodes(env, hostileID) {
				waitCustomerName(t, ctx, n.Pool, 1, "legit")
			}
			var hubName string
			if err := env.world.Hub.Pool.QueryRow(ctx, `SELECT name FROM public.customer WHERE customer_id = 1`).Scan(&hubName); err != nil || hubName != "legit" {
				t.Fatalf("hub customer = %q, %v; want legit", hubName, err)
			}
		})
	}
}

func TestAdversarial_HostileReplayFutureOutOfRangeOwnership(t *testing.T) {
	env, ctx := newAdversarialEnv(t, 11, 2)
	hostile := 0
	nodeID := env.world.Spokes[hostile].ID

	putProduct(t, ctx, env.world.Hub.Pool, 7, "keep-me")
	quiesceOK(t, ctx, env, 30*time.Second)

	// Writes to a table the store does not own are dropped by the hub.
	body := uuid.New()
	status, resp := postRawBatch(t, ctx, env, hostile, "catalog", wire.Header{
		BatchID: body, Node: nodeID, Channel: "catalog", SchemaVersion: 1,
		FromNo: 0, ToNo: 1, TxnCount: 1, RowCount: 1,
	}, []wire.Row{{
		C: 1, Seq: 1, Origin: nodeID, T: "public.product", Op: "U",
		PK:  json.RawMessage(`{"product_id":7}`),
		Row: json.RawMessage(`{"product_id":7,"sku":"evil","name":"evil"}`),
	}})
	if status != http.StatusOK && status != http.StatusConflict {
		t.Fatalf("hostile product push status = %d (%s), want 200 or 409", status, resp)
	}
	if name, ok := productName(t, ctx, env.world.Hub.Pool, 7); !ok || name != "keep-me" {
		t.Fatalf("hub product changed by hostile store: (%q,%v)", name, ok)
	}

	// Replaying the same batch must return duplicate and change nothing.
	replayID := uuid.New()
	hdr := wire.Header{BatchID: replayID, Node: nodeID, Channel: "trading", SchemaVersion: 1,
		FromNo: 0, ToNo: 1, TxnCount: 1, RowCount: 1}
	row := wire.Row{C: 1, Seq: 1, Origin: nodeID, T: "public.sale", Op: "I",
		PK:  json.RawMessage(fmt.Sprintf(`{"site_id":%q,"sale_id":5001}`, nodeID)),
		Row: json.RawMessage(fmt.Sprintf(`{"site_id":%q,"sale_id":5001,"total":100,"qty":1}`, nodeID))}
	status1, resp1 := postRawBatch(t, ctx, env, hostile, "trading", hdr, []wire.Row{row})
	if status1 != http.StatusOK || !strings.Contains(resp1, "applied") {
		t.Fatalf("first hostile sale push = %d %s, want applied", status1, resp1)
	}
	status2, resp2 := postRawBatch(t, ctx, env, hostile, "trading", hdr, []wire.Row{row})
	if status2 != http.StatusOK || !strings.Contains(resp2, "duplicate") {
		t.Fatalf("replayed hostile sale push = %d %s, want duplicate", status2, resp2)
	}

	// Out-of-range commit numbers are accepted by the decoder only inside the
	// claimed header range; a hostile header range far beyond the sender's
	// sequence must not corrupt other rows.
	outOfRange := uuid.New()
	big := int64(1) << 60
	status3, resp3 := postRawBatch(t, ctx, env, hostile, "trading", wire.Header{
		BatchID: outOfRange, Node: nodeID, Channel: "trading", SchemaVersion: 1,
		FromNo: big, ToNo: big + 1, TxnCount: 1, RowCount: 1,
	}, []wire.Row{{
		C: big + 1, Seq: 1, Origin: nodeID, T: "public.sale", Op: "I",
		PK:  json.RawMessage(fmt.Sprintf(`{"site_id":%q,"sale_id":5002}`, nodeID)),
		Row: json.RawMessage(fmt.Sprintf(`{"site_id":%q,"sale_id":5002,"total":100,"qty":1}`, nodeID)),
	}})
	if status3 >= 500 {
		t.Fatalf("out-of-range commit push returned 5xx: %d %s", status3, resp3)
	}
	if name, ok := productName(t, ctx, env.world.Hub.Pool, 7); !ok || name != "keep-me" {
		t.Fatalf("hub product changed after hostile replay/out-of-range push: (%q,%v)", name, ok)
	}

	requireNoViolations(t, ctx, env.world, "I3_shared_tables_identical")
}

func TestAdversarial_HostileFutureUpdatedAt(t *testing.T) {
	env, ctx := newAdversarialEnv(t, 12, 2)
	hostile := env.world.Spokes[0]
	if _, err := env.world.Hub.Pool.Exec(ctx, `
		INSERT INTO public.customer (customer_id, name, updated_at, updated_by, deleted_at)
		VALUES (1, 'start', clock_timestamp(), 'hub', NULL)
		ON CONFLICT (customer_id) DO UPDATE SET name = 'start'`); err != nil {
		t.Fatalf("seed customer: %v", err)
	}
	allNodesHaveCustomerName(t, ctx, env, 1, "start")
	quiesceOK(t, ctx, env, 30*time.Second)
	future := dbNowPlus(t, env.world.Hub.Pool, 365*24*time.Hour)
	injectHostileCustomer(t, ctx, hostile.Pool, hostile.ID, 1, "future", future)
	// hub.lww_max_future_skew (default 5m) rejects the far-future stamp, so
	// it can never pin the key on the hub or other spokes.
	waitPushRejected(t, ctx, env, hostile.ID, "shared", "future_updated_at")
	if _, err := env.world.Spokes[1].Pool.Exec(ctx,
		`UPDATE public.customer SET name = 'recovered' WHERE customer_id = 1`); err != nil {
		t.Fatalf("legit update after future write: %v", err)
	}
	for _, n := range honestNodes(env, hostile.ID) {
		waitCustomerName(t, ctx, n.Pool, 1, "recovered")
	}
}

func TestAdversarial_LWWBehindClock(t *testing.T) {
	env, ctx := newAdversarialEnv(t, 21, 3)
	ahead := env.world.Spokes[0]
	behind := env.world.Spokes[1]
	// Per-node clocks stay inside the documented 2 s LWW skew bound: the ahead
	// node is +1 s and the behind node -1 s.
	if err := env.world.ConfigureClock(ahead.ID, ClockSkew{Offset: time.Second}); err != nil {
		t.Fatalf("configure ahead clock: %v", err)
	}
	if err := env.world.ConfigureClock(behind.ID, ClockSkew{Offset: -time.Second}); err != nil {
		t.Fatalf("configure behind clock: %v", err)
	}

	if _, err := env.world.Hub.Pool.Exec(ctx, `
		INSERT INTO public.customer (customer_id, name, updated_at, updated_by, deleted_at)
		VALUES (1, 'seed', clock_timestamp(), 'hub', NULL)
		ON CONFLICT (customer_id) DO UPDATE SET name = 'seed'`); err != nil {
		t.Fatalf("seed customer: %v", err)
	}
	allNodesHaveCustomerName(t, ctx, env, 1, "seed")
	quiesceOK(t, ctx, env, 30*time.Second)

	// The ahead-clock node writes with its node timestamp (ahead of the hub
	// clock) through the normal capture path shape.
	aheadTS := dbNowPlus(t, env.world.Hub.Pool, 1500*time.Millisecond)
	injectHostileCustomer(t, ctx, ahead.Pool, ahead.ID, 1, "ahead", aheadTS)
	quiesceOK(t, ctx, env, 30*time.Second)
	allNodesHaveCustomerName(t, ctx, env, 1, "ahead")

	// The behind-clock node writes locally after receiving the ahead row. Its
	// hs_touch stamps clock_timestamp() (~now), which is older than the ahead
	// timestamp, so the hub rejects it and the nodes do not converge.
	if _, err := behind.Pool.Exec(ctx,
		`UPDATE public.customer SET name = 'behind' WHERE customer_id = 1`); err != nil {
		t.Fatalf("behind-clock local update: %v", err)
	}
	quiesceOK(t, ctx, env, 30*time.Second)
	// quiesce can return while the hub's relay of its winner back to the
	// behind node is still in flight; wait until every node holds one value
	// before the digest-based invariant reads the tables.
	waitUntil(t, 30*time.Second, "customer 1 identical on every node", func() (bool, error) {
		var first string
		for i, n := range append([]*Node{env.world.Hub}, env.world.Spokes...) {
			var row string
			if err := n.Pool.QueryRow(ctx, `SELECT to_jsonb(c)::text FROM public.customer c WHERE customer_id = 1`).Scan(&row); err != nil {
				return false, err
			}
			if i == 0 {
				first = row
			} else if row != first {
				return false, nil
			}
		}
		return true, nil
	})
	quiesceOK(t, ctx, env, 30*time.Second)
	requireNoViolations(t, ctx, env.world, "I8_lww_convergence")
}

func TestAdversarial_PauseResumePurgeLoss(t *testing.T) {
	env, ctx := newAdversarialEnv(t, 31, 2)
	target := 0
	targetID := env.world.Spokes[target].ID
	op := ops.New(env.world.Hub.Pool, ops.Options{Clock: clock.Real{}})

	// Pause/disable the target and stop its agent so it has no in-flight pull.
	if err := env.stopAgent(env.agents[target]); err != nil {
		t.Fatalf("stop paused agent: %v", err)
	}
	if err := op.PauseSpoke(ctx, "sim", targetID); err != nil {
		t.Fatalf("PauseSpoke: %v", err)
	}
	// Make sure a cursor row exists (the initial load creates them); Resume
	// treats a paused node with cursors as active, not needs_load.
	var cursorCount int
	if err := env.world.Hub.Pool.QueryRow(ctx,
		`SELECT count(*) FROM hs_cursor WHERE peer = $1`, targetID).Scan(&cursorCount); err != nil {
		t.Fatalf("count cursors: %v", err)
	}
	if cursorCount == 0 {
		if _, err := env.world.Hub.Pool.Exec(ctx,
			`INSERT INTO hs_cursor (peer, channel, acked_no, updated_at)
			 VALUES ($1, 'catalog', 0, now())`, targetID); err != nil {
			t.Fatalf("seed cursor: %v", err)
		}
	}

	// Hub-owned write while the spoke is paused: goes into today's partition.
	putProduct(t, ctx, env.world.Hub.Pool, 9001, "written-while-paused")
	waitUntil(t, 20*time.Second, "other spoke gets product", func() (bool, error) {
		name, ok := productName(t, ctx, env.world.Spokes[1].Pool, 9001)
		return ok && name == "written-while-paused", nil
	})
	if v, err := env.quiesce(ctx, 30*time.Second); err != nil {
		t.Fatalf("quiesce while paused: %v", err)
	} else if v != nil {
		t.Fatalf("quiesce while paused violation: %+v", *v)
	}

	// Janitor sees today's partition as older than a day (clock 5 days ahead).
	today := time.Now().UTC().Truncate(24 * time.Hour)
	fake := &clock.Fake{T: time.Now().UTC().AddDate(0, 0, 5)}
	j, err := janitor.New(janitor.Options{
		Pool: env.world.Hub.Pool, Clock: fake, LocalGroup: "hub", MaxOutboxAge: 30 * 24 * time.Hour,
	})
	if err != nil {
		t.Fatalf("janitor.New: %v", err)
	}
	dropped, retained, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions: %v", err)
	}
	key := today.Format("2006-01-02")
	// Before the fix a paused (disabled) node was excluded from the purge floor
	// and today's partition was dropped under it. Now the paused node holds
	// the floor, so the partition must be retained for it.
	for _, d := range dropped {
		if d == key {
			t.Fatalf("janitor dropped today's partition %s under paused node %s (retained=%v)", key, targetID, retained)
		}
	}
	// The janitor reports the first blocking reason it finds (an open sim
	// transaction can come before the paused node's cursor); the end-to-end
	// check after resume below proves the paused node gets its data.
	if retained[key] == "" {
		t.Fatalf("today's partition %s neither dropped nor retained (retained=%v)", key, retained)
	}

	if err := op.ResumeSpoke(ctx, "sim", targetID); err != nil {
		t.Fatalf("ResumeSpoke: %v", err)
	}
	if err := env.startAgent(env.agents[target]); err != nil {
		t.Fatalf("restart resumed agent: %v", err)
	}
	waitUntil(t, 30*time.Second, "resumed spoke active", func() (bool, error) {
		var status string
		if err := env.world.Hub.Pool.QueryRow(ctx,
			`SELECT status FROM hs_node WHERE node_id = $1`, targetID).Scan(&status); err != nil {
			return false, err
		}
		return status == "active", nil
	})
	quiesceOK(t, ctx, env, 45*time.Second)
	// The dropped partition took the hub->spoke commit with it: the resumed
	// active spoke never receives product 9001 and there is a silent gap.
	requireNoViolations(t, ctx, env.world, "I2_hub_rows_on_spokes")
}

func TestAdversarial_CaptureReplicaRoleBypass(t *testing.T) {
	env, ctx := newAdversarialEnv(t, 41, 2)
	spoke := env.world.Spokes[0]
	tx, err := spoke.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin replica-role tx: %v", err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role = replica`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("set replica role: %v", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO public.sale (site_id, sale_id, total, qty) VALUES ($1, 990001, 123, 1)`,
		spoke.ID); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("replica-role write: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit replica-role write: %v", err)
	}
	quiesceOK(t, ctx, env, 30*time.Second)
	requireNoViolations(t, ctx, env.world, "I1_spoke_rows_on_hub")
}

func TestAdversarial_TruncateBlockedOutsideLoader(t *testing.T) {
	env, ctx := newAdversarialEnv(t, 42, 2)
	spoke := env.world.Spokes[0]
	if _, err := spoke.Pool.Exec(ctx,
		`INSERT INTO public.sale (site_id, sale_id, total, qty) VALUES ($1, 1, 10, 1)`, spoke.ID); err != nil {
		t.Fatalf("seed sale: %v", err)
	}
	quiesceOK(t, ctx, env, 30*time.Second)

	// Plain TRUNCATE on a synced table outside the loader must raise.
	_, err := spoke.Pool.Exec(ctx, `TRUNCATE public.sale`)
	if err == nil {
		t.Fatal("TRUNCATE public.sale succeeded, want hs_block_truncate error")
	}
	if !strings.Contains(err.Error(), "TRUNCATE is not allowed") {
		t.Fatalf("TRUNCATE error = %q, want hs_block_truncate error", err)
	}
	var n int
	if err := spoke.Pool.QueryRow(ctx, `SELECT count(*) FROM public.sale`).Scan(&n); err != nil {
		t.Fatalf("count sales: %v", err)
	}
	if n != 1 {
		t.Fatalf("sales after blocked truncate = %d, want 1", n)
	}

}

func TestAdversarial_CaptureReplicaTruncateBypass(t *testing.T) {
	env, ctx := newAdversarialEnv(t, 43, 2)
	spoke := env.world.Spokes[0]
	if _, err := spoke.Pool.Exec(ctx,
		`INSERT INTO public.sale (site_id, sale_id, total, qty) VALUES ($1, 1, 10, 1)`, spoke.ID); err != nil {
		t.Fatalf("seed sale: %v", err)
	}
	quiesceOK(t, ctx, env, 30*time.Second)

	// A replica-role TRUNCATE bypasses hs_no_truncate and destroys local data
	// without capture; the hub keeps its row and the two nodes silently diverge.
	tx, err := spoke.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin replica truncate tx: %v", err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role = replica`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("set replica role: %v", err)
	}
	// The TRUNCATE guard is ENABLE ALWAYS, so it fires under replica too.
	_, terr := tx.Exec(ctx, `TRUNCATE public.sale`)
	_ = tx.Rollback(ctx)
	if terr == nil {
		t.Fatalf("replica-role TRUNCATE succeeded; hs_no_truncate must fire under session_replication_role=replica")
	}
	if !strings.Contains(terr.Error(), "TRUNCATE is not allowed") {
		t.Fatalf("replica-role TRUNCATE error = %v, want the hs_block_truncate guard", terr)
	}
	quiesceOK(t, ctx, env, 30*time.Second)
	var spokeRows, hubRows int
	if err := spoke.Pool.QueryRow(ctx, `SELECT count(*) FROM public.sale`).Scan(&spokeRows); err != nil {
		t.Fatalf("count spoke sales: %v", err)
	}
	if err := env.world.Hub.Pool.QueryRow(ctx,
		`SELECT count(*) FROM public.sale WHERE site_id = $1 AND sale_id = 1`, spoke.ID).Scan(&hubRows); err != nil {
		t.Fatalf("count hub sales: %v", err)
	}
	if spokeRows != hubRows {
		t.Fatalf("replica truncate caused silent divergence: spoke rows=%d hub rows=%d for %s",
			spokeRows, hubRows, spoke.ID)
	}
}

func TestAdversarial_BackfillStaleImage(t *testing.T) {
	env, ctx := newAdversarialEnv(t, 51, 2)
	spoke := env.world.Spokes[0]
	if _, err := spoke.Pool.Exec(ctx, `
		INSERT INTO public.sale (site_id, sale_id, total, qty)
		SELECT $1, gs, 100, 1 FROM generate_series(1, 20) AS gs`, spoke.ID); err != nil {
		t.Fatalf("seed sales: %v", err)
	}
	quiesceOK(t, ctx, env, 30*time.Second)

	// A gate on hs_outbox blocks the backfill's I insert after its chunk
	// snapshot has been materialized, letting a normal update commit first.
	if _, err := spoke.Pool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION public.sim_backfill_gate() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.table_name = 'public.sale' AND NEW.op = 'I' THEN
				PERFORM pg_advisory_xact_lock(742198311);
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER sim_backfill_gate BEFORE INSERT ON public.hs_outbox
		FOR EACH ROW EXECUTE FUNCTION public.sim_backfill_gate();`); err != nil {
		t.Fatalf("install backfill gate: %v", err)
	}
	conn, err := spoke.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire blocker conn: %v", err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(742198311)`); err != nil {
		t.Fatalf("acquire advisory lock: %v", err)
	}
	type bfResult struct {
		res admin.BackfillResult
		err error
	}
	done := make(chan bfResult, 1)
	go func() {
		res, err := admin.Backfill(ctx, spoke.Pool, admin.BackfillOptions{Table: "public.sale", ChunkRows: 100})
		done <- bfResult{res: res, err: err}
	}()
	// Wait until the backfill is blocked on the advisory lock after SELECTing
	// the old row image.
	waitUntil(t, 20*time.Second, "backfill blocked on gate", func() (bool, error) {
		var n int
		err := spoke.Pool.QueryRow(ctx, `
			SELECT count(*) FROM pg_stat_activity
			 WHERE datname = current_database()
			   AND state = 'active'
			   AND wait_event_type = 'Lock'
			   AND query LIKE 'WITH chunk AS MATERIALIZED%'`).Scan(&n)
		return n > 0, err
	})
	// The chunk holds FOR SHARE row locks, so the writer must wait for the
	// backfill to commit and then take the higher commit number. Run it
	// concurrently: blocking here would deadlock against the gate.
	writerDone := make(chan error, 1)
	go func() {
		_, err := spoke.Pool.Exec(ctx,
			`UPDATE public.sale SET total = 777 WHERE site_id = $1 AND sale_id = 1`, spoke.ID)
		writerDone <- err
	}()
	select {
	case err := <-writerDone:
		t.Fatalf("racing writer committed while the backfill chunk was uncommitted (err=%v); chunk rows must be locked", err)
	case <-time.After(500 * time.Millisecond):
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_unlock(742198311)`); err != nil {
		t.Fatalf("release advisory lock: %v", err)
	}
	if err := <-writerDone; err != nil {
		t.Fatalf("racing writer update: %v", err)
	}
	bf := <-done
	if bf.err != nil {
		t.Fatalf("Backfill: %v", bf.err)
	}
	quiesceOK(t, ctx, env, 45*time.Second)
	// The backfill's stale I row got a later commit number than the update and
	// overwrote the newer total on the hub: hub must equal the spoke.
	requireNoViolations(t, ctx, env.world, "I1_spoke_rows_on_hub")
}

type lifecycleWrite struct {
	sender   string
	receiver string
	channel  string
	commitNo int64
	table    string
	keyID    int64
	siteID   string
	name     string
	total    int64
	maxAcked int64
}

func TestAdversarial_LifecycleFuzz(t *testing.T) {
	seeds := adversarialSeeds(t)
	for _, seed := range seeds {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			env, ctx := newAdversarialEnv(t, seed, 2)
			w := env.world
			hubID := w.Hub.ID
			op := ops.New(w.Hub.Pool, ops.Options{Clock: clock.Real{}})
			var writes []*lifecycleWrite
			var nextProduct int64 = 10000
			var nextSale int64 = 10000
			stop := make([]bool, len(w.Spokes))

			writeProduct := func() {
				nextProduct++
				id := nextProduct
				name := fmt.Sprintf("lc-%s-%d", hubID, id)
				putProduct(t, ctx, w.Hub.Pool, id, name)
				var cno int64
				if err := w.Hub.Pool.QueryRow(ctx, `
					SELECT max(t.commit_no)
					  FROM hs_txn t
					  JOIN hs_outbox o ON o.day = t.day AND o.txid = t.txid AND o.channel = t.channel
					 WHERE t.channel = 'catalog' AND o.table_name = 'public.product'
					   AND (o.pk->>'product_id')::bigint = $1`, id).Scan(&cno); err != nil {
					t.Fatalf("product commit no: %v", err)
				}
				for _, s := range w.Spokes {
					writes = append(writes, &lifecycleWrite{
						sender: hubID, receiver: s.ID, channel: "catalog",
						commitNo: cno, table: "public.product", keyID: id, name: name,
					})
				}
			}
			writeSale := func(idx int) {
				nextSale++
				id := nextSale
				s := w.Spokes[idx]
				if _, err := s.Pool.Exec(ctx,
					`INSERT INTO public.sale (site_id, sale_id, total, qty) VALUES ($1, $2, $3, 1)`,
					s.ID, id, id*3); err != nil {
					t.Fatalf("lifecycle sale insert: %v", err)
				}
				var cno int64
				if err := s.Pool.QueryRow(ctx, `
					SELECT max(t.commit_no)
					  FROM hs_txn t
					  JOIN hs_outbox o ON o.day = t.day AND o.txid = t.txid AND o.channel = t.channel
					 WHERE t.channel = 'trading' AND o.table_name = 'public.sale'
					   AND (o.pk->>'sale_id')::bigint = $1`, id).Scan(&cno); err != nil {
					t.Fatalf("sale commit no: %v", err)
				}
				writes = append(writes, &lifecycleWrite{
					sender: s.ID, receiver: hubID, channel: "trading",
					commitNo: cno, table: "public.sale", keyID: id, siteID: s.ID, total: id * 3,
				})
			}
			pollAcks := func() {
				for _, n := range append([]*Node{w.Hub}, w.Spokes...) {
					for _, s := range w.Spokes {
						if n.ID == s.ID {
							continue
						}
						var peer string
						if n.ID == hubID {
							peer = s.ID
						} else {
							peer = hubID
						}
						rows, err := n.Pool.Query(ctx,
							`SELECT channel, acked_no FROM hs_cursor WHERE peer = $1`, peer)
						if err != nil {
							t.Fatalf("poll acks on %s: %v", n.ID, err)
						}
						for rows.Next() {
							var ch string
							var acked int64
							if err := rows.Scan(&ch, &acked); err != nil {
								rows.Close()
								t.Fatalf("scan ack: %v", err)
							}
							for _, wr := range writes {
								if wr.sender == n.ID && wr.receiver == peer && wr.channel == ch && wr.commitNo <= acked && acked > wr.maxAcked {
									wr.maxAcked = acked
								}
							}
						}
						rows.Close()
					}
				}
			}
			resumeAll := func() {
				for i, s := range w.Spokes {
					if stop[i] {
						if err := env.startAgent(env.agents[i]); err != nil {
							t.Fatalf("restart agent %s: %v", s.ID, err)
						}
						stop[i] = false
					}
					// Ensure node is active; ResumeSpoke does active when
					// cursors exist, otherwise leave needs_load for the load
					// trigger from hello.
					if err := op.ResumeSpoke(ctx, "sim", s.ID); err != nil {
						t.Fatalf("ResumeSpoke %s: %v", s.ID, err)
					}
					if !env.agents[i].isRunning() {
						if err := env.startAgent(env.agents[i]); err != nil {
							t.Fatalf("start agent %s: %v", s.ID, err)
						}
					}
				}
				waitUntil(t, 45*time.Second, "all spokes active", func() (bool, error) {
					for _, s := range w.Spokes {
						var st string
						if err := w.Hub.Pool.QueryRow(ctx,
							`SELECT status FROM hs_node WHERE node_id = $1`, s.ID).Scan(&st); err != nil {
							return false, err
						}
						if st != "active" {
							return false, nil
						}
					}
					return true, nil
				})
			}

			for stepIdx, step := range GenerateLifecycleSteps(w, 10) {
				spokeIdx := step.Spoke
				if spokeIdx < 0 {
					spokeIdx = 0
				}
				spoke := w.Spokes[spokeIdx]
				switch step.Action {
				case LifecycleWrite:
					if step.Spoke < 0 {
						writeProduct()
					} else {
						writeSale(spokeIdx)
					}
				case LifecyclePause:
					if err := op.PauseSpoke(ctx, "sim", spoke.ID); err != nil {
						t.Fatalf("PauseSpoke: %v", err)
					}
				case LifecycleDisable:
					if !stop[spokeIdx] {
						if err := env.stopAgent(env.agents[spokeIdx]); err != nil {
							t.Fatalf("stop agent: %v", err)
						}
						stop[spokeIdx] = true
					}
					if err := op.PauseSpoke(ctx, "sim", spoke.ID); err != nil {
						t.Fatalf("disable spoke: %v", err)
					}
				case LifecycleResume:
					if err := op.ResumeSpoke(ctx, "sim", spoke.ID); err != nil {
						t.Fatalf("ResumeSpoke: %v", err)
					}
					if stop[spokeIdx] {
						if err := env.startAgent(env.agents[spokeIdx]); err != nil {
							t.Fatalf("restart agent: %v", err)
						}
						stop[spokeIdx] = false
					}
				case LifecycleNeedsLoad:
					if stop[spokeIdx] {
						if err := env.startAgent(env.agents[spokeIdx]); err != nil {
							t.Fatalf("restart agent before reload: %v", err)
						}
						stop[spokeIdx] = false
					}
					if err := admin.ReloadNode(ctx, w.Hub.Pool, spoke.ID); err != nil {
						t.Fatalf("ReloadNode: %v", err)
					}
					waitUntil(t, 45*time.Second, "reload completes", func() (bool, error) {
						var st string
						if err := w.Hub.Pool.QueryRow(ctx,
							`SELECT status FROM hs_node WHERE node_id = $1`, spoke.ID).Scan(&st); err != nil {
							return false, err
						}
						return st == "active", nil
					})
				case LifecyclePurge:
					j, err := janitor.New(janitor.Options{
						Pool: w.Hub.Pool, Clock: clock.Real{}, LocalGroup: "hub",
					})
					if err != nil {
						t.Fatalf("janitor.New: %v", err)
					}
					if _, _, err := j.PurgePartitions(ctx); err != nil {
						t.Fatalf("PurgePartitions: %v", err)
					}
				case LifecycleRewind:
					to := time.Now().UTC().Add(-time.Second)
					if stepIdx%2 == 0 {
						if _, err := admin.Rewind(ctx, w.Hub.Pool, spoke.ID, to, "sim"); err != nil {
							t.Fatalf("Rewind %s: %v", spoke.ID, err)
						}
					} else {
						if _, err := admin.RewindLocal(ctx, spoke.Pool, to, "sim"); err != nil {
							t.Fatalf("RewindLocal %s: %v", spoke.ID, err)
						}
					}
				}
				pollAcks()
			}

			resumeAll()
			pollAcks()
			quiesceOK(t, ctx, env, 60*time.Second)
			pollAcks()
			// Rewind deletes sender-side batch rows while receivers retain
			// their hs_applied_batch history, so I4's sender-batch coverage
			// does not apply after an operator rewind. Check all data,
			// conflict-log, stuck-batch and LWW-convergence invariants instead.
			requireNoViolations(t, ctx, env.world,
				"I1_spoke_rows_on_hub", "I2_hub_rows_on_spokes", "I3_shared_tables_identical",
				"I5_no_stuck_batch", "I6_conflict_log_explains_lww", "I8_lww_convergence")

			// Final no-silent-gap check: every commit ever acknowledged for a
			// receiver is present on that receiver.
			for _, wr := range writes {
				if wr.commitNo > wr.maxAcked {
					continue
				}
				switch wr.table {
				case "public.product":
					pool := w.Node(wr.receiver).Pool
					ok := false
					waitUntil(t, 10*time.Second, fmt.Sprintf("acked product %d on %s", wr.keyID, wr.receiver), func() (bool, error) {
						name, found := productName(t, ctx, pool, wr.keyID)
						if found && name == wr.name {
							ok = true
							return true, nil
						}
						return false, nil
					})
					_ = ok
				case "public.sale":
					var total int64
					err := w.Node(wr.receiver).Pool.QueryRow(ctx,
						`SELECT total FROM public.sale WHERE site_id = $1 AND sale_id = $2`,
						wr.siteID, wr.keyID).Scan(&total)
					if err == pgx.ErrNoRows || (err == nil && total != wr.total) {
						t.Fatalf("acked sale commit %d for %s is missing or stale on %s (total=%d want %d)",
							wr.commitNo, wr.siteID, wr.receiver, total, wr.total)
					}
					if err != nil {
						t.Fatalf("read acked sale on %s: %v", wr.receiver, err)
					}
				}
			}
			t.Logf("lifecycle seed=%d phase=done writes=%d", seed, len(writes))
		})
	}
}
