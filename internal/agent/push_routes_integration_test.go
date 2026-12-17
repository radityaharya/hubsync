//go:build integration

package agent_test

import (
	"net/http"
	"testing"
)

// D-037.1 (optimisation only): once the agent knows the routes (config_version
// above 0) it pushes only rows of tables with an enabled route from its group
// to hub. Rows of other tables are acknowledged locally without being sent.

func routedAgentSetup(t *testing.T, configVersion int) (*iHub, func() (sent int)) {
	t.Helper()
	pool, ctx := setupCapturedTable(t, "store1", "trading", "t_routed")
	iExec(t, ctx, pool, `CREATE TABLE public.t_unrouted (id int PRIMARY KEY, v text)`)
	iExec(t, ctx, pool, `CREATE TRIGGER hs_cap_t_unrouted AFTER INSERT OR UPDATE OR DELETE ON public.t_unrouted
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`)
	iExec(t, ctx, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active') ON CONFLICT DO NOTHING`)
	iExec(t, ctx, pool, `INSERT INTO hs_channel (channel) VALUES ('trading') ON CONFLICT DO NOTHING`)
	for _, tb := range []string{"t_routed", "t_unrouted"} {
		iExec(t, ctx, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
			VALUES ('public.'||$1, 'trading', 'row', ARRAY['id'])`, tb)
	}
	iExec(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.t_routed', 'store', 'hub')`)
	iExec(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.t_unrouted', 'hub', 'store')`)
	iExec(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', $1::int::text)
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`, configVersion)
	insertRowsInTxn(t, ctx, pool, "t_routed", 1, 2)
	insertRowsInTxn(t, ctx, pool, "t_unrouted", 1, 2, 3)

	hub := newIHub(t, func(n int, rec iHubRecord, w http.ResponseWriter) { w.WriteHeader(http.StatusOK) })
	a := newIntegrationAgent(t, hub.URL(), pool, nil, 0)
	return hub, func() int {
		sent, err := a.PushChannel(ctx, "trading")
		if err != nil {
			t.Fatalf("PushChannel: %v", err)
		}
		if got := iQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_batch WHERE status IN ('ready','sent','failed')`); got != 0 {
			t.Fatalf("open batches = %d, want 0", got)
		}
		return sent
	}
}

func TestAgentPush_SkipsTablesWithoutRouteToHub(t *testing.T) {
	hub, push := routedAgentSetup(t, 1)
	push()
	var routed, unrouted int
	for _, req := range hub.reqs() {
		for _, r := range req.Rows {
			switch r.T {
			case "public.t_routed":
				routed++
			case "public.t_unrouted":
				unrouted++
			}
		}
	}
	if routed != 2 || unrouted != 0 {
		t.Fatalf("pushed rows routed=%d unrouted=%d, want 2 and 0", routed, unrouted)
	}
}

func TestAgentPush_NoConfigYetPushesEverything(t *testing.T) {
	hub, push := routedAgentSetup(t, 0)
	push()
	n := 0
	for _, req := range hub.reqs() {
		n += len(req.Rows)
	}
	if n != 5 {
		t.Fatalf("pushed rows = %d, want 5 (routes unknown, config_version 0: the hub decides)", n)
	}
}
