package agent

// Spec section 6, "On an agent the predicate is simpler: every row of the
// channel whose table has a route from the agent's group to hub". D-037.1: this
// is an optimisation only. The hub enforces the same rule on every pushed row
// and skips what it may not take, so a stale or missing local config can never
// cause data loss or a wrong apply, only wasted bytes.
//
// The predicate is plain SQL over the agent's own hs_route and hs_node tables,
// so the row count of the batch header and the streamed rows are evaluated in
// the same query snapshot as the batch content. Until the agent has fetched a
// config (hs_meta config_version absent or 0), or when its own hs_node row is
// missing, it knows no routes and sends every row, exactly as before; the hub
// then decides.
//
// Rows of an unrouted table that were captured before the agent knew a route
// for it are acknowledged locally and never sent: a route added later applies
// to transactions that commit from then on, and `admin backfill` re-emits older
// rows (spec section 6).
const pushRoutePredicate = `AND (
  NOT EXISTS (SELECT 1 FROM hs_meta m WHERE m.key = 'config_version' AND m.value ~ '^[0-9]+$' AND m.value::bigint > 0)
  OR NOT EXISTS (SELECT 1 FROM hs_node n WHERE n.node_id = $4)
  OR EXISTS (
    SELECT 1
      FROM hs_route r
      JOIN hs_node self ON self.node_group = r.from_group
     WHERE self.node_id = $4
       AND r.table_name = o.table_name
       AND r.enabled
       AND r.to_group = 'hub'))`

// pushRouting returns the outbox routing predicate of an agent. The peer is
// always the hub; $4 is this node's id.
func pushRouting(nodeID string) func(peer, channel string) (string, []any, error) {
	return func(string, string) (string, []any, error) {
		return pushRoutePredicate, []any{nodeID}, nil
	}
}
