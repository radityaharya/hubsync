//go:build integration

package m2_test

import (
	"context"
	"net/http"
	"testing"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
)

// Spec section 7 error table: a blocked or disabled node gets 403 node_blocked
// on /v1/hello, /v1/load/begin and /v1/pull; hello does not hand out work.
func TestM2_BlockedNodeCannotLoadOrPull(t *testing.T) {
	for _, status := range []string{"blocked", "disabled"} {
		t.Run(status, func(t *testing.T) {
			ctx := context.Background()
			const nodeID = "store1"
			token := "m2-" + status + "-token-0123456789abcdef"
			h := testutil.StartHub(t)
			if err := admin.RegisterNodeWithToken(ctx, h.Pool, nodeID, "store", token); err != nil {
				t.Fatalf("register %s: %v", nodeID, err)
			}
			m2Exec(t, h.Pool, `UPDATE hs_node SET status = $1 WHERE node_id = $2`, status, nodeID)

			// /v1/hello: 403 node_blocked, no reload_required work handed out,
			// and the node status stays blocked/disabled.
			code, _, body := m2HTTP(t, http.MethodPost, h.URL+"/v1/hello", token, nodeID, nil,
				m2HelloBody(t, nodeID))
			if code != http.StatusForbidden {
				t.Fatalf("hello status = %d, want 403: %s", code, body)
			}
			if got := m2ErrorCode(t, body); got != "node_blocked" {
				t.Fatalf("hello error code = %q, want node_blocked", got)
			}
			if got := m2NodeStatus(t, h.Pool, nodeID); got != status {
				t.Fatalf("hub node status after hello = %q, want %q", got, status)
			}
			// Blocked/disabled /v1/hello must not refresh last_seen so janitor
			// MarkOfflineNodes can still evict long-paused nodes past max_outbox_age.
			if lastSeen := m2LastSeen(t, h.Pool, nodeID); lastSeen != nil {
				t.Fatalf("hub node last_seen = %v after %s hello, want NULL (unchanged)", lastSeen, status)
			}

			// /v1/load/begin: 403 node_blocked.
			code, _, body = m2HTTP(t, http.MethodPost, h.URL+"/v1/load/begin", token, nodeID, nil, nil)
			if code != http.StatusForbidden {
				t.Fatalf("load/begin status = %d, want 403: %s", code, body)
			}
			if got := m2ErrorCode(t, body); got != "node_blocked" {
				t.Fatalf("load/begin error code = %q, want node_blocked", got)
			}

			// /v1/pull: 403 node_blocked.
			code, _, body = m2HTTP(t, http.MethodGet, h.URL+"/v1/pull?channel=catalog", token, nodeID, nil, nil)
			if code != http.StatusForbidden {
				t.Fatalf("pull status = %d, want 403: %s", code, body)
			}
			if got := m2ErrorCode(t, body); got != "node_blocked" {
				t.Fatalf("pull error code = %q, want node_blocked", got)
			}

			if got := m2NodeStatus(t, h.Pool, nodeID); got != status {
				t.Fatalf("hub node status after blocked endpoints = %q, want %q", got, status)
			}
		})
	}
}
