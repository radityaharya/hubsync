//go:build integration

package apply_test

import (
	"fmt"
	"testing"

	"github.com/google/uuid"

	"hubsync/internal/apply"
)

// TestAdvLWW_TiesSkewAndNodeIDTiebreak walks the last-write-wins rule of spec
// section 8: the incoming row replaces the local row only if
// (updated_at, updated_by) is strictly greater, comparing updated_by as text
// (byte order, COLLATE "C") on a timestamp tie. A tie on both keeps the local
// row. Every case runs on the fast and the sequential path and must agree on
// the winner and on the conflict-log decision.
func TestAdvLWW_TiesSkewAndNodeIDTiebreak(t *testing.T) {
	cases := []struct {
		name                 string
		localAt, localBy     string
		incomingAt, incoming string
		wantIncomingWins     bool
	}{
		{"equal ts, greater node id wins", "2026-01-01T00:00:00Z", "a", "2026-01-01T00:00:00Z", "b", true},
		{"equal ts, smaller node id loses", "2026-01-01T00:00:00Z", "b", "2026-01-01T00:00:00Z", "a", false},
		{"equal ts and node id keeps local", "2026-01-01T00:00:00Z", "a", "2026-01-01T00:00:00Z", "a", false},
		{"one microsecond newer beats a greater local node id", "2026-01-01T00:00:00Z", "z", "2026-01-01T00:00:00.000001Z", "a", true},
		{"one microsecond older loses despite a greater node id", "2026-01-01T00:00:00.000001Z", "a", "2026-01-01T00:00:00Z", "z", false},
		{"same instant spelled with an offset is a tie", "2026-01-01T00:00:00Z", "a", "2026-01-01T01:00:00+01:00", "b", true},
		{"same instant with an offset and a smaller id loses", "2026-01-01T00:00:00Z", "b", "2026-01-01T01:00:00+01:00", "a", false},
		{"node ids compare as text not numbers", "2026-01-01T00:00:00Z", "node-9", "2026-01-01T00:00:00Z", "node-10", false},
		{"upper case sorts before lower case", "2026-01-01T00:00:00Z", "a", "2026-01-01T00:00:00Z", "B", false},
		{"empty node id loses to any id", "2026-01-01T00:00:00Z", "", "2026-01-01T00:00:00Z", "a", true},
		{"non ASCII node id sorts by bytes", "2026-01-01T00:00:00Z", "z", "2026-01-01T00:00:00Z", "é", true},
		{"skew: local clock far in the future keeps local", "2099-01-01T00:00:00Z", "a", "2026-06-01T00:00:00Z", "z", false},
		{"skew: incoming clock far in the future wins", "2026-06-01T00:00:00Z", "z", "2099-01-01T00:00:00Z", "a", true},
		{"pre-epoch timestamps order correctly", "1969-12-31T23:59:59Z", "a", "1969-12-31T23:59:59.5Z", "a", true},
	}
	for _, p := range advPaths {
		for i, tc := range cases {
			t.Run(p.name+"/"+tc.name, func(t *testing.T) {
				pool := setupLWWDB(t)
				seedLWWRow(t, pool, "c1", "local", tc.localAt, tc.localBy)
				a := advApplier(t, pool, p.force)
				body := encodeBatch(t, header(uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("adv-lww-%d", i))), 0, 1, 1, 1),
					batchRow{c: 1, seq: 1, origin: "storeA", table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
						row: lwwRowJSON("c1", "incoming", tc.incomingAt, tc.incoming)})
				if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
					t.Fatalf("apply = (%q, %v)", res, err)
				}
				row := getLWWRow(t, pool, "c1")
				wantName, wantBy, wantDecision := "local", tc.localBy, "local_won"
				if tc.wantIncomingWins {
					wantName, wantBy, wantDecision = "incoming", tc.incoming, "incoming_won"
				}
				if row.name != wantName || row.updatedBy != wantBy {
					t.Fatalf("winner = (%q, %q), want (%q, %q)", row.name, row.updatedBy, wantName, wantBy)
				}
				cl := lwwConflicts(t, pool)
				if len(cl) != 1 || cl[0].decision != wantDecision || cl[0].origin != "storeA" {
					t.Fatalf("conflict log = %+v, want one %s from storeA (losing writes are never silent)", cl, wantDecision)
				}
			})
		}
	}
}

// TestAdvLWW_IdenticalIncomingIsSilentAndIdempotent: an incoming row equal to
// the local row is not a conflict and changes nothing, even on a full tie.
func TestAdvLWW_IdenticalIncomingIsSilentAndIdempotent(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupLWWDB(t)
			mustExec(t, pool, `INSERT INTO app.customer (customer_id, name, note, updated_at, updated_by)
				VALUES ('c1','same','n','2026-01-01T00:00:00Z','a')`)
			a := advApplier(t, pool, p.force)
			advMustApply(t, a, batchRow{origin: "storeA", table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
				row: lwwRowJSON("c1", "same", "2026-01-01T00:00:00Z", "a")})
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log`); got != 0 {
				t.Fatalf("conflict rows = %d, want 0 for an identical row", got)
			}
		})
	}
}

// TestAdvLWW_ConvergesForEveryOrderOfThreeWriters applies the same three
// writes (one timestamp tie decided by node id) in all six orders, one write
// per batch, on both paths: every database must end in the identical state.
func TestAdvLWW_ConvergesForEveryOrderOfThreeWriters(t *testing.T) {
	writes := []batchRow{
		{origin: "s1", table: lwwTable, op: "U", pk: lwwPKJSON("c1"), row: lwwRowJSON("c1", "w1", "2026-01-01T00:00:01Z", "a")},
		{origin: "s2", table: lwwTable, op: "U", pk: lwwPKJSON("c1"), row: lwwRowJSON("c1", "w2", "2026-01-01T00:00:02Z", "B")},
		{origin: "s3", table: lwwTable, op: "U", pk: lwwPKJSON("c1"), row: lwwRowJSON("c1", "w3", "2026-01-01T00:00:02Z", "a")},
	}
	perms := [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}
	var wantN int
	var wantDigest string
	first := true
	for _, p := range advPaths {
		for _, perm := range perms {
			pool := setupLWWDB(t)
			seedLWWRow(t, pool, "c1", "seed", "2025-12-31T00:00:00Z", "seed")
			a := advApplier(t, pool, p.force)
			for _, idx := range perm {
				advMustApply(t, a, writes[idx])
			}
			n, d := tableDigest(t, pool, lwwTable, "customer_id")
			if row := getLWWRow(t, pool, "c1"); row.name != "w3" {
				t.Fatalf("%s order %v: winner %q, want w3 (tie on ts, 'a' > 'B' bytewise)", p.name, perm, row.name)
			}
			if first {
				wantN, wantDigest, first = n, d, false
			} else if n != wantN || d != wantDigest {
				t.Fatalf("%s order %v diverged: (%d,%s) vs (%d,%s)", p.name, perm, n, d, wantN, wantDigest)
			}
		}
	}
}

// TestAdvLWW_IntraBatchBackwardClockDiverges documents a fast/sequential
// difference that only appears when one origin's clock steps backwards inside
// one batch (updated_at 10 s, then 5 s for the same key). The collapse keeps
// the LAST change (5 s), the sequential path keeps the GREATEST version (10 s).
func TestAdvLWW_IntraBatchBackwardClockDiverges(t *testing.T) {
	t.Skip("QUESTION: spec section 8 collapse ('only the last change per primary key matters') vs LWW rule (greater version wins) disagree when updated_at goes backwards inside one batch; T-APPLY-6 requires identical paths. Needs an advisor ruling (collapse LWW rows by max version, or accept)")
	var states []string
	for _, p := range advPaths {
		pool := setupLWWDB(t)
		seedLWWRow(t, pool, "c1", "local", "2026-01-01T00:00:01Z", "a")
		a := advApplier(t, pool, p.force)
		advMustApply(t, a,
			batchRow{c: 1, table: lwwTable, op: "U", pk: lwwPKJSON("c1"), row: lwwRowJSON("c1", "ten", "2026-01-01T00:00:10Z", "a")},
			batchRow{c: 2, table: lwwTable, op: "U", pk: lwwPKJSON("c1"), row: lwwRowJSON("c1", "five", "2026-01-01T00:00:05Z", "a")})
		states = append(states, getLWWRow(t, pool, "c1").name)
	}
	if states[0] != states[1] {
		t.Fatalf("fast=%s sequential=%s", states[0], states[1])
	}
}
