//go:build integration

package upgrade

import (
	"strings"
	"testing"
	"time"
)

// backlogSQL counts the captured trading transactions the hub has not acked
// (the same definition as the agent's backlog telemetry: hs_txn above
// hs_cursor.acked_no for peer hub; a missing cursor row means 0).
const backlogSQL = `SELECT count(*) FROM hs_txn t
	LEFT JOIN hs_cursor c ON c.peer = 'hub' AND c.channel = t.channel
	WHERE t.channel = 'trading' AND t.commit_no IS NOT NULL AND t.commit_no > coalesce(c.acked_no, 0)`

const (
	convergeTimeout = 3 * time.Minute
	oldVersionLabel = "old-0f04caa"
)

// metaValue reads one hs_meta value ("" when absent).
func metaValue(f *fleet, key string) string {
	var v string
	err := f.hub.pool.QueryRow(ctxBG(), `SELECT coalesce((SELECT value FROM hs_meta WHERE key = $1), '')`, key).Scan(&v)
	if err != nil {
		f.t.Fatalf("read hs_meta %s: %v", key, err)
	}
	return v
}

func warnCount(path string) int {
	return len(logGrep(path, "level=WARN")) + len(logGrep(path, "level=ERROR"))
}

// assertSteadySyncing checks that every running agent is still completing
// hellos against the hub and that its log gains no WARN or ERROR line over a
// few poll intervals.
func (f *fleet) assertSteadySyncing(what string) {
	f.t.Helper()
	before := map[string]int{}
	seen := map[string]time.Time{}
	for _, s := range f.spokes {
		before[s.id] = warnCount(s.proc.log)
		var ts time.Time
		if err := f.hub.pool.QueryRow(ctxBG(), `SELECT last_seen FROM hs_node WHERE node_id = $1`, s.id).Scan(&ts); err != nil {
			f.t.Fatalf("last_seen %s: %v", s.id, err)
		}
		seen[s.id] = ts
	}
	time.Sleep(4 * time.Second)
	for _, s := range f.spokes {
		if s.proc.exited() {
			f.t.Fatalf("%s (%s) exited %s:\n%s", s.id, s.ver, what, tail(s.proc.logText(), 15))
		}
		if after := warnCount(s.proc.log); after != before[s.id] {
			f.t.Errorf("%s (%s) logged %d new WARN/ERROR lines %s:\n%s", s.id, s.ver, after-before[s.id], what,
				strings.Join(logGrep(s.proc.log, "level=WARN"), "\n"))
		}
		var ts time.Time
		if err := f.hub.pool.QueryRow(ctxBG(), `SELECT last_seen FROM hs_node WHERE node_id = $1`, s.id).Scan(&ts); err != nil {
			f.t.Fatalf("last_seen %s: %v", s.id, err)
		}
		if !ts.After(seen[s.id]) {
			f.t.Errorf("%s (%s) did not say hello to the hub %s (last_seen %s unchanged)", s.id, s.ver, what, ts)
		}
	}
}

// upgradeHub is the documented hub step: stop, migrate status/up, capture
// install --all, start the new hub. Returns the migrate outputs.
func (f *fleet) upgradeHub() (statusBefore, upOut, statusAfter string) {
	f.t.Helper()
	f.stopHub()
	statusBefore = mustCLI(f.t, f.newBin, "admin", "migrate", "status", "--config", f.hub.cfgPath)
	upOut = mustCLI(f.t, f.newBin, "admin", "migrate", "up", "--config", f.hub.cfgPath)
	statusAfter = mustCLI(f.t, f.newBin, "admin", "migrate", "status", "--config", f.hub.cfgPath)
	mustCLI(f.t, f.newBin, "admin", "capture", "install", "--all", "--config", f.hub.cfgPath)
	mustCLI(f.t, f.newBin, "admin", "capture", "verify", "--config", f.hub.cfgPath)
	f.startHub("new")
	return statusBefore, upOut, statusAfter
}

// upgradeAgent is the documented agent step: stop the agent, run the new
// binary's capture install --all and verify, start the new agent.
func (f *fleet) upgradeAgent(s *node) {
	f.t.Helper()
	f.stopAgent(s)
	mustCLI(f.t, f.newBin, "admin", "capture", "install", "--all", "--config", s.cfgPath)
	mustCLI(f.t, f.newBin, "admin", "capture", "verify", "--config", s.cfgPath)
	f.startAgent(s, "new")
}

// TestUPG1_HubFirstThenAgentsOneByOne rehearses the documented rollout with
// traffic in flight: old hub and two old agents; stop the old hub, migrate,
// start the new hub while the old agents keep running (they send no telemetry
// and the old hello shape); then upgrade the agents one at a time.
func TestUPG1_HubFirstThenAgentsOneByOne(t *testing.T) {
	f := newOldFleet(t, 2)
	f.startTraffic()
	f.waitConverged("old fleet warm-up", convergeTimeout)
	t.Logf("old fleet: hub schema %s", mustCLI(t, f.oldBin, "admin", "migrate", "status", "--config", f.hub.cfgPath))

	// Phase 1: hub first. Traffic keeps writing on every node while the hub is down.
	before, up, after := f.upgradeHub()
	t.Logf("hub migrate status before=%q up=%q after=%q", before, up, after)
	if before != "4" || after != currentSchema {
		t.Fatalf("hub migrate status before/after = %q/%q, want 4/%s", before, after, currentSchema)
	}
	f.waitConverged("hub upgrade with old agents", convergeTimeout)
	f.assertSteadySyncing("after the hub upgrade, old agents still running")
	for _, s := range f.spokes {
		if got := metaValue(f, "agent_version:"+s.id); got != oldVersionLabel {
			t.Errorf("hub recorded agent_version for %s = %q, want %q", s.id, got, oldVersionLabel)
		}
		if got := metaValue(f, "telemetry:"+s.id); got != "" {
			t.Errorf("old agent %s has a telemetry report on the hub: %s", s.id, got)
		}
	}
	if lines := logGrep(f.hubProc.log, "level=ERROR"); len(lines) != 0 {
		t.Errorf("new hub logged errors:\n%s", strings.Join(lines, "\n"))
	}

	// Phase 2: agents one at a time, traffic still running.
	for i, s := range f.spokes {
		f.upgradeAgent(s)
		f.waitConverged("upgrade of "+s.id, convergeTimeout)
		waitFor(t, 30*time.Second, "telemetry from "+s.id, func() (bool, string) {
			return metaValue(f, "telemetry:"+s.id) != "", "no telemetry yet"
		})
		if got := metaValue(f, "agent_version:"+s.id); got != "new" {
			t.Errorf("agent_version for %s = %q, want new", s.id, got)
		}
		// The agents not yet upgraded are still old and still unaffected.
		for _, other := range f.spokes[i+1:] {
			if got := metaValue(f, "telemetry:"+other.id); got != "" {
				t.Errorf("not yet upgraded %s already has telemetry", other.id)
			}
		}
		f.assertSteadySyncing("after upgrading " + s.id)
	}

	f.stopTraffic()
	f.waitConverged("final drain", convergeTimeout)
	f.verifyAll("new")
	for _, s := range f.spokes {
		if v := mustCLI(t, f.newBin, "admin", "migrate", "status", "--config", s.cfgPath); v != currentSchema {
			t.Errorf("%s migrate status = %q, want %s", s.id, v, currentSchema)
		}
	}
	t.Logf("traffic totals: hub products ins=%d del=%d; spokes %+v / %+v",
		f.hub.gen.inserted, f.hub.gen.deleted, f.spokes[0].gen, f.spokes[1].gen)
}

// TestUPG2_RollbackOfTheBinaryAfterMigration upgrades everything, then rolls
// the binaries back to the previous release while the database stays at the
// newer migration version. The documented behaviour (see
// docs/runbooks/upgrade.md): the old binary does not refuse the newer schema;
// it runs and syncs; "migrate down" is refused by the old binary with
// "version not found" and changes nothing; no data is lost or duplicated.
func TestUPG2_RollbackOfTheBinaryAfterMigration(t *testing.T) {
	f := newOldFleet(t, 2)
	f.startTraffic()
	f.waitConverged("old fleet warm-up", convergeTimeout)
	f.upgradeHub()
	for _, s := range f.spokes {
		f.upgradeAgent(s)
	}
	f.waitConverged("full upgrade", convergeTimeout)

	// Roll back in the reverse order: agents first would leave the old hub
	// facing new agents, so stop every agent, then the hub, then start the old
	// hub and old agents. Traffic keeps writing through the whole swap.
	for _, s := range f.spokes {
		f.stopAgent(s)
	}
	f.stopHub()

	// What the old binary says about the newer database.
	status, code := cli(t, f.oldBin, "admin", "migrate", "status", "--config", f.hub.cfgPath)
	t.Logf("old binary: migrate status -> %q (exit %d)", status, code)
	if code != 0 || status != currentSchema {
		t.Errorf("old migrate status on a schema-%s database = %q exit %d, want %s exit 0", currentSchema, status, code, currentSchema)
	}
	upOut, code := cli(t, f.oldBin, "admin", "migrate", "up", "--config", f.hub.cfgPath)
	t.Logf("old binary: migrate up -> %q (exit %d)", upOut, code)
	if code != 0 {
		t.Errorf("old migrate up on a schema-5 database exited %d: %s", code, upOut)
	}
	downOut, code := cli(t, f.oldBin, "admin", "migrate", "down", "--config", f.hub.cfgPath)
	t.Logf("old binary: migrate down -> exit %d\n%s", code, downOut)
	if code == 0 {
		t.Errorf("old migrate down on a schema-5 database succeeded; expected a refusal")
	}
	if !strings.Contains(downOut, "version not found") {
		t.Errorf("old migrate down message %q does not say 'version not found'", downOut)
	}
	if v := mustCLI(t, f.newBin, "admin", "migrate", "status", "--config", f.hub.cfgPath); v != currentSchema {
		t.Fatalf("hub schema after the refused down = %q, want 5 (a refused down must change nothing)", v)
	}
	startedAt, err := queryInt(f.hub.pool, `SELECT count(*) FROM information_schema.columns WHERE table_name = 'hs_txn' AND column_name = 'started_at'`)
	if err != nil || startedAt != 1 {
		t.Fatalf("hs_txn.started_at present = %d (err %v), want 1", startedAt, err)
	}

	f.startHub("old")
	for _, s := range f.spokes {
		f.startAgent(s, "old")
	}
	f.waitConverged("rollback to the old binaries on the migrated databases", convergeTimeout)
	f.assertSteadySyncing("after the rollback")
	if lines := logGrep(f.hubProc.log, "level=ERROR"); len(lines) != 0 {
		t.Errorf("old hub on a schema-5 database logged errors:\n%s", strings.Join(lines, "\n"))
	}

	// Roll forward again: the rollback left a state the new binary accepts.
	for _, s := range f.spokes {
		f.stopAgent(s)
	}
	f.stopHub()
	f.startHub("new")
	for _, s := range f.spokes {
		f.startAgent(s, "new")
	}
	f.waitConverged("roll forward after the rollback", convergeTimeout)
	f.stopTraffic()
	f.waitConverged("final drain", convergeTimeout)
	f.verifyAll("new")
}

// TestUPG3_AgentFirstMistake starts a NEW agent against the OLD hub (wrong
// order, D-027). The old hub rejects the unknown hello telemetry field: the
// new agent must not sync, must keep its data intact in its outbox, must not
// disturb the other (old) agents, and must recover by itself once the hub is
// upgraded. The wording of the error is asserted in
// TestUPG3b_AgentFirstErrorNamesTheCause (currently skipped, see its reason).
func TestUPG3_AgentFirstMistake(t *testing.T) {
	f := newOldFleet(t, 2)
	f.startTraffic()
	f.waitConverged("old fleet warm-up", convergeTimeout)

	mistaken := f.spokes[0]
	healthy := f.spokes[1]
	f.stopAgent(mistaken)
	mustCLI(t, f.newBin, "admin", "capture", "install", "--all", "--config", mistaken.cfgPath)
	f.startAgent(mistaken, "new")

	// The new agent gets a 400 from the old hub on every hello.
	waitFor(t, 60*time.Second, "the new agent to report the hello failure", func() (bool, string) {
		return len(logGrep(mistaken.proc.log, "hello failed")) >= 2, tail(mistaken.proc.logText(), 5)
	})
	lines := logGrep(mistaken.proc.log, "hello failed")
	t.Logf("new agent against old hub, first hello failure line:\n%s", lines[0])
	if mistaken.proc.exited() {
		t.Fatalf("the new agent exited instead of retrying:\n%s", tail(mistaken.proc.logText(), 10))
	}

	// Its data stays put: local rows are kept, the outbox keeps growing, no
	// batch is marked failed or acked beyond what the hub has really applied.
	time.Sleep(3 * time.Second)
	localBefore, err := queryInt(mistaken.pool, `SELECT count(*) FROM public.sale`)
	if err != nil {
		t.Fatal(err)
	}
	pending1, err := queryInt(mistaken.pool, backlogSQL)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(4 * time.Second)
	pending2, err := queryInt(mistaken.pool, backlogSQL)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("mistaken agent: local sales=%d, unacked trading txns %d -> %d while blocked", localBefore, pending1, pending2)
	if pending2 <= pending1 {
		t.Errorf("unacked transactions did not grow while the agent was cut off (%d -> %d): writes are not being captured", pending1, pending2)
	}
	if failed, err := queryInt(mistaken.pool, `SELECT count(*) FROM hs_batch WHERE status = 'failed'`); err != nil || failed != 0 {
		t.Errorf("failed batches on the mistaken agent = %d (err %v), want 0: the hello failure must not touch batches", failed, err)
	}

	// The other, old agent is unaffected.
	f.assertNoHelloTrouble(healthy)

	// Recovery: upgrade the hub (the fix), the new agent recovers by itself.
	f.upgradeHub()
	f.waitConverged("hub upgrade after the agent-first mistake", convergeTimeout)
	waitFor(t, 30*time.Second, "telemetry from the recovered agent", func() (bool, string) {
		return metaValue(f, "telemetry:"+mistaken.id) != "", "no telemetry"
	})
	f.stopTraffic()
	f.waitConverged("final drain", convergeTimeout)
	f.verifyAll("new")
}

func (f *fleet) assertNoHelloTrouble(s *node) {
	f.t.Helper()
	if n := len(logGrep(s.proc.log, "hello failed")); n != 0 {
		f.t.Errorf("%s (%s) has %d hello failures:\n%s", s.id, s.ver, n, strings.Join(logGrep(s.proc.log, "hello failed"), "\n"))
	}
}

// TestUPG3b_AgentFirstErrorNamesTheCause is the reproduction for the
// unhelpful failure found by TestUPG3: a new agent talking to an old hub logs
// only `hello failed ... error="invalid hello body"`. It does not say that the
// hub is older than the agent, nor that the hub must be upgraded first. The
// fix belongs in internal/agent (outside the scope of the upgrade task); see
// QUESTIONS in the task report. Remove the Skip when it is fixed.
func TestUPG3b_AgentFirstErrorNamesTheCause(t *testing.T) {
	t.Skip("BUG (reproduction): new agent vs old hub logs only error=\"invalid hello body\"; the error must say the hub is too old and must be upgraded first (D-027). Fix is in internal/agent, out of scope for imp-upgrade")
	f := newOldFleet(t, 1)
	s := f.spokes[0]
	f.stopAgent(s)
	f.startAgent(s, "new")
	waitFor(t, 60*time.Second, "the new agent to report the hello failure", func() (bool, string) {
		return len(logGrep(s.proc.log, "hello failed")) >= 1, tail(s.proc.logText(), 5)
	})
	line := logGrep(s.proc.log, "hello failed")[0]
	lower := strings.ToLower(line)
	if !strings.Contains(lower, "upgrade") || !strings.Contains(lower, "hub") {
		t.Fatalf("error does not tell the operator to upgrade the hub first: %s", line)
	}
}

// TestUPG4b_MigrateUpBumpsSchemaVersionMeta is the reproduction for a spec
// deviation: spec section 10 step 6 says hs_meta.schema_version is bumped by
// each migration and reported in /hello, but `admin migrate up` (and the hub or
// agent start, which run the same migrator) leaves hs_meta.schema_version at
// the value written by `admin init`. Only re-running `admin init` updates it.
func TestUPG4b_MigrateUpBumpsSchemaVersionMeta(t *testing.T) {
	t.Skip("BUG (reproduction): hs_meta.schema_version stays at 4 after migrate up to goose version 5 (spec section 10 step 6); fix is in internal/db or cmd (out of scope for imp-upgrade)")
	f := newOldFleet(t, 1)
	f.stopHub()
	mustCLI(t, f.newBin, "admin", "migrate", "up", "--config", f.hub.cfgPath)
	if got := mustCLI(t, f.newBin, "admin", "migrate", "status", "--config", f.hub.cfgPath); got != currentSchema {
		t.Fatalf("migrate status = %q, want %s", got, currentSchema)
	}
	if got := metaValue(f, "schema_version"); got != currentSchema {
		t.Fatalf("hs_meta.schema_version = %q after migrate up, want %s", got, currentSchema)
	}
}
