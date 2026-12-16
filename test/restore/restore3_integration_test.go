//go:build integration

package restore

import "testing"

// TestRestore3_PITR records that a real base-backup plus WAL-replay rehearsal
// was not run here. The shared Postgres container used by the integration
// harness runs with fsync=off, synchronous_commit=off and no WAL archiving or
// pg_basebackup path, and testcontainers databases are not reachable as a
// Postgres data directory from the test process. TestRestore1 and
// TestRestore2 exercise the rewind, reload and backfill semantics with a
// same-server database snapshot instead.
func TestRestore3_PITR(t *testing.T) {
	t.Skip("PITR with WAL replay: not run (shared test Postgres has no WAL archive/base-backup path)")
}
