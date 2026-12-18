package admin

import "context"

// CaptureInstaller is the database layer behind hubsync admin capture
// install, verify and remove. Install acts on one synced table from hs_table;
// Remove cleans up a registered table or an existing unregistered table's
// orphan capture objects; Verify compares the installed triggers, capture mode
// and key columns with hs_table and the catalog, returning one Drift per
// difference.
type CaptureInstaller interface {
	Install(ctx context.Context, table string) error
	Verify(ctx context.Context) ([]Drift, error)
	Remove(ctx context.Context, table string) error
}

// Drift describes one difference between hs_table/the expected triggers and
// the catalog.
type Drift struct {
	Table  string
	Kind   string
	Detail string
}
