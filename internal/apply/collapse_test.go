package apply

import (
	"strings"
	"testing"
)

func TestStageCollapse_EveryKeyGroupsByDecodedColumns(t *testing.T) {
	m := reservedMeta()
	stmts := map[string]string{
		"fast upsert":     buildFastUpsertSQL(m, m.writable),
		"lww fast upsert": buildLWWUpsertSQL(m, m.writable, true),
		"lww conflict":    buildLWWConflictFastSQL(m),
		"lww relay":       buildLWWRelaySQL(m),
		"relay":           buildRelaySQL(m),
	}
	for name, s := range stmts {
		t.Run(name, func(t *testing.T) {
			for _, want := range []string{
				`DISTINCT ON (k."select", k."Order")`,
				`LATERAL jsonb_to_record(s.pk) AS k("select" int, "Order" text)`,
				`ORDER BY k."select", k."Order", `,
			} {
				if !strings.Contains(s, want) {
					t.Fatalf("missing %q in:\n%s", want, s)
				}
			}
			if strings.Contains(s, "DISTINCT ON (pk)") {
				t.Fatalf("still groups by the pk text:\n%s", s)
			}
		})
	}
}
