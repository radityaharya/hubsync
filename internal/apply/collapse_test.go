package apply

import (
	"strings"
	"testing"
)

func TestStageCollapse_PlainKeyKeepsTextGrouping(t *testing.T) {
	m := reservedMeta()
	sql := buildFastUpsertSQL(m, m.writable)
	if !strings.Contains(sql, "SELECT DISTINCT ON (pk) op, row_data, commit_no, seq FROM hs_stage WHERE table_name = $1 ORDER BY pk, commit_no DESC, seq DESC") {
		t.Fatalf("plain key must group by the pk text as before:\n%s", sql)
	}
	if strings.Contains(sql, "LATERAL") {
		t.Fatalf("plain key must not decode pk in the collapse:\n%s", sql)
	}
}

func TestStageCollapse_TypedKeyGroupsByDecodedColumns(t *testing.T) {
	m := reservedMeta()
	m.pkTyped = true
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
				`LATERAL jsonb_populate_record(NULL::"Sch ema"."group", s.pk) k`,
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

func TestStageCollapse_WinnerOrderMatchesPlainConst(t *testing.T) {
	want := `pk, (row_data->>'updated_at')::timestamptz DESC, (row_data->>'updated_by') COLLATE "C" DESC, commit_no, seq`
	if lwwWinnerOrder != want {
		t.Fatalf("lwwWinnerOrder = %q, want %q", lwwWinnerOrder, want)
	}
}
