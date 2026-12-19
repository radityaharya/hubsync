package apply

import (
	"strings"
	"testing"
	"time"
)

func TestDecide_LWW(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Second)

	cases := []struct {
		name     string
		incoming lwwVersion
		local    lwwVersion
		want     string
	}{
		{
			name:     "newer timestamp wins",
			incoming: lwwVersion{updatedAt: t1, updatedBy: "a"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "z"},
			want:     "incoming_won",
		},
		{
			name:     "older timestamp loses",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "z"},
			local:    lwwVersion{updatedAt: t1, updatedBy: "a"},
			want:     "local_won",
		},
		{
			name:     "equal timestamp higher updated_by wins",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "b"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "a"},
			want:     "incoming_won",
		},
		{
			name:     "equal timestamp lower updated_by loses",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "a"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "b"},
			want:     "local_won",
		},
		{
			name:     "C collation: uppercase B sorts before lowercase a",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "B"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "a"},
			want:     "local_won",
		},
		{
			name:     "C collation: lowercase a sorts after uppercase B",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "a"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "B"},
			want:     "incoming_won",
		},
		{
			name:     "C collation: non-ASCII sorts by UTF-8 bytes, z before e-acute",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "z"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "é"},
			want:     "local_won",
		},
		{
			name:     "C collation: non-ASCII sorts by UTF-8 bytes, e-acute after z",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "é"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "z"},
			want:     "incoming_won",
		},
		{
			name:     "equal timestamp and updated_by keeps local",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "x"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "x"},
			want:     "local_won",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := decide(tc.incoming, tc.local); got != tc.want {
				t.Fatalf("decide(%+v, %+v) = %q, want %q", tc.incoming, tc.local, got, tc.want)
			}
		})
	}
}

func TestBuildLWWConflictAndInsertOnlySQL(t *testing.T) {
	m := &tableMeta{
		quoted:   `"app"."customer"`,
		pkQuoted: []string{`"customer_id"`},
		pkSet:    map[string]struct{}{"customer_id": {}},
		writable: []string{"customer_id", "name", "updated_at", "updated_by"},
		fast:     map[string]string{},
	}

	rowConflict := buildLWWConflictRowSQL(m)
	if strings.Contains(rowConflict, "hs_stage") {
		t.Fatalf("buildLWWConflictRowSQL must not scan hs_stage: %s", rowConflict)
	}
	if strings.Contains(rowConflict, "hs_lww_ins") {
		t.Fatalf("buildLWWConflictRowSQL must not reference hs_lww_ins: %s", rowConflict)
	}
	for _, want := range []string{"$3::jsonb AS pk", "$2::text AS origin", "$4::jsonb AS row_data", "SELECT $1, pk, origin"} {
		if !strings.Contains(rowConflict, want) {
			t.Fatalf("buildLWWConflictRowSQL missing %q: %s", want, rowConflict)
		}
	}

	fastConflict := buildLWWConflictFastSQL(m)
	wantExclude := "NOT EXISTS (SELECT 1 FROM hs_lww_ins x WHERE x.rel = t.tableoid AND x.tid = t.ctid)"
	if !strings.Contains(fastConflict, wantExclude) {
		t.Fatalf("buildLWWConflictFastSQL missing %q: %s", wantExclude, fastConflict)
	}
	if strings.Index(fastConflict, wantExclude) > strings.Index(fastConflict, "FOR UPDATE OF t") {
		t.Fatalf("buildLWWConflictFastSQL exclusion must appear before FOR UPDATE OF t: %s", fastConflict)
	}

	seqIns := buildLWWInsertOnlySQL(m, m.writable, false)
	if !strings.Contains(seqIns, "ON CONFLICT (\"customer_id\") DO NOTHING") {
		t.Fatalf("sequential lww insert-only missing DO NOTHING: %s", seqIns)
	}
	if strings.Contains(seqIns, "hs_lww_ins") {
		t.Fatalf("sequential lww insert-only must not reference hs_lww_ins: %s", seqIns)
	}

	fastIns := buildLWWInsertOnlySQL(m, m.writable, true)
	for _, want := range []string{
		"WHERE l.op <> 'D'",
		"ON CONFLICT (\"customer_id\") DO NOTHING RETURNING tableoid, ctid",
		"INSERT INTO hs_lww_ins (rel, tid) SELECT tableoid, ctid FROM ins",
		"SELECT (SELECT count(*) FROM last), (SELECT count(*) FROM ins)",
	} {
		if !strings.Contains(fastIns, want) {
			t.Fatalf("fast lww insert-only missing %q: %s", want, fastIns)
		}
	}
}
