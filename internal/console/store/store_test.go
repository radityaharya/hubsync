package store

import (
	"testing"
	"time"

	"hubsync/internal/console/dto"
)

func intPtr(v int) *int { return &v }

func floatPtr(v float64) *float64 { return &v }

func TestD026_ClassifySpoke_Table(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	recent := now.Add(-5 * time.Second)
	old := now.Add(-61 * time.Second)
	base := classifyInput{
		Status:            "active",
		SchemaVersion:     intPtr(13),
		HubSchema:         13,
		LastSeen:          &recent,
		Now:               now,
		DisconnectedAfter: 60 * time.Second,
		LagSeconds:        0,
		LagTarget:         30 * time.Second,
	}
	mut := func(f func(*classifyInput)) classifyInput {
		in := base
		if base.SchemaVersion != nil {
			v := *base.SchemaVersion
			in.SchemaVersion = &v
		}
		f(&in)
		return in
	}
	tests := []struct {
		name       string
		in         classifyInput
		wantState  string
		wantDetail string
	}{
		{
			name: "failing wins over every other condition",
			in: mut(func(in *classifyInput) {
				in.HasFailing = true
				in.FailingChanges = 3
				in.SchemaVersion = intPtr(12)
				in.Status = "blocked"
				in.LastSeen = &old
				in.LagSeconds = 100
			}),
			wantState:  dto.StateFailing,
			wantDetail: "can't apply 3 changes",
		},
		{
			name: "failing singular",
			in: mut(func(in *classifyInput) {
				in.HasFailing = true
				in.FailingChanges = 1
			}),
			wantState:  dto.StateFailing,
			wantDetail: "can't apply 1 change",
		},
		{
			name: "schema behind",
			in: mut(func(in *classifyInput) {
				in.SchemaVersion = intPtr(12)
				in.HubSchema = 13
			}),
			wantState:  dto.StateSchemaBehind,
			wantDetail: "schema v12, hub v13",
		},
		{
			name: "schema unknown is not behind",
			in: mut(func(in *classifyInput) {
				in.SchemaVersion = nil
				in.HubSchema = 13
			}),
			wantState:  dto.StateInSync,
			wantDetail: "in sync",
		},
		{
			name:       "blocked status before disconnected and behind",
			in:         mut(func(in *classifyInput) { in.Status = "blocked"; in.LastSeen = &old; in.LagSeconds = 100 }),
			wantState:  dto.StateBlocked,
			wantDetail: "blocked",
		},
		{
			name:       "disabled status",
			in:         mut(func(in *classifyInput) { in.Status = "disabled"; in.LastSeen = nil }),
			wantState:  dto.StateDisabled,
			wantDetail: "disabled",
		},
		{
			name:       "needs load status",
			in:         mut(func(in *classifyInput) { in.Status = "needs_load"; in.LastSeen = nil }),
			wantState:  dto.StateNeedsLoad,
			wantDetail: "needs initial load",
		},
		{
			name:       "loading status",
			in:         mut(func(in *classifyInput) { in.Status = "loading"; in.LastSeen = nil }),
			wantState:  dto.StateLoading,
			wantDetail: "loading",
		},
		{
			name:       "null last_seen is disconnected",
			in:         mut(func(in *classifyInput) { in.LastSeen = nil }),
			wantState:  dto.StateDisconnected,
			wantDetail: "no hello yet",
		},
		{
			name:       "old last_seen is disconnected",
			in:         mut(func(in *classifyInput) { in.LastSeen = &old }),
			wantState:  dto.StateDisconnected,
			wantDetail: "last seen 1m1s ago",
		},
		{
			name:       "exactly disconnected threshold is not disconnected",
			in:         mut(func(in *classifyInput) { v := now.Add(-60 * time.Second); in.LastSeen = &v }),
			wantState:  dto.StateInSync,
			wantDetail: "in sync",
		},
		{
			name:       "lag above target is behind",
			in:         mut(func(in *classifyInput) { in.LagSeconds = 31 }),
			wantState:  dto.StateBehind,
			wantDetail: "lag 31s, target 30s",
		},
		{
			name:       "lag at target is in sync",
			in:         mut(func(in *classifyInput) { in.LagSeconds = 30 }),
			wantState:  dto.StateInSync,
			wantDetail: "in sync",
		},
		{
			name:       "no rtt and no paced seconds is in sync",
			in:         base,
			wantState:  dto.StateInSync,
			wantDetail: "in sync",
		},
		{
			name:       "paced when the agent was answered busy",
			in:         mut(func(in *classifyInput) { in.PacedSeconds = floatPtr(12) }),
			wantState:  dto.StatePaced,
			wantDetail: "paced by hub, 12s busy in the last 5m",
		},
		{
			name:       "zero paced seconds is not paced",
			in:         mut(func(in *classifyInput) { in.PacedSeconds = floatPtr(0) }),
			wantState:  dto.StateInSync,
			wantDetail: "in sync",
		},
		{
			name:       "paced outranks behind",
			in:         mut(func(in *classifyInput) { in.PacedSeconds = floatPtr(3); in.LagSeconds = 100 }),
			wantState:  dto.StatePaced,
			wantDetail: "paced by hub, 3s busy in the last 5m",
		},
		{
			name:       "slow link outranks paced",
			in:         mut(func(in *classifyInput) { in.PacedSeconds = floatPtr(3); in.RTTMs = floatPtr(3400) }),
			wantState:  dto.StateSlowLink,
			wantDetail: "slow link, rtt 3.4s",
		},
		{
			name:       "disconnected outranks paced",
			in:         mut(func(in *classifyInput) { in.PacedSeconds = floatPtr(3); in.LastSeen = &old }),
			wantState:  dto.StateDisconnected,
			wantDetail: "last seen 1m1s ago",
		},
		{
			name: "hub rejected push is failing with the hub text",
			in: mut(func(in *classifyInput) {
				in.PushError = &pushErrorRecord{Code: "apply_failed", Message: "apply: apply_failed: postgres 23514"}
			}),
			wantState:  dto.StateFailing,
			wantDetail: "hub rejected push (apply_failed): apply: apply_failed: postgres 23514",
		},
		{
			name: "hub rejected push outranks slow link and paced",
			in: mut(func(in *classifyInput) {
				in.PushError = &pushErrorRecord{Code: "too_large", Message: "batch body too large"}
				in.RTTMs = floatPtr(3400)
				in.PacedSeconds = floatPtr(5)
			}),
			wantState:  dto.StateFailing,
			wantDetail: "hub rejected push (too_large): batch body too large",
		},
		{
			name: "stale push error does not hide a disabled node",
			in: mut(func(in *classifyInput) {
				in.Status = "disabled"
				in.PushError = &pushErrorRecord{Code: "apply_failed", Message: "x"}
			}),
			wantState:  dto.StateDisabled,
			wantDetail: "disabled",
		},
		{
			name: "stale push error does not hide needs_load",
			in: mut(func(in *classifyInput) {
				in.Status = "needs_load"
				in.PushError = &pushErrorRecord{Code: "apply_failed", Message: "x"}
			}),
			wantState:  dto.StateNeedsLoad,
			wantDetail: "needs initial load",
		},
		{
			name: "hub rejected push without text",
			in: mut(func(in *classifyInput) {
				in.PushError = &pushErrorRecord{Code: "bad_batch"}
			}),
			wantState:  dto.StateFailing,
			wantDetail: "hub rejected push (bad_batch)",
		},
		{
			name:       "slow link by rtt above 1000 ms",
			in:         mut(func(in *classifyInput) { in.RTTMs = floatPtr(3400) }),
			wantState:  dto.StateSlowLink,
			wantDetail: "slow link, rtt 3.4s",
		},
		{
			name:       "rtt exactly 1000 ms is not slow link",
			in:         mut(func(in *classifyInput) { in.RTTMs = floatPtr(1000) }),
			wantState:  dto.StateInSync,
			wantDetail: "in sync",
		},
		{
			name:       "slow link outranks behind",
			in:         mut(func(in *classifyInput) { in.RTTMs = floatPtr(3400); in.LagSeconds = 100 }),
			wantState:  dto.StateSlowLink,
			wantDetail: "slow link, rtt 3.4s",
		},
		{
			name: "failing outranks slow link",
			in: mut(func(in *classifyInput) {
				in.HasFailing = true
				in.FailingChanges = 2
				in.RTTMs = floatPtr(3400)
			}),
			wantState:  dto.StateFailing,
			wantDetail: "can't apply 2 changes",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state, detail := classifySpoke(tc.in)
			if state != tc.wantState || detail != tc.wantDetail {
				t.Fatalf("classifySpoke() = (%q, %q), want (%q, %q)", state, detail, tc.wantState, tc.wantDetail)
			}
		})
	}
}

func TestD026_DetectErrorClass_Table(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{"duplicate sqlstate", "apply: postgres 23505 constraint sale_pkey", errClassDuplicate},
		{"duplicate text", "duplicate key value violates unique constraint", errClassDuplicate},
		{"foreign key sqlstate", "apply: postgres 23503 constraint sale_customer_fkey", errClassForeignKey},
		{"foreign key text", "insert or update violates foreign key constraint", errClassForeignKey},
		{"check sqlstate", "apply: postgres 23514 constraint price_positive", errClassCheck},
		{"check text", "new row violates check constraint", errClassCheck},
		{"not null sqlstate", "apply: postgres 23502 constraint name_not_null", errClassNotNull},
		{"not null text", "null value in column name violates not-null constraint", errClassNotNull},
		{"column sqlstate", "apply: postgres 42703 column foo does not exist", errClassColumn},
		{"missing column text", "apply: row missing column foo", errClassColumn},
		{"unknown", "boom while applying", errClassOther},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := detectErrorClass(tc.raw); got != tc.want {
				t.Fatalf("detectErrorClass(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

func TestD026_FailingSummary_Table(t *testing.T) {
	tests := []struct {
		name  string
		table string
		raw   string
		want  string
	}{
		{"duplicate with table", "public.sale", "apply: postgres 23505 constraint sale_pkey", "duplicate key in public.sale"},
		{"duplicate no table", "", "apply: postgres 23505", "duplicate key"},
		{"foreign key", "public.sale_line", "apply: postgres 23503 constraint fk", "foreign key failed in public.sale_line"},
		{"check", "public.stocktake_line", "apply: postgres 23514 constraint qty_positive", "check constraint failed in public.stocktake_line"},
		{"not null", "public.item", "apply: postgres 23502 constraint item_name_not_null", "not null column missing in public.item"},
		{"column missing", "public.item", "apply: postgres 42703", "column missing on public.item"},
		{"other", "public.item", "some permanent failure", "can't apply changes to public.item"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := failingSummary(tc.table, tc.raw); got != tc.want {
				t.Fatalf("failingSummary(%q, %q) = %q, want %q", tc.table, tc.raw, got, tc.want)
			}
		})
	}
}

func TestD026_NormalizeError_Table(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "whitespace control and single quoted literal",
			raw:  "  Apply:\tPostgres 23505\x00 constraint sale_pkey\n key (id)=(42) already exists for 'secret'  ",
			want: "apply: postgres 23505 constraint sale_pkey key (id)=(?) already exists for ?",
		},
		{
			name: "uuid and parenthesised key value normalised",
			raw:  "apply failed for 0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f Key (id)=(99) already exists",
			want: "apply failed for <uuid> key (id)=(?) already exists",
		},
		{
			name: "sqlstate digits kept",
			raw:  "apply: postgres 23505 constraint sale_pkey",
			want: "apply: postgres 23505 constraint sale_pkey",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := normalizeError(tc.raw); got != tc.want {
				t.Fatalf("normalizeError(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
	a := normalizeError("apply: postgres 23505 Key (id)=(1) already exists for 'a'")
	b := normalizeError("apply: postgres 23505 Key (id)=(2) already exists for 'b'")
	if a != b {
		t.Fatalf("different values did not normalise equal: %q != %q", a, b)
	}
}

func TestD026_GroupFailedBatches(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	in := []failedBatch{
		{BatchID: "b1", Peer: "store2", Channel: "trading", Table: "public.sale", Error: "apply: postgres 23505 Key (id)=(1)", CreatedAt: t0.Add(-2 * time.Minute)},
		{BatchID: "b2", Peer: "store1", Channel: "trading", Table: "public.sale", Error: "apply: postgres 23505 Key (id)=(2)", CreatedAt: t0.Add(-1 * time.Minute)},
		{BatchID: "b3", Peer: "store1", Channel: "catalog", Table: "public.item", Error: "apply: postgres 23503 constraint item_fk", CreatedAt: t0.Add(-3 * time.Minute)},
	}
	groups := groupFailedBatches(in)
	if len(groups) != 2 {
		t.Fatalf("groups = %d, want 2: %+v", len(groups), groups)
	}
	var dup *dto.ErrorGroup
	for i := range groups {
		if groups[i].Channel == "trading" {
			dup = &groups[i]
		}
	}
	if dup == nil {
		t.Fatalf("no trading group in %+v", groups)
	}
	if dup.Kind != "apply_failed" || dup.Count != 2 || dup.Table != "public.sale" {
		t.Fatalf("trading group = %+v", dup)
	}
	if len(dup.Spokes) != 2 || dup.Spokes[0] != "store1" || dup.Spokes[1] != "store2" {
		t.Fatalf("spokes = %v, want [store1 store2]", dup.Spokes)
	}
	if len(dup.Batches) != 2 || dup.Batches[0] != "b1" || dup.Batches[1] != "b2" {
		t.Fatalf("batches = %v, want [b1 b2]", dup.Batches)
	}
	if !dup.First.Equal(t0.Add(-2*time.Minute)) || !dup.Last.Equal(t0.Add(-1*time.Minute)) {
		t.Fatalf("first/last = %v/%v", dup.First, dup.Last)
	}
	if dup.Title != "duplicate key in public.sale" || dup.Detail == "" {
		t.Fatalf("title/detail = %q/%q", dup.Title, dup.Detail)
	}
}

func TestD026_ConflictFields(t *testing.T) {
	local := []byte(`{"id":1,"name":"old","same":true,"updated_at":"2026-01-01T00:00:00Z"}`)
	incoming := []byte(`{"id":1,"name":"new","same":true,"updated_at":"2026-01-02T00:00:00Z","extra":null}`)
	got := conflictFields(local, incoming)
	wantCols := []string{"extra", "name", "updated_at"}
	if len(got) != len(wantCols) {
		t.Fatalf("fields = %+v, want columns %v", got, wantCols)
	}
	for i, col := range wantCols {
		if got[i].Column != col {
			t.Fatalf("field %d column = %q, want %q", i, got[i].Column, col)
		}
		if !got[i].Differs || !got[i].LocalKnown {
			t.Errorf("field %s = %+v, want Differs and LocalKnown true", col, got[i])
		}
	}
	if got[1].Incoming != "new" || got[1].Local != "old" {
		t.Errorf("name field = %+v", got[1])
	}
	if got[0].Incoming != "null" || got[0].Local != "" {
		t.Errorf("extra field = %+v, want incoming null and missing local", got[0])
	}

	noLocal := conflictFields(nil, incoming)
	if len(noLocal) == 0 {
		t.Fatal("conflictFields with no local row returned no fields")
	}
	for _, f := range noLocal {
		if f.LocalKnown || f.Local != "" || !f.Differs {
			t.Errorf("no-local field = %+v, want LocalKnown false and Differs true", f)
		}
	}
}

func TestD026_ParseNodeMeta(t *testing.T) {
	tests := []struct {
		name     string
		raw      string
		wantZone string
		wantTags []string
	}{
		{"full", `{"zone":"zone-c","tags":["pilot","ssd"]}`, "zone-c", []string{"pilot", "ssd"}},
		{"missing", "", "default", []string{}},
		{"empty zone", `{"zone":"","tags":["a"]}`, "default", []string{"a"}},
		{"no tags", `{"zone":"zone-a"}`, "zone-a", []string{}},
		{"malformed", `{"zone":`, "default", []string{}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			zone, tags := parseNodeMeta(tc.raw)
			if zone != tc.wantZone {
				t.Fatalf("zone = %q, want %q", zone, tc.wantZone)
			}
			if len(tags) != len(tc.wantTags) {
				t.Fatalf("tags = %v, want %v", tags, tc.wantTags)
			}
			for i := range tags {
				if tags[i] != tc.wantTags[i] {
					t.Fatalf("tags = %v, want %v", tags, tc.wantTags)
				}
			}
			if tags == nil {
				t.Fatal("tags must be a non-nil empty slice when absent")
			}
		})
	}
}

func TestD026_FormatJSONValue(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{"string", `"hello"`, "hello"},
		{"big number stays text", `123456789012345678901234567890`, "123456789012345678901234567890"},
		{"decimal stays text", `125000.00`, "125000.00"},
		{"null", `null`, "null"},
		{"bool", `true`, "true"},
		{"object", `{"b":2,"a":1}`, `{"a":1,"b":2}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := formatJSONValue([]byte(tc.raw)); got != tc.want {
				t.Fatalf("formatJSONValue(%s) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}
