package admin

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestConflictTimestampStep(t *testing.T) {
	cases := []struct {
		typmod int32
		want   time.Duration
	}{
		{-1, time.Microsecond},
		{0, time.Second},
		{1, 100 * time.Millisecond},
		{2, 10 * time.Millisecond},
		{3, time.Millisecond},
		{4, 100 * time.Microsecond},
		{5, 10 * time.Microsecond},
		{6, time.Microsecond},
		{7, time.Microsecond},
	}
	for _, tc := range cases {
		if got := conflictTimestampStep(tc.typmod); got != tc.want {
			t.Errorf("conflictTimestampStep(%d) = %v, want %v", tc.typmod, got, tc.want)
		}
	}
}

func TestFilterConflictRow(t *testing.T) {
	const fxKey = "hubsync.row_text.v1.____________________________________________________"
	cols := map[string]conflictTableColumn{
		"id":         {typmod: -1},
		"doc":        {typmod: -1},
		"updated_at": {typmod: -1},
		"updated_by": {typmod: -1},
	}
	in := map[string]json.RawMessage{
		"id":         json.RawMessage(`"c1"`),
		"dropped":    json.RawMessage(`"gone"`),
		"doc":        json.RawMessage(`null`),
		"updated_at": json.RawMessage(`"2026-06-03T12:00:00Z"`),
		"updated_by": json.RawMessage(`"hub"`),
		fxKey:        json.RawMessage(`{"doc":"null","dropped_doc":"null"}`),
	}
	got, err := filterConflictRow(in, cols, fxKey)
	if err != nil {
		t.Fatalf("filterConflictRow: %v", err)
	}
	if _, ok := got["dropped"]; ok {
		t.Fatalf("dropped column leaked into filtered row: %+v", got)
	}
	var marker map[string]string
	if err := json.Unmarshal(got[fxKey], &marker); err != nil {
		t.Fatalf("decode filtered marker: %v", err)
	}
	if len(marker) != 1 || marker["doc"] != "null" {
		t.Fatalf("filtered marker = %+v, want {doc:null}", marker)
	}

	// If every marked column was dropped, the marker key itself is omitted.
	inOnlyDropped := map[string]json.RawMessage{
		"id":  json.RawMessage(`"c1"`),
		fxKey: json.RawMessage(`{"dropped_doc":"null"}`),
	}
	got2, err := filterConflictRow(inOnlyDropped, cols, fxKey)
	if err != nil {
		t.Fatalf("filterConflictRow (all marker cols dropped): %v", err)
	}
	if _, ok := got2[fxKey]; ok {
		t.Fatalf("empty marker key leaked into filtered row: %+v", got2)
	}
}

func TestBuildConflictSQLGuards(t *testing.T) {
	curSQL, err := buildConflictCurrentRowSQL(`"public"."customer"`, "public.customer", []string{"customer_id"})
	if err != nil {
		t.Fatalf("buildConflictCurrentRowSQL: %v", err)
	}
	if !strings.Contains(curSQL, "FOR UPDATE OF t") {
		t.Fatalf("current row SQL missing FOR UPDATE OF t:\n%s", curSQL)
	}

	cols := map[string]conflictTableColumn{
		"customer_id": {typmod: -1},
		"name":        {typmod: -1},
		"updated_at":  {typmod: -1},
		"updated_by":  {typmod: -1},
	}
	present := map[string]json.RawMessage{
		"customer_id": json.RawMessage(`"c1"`),
		"name":        json.RawMessage(`"n"`),
		"updated_at":  json.RawMessage(`"2026-06-03T12:00:00Z"`),
		"updated_by":  json.RawMessage(`"hub"`),
	}

	insSQL, guarded, err := buildConflictUpsertSQL(`"public"."customer"`, "public.customer", cols, []string{"customer_id"}, present, false)
	if err != nil {
		t.Fatalf("buildConflictUpsertSQL insert: %v", err)
	}
	if guarded || !strings.Contains(insSQL, `ON CONFLICT ("customer_id") DO NOTHING`) {
		t.Fatalf("insert SQL = guarded:%v sql:%s", guarded, insSQL)
	}

	updSQL, guarded, err := buildConflictUpsertSQL(`"public"."customer"`, "public.customer", cols, []string{"customer_id"}, present, true)
	if err != nil {
		t.Fatalf("buildConflictUpsertSQL update: %v", err)
	}
	if !guarded || !strings.Contains(updSQL, `DO UPDATE SET`) ||
		!strings.Contains(updSQL, `WHERE t."updated_at" IS NOT DISTINCT FROM $2::timestamptz AND t."updated_by" IS NOT DISTINCT FROM $3::text`) {
		t.Fatalf("update SQL = guarded:%v sql:%s", guarded, updSQL)
	}
}
