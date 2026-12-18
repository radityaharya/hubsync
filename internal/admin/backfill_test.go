package admin

import (
	"strings"
	"testing"

	"hubsync/internal/clock"
)

func TestBackfill_NormalizeAndValidateOptions(t *testing.T) {
	tests := []struct {
		name        string
		in          BackfillOptions
		want        BackfillOptions
		wantErrPart string
	}{
		{
			name: "zero chunk rows defaults to 5000",
			in:   BackfillOptions{Table: "public.items"},
			want: BackfillOptions{Table: "public.items", ChunkRows: 5000, Clock: clock.Real{}},
		},
		{
			name: "explicit values preserved",
			in: BackfillOptions{
				Table:     "public.items",
				Node:      "store-017",
				ChunkRows: 250,
				Clock:     clock.Real{},
			},
			want: BackfillOptions{
				Table:     "public.items",
				Node:      "store-017",
				ChunkRows: 250,
				Clock:     clock.Real{},
			},
		},
		{
			name:        "empty table",
			in:          BackfillOptions{},
			wantErrPart: "table",
		},
		{
			name:        "blank table",
			in:          BackfillOptions{Table: "   "},
			wantErrPart: "table",
		},
		{
			name: "unqualified is accepted",
			in:   BackfillOptions{Table: "items"},
			want: BackfillOptions{Table: "items", ChunkRows: 5000, Clock: clock.Real{}},
		},
		{
			name:        "too many name parts",
			in:          BackfillOptions{Table: "a.b.c"},
			wantErrPart: "schema.table",
		},
		{
			name:        "negative chunk rows",
			in:          BackfillOptions{Table: "public.items", ChunkRows: -1},
			wantErrPart: "chunk rows",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := normalizeBackfillOptions(tc.in)
			err := validateBackfillOptions(got)
			if tc.wantErrPart != "" {
				if err == nil {
					t.Fatalf("validateBackfillOptions(%+v) = nil, want error containing %q", got, tc.wantErrPart)
				}
				if !strings.Contains(err.Error(), tc.wantErrPart) {
					t.Fatalf("validateBackfillOptions error = %q, want substring %q", err.Error(), tc.wantErrPart)
				}
				return
			}
			if err != nil {
				t.Fatalf("validateBackfillOptions(%+v): %v", got, err)
			}
			if got != tc.want {
				t.Fatalf("normalizeBackfillOptions(%+v) = %+v, want %+v", tc.in, got, tc.want)
			}
		})
	}
}

func TestBackfill_BuildChunkSQLQuotesIdentifiers(t *testing.T) {
	sql, err := buildBackfillChunkSQL("Weird.Schema", `weird"table`, []string{`id`, `note'col`})
	if err != nil {
		t.Fatalf("buildBackfillChunkSQL: %v", err)
	}
	for _, want := range []string{
		`"Weird.Schema"."weird""table"`,
		`t."id" AS pk0`,
		`t."note'col" AS pk1`,
		`'note''col'`,
		`$3::text || '.' || $4::text`,
		`FOR SHARE`,
	} {
		if !strings.Contains(sql, want) {
			t.Errorf("chunk SQL missing %q:\n%s", want, sql)
		}
	}
}

func TestBackfill_BuildFutureCountSQLQuotesIdentifiers(t *testing.T) {
	sql := buildBackfillFutureCountSQL("Weird.Schema", `weird"table`)
	for _, want := range []string{
		`"Weird.Schema"."weird""table"`,
		`t."updated_at" > $1::timestamptz`,
	} {
		if !strings.Contains(sql, want) {
			t.Errorf("future count SQL missing %q:\n%s", want, sql)
		}
	}
	if strings.Contains(sql, "to_jsonb") {
		t.Errorf("future count SQL must compare the typed column, not JSON text:\n%s", sql)
	}
}
