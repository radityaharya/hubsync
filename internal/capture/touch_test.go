package capture

import (
	"strings"
	"testing"
)

func TestLWW_ParseTouchTableName(t *testing.T) {
	tests := []struct {
		name       string
		raw        string
		wantSchema string
		wantTable  string
		wantErr    bool
	}{
		{name: "schema qualified", raw: "public.customer", wantSchema: "public", wantTable: "customer"},
		{name: "unqualified defaults to public", raw: "customer", wantSchema: "public", wantTable: "customer"},
		{name: "custom schema", raw: "app.customer", wantSchema: "app", wantTable: "customer"},
		{name: "empty", raw: "", wantErr: true},
		{name: "missing table", raw: "public.", wantErr: true},
		{name: "missing schema", raw: ".customer", wantErr: true},
		{name: "too many parts", raw: "a.b.c", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			schema, table, err := parseTouchTableName(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseTouchTableName(%q) = %q, %q, nil; want error", tc.raw, schema, table)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseTouchTableName(%q): %v", tc.raw, err)
			}
			if schema != tc.wantSchema || table != tc.wantTable {
				t.Errorf("parseTouchTableName(%q) = %q, %q; want %q, %q",
					tc.raw, schema, table, tc.wantSchema, tc.wantTable)
			}
		})
	}
}

func TestLWW_CheckTouchColumns(t *testing.T) {
	valid := []touchColumn{
		{Name: "id", Type: "integer", NotNull: true},
		{Name: "updated_at", Type: "timestamp with time zone", NotNull: true},
		{Name: "updated_by", Type: "text", NotNull: true},
		{Name: "deleted_at", Type: "timestamp with time zone", NotNull: false},
	}
	tests := []struct {
		name     string
		cols     []touchColumn
		wantErr  bool
		contains []string
	}{
		{name: "valid timestamptz column", cols: valid},
		{
			name: "valid alias type",
			cols: []touchColumn{
				{Name: "updated_at", Type: "timestamptz", NotNull: true},
				{Name: "updated_by", Type: "text", NotNull: true},
				{Name: "deleted_at", Type: "timestamptz"},
			},
		},
		{
			name: "missing updated_at",
			cols: []touchColumn{
				{Name: "updated_by", Type: "text", NotNull: true},
				{Name: "deleted_at", Type: "timestamp with time zone"},
			},
			wantErr:  true,
			contains: []string{"updated_at"},
		},
		{
			name: "updated_at nullable",
			cols: []touchColumn{
				{Name: "updated_at", Type: "timestamp with time zone", NotNull: false},
				{Name: "updated_by", Type: "text", NotNull: true},
				{Name: "deleted_at", Type: "timestamp with time zone"},
			},
			wantErr:  true,
			contains: []string{"updated_at", "NOT NULL"},
		},
		{
			name: "updated_at wrong type",
			cols: []touchColumn{
				{Name: "updated_at", Type: "text", NotNull: true},
				{Name: "updated_by", Type: "text", NotNull: true},
				{Name: "deleted_at", Type: "timestamp with time zone"},
			},
			wantErr:  true,
			contains: []string{"updated_at", "timestamptz"},
		},
		{
			name: "missing updated_by",
			cols: []touchColumn{
				{Name: "updated_at", Type: "timestamp with time zone", NotNull: true},
				{Name: "deleted_at", Type: "timestamp with time zone"},
			},
			wantErr:  true,
			contains: []string{"updated_by"},
		},
		{
			name: "updated_by nullable",
			cols: []touchColumn{
				{Name: "updated_at", Type: "timestamp with time zone", NotNull: true},
				{Name: "updated_by", Type: "text", NotNull: false},
				{Name: "deleted_at", Type: "timestamp with time zone"},
			},
			wantErr:  true,
			contains: []string{"updated_by", "NOT NULL"},
		},
		{
			name: "updated_by wrong type",
			cols: []touchColumn{
				{Name: "updated_at", Type: "timestamp with time zone", NotNull: true},
				{Name: "updated_by", Type: "integer", NotNull: true},
				{Name: "deleted_at", Type: "timestamp with time zone"},
			},
			wantErr:  true,
			contains: []string{"updated_by", "text"},
		},
		{
			name: "missing deleted_at",
			cols: []touchColumn{
				{Name: "updated_at", Type: "timestamp with time zone", NotNull: true},
				{Name: "updated_by", Type: "text", NotNull: true},
			},
			wantErr:  true,
			contains: []string{"deleted_at"},
		},
		{
			name: "deleted_at wrong type",
			cols: []touchColumn{
				{Name: "updated_at", Type: "timestamp with time zone", NotNull: true},
				{Name: "updated_by", Type: "text", NotNull: true},
				{Name: "deleted_at", Type: "date"},
			},
			wantErr:  true,
			contains: []string{"deleted_at", "timestamptz"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := checkTouchColumns("public.customer", tc.cols)
			if tc.wantErr {
				if err == nil {
					t.Fatal("checkTouchColumns = nil, want error")
				}
				for _, sub := range tc.contains {
					if !strings.Contains(err.Error(), sub) {
						t.Errorf("error %q does not contain %q", err.Error(), sub)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("checkTouchColumns: %v", err)
			}
		})
	}
}

func TestParseTouchTableName_D028_RejectsDoubleQuote(t *testing.T) {
	if _, _, err := parseTouchTableName(`public.with"quote`); err == nil || !strings.Contains(err.Error(), `public.with\"quote`) {
		t.Fatalf("parseTouchTableName with a double quote = %v, want an error naming the table", err)
	}
	if s, n, err := parseTouchTableName("select.Mixed Case"); err != nil || s != "select" || n != "Mixed Case" {
		t.Fatalf("parseTouchTableName(select.Mixed Case) = %q, %q, %v", s, n, err)
	}
}
