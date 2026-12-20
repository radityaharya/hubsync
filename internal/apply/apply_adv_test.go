package apply

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"hubsync/internal/wire"
)

// reservedMeta is a table whose identifiers all need quoting: SQL reserved
// words, mixed case, embedded quote and space, and unicode.
func reservedMeta() *tableMeta {
	cols := []string{"select", "Order", `we"ird`, "with space", "naïve", "user"}
	pk := []string{"select", "Order"}
	m := &tableMeta{
		schema:   "Sch ema",
		table:    "group",
		pkCols:   pk,
		pkSet:    map[string]struct{}{},
		writable: cols,
		fast:     map[string]string{},

		pkRecordDef: `"select" int, "Order" text`,
	}
	for _, c := range pk {
		m.pkQuoted = append(m.pkQuoted, `"`+strings.ReplaceAll(c, `"`, `""`)+`"`)
		m.pkSet[c] = struct{}{}
	}
	m.quoted = `"Sch ema"."group"`
	m.deleteSQL = buildDeleteSQL(m)
	m.fastDeleteSQL = buildFastDeleteSQL(m)
	return m
}

// TestAdvSQLBuilders_QuoteEveryIdentifier proves that reserved words, mixed
// case and embedded quotes never reach generated SQL unquoted (spec section 11:
// per-table apply statements use pgx.Identifier.Sanitize()).
func TestAdvSQLBuilders_QuoteEveryIdentifier(t *testing.T) {
	m := reservedMeta()
	cols := m.writable
	stmts := map[string]string{
		"fast upsert":          buildFastUpsertSQL(m, cols),
		"fast delete":          m.fastDeleteSQL,
		"seq delete":           m.deleteSQL,
		"lww fast upsert":      buildLWWUpsertSQL(m, cols, true),
		"lww seq upsert":       buildLWWUpsertSQL(m, cols, false),
		"lww fast insert only": buildLWWInsertOnlySQL(m, cols, true),
		"lww seq insert only":  buildLWWInsertOnlySQL(m, cols, false),
		"lww conflict":         buildLWWConflictFastSQL(m),
		"lww conflict row":     buildLWWConflictRowSQL(m),
		"lww relay":            buildLWWRelaySQL(m),
	}
	for name, s := range stmts {
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(s, `"Sch ema"."group"`) {
				t.Fatalf("statement does not use quoted table name: %s", s)
			}
			for _, bad := range []string{" Sch ema", ` group `, `.group `, ` select,`, `(select,`, `"we"ird"`} {
				if strings.Contains(s, bad) {
					t.Fatalf("statement contains unquoted fragment %q: %s", bad, s)
				}
			}
		})
	}
	up, err := m.upsertSQL(map[string]json.RawMessage{"select": nil, "Order": nil, `we"ird`: nil})
	if err != nil {
		t.Fatalf("upsertSQL: %v", err)
	}
	if !strings.Contains(up, `"we""ird" = EXCLUDED."we""ird"`) {
		t.Fatalf("embedded quote not doubled: %s", up)
	}
	if strings.Contains(up, `"select" = EXCLUDED`) {
		t.Fatalf("primary key column must not appear in SET list: %s", up)
	}
}

// TestAdvUpsertSQL_ColumnSelection covers pk-only (DO NOTHING), generated
// columns excluded from writable and column order following attnum.
func TestAdvUpsertSQL_ColumnSelection(t *testing.T) {
	m := &tableMeta{
		quoted:   `"app"."t"`,
		pkQuoted: []string{`"id"`},
		pkSet:    map[string]struct{}{"id": {}},
		writable: []string{"id", "b", "a"}, // attnum order, generated "g" excluded
		fast:     map[string]string{},
	}
	cases := []struct {
		name    string
		present []string
		wantSet string
		wantCol string
	}{
		{"pk only does nothing", []string{"id"}, "DO NOTHING", `("id")`},
		{"attnum order not map order", []string{"a", "b", "id"}, `DO UPDATE SET "b" = EXCLUDED."b", "a" = EXCLUDED."a"`, `("id", "b", "a")`},
		{"generated column ignored", []string{"id", "g"}, "DO NOTHING", `("id")`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			present := map[string]json.RawMessage{}
			for _, c := range tc.present {
				present[c] = json.RawMessage(`1`)
			}
			q, err := m.upsertSQL(present)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(q, tc.wantSet) || !strings.Contains(q, tc.wantCol) {
				t.Fatalf("sql = %s\nwant set %q col %q", q, tc.wantSet, tc.wantCol)
			}
			fq := m.fastUpsertSQL(writableForKeys(m, tc.present))
			if !strings.Contains(fq, tc.wantSet) {
				t.Fatalf("fast sql = %s, want %q", fq, tc.wantSet)
			}
		})
	}
	if got := writableForKeys(m, []string{"g", "zzz"}); len(got) != 0 {
		t.Fatalf("writableForKeys(non-writable) = %v, want none", got)
	}
}

func TestAdvFastUpsertSQL_CacheIsKeyedByColumnSet(t *testing.T) {
	m := &tableMeta{
		quoted:   `"app"."t"`,
		pkQuoted: []string{`"id"`},
		pkSet:    map[string]struct{}{"id": {}},
		writable: []string{"id", "a", "b"},
		fast:     map[string]string{},
	}
	q1 := m.fastUpsertSQL([]string{"id", "a"})
	q2 := m.fastUpsertSQL([]string{"id", "a", "b"})
	if q1 == q2 {
		t.Fatal("different column sets share one cached statement")
	}
	if again := m.fastUpsertSQL([]string{"id", "a"}); again != q1 {
		t.Fatal("same column set rebuilt differently")
	}
	// "a" + "b" joined must not collide with a column literally named "a\x00b".
	if len(m.fast) != 2 {
		t.Fatalf("cache entries = %d, want 2", len(m.fast))
	}
}

func TestAdvSplitTableName(t *testing.T) {
	cases := []struct {
		in      string
		wantErr bool
	}{
		{"app.items", false},
		{"app", true},
		{"", true},
		{".items", true},
		{"app.", true},
		{"a.b.c", true},
	}
	for _, tc := range cases {
		s, tb, err := splitTableName(tc.in)
		if (err != nil) != tc.wantErr {
			t.Fatalf("splitTableName(%q) = (%q,%q,%v), wantErr=%v", tc.in, s, tb, err, tc.wantErr)
		}
	}
}

func TestAdvValidateObjectKeys_Table(t *testing.T) {
	m := &tableMeta{localSet: map[string]struct{}{"id": {}, "naïve": {}, "select": {}}}
	cases := []struct {
		name string
		raw  string
		want error
	}{
		{"unicode key", `{"naïve":"ü"}`, nil},
		{"reserved key", `{"select":1}`, nil},
		{"array not object", `[1]`, wire.ErrBadBatch},
		{"scalar not object", `1`, wire.ErrBadBatch},
		{"null", `null`, nil}, // json.Unmarshal of null into a map is a no-op: empty object
		{"truncated", `{"id":`, wire.ErrBadBatch},
		{"unknown after valid", `{"id":1,"zzz":2}`, wire.ErrSchemaMismatch},
		{"case sensitive column", `{"ID":1}`, wire.ErrSchemaMismatch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := validateObjectKeys(m, "app.t", []byte(tc.raw))
			if tc.want == nil {
				if err != nil {
					t.Fatalf("unexpected error %v", err)
				}
				return
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

// TestAdvValidateObjectKeys_NullRowObject documents how a JSON null row/pk is
// handled by the sequential path: it parses as an empty object, so it is not
// rejected as bad_batch there. The fast path rejects it (jsonb_typeof <>
// 'object'). The difference is covered by the integration test
// TestAdvNullRowObjectBothPaths.
func TestAdvValidateObjectKeys_NullRowObject(t *testing.T) {
	m := &tableMeta{localSet: map[string]struct{}{"id": {}}}
	obj, err := validateObjectKeys(m, "app.t", []byte(`null`))
	if err != nil || len(obj) != 0 {
		t.Fatalf("null = (%v, %v)", obj, err)
	}
}

func TestAdvClassifyError_Extra(t *testing.T) {
	const marker = "row_value_marker_77"
	cases := []struct {
		name        string
		err         error
		unavailable bool
	}{
		{"wrapped pg 23505 is permanent", fmt.Errorf("x: %w", &pgconn.PgError{Code: "23505", Message: marker}), false},
		{"pg 40001 inside two wraps", fmt.Errorf("a: %w", fmt.Errorf("b: %w", &pgconn.PgError{Code: "40001"})), true},
		{"pg 22021 invalid byte sequence (bad text) is permanent", &pgconn.PgError{Code: "22021", Message: marker}, false},
		{"pg 22P05 untranslatable char is permanent", &pgconn.PgError{Code: "22P05"}, false},
		{"pg 54000 program limit exceeded is permanent", &pgconn.PgError{Code: "54000"}, false},
		{"pg 57000 operator intervention is permanent", &pgconn.PgError{Code: "57000"}, false},
		{"pg empty code is permanent", &pgconn.PgError{}, false},
		{"EOF is permanent (not UnexpectedEOF)", io.EOF, false},
		{"joined cancel", errors.Join(errors.New("x"), context.Canceled), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := classifyError(tc.err)
			assertClassified(t, err, tc.unavailable)
			if strings.Contains(err.Error(), marker) {
				t.Fatalf("leaked row marker: %v", err)
			}
		})
	}
}

func TestAdvRetryableSQLState_Boundaries(t *testing.T) {
	for _, tc := range []struct {
		code string
		want bool
	}{
		{"", false}, {"0", false}, {"08", true}, {"53", true}, {"5", false},
		{"23505", false}, {"23P01", false}, {"40002", false}, {"40P01", true},
		{"57P04", false}, {"57P05", false}, {"25P02", false},
	} {
		if got := retryableSQLState(tc.code); got != tc.want {
			t.Errorf("retryableSQLState(%q) = %v, want %v", tc.code, got, tc.want)
		}
	}
}

func TestAdvDeadLetterErrorText_NoValues(t *testing.T) {
	const marker = "secret_marker_1234"
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"nil", nil, "apply: apply_failed"},
		{"plain apply error embeds pk", fmt.Errorf("%w: table t pk {\"id\":\"%s\"}", wire.ErrApplyFailed, marker), "apply: apply_failed"},
		{"pg with constraint", &pgconn.PgError{Code: "23514", ConstraintName: "chk_qty", Message: marker, Detail: marker}, "apply: postgres 23514 constraint chk_qty"},
		{"pg without constraint", &pgconn.PgError{Code: "22P02", Message: marker}, "apply: postgres 22P02"},
	}
	for _, tc := range cases {
		if got := deadLetterErrorText(tc.err); got != tc.want || strings.Contains(got, marker) {
			t.Errorf("%s: got %q want %q", tc.name, got, tc.want)
		}
	}
	long := &pgconn.PgError{Code: "23514", ConstraintName: strings.Repeat("é", 2000)}
	if got := deadLetterErrorText(long); len([]rune(got)) > maxDeadLetterErrorRunes {
		t.Fatalf("not truncated: %d runes", len([]rune(got)))
	}
	if got := deadLetterErrorText(long); !strings.HasPrefix(got, "apply: postgres 23514") {
		t.Fatalf("truncation broke prefix: %q", got)
	}
}

func TestAdvUniqueSorted(t *testing.T) {
	cases := []struct {
		in, want []int64
	}{
		{nil, nil},
		{[]int64{}, nil},
		{[]int64{3, 1, 3, 2, 1}, []int64{1, 2, 3}},
		{[]int64{5}, []int64{5}},
		{[]int64{-1, 0, -1}, []int64{-1, 0}},
	}
	for _, tc := range cases {
		if got := uniqueSorted(tc.in); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("uniqueSorted(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestAdvConflictTally(t *testing.T) {
	var nilTally *conflictTally
	nilTally.add("t", "x", 1) // must not panic
	nilTally.merge(newConflictTally())

	a := newConflictTally()
	a.add("t", "local_won", 0) // zero adds nothing
	if len(a.counts) != 0 {
		t.Fatalf("zero add created entries: %v", a.counts)
	}
	a.add("t", "local_won", 2)
	b := &conflictTally{} // nil map must be lazily created
	b.add("t", "local_won", 1)
	b.add("u", "incoming_won", 4)
	a.merge(b)
	a.merge(nil)
	want := map[string]map[string]int64{"t": {"local_won": 3}, "u": {"incoming_won": 4}}
	if !reflect.DeepEqual(a.counts, want) {
		t.Fatalf("counts = %v, want %v", a.counts, want)
	}
}

func TestAdvDecide_Unicode_Bytewise(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		in, local string
		want      string
	}{
		{"é", "z", "incoming_won"},         // 0xC3 > 0x7A
		{"Z", "a", "local_won"},            // 0x5A < 0x61
		{"", "a", "local_won"},             // empty sorts first
		{"a", "", "incoming_won"},          // anything beats empty
		{"node-10", "node-9", "local_won"}, // text order, not numeric
		{"a", "a", "local_won"},            // tie keeps local
	}
	for _, tc := range cases {
		got := decide(lwwVersion{t0, tc.in}, lwwVersion{t0, tc.local})
		if got != tc.want {
			t.Errorf("decide(%q vs %q) = %s, want %s", tc.in, tc.local, got, tc.want)
		}
	}
}

func TestAdvValidateLWWIncomingRow(t *testing.T) {
	cases := []struct {
		name string
		obj  map[string]json.RawMessage
		bad  bool
	}{
		{"both present", map[string]json.RawMessage{"updated_at": []byte(`"x"`), "updated_by": []byte(`"y"`)}, false},
		{"missing at", map[string]json.RawMessage{"updated_by": []byte(`"y"`)}, true},
		{"null by", map[string]json.RawMessage{"updated_at": []byte(`"x"`), "updated_by": []byte(` null `)}, true},
		{"empty string by is allowed", map[string]json.RawMessage{"updated_at": []byte(`"x"`), "updated_by": []byte(`""`)}, false},
	}
	for _, tc := range cases {
		err := validateLWWIncomingRow("app.c", tc.obj)
		if tc.bad != (err != nil) {
			t.Errorf("%s: err = %v", tc.name, err)
		}
		if err != nil && !errors.Is(err, wire.ErrApplyFailed) {
			t.Errorf("%s: err = %v, want apply_failed", tc.name, err)
		}
	}
}

// TestAdvDecoderCopySource_ThroughDecoder streams real wire bytes through the
// copy source: values stay JSON text (big numbers, unicode, escaped quotes).
func TestAdvDecoderCopySource_ThroughDecoder(t *testing.T) {
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	h := wire.Header{BatchID: uuid.New(), Node: "n", Channel: "c", SchemaVersion: 1, FromNo: 0, ToNo: 1, TxnCount: 1, RowCount: 2}
	if err := enc.WriteHeader(&h); err != nil {
		t.Fatal(err)
	}
	rows := []wire.Row{
		{C: 1, Seq: 1, Origin: "n", T: "app.t", Op: "I", PK: json.RawMessage(`{"id":12345678901234567890123}`), Row: json.RawMessage(`{"id":12345678901234567890123,"v":"é\"\n","n":1.10}`)},
		{C: 1, Seq: 2, Origin: "n", T: "app.t", Op: "D", PK: json.RawMessage(`{"id":1}`), Row: json.RawMessage(`{}`)},
	}
	for i := range rows {
		if err := enc.WriteRow(&rows[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.Flush(); err != nil {
		t.Fatal(err)
	}
	dec := wire.NewDecoder(&buf)
	if _, err := dec.Header(); err != nil {
		t.Fatal(err)
	}
	src := &decoderCopySource{dec: dec}
	var got [][]any
	for src.Next() {
		v, err := src.Values()
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, v)
	}
	if src.Err() != nil {
		t.Fatal(src.Err())
	}
	if len(got) != 2 {
		t.Fatalf("rows = %d", len(got))
	}
	if s := got[0][6].(string); !strings.Contains(s, `12345678901234567890123`) || !strings.Contains(s, `1.10`) {
		t.Fatalf("number text altered: %s", s)
	}
	if got[1][4].(string) != "D" || got[1][6].(string) != `{}` {
		t.Fatalf("delete row = %v", got[1])
	}
	// After EOF the source stays done and does not error.
	if src.Next() || src.Err() != nil {
		t.Fatalf("after EOF Next=%v err=%v", src.Next(), src.Err())
	}
}

func TestAdvDecoderCopySource_BadRowIsSticky(t *testing.T) {
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	h := wire.Header{BatchID: uuid.New(), Node: "n", Channel: "c", SchemaVersion: 1, FromNo: 0, ToNo: 1, TxnCount: 1, RowCount: 3}
	_ = enc.WriteHeader(&h)
	_ = enc.WriteRow(&wire.Row{C: 1, Seq: 1, Origin: "n", T: "app.t", Op: "I", PK: json.RawMessage(`{"id":1}`), Row: json.RawMessage(`{"id":1}`)})
	_ = enc.Flush()
	dec := wire.NewDecoder(&buf)
	if _, err := dec.Header(); err != nil {
		t.Fatal(err)
	}
	src := &decoderCopySource{dec: dec}
	if !src.Next() {
		t.Fatal("first row missing")
	}
	if src.Next() {
		t.Fatal("expected failure on truncated body")
	}
	if !errors.Is(src.Err(), wire.ErrBadBatch) {
		t.Fatalf("err = %v, want bad_batch", src.Err())
	}
	if src.Next() {
		t.Fatal("Next after error must stay false")
	}
	if _, err := src.Values(); err == nil {
		t.Fatal("Values after error must fail")
	}
}

// TestAdvOverridingSystemValue_StatementShape (D-028.3): every INSERT shape
// that lists a GENERATED ALWAYS AS IDENTITY column says OVERRIDING SYSTEM VALUE,
// never lists it in DO UPDATE SET, and a table without such a column keeps the
// unchanged statement.
func TestAdvOverridingSystemValue_StatementShape(t *testing.T) {
	m := &tableMeta{
		quoted:         `"app"."t"`,
		pkQuoted:       []string{`"id"`},
		pkSet:          map[string]struct{}{"id": {}},
		writable:       []string{"id", "n", "v"},
		identityAlways: map[string]struct{}{"n": {}},
		fast:           map[string]string{},
	}
	up, err := m.upsertSQL(map[string]json.RawMessage{"id": nil, "n": nil, "v": nil})
	if err != nil {
		t.Fatal(err)
	}
	stmts := map[string]string{
		"sequential":           up,
		"fast":                 buildFastUpsertSQL(m, m.writable),
		"lww fast":             buildLWWUpsertSQL(m, m.writable, true),
		"lww sequential":       buildLWWUpsertSQL(m, m.writable, false),
		"lww fast insert only": buildLWWInsertOnlySQL(m, m.writable, true),
		"lww seq insert only":  buildLWWInsertOnlySQL(m, m.writable, false),
	}
	for name, s := range stmts {
		if !strings.Contains(s, `("id", "n", "v") OVERRIDING SYSTEM VALUE SELECT`) {
			t.Errorf("%s: missing OVERRIDING SYSTEM VALUE: %s", name, s)
		}
		if strings.Contains(s, `"n" = EXCLUDED."n"`) {
			t.Errorf("%s: identity column in DO UPDATE SET: %s", name, s)
		}
	}
	m.identityAlways = nil
	if s := buildFastUpsertSQL(m, m.writable); strings.Contains(s, "OVERRIDING") {
		t.Errorf("table without identity-always column must not use OVERRIDING: %s", s)
	}
}
