//go:build integration

package chaos

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// bug marks a reproduction of a product bug that fails today. The case is
// skipped with the observed failure unless HS_CHAOS_REPRO=1, which runs it so
// the failure can be seen (and so the case is a ready regression test once the
// bug is fixed).
func bug(t *testing.T, observed string) {
	t.Helper()
	if os.Getenv("HS_CHAOS_REPRO") != "1" {
		t.Skip("BUG: " + observed)
	}
}

func syncYAML(mode string, tables ...string) string {
	var b strings.Builder
	b.WriteString("version: 1\nchannels:\n  trading:\n    priority: 20\ntables:\n")
	for _, tb := range tables {
		fmt.Fprintf(&b, "  %s:\n    channel: trading\n    capture: %s\n", tb, mode)
	}
	b.WriteString("routes:\n  - tables: [")
	b.WriteString(strings.Join(tables, ", "))
	b.WriteString("]\n    flows: [store->hub]\n")
	return b.String()
}

// strictDigest hashes every row's text form in pk order. verify compares
// through to_jsonb, which cannot see value loss inside jsonb (float -0, array
// bounds); the text digest can.
func strictDigest(t testing.TB, p *pgxpool.Pool, table, orderBy string) string {
	t.Helper()
	return queryStr(t, p, fmt.Sprintf(
		`SELECT count(*)::text || ':' || coalesce(md5(string_agg(x::text, '|' ORDER BY %s)), '') FROM %s x`, orderBy, table))
}

func (r *rig) waitStrict(timeout time.Duration, table, orderBy string) {
	r.t.Helper()
	waitFor(r.t, timeout, "strict text digest equal on "+table, func() (bool, string) {
		h := strictDigest(r.t, r.hub.Pool, table, orderBy)
		s := strictDigest(r.t, r.spoke().Pool, table, orderBy)
		if h != s {
			return false, fmt.Sprintf("hub %s != spoke %s%s", h, s, rowDiff(r.t, r.hub.Pool, r.spoke().Pool, table, orderBy))
		}
		return true, ""
	})
}

// rowDiff lists the first differing rows by text form (test failure output only).
func rowDiff(t testing.TB, hub, spoke *pgxpool.Pool, table, orderBy string) string {
	t.Helper()
	q := fmt.Sprintf(`SELECT x::text FROM %s x ORDER BY %s`, table, orderBy)
	read := func(p *pgxpool.Pool) []string {
		rows, err := p.Query(ctxBG(), q)
		if err != nil {
			return nil
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var s string
			_ = rows.Scan(&s)
			out = append(out, s)
		}
		return out
	}
	h, s := read(hub), read(spoke)
	var b strings.Builder
	shown := 0
	for i := 0; i < len(h) && i < len(s) && shown < 3; i++ {
		if h[i] != s[i] {
			shown++
			fmt.Fprintf(&b, "\n  row %d\n    hub:   %.300q\n    spoke: %.300q", i, h[i], s[i])
		}
	}
	return b.String()
}

type valueCase struct {
	name   string
	pre    []string // run on hub and spoke before the table
	table  string   // DDL for public.hv
	pk     string   // ORDER BY for strict digest
	insert func(t *testing.T, r *rig)
	update string // optional statement run after the first convergence
	del    string // optional statement run after the update
	strict bool   // also compare the text form (skip for types where text differs by design)
	bug    string // non-empty: reproduction of a failing product bug (see bug())
}

func runValueCase(t *testing.T, c valueCase) {
	for _, mode := range []string{"row", "statement"} {
		t.Run(mode, func(t *testing.T) {
			if c.bug != "" {
				bug(t, c.bug)
			}
			r := newRig(t, 1)
			r.ddl(c.pre...)
			r.ddl(c.table)
			r.applySync(syncYAML(mode, "public.hv"))
			sp := r.spoke().Pool
			c.insert(t, r)
			r.converge(40*time.Second, verifyOpts{})
			if c.strict {
				r.waitStrict(10*time.Second, "public.hv", c.pk)
			}
			if c.update != "" {
				mustExec(t, sp, c.update)
				r.converge(40*time.Second, verifyOpts{})
				if c.strict {
					r.waitStrict(10*time.Second, "public.hv", c.pk)
				}
			}
			if c.del != "" {
				mustExec(t, sp, c.del)
				r.converge(40*time.Second, verifyOpts{})
				if c.strict {
					r.waitStrict(10*time.Second, "public.hv", c.pk)
				}
			}
			r.assertNothingStuck()
		})
	}
}

func controlChars() []string {
	var out []string
	for c := 1; c < 32; c++ {
		out = append(out, "a"+string(rune(c))+"z")
	}
	out = append(out, "\x7f", "\u0080\u0085\u009f", "all:"+func() string {
		var b strings.Builder
		for c := 1; c < 32; c++ {
			b.WriteRune(rune(c))
		}
		return b.String()
	}())
	out = append(out,
		`\`, `\\`, `\.`, `\N`, `\n literal`, "NULL", "null", "", " ", "  leading and trailing  ",
		`"quoted"`, `'single'`, `''`, `$$dollar$$`, `;DROP TABLE hv;--`, "a,b,c", "tab\tcsv,\"x\"", "{braces}", "[brackets]",
		"%s %d %v", "\r\n", "\n\n\n", "back\\slash\\", `{"json":"in text"}`, "\\u0000 text", "\\x00")
	return out
}

func TestChaosValues(t *testing.T) {
	t.Parallel()
	insertTexts := func(vals []string) func(t *testing.T, r *rig) {
		return func(t *testing.T, r *rig) {
			for i, v := range vals {
				mustExec(t, r.spoke().Pool, `INSERT INTO public.hv (id, v) VALUES ($1, $2)`, i, v)
			}
		}
	}
	unicodeVals := []string{
		"😀", "😀😀😀😀😀", "👨‍👩‍👧‍👦", "🏳️‍🌈", "𝒳𝒴𝒵", "\U0010FFFF", "\U00010000", "\uFFFD", "\uFFFF", "\uFEFF bom", "e\u0301 combining", "Å", "\u2028\u2029",
		"مرحبا بالعالم", "שלום עולם", "\u202Eevil rtl override\u202C", "\u200F\u200E mixed", "日本語のテキスト", "한국어", "ᚠᚢᚦᚨᚱᚲ", "ﷺ", "ok",
		"Ⅷ ① ﬁ", "İstanbul ǅ", "𠜎",
	}
	long := strings.Repeat("0123456789abcdef", 64*1024-256) // 1 MiB - 4 KiB
	cases := []valueCase{
		{
			name: "text_control_chars", pk: "id", strict: true,
			table:  `CREATE TABLE public.hv (id int PRIMARY KEY, v text)`,
			insert: insertTexts(controlChars()),
			update: `UPDATE public.hv SET v = v || E'\x01\\'`,
			del:    `DELETE FROM public.hv WHERE id % 2 = 0`,
		},
		{
			name: "text_unicode_emoji_rtl", pk: "id", strict: true,
			table:  `CREATE TABLE public.hv (id int PRIMARY KEY, v text)`,
			insert: insertTexts(unicodeVals),
			update: `UPDATE public.hv SET v = reverse(v) || '😀'`,
			del:    `DELETE FROM public.hv WHERE id % 3 = 0`,
		},
		{
			name: "text_just_under_1MiB", pk: "id", strict: true,
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, v text)`,
			insert: func(t *testing.T, r *rig) {
				mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES (1, $1)`, long)
			},
			update: `UPDATE public.hv SET v = 'x' || substr(v, 2)`,
		},
		{
			name: "jsonb_deep_nesting_200", pk: "id", strict: true,
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, j jsonb)`,
			insert: func(t *testing.T, r *rig) {
				deepArr := strings.Repeat("[", 200) + "1" + strings.Repeat("]", 200)
				deepObj := strings.Repeat(`{"k":`, 200) + `"leaf"` + strings.Repeat("}", 200)
				mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES (1, $1::jsonb), (2, $2::jsonb)`, deepArr, deepObj)
			},
			update: `UPDATE public.hv SET j = jsonb_build_array(j, j) WHERE id = 1`,
		},
		{
			name: "jsonb_values", pk: "id", strict: true,
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, j jsonb)`,
			insert: func(t *testing.T, r *rig) {
				vals := []string{
					`true`, `false`, `0`, `-0`, `1e308`, `-1e308`, `1E-400`, `123456789012345678901234567890.123456789`,
					strings.Repeat("9", 1000), "0." + strings.Repeat("0", 999) + "1", `"\u00e9\ud83d\ude00"`, `"\\u0000 escaped backslash"`,
					`[]`, `{}`, `[null,null]`, `{"":""}`, `{"a":1,"a":2}`, `{"b":1,"a":2}`, `[1.0,1.00,1.000]`, `"str"`, `9007199254740993`, `-9007199254740993`,
					`{"key with \"quote\" and \\ backslash":"\n\t"}`,
				}
				for i, v := range vals {
					mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES ($1, $2::jsonb)`, i, v)
				}
			},
			update: `UPDATE public.hv SET j = jsonb_build_object('wrapped', j)`,
			del:    `DELETE FROM public.hv WHERE id % 2 = 1`,
		},
		{
			name: "numeric_huge", pk: "id", strict: true,
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, val numeric)`,
			insert: func(t *testing.T, r *rig) {
				vals := []string{
					strings.Repeat("7", 1000), "-" + strings.Repeat("3", 1000), "1e308", "-1e308", "1e-308", "1e1000", "1e100000",
					"0." + strings.Repeat("0", 999) + "1", strings.Repeat("9", 500) + "." + strings.Repeat("9", 500),
					"-0", "0.000", "NaN", "Infinity", "-Infinity", "9007199254740993", "0.1", "123.4500",
				}
				for i, v := range vals {
					mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES ($1, $2::numeric)`, i, v)
				}
			},
			update: `UPDATE public.hv SET val = val * 1 WHERE val NOT IN ('NaN','Infinity','-Infinity')`,
		},
		{
			name: "bytea_all_bytes", pk: "id", strict: true,
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, b bytea)`,
			insert: func(t *testing.T, r *rig) {
				all := make([]byte, 256)
				for i := range all {
					all[i] = byte(i)
				}
				big := make([]byte, 256*1024)
				for i := range big {
					big[i] = byte(i * 7)
				}
				p := r.spoke().Pool
				mustExec(t, p, `INSERT INTO public.hv VALUES (1, $1), (2, ''::bytea), (3, $2), (4, NULL), (5, '\x00'::bytea), (6, '\xff'::bytea)`, all, big)
				for c := 0; c < 256; c += 32 {
					mustExec(t, p, `INSERT INTO public.hv VALUES ($1, $2)`, 100+c, all[c:c+32])
				}
			},
			update: `UPDATE public.hv SET b = b || '\x00ff'::bytea WHERE b IS NOT NULL`,
			del:    `DELETE FROM public.hv WHERE id = 3`,
		},
		{
			name: "timestamps_extremes", pk: "id", strict: true,
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, ts timestamptz, t2 timestamp, d date, iv interval, tm time, tz timetz)`,
			insert: func(t *testing.T, r *rig) {
				rows := [][]string{
					{"infinity", "infinity", "infinity", "1 year", "24:00:00", "24:00:00+00"},
					{"-infinity", "-infinity", "-infinity", "-1 year", "00:00:00", "00:00:00-12"},
					{"0001-01-01 00:00:00+00", "0001-01-01 00:00:00", "0001-01-01", "0", "23:59:59.999999", "23:59:59.999999+14"},
					{"9999-12-31 23:59:59.999999+00", "9999-12-31 23:59:59.999999", "9999-12-31", "178000000 years", "12:00", "12:00+05:30"},
					{"4713-01-01 00:00:00+00 BC", "4713-01-01 00:00:00 BC", "4713-01-01 BC", "-178000000 years", "00:00:00.000001", "00:00:00.000001+00"},
					{"2026-03-29 01:30:00+01", "2026-03-29 02:30:00", "2026-02-28", "1 mon 2 days 03:04:05.678901", "04:05:06", "04:05:06-07"},
					{"1970-01-01 00:00:00+00", "1970-01-01 00:00:00", "1970-01-01", "P1Y2M3DT4H5M6S", "00:00", "00:00+00"},
				}
				for i, rw := range rows {
					mustExec(t, r.spoke().Pool,
						`INSERT INTO public.hv VALUES ($1, $2::timestamptz, $3::timestamp, $4::date, $5::interval, $6::time, $7::timetz)`,
						i, rw[0], rw[1], rw[2], rw[3], rw[4], rw[5])
				}
			},
			update: `UPDATE public.hv SET d = d WHERE true`,
		},
		{
			name: "floats_special", pk: "id", strict: true,
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, f8 float8, f4 float4)`,
			insert: func(t *testing.T, r *rig) {
				vals := []string{"NaN", "Infinity", "-Infinity", "0", "5e-324", "1.7976931348623157e308", "-1.7976931348623157e308",
					"0.1", "0.30000000000000004", "9007199254740993", "1e308", "2.2250738585072014e-308"}
				for i, v := range vals {
					mustExec(t, r.spoke().Pool, `INSERT INTO public.hv (id, f8) VALUES ($1, $2::float8)`, i, v)
				}
				for i, v := range []string{"NaN", "Infinity", "-Infinity", "0", "3.4028235e38", "1.4e-45", "0.1", "16777217"} {
					mustExec(t, r.spoke().Pool, `INSERT INTO public.hv (id, f4) VALUES ($1, $2::float4)`, 100+i, v)
				}
			},
			update: `UPDATE public.hv SET f8 = f8 + 0 WHERE f8 = 'NaN' OR f8 > 1`,
		},
		{
			name: "arrays_nulls_multidim", pk: "id", strict: true,
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, ia int[], ta text[], ma int[][], mt text[][][], ja jsonb[], ba bytea[], tsa timestamptz[])`,
			insert: func(t *testing.T, r *rig) {
				mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES
				(1, '{1,NULL,3}', '{NULL,"NULL","","a,b","q\"uote","{x}","\\back", " sp "}', '{{1,2,3},{4,5,6}}', '{{{a,b},{c,d}},{{e,f},{g,NULL}}}',
				  ARRAY['{"a":1}'::jsonb, NULL, '[1,2]'], ARRAY['\x00'::bytea, '\xff', NULL, ''], ARRAY['infinity'::timestamptz, '-infinity', NULL]),
				(2, '{}', '{}', '{}', '{}', '{}', '{}', '{}'),
				(3, '{NULL}', '{NULL,NULL}', '{{NULL,NULL},{NULL,NULL}}', NULL, NULL, NULL, NULL),
				(4, ARRAY[]::int[], ARRAY['😀','مرحبا'], '{{1},{2},{3}}', '{{{x}}}', ARRAY['{}'::jsonb], ARRAY['\x0102'::bytea], ARRAY['0001-01-01 00:00:00+00'::timestamptz])`)
			},
			update: `UPDATE public.hv SET ia = array_append(ia, 42) WHERE id IN (1, 4)`,
		},
		{
			name: "enum_domain_range_citext", pk: "id", strict: true,
			pre: []string{
				`CREATE TYPE hv_mood AS ENUM ('sad', 'ok', 'it''s "fine"', 'ünï 😀', 'with space')`,
				`CREATE DOMAIN hv_pos AS int CHECK (VALUE > 0)`,
				`CREATE DOMAIN hv_code AS text CHECK (VALUE ~ '^[A-Z]+$')`,
				`CREATE DOMAIN hv_arr AS int[] CHECK (array_length(VALUE, 1) <= 5)`,
				`CREATE TYPE hv_range AS RANGE (subtype = int4)`,
				`CREATE TYPE hv_trange AS RANGE (subtype = timestamptz)`,
			},
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, mood hv_mood, moods hv_mood[], pos hv_pos, code hv_code, darr hv_arr,
				r hv_range, tr hv_trange, ir int4range, tsr tstzrange, mr int4multirange)`,
			insert: func(t *testing.T, r *rig) {
				mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES
				(1, 'sad', '{sad,ok}', 5, 'ABC', '{1,2}', '[1,10)', '[2020-01-01,infinity)', 'empty', '(-infinity,infinity)', '{[1,3),[5,9)}'),
				(2, 'it''s "fine"', ARRAY['ünï 😀','with space']::hv_mood[], 2147483647, 'Z', '{1,2,3,4,5}', 'empty', '(,)', '[5,5]', '[2020-01-01 00:00+00,2020-01-02 00:00+00)', '{}'),
				(3, 'ünï 😀', NULL, NULL, NULL, NULL, '(,5]', '[-infinity,2000-01-01)', '(,)', NULL, '{(,1),(5,)}')`)
			},
			update: `UPDATE public.hv SET mood = 'ok' WHERE id = 1`,
			del:    `DELETE FROM public.hv WHERE id = 2`,
		},
		{
			name: "citext", pk: "id", strict: true,
			pre:   []string{`CREATE EXTENSION IF NOT EXISTS citext`},
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, c citext, ca citext[], ck citext UNIQUE)`,
			insert: func(t *testing.T, r *rig) {
				mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES (1, 'MiXeD', '{A,b,C}', 'Key1'), (2, 'ÉCOLE 😀', NULL, 'key2'), (3, '', '{}', 'KEY3')`)
			},
			update: `UPDATE public.hv SET c = lower(c::text) WHERE id = 1`,
			del:    `DELETE FROM public.hv WHERE id = 3`,
		},
		{
			name: "misc_types", pk: "id", strict: true,
			pre: []string{`CREATE TYPE hv_comp AS (a int, b text, c numeric)`},
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, u uuid, ip inet, cd cidr, mac macaddr, mac8 macaddr8, m money, b8 bit(8), vb varbit, tsv tsvector,
				x xml, pt point, bx box, ch char(5), nm name, c hv_comp, ca hv_comp[], i2 smallint, i8 bigint, bl boolean, lsn pg_lsn, oi oid)`,
			insert: func(t *testing.T, r *rig) {
				mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES
				(1, '00000000-0000-0000-0000-000000000000', '::1/128', '10.0.0.0/8', '08:00:2b:01:02:03', '08:00:2b:01:02:03:04:05', '$1,234.56', B'10101010', B'101', 'a:1 b:2'::tsvector,
				 '<a>1</a>', '(1.5,2.5)', '((1,2),(3,4))', 'ab', 'nm', ROW(1,'x"y,z',NULL), ARRAY[ROW(2,'(p)',3.5)::hv_comp], -32768, 9223372036854775807, true, '0/16B3748', 4294967295),
				(2, 'ffffffff-ffff-ffff-ffff-ffffffffffff', '192.168.1.1', '192.168.1.0/24', 'ffffffffffff', 'ffffffffffffffff', '-$0.01', B'00000000', B'', ''::tsvector,
				 '<r>&amp;</r>', '(0,0)', '((0,0),(0,0))', '', '', ROW(NULL,NULL,NULL), NULL, 32767, -9223372036854775808, false, '0/0', 0)`)
			},
			update: `UPDATE public.hv SET i8 = i8 / 2 WHERE id = 1`,
		},
		{
			name: "pk_text_hostile", pk: "k COLLATE \"C\"", strict: true,
			table: `CREATE TABLE public.hv (k text PRIMARY KEY, v int)`,
			insert: func(t *testing.T, r *rig) {
				for i, k := range append(controlChars(), unicodeVals...) {
					mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES ($1, $2) ON CONFLICT DO NOTHING`, k, i)
				}
				mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES ($1, 1)`, strings.Repeat("k", 2000))
			},
			update: `UPDATE public.hv SET v = v + 1`,
			del:    `DELETE FROM public.hv WHERE v % 2 = 0`,
		},
		{
			name: "pk_exotic_types", pk: "id::text COLLATE \"C\"", strict: true,
			table: `CREATE TABLE public.hv (id numeric, b bytea, ts timestamptz, f float8, v int, PRIMARY KEY (id, b, ts, f))`,
			insert: func(t *testing.T, r *rig) {
				mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES
				(1.50, '\x00', 'infinity', 'NaN', 1), (1.5001, '\xff', '-infinity', '-Infinity', 2), (1e30, '', '0001-01-01 00:00:00+00', 0, 3),
				('NaN', '\x01', '9999-12-31 23:59:59+00', 'Infinity', 4), (-0.0, 'abc', 'infinity', 5e-324, 5)`)
			},
			update: `UPDATE public.hv SET v = v * 10`,
			del:    `DELETE FROM public.hv WHERE v = 20`,
		},
		{
			name: "BUG_jsonb_null_literal_becomes_sql_null", pk: "id", strict: true,
			bug:   "a jsonb column holding the JSON value null arrives on the hub as SQL NULL (hub row (0,) vs spoke (0,null)); jsonb[] elements 'null'::jsonb arrive as NULL; admin verify cannot see it because to_jsonb renders both as null",
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, j jsonb, ja jsonb[])`,
			insert: func(t *testing.T, r *rig) {
				mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES (0, 'null'::jsonb, ARRAY['null'::jsonb]), (1, NULL, NULL)`)
			},
		},
		{
			name: "BUG_float_negative_zero_loses_sign", pk: "id", strict: true,
			bug:   "float8 and float4 -0 arrive on the hub as 0 (hub (3,0,) vs spoke (3,-0,))",
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, f8 float8, f4 float4)`,
			insert: func(t *testing.T, r *rig) {
				mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES (3, '-0', '-0')`)
			},
		},
		{
			name: "BUG_xml_declaration_dropped", pk: "id", strict: true,
			bug:   "an xml value with an XML declaration arrives without it (hub <r>&amp;</r> vs spoke <?xml version=\"1.0\"?><r>&amp;</r>)",
			table: `CREATE TABLE public.hv (id int PRIMARY KEY, x xml)`,
			insert: func(t *testing.T, r *rig) {
				mustExec(t, r.spoke().Pool, `INSERT INTO public.hv VALUES (1, '<?xml version="1.0"?><r>&amp;</r>')`)
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			if c.name == "citext" {
				// availability is checked against the actual server
				r := newRig(t, 0)
				var n int
				if err := r.hub.Pool.QueryRow(ctxBG(), `SELECT count(*) FROM pg_available_extensions WHERE name = 'citext'`).Scan(&n); err != nil || n == 0 {
					t.Skip("citext extension is not available on this Postgres")
				}
			}
			runValueCase(t, c)
		})
	}
}
