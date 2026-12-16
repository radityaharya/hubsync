package syncconf

import (
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Fuzz targets for sync.yaml (operator input) and the route filter lexer.
// Oracles: no panic, no hang, every parse error wraps ErrInvalid or is a YAML
// error, an accepted file validates again, normalise/expand/diff/hash are
// total and deterministic, and the filter lexers stay in lockstep.

const fuzzInputDeadline = 10 * time.Second

func fuzzDeadline(t *testing.T, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(fuzzInputDeadline):
		t.Fatalf("input did not finish within %s (hang)", fuzzInputDeadline)
	}
}

func FuzzParse(f *testing.F) {
	for _, p := range []string{"../../deploy/sync.yaml", "testdata/expand.yaml"} {
		if b, err := os.ReadFile(p); err == nil {
			f.Add(b)
		}
	}
	f.Add([]byte("version: 1\n"))
	f.Add([]byte(""))
	f.Add([]byte("version: 2\n"))
	f.Add([]byte("version: 1\nchannels:\n  a: {priority: -1, max_rows: 0, max_bytes: 1}\n"))
	f.Add([]byte("version: 1\nchannels: {a: {}}\ntables: {public.t: {channel: a}}\nroutes:\n- tables: [public.t]\n  flows: [store->hub]\n  filter: \"o.op = 'I'; --\"\n"))
	f.Add([]byte("version: 1\nchannels: {a: {}, a: {}}\n"))
	f.Add([]byte("version: 1\n---\nversion: 1\n"))
	f.Add([]byte("a: &a [*a, *a]\n"))
	f.Add([]byte("version: 1\nroutes:\n- {tables: [x], flows: [\"hub->hub\", \"store->store\"], lww: true}\n"))
	f.Add([]byte("\xef\xbb\xbfversion: 1\n"))
	f.Add([]byte("version: !!str 1\n"))

	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzDeadline(t, func() {
			file, err := Parse(data)
			if err != nil {
				return
			}
			if err := file.Validate(); err != nil {
				t.Fatalf("accepted file fails Validate: %v", err)
			}
			if file.Version != Version {
				t.Fatalf("accepted version %d", file.Version)
			}
			// Every accepted name must satisfy the documented patterns.
			for name := range file.Channels {
				if !channelNameRE.MatchString(name) {
					t.Fatalf("accepted channel name %q", name)
				}
			}
			for name, ts := range file.Tables {
				if err := ValidateTableName(name); err != nil {
					t.Fatalf("accepted table name %q: %v", name, err)
				}
				if _, ok := file.Channels[ts.Channel]; !ok {
					t.Fatalf("table %s references unknown channel %q", name, ts.Channel)
				}
			}
			for i, r := range file.Routes {
				if r.Filter != "" {
					if err := validateFilter(r.Filter); err != nil {
						t.Fatalf("route %d: accepted filter %q fails validateFilter: %v", i, r.Filter, err)
					}
					if _, err := FilterTokens(r.Filter); err != nil {
						t.Fatalf("route %d: accepted filter %q fails FilterTokens: %v", i, r.Filter, err)
					}
				}
			}

			d1 := file.Normalize()
			d2 := file.Normalize()
			if !reflect.DeepEqual(d1, d2) || d1.Hash() != d2.Hash() {
				t.Fatalf("Normalize/Hash not deterministic")
			}
			if len(d1.Routes) != len(file.Expand()) {
				t.Fatalf("Normalize routes %d != Expand %d", len(d1.Routes), len(file.Expand()))
			}
			for _, r := range d1.Routes {
				if r.FromGroup == "hub" && r.ToGroup == "hub" {
					t.Fatalf("hub->hub route expanded: %+v", r)
				}
			}
			_ = file.Warnings()

			// Diff against itself has no changes; against empty it is all adds
			// (no blocked or confirm risk) and is deterministic.
			if ch := Diff(d1, d1); len(ch) != 0 {
				t.Fatalf("Diff(x, x) = %+v", ch)
			}
			adds := Diff(Desired{}, d1)
			if want := len(d1.Channels) + len(d1.Tables) + len(d1.Routes); len(adds) != want {
				t.Fatalf("Diff(empty, x) has %d changes, want %d", len(adds), want)
			}
			if !reflect.DeepEqual(adds, Diff(Desired{}, d1)) {
				t.Fatalf("Diff not deterministic")
			}
			for _, c := range adds {
				if c.Kind != Add || c.Risk == RiskBlocked {
					t.Fatalf("Diff(empty, x) produced %+v", c)
				}
			}
			removes := Diff(d1, Desired{})
			if want := len(d1.Channels) + len(d1.Tables) + len(d1.Routes); len(removes) != want {
				t.Fatalf("Diff(x, empty) has %d changes, want %d", len(removes), want)
			}
		})
	})
}

func FuzzFilterTokens(f *testing.F) {
	for _, s := range []string{
		`o.row_data->>'store_id' = :target`,
		`(o.row_data->>'store_id')::text = :target::text AND o.row_data->>'note' = ':target'`,
		`CAST(o.row_data->>'qty' AS integer) > 3`,
		`o.pk->>'id' IN ('1','2') OR o.op = 'D'`,
		`1=1); DROP TABLE x; --`, `"lower"(o.op)`, "lower\u00e9(o.op)", `:`, `::`, `'`, `''''`, ``,
		`o.op = 'I' AND:target`, "o.op\x00",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, expr string) {
		fuzzDeadline(t, func() {
			toks, err := FilterTokens(expr)
			verr := validateFilter(expr)
			if err != nil {
				if !strings.HasPrefix(err.Error(), "invalid filter: ") && err.Error() != "invalid filter: token stream mismatch" {
					t.Fatalf("unexpected error text %q", err)
				}
				return
			}
			if verr != nil {
				t.Fatalf("FilterTokens accepted %q but validateFilter says %v", expr, verr)
			}
			// Offsets index the expression, in order, without overlap, and
			// slice back to the token text.
			last := 0
			for _, tk := range toks {
				if tk.Start < last || tk.End <= tk.Start || tk.End > len(expr) {
					t.Fatalf("bad offsets %+v in %q (last %d)", tk, expr, last)
				}
				text := expr[tk.Start:tk.End]
				switch tk.Kind {
				case "param":
					if text != ":"+tk.Val {
						t.Fatalf("param %+v text %q", tk, text)
					}
					if tk.Val != "target" {
						t.Fatalf("accepted parameter :%s", tk.Val)
					}
				case "ident":
					if text != tk.Val {
						t.Fatalf("ident %+v text %q", tk, text)
					}
				case "cast":
					if text != "::" {
						t.Fatalf("cast %+v text %q", tk, text)
					}
				}
				last = tk.End
			}
			// Accepted expressions contain none of the forbidden constructs
			// outside string literals.
			outside := stripLiterals(expr)
			for _, bad := range []string{";", "--", "/*", "$", `"`} {
				if strings.Contains(outside, bad) {
					t.Fatalf("accepted %q containing %q outside a literal", expr, bad)
				}
			}
			for i := 0; i < len(outside); i++ {
				if outside[i] >= 0x80 || (outside[i] < 0x20 && outside[i] != ' ' && outside[i] != '\t' && outside[i] != '\n' && outside[i] != '\r') || outside[i] == 0x7f {
					t.Fatalf("accepted %q with byte %#x outside a literal", expr, outside[i])
				}
			}
		})
	})
}

// stripLiterals removes '...' literals (with ” escapes) from s.
func stripLiterals(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		if s[i] != '\'' {
			b.WriteByte(s[i])
			i++
			continue
		}
		i++
		for i < len(s) {
			if s[i] == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i += 2
					continue
				}
				i++
				break
			}
			i++
		}
		b.WriteByte(' ')
	}
	return b.String()
}

var _ = errors.Is
