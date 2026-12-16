package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

type fakeRows struct {
	rows    [][2]string
	i       int
	err     error
	scanErr error
}

func (r *fakeRows) Close() {}

func (r *fakeRows) Err() error { return r.err }

func (r *fakeRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (r *fakeRows) Next() bool {
	if r.i >= len(r.rows) {
		return false
	}
	r.i++
	return true
}

func (r *fakeRows) Scan(dest ...any) error {
	if r.scanErr != nil {
		return r.scanErr
	}
	if len(dest) != 2 {
		return errors.New("fakeRows: want 2 dest")
	}
	row := r.rows[r.i-1]
	*dest[0].(*string) = row[0]
	*dest[1].(*string) = row[1]
	return nil
}

func (r *fakeRows) Values() ([]any, error) { return nil, nil }

func (r *fakeRows) RawValues() [][]byte { return nil }

func (r *fakeRows) Conn() *pgx.Conn { return nil }

func (r *fakeRows) TypeMap() *pgtype.Map { return nil }

type fakeMeta struct {
	rows  *fakeRows
	err   error
	query string
	calls int
}

func (f *fakeMeta) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	f.query = sql
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return f.rows, nil
}

func TestAgent_MetaVersions(t *testing.T) {
	tests := []struct {
		name        string
		meta        *fakeMeta
		wantSchema  int64
		wantConfig  int64
		wantErr     bool
		wantNoQuery bool
	}{
		{
			name:       "both present",
			meta:       &fakeMeta{rows: &fakeRows{rows: [][2]string{{"schema_version", "12"}, {"config_version", "5"}}}},
			wantSchema: 12,
			wantConfig: 5,
		},
		{
			name:       "one missing",
			meta:       &fakeMeta{rows: &fakeRows{rows: [][2]string{{"schema_version", "3"}}}},
			wantSchema: 3,
		},
		{
			name: "empty",
			meta: &fakeMeta{rows: &fakeRows{}},
		},
		{
			name:       "unknown key",
			meta:       &fakeMeta{rows: &fakeRows{rows: [][2]string{{"other", "99"}}}},
			wantSchema: 0,
			wantConfig: 0,
		},
		{
			name:    "parse error",
			meta:    &fakeMeta{rows: &fakeRows{rows: [][2]string{{"schema_version", "abc"}}}},
			wantErr: true,
		},
		{
			name:    "query error",
			meta:    &fakeMeta{err: errors.New("query boom")},
			wantErr: true,
		},
		{
			name:    "scan error",
			meta:    &fakeMeta{rows: &fakeRows{rows: [][2]string{{"schema_version", "1"}}, scanErr: errors.New("scan boom")}},
			wantErr: true,
		},
		{
			name:    "rows error",
			meta:    &fakeMeta{rows: &fakeRows{rows: [][2]string{{"schema_version", "1"}}, err: errors.New("rows boom")}},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, err := New(testOptions("http://127.0.0.1:1"))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			a.meta = tt.meta
			gotSchema, gotConfig, err := a.metaVersions(context.Background())
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if err != nil {
				t.Fatalf("metaVersions: %v", err)
			}
			if gotSchema != tt.wantSchema || gotConfig != tt.wantConfig {
				t.Errorf("got (%d, %d), want (%d, %d)", gotSchema, gotConfig, tt.wantSchema, tt.wantConfig)
			}
			if tt.meta.calls != 1 {
				t.Errorf("query calls = %d, want 1", tt.meta.calls)
			}
			if tt.meta.query != agentMetaSQL {
				t.Errorf("query = %q, want embedded agent_meta.sql", tt.meta.query)
			}
		})
	}
}

func TestAgent_HelloSendsMetaVersions(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		writeHelloOK(w, 5, "active")
	})
	opts := testOptions(hub.URL())
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.meta = &fakeMeta{rows: &fakeRows{rows: [][2]string{
		{"schema_version", "12"},
		{"config_version", "5"},
	}}}
	if _, err := a.Hello(context.Background()); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	reqs := hub.requests()
	if len(reqs) != 1 {
		t.Fatalf("got %d requests, want 1", len(reqs))
	}
	var body wire.HelloRequest
	if err := json.Unmarshal(reqs[0].Body, &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.SchemaVersion != 12 || body.ConfigVersion != 5 {
		t.Errorf("versions = %d/%d, want 12/5", body.SchemaVersion, body.ConfigVersion)
	}
}

func TestAgent_HelloErrors(t *testing.T) {
	t.Run("meta error", func(t *testing.T) {
		hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
			writeHelloOK(w, 1, "active")
		})
		a, err := New(testOptions(hub.URL()))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		a.meta = &fakeMeta{err: errors.New("query boom")}
		if _, err := a.Hello(context.Background()); err == nil {
			t.Fatal("expected error")
		}
		if n := len(hub.requests()); n != 0 {
			t.Errorf("hub got %d requests, want 0", n)
		}
	})

	t.Run("invalid response json", func(t *testing.T) {
		hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, "{not json")
		})
		a, err := New(testOptions(hub.URL()))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if _, err := a.Hello(context.Background()); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("request encode error", func(t *testing.T) {
		hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
			writeHelloOK(w, 1, "active")
		})
		opts := testOptions(hub.URL())
		opts.Clock = &clock.Fake{T: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}
		a, err := New(opts)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if _, err := a.Hello(context.Background()); err == nil {
			t.Fatal("expected encode error for out-of-range year")
		}
	})

	t.Run("network error", func(t *testing.T) {
		hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {})
		url := hub.URL()
		hub.srv.Close()
		a, err := New(testOptions(url))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if _, err := a.Hello(context.Background()); err == nil {
			t.Fatal("expected network error")
		}
	})
}

func TestAgent_RunSleepErrorReturnsError(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
	})
	sleepErr := errors.New("sleep boom")
	opts := testOptions(hub.URL())
	opts.Sleeper = &recordSleeper{onSleep: func(int) error { return sleepErr }}
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	err = a.Run(context.Background())
	if !errors.Is(err, sleepErr) {
		t.Fatalf("Run error = %v, want %v", err, sleepErr)
	}
}
