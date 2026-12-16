package hub

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

type fakeRowQuerier struct {
	calls  int
	args   []any
	oldVal string
	err    error
}

type fakeRow struct {
	oldVal string
	newVal string
	err    error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*(dest[0].(*string)) = r.oldVal
	*(dest[1].(*string)) = r.newVal
	return nil
}

func (f *fakeRowQuerier) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	f.calls++
	f.args = args
	newVal, _ := args[0].(string)
	return fakeRow{oldVal: f.oldVal, newVal: newVal, err: f.err}
}

func TestSetOnRowError_Modes(t *testing.T) {
	tests := []struct {
		name        string
		mode        string
		stored      string
		wantErr     bool
		wantCalls   int
		wantOld     string
		wantChanged bool
	}{
		{name: "first write dead_letter", mode: "dead_letter", stored: "", wantCalls: 1, wantOld: "", wantChanged: true},
		{name: "first write block", mode: "block", stored: "", wantCalls: 1, wantOld: "", wantChanged: true},
		{name: "unchanged", mode: "block", stored: "block", wantCalls: 1, wantOld: "block", wantChanged: false},
		{name: "block to dead_letter", mode: "dead_letter", stored: "block", wantCalls: 1, wantOld: "block", wantChanged: true},
		{name: "dead_letter to block", mode: "block", stored: "dead_letter", wantCalls: 1, wantOld: "dead_letter", wantChanged: true},
		{name: "invalid never written", mode: "skip", wantErr: true, wantCalls: 0},
		{name: "empty never written", mode: "", wantErr: true, wantCalls: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeRowQuerier{oldVal: tc.stored}
			old, changed, err := SetOnRowError(context.Background(), f, tc.mode)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if f.calls != tc.wantCalls {
				t.Fatalf("db calls = %d, want %d", f.calls, tc.wantCalls)
			}
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidOnRowError) {
					t.Fatalf("err = %v, want ErrInvalidOnRowError", err)
				}
				return
			}
			if old != tc.wantOld || changed != tc.wantChanged {
				t.Fatalf("(old, changed) = (%q, %v), want (%q, %v)", old, changed, tc.wantOld, tc.wantChanged)
			}
		})
	}
}

func TestSetOnRowError_DBErrorWrapped(t *testing.T) {
	boom := errors.New("boom")
	f := &fakeRowQuerier{err: boom}
	_, _, err := SetOnRowError(context.Background(), f, "block")
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want wrapping boom", err)
	}
	if !strings.Contains(err.Error(), "on_row_error") {
		t.Fatalf("err = %q, want mention of on_row_error", err)
	}
}

func TestSetOnRowError_NilQuerier(t *testing.T) {
	if _, _, err := SetOnRowError(context.Background(), nil, "block"); err == nil {
		t.Fatal("nil querier: want error")
	}
}
