package main

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"hubsync/internal/admin"
)

func TestAdminRewindCmd_Flags(t *testing.T) {
	root := newAdminCmd()
	cmd, _, err := root.Find([]string{"rewind"})
	if err != nil {
		t.Fatalf("find rewind command: %v", err)
	}
	if cmd.Name() != "rewind" {
		t.Fatalf("rewind command name = %q", cmd.Name())
	}
	for _, name := range []string{"node", "to"} {
		f := cmd.Flags().Lookup(name)
		if f == nil || f.DefValue != "" {
			t.Fatalf("rewind --%s flag = %+v, want defined with empty default", name, f)
		}
	}
	if err := cmd.ParseFlags([]string{"--node", "store-017", "--to", "2026-12-16T02:00:00Z"}); err != nil {
		t.Fatalf("parse rewind flags: %v", err)
	}
	if got, err := cmd.Flags().GetString("node"); err != nil || got != "store-017" {
		t.Errorf("--node = %q, %v; want store-017", got, err)
	}
	if got, err := cmd.Flags().GetString("to"); err != nil || got != "2026-12-16T02:00:00Z" {
		t.Errorf("--to = %q, %v; want RFC3339 value", got, err)
	}
	if !strings.Contains(cmd.Long, "started_at") || !strings.Contains(cmd.Long, "RFC3339") ||
		strings.Contains(cmd.Long, "hs_batch.created_at") {
		t.Errorf("rewind help = %q, want it to document started_at and RFC3339, not hs_batch.created_at", cmd.Long)
	}
}

func TestAdminRewindParseTime(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    time.Time
		wantErr bool
	}{
		{
			name: "zulu",
			raw:  "2026-12-16T02:00:00Z",
			want: time.Date(2026, 12, 16, 2, 0, 0, 0, time.UTC),
		},
		{
			name: "offset normalised to UTC",
			raw:  "2026-12-16T09:00:00+07:00",
			want: time.Date(2026, 12, 16, 2, 0, 0, 0, time.UTC),
		},
		{name: "empty", raw: "", wantErr: true},
		{name: "space instead of T", raw: "2026-12-16 02:00:00Z", wantErr: true},
		{name: "not a time", raw: "yesterday", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseRewindTime(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseRewindTime(%q) = %v, want error", tc.raw, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseRewindTime(%q): %v", tc.raw, err)
			}
			if !got.Equal(tc.want) || got.Location() != time.UTC {
				t.Fatalf("parseRewindTime(%q) = %v, want UTC %v", tc.raw, got, tc.want)
			}
		})
	}
}

func TestAdminRewind_OutputGolden(t *testing.T) {
	res := admin.RewindResult{
		Channels: map[string]admin.RewindChannel{
			"trading": {From: 10, To: 4},
			"catalog": {From: 5, To: 0},
		},
		BatchesReset: 7,
	}
	var buf bytes.Buffer
	if err := writeRewindResult(&buf, res); err != nil {
		t.Fatalf("writeRewindResult: %v", err)
	}
	want := "channel catalog: acked_no 5 -> 0\n" +
		"channel trading: acked_no 10 -> 4\n" +
		"7 batches reset\n"
	if buf.String() != want {
		t.Fatalf("rewind output =\n%q\nwant\n%q", buf.String(), want)
	}

	buf.Reset()
	if err := writeRewindResult(&buf, admin.RewindResult{Channels: map[string]admin.RewindChannel{}}); err != nil {
		t.Fatalf("writeRewindResult empty: %v", err)
	}
	if buf.String() != "0 batches reset\n" {
		t.Fatalf("empty rewind output = %q, want 0 batches reset", buf.String())
	}
}

func TestAdminRewind_ExitCodes(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{name: "nil", err: nil, want: 0},
		{name: "forward", err: fmt.Errorf("wrap: %w", admin.ErrRewindForward), want: 2},
		{name: "node not found", err: fmt.Errorf("wrap: %w", admin.ErrNodeNotFound), want: 2},
		{name: "other", err: errors.New("database down"), want: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := rewindExitCode(tc.err); got != tc.want {
				t.Fatalf("rewindExitCode = %d, want %d", got, tc.want)
			}
		})
	}
}
