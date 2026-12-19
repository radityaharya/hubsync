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

func TestAdminRewindCmd_FlagValidation(t *testing.T) {
	tests := []struct {
		name    string
		node    string
		local   bool
		wantErr bool
	}{
		{name: "node only", node: "store-017", wantErr: false},
		{name: "local only", local: true, wantErr: false},
		{name: "neither", wantErr: true},
		{name: "both node and local", node: "store-017", local: true, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateRewindFlags(tc.node, tc.local)
			if tc.wantErr && err == nil {
				t.Fatalf("validateRewindFlags(%q, %v) = nil, want error", tc.node, tc.local)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("validateRewindFlags(%q, %v) = %v, want nil", tc.node, tc.local, err)
			}
		})
	}
}

func TestAdminRewindCmd_FlagsAndHelp(t *testing.T) {
	root := newAdminCmd()
	cmd, _, err := root.Find([]string{"rewind"})
	if err != nil {
		t.Fatalf("find rewind command: %v", err)
	}
	if f := cmd.Flags().Lookup("local"); f == nil || f.DefValue != "false" {
		t.Fatalf("rewind --local flag = %+v, want defined bool default false", f)
	}
	for _, want := range []string{"--local", "--node", "spoke", "hub"} {
		if !strings.Contains(cmd.Long, want) {
			t.Errorf("rewind help missing %q: %s", want, cmd.Long)
		}
	}
}

func TestAdminRewindCmd_TruncatedWarning(t *testing.T) {
	res := admin.RewindResult{
		Channels:          map[string]admin.RewindChannel{"trading": {From: 10, To: 4}},
		Truncated:         true,
		TruncatedChannels: []string{"trading"},
	}
	var buf bytes.Buffer
	if err := writeRewindWarnings(&buf, res); err != nil {
		t.Fatalf("writeRewindWarnings: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "trading") || !strings.Contains(out, "admin backfill") {
		t.Fatalf("truncated warning = %q, want channel and admin backfill guidance", out)
	}

	buf.Reset()
	fullyPurged := admin.RewindResult{
		Channels:          map[string]admin.RewindChannel{},
		Truncated:         true,
		TruncatedChannels: []string{"trading"},
	}
	if err := writeRewindWarnings(&buf, fullyPurged); err != nil {
		t.Fatalf("writeRewindWarnings fully purged: %v", err)
	}
	out = buf.String()
	if !strings.Contains(out, "trading") || !strings.Contains(out, "admin backfill") || !strings.Contains(out, "left unchanged") {
		t.Fatalf("fully purged warning = %q, want channel, unchanged cursor notice, and admin backfill guidance", out)
	}

	buf.Reset()
	if err := writeRewindWarnings(&buf, admin.RewindResult{}); err != nil {
		t.Fatalf("writeRewindWarnings empty: %v", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("warning for non-truncated result = %q, want empty", buf.String())
	}
}

func TestAdminRewind_ExitCodesNotSpoke(t *testing.T) {
	if got := rewindExitCode(fmt.Errorf("wrap: %w", admin.ErrNotSpoke)); got != 2 {
		t.Fatalf("rewindExitCode(ErrNotSpoke) = %d, want 2", got)
	}
}
