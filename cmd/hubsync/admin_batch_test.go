package main

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"hubsync/internal/admin"
)

func TestAdminBatchCmd_Flags(t *testing.T) {
	adminCmd := newAdminCmd()
	for _, name := range []string{"batch", "deadletter"} {
		sub, _, err := adminCmd.Find([]string{name})
		if err != nil {
			t.Fatalf("find admin subcommand %s: %v", name, err)
		}
		if sub.Name() != name {
			t.Errorf("subcommand = %q, want %q", sub.Name(), name)
		}
	}
	batchCmd := newAdminBatchCmd()
	for _, name := range []string{"list", "retry", "skip"} {
		sub, _, err := batchCmd.Find([]string{name})
		if err != nil {
			t.Fatalf("find batch subcommand %s: %v", name, err)
		}
		if sub.Name() != name {
			t.Errorf("batch subcommand = %q, want %q", sub.Name(), name)
		}
	}

	list := newAdminBatchListCmd()
	for name, want := range map[string]string{"status": "", "peer": "", "channel": "", "limit": "50"} {
		f := list.Flags().Lookup(name)
		if f == nil {
			t.Fatalf("batch list --%s flag is not defined", name)
		}
		if f.DefValue != want {
			t.Errorf("batch list --%s default = %q, want %q", name, f.DefValue, want)
		}
	}
	if err := list.ParseFlags([]string{"--status", "failed", "--peer", "store-1", "--channel", "trading", "--limit", "25"}); err != nil {
		t.Fatalf("parse batch list flags: %v", err)
	}
	if got, _ := list.Flags().GetString("status"); got != "failed" {
		t.Errorf("--status = %q, want failed", got)
	}
	if got, _ := list.Flags().GetString("peer"); got != "store-1" {
		t.Errorf("--peer = %q, want store-1", got)
	}
	if got, _ := list.Flags().GetString("channel"); got != "trading" {
		t.Errorf("--channel = %q, want trading", got)
	}
	if got, _ := list.Flags().GetInt("limit"); got != 25 {
		t.Errorf("--limit = %d, want 25", got)
	}

	retry := newAdminBatchRetryCmd()
	if f := retry.Flags().Lookup("by"); f == nil || f.DefValue != "" {
		t.Fatalf("batch retry --by flag = %+v, want defined with empty default", f)
	}
	skip := newAdminBatchSkipCmd()
	if f := skip.Flags().Lookup("confirm"); f == nil || f.DefValue != "false" {
		t.Fatalf("batch skip --confirm flag = %+v, want defined with default false", f)
	}
	if f := skip.Flags().Lookup("by"); f == nil || f.DefValue != "" {
		t.Fatalf("batch skip --by flag = %+v, want defined with empty default", f)
	}

	dl := newAdminDeadletterCmd()
	for _, name := range []string{"list", "show"} {
		sub, _, err := dl.Find([]string{name})
		if err != nil {
			t.Fatalf("find deadletter subcommand %s: %v", name, err)
		}
		if sub.Name() != name {
			t.Errorf("deadletter subcommand = %q, want %q", sub.Name(), name)
		}
	}
	dlList := newAdminDeadletterListCmd()
	if f := dlList.Flags().Lookup("limit"); f == nil || f.DefValue != "50" {
		t.Fatalf("deadletter list --limit flag = %+v, want default 50", f)
	}
	dlShow := newAdminDeadletterShowCmd()
	if f := dlShow.Flags().Lookup("rows"); f == nil || f.DefValue != "false" {
		t.Fatalf("deadletter show --rows flag = %+v, want default false", f)
	}
}

func TestAdminBatchSkip_RequiresConfirm(t *testing.T) {
	id := uuid.New()
	if got := batchSkipExitCode(false); got != 2 {
		t.Errorf("skip exit code without --confirm = %d, want 2", got)
	}
	if got := batchSkipExitCode(true); got != 0 {
		t.Errorf("skip exit code with --confirm = %d, want 0", got)
	}
	var buf bytes.Buffer
	if err := writeBatchSkipPreview(&buf, id); err != nil {
		t.Fatalf("writeBatchSkipPreview: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, id.String()) {
		t.Errorf("skip preview = %q, want batch id %s", out, id)
	}
	if !strings.Contains(out, "--confirm") {
		t.Errorf("skip preview = %q, want mention of --confirm", out)
	}
}

func TestAdminBatchBy_Resolution(t *testing.T) {
	tests := []struct {
		name string
		flag string
		env  string
		want string
	}{
		{name: "flag wins", flag: "alice", env: "bob", want: "alice"},
		{name: "user env", flag: "", env: "bob", want: "bob"},
		{name: "unset falls back", flag: "", env: "", want: "unknown"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveBatchBy(tc.flag, func(string) string { return tc.env })
			if got != tc.want {
				t.Errorf("resolveBatchBy = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAdminBatchList_Format(t *testing.T) {
	created := time.Date(2026, 12, 16, 9, 30, 0, 0, time.UTC)
	acked := created.Add(time.Minute)
	longErr := strings.Repeat("e", 150)
	id1, id2 := uuid.New(), uuid.New()
	rows := []admin.BatchRow{
		{
			ID: id1, Peer: "hub", Channel: "trading", FromNo: 0, ToNo: 5,
			TxnCount: 2, RowCount: 7, Status: "failed", Attempts: 3,
			LastError: &longErr, CreatedAt: created,
		},
		{
			ID: id2, Peer: "store-1", Channel: "catalog", FromNo: 5, ToNo: 6,
			TxnCount: 1, RowCount: 1, Status: "acked", Attempts: 0,
			CreatedAt: created, AckedAt: &acked,
		},
	}
	var buf bytes.Buffer
	if err := formatBatchList(&buf, rows); err != nil {
		t.Fatalf("formatBatchList: %v", err)
	}
	lines := strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("batch list lines = %d, want 2: %q", len(lines), buf.String())
	}
	for _, want := range []string{
		id1.String(), "hub", "trading", "failed", "3", created.Format(time.RFC3339),
		strings.Repeat("e", 120),
	} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("first line %q missing %q", lines[0], want)
		}
	}
	if strings.Contains(lines[0], longErr) || strings.Contains(lines[0], strings.Repeat("e", 121)) {
		t.Errorf("first line did not truncate last_error to 120 chars: %q", lines[0])
	}
	for _, want := range []string{id2.String(), "store-1", "catalog", "acked", acked.Format(time.RFC3339)} {
		if !strings.Contains(lines[1], want) {
			t.Errorf("second line %q missing %q", lines[1], want)
		}
	}
}

func TestAdminDeadletter_Format(t *testing.T) {
	at := time.Date(2026, 12, 16, 11, 0, 0, 0, time.UTC)
	id := uuid.New()
	rowsJSON, err := json.Marshal([]json.RawMessage{
		json.RawMessage(`{"c":7,"seq":1,"origin":"store-1","t":"public.t_trade","op":"I","pk":{"id":1},"row":{"id":1,"v":"SECRET"}}`),
		json.RawMessage(`{"c":7,"seq":2,"origin":"store-1","t":"public.t_other","op":"D","pk":{"id":2},"row":{"id":2,"v":"SECRET2"}}`),
	})
	if err != nil {
		t.Fatalf("marshal rows: %v", err)
	}
	row := admin.DeadLetterRow{
		ID: 42, At: at, BatchID: id, Peer: "store-1", Channel: "trading",
		CommitNo: 7, Error: strings.Repeat("x", 150), Rows: rowsJSON,
		RowCount: 2, Tables: []string{"public.t_other", "public.t_trade"},
	}

	var listBuf bytes.Buffer
	if err := formatDeadLetterList(&listBuf, []admin.DeadLetterRow{row}); err != nil {
		t.Fatalf("formatDeadLetterList: %v", err)
	}
	listLine := strings.TrimRight(listBuf.String(), "\n")
	for _, want := range []string{
		"42", at.Format(time.RFC3339), id.String(), "store-1", "trading", "7",
		"2", "public.t_other,public.t_trade", strings.Repeat("x", 120),
	} {
		if !strings.Contains(listLine, want) {
			t.Errorf("deadletter list line %q missing %q", listLine, want)
		}
	}
	if strings.Contains(listLine, "SECRET") {
		t.Errorf("deadletter list printed row data: %q", listLine)
	}
	if strings.Contains(listLine, strings.Repeat("x", 121)) {
		t.Errorf("deadletter list did not truncate error to 120 chars: %q", listLine)
	}

	var showBuf, errBuf bytes.Buffer
	if err := formatDeadLetterShow(&showBuf, &errBuf, row, false); err != nil {
		t.Fatalf("formatDeadLetterShow: %v", err)
	}
	showOut := showBuf.String()
	if !strings.Contains(showOut, `public.t_trade I {"id":1}`) {
		t.Errorf("show output missing table/op/pk line: %q", showOut)
	}
	if !strings.Contains(showOut, `public.t_other D {"id":2}`) {
		t.Errorf("show output missing second table/op/pk line: %q", showOut)
	}
	if strings.Contains(showOut, "SECRET") {
		t.Errorf("show output without --rows printed row data: %q", showOut)
	}
	if errBuf.Len() != 0 {
		t.Errorf("show without --rows wrote stderr: %q", errBuf.String())
	}

	var rowsBuf, rowsErr bytes.Buffer
	if err := formatDeadLetterShow(&rowsBuf, &rowsErr, row, true); err != nil {
		t.Fatalf("formatDeadLetterShow --rows: %v", err)
	}
	if !strings.Contains(rowsBuf.String(), "SECRET") {
		t.Errorf("show --rows output missing rows JSON: %q", rowsBuf.String())
	}
	if !strings.Contains(rowsErr.String(), "business data") {
		t.Errorf("show --rows stderr = %q, want business data warning", rowsErr.String())
	}
}

func TestAdminBatchList_LimitFlagInt(t *testing.T) {
	cmd := newAdminBatchListCmd()
	if err := cmd.ParseFlags([]string{"--limit", "12"}); err != nil {
		t.Fatalf("ParseFlags: %v", err)
	}
	got, err := cmd.Flags().GetInt("limit")
	if err != nil || strconv.Itoa(got) != "12" {
		t.Errorf("--limit = %d, %v; want 12", got, err)
	}
}
