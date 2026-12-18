package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"hubsync/internal/admin"
)

func TestAdminConflictsAndDeadletterOps_Commands(t *testing.T) {
	adminCmd := newAdminCmd()
	for _, path := range [][]string{
		{"conflicts", "list"}, {"conflicts", "show"}, {"conflicts", "accept"},
		{"deadletter", "replay"}, {"deadletter", "discard"},
	} {
		if _, _, err := adminCmd.Find(path); err != nil {
			t.Errorf("admin command tree missing %v: %v", path, err)
		}
	}
	list := newAdminConflictsListCmd()
	if f := list.Flags().Lookup("limit"); f == nil || f.DefValue != "50" {
		t.Fatalf("conflicts list --limit = %+v, want default 50", f)
	}
	show := newAdminConflictsShowCmd()
	if f := show.Flags().Lookup("rows"); f == nil || f.DefValue != "false" {
		t.Fatalf("conflicts show --rows = %+v, want default false", f)
	}
	accept := newAdminConflictsAcceptCmd()
	if f := accept.Flags().Lookup("by"); f == nil || f.DefValue != "" {
		t.Fatalf("conflicts accept --by = %+v, want empty default", f)
	}
	for _, c := range []struct {
		name string
		run  func([]string) error
	}{
		{"show", func(a []string) error {
			cmd := newAdminConflictsShowCmd()
			cmd.SetArgs(a)
			return cmd.Execute()
		}},
		{"accept", func(a []string) error {
			cmd := newAdminConflictsAcceptCmd()
			cmd.SetArgs(a)
			return cmd.Execute()
		}},
		{"replay", func(a []string) error {
			cmd := newAdminDeadletterReplayCmd()
			cmd.SetArgs(a)
			return cmd.Execute()
		}},
		{"discard", func(a []string) error {
			cmd := newAdminDeadletterDiscardCmd()
			cmd.SetArgs(a)
			return cmd.Execute()
		}},
	} {
		err := c.run([]string{"not-an-id"})
		if err == nil || !strings.Contains(err.Error(), "invalid id") {
			t.Errorf("%s invalid id err = %v, want mention invalid id", c.name, err)
		}
	}
	replay := newAdminDeadletterReplayCmd()
	if f := replay.Flags().Lookup("by"); f == nil || f.DefValue != "" {
		t.Fatalf("deadletter replay --by = %+v", f)
	}
	discard := newAdminDeadletterDiscardCmd()
	if f := discard.Flags().Lookup("by"); f == nil || f.DefValue != "" {
		t.Fatalf("deadletter discard --by = %+v", f)
	}
}

func TestAdminConflicts_Format(t *testing.T) {
	at := time.Date(2026, 12, 16, 9, 30, 0, 0, time.UTC)
	resBy := "alice"
	res := "accepted"
	row := admin.ConflictRow{
		ID: 7, At: at, TableName: "public.customer",
		PK: json.RawMessage(`{"customer_id":"c1"}`), Origin: "store1", Decision: "local_won",
		LocalRow:   json.RawMessage(`{"name":"SECRET","updated_at":"2026-01-02T00:00:00Z","updated_by":"hub"}`),
		Incoming:   json.RawMessage(`{"name":"SECRET2","updated_at":"2026-01-01T00:00:00Z","updated_by":"store1"}`),
		Resolution: &res, ResolvedBy: &resBy,
	}
	pending := admin.ConflictRow{ID: 8, At: at, TableName: "public.customer",
		PK: json.RawMessage(`{"customer_id":"c2"}`), Origin: "store2", Decision: "incoming_won",
		LocalRow: json.RawMessage(`null`), Incoming: json.RawMessage(`{}`)}

	var lbuf bytes.Buffer
	if err := formatConflictList(&lbuf, []admin.ConflictRow{row, pending}); err != nil {
		t.Fatalf("formatConflictList: %v", err)
	}
	list := lbuf.String()
	for _, want := range []string{"7", at.Format(time.RFC3339), "public.customer", "store1", "local_won", "accepted by alice", "pending"} {
		if !strings.Contains(list, want) {
			t.Errorf("conflict list %q missing %q", list, want)
		}
	}
	if strings.Contains(list, "SECRET") {
		t.Errorf("conflict list printed row contents: %q", list)
	}

	var sbuf, ebuf bytes.Buffer
	if err := formatConflictShow(&sbuf, &ebuf, row, false); err != nil {
		t.Fatalf("formatConflictShow: %v", err)
	}
	if strings.Contains(sbuf.String(), "SECRET") {
		t.Errorf("conflict show printed row contents without --rows: %q", sbuf.String())
	}
	if !strings.Contains(sbuf.String(), "local:") || !strings.Contains(sbuf.String(), "updated_by=hub") {
		t.Errorf("conflict show missing version summary: %q", sbuf.String())
	}
	if ebuf.Len() != 0 {
		t.Errorf("conflict show without --rows wrote stderr: %q", ebuf.String())
	}
	var rbuf, rebuf bytes.Buffer
	if err := formatConflictShow(&rbuf, &rebuf, row, true); err != nil {
		t.Fatalf("formatConflictShow --rows: %v", err)
	}
	if !strings.Contains(rbuf.String(), "SECRET") || !strings.Contains(rebuf.String(), "business data") {
		t.Errorf("conflict show --rows out=%q err=%q", rbuf.String(), rebuf.String())
	}
}
