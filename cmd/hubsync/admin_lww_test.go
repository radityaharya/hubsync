package main

import (
	"bytes"
	"strings"
	"testing"

	"hubsync/internal/admin"
)

func TestAdminLWWCmd_TreeAndFlags(t *testing.T) {
	adminCmd := newAdminCmd()
	sub, _, err := adminCmd.Find([]string{"lww", "purge-tombstones"})
	if err != nil {
		t.Fatalf("find admin lww purge-tombstones: %v", err)
	}
	if sub.Name() != "purge-tombstones" {
		t.Fatalf("subcommand = %q, want purge-tombstones", sub.Name())
	}
	purge := newAdminLWWPurgeTombstonesCmd()
	for name, want := range map[string]string{
		"older-than": "0s",
		"confirm":    "false",
		"by":         "",
	} {
		f := purge.Flags().Lookup(name)
		if f == nil {
			t.Fatalf("flag --%s is not defined", name)
		}
		if f.DefValue != want {
			t.Errorf("flag --%s default = %q, want %q", name, f.DefValue, want)
		}
	}
	if _, _, err := runUnitCoverCmd(t, "", purge); err == nil || !strings.Contains(err.Error(), "--older-than") {
		t.Fatalf("missing --older-than err = %v, want error naming --older-than", err)
	}
}

func TestAdminLWWPurge_Output(t *testing.T) {
	res := admin.PurgeTombstonesResult{
		Scanned: 3, WouldDelete: 1, Deleted: 1, Refused: 2,
		Refusals: map[string]int{"peer_unacked:store2": 1, "delete_commit_not_retained": 1},
	}
	var dry, applied bytes.Buffer
	if err := writePurgeTombstonesResult(&dry, res, false); err != nil {
		t.Fatalf("dry output: %v", err)
	}
	if !strings.Contains(dry.String(), "dry run") || !strings.Contains(dry.String(), "would purge 1") ||
		!strings.Contains(dry.String(), "--confirm") || !strings.Contains(dry.String(), "peer_unacked:store2") {
		t.Errorf("dry output = %q", dry.String())
	}
	if err := writePurgeTombstonesResult(&applied, res, true); err != nil {
		t.Fatalf("applied output: %v", err)
	}
	if !strings.Contains(applied.String(), "purged 1") || strings.Contains(applied.String(), "dry run") {
		t.Errorf("applied output = %q", applied.String())
	}
}
