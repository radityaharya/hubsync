package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestAdminNodeReloadCmd_Flags(t *testing.T) {
	adminCmd := newAdminCmd()
	sub, _, err := adminCmd.Find([]string{"node", "reload"})
	if err != nil {
		t.Fatalf("find admin node reload: %v", err)
	}
	if sub.Name() != "reload" {
		t.Errorf("subcommand = %q, want reload", sub.Name())
	}

	cmd := newAdminNodeReloadCmd()
	f := cmd.Flags().Lookup("node")
	if f == nil {
		t.Fatal("reload --node flag is not defined")
	}
	if f.DefValue != "" {
		t.Errorf("reload --node default = %q, want empty", f.DefValue)
	}
	if err := cmd.ParseFlags([]string{"--node", "store-017"}); err != nil {
		t.Fatalf("ParseFlags: %v", err)
	}
	if got, err := cmd.Flags().GetString("node"); err != nil || got != "store-017" {
		t.Errorf("reload --node = %q, %v; want store-017", got, err)
	}
	skip := cmd.Flags().Lookup("skip-outbox-drain")
	if skip == nil {
		t.Fatal("reload --skip-outbox-drain flag is not defined")
	}
	if skip.DefValue != "false" {
		t.Errorf("reload --skip-outbox-drain default = %q, want false", skip.DefValue)
	}
}

func TestAdminNodeReload_ValidationAndOutput(t *testing.T) {
	if err := validateReloadNodeFlags(""); err == nil || !strings.Contains(err.Error(), "node") {
		t.Fatalf("validateReloadNodeFlags(\"\") = %v, want error mentioning node", err)
	}
	if err := validateReloadNodeFlags("store-017"); err != nil {
		t.Fatalf("validateReloadNodeFlags(store-017) = %v, want nil", err)
	}

	var out bytes.Buffer
	if err := writeReloadNodeResult(&out, "store-017"); err != nil {
		t.Fatalf("writeReloadNodeResult: %v", err)
	}
	const want = "node store-017 set to needs_load\n"
	if out.String() != want {
		t.Errorf("output = %q, want %q", out.String(), want)
	}
}
