package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestConsoleWire_AdminConsoleCommandRegistered(t *testing.T) {
	root := newAdminCmd()
	sub, _, err := root.Find([]string{"console", "reset-password"})
	if err != nil {
		t.Fatalf("find admin console reset-password: %v", err)
	}
	if sub.Name() != "reset-password" {
		t.Fatalf("subcommand = %q, want reset-password", sub.Name())
	}
}

func TestConsoleWire_WriteResetCredentialsOnce(t *testing.T) {
	const user = "admin"
	const pass = "CANARY-reset-password-123456"
	var out bytes.Buffer
	if err := writeResetCredentials(&out, user, pass); err != nil {
		t.Fatalf("writeResetCredentials: %v", err)
	}
	got := out.String()
	if got != user+" "+pass+"\n" {
		t.Fatalf("stdout = %q, want %q", got, user+" "+pass+"\n")
	}
	if strings.Count(got, pass) != 1 {
		t.Fatalf("password printed %d times, want 1", strings.Count(got, pass))
	}
	if strings.Count(got, user) != 1 {
		t.Fatalf("username printed %d times, want 1", strings.Count(got, user))
	}
}
