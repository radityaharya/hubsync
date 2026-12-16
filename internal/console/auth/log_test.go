package auth

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestConsoleAuth_LogInitial(t *testing.T) {
	const pw = "AbCdEfGhJkMnPqRsTuVw"
	c := Created{Username: "admin", Password: pw, Created: true}

	var logBuf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	var plain bytes.Buffer
	LogInitial(log, &plain, c)

	wantPlain := "hubsync console: initial login admin / " + pw + " (change it after first login)\n"
	if got := plain.String(); got != wantPlain {
		t.Fatalf("plain line = %q, want %q", got, wantPlain)
	}

	var rec map[string]any
	if err := json.Unmarshal(logBuf.Bytes(), &rec); err != nil {
		t.Fatalf("log line is not JSON: %v (%q)", err, logBuf.String())
	}
	if rec["level"] != "WARN" {
		t.Fatalf("log level = %v, want WARN", rec["level"])
	}
	if rec["msg"] != "console: initial credentials generated" {
		t.Fatalf("log msg = %v", rec["msg"])
	}
	if rec["username"] != "admin" || rec["password"] != pw {
		t.Fatalf("log attrs = username %v password %v, want admin/%s", rec["username"], rec["password"], pw)
	}
}

func TestConsoleAuth_LogInitial_NotCreated(t *testing.T) {
	var logBuf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logBuf, nil))
	var plain bytes.Buffer
	LogInitial(log, &plain, Created{})
	if logBuf.Len() != 0 {
		t.Fatalf("log output = %q, want none when not created", logBuf.String())
	}
	if plain.Len() != 0 {
		t.Fatalf("plain output = %q, want none when not created", plain.String())
	}
	if strings.Contains(logBuf.String(), "password") {
		t.Fatal("unexpected password in log")
	}
}
