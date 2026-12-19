package logaudit

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestAuditEventFieldsAndSecretFiltering(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	Log(context.Background(), logger, "alice", "node.token.rotate", "store1",
		"config_version", 7,
		"password", "CANARY-PASSWORD",
		"api_token", "CANARY-TOKEN",
		"secret_key", "CANARY-SECRET",
		"note", "line1\nline2")
	var rec map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &rec); err != nil {
		t.Fatalf("log is not JSON: %v: %s", err, buf.String())
	}
	if rec["msg"] != EventMessage {
		t.Errorf("msg = %v, want %q", rec["msg"], EventMessage)
	}
	if rec["audit"] != true || rec["actor"] != "alice" || rec["action"] != "node.token.rotate" || rec["target"] != "store1" {
		t.Errorf("audit fields = %v", rec)
	}
	if rec["config_version"] != float64(7) {
		t.Errorf("config_version = %v, want 7", rec["config_version"])
	}
	for _, secret := range []string{"CANARY-PASSWORD", "CANARY-TOKEN", "CANARY-SECRET"} {
		if strings.Contains(buf.String(), secret) {
			t.Errorf("audit event leaked %q: %s", secret, buf.String())
		}
	}
	raw := buf.String()
	if strings.Contains(raw, "\\n") || strings.Contains(raw, "line1\nline2") {
		t.Errorf("control characters not sanitized: %s", raw)
	}
	if rec["note"] != "line1 line2" {
		t.Errorf("note = %v, want sanitized single line", rec["note"])
	}
}

func TestAuditSanitizeFieldTruncates(t *testing.T) {
	long := strings.Repeat("x", maxAuditFieldRunes+10)
	got := SanitizeField(long)
	if len(got) <= maxAuditFieldRunes || !strings.HasSuffix(got, "...") {
		t.Errorf("SanitizeField long = len %d suffix %q", len(got), got[len(got)-3:])
	}
	if got := SanitizeField(" a\tb\nc "); got != "a b c" {
		t.Errorf("SanitizeField = %q, want a b c", got)
	}
}

func TestAuditRedactsTokenShapedValues(t *testing.T) {
	// A token passed under an innocent key must not reach the log.
	const tok = "q3Zr8KfV1mXw0pLbN7sYtHcDgJ2uEoAiR5vWxBk9MnS"
	if len(tok) != 43 {
		t.Fatalf("test token has %d chars, want 43", len(tok))
	}
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	Log(context.Background(), logger, "alice", "node.create", "store1",
		"note", "created with "+tok,
		"detail", tok)
	if strings.Contains(buf.String(), tok) {
		t.Errorf("audit event leaked a token-shaped value: %s", buf.String())
	}
}

func TestAuditKeepsOrdinaryValues(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	const batch = "0b9f6a52-6f0e-4d27-9a53-1c2d3e4f5a6b"
	const node = "store-with-a-rather-long-lowercase-node-identifier-01"
	Log(context.Background(), logger, "alice", "batch.retry", batch,
		"peer", node, "to", "2026-12-18T16:20:32Z", "path", "/v1/push/Channel/ABCdef0123456789")
	for _, keep := range []string{batch, node, "2026-12-18T16:20:32Z", "/v1/push/Channel/ABCdef0123456789"} {
		if !strings.Contains(buf.String(), keep) {
			t.Errorf("audit event lost %q: %s", keep, buf.String())
		}
	}
}
