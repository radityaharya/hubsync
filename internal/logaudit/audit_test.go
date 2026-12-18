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
