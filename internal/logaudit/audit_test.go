package logaudit

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"hubsync/internal/auth"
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

func TestAuditRedactsGeneratedTokens(t *testing.T) {
	// A valid 32-byte token can encode to base64url letters with mixed case
	// and no digit (about 1 in 2,200 real tokens). Both it and a typical token
	// with digits must not leak, embedded in a larger string or as the whole
	// value under an arbitrary key.
	cases := []struct {
		name  string
		token string
	}{
		{"letters no digit", strings.Repeat("Ab", 21) + "A"},
		{"typical", strings.Repeat("Ab0", 14) + "A"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if len(tc.token) != auth.TokenLen {
				t.Fatalf("test token has %d chars, want %d", len(tc.token), auth.TokenLen)
			}
			raw, err := base64.RawURLEncoding.DecodeString(tc.token)
			if err != nil {
				t.Fatalf("decode test token: %v", err)
			}
			tok, _, err := auth.NewToken(bytes.NewReader(raw))
			if err != nil {
				t.Fatalf("auth.NewToken: %v", err)
			}
			if tok != tc.token {
				t.Fatalf("generated token = %q, want %q", tok, tc.token)
			}
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, nil))
			Log(context.Background(), logger, "alice", "node.create", "store1",
				"note", "created with "+tok,
				"detail", tok)
			if strings.Contains(buf.String(), tok) {
				t.Errorf("audit event leaked a token-shaped value: %s", buf.String())
			}
			if !strings.Contains(buf.String(), redacted) {
				t.Errorf("audit event did not mark the token as redacted: %s", buf.String())
			}
		})
	}
}

func TestAuditKeepsOrdinaryValues(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	const batch = "0b9f6a52-6f0e-4d27-9a53-1c2d3e4f5a6b"
	const node = "store-with-a-rather-long-lowercase-node-identifier-01"
	const hexDigest = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	const hexUpper = "9F86D081884C7D659A2FEAA0C55AD015A3BF4F1B2B0B822CD15D6C15B0F00A08"
	Log(context.Background(), logger, "alice", "batch.retry", batch,
		"peer", node, "to", "2026-12-18T16:20:32Z", "path", "/v1/push/Channel/ABCdef0123456789",
		"sha256", hexDigest, "sha256_upper", hexUpper)
	for _, keep := range []string{batch, node, "2026-12-18T16:20:32Z", "/v1/push/Channel/ABCdef0123456789", hexDigest, hexUpper} {
		if !strings.Contains(buf.String(), keep) {
			t.Errorf("audit event lost %q: %s", keep, buf.String())
		}
	}
}
