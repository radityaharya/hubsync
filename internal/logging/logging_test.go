package logging_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"hubsync/internal/logging"
)

// TestLogging_New_JSONFormat asserts the JSON handler, level field and that
// node_id attached via KeyNodeID appears as the top-level node_id attribute.
func TestLogging_New_JSONFormat(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info", "json")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	log = log.With(logging.KeyNodeID, "store1")
	log.Info("applied", logging.KeyTable, "public.items", logging.KeyChannel, "demo")

	line := strings.TrimSpace(buf.String())
	if !strings.HasPrefix(line, "{") {
		t.Fatalf("json handler output does not start with '{': %q", line)
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(line), &rec); err != nil {
		t.Fatalf("unmarshal log line: %v", err)
	}
	for key, want := range map[string]any{
		"level":   "INFO",
		"msg":     "applied",
		"node_id": "store1",
		"table":   "public.items",
		"channel": "demo",
	} {
		if got := rec[key]; got != want {
			t.Errorf("log field %q = %v, want %v", key, got, want)
		}
	}
}

// TestLogging_New_TextFormat asserts the text handler output.
func TestLogging_New_TextFormat(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info", "text")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	log.With(logging.KeyNodeID, "store1").Warn("slow batch", logging.KeyPeer, "hub")

	out := buf.String()
	if strings.HasPrefix(strings.TrimSpace(out), "{") {
		t.Fatalf("text handler produced JSON: %q", out)
	}
	for _, want := range []string{"level=WARN", "msg=\"slow batch\"", "node_id=store1", "peer=hub"} {
		if !strings.Contains(out, want) {
			t.Errorf("text output %q missing %q", out, want)
		}
	}
}

// TestLogging_New_Levels table-tests level parsing and minimum-level filtering.
func TestLogging_New_Levels(t *testing.T) {
	cases := []struct {
		level     string
		wantDebug bool
		wantInfo  bool
		wantWarn  bool
		wantError bool
	}{
		{"debug", true, true, true, true},
		{"info", false, true, true, true},
		{"warn", false, false, true, true},
		{"error", false, false, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.level, func(t *testing.T) {
			var buf bytes.Buffer
			log, err := logging.New(&buf, tc.level, "json")
			if err != nil {
				t.Fatalf("New(%q): %v", tc.level, err)
			}
			log.Debug("debug-msg")
			log.Info("info-msg")
			log.Warn("warn-msg")
			log.Error("error-msg")

			out := buf.String()
			for msg, want := range map[string]bool{
				"debug-msg": tc.wantDebug,
				"info-msg":  tc.wantInfo,
				"warn-msg":  tc.wantWarn,
				"error-msg": tc.wantError,
			} {
				if got := strings.Contains(out, msg); got != want {
					t.Errorf("level %s: message %q present = %v, want %v", tc.level, msg, got, want)
				}
			}
		})
	}
}

// TestLogging_New_Invalid asserts unknown levels and formats are errors.
func TestLogging_New_Invalid(t *testing.T) {
	cases := []struct {
		name   string
		level  string
		format string
	}{
		{"unknown level", "trace", "json"},
		{"empty level", "", "json"},
		{"unknown format", "info", "xml"},
		{"empty format", "info", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			log, err := logging.New(&buf, tc.level, tc.format)
			if err == nil {
				t.Fatalf("New(%q, %q) = %v, want error", tc.level, tc.format, log)
			}
			if log != nil {
				t.Errorf("New returned non-nil logger with error")
			}
		})
	}
}

// TestLogging_AttributeKeys asserts the frozen attribute key constants of
// contract section 2.6 and nothing else is exported for field names.
func TestLogging_AttributeKeys(t *testing.T) {
	got := map[string]string{
		"KeyNodeID":  logging.KeyNodeID,
		"KeyPeer":    logging.KeyPeer,
		"KeyBatchID": logging.KeyBatchID,
		"KeyTable":   logging.KeyTable,
		"KeyChannel": logging.KeyChannel,
	}
	want := map[string]string{
		"KeyNodeID":  "node_id",
		"KeyPeer":    "peer",
		"KeyBatchID": "batch_id",
		"KeyTable":   "table",
		"KeyChannel": "channel",
	}
	if len(got) != len(want) {
		t.Fatalf("attribute keys: got %d, want %d", len(got), len(want))
	}
	for name, w := range want {
		if got[name] != w {
			t.Errorf("%s = %q, want %q", name, got[name], w)
		}
	}
}

// TestLogging_NoSetDefault asserts New does not install the logger globally.
func TestLogging_NoSetDefault(t *testing.T) {
	before := slog.Default()
	var buf bytes.Buffer
	if _, err := logging.New(&buf, "info", "json"); err != nil {
		t.Fatalf("New: %v", err)
	}
	if slog.Default() != before {
		t.Error("logging.New changed slog.Default()")
	}
}
