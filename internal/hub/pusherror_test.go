package hub

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"hubsync/internal/wire"
)

func TestD037_SanitizePushError(t *testing.T) {
	cases := []struct {
		name    string
		in      string
		want    string
		notWant []string
	}{
		{"plain", "apply: apply_failed: postgres 23514", "apply: apply_failed: postgres 23514", nil},
		{"quoted value", `apply: failed on 'Jane O''Brien' here`, "apply: failed on '?' here", []string{"Jane", "Brien"}},
		{"key value", "Key (id)=(42) already exists", "Key (id)=(?) already exists", []string{"42"}},
		{"pk tail", `LWW table public.sale: hard delete for pk {"id":7,"email":"a@b.c"}`, "LWW table public.sale: hard delete for pk ?", []string{"a@b.c", "7"}},
		{"control chars", "line one\nline\ttwo\x00end", "line one line two end", []string{"\n", "\x00"}},
		{"uuid", "batch 0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f failed", "batch <uuid> failed", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := sanitizePushError(tc.in)
			if got != tc.want {
				t.Fatalf("sanitizePushError(%q) = %q, want %q", tc.in, got, tc.want)
			}
			for _, bad := range tc.notWant {
				if strings.Contains(got, bad) {
					t.Fatalf("%q leaked %q", got, bad)
				}
			}
		})
	}
	long := sanitizePushError(strings.Repeat("é", 1000))
	if n := len([]rune(long)); n != maxPushErrorRunes {
		t.Fatalf("truncated to %d runes, want %d", n, maxPushErrorRunes)
	}
}

func TestD037_PushOutcome(t *testing.T) {
	env := func(code, msg string) []byte {
		b, _ := json.Marshal(wire.Envelope{Error: wire.ErrorBody{Code: code, Message: msg}})
		return b
	}
	cases := []struct {
		name     string
		status   int
		body     []byte
		wantKind pushOutcomeKind
		wantCode string
		wantMsg  string
	}{
		{"applied", http.StatusOK, nil, pushOK, "", ""},
		{"apply failed", http.StatusUnprocessableEntity, env("apply_failed", "apply: apply_failed: postgres 23514"), pushRejected, "apply_failed", "apply: apply_failed: postgres 23514"},
		{"too large", http.StatusRequestEntityTooLarge, env("too_large", "batch body too large"), pushRejected, "too_large", "batch body too large"},
		{"bad batch", http.StatusBadRequest, env("bad_batch", "row_count mismatch"), pushRejected, "bad_batch", "row_count mismatch"},
		{"busy is not a rejection", http.StatusTooManyRequests, env("channel_busy", "channel busy"), pushIgnore, "", ""},
		{"unavailable is not a rejection", http.StatusServiceUnavailable, env("unavailable", "unavailable"), pushIgnore, "", ""},
		{"schema mismatch is not a rejection", http.StatusConflict, env("schema_mismatch", "x"), pushIgnore, "", ""},
		{"unauthorized is not a rejection", http.StatusUnauthorized, env("unauthorized", "x"), pushIgnore, "", ""},
		{"garbage body keeps the code from the status", http.StatusUnprocessableEntity, []byte("nope"), pushRejected, "apply_failed", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kind, code, msg := classifyPushOutcome(tc.status, tc.body)
			if kind != tc.wantKind || code != tc.wantCode || msg != tc.wantMsg {
				t.Fatalf("classifyPushOutcome = (%v, %q, %q), want (%v, %q, %q)",
					kind, code, msg, tc.wantKind, tc.wantCode, tc.wantMsg)
			}
		})
	}
}

func TestD037_PushErrorRecordJSON(t *testing.T) {
	at := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	raw := pushErrorPayload(at, "trading", "apply_failed", "apply: apply_failed: postgres 23514")
	var got struct {
		At      time.Time `json:"at"`
		Code    string    `json:"code"`
		Message string    `json:"message"`
		Channel string    `json:"channel"`
	}
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	if !got.At.Equal(at) || got.Code != "apply_failed" || got.Channel != "trading" || !strings.Contains(got.Message, "23514") {
		t.Fatalf("record = %s", raw)
	}
	if want := `"channel":"trading"`; !strings.Contains(raw, want) {
		t.Fatalf("record lacks %s: %s", want, raw)
	}
}

func TestD037_PushErrorPayloadDropsInvalidChannel(t *testing.T) {
	at := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	bad := []string{
		"",
		"BAD",
		"trading\ninjected",
		"a b",
		"trading'; DROP TABLE hs_meta;--",
		"<script>alert(1)</script>",
		"1trading",
		strings.Repeat("a", 32),
	}
	for _, ch := range bad {
		raw := pushErrorPayload(at, ch, "bad_batch", "invalid channel")
		var got struct {
			Channel string `json:"channel"`
		}
		if err := json.Unmarshal([]byte(raw), &got); err != nil {
			t.Fatalf("decode %s: %v", raw, err)
		}
		if got.Channel != "" || strings.Contains(raw, `"channel"`) {
			t.Errorf("pushErrorPayload(%q) kept channel field: %s", ch, raw)
		}
	}
	valid := "a" + strings.Repeat("b", 30)
	raw := pushErrorPayload(at, valid, "apply_failed", "boom")
	if !strings.Contains(raw, `"channel":"`+valid+`"`) {
		t.Fatalf("valid channel %q dropped: %s", valid, raw)
	}
}
