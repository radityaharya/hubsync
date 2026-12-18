package wire

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

func TestWire_ErrorTable(t *testing.T) {
	// allSentinels must list every sentinel declared by this package. The
	// length check below fails if a sentinel is missing from the mapping table
	// or the table has an entry that is not in this list.
	allSentinels := []error{
		ErrBadBatch,
		ErrUnsupportedEncoding,
		ErrUnauthorized,
		ErrNodeBlocked,
		ErrNotFound,
		ErrSchemaMismatch,
		ErrReloadRequired,
		ErrTooLarge,
		ErrApplyFailed,
		ErrChannelBusy,
		ErrUnavailable,
	}
	if len(statusTable) != len(allSentinels) {
		t.Fatalf("statusTable has %d entries, want %d (one per sentinel)", len(statusTable), len(allSentinels))
	}
	for _, sentinel := range allSentinels {
		found := false
		for _, entry := range statusTable {
			if errors.Is(entry.kind, sentinel) || entry.kind == sentinel {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("sentinel %v missing from statusTable", sentinel)
		}
	}
	for _, entry := range statusTable {
		listed := false
		for _, sentinel := range allSentinels {
			if entry.kind == sentinel {
				listed = true
				break
			}
		}
		if !listed {
			t.Errorf("statusTable entry %v is not in allSentinels", entry.kind)
		}
	}

	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{name: "bad batch", err: ErrBadBatch, wantStatus: 400, wantCode: "bad_batch"},
		{name: "unsupported encoding", err: ErrUnsupportedEncoding, wantStatus: 415, wantCode: "bad_batch"},
		{name: "unauthorized", err: ErrUnauthorized, wantStatus: 401, wantCode: "unauthorized"},
		{name: "node blocked", err: ErrNodeBlocked, wantStatus: 403, wantCode: "node_blocked"},
		{name: "not found", err: ErrNotFound, wantStatus: 404, wantCode: "not_found"},
		{name: "schema mismatch", err: ErrSchemaMismatch, wantStatus: 409, wantCode: "schema_mismatch"},
		{name: "reload required", err: ErrReloadRequired, wantStatus: 409, wantCode: "reload_required"},
		{name: "too large", err: ErrTooLarge, wantStatus: 413, wantCode: "too_large"},
		{name: "apply failed", err: ErrApplyFailed, wantStatus: 422, wantCode: "apply_failed"},
		{name: "channel busy", err: ErrChannelBusy, wantStatus: 429, wantCode: "channel_busy"},
		{name: "unavailable", err: ErrUnavailable, wantStatus: 503, wantCode: "unavailable"},
		{name: "wrapped sentinel", err: fmt.Errorf("x: %w", ErrChannelBusy), wantStatus: 429, wantCode: "channel_busy"},
		{name: "wrapped bad batch", err: fmt.Errorf("verify: %w", fmt.Errorf("row 2: %w", ErrBadBatch)), wantStatus: 400, wantCode: "bad_batch"},
		{name: "errorf", err: Errorf(ErrSchemaMismatch, 30*time.Second, "column %s unknown", "x"), wantStatus: 409, wantCode: "schema_mismatch"},
		{name: "other error", err: errors.New("boom"), wantStatus: 500, wantCode: "internal"},
		{name: "nil error", err: nil, wantStatus: 500, wantCode: "internal"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			status, code := Status(tc.err)
			if status != tc.wantStatus || code != tc.wantCode {
				t.Fatalf("Status = (%d, %q), want (%d, %q)", status, code, tc.wantStatus, tc.wantCode)
			}
		})
	}
}

func TestWire_Errorf(t *testing.T) {
	e := Errorf(ErrChannelBusy, 30*time.Second, "channel %s busy", "stocktake")
	if e.Kind != ErrChannelBusy {
		t.Fatalf("Kind = %v", e.Kind)
	}
	if e.Msg != "channel stocktake busy" {
		t.Fatalf("Msg = %q", e.Msg)
	}
	if !errors.Is(e, ErrChannelBusy) {
		t.Fatal("errors.Is did not match Kind")
	}
	if e.Unwrap() != ErrChannelBusy {
		t.Fatalf("Unwrap = %v", e.Unwrap())
	}
	if !strings.Contains(e.Error(), "busy") {
		t.Fatalf("Error() = %q", e.Error())
	}
	var target *Error
	if !errors.As(error(e), &target) || target != e {
		t.Fatal("errors.As failed")
	}
	plain := &Error{Kind: ErrUnavailable}
	if plain.Error() != ErrUnavailable.Error() {
		t.Fatalf("Error() = %q, want %q", plain.Error(), ErrUnavailable.Error())
	}
	var nilErr *Error
	if nilErr.Error() == "" {
		t.Fatal("nil Error() returned empty string")
	}
	if nilErr.Unwrap() != nil {
		t.Fatal("nil Unwrap() should be nil")
	}
	empty := &Error{}
	if empty.Error() == "" {
		t.Fatal("empty Error() returned empty string")
	}
	if got := codeForKind(errors.New("other")); got != "internal" {
		t.Fatalf("codeForKind unknown = %q, want internal", got)
	}
}

func TestWire_ErrorEnvelope(t *testing.T) {
	t.Run("zero retry_after_s omitted", func(t *testing.T) {
		env := Envelope{Error: ErrorBody{Code: "bad_batch", Message: "malformed body"}}
		b, err := json.Marshal(env)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		want := `{"error":{"code":"bad_batch","message":"malformed body"}}`
		if string(b) != want {
			t.Fatalf("json = %s, want %s", b, want)
		}
		if strings.Contains(string(b), "retry_after_s") {
			t.Fatal("retry_after_s must be omitted when zero")
		}
		var got Envelope
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if got != env {
			t.Fatalf("round trip: got %+v want %+v", got, env)
		}
	})
	t.Run("nonzero retry_after_s", func(t *testing.T) {
		env := Envelope{Error: ErrorBody{Code: "channel_busy", Message: "slow down", RetryAfterS: 42}}
		b, err := json.Marshal(env)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		want := `{"error":{"code":"channel_busy","message":"slow down","retry_after_s":42}}`
		if string(b) != want {
			t.Fatalf("json = %s, want %s", b, want)
		}
		var got Envelope
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if got != env {
			t.Fatalf("round trip: got %+v want %+v", got, env)
		}
	})
}

func TestWire_WriteError(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
		wantMsg    string
		wantRetry  string
	}{
		{
			name:       "bad batch",
			err:        Errorf(ErrBadBatch, 0, "row 3: c out of range"),
			wantStatus: 400,
			wantCode:   "bad_batch",
			wantMsg:    "row 3: c out of range",
		},
		{
			name:       "channel busy with retry",
			err:        Errorf(ErrChannelBusy, 30*time.Second, "channel backlog"),
			wantStatus: 429,
			wantCode:   "channel_busy",
			wantMsg:    "channel backlog",
			wantRetry:  "30",
		},
		{
			name:       "plain sentinel",
			err:        ErrUnauthorized,
			wantStatus: 401,
			wantCode:   "unauthorized",
			wantMsg:    "unauthorized",
		},
		{
			name:       "unknown error hides details",
			err:        errors.New("SQL select * from public.sale where secret='row-content'"),
			wantStatus: 500,
			wantCode:   "internal",
			wantMsg:    "internal error",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			WriteError(rec, tc.err)
			res := rec.Result()
			defer res.Body.Close()
			if res.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, want %d", res.StatusCode, tc.wantStatus)
			}
			if ct := res.Header.Get("Content-Type"); ct != "application/json" {
				t.Fatalf("Content-Type = %q", ct)
			}
			if tc.wantRetry == "" {
				if got := res.Header.Get("Retry-After"); got != "" {
					t.Fatalf("Retry-After = %q, want empty", got)
				}
			} else if got := res.Header.Get("Retry-After"); got != tc.wantRetry {
				t.Fatalf("Retry-After = %q, want %q", got, tc.wantRetry)
			}
			body, err := readAll(res)
			if err != nil {
				t.Fatalf("read body: %v", err)
			}
			if tc.wantStatus == 500 && strings.Contains(body, "secret") {
				t.Fatalf("500 body leaked error details: %s", body)
			}
			var env Envelope
			if err := json.Unmarshal([]byte(body), &env); err != nil {
				t.Fatalf("decode body %q: %v", body, err)
			}
			if env.Error.Code != tc.wantCode || env.Error.Message != tc.wantMsg {
				t.Fatalf("envelope = %+v, want code=%q msg=%q", env.Error, tc.wantCode, tc.wantMsg)
			}
			if tc.wantRetry != "" && env.Error.RetryAfterS != 30 {
				t.Fatalf("RetryAfterS = %d, want 30", env.Error.RetryAfterS)
			}
			if tc.wantRetry == "" && env.Error.RetryAfterS != 0 {
				t.Fatalf("RetryAfterS = %d, want 0", env.Error.RetryAfterS)
			}
		})
	}
}

func readAll(res *http.Response) (string, error) {
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	return string(b), err
}

func TestWire_DecodeError(t *testing.T) {
	makeResp := func(status int, body string, headers ...string) *http.Response {
		resp := &http.Response{
			StatusCode: status,
			Header:     make(http.Header),
			Body:       http.NoBody,
		}
		if body != "" {
			resp.Body = io.NopCloser(strings.NewReader(body))
		}
		for i := 0; i+1 < len(headers); i += 2 {
			resp.Header.Set(headers[i], headers[i+1])
		}
		return resp
	}
	tests := []struct {
		name        string
		resp        *http.Response
		wantNil     bool
		wantKind    error
		wantMsg     string
		wantRetry   time.Duration
		wantUnknown bool
	}{
		{
			name:    "success is nil",
			resp:    makeResp(200, `{}`),
			wantNil: true,
		},
		{
			name:     "bad batch 400",
			resp:     makeResp(400, `{"error":{"code":"bad_batch","message":"row count mismatch"}}`),
			wantKind: ErrBadBatch,
			wantMsg:  "row count mismatch",
		},
		{
			name:     "unsupported encoding 415",
			resp:     makeResp(415, `{"error":{"code":"bad_batch","message":"unsupported encoding"}}`),
			wantKind: ErrUnsupportedEncoding,
			wantMsg:  "unsupported encoding",
		},
		{
			name:      "channel busy with retry",
			resp:      makeResp(429, `{"error":{"code":"channel_busy","message":"later","retry_after_s":15}}`),
			wantKind:  ErrChannelBusy,
			wantMsg:   "later",
			wantRetry: 15 * time.Second,
		},
		{
			name:      "retry-after header fallback",
			resp:      makeResp(503, `{"error":{"code":"unavailable","message":"draining"}}`, "Retry-After", "7"),
			wantKind:  ErrUnavailable,
			wantMsg:   "draining",
			wantRetry: 7 * time.Second,
		},
		{
			name:     "reload required 409",
			resp:     makeResp(409, `{"error":{"code":"reload_required","message":"run load"}}`),
			wantKind: ErrReloadRequired,
			wantMsg:  "run load",
		},
		{
			name:     "unknown code 4xx",
			resp:     makeResp(418, `{"error":{"code":"teapot","message":"short"}}`),
			wantKind: ErrUnavailable,
			wantMsg:  "short",
		},
		{
			name:     "unknown code 5xx",
			resp:     makeResp(502, `{"error":{"code":"proxy_weird","message":"upstream"}}`),
			wantKind: ErrUnavailable,
			wantMsg:  "upstream",
		},
		{
			name:     "invalid json body 400",
			resp:     makeResp(400, `not json at all`),
			wantKind: ErrUnavailable,
			wantMsg:  "unavailable",
		},
		{
			name:     "empty body 503",
			resp:     makeResp(503, ``),
			wantKind: ErrUnavailable,
			wantMsg:  "unavailable",
		},
		{
			name:     "plain http request to a TLS port",
			resp:     makeResp(400, "Client sent an HTTP request to an HTTPS server.\n"),
			wantKind: ErrUnavailable,
			wantMsg:  "unavailable: the hub speaks TLS on this port; use an https:// hub_url",
		},
		{
			name:     "known code with unknown status",
			resp:     makeResp(500, `{"error":{"code":"schema_mismatch","message":"col"}}`),
			wantKind: ErrSchemaMismatch,
			wantMsg:  "col",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := DecodeError(tc.resp)
			if tc.wantNil {
				if err != nil {
					t.Fatalf("DecodeError = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatal("expected error")
			}
			if !errors.Is(err, tc.wantKind) {
				t.Fatalf("error %v does not match kind %v", err, tc.wantKind)
			}
			var we *Error
			if !errors.As(err, &we) {
				t.Fatalf("error %T is not *Error", err)
			}
			if we.Msg != tc.wantMsg {
				t.Fatalf("Msg = %q, want %q", we.Msg, tc.wantMsg)
			}
			if we.RetryAfter != tc.wantRetry {
				t.Fatalf("RetryAfter = %v, want %v", we.RetryAfter, tc.wantRetry)
			}
			if status, _ := Status(err); status == 0 {
				t.Fatal("Status returned zero")
			}
		})
	}
}

// A TLS server answers a plain request and closes with the request body
// unread, so the client can read the 400 text and then get a reset.
func TestWire_DecodeError_PlainToTLSPortWithReset(t *testing.T) {
	body := io.MultiReader(
		strings.NewReader("Client sent an HTTP request to an HTTPS server.\n"),
		iotest.ErrReader(errors.New("read: connection reset by peer")),
	)
	resp := &http.Response{StatusCode: 400, Header: make(http.Header), Body: io.NopCloser(body)}
	err := DecodeError(resp)
	var we *Error
	if !errors.As(err, &we) {
		t.Fatalf("error %T is not *Error", err)
	}
	if want := "unavailable: the hub speaks TLS on this port; use an https:// hub_url"; we.Msg != want {
		t.Fatalf("Msg = %q, want %q", we.Msg, want)
	}
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("error %v does not match ErrUnavailable", err)
	}
}

func TestWire_DecodeError_ProxyStatus(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		body       string
		wantKind   error
		wantStatus int
		wantCode   string
	}{
		{name: "408 request timeout no envelope", status: 408, body: ``, wantKind: ErrUnavailable, wantStatus: 503, wantCode: "unavailable"},
		{name: "405 method not allowed html", status: 405, body: `<html>method not allowed</html>`, wantKind: ErrUnavailable, wantStatus: 503, wantCode: "unavailable"},
		{name: "502 bad gateway no envelope", status: 502, body: ``, wantKind: ErrUnavailable, wantStatus: 503, wantCode: "unavailable"},
		{name: "504 gateway timeout no envelope", status: 504, body: `{"error":{"code":"unknown_proxy","message":"x"}}`, wantKind: ErrUnavailable, wantStatus: 503, wantCode: "unavailable"},
		{name: "bare 413", status: 413, body: ``, wantKind: ErrTooLarge, wantStatus: 413, wantCode: "too_large"},
		{name: "413 html proxy body", status: 413, body: `<html>too large</html>`, wantKind: ErrTooLarge, wantStatus: 413, wantCode: "too_large"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{
				StatusCode: tc.status,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(tc.body)),
			}
			err := DecodeError(resp)
			if err == nil {
				t.Fatal("expected error")
			}
			if !errors.Is(err, tc.wantKind) {
				t.Fatalf("DecodeError = %v, want kind %v", err, tc.wantKind)
			}
			if errors.Is(err, ErrBadBatch) {
				t.Fatalf("proxy status %d must not become ErrBadBatch", tc.status)
			}
			status, code := Status(err)
			if status != tc.wantStatus || code != tc.wantCode {
				t.Fatalf("Status = (%d, %q), want (%d, %q)", status, code, tc.wantStatus, tc.wantCode)
			}
		})
	}
}

// TestWire_WriteError_DecodeError_RoundTrip checks every mapped sentinel
// survives a WriteError -> DecodeError round trip.
func TestWire_WriteError_DecodeError_RoundTrip(t *testing.T) {
	kinds := []error{
		ErrBadBatch, ErrUnsupportedEncoding, ErrUnauthorized, ErrNodeBlocked,
		ErrNotFound, ErrSchemaMismatch, ErrReloadRequired, ErrTooLarge,
		ErrApplyFailed, ErrChannelBusy, ErrUnavailable,
	}
	for _, kind := range kinds {
		t.Run(kind.Error(), func(t *testing.T) {
			rec := httptest.NewRecorder()
			WriteError(rec, Errorf(kind, 5*time.Second, "detail for %s", kind.Error()))
			res := rec.Result()
			got := DecodeError(res)
			if !errors.Is(got, kind) {
				t.Fatalf("DecodeError returned %v, want kind %v", got, kind)
			}
			var we *Error
			if errors.As(got, &we); we.RetryAfter != 5*time.Second {
				t.Fatalf("RetryAfter = %v, want 5s", we.RetryAfter)
			}
		})
	}
}
