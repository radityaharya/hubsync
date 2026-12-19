package wire

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Protocol error sentinels. Their HTTP mapping lives in statusTable below and
// nowhere else.
var (
	ErrBadBatch            = errors.New("bad_batch")
	ErrUnauthorized        = errors.New("unauthorized")
	ErrNodeBlocked         = errors.New("node_blocked")
	ErrSchemaMismatch      = errors.New("schema_mismatch")
	ErrReloadRequired      = errors.New("reload_required")
	ErrTooLarge            = errors.New("too_large")
	ErrApplyFailed         = errors.New("apply_failed")
	ErrChannelBusy         = errors.New("channel_busy")
	ErrUnavailable         = errors.New("unavailable")
	ErrUnsupportedEncoding = errors.New("unsupported_encoding") // maps to bad_batch/415
	ErrNotFound            = errors.New("not_found")            // routing 404, not in spec table
)

// ErrorBody is the error object of the wire error envelope.
type ErrorBody struct {
	Code        string `json:"code"`
	Message     string `json:"message"`
	RetryAfterS int    `json:"retry_after_s,omitempty"`
}

// Envelope is the JSON body returned for every non-2xx protocol response.
type Envelope struct {
	Error ErrorBody `json:"error"`
}

// Error carries a sentinel plus an optional retry hint. Is() matches its Kind.
type Error struct {
	Kind       error
	Msg        string
	RetryAfter time.Duration
}

func (e *Error) Error() string {
	if e == nil {
		return "wire: nil error"
	}
	if e.Msg != "" {
		return e.Msg
	}
	if e.Kind != nil {
		return e.Kind.Error()
	}
	return "wire: error"
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Kind
}

// Errorf builds an *Error with the given sentinel, retry hint and message.
func Errorf(kind error, retryAfter time.Duration, format string, args ...any) *Error {
	return &Error{Kind: kind, Msg: fmt.Sprintf(format, args...), RetryAfter: retryAfter}
}

type statusEntry struct {
	kind   error
	status int
	code   string
}

// statusTable is the single mapping from protocol sentinels to HTTP status
// and envelope code.
var statusTable = []statusEntry{
	{ErrBadBatch, http.StatusBadRequest, "bad_batch"},
	{ErrUnsupportedEncoding, http.StatusUnsupportedMediaType, "bad_batch"},
	{ErrUnauthorized, http.StatusUnauthorized, "unauthorized"},
	{ErrNodeBlocked, http.StatusForbidden, "node_blocked"},
	{ErrNotFound, http.StatusNotFound, "not_found"},
	{ErrSchemaMismatch, http.StatusConflict, "schema_mismatch"},
	{ErrReloadRequired, http.StatusConflict, "reload_required"},
	{ErrTooLarge, http.StatusRequestEntityTooLarge, "too_large"},
	{ErrApplyFailed, http.StatusUnprocessableEntity, "apply_failed"},
	{ErrChannelBusy, http.StatusTooManyRequests, "channel_busy"},
	{ErrUnavailable, http.StatusServiceUnavailable, "unavailable"},
}

// Status maps any error to (HTTP status, envelope code). Unmatched errors
// map to 500 "internal".
func Status(err error) (int, string) {
	if err != nil {
		for _, entry := range statusTable {
			if errors.Is(err, entry.kind) {
				return entry.status, entry.code
			}
		}
	}
	return http.StatusInternalServerError, "internal"
}

// WriteError writes the JSON error envelope. For 500 the message is always
// "internal error", never err.Error(). Retry-After is set when RetryAfter>0.
func WriteError(w http.ResponseWriter, err error) {
	status, code := Status(err)

	var msg string
	var retry time.Duration
	var we *Error
	if errors.As(err, &we) {
		msg = we.Msg
		retry = we.RetryAfter
	}
	if status == http.StatusInternalServerError {
		msg = "internal error"
		retry = 0
	} else if msg == "" {
		if err != nil {
			msg = err.Error()
		} else {
			msg = code
		}
	}

	secs := 0
	if retry > 0 {
		secs = int(math.Ceil(retry.Seconds()))
		if secs < 1 {
			secs = 1
		}
	}

	w.Header().Set("Content-Type", "application/json")
	if secs > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(secs))
	}
	w.WriteHeader(status)

	body := Envelope{Error: ErrorBody{Code: code, Message: msg, RetryAfterS: secs}}
	b, mErr := json.Marshal(body)
	if mErr != nil {
		b = []byte(`{"error":{"code":"internal","message":"internal error"}}`)
	}
	_, _ = w.Write(b)
}

const maxErrorBody = 64 << 10

// plainToTLSMarker is the body net/http answers with (status 400, plain text)
// when a client speaks plain HTTP to a TLS listener.
const plainToTLSMarker = "Client sent an HTTP request to an HTTPS server"

// DecodeError turns a non-2xx HTTP response into an *Error with the matching
// sentinel Kind. Unknown codes map to ErrUnavailable (except HTTP 413, which
// maps to ErrTooLarge).
func DecodeError(resp *http.Response) error {
	if resp == nil {
		return Errorf(ErrUnavailable, 0, "unavailable")
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	var body Envelope
	tlsPort := false
	if resp.Body != nil {
		// ReadAll returns what it read even on error. A TLS server answers a
		// plain request and closes with the request body unread, so the client
		// can see the 400 text followed by a connection reset.
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		if len(raw) > 0 {
			var decodeErr error
			if readErr == nil {
				decodeErr = json.NewDecoder(bytes.NewReader(raw)).Decode(&body)
			}
			if readErr != nil || decodeErr != nil {
				body = Envelope{}
				tlsPort = resp.StatusCode == http.StatusBadRequest && bytes.Contains(raw, []byte(plainToTLSMarker))
			}
		}
	}

	kind := errorKindFor(resp.StatusCode, body.Error.Code)
	msg := body.Error.Message
	if tlsPort {
		msg = "unavailable: the hub speaks TLS on this port; use an https:// hub_url"
	}
	if msg == "" {
		if body.Error.Code != "" {
			msg = body.Error.Code
		} else {
			msg = codeForKind(kind)
		}
	}

	retry := retryAfterDuration(int64(body.Error.RetryAfterS))
	if retry < 0 {
		retry = 0
	}
	if retry <= 0 && resp.Header != nil {
		if h := strings.TrimSpace(resp.Header.Get("Retry-After")); h != "" {
			if secs, err := strconv.ParseInt(h, 10, 64); err == nil && secs > 0 {
				retry = retryAfterDuration(secs)
			}
		}
	}

	return &Error{Kind: kind, Msg: msg, RetryAfter: retry}
}

// retryAfterDuration converts a peer supplied number of seconds to a Duration.
// The peer is untrusted: a value too large for a Duration saturates instead of
// overflowing to a negative duration.
func retryAfterDuration(secs int64) time.Duration {
	const maxSecs = int64(math.MaxInt64 / int64(time.Second))
	if secs > maxSecs {
		return time.Duration(maxSecs) * time.Second
	}
	return time.Duration(secs) * time.Second
}

func errorKindFor(status int, code string) error {
	if code != "" {
		for _, entry := range statusTable {
			if entry.code == code && entry.status == status {
				return entry.kind
			}
		}
		for _, entry := range statusTable {
			if entry.code == code {
				return entry.kind
			}
		}
	}
	// A missing or unknown envelope code is not evidence that our batch was
	// bad: proxied 4xx responses (408, 405, ...) must not fail a good batch.
	if status == http.StatusRequestEntityTooLarge {
		return ErrTooLarge
	}
	return ErrUnavailable
}

func codeForKind(kind error) string {
	for _, entry := range statusTable {
		if entry.kind == kind {
			return entry.code
		}
	}
	return "internal"
}
