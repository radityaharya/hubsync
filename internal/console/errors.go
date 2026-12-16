package console

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"hubsync/internal/console/dto"
)

// badRequestError carries a client-facing message and matches dto.ErrInvalid.
type badRequestError struct {
	msg string
}

func (e *badRequestError) Error() string { return e.msg }
func (e *badRequestError) Unwrap() error { return dto.ErrInvalid }

type errorMapping struct {
	status     int
	code       string
	message    string
	retryAfter time.Duration
}

// classifyError is the single mapping from sentinels to HTTP status, envelope
// code and message.
func (s *server) classifyError(r *http.Request, err error) errorMapping {
	switch {
	case errors.Is(err, dto.ErrNotFound):
		return errorMapping{status: http.StatusNotFound, code: "not_found", message: "not found"}
	case errors.Is(err, dto.ErrInvalid):
		msg := "invalid input"
		var be *badRequestError
		if errors.As(err, &be) {
			msg = be.msg
		}
		return errorMapping{status: http.StatusBadRequest, code: "bad_request", message: msg}
	case errors.Is(err, dto.ErrConfirm):
		return errorMapping{status: http.StatusConflict, code: "conflict", message: "confirm"}
	case errors.Is(err, dto.ErrConflict):
		return errorMapping{status: http.StatusConflict, code: "conflict", message: "conflict"}
	case errors.Is(err, dto.ErrUnauthorized):
		return errorMapping{status: http.StatusUnauthorized, code: "unauthorized", message: "unauthorized"}
	case errors.Is(err, dto.ErrThrottled):
		var retry time.Duration
		if ra, ok := s.deps.Auth.(interface {
			RetryAfter(*http.Request) time.Duration
		}); ok {
			retry = ra.RetryAfter(r)
		}
		return errorMapping{status: http.StatusTooManyRequests, code: "busy", message: "too many attempts", retryAfter: retry}
	default:
		return errorMapping{status: http.StatusInternalServerError, code: "internal", message: "internal error"}
	}
}

func (s *server) writeError(w http.ResponseWriter, r *http.Request, err error) {
	m := s.classifyError(r, err)
	if m.status == http.StatusInternalServerError {
		id := ""
		if info := requestInfoFrom(r); info != nil {
			id = info.id
		}
		s.log.Error("console request failed",
			"request_id", id,
			"error", err,
			"method", r.Method,
			"path", r.URL.Path,
		)
		m.message = "internal error"
		m.retryAfter = 0
	}
	s.writeErrorBody(w, r, m.status, m.code, m.message, m.retryAfter)
}

func (s *server) writeErrorBody(w http.ResponseWriter, r *http.Request, status int, code, message string, retry time.Duration) {
	secs := 0
	if retry > 0 {
		secs = int(math.Ceil(retry.Seconds()))
		if secs < 1 {
			secs = 1
		}
	}
	var body dto.ErrorBody
	body.Error.Code = code
	body.Error.Message = message
	b, err := json.Marshal(body)
	if err != nil {
		b = []byte(`{"error":{"code":"internal","message":"internal error"}}`)
		status = http.StatusInternalServerError
		secs = 0
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if secs > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(secs))
	}
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write(b)
	}
}

func (s *server) writeJSON(w http.ResponseWriter, r *http.Request, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		s.writeError(w, r, fmt.Errorf("encode response: %w", err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write(b)
	}
}

func (s *server) writeNoContent(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) decodeJSON(w http.ResponseWriter, r *http.Request, dst any, required bool) error {
	body := http.MaxBytesReader(w, r.Body, s.maxBody)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return s.decodeError(err, required)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		if err == nil {
			return &badRequestError{msg: "invalid JSON: multiple JSON values"}
		}
		return s.decodeError(err, false)
	}
	return nil
}

func (s *server) decodeError(err error, required bool) error {
	var mbe *http.MaxBytesError
	if errors.As(err, &mbe) {
		return &badRequestError{msg: fmt.Sprintf("request body too large (max %d bytes)", s.maxBody)}
	}
	if errors.Is(err, io.EOF) {
		if required {
			return &badRequestError{msg: "request body is required"}
		}
		return nil
	}
	// encoding/json messages name Go types and echo attacker-chosen keys, so
	// the client only ever gets a fixed message (plus the JSON field name,
	// which comes from our own struct tags).
	var ute *json.UnmarshalTypeError
	switch {
	case errors.As(err, &ute):
		if ute.Field != "" && len(ute.Field) <= 64 {
			return &badRequestError{msg: fmt.Sprintf("invalid JSON: field %q has the wrong type", ute.Field)}
		}
		return &badRequestError{msg: "invalid JSON: wrong type"}
	case strings.HasPrefix(err.Error(), "json: unknown field"):
		return &badRequestError{msg: "invalid JSON: unknown field"}
	default:
		return &badRequestError{msg: "invalid JSON"}
	}
}
