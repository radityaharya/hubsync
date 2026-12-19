package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"time"
	"unicode"

	"hubsync/internal/logging"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

// D-037 item 4: the hub remembers, per node, that its last push was rejected
// (apply_failed, too_large, bad_batch) in hs_meta key push_error:<node_id> as
// JSON {at, code, message, channel}, and deletes the key when a push from that
// node succeeds. The console and `hubsync status` classify a node with such a
// record as failing. No new table and no migration.

const (
	pushErrorKeyPrefix = "push_error:"
	maxPushErrorRunes  = 500
	maxPushErrorBody   = 4 << 10
	pushErrorWriteWait = 2 * time.Second
)

var (
	hubPushErrorUpsertSQL = sqlfs.Must("hub_push_error_upsert.sql")
	hubPushErrorClearSQL  = sqlfs.Must("hub_push_error_clear.sql")

	rePushQuoted = regexp.MustCompile(`'(?:[^']|'')*'`)
	rePushKey    = regexp.MustCompile(`=\([^)]*\)`)
	rePushRow    = regexp.MustCompile(`(?i)(contains) \([^)]*\)`)
	rePushObject = regexp.MustCompile(`\{[^}]*\}`)
	rePushUUID   = regexp.MustCompile(`(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b`)
	rePushSpace  = regexp.MustCompile(`\s+`)
)

type pushOutcomeKind int

const (
	pushIgnore   pushOutcomeKind = iota // transient or unrelated: leave any record as it is
	pushOK                              // a push succeeded: clear the record
	pushRejected                        // the hub refused the batch for good: record it
)

// classifyPushOutcome maps a finished /v1/push response to what the hub
// should remember. msg is the hub's own error text (already sent to the agent).
func classifyPushOutcome(status int, body []byte) (kind pushOutcomeKind, code, msg string) {
	if status >= http.StatusOK && status < http.StatusMultipleChoices {
		return pushOK, "", ""
	}
	var env wire.Envelope
	if err := json.Unmarshal(body, &env); err == nil {
		code, msg = env.Error.Code, env.Error.Message
	}
	if code == "" {
		switch status {
		case http.StatusUnprocessableEntity:
			code = "apply_failed"
		case http.StatusRequestEntityTooLarge:
			code = "too_large"
		case http.StatusBadRequest:
			code = "bad_batch"
		}
	}
	switch code {
	case "apply_failed", "too_large", "bad_batch":
		return pushRejected, code, msg
	}
	return pushIgnore, "", ""
}

// sanitizePushError makes hub error text safe to store and show: control
// characters become spaces, single-quoted literals, key and row values, JSON
// objects and UUIDs become placeholders, and the result is truncated.
// SQLSTATE, constraint, table and column names stay.
func sanitizePushError(raw string) string {
	s := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, raw)
	s = rePushObject.ReplaceAllString(s, "?")
	s = rePushQuoted.ReplaceAllString(s, "'?'")
	s = rePushKey.ReplaceAllString(s, "=(?)")
	s = rePushRow.ReplaceAllString(s, "$1 (?)")
	s = rePushUUID.ReplaceAllString(s, "<uuid>")
	s = strings.TrimSpace(rePushSpace.ReplaceAllString(s, " "))
	if r := []rune(s); len(r) > maxPushErrorRunes {
		s = string(r[:maxPushErrorRunes])
	}
	return s
}

func pushErrorPayload(at time.Time, channel, code, msg string) string {
	if !pushChannelPattern.MatchString(channel) {
		channel = ""
	}
	b, err := json.Marshal(struct {
		At      time.Time `json:"at"`
		Code    string    `json:"code"`
		Message string    `json:"message"`
		Channel string    `json:"channel,omitempty"`
	}{at.UTC(), code, sanitizePushError(msg), channel})
	if err != nil {
		return `{"code":"` + code + `"}`
	}
	return string(b)
}

// outcomeWriter records the status and (for errors) the start of the body of
// the push response. It forwards everything else unchanged.
type outcomeWriter struct {
	http.ResponseWriter
	status int
	body   bytes.Buffer
}

func (o *outcomeWriter) WriteHeader(code int) {
	if o.status == 0 {
		o.status = code
	}
	o.ResponseWriter.WriteHeader(code)
}

func (o *outcomeWriter) Write(p []byte) (int, error) {
	if o.status == 0 {
		o.status = http.StatusOK
	}
	if o.status >= http.StatusBadRequest && o.body.Len() < maxPushErrorBody {
		o.body.Write(p[:min(len(p), maxPushErrorBody-o.body.Len())])
	}
	return o.ResponseWriter.Write(p)
}

// Unwrap lets http.ResponseController reach the real writer.
func (o *outcomeWriter) Unwrap() http.ResponseWriter { return o.ResponseWriter }

// requestTooLarge forwards the net/http hook that http.MaxBytesReader looks
// for, so an over-limit body still closes the connection.
func (o *outcomeWriter) requestTooLarge() {
	if t, ok := o.ResponseWriter.(interface{ requestTooLarge() }); ok {
		t.requestTooLarge()
	}
}

// recordsPushErrors reports whether the server is backed by a real database
// (the node lookup is the pool lookup). Unit tests that stub the lookup and
// pass an empty pool skip the record.
func (s *Server) recordsPushErrors() bool {
	_, ok := s.lookup.(*PoolNodeLookup)
	return ok && s.pool != nil
}

// watchPushOutcome wraps w and returns the function handlePush defers to
// record or clear the node's push_error once the response is final. Storage
// failures are logged at DEBUG and never change the response.
func (s *Server) watchPushOutcome(w http.ResponseWriter, r *http.Request, nodeID, channel string) (http.ResponseWriter, func()) {
	ow := &outcomeWriter{ResponseWriter: w}
	return ow, func() {
		status := ow.status
		if status == 0 {
			status = http.StatusOK
		}
		kind, code, msg := classifyPushOutcome(status, ow.body.Bytes())
		if kind == pushIgnore || !s.recordsPushErrors() {
			return
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), pushErrorWriteWait)
		defer cancel()
		key := pushErrorKeyPrefix + nodeID
		var err error
		if kind == pushRejected {
			_, err = s.pool.Exec(ctx, hubPushErrorUpsertSQL, key, pushErrorPayload(s.pushNow(), channel, code, msg))
		} else {
			_, err = s.pool.Exec(ctx, hubPushErrorClearSQL, key)
		}
		if err != nil {
			s.log.Debug("store push error record failed", logging.KeyNodeID, nodeID, "error", err)
		}
	}
}
