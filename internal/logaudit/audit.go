package logaudit

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"unicode"
)

// EventMessage is the stable message of every structured audit log event.
const EventMessage = "audit event"

const maxAuditFieldRunes = 200

// tokenRun matches a run as long as a token from auth.NewToken (43 URL-safe
// base64 characters). A 32-byte token is 42 uniform base64url chars plus a
// final char with 16 possible values, 3 of them digits, so about 1 in 1,500
// tokens lacks a digit. It almost always mixes upper and lower case;
// redactTokens therefore requires only mixed case. That keeps UUIDs,
// lower-case node ids, timestamps and single-case hex digests, though a long
// mixed-case identifier or value with no separator is redacted as collateral.
var tokenRun = regexp.MustCompile(`[A-Za-z0-9_-]{43,}`)

const redacted = "[redacted]"

func redactTokens(s string) string {
	return tokenRun.ReplaceAllStringFunc(s, func(m string) string {
		var upper, lower bool
		for _, r := range m {
			switch {
			case r >= 'A' && r <= 'Z':
				upper = true
			case r >= 'a' && r <= 'z':
				lower = true
			}
		}
		if upper && lower {
			return redacted
		}
		return m
	})
}

// SanitizeField makes an audit field safe for one log record: control
// characters become spaces, leading/trailing whitespace is trimmed and the
// value is truncated. Callers still must never pass secrets.
func SanitizeField(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
	s = redactTokens(strings.TrimSpace(s))
	if r := []rune(s); len(r) > maxAuditFieldRunes {
		s = string(r[:maxAuditFieldRunes]) + "..."
	}
	return s
}

// Log emits one structured audit event: actor, action and target, plus safe
// extra key/value attributes. Attributes whose key names a credential (token,
// password, secret, authorization, cookie, hash) are dropped, and string values
// are sanitized, so an audit event never carries secrets or log-injection
// newlines. A value holding a token-shaped run is redacted whatever its key.
func Log(ctx context.Context, logger *slog.Logger, actor, action, target string, attrs ...any) {
	if logger == nil {
		logger = slog.Default()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	args := make([]any, 0, 8+len(attrs))
	args = append(args,
		slog.Bool("audit", true),
		slog.String("actor", SanitizeField(actor)),
		slog.String("action", SanitizeField(action)),
		slog.String("target", SanitizeField(target)),
	)
	for i := 0; i+1 < len(attrs); i += 2 {
		key, ok := attrs[i].(string)
		if !ok || key == "" || sensitiveAuditKey(key) {
			continue
		}
		val := attrs[i+1]
		switch v := val.(type) {
		case string:
			args = append(args, slog.String(SanitizeField(key), SanitizeField(v)))
		case fmt.Stringer:
			args = append(args, slog.String(SanitizeField(key), SanitizeField(v.String())))
		default:
			args = append(args, slog.Any(SanitizeField(key), val))
		}
	}
	logger.InfoContext(ctx, EventMessage, args...)
}

func sensitiveAuditKey(key string) bool {
	k := strings.ToLower(key)
	for _, bad := range []string{"password", "passwd", "secret", "token", "authorization", "cookie", "hash"} {
		if strings.Contains(k, bad) {
			return true
		}
	}
	return false
}
