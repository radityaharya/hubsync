// Package logaudit contains test helpers that assert logs never contain row
// contents, tokens or database passwords.
package logaudit

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"regexp"
	"strings"
	"testing"
)

// AssertNoRowData fails t when any secret appears in logs, in any of the
// spellings Variants returns (a token logged as JSON, URL-escaped, base64 or
// as its sha256 is still a leak). Tests pass distinctive canary row values,
// tokens and DSN passwords as secrets.
func AssertNoRowData(t testing.TB, logs string, secrets ...string) {
	t.Helper()
	for _, s := range secrets {
		if found, line := findVariantOf(logs, s); found {
			t.Errorf("logaudit: secret %q leaked into log line: %s", s, line)
		}
	}
}

// AssertNoCredentials fails t when logs contain anything shaped like a
// credential regardless of its value: a Bearer token, user:password@ in a URL,
// a password key with a value, or the first-run "initial login" line. Use it
// on logs of flows that must not print credentials at all.
func AssertNoCredentials(t testing.TB, logs string) {
	t.Helper()
	for _, line := range strings.Split(logs, "\n") {
		if pat, found := findCredentialPattern(line); found {
			t.Errorf("logaudit: credential pattern %q in log line: %s", pat, clip(strings.TrimSpace(line)))
		}
	}
}

// Variants returns the spellings of secret that a logger or an HTTP layer may
// produce: plain, JSON-escaped, URL query and path escaped, base64 (standard
// and URL alphabet, padded and raw), hex, and sha256 in hex. Duplicates and
// empty values are removed.
func Variants(secret string) []string {
	if secret == "" {
		return nil
	}
	jsonEsc := ""
	if b, err := json.Marshal(secret); err == nil && len(b) >= 2 {
		jsonEsc = string(b[1 : len(b)-1])
	}
	raw := []byte(secret)
	all := []string{
		secret,
		jsonEsc,
		url.QueryEscape(secret),
		url.PathEscape(secret),
		base64.StdEncoding.EncodeToString(raw),
		base64.RawStdEncoding.EncodeToString(raw),
		base64.URLEncoding.EncodeToString(raw),
		base64.RawURLEncoding.EncodeToString(raw),
		hex.EncodeToString(raw),
		strings.ToUpper(hex.EncodeToString(raw)),
		sha256Hex(secret),
	}
	seen := map[string]bool{}
	var out []string
	for _, v := range all {
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func findVariantOf(logs, secret string) (bool, string) {
	for _, v := range Variants(secret) {
		if _, line, found := findSecret(logs, v); found {
			return true, line
		}
	}
	return false, ""
}

// findVariant is findSecret over every spelling of secret.
func findVariant(logs, secret string) (spelling, line string, found bool) {
	for _, v := range Variants(secret) {
		if _, l, ok := findSecret(logs, v); ok {
			return v, l, true
		}
	}
	return "", "", false
}

var credentialPatterns = []*regexp.Regexp{
	// Authorization header or a copied bearer token.
	regexp.MustCompile(`(?i)bearer\s+[A-Za-z0-9._~+/=-]{20,}`),
	// user:password@host in a URL (DSN, proxy, hub URL).
	regexp.MustCompile(`(?i)[a-z][a-z0-9+.-]*://[^/\s:@"']+:[^@\s"'/]+@`),
	// password / passwd / secret / token key with a non-empty value.
	regexp.MustCompile(`(?i)(?:password|passwd|secret|api[_-]?token)"?\s*[:=]\s*"?[^\s",}&]{3,}`),
	// The first-run credential line.
	regexp.MustCompile(`(?i)initial login \S+ / \S+`),
}

func findCredentialPattern(line string) (pattern string, found bool) {
	for _, re := range credentialPatterns {
		if re.MatchString(line) {
			return re.String(), true
		}
	}
	return "", false
}

func findSecret(logs string, secrets ...string) (secret, line string, found bool) {
	for _, s := range secrets {
		if s == "" {
			continue
		}
		idx := strings.Index(logs, s)
		if idx < 0 {
			continue
		}
		start := strings.LastIndexByte(logs[:idx], '\n') + 1
		end := strings.IndexByte(logs[idx:], '\n')
		if end < 0 {
			end = len(logs)
		} else {
			end += idx
		}
		return s, clip(strings.TrimSpace(logs[start:end])), true
	}
	return "", "", false
}

func clip(l string) string {
	if len(l) > 400 {
		return l[:400] + "..."
	}
	return l
}
