// Package logaudit contains test helpers that assert logs never contain row
// contents, tokens or database passwords.
package logaudit

import (
	"strings"
	"testing"
)

// AssertNoRowData fails t when any secret appears in logs. Tests pass
// distinctive canary row values, tokens and DSN passwords as secrets.
func AssertNoRowData(t testing.TB, logs string, secrets ...string) {
	t.Helper()
	if secret, line, found := findSecret(logs, secrets...); found {
		t.Errorf("logaudit: secret %q leaked into log line: %s", secret, line)
	}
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
		l := strings.TrimSpace(logs[start:end])
		if len(l) > 400 {
			l = l[:400] + "..."
		}
		return s, l, true
	}
	return "", "", false
}
