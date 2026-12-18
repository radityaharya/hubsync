//go:build integration

package upgrade

import (
	"os"
	"path/filepath"
	"testing"
)

// cliRun must keep command results on stdout and diagnostics on stderr, so a
// token command never folds an audit line into the node token.
func TestCLIRunSeparatesStdoutAndStderr(t *testing.T) {
	dir := t.TempDir()
	writeScript := func(name, body string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o700); err != nil {
			t.Fatal(err)
		}
		return path
	}

	ok := writeScript("ok", "printf 'token-abc\\n'\nprintf '{\"event\":\"audit\"}\\n' >&2\n")
	out, errOut, code := cliRun(t, ok, "admin", "node", "register")
	if code != 0 || out != "token-abc" || errOut != `{"event":"audit"}` {
		t.Fatalf("cliRun ok = (%q, %q, %d), want (token-abc, audit line, 0)", out, errOut, code)
	}

	fail := writeScript("fail", "printf 'partial\\n'\nprintf 'boom\\n' >&2\nexit 7\n")
	out, errOut, code = cliRun(t, fail, "admin", "verify")
	if code != 7 || out != "partial" || errOut != "boom" {
		t.Fatalf("cliRun fail = (%q, %q, %d), want (partial, boom, 7)", out, errOut, code)
	}
}
