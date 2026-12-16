package logaudit

import (
	"strings"
	"testing"
)

func TestM4Security_FindSecret(t *testing.T) {
	logs := "line one\n{\"msg\":\"applied\",\"note\":\"CANARY-ROW-7f3a\",\"level\":\"DEBUG\"}\nline three\n"
	secret, line, found := findSecret(logs, "CANARY-TOKEN", "CANARY-ROW-7f3a")
	if !found {
		t.Fatal("findSecret did not find the canary")
	}
	if secret != "CANARY-ROW-7f3a" {
		t.Errorf("secret = %q", secret)
	}
	if !strings.Contains(line, `"level":"DEBUG"`) {
		t.Errorf("line = %q, want the line containing the secret", line)
	}
	if _, _, found := findSecret(logs, "CANARY-TOKEN", "CANARY-PASS"); found {
		t.Fatal("findSecret found a secret that is not present")
	}
	if _, _, found := findSecret(logs, "", ""); found {
		t.Fatal("findSecret matched an empty secret")
	}
}
