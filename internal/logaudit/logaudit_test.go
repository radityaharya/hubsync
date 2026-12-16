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

func TestSec_Variants(t *testing.T) {
	const secret = `p@ss "w0rd"/+`
	got := Variants(secret)
	have := map[string]bool{}
	for _, v := range got {
		have[v] = true
	}
	want := map[string]string{
		"plain":     secret,
		"json":      `p@ss \"w0rd\"/+`,
		"urlquery":  "p%40ss+%22w0rd%22%2F%2B",
		"base64":    "cEBzcyAidzByZCIvKw==",
		"base64raw": "cEBzcyAidzByZCIvKw",
		"sha256hex": sha256Hex(secret),
	}
	for name, w := range want {
		if !have[w] {
			t.Errorf("Variants lacks the %s spelling %q; got %q", name, w, got)
		}
	}
	if len(got) < 7 {
		t.Errorf("Variants returned %d spellings, want at least 7: %q", len(got), got)
	}
}

func TestSec_AssertNoSecretVariants_FindsEncodedLeaks(t *testing.T) {
	const token = "tok_AbC-123_xyz/+="
	leaks := map[string]string{
		"plain":     `msg=auth token=` + token,
		"json":      `{"msg":"x","t":"tok_AbC-123_xyz/+="}`,
		"url":       `GET /v1/hello?token=tok_AbC-123_xyz%2F%2B%3D`,
		"base64":    `{"blob":"dG9rX0FiQy0xMjNfeHl6Lys9"}`,
		"hex":       `{"blob":"746f6b5f4162432d3132335f78797a2f2b3d"}`,
		"sha256hex": `{"hash":"` + sha256Hex(token) + `"}`,
	}
	for name, logs := range leaks {
		if _, _, found := findVariant(logs, token); !found {
			t.Errorf("%s leak not detected in %q", name, logs)
		}
	}
	if _, _, found := findVariant(`{"msg":"auth failed","node_id":"store1","reason":"token mismatch"}`, token); found {
		t.Error("clean log reported as a leak")
	}
	if _, _, found := findVariant("anything", ""); found {
		t.Error("empty secret matched")
	}
}

func TestSec_FindCredentialPatterns(t *testing.T) {
	bad := []string{
		`Authorization: Bearer abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG`,
		`{"hdr":"bearer abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG"}`,
		`dsn=postgres://hubsync:s3cr3t@db.internal:5432/hub?sslmode=disable`,
		`failed: postgresql://u:pw@10.0.0.1/db`,
		`password=hunter2hunter2`,
		`"password":"hunter2hunter2"`,
		`console: initial login admin / AbCdEfGhJkMnPqRsTuVw (change it after first login)`,
	}
	for _, line := range bad {
		if _, found := findCredentialPattern(line); !found {
			t.Errorf("credential pattern not detected in %q", line)
		}
	}
	good := []string{
		`{"msg":"auth failed","node_id":"store1","reason":"token mismatch"}`,
		`{"msg":"console request","method":"POST","path":"/console/api/login","status":401}`,
		`dsn=postgres://db.internal:5432/hub`,
		`Bearer scheme missing`,
		`"password":""`,
	}
	for _, line := range good {
		if pat, found := findCredentialPattern(line); found {
			t.Errorf("false positive %q in %q", pat, line)
		}
	}
}
