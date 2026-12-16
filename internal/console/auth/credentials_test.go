package auth

import (
	"bytes"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"
)

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("boom") }

func TestConsoleAuth_PasswordGeneration(t *testing.T) {
	// The alphabet must exclude look-alike characters 0 O 1 l I and have no
	// duplicates.
	seen := make(map[byte]bool, len(passwordAlphabet))
	for _, b := range passwordAlphabet {
		if seen[b] {
			t.Fatalf("password alphabet contains duplicate %q", b)
		}
		seen[b] = true
	}
	if strings.ContainsAny(string(passwordAlphabet), "0O1lI") {
		t.Fatalf("password alphabet %q contains look-alike characters", passwordAlphabet)
	}

	cases := []struct {
		name    string
		reader  io.Reader
		wantErr bool
	}{
		{"deterministic zeros", bytes.NewReader(make([]byte, 64)), false},
		{"rejection sampling", io.MultiReader(bytes.NewReader([]byte{255, 255, 255}), bytes.NewReader(make([]byte, 64))), false},
		{"failing reader", failingReader{}, true},
		{"short reader", bytes.NewReader([]byte{1, 2, 3}), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pw, err := newPassword(tc.reader)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("newPassword = %q, nil error, want error", pw)
				}
				return
			}
			if err != nil {
				t.Fatalf("newPassword: %v", err)
			}
			if len(pw) != passwordLength {
				t.Fatalf("password length = %d, want %d", len(pw), passwordLength)
			}
			if strings.ContainsAny(pw, "0O1lI") {
				t.Fatalf("password %q contains a look-alike character", pw)
			}
			for i := 0; i < len(pw); i++ {
				if !strings.ContainsRune(string(passwordAlphabet), rune(pw[i])) {
					t.Fatalf("password %q contains %q outside the alphabet", pw, pw[i])
				}
			}
		})
	}

	// Different random bytes produce different passwords.
	a, err := newPassword(bytes.NewReader(bytes.Repeat([]byte{1}, 64)))
	if err != nil {
		t.Fatalf("newPassword(a): %v", err)
	}
	b, err := newPassword(bytes.NewReader(bytes.Repeat([]byte{2}, 64)))
	if err != nil {
		t.Fatalf("newPassword(b): %v", err)
	}
	if a == b {
		t.Fatalf("different randomness produced the same password %q", a)
	}
}

func TestConsoleAuth_HashRoundTrip(t *testing.T) {
	salt := make([]byte, saltBytes)
	for i := range salt {
		salt[i] = byte(0x10 + i)
	}
	hash, err := deriveKey("correct-horse-battery", salt)
	if err != nil {
		t.Fatalf("deriveKey: %v", err)
	}
	if len(hash) != keyBytes {
		t.Fatalf("derived key length = %d, want %d", len(hash), keyBytes)
	}

	value := formatCredentials("admin", salt, hash)
	parts := strings.Split(value, "|")
	if len(parts) != 5 {
		t.Fatalf("credentials format has %d fields, want 5: %q", len(parts), value)
	}
	if parts[0] != "v1" || parts[1] != "admin" || parts[3] != "600000" {
		t.Fatalf("credentials header fields = %q, want v1|admin|<salt>|600000|<hash>", parts[:4])
	}
	if parts[2] != hex.EncodeToString(salt) {
		t.Fatalf("salt field = %q, want %q", parts[2], hex.EncodeToString(salt))
	}
	if parts[4] != hex.EncodeToString(hash) {
		t.Fatalf("hash field = %q, want %q", parts[4], hex.EncodeToString(hash))
	}

	c, err := parseCredentials(value)
	if err != nil {
		t.Fatalf("parseCredentials: %v", err)
	}
	if c.Username != "admin" || !bytes.Equal(c.Salt, salt) || !bytes.Equal(c.Hash, hash) {
		t.Fatalf("parsed credentials = %+v, want admin/salt/hash", c)
	}
	if !verifyCredentials(c, "admin", "correct-horse-battery") {
		t.Fatal("verifyCredentials rejected the right username and password")
	}
	// Wrong-password rejection is covered end to end by the integration login
	// and change-credentials tests to avoid a second 600,000-iteration PBKDF2
	// derivation under -race in the unit suite.
}

func TestConsoleAuth_UsernameAndPasswordRules(t *testing.T) {
	usernames := []struct {
		name  string
		value string
		want  bool
	}{
		{"admin", "admin", true},
		{"dots underscores dashes", "a.b_c-d9", true},
		{"max 32", strings.Repeat("a", 32), true},
		{"empty", "", false},
		{"too long", strings.Repeat("a", 33), false},
		{"uppercase", "Admin", false},
		{"space", "a b", false},
		{"slash", "a/b", false},
		{"newline", "admin\n", false},
		{"non-ascii", "nég", false},
	}
	for _, tc := range usernames {
		t.Run("username "+tc.name, func(t *testing.T) {
			if got := validUsername(tc.value); got != tc.want {
				t.Fatalf("validUsername(%q) = %v, want %v", tc.value, got, tc.want)
			}
		})
	}

	passwords := []struct {
		name     string
		password string
		username string
		want     bool
	}{
		{"exactly 12", "abcdefghijkl", "admin", true},
		{"short", "abcdefghijk", "admin", false},
		{"empty", "", "admin", false},
		{"unicode 12 runes", strings.Repeat("é", 12), "admin", true},
		{"equals username", "administrator", "administrator", false},
		{"long different username", "administrator!", "administrator", true},
	}
	for _, tc := range passwords {
		t.Run("password "+tc.name, func(t *testing.T) {
			if got := validNewPassword(tc.password, tc.username); got != tc.want {
				t.Fatalf("validNewPassword(%q, %q) = %v, want %v", tc.password, tc.username, got, tc.want)
			}
		})
	}
}

func TestConsoleAuth_ParseCredentialsInvalid(t *testing.T) {
	salt := hex.EncodeToString(bytes.Repeat([]byte{0xab}, saltBytes))
	hash := hex.EncodeToString(bytes.Repeat([]byte{0xcd}, keyBytes))
	good := "v1|admin|" + salt + "|600000|" + hash

	cases := []struct {
		name  string
		value string
	}{
		{"empty", ""},
		{"fewer fields", "v1|admin|" + salt + "|600000"},
		{"extra fields", good + "|extra"},
		{"wrong version", "v2|admin|" + salt + "|600000|" + hash},
		{"empty username", "v1||" + salt + "|600000|" + hash},
		{"uppercase username", "v1|Admin|" + salt + "|600000|" + hash},
		{"username too long", "v1|" + strings.Repeat("a", 33) + "|" + salt + "|600000|" + hash},
		{"bad username char", "v1|ad min|" + salt + "|600000|" + hash},
		{"bad salt hex", "v1|admin|zz" + salt[2:] + "|600000|" + hash},
		{"short salt", "v1|admin|abcd|600000|" + hash},
		{"wrong iterations", "v1|admin|" + salt + "|600001|" + hash},
		{"zero iterations", "v1|admin|" + salt + "|0|" + hash},
		{"non-numeric iterations", "v1|admin|" + salt + "|many|" + hash},
		{"bad hash hex", "v1|admin|" + salt + "|600000|zz" + hash[2:]},
		{"short hash", "v1|admin|" + salt + "|600000|abcd"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseCredentials(tc.value); err == nil {
				t.Fatalf("parseCredentials(%q) = nil error, want error", tc.value)
			}
		})
	}
}
