package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func testKey() []byte {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 1)
	}
	return key
}

func TestConsoleAuth_SessionCookieFormat(t *testing.T) {
	key := testKey()
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	p := sessionPayload{
		U:   "admin",
		E:   "1",
		Exp: now.Add(12 * time.Hour).Unix(),
		MC:  true,
	}
	value, err := signSession(key, p)
	if err != nil {
		t.Fatalf("signSession: %v", err)
	}
	parts := strings.Split(value, ".")
	if len(parts) != 2 {
		t.Fatalf("session value has %d parts, want 2: %q", len(parts), value)
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode signature: %v", err)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(payload)
	if !hmac.Equal(sig, mac.Sum(nil)) {
		t.Fatalf("signature is not hmac-sha256(key, payload)")
	}
	var fields map[string]any
	if err := json.Unmarshal(payload, &fields); err != nil {
		t.Fatalf("payload is not JSON: %v", err)
	}
	if len(fields) != 4 {
		t.Fatalf("payload fields = %v, want u,e,exp,mc only", fields)
	}
	if fields["u"] != "admin" || fields["e"] != "1" || fields["mc"] != true {
		t.Fatalf("payload = %v", fields)
	}
	if len(payload) == 0 {
		t.Fatal("empty payload")
	}

	got, err := parseSession(key, value)
	if err != nil {
		t.Fatalf("parseSession: %v", err)
	}
	if got != p {
		t.Fatalf("parsed payload = %+v, want %+v", got, p)
	}
}

func TestConsoleAuth_SessionTampered(t *testing.T) {
	key := testKey()
	p := sessionPayload{U: "admin", E: "1", Exp: time.Now().Add(time.Hour).Unix(), MC: false}
	good, err := signSession(key, p)
	if err != nil {
		t.Fatalf("signSession: %v", err)
	}
	parts := strings.Split(good, ".")
	badPayload := parts[0]
	if badPayload[0] == 'A' {
		badPayload = "B" + badPayload[1:]
	} else {
		badPayload = "A" + badPayload[1:]
	}
	badSig := parts[1]
	last := badSig[len(badSig)-1]
	replacement := byte('A')
	if last == 'A' {
		replacement = 'B'
	}
	badSig = badSig[:len(badSig)-1] + string(replacement)

	otherKey := make([]byte, 32)
	copy(otherKey, key)
	otherKey[0] ^= 0xff

	// Valid signature over non-JSON payload.
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("not-json"))
	mac.Write(nil)
	nonJSON := base64.RawURLEncoding.EncodeToString([]byte("not-json")) + "." +
		base64.RawURLEncoding.EncodeToString(mac.Sum(nil))

	cases := []struct {
		name string
		key  []byte
		val  string
	}{
		{"empty", key, ""},
		{"no separator", key, "abcdef"},
		{"extra separator", key, good + ".x"},
		{"empty signature", key, parts[0] + "."},
		{"bad payload base64", key, "!!!." + parts[1]},
		{"bad signature base64", key, parts[0] + ".!!!"},
		{"tampered payload", key, badPayload + "." + parts[1]},
		{"tampered signature", key, parts[0] + "." + badSig},
		{"wrong key", otherKey, good},
		{"signed non-json", key, nonJSON},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseSession(tc.key, tc.val); err == nil {
				t.Fatalf("parseSession(%q) = nil error, want error", tc.val)
			}
		})
	}
}

func TestConsoleAuth_SecureCookieDefault(t *testing.T) {
	a := &Auth{}
	cases := []struct {
		name   string
		setup  func(*http.Request)
		header string
		want   bool
	}{
		{"plain http", func(r *http.Request) {}, "", false},
		{"tls", func(r *http.Request) { r.TLS = &tls.ConnectionState{} }, "", true},
		{"x-forwarded-proto https", func(r *http.Request) {}, "https", true},
		{"x-forwarded-proto HTTPS", func(r *http.Request) {}, "HTTPS", true},
		{"x-forwarded-proto http", func(r *http.Request) {}, "http", false},
		{"x-forwarded-proto empty", func(r *http.Request) {}, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/console/", nil)
			tc.setup(r)
			if tc.header != "" {
				r.Header.Set("X-Forwarded-Proto", tc.header)
			}
			if got := a.secureCookie(r); got != tc.want {
				t.Fatalf("secureCookie = %v, want %v", got, tc.want)
			}
		})
	}

	a.secure = func(*http.Request) bool { return false }
	r := httptest.NewRequest(http.MethodGet, "/console/", nil)
	r.TLS = &tls.ConnectionState{}
	if a.secureCookie(r) {
		t.Fatal("SecureCookie option was not honoured")
	}
}

func TestConsoleAuth_ClientIP(t *testing.T) {
	cases := []struct {
		name       string
		remoteAddr string
		xff        string
		want       string
	}{
		{"ipv4 with port", "203.0.113.5:4444", "", "203.0.113.5"},
		{"ipv4 with port ignores xff", "203.0.113.5:4444", "198.51.100.9", "203.0.113.5"},
		{"ipv6 with port", "[2001:db8::1]:1234", "", "2001:db8::1"},
		{"host without port", "192.0.2.1", "", "192.0.2.1"},
		{"empty", "", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/console/", nil)
			r.RemoteAddr = tc.remoteAddr
			if tc.xff != "" {
				r.Header.Set("X-Forwarded-For", tc.xff)
			}
			if got := clientIP(r); got != tc.want {
				t.Fatalf("clientIP = %q, want %q", got, tc.want)
			}
		})
	}
}
