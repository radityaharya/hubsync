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
	// Flip the FIRST character: its six bits are all significant. The last
	// character of a 43-char signature carries only 4 significant bits, so
	// changing it can leave the decoded bytes identical (that was the flake).
	badSig := parts[1]
	if badSig[0] == 'A' {
		badSig = "B" + badSig[1:]
	} else {
		badSig = "A" + badSig[1:]
	}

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
		{"x-forwarded-proto https untrusted", func(r *http.Request) {}, "https", false},
		{"x-forwarded-proto HTTPS untrusted", func(r *http.Request) {}, "HTTPS", false},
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

	// Trusted proxies may assert https through X-Forwarded-Proto.
	trusted, err := parseTrustedProxies([]string{"10.0.0.0/8"})
	if err != nil {
		t.Fatal(err)
	}
	at := &Auth{trusted: trusted}
	for _, tc := range []struct {
		remote string
		proto  string
		want   bool
	}{
		{"10.1.2.3:1234", "https", true},
		{"10.1.2.3:1234", "HTTPS", true},
		{"10.1.2.3:1234", "http, https", true},
		{"10.1.2.3:1234", "https, http", false},
		{"203.0.113.9:1234", "https", false},
	} {
		r := httptest.NewRequest(http.MethodGet, "/console/", nil)
		r.RemoteAddr = tc.remote
		r.Header.Set("X-Forwarded-Proto", tc.proto)
		if got := at.secureCookie(r); got != tc.want {
			t.Errorf("trusted secureCookie(%s, %q) = %v, want %v", tc.remote, tc.proto, got, tc.want)
		}
	}
	// Separate X-Forwarded-Proto header lines: the rightmost value appended by
	// the trusted proxy must win over a client-supplied earlier header line.
	for _, tc := range []struct {
		name   string
		protos []string
		want   bool
	}{
		{"spoofed http then proxy https", []string{"http", "https"}, true},
		{"spoofed https then proxy http", []string{"https", "http"}, false},
		{"trailing empty header line", []string{"https", ""}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/console/", nil)
			r.RemoteAddr = "10.1.2.3:1234"
			for _, p := range tc.protos {
				r.Header.Add("X-Forwarded-Proto", p)
			}
			if got := at.secureCookie(r); got != tc.want {
				t.Fatalf("secureCookie(%v) = %v, want %v", tc.protos, got, tc.want)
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

func TestConsoleAuth_ClientIPTrustedProxies(t *testing.T) {
	trusted, err := parseTrustedProxies([]string{"10.0.0.0/8", "192.0.2.10/32"})
	if err != nil {
		t.Fatal(err)
	}
	a := &Auth{trusted: trusted}
	cases := []struct {
		name       string
		remoteAddr string
		xff        string
		want       string
	}{
		{"untrusted peer ignores xff", "203.0.113.5:4444", "198.51.100.9", "203.0.113.5"},
		{"trusted peer uses xff", "10.1.2.3:4444", "198.51.100.9", "198.51.100.9"},
		{"trusted chain skips trusted hops", "10.1.2.3:4444", "198.51.100.9, 10.9.9.9", "198.51.100.9"},
		{"all trusted falls back to leftmost", "10.1.2.3:4444", "10.1.1.1, 10.2.2.2", "10.1.1.1"},
		{"malformed xff falls back to peer", "10.1.2.3:4444", "not-an-ip", "10.1.2.3"},
		{"trusted ipv4 in ipv6-mapped form", "[::ffff:10.1.2.3]:4444", "198.51.100.8", "198.51.100.8"},
		{"ipv6 trusted peer", "192.0.2.10:4444", "2001:db8::5", "2001:db8::5"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/console/", nil)
			r.RemoteAddr = tc.remoteAddr
			if tc.xff != "" {
				r.Header.Set("X-Forwarded-For", tc.xff)
			}
			if got := a.clientIP(r); got != tc.want {
				t.Fatalf("clientIP = %q, want %q", got, tc.want)
			}
		})
	}
	// Separate X-Forwarded-For header lines: a reverse proxy that appends a new
	// header line rather than comma-merging must not let a client-spoofed first
	// header bypass the login throttle.
	for _, tc := range []struct {
		name string
		xffs []string
		want string
	}{
		{"spoofed first header then proxy client ip", []string{"198.51.100.1", "203.0.113.9"}, "203.0.113.9"},
		{"spoofed first header then client plus trusted hop", []string{"198.51.100.1", "203.0.113.9, 10.9.9.9"}, "203.0.113.9"},
		{"malformed spoofed first header does not break proxy-appended ip", []string{"garbage", "203.0.113.9"}, "203.0.113.9"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/console/", nil)
			r.RemoteAddr = "10.1.2.3:4444"
			for _, h := range tc.xffs {
				r.Header.Add("X-Forwarded-For", h)
			}
			if got := a.clientIP(r); got != tc.want {
				t.Fatalf("clientIP(%v) = %q, want %q", tc.xffs, got, tc.want)
			}
		})
	}
	if _, err := parseTrustedProxies([]string{"not-a-cidr"}); err == nil {
		t.Fatal("parseTrustedProxies invalid = nil error")
	}
}

const base64URLAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

// TestConsoleAuth_SessionCookieNotMalleable asserts that exactly one cookie
// string is valid per session. The last character of a base64 segment can
// carry unused trailing bits that a lenient decoder ignores, so several
// distinct strings would decode to the same bytes and all verify. The check is
// exhaustive over the 64 possible last characters of each segment.
func TestConsoleAuth_SessionCookieNotMalleable(t *testing.T) {
	key := testKey()
	// Several payload shapes so the payload segment covers every length mod 3,
	// that is every number of unused trailing bits (0, 2 or 4).
	users := []string{"admin", "admin1", "admin12", "a.b_c-d"}
	for _, user := range users {
		p := sessionPayload{U: user, E: "1", Exp: 1800000000, MC: false}
		good, err := signSession(key, p)
		if err != nil {
			t.Fatalf("signSession: %v", err)
		}
		parts := strings.Split(good, ".")
		for seg, idx := range map[string]int{"payload": 0, "signature": 1} {
			canonical := parts[idx]
			for i := 0; i < len(base64URLAlphabet); i++ {
				variant := append([]string(nil), parts...)
				variant[idx] = canonical[:len(canonical)-1] + string(base64URLAlphabet[i])
				value := variant[0] + "." + variant[1]
				_, err := parseSession(key, value)
				isCanonical := value == good
				if isCanonical && err != nil {
					t.Errorf("user %q %s: canonical cookie rejected: %v", user, seg, err)
				}
				if !isCanonical && err == nil {
					t.Errorf("user %q %s: non-canonical cookie %q accepted (malleable)", user, seg, value)
				}
			}
		}
	}
}

// TestConsoleAuth_SessionRejectsPaddingAndWhitespace asserts that padded,
// whitespace-laced or re-cased encodings of a valid cookie are rejected.
func TestConsoleAuth_SessionRejectsPaddingAndWhitespace(t *testing.T) {
	key := testKey()
	good, err := signSession(key, sessionPayload{U: "admin", E: "1", Exp: 1800000000})
	if err != nil {
		t.Fatalf("signSession: %v", err)
	}
	parts := strings.Split(good, ".")
	cases := map[string]string{
		"padded signature":   parts[0] + "." + parts[1] + "=",
		"newline in payload": parts[0][:4] + "\n" + parts[0][4:] + "." + parts[1],
		"carriage return":    parts[0] + "\r." + parts[1],
		"std alphabet":       strings.NewReplacer("-", "+", "_", "/").Replace(parts[0]) + "." + parts[1],
		"leading space":      " " + good,
	}
	for name, val := range cases {
		if val == good {
			continue // alphabets coincide for this payload, nothing to test
		}
		if _, err := parseSession(key, val); err == nil {
			t.Errorf("%s: parseSession(%q) accepted", name, val)
		}
	}
}
