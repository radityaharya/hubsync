package auth

import (
	"bytes"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"unicode/utf8"
)

func FuzzParseSession(f *testing.F) {
	key := bytes.Repeat([]byte{0x42}, keyBytes)
	valid, err := signSession(key, sessionPayload{U: "admin", E: "1", Exp: 1900000000, MC: false})
	if err != nil {
		f.Fatalf("signSession: %v", err)
	}
	f.Add(valid, "admin", "1", int64(1900000000), false)
	f.Add(valid+"=", "admin", "2", int64(0), true)
	f.Add(valid+".extra", "", "", int64(-1), false)
	f.Add(".", "a", "b", int64(1), true)
	f.Add("", "user", "99", int64(100), false)
	f.Add("not-a-cookie", "x", "y", int64(10), false)

	f.Fuzz(func(t *testing.T, raw, user, epoch string, exp int64, mc bool) {
		_, _ = parseSession(key, raw)

		if !utf8.ValidString(user) || !utf8.ValidString(epoch) {
			return
		}
		p := sessionPayload{U: user, E: epoch, Exp: exp, MC: mc}
		tok, err := signSession(key, p)
		if err != nil {
			t.Fatalf("signSession(%+v): %v", p, err)
		}
		got, err := parseSession(key, tok)
		if err != nil {
			t.Fatalf("parseSession round-trip failed for %+v: %v", p, err)
		}
		if got != p {
			t.Fatalf("round-trip = %+v, want %+v", got, p)
		}
		if _, err := parseSession(key, tok+"="); err == nil {
			t.Fatalf("parseSession accepted padded cookie %q", tok+"=")
		}
		payloadPart, sigPart, ok := strings.Cut(tok, ".")
		if !ok || len(sigPart) == 0 {
			t.Fatalf("unexpected cookie format %q", tok)
		}
		// Flip the first character of the signature to a different URL-safe base64 char.
		flipped := []byte(sigPart)
		if flipped[0] == 'A' {
			flipped[0] = 'B'
		} else {
			flipped[0] = 'A'
		}
		if _, err := parseSession(key, payloadPart+"."+string(flipped)); err == nil {
			t.Fatalf("parseSession accepted mutated signature for %+v", p)
		}
	})
}

func FuzzParseCredentials(f *testing.F) {
	salt := bytes.Repeat([]byte{0x11}, saltBytes)
	hash := bytes.Repeat([]byte{0x22}, keyBytes)
	valid := formatCredentials("admin", salt, hash)
	f.Add(valid)
	f.Add("v2|admin|" + strings.Repeat("aa", saltBytes) + "|600000|" + strings.Repeat("bb", keyBytes))
	f.Add("v1|ADMIN|" + strings.Repeat("aa", saltBytes) + "|600000|" + strings.Repeat("bb", keyBytes))
	f.Add("v1|admin|aa|600000|bb")
	f.Add("v1|admin|" + strings.Repeat("aa", saltBytes) + "|1000|" + strings.Repeat("bb", keyBytes))
	f.Add("v1|admin|zz|600000|bb")
	f.Add("v1|admin")
	f.Add("")

	f.Fuzz(func(t *testing.T, raw string) {
		c, err := parseCredentials(raw)
		if err != nil {
			return
		}
		if !validUsername(c.Username) {
			t.Fatalf("parseCredentials(%q) accepted invalid username %q", raw, c.Username)
		}
		if len(c.Salt) != saltBytes {
			t.Fatalf("parseCredentials(%q) salt len = %d, want %d", raw, len(c.Salt), saltBytes)
		}
		if c.Iter != pbkdf2Iterations {
			t.Fatalf("parseCredentials(%q) iter = %d, want %d", raw, c.Iter, pbkdf2Iterations)
		}
		if len(c.Hash) != keyBytes {
			t.Fatalf("parseCredentials(%q) hash len = %d, want %d", raw, len(c.Hash), keyBytes)
		}
		formatted := formatCredentials(c.Username, c.Salt, c.Hash)
		again, err := parseCredentials(formatted)
		if err != nil {
			t.Fatalf("re-parse %q failed: %v", formatted, err)
		}
		if again.Username != c.Username || !bytes.Equal(again.Salt, c.Salt) || again.Iter != c.Iter || !bytes.Equal(again.Hash, c.Hash) {
			t.Fatalf("round-trip mismatch: got %+v, want %+v", again, c)
		}
	})
}

func FuzzClientIPAndSecureCookie(f *testing.F) {
	f.Add("10.0.0.1:1234", "203.0.113.5, 10.0.0.2", "https")
	f.Add("203.0.113.9:443", "198.51.100.1", "https")
	f.Add("[fc00::1]:8080", "2001:db8::1, fc00::2", "http, https")
	f.Add("10.0.0.1:80", "not-an-ip, 10.0.0.2", "HTTPS")
	f.Add("malformed", "", "")
	f.Add("[::ffff:10.0.0.1]:9000", "1.2.3.4", "https")

	untrusted := &Auth{}
	trusted := &Auth{
		trusted: []netip.Prefix{
			netip.MustParsePrefix("10.0.0.0/8"),
			netip.MustParsePrefix("fc00::/7"),
		},
	}

	f.Fuzz(func(t *testing.T, remoteAddr, xff, xfp string) {
		r, err := http.NewRequest(http.MethodGet, "http://hub.example/console/", nil)
		if err != nil {
			t.Fatal(err)
		}
		r.RemoteAddr = remoteAddr
		if xff != "" {
			r.Header.Set("X-Forwarded-For", xff)
		}
		if xfp != "" {
			r.Header.Set("X-Forwarded-Proto", xfp)
		}
		if got, want := untrusted.clientIP(r), clientIP(r); got != want {
			t.Fatalf("untrusted clientIP(%q, xff=%q) = %q, want %q", remoteAddr, xff, got, want)
		}
		if untrusted.secureCookie(r) {
			t.Fatalf("untrusted secureCookie returned true without TLS (remote=%q xfp=%q)", remoteAddr, xfp)
		}
		_ = trusted.clientIP(r)
		_ = trusted.secureCookie(r)
	})
}

func FuzzNormalizeUserAndIP(f *testing.F) {
	f.Add("  Admin  ", "192.0.2.1")
	f.Add(strings.Repeat("a", 500), "::ffff:192.0.2.1")
	f.Add("bad user!", "2001:db8:abcd:0012::1%eth0")
	f.Add("", "not-an-ip")
	f.Add("\x00\xff", "[::1]")

	f.Fuzz(func(t *testing.T, user, ip string) {
		gotUser := normalizeUser(user)
		if gotUser != invalidUserBucket {
			if !validUsername(gotUser) || len(gotUser) > maxUsernameLen {
				t.Fatalf("normalizeUser(%q) = %q, invalid username", user, gotUser)
			}
		}
		gotIP := normalizeIP(ip)
		if again := normalizeIP(gotIP); again != gotIP {
			t.Fatalf("normalizeIP not idempotent: %q -> %q -> %q", ip, gotIP, again)
		}
	})
}
