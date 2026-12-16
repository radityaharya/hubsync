package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"
)

const (
	sessionCookieName = "hubsync_console"
	sessionCookiePath = "/console"
	sessionLifetime   = 12 * time.Hour
)

// sessionPayload is the signed JSON payload inside the session cookie:
// {"u":user,"e":epoch,"exp":unix,"mc":must_change_bool}.
type sessionPayload struct {
	U   string `json:"u"`
	E   string `json:"e"`
	Exp int64  `json:"exp"`
	MC  bool   `json:"mc"`
}

// signSession returns base64url(payload).base64url(hmac-sha256(key, payload)).
func signSession(key []byte, p sessionPayload) (string, error) {
	payload, err := json.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("console auth: marshal session: %w", err)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(payload)
	sig := mac.Sum(nil)
	return base64.RawURLEncoding.EncodeToString(payload) + "." +
		base64.RawURLEncoding.EncodeToString(sig), nil
}

// decodeCanonicalB64 decodes unpadded base64url and accepts only the canonical
// encoding of the bytes. The strict decoder rejects non-zero trailing bits, CR
// and LF; the re-encode comparison is a second guard so that exactly one cookie
// string is valid per session (no malleability).
func decodeCanonicalB64(s string) ([]byte, error) {
	b, err := base64.RawURLEncoding.Strict().DecodeString(s)
	if err != nil {
		return nil, err
	}
	if base64.RawURLEncoding.EncodeToString(b) != s {
		return nil, errors.New("non-canonical base64")
	}
	return b, nil
}

// parseSession verifies the cookie signature and decodes the payload. It does
// not check expiry, epoch or the stored user; Require does those against the
// database and clock.
func parseSession(key []byte, value string) (sessionPayload, error) {
	var p sessionPayload
	payloadPart, sigPart, ok := strings.Cut(value, ".")
	if !ok || payloadPart == "" || sigPart == "" || strings.Contains(sigPart, ".") {
		return p, errors.New("console auth: malformed session cookie")
	}
	payload, err := decodeCanonicalB64(payloadPart)
	if err != nil {
		return p, fmt.Errorf("console auth: session payload: %w", err)
	}
	sig, err := decodeCanonicalB64(sigPart)
	if err != nil {
		return p, fmt.Errorf("console auth: session signature: %w", err)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(payload)
	if subtle.ConstantTimeCompare(sig, mac.Sum(nil)) != 1 {
		return p, errors.New("console auth: session signature mismatch")
	}
	if err := json.Unmarshal(payload, &p); err != nil {
		return sessionPayload{}, fmt.Errorf("console auth: session payload: %w", err)
	}
	return p, nil
}

// secureCookie reports whether the session cookie should carry Secure. The
// default trusts only the request TLS state or X-Forwarded-Proto: https.
func (a *Auth) secureCookie(r *http.Request) bool {
	if a.secure != nil {
		return a.secure(r)
	}
	if r == nil {
		return false
	}
	if r.TLS != nil {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https")
}

func (a *Auth) setSessionCookie(w http.ResponseWriter, r *http.Request, value string, now time.Time) {
	//nolint:gosec // G124: Secure is set conditionally by secureCookie per the console contract.
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    value,
		Path:     sessionCookiePath,
		HttpOnly: true,
		Secure:   a.secureCookie(r),
		SameSite: http.SameSiteStrictMode,
		MaxAge:   int(sessionLifetime.Seconds()),
		Expires:  now.Add(sessionLifetime),
	})
}

func (a *Auth) clearSessionCookie(w http.ResponseWriter, r *http.Request) {
	//nolint:gosec // G124: Secure is set conditionally by secureCookie per the console contract.
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     sessionCookiePath,
		HttpOnly: true,
		Secure:   a.secureCookie(r),
		SameSite: http.SameSiteStrictMode,
		MaxAge:   -1,
		Expires:  time.Unix(0, 0).UTC(),
	})
}

// clientIP returns the host part of r.RemoteAddr only. X-Forwarded-For is
// deliberately ignored: behind a reverse proxy the throttle limit is then per
// proxy rather than per real client.
func clientIP(r *http.Request) string {
	if r == nil {
		return ""
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return strings.TrimSpace(r.RemoteAddr)
	}
	return host
}
