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
	"net/netip"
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

// remoteHost returns the host part of r.RemoteAddr without brackets.
func remoteHost(r *http.Request) string {
	if r == nil {
		return ""
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = strings.TrimSpace(r.RemoteAddr)
	}
	return strings.Trim(host, "[]")
}

// trustedPeer reports whether the direct peer of r is inside one of the
// configured trusted_proxies CIDRs.
func (a *Auth) trustedPeer(r *http.Request) bool {
	if a == nil || len(a.trusted) == 0 {
		return false
	}
	ip, err := netip.ParseAddr(remoteHost(r))
	if err != nil {
		return false
	}
	ip = ip.Unmap()
	for _, p := range a.trusted {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}

// secureCookie reports whether the session cookie should carry Secure. The
// default trusts the request TLS state, and X-Forwarded-Proto: https only when
// the direct peer is a configured trusted proxy.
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
	if !a.trustedPeer(r) {
		return false
	}
	rawProto := strings.Join(r.Header.Values("X-Forwarded-Proto"), ",")
	parts := strings.Split(rawProto, ",")
	for i := len(parts) - 1; i >= 0; i-- {
		if proto := strings.TrimSpace(parts[i]); proto != "" {
			return strings.EqualFold(proto, "https")
		}
	}
	return false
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
// deliberately ignored by this package-level helper; Auth.clientIP uses it
// only when the direct peer is a configured trusted proxy.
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

// clientIP returns the real client address for throttling. When the direct
// peer is a trusted proxy, X-Forwarded-For is walked from right to left
// skipping trusted proxy hops; otherwise (or when the header is unusable) the
// peer address from RemoteAddr is used.
func (a *Auth) clientIP(r *http.Request) string {
	remote := clientIP(r)
	if a == nil || !a.trustedPeer(r) {
		return remote
	}
	raw := strings.Join(r.Header.Values("X-Forwarded-For"), ",")
	if strings.TrimSpace(raw) == "" {
		return remote
	}
	parts := strings.Split(raw, ",")
	leftmost := ""
	for i := len(parts) - 1; i >= 0; i-- {
		s := strings.TrimSpace(parts[i])
		if s == "" {
			continue
		}
		ip, err := netip.ParseAddr(strings.Trim(s, "[]"))
		if err != nil {
			return remote
		}
		ip = ip.Unmap()
		leftmost = ip.String()
		if !a.inTrusted(ip) {
			return ip.String()
		}
	}
	if leftmost != "" {
		return leftmost
	}
	return remote
}

func (a *Auth) inTrusted(ip netip.Addr) bool {
	for _, p := range a.trusted {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}
