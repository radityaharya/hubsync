package hub

import (
	"context"
	"crypto/subtle"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	tokenauth "hubsync/internal/auth"
	"hubsync/internal/clock"
	"hubsync/internal/logging"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

// NodeLookup resolves a node's stored token hash and status.
type NodeLookup interface {
	// TokenHash returns the sha256 hash of the node's token and its status.
	// A missing node must return an error matching pgx.ErrNoRows.
	TokenHash(ctx context.Context, nodeID string) (hash []byte, status string, err error)
}

// PreviousTokenLookup is implemented by NodeLookup values that can also read
// the node's previous token grace entry from hs_meta (D-024). ok is false when
// no entry exists or the stored value is malformed; an expired entry is
// returned with ok true and the middleware rejects it using its clock.
type PreviousTokenLookup interface {
	PreviousTokenHash(ctx context.Context, nodeID string) (hash []byte, expires time.Time, ok bool, err error)
}

var authPrevLookupSQL = sqlfs.Must("auth_prev_lookup.sql")

// PreviousTokenHash reads token_prev:<nodeID> from hs_meta. A missing or
// malformed entry is treated as no previous token.
func (l *PoolNodeLookup) PreviousTokenHash(ctx context.Context, nodeID string) ([]byte, time.Time, bool, error) {
	if l == nil || l.pool == nil {
		return nil, time.Time{}, false, errors.New("hub: nil pool")
	}
	var value string
	err := l.pool.QueryRow(ctx, authPrevLookupSQL, tokenauth.PrevKey(nodeID)).Scan(&value)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, time.Time{}, false, nil
	}
	if err != nil {
		return nil, time.Time{}, false, fmt.Errorf("hub: lookup previous token: %w", err)
	}
	prev, err := tokenauth.ParsePrevious(value)
	if err != nil {
		return nil, time.Time{}, false, nil
	}
	return prev.Hash, prev.Expires, true, nil
}

var nodeIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

func validNodeID(s string) bool { return nodeIDPattern.MatchString(s) }

type nodeContextKey struct{}

type nodeStatusContextKey struct{}

// NodeFromContext returns the authenticated node id placed in ctx by Auth.
func NodeFromContext(ctx context.Context) (nodeID string, ok bool) {
	nodeID, ok = ctx.Value(nodeContextKey{}).(string)
	return nodeID, ok && nodeID != ""
}

// nodeStatusFromContext returns the hs_node.status that Auth read while
// authenticating this request. Handlers use it instead of reading hs_node a
// second time: the lookup was the most frequent hub statement, run twice per
// push and pull. The value is as fresh as the token check it came with.
func nodeStatusFromContext(ctx context.Context) (string, bool) {
	status, ok := ctx.Value(nodeStatusContextKey{}).(string)
	return status, ok
}

// HashToken returns the sha256 hash stored in hs_node.token_hash.
func HashToken(token string) []byte { return tokenauth.HashToken(token) }

// Auth returns middleware that authenticates a node by its bearer token and
// X-Node-Id header. Every authentication failure produces the same 401 body.
func Auth(l NodeLookup, log *slog.Logger) func(http.Handler) http.Handler {
	return AuthWithClock(l, log, clock.Real{})
}

// AuthWithClock is Auth using clk to evaluate previous-token grace expiry.
func AuthWithClock(l NodeLookup, log *slog.Logger, clk clock.Clock) func(http.Handler) http.Handler {
	if clk == nil {
		clk = clock.Real{}
	}
	return authWithLimiter(l, log, clk, newAuthLimiter(clk))
}

func authWithLimiter(l NodeLookup, log *slog.Logger, clk clock.Clock, lim *authLimiter) func(http.Handler) http.Handler {
	return authMiddleware(l, log, clk, lim, true)
}

func authMiddleware(l NodeLookup, log *slog.Logger, clk clock.Clock, lim *authLimiter, recordUse bool) func(http.Handler) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	if clk == nil {
		clk = clock.Real{}
	}
	if lim == nil {
		lim = newAuthLimiter(clk)
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ip := clientIP(r.RemoteAddr)
			fail := func(nodeID, reason string) {
				now := clk.Now().UTC()
				if ok, retry := lim.allow(now, ip, nodeID); !ok {
					log.Debug("auth rate limited", logging.KeyNodeID, nodeID)
					wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, retry, "too many failed auth attempts"))
					return
				}
				lim.recordFailure(now, ip, nodeID)
				log.Warn("auth failed", logging.KeyNodeID, nodeID, "reason", reason)
				wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
			}

			nodeID := strings.TrimSpace(r.Header.Get("X-Node-Id"))
			logNodeID := ""
			if validNodeID(nodeID) {
				logNodeID = nodeID
			}

			scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
			if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
				fail(logNodeID, "missing or malformed authorization header")
				return
			}
			if nodeID == "" {
				fail("", "missing X-Node-Id")
				return
			}
			if !validNodeID(nodeID) {
				fail("", "invalid X-Node-Id")
				return
			}

			// Unknown-node negative cache is the only pre-lookup rejection:
			// it cannot hide a valid token for an existing node.
			if lim.isUnknown(clk.Now().UTC(), nodeID) {
				fail(nodeID, "unknown node")
				return
			}

			hash, status, err := l.TokenHash(r.Context(), nodeID)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					lim.rememberUnknown(clk.Now().UTC(), nodeID)
					fail(nodeID, "unknown node")
					return
				}
				if status, _ := wire.Status(err); status == http.StatusTooManyRequests {
					log.Debug("auth lookup busy", logging.KeyNodeID, nodeID)
					wire.WriteError(w, err)
					return
				}
				if errors.Is(err, context.Canceled) {
					log.Debug("auth lookup canceled", logging.KeyNodeID, nodeID, "error", err)
					wire.WriteError(w, fmt.Errorf("hub: auth lookup: %w", err))
					return
				}
				log.Error("auth lookup failed", logging.KeyNodeID, nodeID, "error", err)
				wire.WriteError(w, fmt.Errorf("hub: auth lookup: %w", err))
				return
			}
			if len(hash) == 0 {
				fail(nodeID, "node has no token")
				return
			}
			tokenHash := HashToken(token)
			if subtle.ConstantTimeCompare(hash, tokenHash) != 1 {
				matched, lookupErr := previousTokenMatches(r.Context(), l, nodeID, tokenHash, clk.Now().UTC())
				if lookupErr != nil {
					if status, _ := wire.Status(lookupErr); status == http.StatusTooManyRequests {
						log.Debug("auth lookup busy", logging.KeyNodeID, nodeID)
						wire.WriteError(w, lookupErr)
						return
					}
					if errors.Is(lookupErr, context.Canceled) {
						log.Debug("auth lookup canceled", logging.KeyNodeID, nodeID, "error", lookupErr)
						wire.WriteError(w, fmt.Errorf("hub: auth lookup: %w", lookupErr))
						return
					}
					log.Error("auth lookup failed", logging.KeyNodeID, nodeID, "error", lookupErr)
					wire.WriteError(w, fmt.Errorf("hub: auth lookup: %w", lookupErr))
					return
				}
				if !matched {
					fail(nodeID, "token mismatch")
					return
				}
			}

			if recordUse {
				if rec, ok := l.(TokenUsageRecorder); ok {
					rec.RecordTokenUse(r.Context(), nodeID, clk.Now().UTC())
				}
			}

			ctx := context.WithValue(r.Context(), nodeContextKey{}, nodeID)
			ctx = context.WithValue(ctx, nodeStatusContextKey{}, status)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// previousTokenMatches checks tokenHash against the node's previous token
// entry while now is before its expiry. The compare is constant time.
func previousTokenMatches(ctx context.Context, l NodeLookup, nodeID string, tokenHash []byte, now time.Time) (bool, error) {
	pl, ok := l.(PreviousTokenLookup)
	if !ok {
		return false, nil
	}
	prevHash, expires, found, err := pl.PreviousTokenHash(ctx, nodeID)
	if err != nil {
		return false, err
	}
	if !found || len(prevHash) == 0 || !now.Before(expires) {
		return false, nil
	}
	return subtle.ConstantTimeCompare(prevHash, tokenHash) == 1, nil
}

// certMatchesNode reports whether cert identifies nodeID through its Subject
// CommonName, a DNS SAN equal to nodeID, or a URI SAN equal to nodeID or whose
// path last segment is nodeID.
func certMatchesNode(cert *x509.Certificate, nodeID string) bool {
	if cert == nil || nodeID == "" {
		return false
	}
	if cert.Subject.CommonName == nodeID {
		return true
	}
	for _, dns := range cert.DNSNames {
		if dns == nodeID {
			return true
		}
	}
	for _, u := range cert.URIs {
		if u == nil {
			continue
		}
		if u.String() == nodeID {
			return true
		}
		path := strings.Trim(u.Path, "/")
		if i := strings.LastIndexByte(path, '/'); i >= 0 {
			path = path[i+1:]
		}
		if path == nodeID {
			return true
		}
	}
	return false
}

// RequireNodeClientCert enforces that a request already authenticated by Auth
// carries a verified TLS client certificate whose subject/SAN matches the
// authenticated node id. It must run after Auth. Failures get the same 401
// unauthorized body as bearer token failures.
func RequireNodeClientCert(log *slog.Logger) func(http.Handler) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			nodeID, ok := NodeFromContext(r.Context())
			if !ok {
				wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
				return
			}
			fail := func(reason string) {
				log.Warn("auth failed", logging.KeyNodeID, nodeID, "reason", reason)
				wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
			}
			if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
				fail("client certificate required")
				return
			}
			if len(r.TLS.VerifiedChains) == 0 {
				fail("client certificate not verified")
				return
			}
			if !certMatchesNode(r.TLS.PeerCertificates[0], nodeID) {
				fail("client certificate does not match node")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// recordTokenUseMiddleware records token_last_used after all auth middlewares
// (including RequireNodeClientCert when mTLS is enabled) have succeeded.
func recordTokenUseMiddleware(l NodeLookup, clk clock.Clock) func(http.Handler) http.Handler {
	if clk == nil {
		clk = clock.Real{}
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if nodeID, ok := NodeFromContext(r.Context()); ok {
				if rec, ok := l.(TokenUsageRecorder); ok {
					rec.RecordTokenUse(r.Context(), nodeID, clk.Now().UTC())
				}
			}
			next.ServeHTTP(w, r)
		})
	}
}
