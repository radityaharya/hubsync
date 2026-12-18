package hub

import (
	"context"
	"crypto/subtle"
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
			fail := func(nodeID, reason string) {
				lim.recordFailure(clk.Now().UTC(), clientIP(r.RemoteAddr), nodeID)
				log.Warn("auth failed", logging.KeyNodeID, nodeID, "reason", reason)
				wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
			}

			nodeID := strings.TrimSpace(r.Header.Get("X-Node-Id"))
			logNodeID := ""
			if validNodeID(nodeID) {
				logNodeID = nodeID
			}
			ip := clientIP(r.RemoteAddr)

			// Cheap pre-auth checks: rate limiting and the unknown-node
			// negative cache run before any DB lookup.
			now := clk.Now().UTC()
			if ok, retry := lim.allow(now, ip, logNodeID); !ok {
				log.Debug("auth rate limited", logging.KeyNodeID, logNodeID)
				wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, retry, "too many failed auth attempts"))
				return
			}
			if logNodeID != "" && lim.isUnknown(now, logNodeID) {
				fail(logNodeID, "unknown node")
				return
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
