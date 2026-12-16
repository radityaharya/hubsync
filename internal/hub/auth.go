package hub

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/logging"
	"hubsync/internal/wire"
)

// NodeLookup resolves a node's stored token hash and status.
type NodeLookup interface {
	// TokenHash returns the sha256 hash of the node's token and its status.
	// A missing node must return an error matching pgx.ErrNoRows.
	TokenHash(ctx context.Context, nodeID string) (hash []byte, status string, err error)
}

var nodeIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

func validNodeID(s string) bool { return nodeIDPattern.MatchString(s) }

type nodeContextKey struct{}

// NodeFromContext returns the authenticated node id placed in ctx by Auth.
func NodeFromContext(ctx context.Context) (nodeID string, ok bool) {
	nodeID, ok = ctx.Value(nodeContextKey{}).(string)
	return nodeID, ok && nodeID != ""
}

// HashToken returns the sha256 hash stored in hs_node.token_hash.
func HashToken(token string) []byte {
	sum := sha256.Sum256([]byte(token))
	return sum[:]
}

// Auth returns middleware that authenticates a node by its bearer token and
// X-Node-Id header. Every authentication failure produces the same 401 body.
func Auth(l NodeLookup, log *slog.Logger) func(http.Handler) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fail := func(nodeID, reason string) {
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

			hash, _, err := l.TokenHash(r.Context(), nodeID)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					fail(nodeID, "unknown node")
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
			if subtle.ConstantTimeCompare(hash, HashToken(token)) != 1 {
				fail(nodeID, "token mismatch")
				return
			}

			ctx := context.WithValue(r.Context(), nodeContextKey{}, nodeID)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}
