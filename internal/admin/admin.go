// Package admin implements administrative operations.
package admin

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"regexp"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/nodestate"
	sqlfs "hubsync/sql"
)

var adminInsertNodeSQL = sqlfs.Must("admin_insert_node.sql")

// ErrNodeExists is returned when a node with the same node_id is already registered.
var ErrNodeExists = errors.New("admin: node already exists")

var nodeIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

func validateNode(nodeID, group string) error {
	if !nodeIDPattern.MatchString(nodeID) {
		return fmt.Errorf("admin: invalid node_id %q", nodeID)
	}
	switch group {
	case "hub":
		if nodeID != "hub" {
			return fmt.Errorf("admin: group hub requires node_id hub, got %q", nodeID)
		}
	case "store":
		if nodeID == "hub" {
			return fmt.Errorf("admin: group store cannot use node_id hub")
		}
	default:
		return fmt.Errorf("admin: invalid node group %q", group)
	}
	return nil
}

func generateToken(r io.Reader) (string, []byte, error) {
	if r == nil {
		return "", nil, errors.New("admin: nil random source")
	}
	var b [32]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return "", nil, fmt.Errorf("admin: read token randomness: %w", err)
	}
	token := base64.RawURLEncoding.EncodeToString(b[:])
	return token, hashToken(token), nil
}

func hashToken(token string) []byte {
	sum := sha256.Sum256([]byte(token))
	return sum[:]
}

// RegisterNode inserts hs_node(node_id, node_group, token_hash, status).
// For group store it generates 32 bytes from r, returns the base64url token and
// stores only its sha256 with status needs_load. For group hub token_hash is
// NULL, status is active and the returned token is empty. An existing node_id
// returns ErrNodeExists.
func RegisterNode(ctx context.Context, pool *pgxpool.Pool, nodeID, group string, r io.Reader) (token string, err error) {
	if err := validateNode(nodeID, group); err != nil {
		return "", err
	}
	var hash []byte
	status := string(nodestate.NeedsLoad)
	if group == "hub" {
		status = string(nodestate.Active)
	} else {
		token, hash, err = generateToken(r)
		if err != nil {
			return "", err
		}
	}
	if err := insertNode(ctx, pool, nodeID, group, hash, status); err != nil {
		return "", err
	}
	return token, nil
}

// RegisterNodeWithToken registers a node using an existing token. The token is
// stored as its sha256 for group store; group hub stores a NULL hash and is active.
func RegisterNodeWithToken(ctx context.Context, pool *pgxpool.Pool, nodeID, group, token string) error {
	if err := validateNode(nodeID, group); err != nil {
		return err
	}
	var hash []byte
	status := string(nodestate.NeedsLoad)
	if group == "hub" {
		status = string(nodestate.Active)
	} else {
		if token == "" {
			return errors.New("admin: token is required")
		}
		hash = hashToken(token)
	}
	return insertNode(ctx, pool, nodeID, group, hash, status)
}

// insertNode registers a node and clears any skip-outbox-drain override left
// behind for the same node id, so a recycled or re-registered id cannot inherit
// a stale override. A duplicate registration fails before clearing it.
func insertNode(ctx context.Context, pool *pgxpool.Pool, nodeID, group string, hash []byte, status string) error {
	return db.InTx(ctx, pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, adminInsertNodeSQL, nodeID, group, hash, status)
		if err != nil {
			return fmt.Errorf("admin: register node %s: %w", nodeID, err)
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("%w: %s", ErrNodeExists, nodeID)
		}
		if _, err := tx.Exec(ctx, adminReloadSkipOutboxDrainClearSQL, nodeID); err != nil {
			return fmt.Errorf("admin: clear skip outbox drain for %s: %w", nodeID, err)
		}
		return nil
	})
}
