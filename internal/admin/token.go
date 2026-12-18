package admin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	tokenauth "hubsync/internal/auth"
	"hubsync/internal/clock"
	"hubsync/internal/config"
	"hubsync/internal/db"
	sqlfs "hubsync/sql"
)

var (
	// ErrTokenHubNode is returned when a token command targets the hub node.
	ErrTokenHubNode = errors.New("admin: cannot manage token for the hub node")
	// ErrTokenNoHash is returned when a store node has a NULL token_hash.
	ErrTokenNoHash = errors.New("admin: node has no token")

	authRotateLockSQL       = sqlfs.Must("auth_rotate_lock.sql")
	authRotatePrevUpsertSQL = sqlfs.Must("auth_rotate_prev_upsert.sql")
	authRotatePrevDeleteSQL = sqlfs.Must("auth_rotate_prev_delete.sql")
	authRotateSetHashSQL    = sqlfs.Must("auth_rotate_set_hash.sql")
	authRotateSetRotatedSQL = sqlfs.Must("auth_rotate_set_rotated.sql")
	authTokenListSQL        = sqlfs.Must("auth_token_list.sql")
	authNodeGetSQL          = sqlfs.Must("auth_node_get.sql")
	authPrevLookupSQL       = sqlfs.Must("auth_prev_lookup.sql")

	authSecurityHSSQL        = sqlfs.Must("auth_security_hs_privileges.sql")
	authSecurityTokenHashSQL = sqlfs.Must("auth_security_token_hash.sql")
)

// RotateTokenOptions configures RotateToken.
type RotateTokenOptions struct {
	NodeID string
	Grace  time.Duration
	Clock  clock.Clock // nil = clock.Real{}
	Rand   io.Reader   // required; injectable randomness
}

// RotateTokenResult is the outcome of RotateToken. Token is the new plaintext
// token and must be delivered to the spoke without logging it.
type RotateTokenResult struct {
	Token           string
	PreviousExpires time.Time // zero when Grace is zero
}

// RotateToken issues a new token for a store node in one transaction. The
// current token_hash is copied to hs_meta key token_prev:<node_id> with expiry
// now+Grace, or the previous key is deleted when Grace is 0, then hs_node's
// token_hash is replaced. Nothing else about the node is changed.
func RotateToken(ctx context.Context, pool *pgxpool.Pool, o RotateTokenOptions) (RotateTokenResult, error) {
	if pool == nil {
		return RotateTokenResult{}, errors.New("admin: rotate token: nil pool")
	}
	if o.NodeID == "" {
		return RotateTokenResult{}, errors.New("admin: rotate token: node id is required")
	}
	if o.Grace < 0 {
		return RotateTokenResult{}, fmt.Errorf("admin: rotate token: grace must not be negative (got %s)", o.Grace)
	}
	clk := o.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	token, newHash, err := tokenauth.NewToken(o.Rand)
	if err != nil {
		return RotateTokenResult{}, fmt.Errorf("admin: rotate token: %w", err)
	}
	now := clk.Now().UTC()
	var prevExpires time.Time
	if o.Grace > 0 {
		prevExpires = now.Add(o.Grace).UTC()
	}

	err = db.InTx(ctx, pool, func(tx pgx.Tx) error {
		var group string
		var oldHash []byte
		err := tx.QueryRow(ctx, authRotateLockSQL, o.NodeID).Scan(&group, &oldHash)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s", ErrNodeNotFound, o.NodeID)
		}
		if err != nil {
			return fmt.Errorf("lock hs_node row: %w", err)
		}
		if group == "hub" || o.NodeID == "hub" {
			return fmt.Errorf("%w: %s", ErrTokenHubNode, o.NodeID)
		}
		if len(oldHash) == 0 {
			return fmt.Errorf("%w: %s", ErrTokenNoHash, o.NodeID)
		}

		key := tokenauth.PrevKey(o.NodeID)
		if o.Grace > 0 {
			if _, err := tx.Exec(ctx, authRotatePrevUpsertSQL, key,
				tokenauth.FormatPrevious(oldHash, prevExpires)); err != nil {
				return fmt.Errorf("store previous token: %w", err)
			}
		} else {
			if _, err := tx.Exec(ctx, authRotatePrevDeleteSQL, key); err != nil {
				return fmt.Errorf("delete previous token: %w", err)
			}
		}
		if _, err := tx.Exec(ctx, authRotateSetHashSQL, o.NodeID, newHash); err != nil {
			return fmt.Errorf("set token_hash: %w", err)
		}
		if _, err := tx.Exec(ctx, authRotateSetRotatedSQL, tokenauth.RotatedKey(o.NodeID), now.Format(time.RFC3339Nano)); err != nil {
			return fmt.Errorf("record token rotation time: %w", err)
		}
		return nil
	})
	if err != nil {
		return RotateTokenResult{}, fmt.Errorf("admin: rotate token for %q: %w", o.NodeID, err)
	}
	return RotateTokenResult{Token: token, PreviousExpires: prevExpires}, nil
}

// TokenStatus describes the previous-token grace entry for a node. It never
// carries hashes.
type TokenStatus struct {
	NodeID            string
	PreviousPresent   bool
	PreviousValid     bool
	PreviousMalformed bool
	PreviousExpires   time.Time
}

// GetTokenStatus reports whether nodeID has a previous token that is still
// valid at clk.Now() and when it expires. It never returns hash material.
func GetTokenStatus(ctx context.Context, pool *pgxpool.Pool, nodeID string, clk clock.Clock) (TokenStatus, error) {
	if pool == nil {
		return TokenStatus{}, errors.New("admin: token status: nil pool")
	}
	if nodeID == "" {
		return TokenStatus{}, errors.New("admin: token status: node id is required")
	}
	if clk == nil {
		clk = clock.Real{}
	}
	var group string
	var hash []byte
	err := pool.QueryRow(ctx, authNodeGetSQL, nodeID).Scan(&group, &hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return TokenStatus{}, fmt.Errorf("%w: %s", ErrNodeNotFound, nodeID)
	}
	if err != nil {
		return TokenStatus{}, fmt.Errorf("admin: token status %q: read hs_node: %w", nodeID, err)
	}
	if group == "hub" || nodeID == "hub" {
		return TokenStatus{}, fmt.Errorf("%w: %s", ErrTokenHubNode, nodeID)
	}

	st := TokenStatus{NodeID: nodeID}
	var value string
	err = pool.QueryRow(ctx, authPrevLookupSQL, tokenauth.PrevKey(nodeID)).Scan(&value)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return st, nil
	case err != nil:
		return TokenStatus{}, fmt.Errorf("admin: token status %q: read hs_meta: %w", nodeID, err)
	}
	st.PreviousPresent = true
	prev, perr := tokenauth.ParsePrevious(value)
	if perr != nil {
		st.PreviousMalformed = true
		return st, nil
	}
	st.PreviousExpires = prev.Expires.UTC()
	st.PreviousValid = prev.ValidAt(clk.Now().UTC())
	return st, nil
}

// TokenListEntry is one store node's token metadata for ListTokens. It never
// carries hashes or tokens.
type TokenListEntry struct {
	NodeID     string
	CreatedAt  time.Time
	RotatedAt  *time.Time
	LastUsedAt *time.Time
}

// ListTokens returns store nodes with a token and their token metadata:
// creation time from hs_node.created_at, last rotation time from hs_meta
// token_rotated:<node_id>, and last successful authentication time from
// hs_meta token_last_used:<node_id>. It never returns hash or token material.
func ListTokens(ctx context.Context, pool *pgxpool.Pool) ([]TokenListEntry, error) {
	if pool == nil {
		return nil, errors.New("admin: token list: nil pool")
	}
	rows, err := pool.Query(ctx, authTokenListSQL)
	if err != nil {
		return nil, fmt.Errorf("admin: token list: %w", err)
	}
	defer rows.Close()
	out := make([]TokenListEntry, 0)
	for rows.Next() {
		var e TokenListEntry
		var rotated, lastUsed string
		if err := rows.Scan(&e.NodeID, &e.CreatedAt, &rotated, &lastUsed); err != nil {
			return nil, fmt.Errorf("admin: token list: scan: %w", err)
		}
		e.CreatedAt = e.CreatedAt.UTC()
		if t, ok := parseMetaTime(rotated); ok {
			e.RotatedAt = &t
		}
		if t, ok := parseMetaTime(lastUsed); ok {
			e.LastUsedAt = &t
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("admin: token list: rows: %w", err)
	}
	return out, nil
}

func parseMetaTime(raw string) (time.Time, bool) {
	if raw == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}

// Security issue kinds.
const (
	SecurityKindRolePrivilege     = "role_hs_privilege"
	SecurityKindTokenHashReadable = "token_hash_readable"
	SecurityKindHubPlaintext      = "hub_insecure_plaintext"
	SecurityKindConsolePlaintext  = "hub_console_insecure_plaintext"
	SecurityKindTokenFilePerms    = "token_file_permissions"
)

// SecurityIssue is one finding from CheckSecurity or CheckConfigSecurity.
type SecurityIssue struct {
	Kind   string
	Role   string
	Table  string
	Detail string
}

func (i SecurityIssue) String() string {
	switch i.Kind {
	case SecurityKindRolePrivilege:
		return fmt.Sprintf("%s: role %s has privileges on %s", i.Kind, i.Role, i.Table)
	case SecurityKindTokenHashReadable:
		return fmt.Sprintf("%s: role %s can read hs_node.token_hash", i.Kind, i.Role)
	default:
		return fmt.Sprintf("%s: %s", i.Kind, i.Detail)
	}
}

func sortSecurityIssues(issues []SecurityIssue) {
	sort.Slice(issues, func(i, j int) bool {
		a, b := issues[i], issues[j]
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		if a.Role != b.Role {
			return a.Role < b.Role
		}
		if a.Table != b.Table {
			return a.Table < b.Table
		}
		return a.Detail < b.Detail
	})
}

// CheckSecurity reports database security issues: non-superuser roles other
// than hubsync that have any privilege on an hs_* table, and roles that can
// read hs_node.token_hash.
func CheckSecurity(ctx context.Context, pool *pgxpool.Pool) ([]SecurityIssue, error) {
	if pool == nil {
		return nil, errors.New("admin: security check: nil pool")
	}
	var issues []SecurityIssue
	err := db.InTxOpts(ctx, pool,
		pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error {
			issues = issues[:0]
			rows, err := tx.Query(ctx, authSecurityHSSQL)
			if err != nil {
				return fmt.Errorf("check hs_* table privileges: %w", err)
			}
			for rows.Next() {
				var role, table string
				if err := rows.Scan(&role, &table); err != nil {
					rows.Close()
					return fmt.Errorf("scan hs_* privileges: %w", err)
				}
				issues = append(issues, SecurityIssue{
					Kind: SecurityKindRolePrivilege, Role: role, Table: table,
				})
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return fmt.Errorf("check hs_* table privileges: %w", err)
			}
			rows.Close()

			rows, err = tx.Query(ctx, authSecurityTokenHashSQL)
			if err != nil {
				return fmt.Errorf("check hs_node.token_hash privileges: %w", err)
			}
			for rows.Next() {
				var role string
				if err := rows.Scan(&role); err != nil {
					rows.Close()
					return fmt.Errorf("scan token_hash privileges: %w", err)
				}
				issues = append(issues, SecurityIssue{
					Kind: SecurityKindTokenHashReadable, Role: role,
				})
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return fmt.Errorf("check hs_node.token_hash privileges: %w", err)
			}
			rows.Close()
			return nil
		})
	if err != nil {
		return nil, fmt.Errorf("admin: security check: %w", err)
	}
	sortSecurityIssues(issues)
	return issues, nil
}

// CheckConfigSecurity reports configuration security issues: a hub serving
// plaintext HTTP on a non-loopback listener, and an agent token file whose
// permission mode has bits other than 0400.
func CheckConfigSecurity(cfg *config.Config) []SecurityIssue {
	if cfg == nil {
		return nil
	}
	var issues []SecurityIssue
	if cfg.Role == config.RoleHub && cfg.Hub.InsecurePlaintext && !config.IsLoopbackListen(cfg.Hub.Listen) {
		issues = append(issues, SecurityIssue{
			Kind:   SecurityKindHubPlaintext,
			Detail: fmt.Sprintf("hub.insecure_plaintext is true on non-loopback listener %q", cfg.Hub.Listen),
		})
	}
	if listen, risky := cfg.ConsolePlaintextRemote(); risky {
		detail := fmt.Sprintf("console is enabled on non-loopback plaintext listener %q", listen)
		if cfg.Hub.Console.AllowPlaintextRemote {
			detail += " (explicitly overridden by hub.console.allow_plaintext_remote)"
		}
		issues = append(issues, SecurityIssue{
			Kind:   SecurityKindConsolePlaintext,
			Detail: detail,
		})
	}
	if cfg.Role == config.RoleAgent && cfg.Agent.TokenFile != "" {
		info, err := os.Stat(cfg.Agent.TokenFile)
		if err != nil {
			issues = append(issues, SecurityIssue{
				Kind:   SecurityKindTokenFilePerms,
				Detail: fmt.Sprintf("cannot stat agent token_file %s: %v", cfg.Agent.TokenFile, err),
			})
		} else {
			perm := info.Mode().Perm()
			if perm&^os.FileMode(0o400) != 0 {
				issues = append(issues, SecurityIssue{
					Kind:   SecurityKindTokenFilePerms,
					Detail: fmt.Sprintf("agent token_file %s has mode %04o, want 0400", cfg.Agent.TokenFile, perm),
				})
			}
		}
	}
	return issues
}
