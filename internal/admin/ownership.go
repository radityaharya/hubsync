package admin

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	sqlfs "hubsync/sql"
)

// Ownership issue kinds.
const (
	// OwnershipKindWritePrivilege marks a role with a write privilege on a
	// table owned by the other side.
	OwnershipKindWritePrivilege = "write_privilege"
	// OwnershipKindOwnerNotHubsync marks a table whose owner is not the
	// hubsync role.
	OwnershipKindOwnerNotHubsync = "owner_not_hubsync"
	// OwnershipKindNoRoute is informational: the table has no enabled route.
	OwnershipKindNoRoute = "no_route"
)

// ErrOwnershipUnknownRole is returned when AppRoles names a role that does not
// exist in pg_roles.
var ErrOwnershipUnknownRole = errors.New("admin: ownership: unknown role")

var (
	adminOwnershipTablesSQL     = sqlfs.Must("admin_ownership_tables.sql")
	adminOwnershipRolesSQL      = sqlfs.Must("admin_ownership_roles.sql")
	adminOwnershipPrivilegesSQL = sqlfs.Must("admin_ownership_privileges.sql")
)

// OwnershipOptions selects what OwnershipCheck verifies.
type OwnershipOptions struct {
	// NodeGroup is the group of the database being checked: "hub" or "store".
	NodeGroup string
	// AppRoles are the application roles that must not write tables owned by
	// the other side. Empty means every user role in pg_roles except
	// superusers, "hubsync", the current user and predefined pg_* roles.
	AppRoles []string
}

// OwnershipIssue is one finding from OwnershipCheck.
type OwnershipIssue struct {
	Table     string
	Role      string
	Privilege string
	Kind      string
	Detail    string
}

func sortOwnershipIssues(issues []OwnershipIssue) {
	sort.Slice(issues, func(i, j int) bool {
		a, b := issues[i], issues[j]
		if a.Table != b.Table {
			return a.Table < b.Table
		}
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		if a.Role != b.Role {
			return a.Role < b.Role
		}
		ra, rb := privilegeRank(a.Privilege), privilegeRank(b.Privilege)
		if ra != rb {
			return ra < rb
		}
		if a.Privilege != b.Privilege {
			return a.Privilege < b.Privilege
		}
		return a.Detail < b.Detail
	})
}

func privilegeRank(priv string) int {
	switch priv {
	case "INSERT":
		return 1
	case "UPDATE":
		return 2
	case "DELETE":
		return 3
	case "TRUNCATE":
		return 4
	default:
		return 5
	}
}

// OwnershipCheck verifies that the application roles cannot write tables owned
// by the other side.
//
// On a store database it checks hub-owned tables: every enabled route for the
// table is hub -> store. On the hub database it checks spoke-owned tables:
// every enabled route for the table is store -> hub. Shared tables (routes
// both ways) are not checked. Tables without an enabled route are reported as
// no_route info. The table owner always has privileges, so an owner other than
// hubsync is reported as owner_not_hubsync and excluded from the write
// privilege check.
func OwnershipCheck(ctx context.Context, pool *pgxpool.Pool, opts OwnershipOptions) ([]OwnershipIssue, error) {
	if opts.NodeGroup != "hub" && opts.NodeGroup != "store" {
		return nil, fmt.Errorf("admin: ownership check: invalid node group %q (use hub or store)", opts.NodeGroup)
	}
	if pool == nil {
		return nil, errors.New("admin: ownership check: nil pool")
	}

	roles := make([]string, len(opts.AppRoles))
	copy(roles, opts.AppRoles)

	var issues []OwnershipIssue
	err := db.InTxOpts(ctx, pool,
		pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error {
			issues = issues[:0]
			if len(roles) > 0 {
				if err := checkOwnershipRoles(ctx, tx, roles); err != nil {
					return err
				}
			}

			rows, err := tx.Query(ctx, adminOwnershipTablesSQL)
			if err != nil {
				return fmt.Errorf("read tables and routes: %w", err)
			}
			var ownedTables, ownedOwners []string
			for rows.Next() {
				var table, owner string
				var enabled, hubToStore, storeToHub int
				if err := rows.Scan(&table, &owner, &enabled, &hubToStore, &storeToHub); err != nil {
					rows.Close()
					return fmt.Errorf("scan tables and routes: %w", err)
				}
				if enabled == 0 {
					issues = append(issues, OwnershipIssue{
						Table:  table,
						Kind:   OwnershipKindNoRoute,
						Detail: "table has no enabled route",
					})
					continue
				}
				owned := false
				switch opts.NodeGroup {
				case "store":
					owned = hubToStore == enabled
				case "hub":
					owned = storeToHub == enabled
				}
				if !owned || owner == "" {
					continue
				}
				if owner != "hubsync" {
					issues = append(issues, OwnershipIssue{
						Table:  table,
						Role:   owner,
						Kind:   OwnershipKindOwnerNotHubsync,
						Detail: fmt.Sprintf("table owner is %s, want hubsync", owner),
					})
				}
				ownedTables = append(ownedTables, table)
				ownedOwners = append(ownedOwners, owner)
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return fmt.Errorf("read tables and routes: %w", err)
			}
			rows.Close()

			if len(ownedTables) == 0 {
				return nil
			}
			detail := "role has write privilege on a hub-owned table"
			if opts.NodeGroup == "hub" {
				detail = "role has write privilege on a spoke-owned table"
			}
			prows, err := tx.Query(ctx, adminOwnershipPrivilegesSQL, ownedTables, ownedOwners, roles)
			if err != nil {
				return fmt.Errorf("read table privileges: %w", err)
			}
			for prows.Next() {
				var table, role, priv string
				if err := prows.Scan(&table, &role, &priv); err != nil {
					prows.Close()
					return fmt.Errorf("scan table privileges: %w", err)
				}
				issues = append(issues, OwnershipIssue{
					Table:     table,
					Role:      role,
					Privilege: priv,
					Kind:      OwnershipKindWritePrivilege,
					Detail:    detail,
				})
			}
			if err := prows.Err(); err != nil {
				prows.Close()
				return fmt.Errorf("read table privileges: %w", err)
			}
			prows.Close()
			return nil
		})
	if err != nil {
		if errors.Is(err, ErrOwnershipUnknownRole) {
			return nil, err
		}
		return nil, fmt.Errorf("admin: ownership check: %w", err)
	}
	sortOwnershipIssues(issues)
	return issues, nil
}

func checkOwnershipRoles(ctx context.Context, tx pgx.Tx, roles []string) error {
	rows, err := tx.Query(ctx, adminOwnershipRolesSQL, roles)
	if err != nil {
		return fmt.Errorf("read pg_roles: %w", err)
	}
	defer rows.Close()
	existing := make(map[string]bool, len(roles))
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return fmt.Errorf("scan pg_roles: %w", err)
		}
		existing[name] = true
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read pg_roles: %w", err)
	}
	for _, role := range roles {
		if !existing[role] {
			return fmt.Errorf("%w: %s", ErrOwnershipUnknownRole, role)
		}
	}
	return nil
}
