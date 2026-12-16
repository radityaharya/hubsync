package main

import (
	"bytes"
	"strings"
	"testing"

	"hubsync/internal/admin"
	"hubsync/internal/config"
)

func TestAdminOwnershipCmd_Flags(t *testing.T) {
	root := newAdminCmd()
	ownership, _, err := root.Find([]string{"ownership"})
	if err != nil {
		t.Fatalf("find ownership command: %v", err)
	}
	if ownership.Name() != "ownership" {
		t.Fatalf("ownership command name = %q", ownership.Name())
	}
	check, _, err := root.Find([]string{"ownership", "check"})
	if err != nil {
		t.Fatalf("find ownership check command: %v", err)
	}
	groupFlag := check.Flags().Lookup("group")
	if groupFlag == nil || groupFlag.DefValue != "" {
		t.Fatalf("check --group flag = %+v, want defined with empty default", groupFlag)
	}
	roleFlag := check.Flags().Lookup("role")
	if roleFlag == nil || roleFlag.DefValue != "[]" {
		t.Fatalf("check --role flag = %+v, want defined with empty default", roleFlag)
	}
	if err := check.ParseFlags([]string{"--group", "hub", "--role", "app_rw", "--role", "app_ro"}); err != nil {
		t.Fatalf("parse ownership check flags: %v", err)
	}
	if got, err := check.Flags().GetString("group"); err != nil || got != "hub" {
		t.Errorf("--group = %q, %v; want hub", got, err)
	}
	roles, err := check.Flags().GetStringArray("role")
	if err != nil {
		t.Fatalf("get --role: %v", err)
	}
	if strings.Join(roles, ",") != "app_rw,app_ro" {
		t.Errorf("--role = %v, want [app_rw app_ro]", roles)
	}
}

func TestAdminOwnershipResolve_GroupDefault(t *testing.T) {
	tests := []struct {
		name    string
		cfg     *config.Config
		group   string
		roles   []string
		want    admin.OwnershipOptions
		wantErr bool
	}{
		{
			name: "hub config role",
			cfg:  &config.Config{Role: config.RoleHub},
			want: admin.OwnershipOptions{NodeGroup: "hub"},
		},
		{
			name: "agent config role",
			cfg:  &config.Config{Role: config.RoleAgent},
			want: admin.OwnershipOptions{NodeGroup: "store"},
		},
		{
			name:  "flag overrides config",
			cfg:   &config.Config{Role: config.RoleAgent},
			group: "hub",
			roles: []string{"app_rw"},
			want:  admin.OwnershipOptions{NodeGroup: "hub", AppRoles: []string{"app_rw"}},
		},
		{
			name:    "invalid group",
			cfg:     &config.Config{Role: config.RoleHub},
			group:   "branch",
			wantErr: true,
		},
		{
			name:    "no group and no role",
			cfg:     &config.Config{},
			wantErr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveOwnershipOptions(tc.cfg, tc.group, tc.roles)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("resolveOwnershipOptions = %+v, want error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveOwnershipOptions: %v", err)
			}
			if got.NodeGroup != tc.want.NodeGroup ||
				strings.Join(got.AppRoles, ",") != strings.Join(tc.want.AppRoles, ",") {
				t.Fatalf("resolveOwnershipOptions = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestAdminOwnership_OutputGolden(t *testing.T) {
	issues := []admin.OwnershipIssue{
		{
			Table:     "public.product",
			Role:      "app_rw",
			Privilege: "INSERT",
			Kind:      admin.OwnershipKindWritePrivilege,
			Detail:    "role has write privilege on a hub-owned table",
		},
		{
			Table:  "public.price",
			Role:   "postgres",
			Kind:   admin.OwnershipKindOwnerNotHubsync,
			Detail: "table owner is postgres, want hubsync",
		},
		{
			Table:  "public.unrouted",
			Kind:   admin.OwnershipKindNoRoute,
			Detail: "table has no enabled route",
		},
	}
	var buf bytes.Buffer
	if err := writeOwnershipIssues(&buf, issues); err != nil {
		t.Fatalf("writeOwnershipIssues: %v", err)
	}
	want := "public.product: write_privilege: app_rw has INSERT\n" +
		"public.price: owner_not_hubsync: postgres\n" +
		"public.unrouted: no_route: table has no enabled route\n"
	if buf.String() != want {
		t.Fatalf("ownership output =\n%q\nwant\n%q", buf.String(), want)
	}
}

func TestAdminOwnership_ExitCode(t *testing.T) {
	tests := []struct {
		name   string
		issues []admin.OwnershipIssue
		want   int
	}{
		{name: "clean", want: 0},
		{name: "no_route info only", issues: []admin.OwnershipIssue{
			{Table: "public.unrouted", Kind: admin.OwnershipKindNoRoute},
		}, want: 0},
		{name: "write privilege issue", issues: []admin.OwnershipIssue{
			{Table: "public.product", Kind: admin.OwnershipKindWritePrivilege, Role: "app_rw", Privilege: "INSERT"},
		}, want: 3},
		{name: "owner issue", issues: []admin.OwnershipIssue{
			{Table: "public.product", Kind: admin.OwnershipKindOwnerNotHubsync, Role: "postgres"},
		}, want: 3},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ownershipExitCode(tc.issues); got != tc.want {
				t.Fatalf("ownershipExitCode = %d, want %d", got, tc.want)
			}
		})
	}
}
