package admin

import (
	"context"
	"reflect"
	"strings"
	"testing"
)

func TestOwnershipCheck_InvalidGroup(t *testing.T) {
	tests := []struct {
		name      string
		group     string
		wantError string
	}{
		{name: "empty", group: "", wantError: "group"},
		{name: "unknown", group: "branch", wantError: "group"},
		{name: "hub", group: "hub"},
		{name: "store", group: "store"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Valid groups reach the nil-pool check; invalid groups are rejected first.
			_, err := OwnershipCheck(context.Background(), nil, OwnershipOptions{NodeGroup: tc.group})
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("OwnershipCheck(%q) err = %v, want error containing %q", tc.group, err, tc.wantError)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "pool") {
				t.Fatalf("OwnershipCheck(%q) with nil pool err = %v, want pool error", tc.group, err)
			}
		})
	}
}

func TestSortOwnershipIssues(t *testing.T) {
	issues := []OwnershipIssue{
		{Table: "public.b", Kind: OwnershipKindNoRoute, Detail: "table has no enabled route"},
		{Table: "public.a", Kind: OwnershipKindWritePrivilege, Role: "app", Privilege: "TRUNCATE"},
		{Table: "public.a", Kind: OwnershipKindWritePrivilege, Role: "app", Privilege: "UPDATE"},
		{Table: "public.a", Kind: OwnershipKindWritePrivilege, Role: "app", Privilege: "INSERT"},
		{Table: "public.a", Kind: OwnershipKindOwnerNotHubsync, Role: "postgres"},
		{Table: "public.a", Kind: OwnershipKindWritePrivilege, Role: "app", Privilege: "DELETE"},
	}
	want := []OwnershipIssue{
		{Table: "public.a", Kind: OwnershipKindOwnerNotHubsync, Role: "postgres"},
		{Table: "public.a", Kind: OwnershipKindWritePrivilege, Role: "app", Privilege: "INSERT"},
		{Table: "public.a", Kind: OwnershipKindWritePrivilege, Role: "app", Privilege: "UPDATE"},
		{Table: "public.a", Kind: OwnershipKindWritePrivilege, Role: "app", Privilege: "DELETE"},
		{Table: "public.a", Kind: OwnershipKindWritePrivilege, Role: "app", Privilege: "TRUNCATE"},
		{Table: "public.b", Kind: OwnershipKindNoRoute, Detail: "table has no enabled route"},
	}
	sortOwnershipIssues(issues)
	if !reflect.DeepEqual(issues, want) {
		t.Fatalf("sortOwnershipIssues =\n%+v\nwant\n%+v", issues, want)
	}
}
