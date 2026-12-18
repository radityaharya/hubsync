package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/config"
)

func TestM4Security_TokenCmd_FlagsAndTree(t *testing.T) {
	root := newAdminCmd()
	sub, _, err := root.Find([]string{"node", "token", "rotate"})
	if err != nil {
		t.Fatalf("find admin node token rotate: %v", err)
	}
	if sub.Name() != "rotate" {
		t.Fatalf("subcommand = %q, want rotate", sub.Name())
	}
	show, _, err := root.Find([]string{"node", "token", "show"})
	if err != nil {
		t.Fatalf("find admin node token show: %v", err)
	}
	if show.Name() != "show" {
		t.Fatalf("subcommand = %q, want show", show.Name())
	}
	list, _, err := root.Find([]string{"node", "token", "list"})
	if err != nil {
		t.Fatalf("find admin node token list: %v", err)
	}
	if list.Name() != "list" {
		t.Fatalf("subcommand = %q, want list", list.Name())
	}
	sec, _, err := root.Find([]string{"security", "check"})
	if err != nil {
		t.Fatalf("find admin security check: %v", err)
	}
	if sec.Name() != "check" {
		t.Fatalf("subcommand = %q, want check", sec.Name())
	}

	rotate := newAdminNodeTokenRotateCmd()
	for name, want := range map[string]string{
		"node":       "",
		"grace":      "24h0m0s",
		"token-file": "",
	} {
		f := rotate.Flags().Lookup(name)
		if f == nil {
			t.Fatalf("rotate flag --%s not defined", name)
		}
		if f.DefValue != want {
			t.Errorf("flag --%s default = %q, want %q", name, f.DefValue, want)
		}
	}
	if err := rotate.ParseFlags([]string{"--node", "store-017", "--grace", "2h", "--token-file", "/tmp/x"}); err != nil {
		t.Fatalf("ParseFlags: %v", err)
	}
	if got, _ := rotate.Flags().GetString("node"); got != "store-017" {
		t.Errorf("parsed --node = %q", got)
	}
	if got, _ := rotate.Flags().GetDuration("grace"); got != 2*time.Hour {
		t.Errorf("parsed --grace = %s", got)
	}
	if got, _ := rotate.Flags().GetString("token-file"); got != "/tmp/x" {
		t.Errorf("parsed --token-file = %q", got)
	}

	showCmd := newAdminNodeTokenShowCmd()
	if f := showCmd.Flags().Lookup("node"); f == nil || f.DefValue != "" {
		t.Fatalf("show --node flag = %v", f)
	}
}

func TestM4Security_ResolveTokenGrace(t *testing.T) {
	cases := []struct {
		name        string
		cfg         *config.Config
		flag        time.Duration
		flagChanged bool
		want        time.Duration
		wantErr     bool
	}{
		{"nil config defaults to 24h", nil, 24 * time.Hour, false, 24 * time.Hour, false},
		{"config token_grace used", &config.Config{Hub: config.HubConfig{TokenGrace: 2 * time.Hour}}, 24 * time.Hour, false, 2 * time.Hour, false},
		{"config token_grace zero revokes immediately", &config.Config{Hub: config.HubConfig{TokenGrace: 0}}, 24 * time.Hour, false, 0, false},
		{"explicit flag overrides config", &config.Config{Hub: config.HubConfig{TokenGrace: 2 * time.Hour}}, 5 * time.Minute, true, 5 * time.Minute, false},
		{"explicit flag zero overrides config", &config.Config{Hub: config.HubConfig{TokenGrace: 2 * time.Hour}}, 0, true, 0, false},
		{"negative flag rejected", nil, -time.Second, true, 0, true},
		{"negative config rejected", &config.Config{Hub: config.HubConfig{TokenGrace: -time.Second}}, 24 * time.Hour, false, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveTokenGrace(tc.cfg, tc.flag, tc.flagChanged)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("resolveTokenGrace = %s, want error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveTokenGrace: %v", err)
			}
			if got != tc.want {
				t.Fatalf("resolveTokenGrace = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestM4Security_RotateOutput_PrintsTokenOnce(t *testing.T) {
	const token = "CANARY-TOKEN-once-abcdefghijklmnopqrstuvwxyz"
	var out bytes.Buffer
	if err := writeRotatedToken(&out, token, ""); err != nil {
		t.Fatalf("writeRotatedToken: %v", err)
	}
	got := out.String()
	if got != token+"\n" {
		t.Fatalf("stdout = %q, want token once with newline", got)
	}
	if strings.Count(got, token) != 1 {
		t.Fatalf("token printed %d times, want 1", strings.Count(got, token))
	}
}

func TestM4Security_RotateOutput_TokenFile(t *testing.T) {
	const token = "CANARY-TOKEN-file-abcdefghijklmnopqrstuvwxyz"
	dir := t.TempDir()
	path := filepath.Join(dir, "token")

	var out bytes.Buffer
	if err := writeRotatedToken(&out, token, path); err != nil {
		t.Fatalf("writeRotatedToken file: %v", err)
	}
	if got := out.String(); got != path+"\n" {
		t.Fatalf("stdout = %q, want path only %q", got, path+"\n")
	}
	if strings.Contains(out.String(), token) {
		t.Fatalf("stdout leaked token: %q", out.String())
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat token file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o400 {
		t.Fatalf("token file mode = %04o, want 0400", perm)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read token file: %v", err)
	}
	if got, want := string(b), token+"\n"; got != want {
		t.Fatalf("token file = %q, want %q", got, want)
	}

	// A second rotation overwriting the existing 0400 token file must succeed
	// atomically without EACCES and keep mode 0400.
	const token2 = "CANARY-TOKEN-second-rotation-0123456789"
	if err := writeRotatedToken(&bytes.Buffer{}, token2, path); err != nil {
		t.Fatalf("second writeRotatedToken over 0400 file: %v", err)
	}
	info, err = os.Stat(path)
	if err != nil {
		t.Fatalf("stat rotated token file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o400 {
		t.Fatalf("second rotation file mode = %04o, want 0400", perm)
	}
	b, err = os.ReadFile(path)
	if err != nil {
		t.Fatalf("read rotated token file: %v", err)
	}
	if got, want := string(b), token2+"\n"; got != want {
		t.Fatalf("rotated token file = %q, want %q", got, want)
	}

	// Overwriting an existing wider-mode file must tighten it back to 0400.
	wide := filepath.Join(dir, "wide")
	if err := os.WriteFile(wide, []byte("old"), 0o644); err != nil {
		t.Fatalf("write wide: %v", err)
	}
	if err := os.Chmod(wide, 0o644); err != nil { //nolint:gosec // test creates a wider mode on purpose
		t.Fatalf("chmod wide: %v", err)
	}
	if err := writeRotatedToken(&bytes.Buffer{}, token, wide); err != nil {
		t.Fatalf("writeRotatedToken wide: %v", err)
	}
	info, err = os.Stat(wide)
	if err != nil {
		t.Fatalf("stat wide: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o400 {
		t.Fatalf("overwritten token file mode = %04o, want 0400", perm)
	}

	// Missing parent directory is an error.
	if err := writeRotatedToken(&bytes.Buffer{}, token, filepath.Join(dir, "missing", "token")); err == nil {
		t.Fatal("writeRotatedToken missing dir = nil error, want error")
	}
	if err := writeRotatedToken(&bytes.Buffer{}, "", ""); err == nil {
		t.Fatal("writeRotatedToken empty token = nil error, want error")
	}
}

func TestM4Security_TokenStatusOutput(t *testing.T) {
	exp := time.Date(2026, 12, 17, 10, 11, 12, 0, time.UTC)
	cases := []struct {
		name string
		st   admin.TokenStatus
		want string
	}{
		{"none", admin.TokenStatus{}, "previous token: none\n"},
		{"valid", admin.TokenStatus{PreviousPresent: true, PreviousValid: true, PreviousExpires: exp}, "previous token: valid until 2026-12-17T10:11:12Z\n"},
		{"expired", admin.TokenStatus{PreviousPresent: true, PreviousValid: false, PreviousExpires: exp}, "previous token: expired at 2026-12-17T10:11:12Z\n"},
		{"malformed", admin.TokenStatus{PreviousPresent: true, PreviousMalformed: true}, "previous token: invalid\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if err := writeTokenStatus(&out, tc.st); err != nil {
				t.Fatalf("writeTokenStatus: %v", err)
			}
			if out.String() != tc.want {
				t.Fatalf("output = %q, want %q", out.String(), tc.want)
			}
		})
	}
}

func TestM4Security_SecurityCmd_OutputAndExitCode(t *testing.T) {
	if got := securityExitCode(nil); got != 0 {
		t.Errorf("securityExitCode(nil) = %d, want 0", got)
	}
	issues := []admin.SecurityIssue{
		{Kind: admin.SecurityKindRolePrivilege, Role: "app", Table: "public.hs_node"},
		{Kind: admin.SecurityKindHubPlaintext, Detail: "hub.insecure_plaintext is true on non-loopback listener \":8443\""},
	}
	if got := securityExitCode(issues); got != 3 {
		t.Errorf("securityExitCode(issues) = %d, want 3", got)
	}
	var out bytes.Buffer
	if err := writeSecurityIssues(&out, issues); err != nil {
		t.Fatalf("writeSecurityIssues: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("issue lines = %v, want 2", lines)
	}
	if !strings.Contains(lines[0], "role_hs_privilege") || !strings.Contains(lines[1], "hub_insecure_plaintext") {
		t.Fatalf("issue output = %q", out.String())
	}
}

func TestM4Security_TokenListOutput(t *testing.T) {
	created := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	rotated := time.Date(2026, 12, 16, 11, 0, 0, 0, time.UTC)
	used := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	entries := []admin.TokenListEntry{
		{NodeID: "store1", CreatedAt: created, RotatedAt: &rotated, LastUsedAt: &used},
		{NodeID: "store2", CreatedAt: created},
	}
	var out bytes.Buffer
	if err := writeTokenList(&out, entries); err != nil {
		t.Fatalf("writeTokenList: %v", err)
	}
	got := out.String()
	for _, want := range []string{"NODE", "CREATED", "ROTATED", "LAST USED",
		"store1", "2026-12-16T10:00:00Z", "2026-12-16T11:00:00Z", "2026-12-16T12:00:00Z",
		"store2", "never"} {
		if !strings.Contains(got, want) {
			t.Errorf("output missing %q:\n%s", want, got)
		}
	}
	if strings.Count(got, "never") != 2 {
		t.Errorf("store2 never count = %d, want 2:\n%s", strings.Count(got, "never"), got)
	}
}
