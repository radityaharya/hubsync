package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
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

func assertNoTokenTempFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %s: %v", dir, err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".hubsync-token-") {
			t.Fatalf("leftover temp token file %s in %s", e.Name(), dir)
		}
	}
}

func TestM4Security_WriteTokenFile_SymlinkTarget(t *testing.T) {
	const first = "CANARY-TOKEN-first-symlink-0123456789"
	const second = "CANARY-TOKEN-second-symlink-0123456789"

	t.Run("absolute symlink keeps link and updates target", func(t *testing.T) {
		linkDir := t.TempDir()
		targetDir := t.TempDir()
		target := filepath.Join(targetDir, "token")
		if err := os.WriteFile(target, []byte("old\n"), 0o600); err != nil {
			t.Fatalf("write target: %v", err)
		}
		if err := os.Chmod(target, 0o400); err != nil {
			t.Fatalf("chmod target: %v", err)
		}
		link := filepath.Join(linkDir, "token")
		if err := os.Symlink(target, link); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		var out bytes.Buffer
		if err := writeRotatedToken(&out, first, link); err != nil {
			t.Fatalf("writeRotatedToken symlink: %v", err)
		}
		if out.String() != link+"\n" {
			t.Fatalf("stdout = %q, want symlink path only", out.String())
		}
		lfi, err := os.Lstat(link)
		if err != nil {
			t.Fatalf("lstat link: %v", err)
		}
		if lfi.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("path mode = %s, want symlink preserved", lfi.Mode())
		}
		if got, err := os.Readlink(link); err != nil || got != target {
			t.Fatalf("readlink = %q, %v; want %q", got, err, target)
		}
		data, err := os.ReadFile(target)
		if err != nil {
			t.Fatalf("read target: %v", err)
		}
		if string(data) != first+"\n" {
			t.Fatalf("target content = %q, want new token", data)
		}
		tfi, err := os.Stat(target)
		if err != nil {
			t.Fatalf("stat target: %v", err)
		}
		if perm := tfi.Mode().Perm(); perm != 0o400 {
			t.Fatalf("target mode = %04o, want 0400", perm)
		}
		assertNoTokenTempFiles(t, targetDir)
		assertNoTokenTempFiles(t, linkDir)

		if err := writeRotatedToken(&bytes.Buffer{}, second, link); err != nil {
			t.Fatalf("second writeRotatedToken symlink: %v", err)
		}
		data, err = os.ReadFile(target)
		if err != nil {
			t.Fatalf("read target after second rotation: %v", err)
		}
		if string(data) != second+"\n" {
			t.Fatalf("target content after second rotation = %q, want second token", data)
		}
		if lfi, err = os.Lstat(link); err != nil || lfi.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("link after second rotation = %v, %v; want symlink", lfi, err)
		}
	})

	t.Run("relative symlink keeps link and updates target", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "real-token")
		if err := os.WriteFile(target, []byte("old\n"), 0o600); err != nil {
			t.Fatalf("write target: %v", err)
		}
		link := filepath.Join(dir, "token")
		if err := os.Symlink("real-token", link); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		if err := writeRotatedToken(&bytes.Buffer{}, first, link); err != nil {
			t.Fatalf("writeRotatedToken relative symlink: %v", err)
		}
		lfi, err := os.Lstat(link)
		if err != nil {
			t.Fatalf("lstat link: %v", err)
		}
		if lfi.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("path mode = %s, want symlink preserved", lfi.Mode())
		}
		data, err := os.ReadFile(target)
		if err != nil {
			t.Fatalf("read target: %v", err)
		}
		if string(data) != first+"\n" {
			t.Fatalf("target content = %q, want new token", data)
		}
	})

	t.Run("dangling symlink creates target and keeps link", func(t *testing.T) {
		dir := t.TempDir()
		link := filepath.Join(dir, "token")
		if err := os.Symlink("new-token", link); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		if err := writeRotatedToken(&bytes.Buffer{}, first, link); err != nil {
			t.Fatalf("writeRotatedToken dangling symlink: %v", err)
		}
		lfi, err := os.Lstat(link)
		if err != nil {
			t.Fatalf("lstat link: %v", err)
		}
		if lfi.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("path mode = %s, want symlink preserved", lfi.Mode())
		}
		target := filepath.Join(dir, "new-token")
		data, err := os.ReadFile(target)
		if err != nil {
			t.Fatalf("read new target: %v", err)
		}
		if string(data) != first+"\n" {
			t.Fatalf("new target content = %q, want new token", data)
		}
	})
}

func TestM4Security_WriteTokenFile_SymlinkLoopRejected(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a")
	b := filepath.Join(dir, "b")
	if err := os.Symlink(b, a); err != nil {
		t.Fatalf("symlink a: %v", err)
	}
	if err := os.Symlink(a, b); err != nil {
		t.Fatalf("symlink b: %v", err)
	}
	err := writeRotatedToken(&bytes.Buffer{}, "CANARY-TOKEN-loop-0123456789", a)
	if err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("writeRotatedToken symlink loop err = %v, want symlink error", err)
	}
	assertNoTokenTempFiles(t, dir)
}

func TestM4Security_WriteTokenFile_UnwritableDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory permissions")
	}
	const token = "CANARY-TOKEN-unwritable-dir-0123456789"

	t.Run("missing file fails before writing", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "token")
		if err := os.Chmod(dir, 0o500); err != nil { //nolint:gosec // deliberately unwritable directory for the test
			t.Fatalf("chmod dir: %v", err)
		}
		defer func() { _ = os.Chmod(dir, 0o700) }() //nolint:gosec // restore directory mode for cleanup
		plan, err := prepareTokenFile(path)
		if err == nil {
			t.Fatalf("prepareTokenFile in unwritable dir = %+v, want error", plan)
		}
		if strings.Contains(err.Error(), token) {
			t.Fatalf("error leaked token: %v", err)
		}
		err = writeRotatedToken(&bytes.Buffer{}, token, path)
		if err == nil {
			t.Fatal("writeRotatedToken in unwritable dir = nil error, want error")
		}
		if strings.Contains(err.Error(), token) {
			t.Fatalf("error leaked token: %v", err)
		}
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("lstat token after failure = %v, want not exist", err)
		}
		assertNoTokenTempFiles(t, dir)
	})

	t.Run("existing owned file falls back to in-place rewrite", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "token")
		if err := os.WriteFile(path, []byte("old\n"), 0o600); err != nil {
			t.Fatalf("write old token: %v", err)
		}
		if err := os.Chmod(path, 0o400); err != nil {
			t.Fatalf("chmod old token: %v", err)
		}
		before, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat before: %v", err)
		}
		if err := os.Chmod(dir, 0o500); err != nil { //nolint:gosec // deliberately unwritable directory for the test
			t.Fatalf("chmod dir: %v", err)
		}
		defer func() { _ = os.Chmod(dir, 0o700) }() //nolint:gosec // restore directory mode for cleanup

		plan, err := prepareTokenFile(path)
		if err != nil {
			t.Fatalf("prepareTokenFile existing file in unwritable dir: %v", err)
		}
		if plan.strategy != tokenFileInPlace {
			t.Fatalf("strategy = %v, want in-place fallback", plan.strategy)
		}
		if err := writeRotatedToken(&bytes.Buffer{}, token, path); err != nil {
			t.Fatalf("writeRotatedToken existing file in unwritable dir: %v", err)
		}
		after, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat after: %v", err)
		}
		if !os.SameFile(before, after) {
			t.Fatal("in-place fallback replaced the inode, want existing file rewritten")
		}
		if perm := after.Mode().Perm(); perm != 0o400 {
			t.Fatalf("mode = %04o, want 0400", perm)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read token: %v", err)
		}
		if string(data) != token+"\n" {
			t.Fatalf("token content = %q, want new token", data)
		}
		assertNoTokenTempFiles(t, dir)
	})
}

func TestM4Security_WriteTokenFile_PreservesOwnership(t *testing.T) {
	const token = "CANARY-TOKEN-ownership-0123456789"
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	if err := os.WriteFile(path, []byte("old\n"), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}
	if err := os.Chmod(path, 0o400); err != nil {
		t.Fatalf("chmod token: %v", err)
	}
	wantUID, wantGID := os.Geteuid(), os.Getegid()
	if os.Geteuid() == 0 {
		// Root can replace a file owned by another user and must preserve it.
		wantUID, wantGID = 65534, 65534
		if err := os.Chown(path, wantUID, wantGID); err != nil {
			t.Skipf("cannot chown test file: %v", err)
		}
	}
	if err := writeRotatedToken(&bytes.Buffer{}, token, path); err != nil {
		t.Fatalf("writeRotatedToken: %v", err)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("stat has no syscall.Stat_t")
	}
	if int(st.Uid) != wantUID || int(st.Gid) != wantGID {
		t.Fatalf("owner = %d:%d, want %d:%d", st.Uid, st.Gid, wantUID, wantGID)
	}
	if perm := fi.Mode().Perm(); perm != 0o400 {
		t.Fatalf("mode = %04o, want 0400", perm)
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
