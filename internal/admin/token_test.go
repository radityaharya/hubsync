package admin

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hubsync/internal/config"
)

func TestM4Security_ConfigSecurity_HubPlaintext(t *testing.T) {
	cases := []struct {
		name      string
		role      config.Role
		listen    string
		plaintext bool
		wantIssue bool
	}{
		{"hub tls", config.RoleHub, ":8443", false, false},
		{"hub plaintext all interfaces", config.RoleHub, ":8443", true, true},
		{"hub plaintext 0.0.0.0", config.RoleHub, "0.0.0.0:8443", true, true},
		{"hub plaintext private ip", config.RoleHub, "10.0.0.5:8443", true, true},
		{"hub plaintext loopback v4", config.RoleHub, "127.0.0.1:8443", true, false},
		{"hub plaintext loopback v6", config.RoleHub, "[::1]:8443", true, false},
		{"hub plaintext localhost", config.RoleHub, "localhost:8443", true, false},
		{"agent insecure plaintext not a hub check", config.RoleAgent, ":8443", true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.Default()
			cfg.Role = tc.role
			cfg.NodeID = "hub"
			if tc.role == config.RoleAgent {
				cfg.NodeID = "store1"
			}
			cfg.Hub.Listen = tc.listen
			cfg.Hub.InsecurePlaintext = tc.plaintext
			issues := CheckConfigSecurity(cfg)
			var got []SecurityIssue
			for _, i := range issues {
				if i.Kind == SecurityKindHubPlaintext {
					got = append(got, i)
				}
			}
			if tc.wantIssue {
				if len(got) != 1 {
					t.Fatalf("hub plaintext issues = %+v, want 1", got)
				}
				if !strings.Contains(got[0].String(), "insecure_plaintext") {
					t.Errorf("issue string = %q", got[0].String())
				}
			} else if len(got) != 0 {
				t.Fatalf("hub plaintext issues = %+v, want none", got)
			}
		})
	}
}

func TestM4Security_ConfigSecurity_TokenFilePermissions(t *testing.T) {
	dir := t.TempDir()
	file := func(name string, mode os.FileMode) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("token\n"), 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatalf("chmod %s: %v", p, err)
		}
		return p
	}
	cases := []struct {
		name      string
		path      string
		wantIssue bool
	}{
		{"exact 0400 is clean", file("t0400", 0o400), false},
		{"0600 is wider", file("t0600", 0o600), true},
		{"0440 is wider", file("t0440", 0o440), true},
		{"0644 is wider", file("t0644", 0o644), true},
		{"0100 is wider", file("t0100", 0o100), true},
		{"missing file cannot be verified", filepath.Join(dir, "nope"), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.Default()
			cfg.Role = config.RoleAgent
			cfg.NodeID = "store1"
			cfg.Agent.TokenFile = tc.path
			issues := CheckConfigSecurity(cfg)
			var got []SecurityIssue
			for _, i := range issues {
				if i.Kind == SecurityKindTokenFilePerms {
					got = append(got, i)
				}
			}
			if tc.wantIssue {
				if len(got) != 1 {
					t.Fatalf("token file permission issues = %+v, want 1", got)
				}
			} else if len(got) != 0 {
				t.Fatalf("token file permission issues = %+v, want none", got)
			}
		})
	}
}

func TestM4Security_ConfigSecurity_Clean(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	if err := os.WriteFile(path, []byte("token\n"), 0o400); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	if err := os.Chmod(path, 0o400); err != nil {
		t.Fatalf("chmod token file: %v", err)
	}
	hubCfg := config.Default()
	hubCfg.Role = config.RoleHub
	hubCfg.NodeID = "hub"
	if issues := CheckConfigSecurity(hubCfg); len(issues) != 0 {
		t.Fatalf("clean hub config issues = %+v, want none", issues)
	}
	agentCfg := config.Default()
	agentCfg.Role = config.RoleAgent
	agentCfg.NodeID = "store1"
	agentCfg.Agent.TokenFile = path
	if issues := CheckConfigSecurity(agentCfg); len(issues) != 0 {
		t.Fatalf("clean agent config issues = %+v, want none", issues)
	}
	if issues := CheckConfigSecurity(nil); len(issues) != 0 {
		t.Fatalf("nil config issues = %+v, want none", issues)
	}
}

func TestM4Security_RotateToken_Validation(t *testing.T) {
	if _, err := RotateToken(context.Background(), nil, RotateTokenOptions{NodeID: "store1", Grace: time.Hour}); err == nil {
		t.Fatal("RotateToken with nil pool = nil error, want error")
	}
}

func TestM4Security_SecurityIssueString(t *testing.T) {
	cases := []struct {
		issue SecurityIssue
		want  string
	}{
		{SecurityIssue{Kind: SecurityKindRolePrivilege, Role: "app", Table: "public.hs_node"}, "role_hs_privilege: role app has privileges on public.hs_node"},
		{SecurityIssue{Kind: SecurityKindTokenHashReadable, Role: "app"}, "token_hash_readable: role app can read hs_node.token_hash"},
		{SecurityIssue{Kind: SecurityKindHubPlaintext, Detail: "plaintext"}, "hub_insecure_plaintext: plaintext"},
		{SecurityIssue{Kind: SecurityKindConsolePlaintext, Detail: "console"}, "hub_console_insecure_plaintext: console"},
		{SecurityIssue{Kind: SecurityKindTokenFilePerms, Detail: "mode 0644"}, "token_file_permissions: mode 0644"},
	}
	for _, tc := range cases {
		if got := tc.issue.String(); got != tc.want {
			t.Errorf("String() = %q, want %q", got, tc.want)
		}
	}
}

func TestM4Security_ConfigSecurity_ConsolePlaintext(t *testing.T) {
	base := func() *config.Config {
		cfg := config.Default()
		cfg.Role = config.RoleHub
		cfg.NodeID = "hub"
		return cfg
	}
	cases := []struct {
		name      string
		mutate    func(*config.Config)
		wantIssue bool
		wantNote  string
	}{
		{"loopback admin clean", func(c *config.Config) {}, false, ""},
		{"non-loopback admin flagged", func(c *config.Config) { c.Hub.AdminListen = ":9090" }, true, ""},
		{"override still flagged with note", func(c *config.Config) {
			c.Hub.AdminListen = ":9090"
			c.Hub.Console.AllowPlaintextRemote = true
		}, true, "overridden"},
		{"own console listener with tls clean", func(c *config.Config) {
			c.Hub.AdminListen = ":9090"
			c.Hub.Console.Listen = "0.0.0.0:9443"
			c.Hub.TLSCertFile = "c"
			c.Hub.TLSKeyFile = "k"
		}, false, ""},
		{"own console listener plaintext remote flagged", func(c *config.Config) {
			c.Hub.Console.Listen = "0.0.0.0:9443"
		}, true, ""},
		{"console disabled clean", func(c *config.Config) {
			c.Hub.AdminListen = ":9090"
			c.Hub.Console.Enabled = false
		}, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base()
			tc.mutate(cfg)
			var got []SecurityIssue
			for _, i := range CheckConfigSecurity(cfg) {
				if i.Kind == SecurityKindConsolePlaintext {
					got = append(got, i)
				}
			}
			if tc.wantIssue {
				if len(got) != 1 {
					t.Fatalf("console plaintext issues = %+v, want 1", got)
				}
				if tc.wantNote != "" && !strings.Contains(got[0].Detail, tc.wantNote) {
					t.Errorf("detail = %q, want %q", got[0].Detail, tc.wantNote)
				}
			} else if len(got) != 0 {
				t.Fatalf("console plaintext issues = %+v, want none", got)
			}
		})
	}
}
