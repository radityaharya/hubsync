package config

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
	return p
}

const minimalAgentYAML = `node_id: store1
role: agent
database_url: postgres://u:p@127.0.0.1:5432/db
agent:
  hub_url: https://hub.example.com
  token_file: secrets/store1.token
`

const minimalHubYAML = `node_id: hub
role: hub
database_url: postgres://u:p@127.0.0.1:5432/db
hub:
  insecure_plaintext: true
`

func TestConfig_Defaults(t *testing.T) {
	c := Default()
	if c.Log.Level != "info" || c.Log.Format != "json" {
		t.Errorf("log defaults = %+v, want info/json", c.Log)
	}
	if c.Compression != "zstd" {
		t.Errorf("compression = %q, want zstd", c.Compression)
	}
	a := c.Agent
	if a.TLSCAFile != "" || a.PollInterval != 5*time.Second || a.MaxParallelChannels != 2 ||
		a.MaxAttempts != 10 || a.AdminListen != "127.0.0.1:9091" || a.InsecurePlaintext ||
		a.OnRowError != "block" {
		t.Errorf("agent defaults = %+v", a)
	}
	h := c.Hub
	if h.Listen != ":8443" || h.AdminListen != "127.0.0.1:9090" || h.ApplyWorkers != 16 ||
		h.ChannelBacklogLimit != 2000000 || h.MaxOutboxAge != 168*time.Hour ||
		h.MaxConcurrentLoads != 2 || h.LoadTTL != 30*time.Minute ||
		h.OnRowError != "block" || h.LWWMaxFutureSkew != 5*time.Minute || h.TokenGrace != 24*time.Hour ||
		h.InsecurePlaintext || h.TLSCertFile != "" || h.TLSKeyFile != "" {
		t.Errorf("hub defaults = %+v", h)
	}
}

func TestConfig_HubLoadDefaults(t *testing.T) {
	c := Default()
	if c.Hub.MaxConcurrentLoads != 2 {
		t.Errorf("hub.max_concurrent_loads default = %d, want 2", c.Hub.MaxConcurrentLoads)
	}
	if c.Hub.LoadTTL != 30*time.Minute {
		t.Errorf("hub.load_ttl default = %s, want 30m", c.Hub.LoadTTL)
	}
}

func TestConfig_Load_DefaultsApplied(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "secrets/store1.token", "tok-1\n")
	cfgPath := writeFile(t, dir, "config.yaml", minimalAgentYAML)

	c, err := Load(cfgPath, nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.NodeID != "store1" || c.Role != RoleAgent {
		t.Errorf("node/role = %q/%q", c.NodeID, c.Role)
	}
	if c.Log.Level != "info" || c.Log.Format != "json" || c.Compression != "zstd" {
		t.Errorf("defaults not applied: log=%+v compression=%q", c.Log, c.Compression)
	}
	if c.Agent.PollInterval != 5*time.Second || c.Agent.MaxParallelChannels != 2 ||
		c.Agent.MaxAttempts != 10 || c.Agent.AdminListen != "127.0.0.1:9091" {
		t.Errorf("agent defaults not applied: %+v", c.Agent)
	}
	if c.Agent.Token != "tok-1" {
		t.Errorf("token = %q, want tok-1", c.Agent.Token)
	}
	if c.Hub.Listen != ":8443" || c.Hub.ApplyWorkers != 16 {
		t.Errorf("hub defaults not applied: %+v", c.Hub)
	}
}

func TestConfig_Load_YAML(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "tok", "tok-yaml\n")
	writeFile(t, dir, "ca.pem", "CA")
	writeFile(t, dir, "tls.crt", "CRT")
	writeFile(t, dir, "tls.key", "KEY")

	tests := []struct {
		name string
		doc  string
		want func(t *testing.T, c *Config)
	}{
		{
			name: "agent full",
			doc: `node_id: store-9
role: agent
database_url: postgres://u:p@db:5432/pos
log: { level: debug, format: text }
compression: gzip
agent:
  hub_url: https://hub.example.com:8443
  token_file: tok
  tls_ca_file: ca.pem
  insecure_plaintext: false
  poll_interval: 2s
  max_parallel_channels: 4
  max_attempts: 7
  admin_listen: 127.0.0.1:9999
  on_row_error: dead_letter
`,
			want: func(t *testing.T, c *Config) {
				if c.NodeID != "store-9" || c.Role != RoleAgent {
					t.Errorf("node/role = %q/%q", c.NodeID, c.Role)
				}
				if c.DatabaseURL != "postgres://u:p@db:5432/pos" {
					t.Errorf("database_url = %q", c.DatabaseURL)
				}
				if c.Log.Level != "debug" || c.Log.Format != "text" || c.Compression != "gzip" {
					t.Errorf("log/compression = %+v/%q", c.Log, c.Compression)
				}
				a := c.Agent
				if a.HubURL != "https://hub.example.com:8443" || a.Token != "tok-yaml" ||
					a.PollInterval != 2*time.Second || a.MaxParallelChannels != 4 ||
					a.MaxAttempts != 7 || a.AdminListen != "127.0.0.1:9999" ||
					a.OnRowError != "dead_letter" {
					t.Errorf("agent = %+v", a)
				}
			},
		},
		{
			name: "hub full",
			doc: `node_id: hub
role: hub
database_url: postgres://u:p@db:5432/pos
log: { level: warn, format: json }
compression: zstd
hub:
  listen: :9443
  admin_listen: :9190
  tls_cert_file: tls.crt
  tls_key_file: tls.key
  apply_workers: 4
  channel_backlog_limit: 500
  max_outbox_age: 24h
  max_concurrent_loads: 3
  load_ttl: 15m
  on_row_error: dead_letter
  lww_max_future_skew: 90s
  token_grace: 0s
`,
			want: func(t *testing.T, c *Config) {
				h := c.Hub
				if c.NodeID != "hub" || c.Role != RoleHub {
					t.Errorf("node/role = %q/%q", c.NodeID, c.Role)
				}
				if h.Listen != ":9443" || h.AdminListen != ":9190" || h.ApplyWorkers != 4 ||
					h.ChannelBacklogLimit != 500 || h.MaxOutboxAge != 24*time.Hour ||
					h.MaxConcurrentLoads != 3 || h.LoadTTL != 15*time.Minute ||
					h.OnRowError != "dead_letter" || h.TokenGrace != 0 ||
					h.LWWMaxFutureSkew != 90*time.Second {
					t.Errorf("hub = %+v", h)
				}
			},
		},
		{
			name: "database_url_file",
			doc: `node_id: store1
role: agent
database_url_file: dburl
agent:
  hub_url: https://hub.example.com
  token_file: tok
`,
			want: func(t *testing.T, c *Config) {
				if c.DatabaseURL != "postgres://file:pw@db:5432/file" {
					t.Errorf("database_url = %q", c.DatabaseURL)
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			writeFile(t, dir, "dburl", "postgres://file:pw@db:5432/file\n")
			cfgPath := writeFile(t, dir, tc.name+".yaml", tc.doc)
			c, err := Load(cfgPath, nil)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			tc.want(t, c)
		})
	}
}

func TestConfig_Load_EnvOverride(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "secrets/store1.token", "tok\n")
	cfgPath := writeFile(t, dir, "config.yaml", `node_id: store1
role: agent
database_url: postgres://u:p@127.0.0.1:5432/db
log: { level: info, format: json }
agent:
  hub_url: https://hub.example.com
  token_file: secrets/store1.token
  poll_interval: 5s
  max_attempts: 10
  insecure_plaintext: false
`)
	env := []string{
		"HOME=/root",
		"HUBSYNC_CONFIG=/ignored/path.yaml",
		"HUBSYNC_VERIFY_HUB_DSN=postgres://hub/db",
		"HUBSYNC_VERIFY_NODE_DSN=postgres://node/db",
		"HUBSYNC_LOG__LEVEL=debug",
		"HUBSYNC_LOG__FORMAT=text",
		"HUBSYNC_COMPRESSION=gzip",
		"HUBSYNC_AGENT__POLL_INTERVAL=2s",
		"HUBSYNC_AGENT__MAX_ATTEMPTS=3",
		"HUBSYNC_AGENT__INSECURE_PLAINTEXT=true",
		"HUBSYNC_HUB__APPLY_WORKERS=7",
		"HUBSYNC_HUB__MAX_OUTBOX_AGE=48h",
		"HUBSYNC_HUB__LOAD_TTL=10m",
		"HUBSYNC_HUB__LWW_MAX_FUTURE_SKEW=45s",
	}
	c, err := Load(cfgPath, env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Log.Level != "debug" || c.Log.Format != "text" || c.Compression != "gzip" {
		t.Errorf("env did not override log/compression: %+v %q", c.Log, c.Compression)
	}
	if c.Agent.PollInterval != 2*time.Second || c.Agent.MaxAttempts != 3 || !c.Agent.InsecurePlaintext {
		t.Errorf("env did not override agent: %+v", c.Agent)
	}
	if c.Agent.HubURL != "https://hub.example.com" {
		t.Errorf("hub_url = %q", c.Agent.HubURL)
	}
	if c.Hub.ApplyWorkers != 7 || c.Hub.MaxOutboxAge != 48*time.Hour || c.Hub.LoadTTL != 10*time.Minute ||
		c.Hub.LWWMaxFutureSkew != 45*time.Second {
		t.Errorf("env did not override hub: %+v", c.Hub)
	}
}

func TestConfig_Load_EnvOverridesDatabaseURLFileForm(t *testing.T) {
	t.Run("env database_url overrides yaml database_url_file", func(t *testing.T) {
		dir := t.TempDir()
		writeFile(t, dir, "secrets/store1.token", "tok\n")
		writeFile(t, dir, "dburl", "postgres://file:pw@h/db\n")
		cfgPath := writeFile(t, dir, "config.yaml", `node_id: store1
role: agent
database_url_file: dburl
agent:
  hub_url: https://hub.example.com
  token_file: secrets/store1.token
`)
		c, err := Load(cfgPath, []string{"HUBSYNC_DATABASE_URL=postgres://env:pw@h/db"})
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if c.DatabaseURL != "postgres://env:pw@h/db" || c.DatabaseURLFile != "" {
			t.Errorf("database_url = %q file = %q, want env URL and cleared file", c.DatabaseURL, c.DatabaseURLFile)
		}
	})

	t.Run("env database_url ignores missing yaml database_url_file", func(t *testing.T) {
		dir := t.TempDir()
		writeFile(t, dir, "secrets/store1.token", "tok\n")
		cfgPath := writeFile(t, dir, "config.yaml", `node_id: store1
role: agent
database_url_file: missing-dburl
agent:
  hub_url: https://hub.example.com
  token_file: secrets/store1.token
`)
		c, err := Load(cfgPath, []string{"HUBSYNC_DATABASE_URL=postgres://env:pw@h/db"})
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if c.DatabaseURL != "postgres://env:pw@h/db" {
			t.Errorf("database_url = %q, want env URL", c.DatabaseURL)
		}
	})

	t.Run("env database_url_file overrides yaml database_url", func(t *testing.T) {
		dir := t.TempDir()
		writeFile(t, dir, "secrets/store1.token", "tok\n")
		writeFile(t, dir, "dburl", "postgres://file:pw@h/db\n")
		cfgPath := writeFile(t, dir, "config.yaml", `node_id: store1
role: agent
database_url: postgres://yaml:pw@h/db
agent:
  hub_url: https://hub.example.com
  token_file: secrets/store1.token
`)
		c, err := Load(cfgPath, []string{"HUBSYNC_DATABASE_URL_FILE=dburl"})
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if c.DatabaseURL != "postgres://file:pw@h/db" || c.DatabaseURLFile != "" {
			t.Errorf("database_url = %q file = %q, want file URL and cleared file", c.DatabaseURL, c.DatabaseURLFile)
		}
	})

	t.Run("both env forms still rejected", func(t *testing.T) {
		dir := t.TempDir()
		writeFile(t, dir, "secrets/store1.token", "tok\n")
		writeFile(t, dir, "dburl", "postgres://file:pw@h/db\n")
		cfgPath := writeFile(t, dir, "config.yaml", `node_id: store1
role: agent
database_url: postgres://yaml:pw@h/db
agent:
  hub_url: https://hub.example.com
  token_file: secrets/store1.token
`)
		_, err := Load(cfgPath, []string{
			"HUBSYNC_DATABASE_URL=postgres://env:pw@h/db",
			"HUBSYNC_DATABASE_URL_FILE=dburl",
		})
		if err == nil || !strings.Contains(err.Error(), "exactly one of database_url and database_url_file") {
			t.Fatalf("Load err = %v, want both-forms validation error", err)
		}
	})
}

func TestConfig_Load_EnvHTTPWithInsecurePlaintext(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "secrets/store1.token", "tok\n")
	cfgPath := writeFile(t, dir, "config.yaml", minimalAgentYAML)
	c, err := Load(cfgPath, []string{
		"HUBSYNC_AGENT__HUB_URL=http://127.0.0.1:8080",
		"HUBSYNC_AGENT__INSECURE_PLAINTEXT=true",
	})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Agent.HubURL != "http://127.0.0.1:8080" || !c.Agent.InsecurePlaintext {
		t.Errorf("agent = %+v", c.Agent)
	}
}

func TestConfig_Load_UnknownYAMLKey(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "tok", "tok\n")
	tests := []struct {
		name string
		doc  string
	}{
		{"top level", "node_id: store1\nrole: agent\ndatabase_url: x\nbogus: 1\n"},
		{"nested", "node_id: store1\nrole: agent\ndatabase_url: x\nagent:\n  hub_url: https://h\n  token_file: tok\n  bogus: 1\n"},
		{"unknown nested section", "node_id: store1\nrole: agent\ndatabase_url: x\nagent:\n  hub_url: https://h\n  token_file: tok\n  sub:\n    a: 1\n"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfgPath := writeFile(t, dir, "bad.yaml", tc.doc)
			_, err := Load(cfgPath, nil)
			if err == nil {
				t.Fatal("want error for unknown YAML key, got nil")
			}
			if !errors.Is(err, ErrInvalid) {
				t.Errorf("error %v does not wrap ErrInvalid", err)
			}
		})
	}
}

func TestConfig_Load_UnknownEnvKey(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "secrets/store1.token", "tok\n")
	cfgPath := writeFile(t, dir, "config.yaml", minimalAgentYAML)
	tests := []struct {
		name string
		env  string
	}{
		{"unknown leaf", "HUBSYNC_BOGUS=1"},
		{"unknown nested", "HUBSYNC_AGENT__BOGUS=1"},
		{"struct path", "HUBSYNC_LOG=text"},
		{"struct path nested", "HUBSYNC_AGENT=foo"},
		{"bad int", "HUBSYNC_AGENT__MAX_ATTEMPTS=abc"},
		{"bad duration", "HUBSYNC_AGENT__POLL_INTERVAL=soon"},
		{"bad bool", "HUBSYNC_AGENT__INSECURE_PLAINTEXT=maybe"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(cfgPath, []string{tc.env})
			if err == nil {
				t.Fatalf("want error for env %q, got nil", tc.env)
			}
			if !errors.Is(err, ErrInvalid) {
				t.Errorf("error %v does not wrap ErrInvalid", err)
			}
		})
	}
}

func TestConfig_Load_TokenFile(t *testing.T) {
	tests := []struct {
		name    string
		content string
		missing bool
		want    string
		wantErr bool
	}{
		{name: "trim trailing newline", content: "tok-1\n", want: "tok-1"},
		{name: "trim trailing space tab crlf", content: "tok-1 \t\r\n", want: "tok-1"},
		{name: "no trim leading", content: " tok-1\n", want: " tok-1"},
		{name: "empty", content: "\n\t ", wantErr: true},
		{name: "zero length", content: "", wantErr: true},
		{name: "missing", missing: true, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if !tc.missing {
				writeFile(t, dir, "secrets/store1.token", tc.content)
			}
			cfgPath := writeFile(t, dir, "config.yaml", minimalAgentYAML)
			c, err := Load(cfgPath, nil)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("want error, got token %q", c.Agent.Token)
				}
				if !errors.Is(err, ErrInvalid) {
					t.Errorf("error %v does not wrap ErrInvalid", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if c.Agent.Token != tc.want {
				t.Errorf("token = %q, want %q", c.Agent.Token, tc.want)
			}
		})
	}
}

func TestConfig_Load_DatabaseURLFile(t *testing.T) {
	tests := []struct {
		name    string
		content string
		missing bool
		wantErr bool
	}{
		{name: "trim", content: "postgres://u:p@h/db \r\n", wantErr: false},
		{name: "empty", content: " \n", wantErr: true},
		{name: "missing", missing: true, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeFile(t, dir, "secrets/store1.token", "tok\n")
			if !tc.missing {
				writeFile(t, dir, "dburl", tc.content)
			}
			doc := `node_id: store1
role: agent
database_url_file: dburl
agent:
  hub_url: https://hub.example.com
  token_file: secrets/store1.token
`
			cfgPath := writeFile(t, dir, "config.yaml", doc)
			c, err := Load(cfgPath, nil)
			if tc.wantErr {
				if err == nil {
					t.Fatal("want error, got nil")
				}
				if !errors.Is(err, ErrInvalid) {
					t.Errorf("error %v does not wrap ErrInvalid", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if c.DatabaseURL != "postgres://u:p@h/db" {
				t.Errorf("database_url = %q", c.DatabaseURL)
			}
		})
	}
}

func validAgentConfig() *Config {
	c := Default()
	c.NodeID = "store1"
	c.Role = RoleAgent
	c.DatabaseURL = "postgres://u:p@127.0.0.1:5432/db"
	c.Agent.HubURL = "https://hub.example.com"
	c.Agent.Token = "tok"
	return c
}

func validHubConfig() *Config {
	c := Default()
	c.NodeID = "hub"
	c.Role = RoleHub
	c.DatabaseURL = "postgres://u:p@127.0.0.1:5432/db"
	c.Hub.InsecurePlaintext = true
	return c
}

func TestConfig_Validate_Rules(t *testing.T) {
	dir := t.TempDir()
	existing := writeFile(t, dir, "existing.pem", "x")
	missing := filepath.Join(dir, "missing.pem")

	tests := []struct {
		name    string
		base    func() *Config
		mutate  func(c *Config)
		wantErr bool
	}{
		{name: "valid agent", base: validAgentConfig, mutate: func(c *Config) {}},
		{name: "valid hub plaintext", base: validHubConfig, mutate: func(c *Config) {}},
		{name: "valid hub tls files", base: validHubConfig, mutate: func(c *Config) {
			c.Hub.InsecurePlaintext = false
			c.Hub.TLSCertFile = existing
			c.Hub.TLSKeyFile = existing
		}},
		{name: "valid agent boundaries", base: validAgentConfig, mutate: func(c *Config) {
			c.Agent.HubURL = "http://h:1"
			c.Agent.InsecurePlaintext = true
			c.Agent.PollInterval = 100 * time.Millisecond
			c.Agent.TokenFile = existing
			c.Agent.TLSCAFile = existing
		}},
		{name: "valid hub boundaries", base: validHubConfig, mutate: func(c *Config) {
			c.Hub.MaxOutboxAge = 24 * time.Hour
			c.Hub.TokenGrace = 0
			c.Hub.ChannelBacklogLimit = 1
			c.Hub.ApplyWorkers = 1
			c.Hub.MaxConcurrentLoads = 1
			c.Hub.LoadTTL = time.Second
		}},
		{name: "valid node_id 63 chars", base: validAgentConfig, mutate: func(c *Config) {
			id := "a" + strings.Repeat("b", 61) + "9"
			if len(id) != 63 {
				panic("bad test id")
			}
			c.NodeID = id
		}},
		// Other role section ignored.
		{name: "agent ignores invalid hub section", base: validAgentConfig, mutate: func(c *Config) {
			c.Hub.Listen = ""
			c.Hub.ApplyWorkers = 0
			c.Hub.TLSKeyFile = missing
			c.Hub.OnRowError = "nope"
		}},
		{name: "hub ignores invalid agent section", base: validHubConfig, mutate: func(c *Config) {
			c.Agent.HubURL = "ftp://bad"
			c.Agent.Token = ""
			c.Agent.PollInterval = 0
			c.Agent.TLSCAFile = missing
		}},

		// Validation failures, one per rule.
		{name: "node_id empty", base: validAgentConfig, mutate: func(c *Config) { c.NodeID = "" }, wantErr: true},
		{name: "node_id uppercase", base: validAgentConfig, mutate: func(c *Config) { c.NodeID = "Store1" }, wantErr: true},
		{name: "node_id leading dash", base: validAgentConfig, mutate: func(c *Config) { c.NodeID = "-store" }, wantErr: true},
		{name: "node_id too long", base: validAgentConfig, mutate: func(c *Config) {
			c.NodeID = "a" + strings.Repeat("b", 63)
		}, wantErr: true},
		{name: "role invalid", base: validAgentConfig, mutate: func(c *Config) { c.Role = "router" }, wantErr: true},
		{name: "role empty", base: validAgentConfig, mutate: func(c *Config) { c.Role = "" }, wantErr: true},
		{name: "hub node_id not hub", base: validHubConfig, mutate: func(c *Config) {
			c.NodeID = "hub1"
			c.Hub.InsecurePlaintext = true
		}, wantErr: true},
		{name: "agent node_id hub", base: validAgentConfig, mutate: func(c *Config) { c.NodeID = "hub" }, wantErr: true},
		{name: "both db urls", base: validAgentConfig, mutate: func(c *Config) {
			c.DatabaseURLFile = existing
		}, wantErr: true},
		{name: "no db url", base: validAgentConfig, mutate: func(c *Config) { c.DatabaseURL = "" }, wantErr: true},
		{name: "log level invalid", base: validAgentConfig, mutate: func(c *Config) { c.Log.Level = "trace" }, wantErr: true},
		{name: "log format invalid", base: validAgentConfig, mutate: func(c *Config) { c.Log.Format = "xml" }, wantErr: true},
		{name: "compression invalid", base: validAgentConfig, mutate: func(c *Config) { c.Compression = "lz4" }, wantErr: true},
		{name: "on_row_error invalid", base: validHubConfig, mutate: func(c *Config) { c.Hub.OnRowError = "skip" }, wantErr: true},
		{name: "agent hub_url empty", base: validAgentConfig, mutate: func(c *Config) { c.Agent.HubURL = "" }, wantErr: true},
		{name: "agent hub_url malformed", base: validAgentConfig, mutate: func(c *Config) { c.Agent.HubURL = "://bad" }, wantErr: true},
		{name: "agent hub_url https missing host", base: validAgentConfig, mutate: func(c *Config) { c.Agent.HubURL = "https://" }, wantErr: true},
		{name: "agent hub_url http without insecure", base: validAgentConfig, mutate: func(c *Config) {
			c.Agent.HubURL = "http://hub.example.com"
		}, wantErr: true},
		{name: "agent hub_url bad scheme", base: validAgentConfig, mutate: func(c *Config) { c.Agent.HubURL = "ftp://hub" }, wantErr: true},
		{name: "agent token missing", base: validAgentConfig, mutate: func(c *Config) { c.Agent.Token = "" }, wantErr: true},
		{name: "agent poll too short", base: validAgentConfig, mutate: func(c *Config) { c.Agent.PollInterval = 99 * time.Millisecond }, wantErr: true},
		{name: "agent max_parallel_channels 0", base: validAgentConfig, mutate: func(c *Config) { c.Agent.MaxParallelChannels = 0 }, wantErr: true},
		{name: "agent max_attempts 0", base: validAgentConfig, mutate: func(c *Config) { c.Agent.MaxAttempts = 0 }, wantErr: true},
		{name: "agent on_row_error invalid", base: validAgentConfig, mutate: func(c *Config) { c.Agent.OnRowError = "skip" }, wantErr: true},
		{name: "agent on_row_error empty", base: validAgentConfig, mutate: func(c *Config) { c.Agent.OnRowError = "" }, wantErr: true},
		{name: "agent on_row_error dead_letter", base: validAgentConfig, mutate: func(c *Config) { c.Agent.OnRowError = "dead_letter" }},
		{name: "hub ignores invalid agent on_row_error", base: validHubConfig, mutate: func(c *Config) { c.Agent.OnRowError = "nope" }},
		{name: "agent admin_listen empty", base: validAgentConfig, mutate: func(c *Config) { c.Agent.AdminListen = "" }, wantErr: true},
		{name: "agent tls_ca_file missing", base: validAgentConfig, mutate: func(c *Config) { c.Agent.TLSCAFile = missing }, wantErr: true},
		{name: "hub listen empty", base: validHubConfig, mutate: func(c *Config) { c.Hub.Listen = "" }, wantErr: true},
		{name: "hub admin_listen empty", base: validHubConfig, mutate: func(c *Config) { c.Hub.AdminListen = "" }, wantErr: true},
		{name: "hub no tls and not insecure", base: validHubConfig, mutate: func(c *Config) { c.Hub.InsecurePlaintext = false }, wantErr: true},
		{name: "hub cert without key", base: validHubConfig, mutate: func(c *Config) {
			c.Hub.InsecurePlaintext = false
			c.Hub.TLSCertFile = existing
		}, wantErr: true},
		{name: "hub key without cert", base: validHubConfig, mutate: func(c *Config) {
			c.Hub.InsecurePlaintext = false
			c.Hub.TLSKeyFile = existing
		}, wantErr: true},
		{name: "hub tls cert missing", base: validHubConfig, mutate: func(c *Config) {
			c.Hub.InsecurePlaintext = false
			c.Hub.TLSCertFile = missing
			c.Hub.TLSKeyFile = existing
		}, wantErr: true},
		{name: "hub tls key missing", base: validHubConfig, mutate: func(c *Config) {
			c.Hub.InsecurePlaintext = false
			c.Hub.TLSCertFile = existing
			c.Hub.TLSKeyFile = missing
		}, wantErr: true},
		{name: "hub apply_workers 0", base: validHubConfig, mutate: func(c *Config) { c.Hub.ApplyWorkers = 0 }, wantErr: true},
		{name: "hub channel_backlog_limit 0", base: validHubConfig, mutate: func(c *Config) { c.Hub.ChannelBacklogLimit = 0 }, wantErr: true},
		{name: "hub max_outbox_age too short", base: validHubConfig, mutate: func(c *Config) { c.Hub.MaxOutboxAge = 23 * time.Hour }, wantErr: true},
		{name: "hub max_concurrent_loads 0", base: validHubConfig, mutate: func(c *Config) { c.Hub.MaxConcurrentLoads = 0 }, wantErr: true},
		{name: "hub load_ttl zero", base: validHubConfig, mutate: func(c *Config) { c.Hub.LoadTTL = 0 }, wantErr: true},
		{name: "hub load_ttl negative", base: validHubConfig, mutate: func(c *Config) { c.Hub.LoadTTL = -time.Second }, wantErr: true},
		{name: "hub token_grace negative", base: validHubConfig, mutate: func(c *Config) { c.Hub.TokenGrace = -time.Second }, wantErr: true},
		{name: "hub lww_max_future_skew negative", base: validHubConfig, mutate: func(c *Config) { c.Hub.LWWMaxFutureSkew = -time.Second }, wantErr: true},
		{name: "hub lww_max_future_skew zero disables", base: validHubConfig, mutate: func(c *Config) { c.Hub.LWWMaxFutureSkew = 0 }},
		{name: "hub max_decompression_ratio zero disables", base: validHubConfig, mutate: func(c *Config) { c.Hub.MaxDecompressionRatio = 0 }},
		{name: "hub max_decompression_ratio negative", base: validHubConfig, mutate: func(c *Config) { c.Hub.MaxDecompressionRatio = -1 }, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := tc.base()
			tc.mutate(c)
			err := c.Validate()
			if tc.wantErr {
				if err == nil {
					t.Fatal("want validation error, got nil")
				}
				if !errors.Is(err, ErrInvalid) {
					t.Errorf("error %v does not wrap ErrInvalid", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
		})
	}
}

func TestConfig_Validate_CollectsAllErrors(t *testing.T) {
	c := validAgentConfig()
	c.NodeID = "Bad"
	c.Agent.HubURL = "ftp://bad"
	c.Agent.PollInterval = time.Millisecond
	err := c.Validate()
	if err == nil {
		t.Fatal("want error")
	}
	msg := err.Error()
	for _, want := range []string{"node_id", "agent.hub_url", "agent.poll_interval"} {
		if !strings.Contains(msg, want) {
			t.Errorf("joined error %q does not mention %q", msg, want)
		}
	}
}

func TestConfig_Validate_ErrorFormat(t *testing.T) {
	c := validAgentConfig()
	c.Agent.HubURL = ""
	err := c.Validate()
	if err == nil {
		t.Fatal("want error")
	}
	if !strings.Contains(err.Error(), "agent.hub_url: required") {
		t.Errorf("error = %q, want it to contain %q", err.Error(), "agent.hub_url: required")
	}
}

func TestConfig_Load_DeployConfigs(t *testing.T) {
	base := "../../deploy/config"
	tests := []struct {
		file string
		env  []string
	}{
		{
			file: "hub-1.yaml",
			env: []string{
				"HUBSYNC_HUB__TLS_CERT_FILE=../../deploy/secrets/tls.crt",
				"HUBSYNC_HUB__TLS_KEY_FILE=../../deploy/secrets/tls.key",
			},
		},
		{
			file: "hub-2.yaml",
			env: []string{
				"HUBSYNC_HUB__TLS_CERT_FILE=../../deploy/secrets/tls.crt",
				"HUBSYNC_HUB__TLS_KEY_FILE=../../deploy/secrets/tls.key",
			},
		},
		{
			file: "store1.yaml",
			env: []string{
				"HUBSYNC_AGENT__TOKEN_FILE=../../deploy/secrets/store1.token",
				"HUBSYNC_AGENT__TLS_CA_FILE=../../deploy/secrets/tls.crt",
			},
		},
		{
			file: "store2.yaml",
			env: []string{
				"HUBSYNC_AGENT__TOKEN_FILE=../../deploy/secrets/store2.token",
				"HUBSYNC_AGENT__TLS_CA_FILE=../../deploy/secrets/tls.crt",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.file, func(t *testing.T) {
			path := filepath.Join(base, tc.file)
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("deploy config missing: %v", err)
			}
			c, err := Load(path, tc.env)
			if err != nil {
				t.Fatalf("Load(%s): %v", path, err)
			}
			if c.NodeID == "" || c.Role == "" {
				t.Errorf("loaded empty node/role: %+v", c)
			}
		})
	}
}

func TestConfig_Redacted(t *testing.T) {
	c := validAgentConfig()
	c.Agent.Token = "super-secret-token"
	c.DatabaseURL = "postgres://hubsync:super-secret-pass@db:5432/pos?sslmode=disable"

	r := c.Redacted()
	if r.Agent.Token != "" {
		t.Errorf("Redacted kept Token = %q", r.Agent.Token)
	}
	if strings.Contains(r.DatabaseURL, "super-secret-pass") {
		t.Errorf("Redacted kept db password in %q", r.DatabaseURL)
	}
	if !strings.Contains(r.DatabaseURL, "db:5432") {
		t.Errorf("Redacted lost host in %q", r.DatabaseURL)
	}
	if c.Agent.Token == "" || !strings.Contains(c.DatabaseURL, "super-secret-pass") {
		t.Errorf("Redacted mutated original config")
	}

	str := c.String()
	if strings.Contains(str, "super-secret-token") || strings.Contains(str, "super-secret-pass") {
		t.Errorf("String leaked secret: %q", str)
	}

	var buf strings.Builder
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	logger.Info("config", "config", c)
	if out := buf.String(); strings.Contains(out, "super-secret-token") || strings.Contains(out, "super-secret-pass") {
		t.Errorf("slog output leaked secret: %q", out)
	}
	var ptrBuf strings.Builder
	loggerPtr := slog.New(slog.NewJSONHandler(&ptrBuf, nil))
	loggerPtr.Info("config", "config", r)
	if out := ptrBuf.String(); strings.Contains(out, "super-secret-token") || strings.Contains(out, "super-secret-pass") {
		t.Errorf("slog output leaked secret: %q", out)
	}
}

func TestConfig_Load_EmptyFile(t *testing.T) {
	dir := t.TempDir()
	cfgPath := writeFile(t, dir, "empty.yaml", "# only a comment\n")
	_, err := Load(cfgPath, nil)
	if err == nil {
		t.Fatal("want validation error for empty config")
	}
	if !errors.Is(err, ErrInvalid) {
		t.Errorf("error %v does not wrap ErrInvalid", err)
	}
}

func TestConfig_Parse_BaseDir(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "secrets/store1.token", "tok\n")
	c, err := Parse([]byte(minimalAgentYAML), nil, dir)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if c.Agent.Token != "tok" {
		t.Errorf("token = %q, want tok", c.Agent.Token)
	}
}

func TestConfig_HubConsole_Defaults(t *testing.T) {
	c := Default()
	h := c.Hub.Console
	if !h.Enabled {
		t.Errorf("hub.console.enabled default = false, want true")
	}
	if h.Listen != "" {
		t.Errorf("hub.console.listen default = %q, want empty", h.Listen)
	}
	if h.Environment != "prod" {
		t.Errorf("hub.console.environment default = %q, want prod", h.Environment)
	}
	if h.LagTarget != 30*time.Second {
		t.Errorf("hub.console.lag_target default = %s, want 30s", h.LagTarget)
	}
	if h.PublicURL != "" {
		t.Errorf("hub.console.public_url default = %q, want empty", h.PublicURL)
	}
}

func TestConfig_HubConsole_LoadAndEnv(t *testing.T) {
	dir := t.TempDir()
	doc := `node_id: hub
role: hub
database_url: postgres://u:p@127.0.0.1:5432/db
hub:
  insecure_plaintext: true
  console:
    enabled: false
    listen: 127.0.0.1:9190
    environment: staging
    lag_target: 45s
    public_url: https://hub.example.com
`
	cfgPath := writeFile(t, dir, "hub-console.yaml", doc)
	c, err := Load(cfgPath, nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	got := c.Hub.Console
	if got.Enabled || got.Listen != "127.0.0.1:9190" || got.Environment != "staging" ||
		got.LagTarget != 45*time.Second || got.PublicURL != "https://hub.example.com" {
		t.Errorf("hub.console = %+v", got)
	}

	c2, err := Load(cfgPath, []string{
		"HUBSYNC_HUB__CONSOLE__ENABLED=true",
		"HUBSYNC_HUB__CONSOLE__LISTEN=:9290",
		"HUBSYNC_HUB__CONSOLE__ENVIRONMENT=dev",
		"HUBSYNC_HUB__CONSOLE__LAG_TARGET=2m",
		"HUBSYNC_HUB__CONSOLE__PUBLIC_URL=https://env.example.com",
	})
	if err != nil {
		t.Fatalf("Load env: %v", err)
	}
	got = c2.Hub.Console
	if !got.Enabled || got.Listen != ":9290" || got.Environment != "dev" ||
		got.LagTarget != 2*time.Minute || got.PublicURL != "https://env.example.com" {
		t.Errorf("hub.console env = %+v", got)
	}
}

func TestConfig_HubConsole_Validation(t *testing.T) {
	tests := []struct {
		name    string
		lag     time.Duration
		wantErr bool
	}{
		{name: "30s valid", lag: 30 * time.Second, wantErr: false},
		{name: "1ms valid", lag: time.Millisecond, wantErr: false},
		{name: "zero invalid", lag: 0, wantErr: true},
		{name: "negative invalid", lag: -time.Second, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := validHubConfig()
			c.Hub.Console.LagTarget = tc.lag
			err := c.Validate()
			if tc.wantErr {
				if err == nil {
					t.Fatal("Validate = nil, want error")
				}
				if !errors.Is(err, ErrInvalid) {
					t.Errorf("error %v does not wrap ErrInvalid", err)
				}
				if !strings.Contains(err.Error(), "hub.console.lag_target") {
					t.Errorf("error %q does not mention hub.console.lag_target", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Validate: %v", err)
			}
		})
	}

	urlTests := []struct {
		name      string
		publicURL string
		wantErr   bool
	}{
		{name: "empty valid", publicURL: "", wantErr: false},
		{name: "https valid", publicURL: "https://hub.example.com", wantErr: false},
		{name: "https with port and path", publicURL: "https://hub.example.com:8443/sync", wantErr: false},
		{name: "http valid", publicURL: "http://127.0.0.1:8080", wantErr: false},
		{name: "bad scheme", publicURL: "javascript:alert(1)", wantErr: true},
		{name: "missing host", publicURL: "https://", wantErr: true},
		{name: "newline injection", publicURL: "https://hub.example.com\nExecStart=/bin/sh", wantErr: true},
		{name: "shell metacharacters", publicURL: "https://hub.example.com;id", wantErr: true},
		{name: "whitespace", publicURL: "https://hub.example.com --privileged", wantErr: true},
		{name: "userinfo", publicURL: "https://user:pass@hub.example.com", wantErr: true},
		{name: "query", publicURL: "https://hub.example.com?a=1", wantErr: true},
		{name: "fragment", publicURL: "https://hub.example.com#frag", wantErr: true},
	}
	for _, tc := range urlTests {
		t.Run("public_url_"+tc.name, func(t *testing.T) {
			c := validHubConfig()
			c.Hub.Console.PublicURL = tc.publicURL
			err := c.Validate()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Validate for %q = nil, want error", tc.publicURL)
				}
				if !errors.Is(err, ErrInvalid) {
					t.Errorf("error %v does not wrap ErrInvalid", err)
				}
				if !strings.Contains(err.Error(), "hub.console.public_url") {
					t.Errorf("error %q does not mention hub.console.public_url", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Validate for %q: %v", tc.publicURL, err)
			}
		})
	}
}

func TestConfig_ConsolePlaintextRemote(t *testing.T) {
	cases := []struct {
		name        string
		role        Role
		enabled     bool
		adminListen string
		consoleList string
		cert, key   string
		wantListen  string
		wantRisky   bool
	}{
		{"disabled", RoleHub, false, ":9090", "", "", "", "", false},
		{"loopback admin", RoleHub, true, "127.0.0.1:9090", "", "", "", "127.0.0.1:9090", false},
		{"localhost admin", RoleHub, true, "localhost:9090", "", "", "", "localhost:9090", false},
		{"wildcard admin no tls", RoleHub, true, ":9090", "", "", "", ":9090", true},
		{"wildcard admin with public tls still plaintext", RoleHub, true, ":9090", "", "c", "k", ":9090", true},
		{"own listener tls", RoleHub, true, ":9090", "0.0.0.0:9443", "c", "k", "0.0.0.0:9443", false},
		{"own listener plaintext loopback", RoleHub, true, ":9090", "127.0.0.1:9443", "", "", "127.0.0.1:9443", false},
		{"own listener plaintext remote", RoleHub, true, "127.0.0.1:9090", "0.0.0.0:9443", "", "", "0.0.0.0:9443", true},
		{"agent not applicable", RoleAgent, true, ":9090", "", "", "", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{Role: tc.role, Hub: HubConfig{
				AdminListen: tc.adminListen, TLSCertFile: tc.cert, TLSKeyFile: tc.key,
				Console: ConsoleConfig{Enabled: tc.enabled, Listen: tc.consoleList},
			}}
			listen, risky := cfg.ConsolePlaintextRemote()
			if listen != tc.wantListen || risky != tc.wantRisky {
				t.Fatalf("ConsolePlaintextRemote = (%q, %v), want (%q, %v)", listen, risky, tc.wantListen, tc.wantRisky)
			}
		})
	}
}

func TestConfig_Validate_TrustedProxiesAndClientTLS(t *testing.T) {
	dir := t.TempDir()
	ca := writeFile(t, dir, "ca.pem", "CA")
	hub := Default()
	hub.NodeID = "hub"
	hub.Role = RoleHub
	hub.DatabaseURL = "postgres://u:p@127.0.0.1:5432/db"
	hub.Hub.InsecurePlaintext = true
	hub.Hub.Console.TrustedProxies = []string{"10.0.0.0/8", "192.168.1.0/24"}
	if err := hub.Validate(); err != nil {
		t.Fatalf("valid trusted proxies: %v", err)
	}
	hub.Hub.Console.TrustedProxies = []string{"not-a-cidr"}
	if err := hub.Validate(); err == nil || !strings.Contains(err.Error(), "trusted_proxies") {
		t.Fatalf("invalid trusted proxy err = %v", err)
	}
	hub.Hub.Console.TrustedProxies = nil
	hub.Hub.TLSClientCAFile = ca
	if err := hub.Validate(); err == nil || !strings.Contains(err.Error(), "tls_client_ca_file") {
		t.Fatalf("client CA without server TLS err = %v", err)
	}

	agent := Default()
	agent.NodeID = "store1"
	agent.Role = RoleAgent
	agent.DatabaseURL = "postgres://u:p@127.0.0.1:5432/db"
	agent.Agent.HubURL = "https://hub.example.com"
	agent.Agent.Token = "tok"
	agent.Agent.TLSClientCertFile = writeFile(t, dir, "client.crt", "CERT")
	if err := agent.Validate(); err == nil || !strings.Contains(err.Error(), "tls_client_key_file") {
		t.Fatalf("client cert without key err = %v", err)
	}
	agent.Agent.TLSClientKeyFile = writeFile(t, dir, "client.key", "KEY")
	if err := agent.Validate(); err != nil {
		t.Fatalf("client cert/key pair: %v", err)
	}
}
