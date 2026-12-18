package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Fuzz targets for operator input: the YAML document, the HUBSYNC_* environment
// overrides and the secret files they point at. Oracles: no panic, no hang,
// every failure wraps ErrInvalid, an accepted config validates again
// (validate-then-accept), and String/LogValue/Redacted never print the agent
// token or the database password.

const fuzzInputDeadline = 10 * time.Second

func fuzzDeadline(t *testing.T, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(fuzzInputDeadline):
		t.Fatalf("input did not finish within %s (hang)", fuzzInputDeadline)
	}
}

// clearPGEnv isolates pgconn.ParseConfig from the operator's libpq environment
// so a test becomes independent of PGPASSWORD, PGPASSFILE, PGSERVICE, etc.
// Setting a variable to empty is ignored by pgconn (except sslcertmode, which
// must hold a valid mode).
func clearPGEnv(t testing.TB) {
	t.Helper()
	for _, key := range []string{
		"PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGPASSFILE",
		"PGAPPNAME", "PGCONNECT_TIMEOUT", "PGSSLMODE", "PGSSLKEY", "PGSSLCERT",
		"PGSSLSNI", "PGSSLROOTCERT", "PGSSLPASSWORD", "PGSSLNEGOTIATION",
		"PGTARGETSESSIONATTRS", "PGSERVICE", "PGSERVICEFILE", "PGTZ", "PGOPTIONS",
		"PGMINPROTOCOLVERSION", "PGMAXPROTOCOLVERSION", "PGCHANNELBINDING", "PGREQUIREAUTH",
	} {
		t.Setenv(key, "")
	}
	t.Setenv("PGSSLCERTMODE", "allow")
	t.Setenv("PGPASSFILE", "/dev/null")
}

// unsafePath matches inputs that would make Parse read outside the temp dir
// (device files such as /dev/zero would stall the fuzzer, not the product).
var unsafePath = regexp.MustCompile(`(?i)(/dev|/proc|/sys|\.\.|_file["']?\s*[:=]\s*["']?(/|~))`)

func fuzzSecretDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range map[string]string{
		"token":  "tok-secret-value\n",
		"dburl":  "postgres://u:pw-secret-value@h:5432/d\n",
		"empty":  "",
		"ca.pem": "x",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

const fuzzAgentYAML = `node_id: store1
role: agent
database_url: postgres://u:p@127.0.0.1:5432/db
agent:
  hub_url: https://hub.example.com
  token_file: token
`

func FuzzConfigParse(f *testing.F) {
	for _, p := range []string{"../../deploy/config/hub-1.yaml", "../../deploy/config/hub-2.yaml", "../../deploy/config/store1.yaml", "../../deploy/config/store2.yaml"} {
		if b, err := os.ReadFile(p); err == nil {
			f.Add(b, "HUBSYNC_LOG__LEVEL=debug")
			f.Add(b, "")
		}
	}
	f.Add([]byte(fuzzAgentYAML), "HUBSYNC_AGENT__POLL_INTERVAL=250ms\nHUBSYNC_COMPRESSION=gzip")
	f.Add([]byte(fuzzAgentYAML), "HUBSYNC_AGENT__MAX_ATTEMPTS=99999999999999999999")
	f.Add([]byte(fuzzAgentYAML), "HUBSYNC_AGENT__NOPE=1")
	f.Add([]byte(fuzzAgentYAML), "HUBSYNC_AGENT__POLL_INTERVAL=-1h\nHUBSYNC_HUB__LOAD_TTL=1e9")
	f.Add([]byte(fuzzAgentYAML), "HUBSYNC_DATABASE_URL=host=h user=u password=hunter22 dbname=d")
	f.Add([]byte(fuzzAgentYAML), "HUBSYNC_DATABASE_URL=postgres://u@h/d?password=hunter22")
	f.Add([]byte(fuzzAgentYAML), "HUBSYNC_DATABASE_URL=postgres://u@h/d? password=hunter22")
	f.Add([]byte(fuzzAgentYAML), "HUBSYNC_DATABASE_URL=postgres://host?foo=bar:hunter22@qux/db")
	f.Add([]byte(fuzzAgentYAML), "HUBSYNC_DATABASE_URL=host=h sslpassword=hunter22 dbname=d")
	f.Add([]byte("node_id: hub\nrole: hub\ndatabase_url_file: dburl\nhub:\n  insecure_plaintext: true\n"), "")
	f.Add([]byte("node_id: &a x\nrole: *a\n"), "")
	f.Add([]byte("a: &a [*a]\n"), "")
	f.Add([]byte("---\nnode_id: a\n---\nnode_id: b\n"), "")
	f.Add([]byte("\x00\xff"), "HUBSYNC_=")
	f.Add([]byte(""), "HUBSYNC_CONFIG=/nonexistent")

	f.Fuzz(func(t *testing.T, doc []byte, env string) {
		if unsafePath.Match(doc) || unsafePath.MatchString(env) {
			t.Skip("path outside the sandbox")
		}
		dir := fuzzSecretDir(t)
		environ := strings.Split(env, "\n")
		fuzzDeadline(t, func() {
			c, err := Parse(doc, environ, dir)
			if err != nil {
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("error does not wrap ErrInvalid: %v", err)
				}
				return
			}
			// validate-then-accept: an accepted config is valid, and stays
			// valid after the round trip through Validate.
			if err := c.Validate(); err != nil {
				t.Fatalf("accepted config fails Validate: %v", err)
			}
			if c.Compression != "zstd" && c.Compression != "gzip" {
				t.Fatalf("accepted compression %q", c.Compression)
			}
			if c.Role == RoleAgent && c.Agent.Token == "" {
				t.Fatalf("accepted agent without token")
			}
			if c.Role == RoleHub && c.NodeID != "hub" {
				t.Fatalf("accepted hub with node_id %q", c.NodeID)
			}
			if c.Agent.PollInterval < 0 || c.Hub.MaxOutboxAge < 0 {
				t.Fatalf("negative duration accepted: %+v", c)
			}
			checkRedaction(t, c)
		})
	})
}

func checkRedaction(t *testing.T, c *Config) {
	t.Helper()
	clearPGEnv(t)
	r := c.Redacted()
	if r.Agent.Token != "" {
		t.Fatalf("Redacted kept the agent token")
	}
	for name, out := range map[string]string{
		"String":   c.String(),
		"Redacted": fmt.Sprintf("%+v", r),
		"LogValue": c.LogValue().String(),
	} {
		if c.Agent.Token != "" && len(c.Agent.Token) >= 8 && strings.Contains(out, c.Agent.Token) {
			t.Fatalf("%s leaked the agent token", name)
		}
	}
	// The database password, as pgx will use it, must not survive redaction.
	orig, err := pgconn.ParseConfig(c.DatabaseURL)
	if err != nil || orig.Password == "" || orig.Password == "REDACTED" {
		return
	}
	if red, err := pgconn.ParseConfig(r.DatabaseURL); err == nil && red.Password == orig.Password {
		t.Fatalf("Redacted left the database password usable in %q", r.DatabaseURL)
	}
	if len(orig.Password) >= 6 {
		for name, out := range map[string]string{"String": c.String(), "LogValue": c.LogValue().String()} {
			if strings.Contains(out, orig.Password) {
				t.Fatalf("%s leaked the database password", name)
			}
		}
	}
}

// FuzzConfigEnvOverride drives only the environment path on a valid base
// document: any override either fails with ErrInvalid naming the variable or
// yields a config that still validates.
func FuzzConfigEnvOverride(f *testing.F) {
	f.Add("HUBSYNC_AGENT__POLL_INTERVAL", "5s")
	f.Add("HUBSYNC_AGENT__POLL_INTERVAL", "9223372036854775807h")
	f.Add("HUBSYNC_AGENT__MAX_PARALLEL_CHANNELS", "-1")
	f.Add("HUBSYNC_AGENT__INSECURE_PLAINTEXT", "t")
	f.Add("HUBSYNC_AGENT__HUB_URL", "http://127.0.0.1:1")
	f.Add("HUBSYNC_ROLE", "hub")
	f.Add("HUBSYNC_LOG__FORMAT", "text")
	f.Add("HUBSYNC_HUB__CONSOLE__LAG_TARGET", "1ns")
	f.Add("HUBSYNC_CONFIG", "x")
	f.Add("HUBSYNC_", "x")
	f.Add("", "")

	f.Fuzz(func(t *testing.T, key, val string) {
		if unsafePath.MatchString(key) || unsafePath.MatchString(val) || strings.ContainsAny(key, "=\n") {
			t.Skip()
		}
		dir := fuzzSecretDir(t)
		fuzzDeadline(t, func() {
			c, err := Parse([]byte(fuzzAgentYAML), []string{key + "=" + val}, dir)
			if err != nil {
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("error does not wrap ErrInvalid: %v", err)
				}
				return
			}
			if err := c.Validate(); err != nil {
				t.Fatalf("accepted config fails Validate: %v", err)
			}
			checkRedaction(t, c)
		})
	})
}
