package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"hubsync/internal/config"
)

func dxInit(t *testing.T, args ...string) (stdout string, err error) {
	t.Helper()
	root := newRootCmd()
	var out, errOut bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&errOut)
	root.SetArgs(append([]string{"init"}, args...))
	err = root.ExecuteContext(context.Background())
	return out.String(), err
}

func dxWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestDX3_InitCmd_Registration(t *testing.T) {
	root := newRootCmd()
	sub, _, err := root.Find([]string{"init", "hub"})
	if err != nil || sub.Name() != "hub" {
		t.Fatalf("init hub not registered: %v", err)
	}
	if _, _, err := root.Find([]string{"init", "agent"}); err != nil {
		t.Fatalf("init agent not registered: %v", err)
	}
	for _, name := range []string{"dir", "node-id", "database-url", "hub-url", "force"} {
		if root.Commands() == nil {
			t.Fatal("no commands")
		}
		agent, _, _ := root.Find([]string{"init", "agent"})
		if agent.Flags().Lookup(name) == nil {
			t.Errorf("init agent has no --%s", name)
		}
	}
}

func TestDX3_Init_HubRoundTrip(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "hs")
	out, err := dxInit(t, "hub", "--dir", dir, "--database-url", "postgres://hubsync:p%40ss@db:5432/hub?sslmode=verify-full")
	if err != nil {
		t.Fatalf("init hub: %v", err)
	}
	cfgPath := filepath.Join(dir, "config.yaml")
	info, err := os.Stat(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("config mode = %04o, want 0600 (it holds the database password)", info.Mode().Perm())
	}
	// the TLS files are the operator's job; the loader must name them.
	_, err = config.Load(cfgPath, nil)
	if err == nil || !strings.Contains(err.Error(), "hub.tls_cert_file") {
		t.Fatalf("Load before TLS files exist: %v, want a hub.tls_cert_file error", err)
	}
	dxWrite(t, filepath.Join(dir, "tls.crt"), "x")
	dxWrite(t, filepath.Join(dir, "tls.key"), "x")
	cfg, err := config.Load(cfgPath, nil)
	if err != nil {
		t.Fatalf("Load generated hub config: %v", err)
	}
	if cfg.Role != config.RoleHub || cfg.NodeID != "hub" || cfg.DatabaseURL != "postgres://hubsync:p%40ss@db:5432/hub?sslmode=verify-full" {
		t.Errorf("loaded = role %q node %q url %q", cfg.Role, cfg.NodeID, cfg.DatabaseURL)
	}
	want := config.Default()
	got := *cfg
	got.Hub.TLSCertFile, got.Hub.TLSKeyFile = "", ""
	if !reflect.DeepEqual(got.Hub, want.Hub) || got.Log != want.Log || got.Compression != want.Compression {
		t.Errorf("generated hub config is not at defaults:\n got  %+v\n want %+v", got.Hub, want.Hub)
	}
	for _, step := range []string{
		"1. hubsync admin init --config " + cfgPath,
		"2. hubsync doctor --config " + cfgPath,
		"3. hubsync hub --config " + cfgPath,
	} {
		if !strings.Contains(out, step) {
			t.Errorf("output lacks %q:\n%s", step, out)
		}
	}
	// regression: `admin init` (step 1) already loads the config, which checks the TLS files
	if i, j := strings.Index(out, "Before step 1, put tls.crt"), strings.Index(out, "1. hubsync admin init"); i < 0 || j < 0 || i > j {
		t.Errorf("the TLS files must be announced before step 1:\n%s", out)
	}
	if !strings.Contains(out, "tls.crt") {
		t.Errorf("hub output must tell the operator to provide tls.crt and tls.key:\n%s", out)
	}
	if strings.Contains(out, "p%40ss") {
		t.Errorf("output leaks the database password:\n%s", out)
	}
}

func TestDX3_Init_AgentRoundTrip(t *testing.T) {
	dir := t.TempDir()
	out, err := dxInit(t, "agent", "--dir", dir, "--node-id", "store-017",
		"--database-url", "postgres://hubsync@127.0.0.1:5432/pos", "--hub-url", "https://hub.example.com:8443")
	if err != nil {
		t.Fatalf("init agent: %v", err)
	}
	tokPath := filepath.Join(dir, "token")
	info, err := os.Stat(tokPath)
	if err != nil {
		t.Fatalf("token placeholder missing: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("token placeholder mode = %04o, want 0600", info.Mode().Perm())
	}
	cfgPath := filepath.Join(dir, "config.yaml")
	if _, err := config.Load(cfgPath, nil); err == nil || !strings.Contains(err.Error(), "agent.token_file") {
		t.Fatalf("Load with the empty placeholder = %v, want an agent.token_file error", err)
	}
	dxWrite(t, tokPath, "the-token\n")
	cfg, err := config.Load(cfgPath, nil)
	if err != nil {
		t.Fatalf("Load generated agent config: %v", err)
	}
	if cfg.NodeID != "store-017" || cfg.Role != config.RoleAgent || cfg.Agent.HubURL != "https://hub.example.com:8443" ||
		cfg.Agent.Token != "the-token" || cfg.DatabaseURL != "postgres://hubsync@127.0.0.1:5432/pos" {
		t.Errorf("loaded = %+v", cfg.Agent)
	}
	want := config.Default()
	got := *cfg
	got.Agent.HubURL, got.Agent.TokenFile, got.Agent.Token = "", "", ""
	if !reflect.DeepEqual(got.Agent, want.Agent) || got.Log != want.Log || got.Compression != want.Compression {
		t.Errorf("generated agent config is not at defaults:\n got  %+v\n want %+v", got.Agent, want.Agent)
	}
	for _, step := range []string{
		"1. hubsync admin init --config " + cfgPath,
		"2. hubsync doctor --config " + cfgPath,
		"3. hubsync agent --config " + cfgPath,
	} {
		if !strings.Contains(out, step) {
			t.Errorf("output lacks %q:\n%s", step, out)
		}
	}
	if !strings.Contains(out, "Before step 1, put this node's token in "+tokPath) {
		t.Errorf("the token must be announced before step 1 (the loader rejects an empty token file):\n%s", out)
	}
	if !strings.Contains(out, "hubsync admin node register --node store-017 --group store") || !strings.Contains(out, "chmod 0400") {
		t.Errorf("agent output must say how to get the token:\n%s", out)
	}
}

func TestDX3_Init_EveryConfigKeyAppears(t *testing.T) {
	keysOf := func(typ reflect.Type) []string { return yamlKeys(typ) }
	cases := []struct {
		role string
		args []string
		want map[string][]string // section -> keys
	}{
		{"hub", []string{"hub"}, map[string][]string{
			"":        {"node_id", "role", "database_url", "database_url_file", "compression"},
			"log":     keysOf(reflect.TypeFor[config.LogConfig]()),
			"hub":     keysOf(reflect.TypeFor[config.HubConfig]()),
			"console": keysOf(reflect.TypeFor[config.ConsoleConfig]()),
		}},
		{"agent", []string{"agent", "--node-id", "s1"}, map[string][]string{
			"":      {"node_id", "role", "database_url", "database_url_file", "compression"},
			"log":   keysOf(reflect.TypeFor[config.LogConfig]()),
			"agent": keysOf(reflect.TypeFor[config.AgentConfig]()),
		}},
	}
	for _, tc := range cases {
		t.Run(tc.role, func(t *testing.T) {
			dir := t.TempDir()
			if _, err := dxInit(t, append(tc.args, "--dir", dir)...); err != nil {
				t.Fatal(err)
			}
			b, err := os.ReadFile(filepath.Join(dir, "config.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			text := string(b)
			for section, keys := range tc.want {
				for _, k := range keys {
					if section == "hub" && k == "console" || section == "" && (k == "log" || k == "agent" || k == "hub") {
						continue
					}
					re := regexp.MustCompile(`(?m)^\s*#?\s*` + regexp.QuoteMeta(k) + `:`)
					if !re.MatchString(text) {
						t.Errorf("%s config lacks key %q (section %q):\n%s", tc.role, k, section, text)
					}
				}
			}
			for _, line := range strings.Split(text, "\n") {
				trim := strings.TrimSpace(line)
				if trim == "" || strings.HasPrefix(trim, "#") || strings.HasPrefix(trim, "log:") ||
					strings.HasPrefix(trim, "hub:") || strings.HasPrefix(trim, "agent:") || strings.HasPrefix(trim, "console:") ||
					strings.HasPrefix(trim, "node_id:") || strings.HasPrefix(trim, "role:") {
					continue
				}
				if !strings.Contains(line, " # ") {
					t.Errorf("setting without a one-line comment: %q", line)
				}
			}
		})
	}
}

func TestDX3_Init_RefusesOverwriteWithoutForce(t *testing.T) {
	dir := t.TempDir()
	if _, err := dxInit(t, "agent", "--dir", dir, "--node-id", "s1"); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "config.yaml")
	dxWrite(t, cfgPath, "node_id: precious\n")
	dxWrite(t, filepath.Join(dir, "token"), "real-token\n")

	_, err := dxInit(t, "agent", "--dir", dir, "--node-id", "s1")
	if err == nil {
		t.Fatal("init overwrote an existing file")
	}
	h, ok := hintFor(err)
	if !ok || h.Cause != "refusing to overwrite "+cfgPath || h.Fix != "use --force to replace it, or choose another --dir" {
		t.Errorf("hint = %+v ok=%v (err %v)", h, ok, err)
	}
	if b, _ := os.ReadFile(cfgPath); string(b) != "node_id: precious\n" {
		t.Errorf("config changed despite refusal: %q", b)
	}

	if _, err := dxInit(t, "agent", "--dir", dir, "--node-id", "s2", "--force"); err != nil {
		t.Fatalf("init --force: %v", err)
	}
	b, _ := os.ReadFile(cfgPath)
	if !strings.Contains(string(b), "node_id: s2") {
		t.Errorf("--force did not replace the config:\n%s", b)
	}
	if tok, _ := os.ReadFile(filepath.Join(dir, "token")); string(tok) != "real-token\n" {
		t.Errorf("--force destroyed a real token: %q", tok)
	}
}

func TestDX3_Init_TokenAloneBlocksWithoutForce(t *testing.T) {
	dir := t.TempDir()
	dxWrite(t, filepath.Join(dir, "token"), "x")
	if _, err := dxInit(t, "agent", "--dir", dir, "--node-id", "s1"); err == nil {
		t.Fatal("init ignored an existing token file")
	}
	if _, err := os.Stat(filepath.Join(dir, "config.yaml")); err == nil {
		t.Error("config.yaml written although the run was refused: partial output")
	}
}

func TestDX3_Init_ForceTokenFailureKeepsExistingConfig(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	const old = "node_id: precious\n"
	dxWrite(t, cfgPath, old)
	// A dangling symlink at token makes placeholder creation fail (O_EXCL sees
	// EEXIST) after the precheck, which stats through the link and sees no file.
	if err := os.Symlink(filepath.Join(dir, "missing-target"), filepath.Join(dir, "token")); err != nil {
		t.Fatal(err)
	}
	_, err := dxInit(t, "agent", "--dir", dir, "--node-id", "s2", "--force")
	if err == nil {
		t.Fatal("init --force succeeded although token placeholder creation failed")
	}
	if b, _ := os.ReadFile(cfgPath); string(b) != old {
		t.Errorf("config changed despite failed token creation: %q", b)
	}
	if info, statErr := os.Stat(cfgPath); statErr != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("existing config mode/stat = %v, %v; want unchanged 0600", info, statErr)
	}
}

func TestDX3_Init_ForceUnwritableDirKeepsExistingConfig(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory permissions")
	}
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	const old = "node_id: precious\n"
	dxWrite(t, cfgPath, old)
	if err := os.Chmod(dir, 0o500); err != nil { //nolint:gosec // deliberately unwritable directory for the test
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(dir, 0o700) }() //nolint:gosec // restore directory mode for cleanup
	_, err := dxInit(t, "hub", "--dir", dir, "--force")
	if err == nil {
		t.Fatal("init --force in an unwritable directory succeeded")
	}
	if b, _ := os.ReadFile(cfgPath); string(b) != old {
		t.Errorf("existing config was truncated or replaced despite the failure: %q", b)
	}
}

func TestDX3_Init_ForceReplacesModeWith0600(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	dxWrite(t, cfgPath, "node_id: precious\n")
	if err := os.Chmod(cfgPath, 0o644); err != nil { //nolint:gosec // wide mode on purpose
		t.Fatal(err)
	}
	tokPath := filepath.Join(dir, "token")
	dxWrite(t, tokPath, "real-token\n")
	if _, err := dxInit(t, "agent", "--dir", dir, "--node-id", "s2", "--force"); err != nil {
		t.Fatalf("init --force: %v", err)
	}
	info, err := os.Stat(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("replaced config mode = %04o, want 0600", info.Mode().Perm())
	}
	if b, _ := os.ReadFile(cfgPath); !strings.Contains(string(b), "node_id: s2") {
		t.Errorf("--force did not replace the config:\n%s", b)
	}
	if b, _ := os.ReadFile(tokPath); string(b) != "real-token\n" {
		t.Errorf("--force destroyed a real token: %q", b)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Errorf("init left extra files behind: %v", names)
	}
}

func TestDX3_Init_FlagValidation(t *testing.T) {
	cases := []struct {
		name  string
		args  []string
		cause string
		fix   string
	}{
		{"agent needs node id", []string{"agent"}, "--node-id is required for an agent", `pick the node id you will register on the hub: hubsync init agent --node-id store-017`},
		{"bad node id", []string{"agent", "--node-id", "Store 1"}, `node id "Store 1" is not valid: use lower-case letters, digits, "-" and "_"`, "for example --node-id store-017"},
		{"agent cannot be hub", []string{"agent", "--node-id", "hub"}, `node id "hub" is reserved for the hub`, "pick another --node-id for the agent"},
		{"hub url without scheme", []string{"agent", "--node-id", "s1", "--hub-url", "hub.example.com"}, "agent.hub_url needs a scheme: write https://HOST[:PORT]", fixHubURL},
		{"hub url http", []string{"agent", "--node-id", "s1", "--hub-url", "http://hub.example.com"}, "agent.hub_url uses plain http://, which agents refuse", "use https:// (TLS is mandatory); insecure_plaintext is only for in-process tests"},
		{"hub rejects node id", []string{"hub", "--node-id", "x"}, `a hub config always has node id "hub"`, "drop --node-id"},
		{"hub rejects hub url", []string{"hub", "--hub-url", "https://x"}, "--hub-url only applies to an agent config", "drop --hub-url, or run: hubsync init agent"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			_, err := dxInit(t, append(tc.args, "--dir", dir)...)
			if err == nil {
				t.Fatal("no error")
			}
			h, ok := hintFor(err)
			if !ok || h.Cause != tc.cause || h.Fix != tc.fix {
				t.Errorf("hint = %+v ok=%v, want cause %q fix %q (err %v)", h, ok, tc.cause, tc.fix, err)
			}
			if entries, _ := os.ReadDir(dir); len(entries) != 0 {
				t.Errorf("files written despite the error: %v", entries)
			}
		})
	}
}

func TestDX3_Init_YAMLQuotingOfURL(t *testing.T) {
	dir := t.TempDir()
	url := "host=db user=hub password='a: b # c' dbname=hub"
	if _, err := dxInit(t, "hub", "--dir", dir, "--database-url", url); err != nil {
		t.Fatal(err)
	}
	dxWrite(t, filepath.Join(dir, "tls.crt"), "x")
	dxWrite(t, filepath.Join(dir, "tls.key"), "x")
	cfg, err := config.Load(filepath.Join(dir, "config.yaml"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DatabaseURL != url {
		t.Errorf("DatabaseURL = %q, want %q", cfg.DatabaseURL, url)
	}
}
