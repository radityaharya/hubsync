package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestConfig_AgentDataDir(t *testing.T) {
	if Default().Agent.DataDir != "" {
		t.Fatalf("default agent.data_dir = %q, want empty", Default().Agent.DataDir)
	}
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte("tok\n"), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}
	base := `node_id: store1
role: agent
database_url: postgres://u:p@127.0.0.1:5432/db
agent:
  hub_url: https://hub.example.com
  token_file: ` + tokenPath + `
`
	c, err := Parse([]byte(base+`  data_dir: /var/lib/postgresql/data`+"\n"), nil, "")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if c.Agent.DataDir != "/var/lib/postgresql/data" {
		t.Fatalf("agent.data_dir = %q", c.Agent.DataDir)
	}
	c, err = Parse([]byte(base), []string{"HUBSYNC_AGENT__DATA_DIR=/srv/pgdata"}, "")
	if err != nil {
		t.Fatalf("Parse env: %v", err)
	}
	if c.Agent.DataDir != "/srv/pgdata" {
		t.Fatalf("env agent.data_dir = %q", c.Agent.DataDir)
	}
}
