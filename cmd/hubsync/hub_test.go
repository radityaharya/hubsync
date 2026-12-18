package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"hubsync/internal/config"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestHubCmd_RoleMismatch(t *testing.T) {
	cfg := &config.Config{Role: config.RoleAgent, NodeID: "store1"}
	err := runHub(context.Background(), cfg, discardLogger(), nil)
	if err == nil {
		t.Fatal("runHub with agent role: want error, got nil")
	}
	if !strings.Contains(err.Error(), "role") {
		t.Errorf("runHub role error = %q, want mention of role", err)
	}
}

func TestBuildTLSConfig(t *testing.T) {
	const certDir = "../../deploy/secrets"
	validCert := filepath.Join(certDir, "tls.crt")
	validKey := filepath.Join(certDir, "tls.key")
	missing := filepath.Join(t.TempDir(), "missing.pem")

	tests := []struct {
		name     string
		certFile string
		keyFile  string
		insecure bool
		wantNil  bool
		wantErr  bool
	}{
		{
			name:     "valid cert and key",
			certFile: validCert,
			keyFile:  validKey,
		},
		{
			name:     "no files insecure plaintext",
			insecure: true,
			wantNil:  true,
		},
		{
			name:    "no files not insecure",
			wantErr: true,
		},
		{
			name:     "missing cert file",
			certFile: missing,
			keyFile:  validKey,
			wantErr:  true,
		},
		{
			name:     "missing key file",
			certFile: validCert,
			keyFile:  missing,
			wantErr:  true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, rl, _, err := buildTLSConfig(tc.certFile, tc.keyFile, "", tc.insecure, discardLogger())
			if tc.wantErr {
				if err == nil {
					t.Fatalf("buildTLSConfig = (%v, nil), want error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("buildTLSConfig: %v", err)
			}
			if tc.wantNil {
				if got != nil {
					t.Fatalf("buildTLSConfig = %v, want nil", got)
				}
				return
			}
			if got == nil {
				t.Fatal("buildTLSConfig = nil, want config")
			}
			if got.MinVersion != tls.VersionTLS12 {
				t.Errorf("MinVersion = %d, want %d", got.MinVersion, tls.VersionTLS12)
			}
			if got.GetCertificate == nil || rl == nil {
				t.Fatal("GetCertificate/reloader not set: the certificate must be reloadable")
			}
			if c, err := got.GetCertificate(nil); err != nil || c == nil {
				t.Errorf("GetCertificate = (%v, %v), want the loaded pair", c, err)
			}
		})
	}
}

func TestHubCmd_ConsolePlaintextExposure(t *testing.T) {
	newCfg := func(allow bool) *config.Config {
		cfg := config.Default()
		cfg.NodeID = "hub"
		cfg.Role = config.RoleHub
		cfg.Hub.AdminListen = ":9090"
		cfg.Hub.Console.Enabled = true
		cfg.Hub.Console.AllowPlaintextRemote = allow
		return cfg
	}
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	if err := enforceConsoleExposure(newCfg(false), logger); err == nil || !strings.Contains(err.Error(), "allow_plaintext_remote") {
		t.Fatalf("refusal err = %v", err)
	}
	if buf.Len() != 0 {
		t.Errorf("refusal logged: %s", buf.String())
	}
	if err := enforceConsoleExposure(newCfg(true), logger); err != nil {
		t.Fatalf("override err = %v", err)
	}
	if !strings.Contains(buf.String(), "level=WARN") || !strings.Contains(buf.String(), "plaintext HTTP") {
		t.Errorf("override warning missing: %s", buf.String())
	}
}

func TestHubOptionsFromConfig(t *testing.T) {
	cfg := config.Default()
	cfg.NodeID = "hub"
	cfg.Role = config.RoleHub
	cfg.Compression = "gzip"
	cfg.Hub.ChannelBacklogLimit = 12345
	cfg.Hub.MaxDecompressionRatio = 0
	cfg.Hub.LWWMaxFutureSkew = 0
	cfg.Hub.ApplyWorkers = 7
	cfg.Hub.SpoolDir = "/tmp/spool"
	opts := hubOptionsFromConfig(cfg)
	if opts.NodeID != "hub" || opts.Compression != "gzip" || opts.ChannelBacklogLimit != 12345 ||
		opts.ApplyWorkers != 7 || opts.SpoolDir != "/tmp/spool" {
		t.Fatalf("hub.Options not mapped from config: %+v", opts)
	}
	if opts.MaxDecompressionRatio == nil || *opts.MaxDecompressionRatio != 0 {
		t.Fatalf("MaxDecompressionRatio = %v, want pointer to 0", opts.MaxDecompressionRatio)
	}
	if opts.LWWMaxFutureSkew == nil || *opts.LWWMaxFutureSkew != 0 {
		t.Fatalf("LWWMaxFutureSkew = %v, want pointer to 0", opts.LWWMaxFutureSkew)
	}
}
