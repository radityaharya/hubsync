package main

import (
	"strconv"
	"strings"
	"testing"

	"hubsync/internal/admin"
	"hubsync/internal/config"
)

func TestAdminInitResolve_DefaultsAndOverrides(t *testing.T) {
	const defaultsMaxRows int64 = 500000
	tests := []struct {
		name        string
		cfg         *config.Config
		flags       initFlagValues
		want        admin.InitOptions
		wantErrPart string
	}{
		{
			name: "agent config supplies node and group",
			cfg:  &config.Config{NodeID: "store-017", Role: config.RoleAgent},
			flags: initFlagValues{
				maxTxnRows:   defaultsMaxRows,
				crossChannel: "reject",
			},
			want: admin.InitOptions{
				NodeID: "store-017", NodeGroup: "store", MaxTxnRows: defaultsMaxRows, CrossChannel: "reject",
			},
		},
		{
			name: "hub config supplies node and group",
			cfg:  &config.Config{NodeID: "hub", Role: config.RoleHub},
			flags: initFlagValues{
				maxTxnRows:   defaultsMaxRows,
				crossChannel: "reject",
			},
			want: admin.InitOptions{
				NodeID: "hub", NodeGroup: "hub", MaxTxnRows: defaultsMaxRows, CrossChannel: "reject",
			},
		},
		{
			name: "flags override config",
			cfg:  &config.Config{NodeID: "store-017", Role: config.RoleAgent},
			flags: initFlagValues{
				node:         "store-099",
				group:        "store",
				maxTxnRows:   1000,
				crossChannel: "split",
			},
			want: admin.InitOptions{
				NodeID: "store-099", NodeGroup: "store", MaxTxnRows: 1000, CrossChannel: "split",
			},
		},
		{
			name: "node flag with group from config role",
			cfg:  &config.Config{NodeID: "store-017", Role: config.RoleAgent},
			flags: initFlagValues{
				node:         "store-099",
				maxTxnRows:   defaultsMaxRows,
				crossChannel: "reject",
			},
			want: admin.InitOptions{
				NodeID: "store-099", NodeGroup: "store", MaxTxnRows: defaultsMaxRows, CrossChannel: "reject",
			},
		},
		{
			name: "group flag with node from config",
			cfg:  &config.Config{NodeID: "store-017", Role: config.RoleAgent},
			flags: initFlagValues{
				group:        "store",
				maxTxnRows:   defaultsMaxRows,
				crossChannel: "reject",
			},
			want: admin.InitOptions{
				NodeID: "store-017", NodeGroup: "store", MaxTxnRows: defaultsMaxRows, CrossChannel: "reject",
			},
		},
		{
			name: "missing node is an error",
			cfg:  &config.Config{Role: config.RoleAgent},
			flags: initFlagValues{
				maxTxnRows:   defaultsMaxRows,
				crossChannel: "reject",
			},
			wantErrPart: "node",
		},
		{
			name: "missing group is an error",
			cfg:  &config.Config{NodeID: "store-017"},
			flags: initFlagValues{
				maxTxnRows:   defaultsMaxRows,
				crossChannel: "reject",
			},
			wantErrPart: "group",
		},
		{
			name: "nil config with no flags is an error",
			cfg:  nil,
			flags: initFlagValues{
				maxTxnRows:   defaultsMaxRows,
				crossChannel: "reject",
			},
			wantErrPart: "node",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveInitOptions(tc.cfg, tc.flags)
			if tc.wantErrPart != "" {
				if err == nil {
					t.Fatalf("resolveInitOptions = %+v, want error containing %q", got, tc.wantErrPart)
				}
				if !strings.Contains(err.Error(), tc.wantErrPart) {
					t.Fatalf("resolveInitOptions error = %q, want substring %q", err.Error(), tc.wantErrPart)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveInitOptions: %v", err)
			}
			if got != tc.want {
				t.Fatalf("resolveInitOptions = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestAdminInitCmd_Flags(t *testing.T) {
	cmd := newAdminInitCmd()

	defaults := map[string]string{
		"node":          "",
		"group":         "",
		"max-txn-rows":  "500000",
		"cross-channel": "reject",
	}
	for name, want := range defaults {
		f := cmd.Flags().Lookup(name)
		if f == nil {
			t.Fatalf("flag --%s is not defined", name)
		}
		if f.DefValue != want {
			t.Errorf("flag --%s default = %q, want %q", name, f.DefValue, want)
		}
	}

	if err := cmd.ParseFlags([]string{
		"--node", "store-017",
		"--group", "store",
		"--max-txn-rows", "1234",
		"--cross-channel", "split",
	}); err != nil {
		t.Fatalf("ParseFlags: %v", err)
	}
	for name, want := range map[string]string{
		"node":          "store-017",
		"group":         "store",
		"max-txn-rows":  "1234",
		"cross-channel": "split",
	} {
		var got string
		var err error
		if name == "max-txn-rows" {
			var n int64
			n, err = cmd.Flags().GetInt64(name)
			got = strconv.FormatInt(n, 10)
		} else {
			got, err = cmd.Flags().GetString(name)
		}
		if err != nil {
			t.Fatalf("get flag %s: %v", name, err)
		}
		if got != want {
			t.Errorf("parsed --%s = %q, want %q", name, got, want)
		}
	}
}
