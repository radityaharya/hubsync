package main

import "testing"

func TestConfigPath(t *testing.T) {
	tests := []struct {
		name string
		flag string
		env  map[string]string
		want string
	}{
		{
			name: "flag wins over env",
			flag: "/flag/config.yaml",
			env:  map[string]string{"HUBSYNC_CONFIG": "/env/config.yaml"},
			want: "/flag/config.yaml",
		},
		{
			name: "env used when flag empty",
			flag: "",
			env:  map[string]string{"HUBSYNC_CONFIG": "/env/config.yaml"},
			want: "/env/config.yaml",
		},
		{
			name: "default when flag and env empty",
			flag: "",
			env:  map[string]string{},
			want: "/etc/hubsync/config.yaml",
		},
		{
			name: "default when env empty string",
			flag: "",
			env:  map[string]string{"HUBSYNC_CONFIG": ""},
			want: "/etc/hubsync/config.yaml",
		},
		{
			name: "flag used when env absent",
			flag: "/only/flag.yaml",
			env:  nil,
			want: "/only/flag.yaml",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			getenv := func(k string) string { return tc.env[k] }
			if got := configPath(tc.flag, getenv); got != tc.want {
				t.Errorf("configPath(%q) = %q, want %q", tc.flag, got, tc.want)
			}
		})
	}
}
