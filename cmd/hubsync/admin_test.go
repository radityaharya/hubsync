package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadTokenFile_TrimAndErrors(t *testing.T) {
	dir := t.TempDir()
	w := func(name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
		return p
	}
	tests := []struct {
		name    string
		path    string
		want    string
		wantErr bool
	}{
		{name: "trailing newline trimmed", path: w("a", "tok-1\n"), want: "tok-1"},
		{name: "trailing crlf tab space trimmed", path: w("b", "tok-2\r\n\t "), want: "tok-2"},
		{name: "internal whitespace kept", path: w("c", " tok 3 \n"), want: " tok 3"},
		{name: "empty after trim", path: w("d", "\r\n\t "), wantErr: true},
		{name: "missing", path: filepath.Join(dir, "nope"), wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := readTokenFile(tc.path)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("readTokenFile(%q) = %q, want error", tc.path, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("readTokenFile(%q): %v", tc.path, err)
			}
			if got != tc.want {
				t.Errorf("readTokenFile(%q) = %q, want %q", tc.path, got, tc.want)
			}
		})
	}
}
