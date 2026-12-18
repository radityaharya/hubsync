package testutil

import (
	"strconv"
	"strings"
	"testing"
)

func TestPortAllocatorDistinctBelowEphemeral(t *testing.T) {
	const (
		base = 30000
		size = 64
	)
	a := NewPortAllocator("HS_TEST_PORT_UNUSED", base, size)
	seen := make(map[int]bool, size)
	for i := 0; i < size; i++ {
		port, err := a.Allocate()
		if err != nil {
			t.Fatalf("Allocate #%d: %v", i, err)
		}
		if port < base || port >= base+size {
			t.Fatalf("Allocate #%d = %d, want in [%d, %d)", i, port, base, base+size)
		}
		if port >= EphemeralPortMin {
			t.Fatalf("Allocate #%d = %d, want below %d", i, port, EphemeralPortMin)
		}
		if seen[port] {
			t.Fatalf("Allocate #%d reused port %d", i, port)
		}
		seen[port] = true
	}
	if _, err := a.Allocate(); err == nil {
		t.Fatal("Allocate past range size succeeded, want exhaustion error")
	}
}

func TestPortAllocatorEnvOverride(t *testing.T) {
	const (
		envName     = "HS_TEST_PORT_BASE"
		defaultBase = 30000
		override    = 31000
		size        = 8
	)
	t.Setenv(envName, strconv.Itoa(override))
	a := NewPortAllocator(envName, defaultBase, size)
	port, err := a.Allocate()
	if err != nil {
		t.Fatalf("Allocate: %v", err)
	}
	if port < override || port >= override+size {
		t.Fatalf("Allocate = %d, want in [%d, %d) from %s", port, override, override+size, envName)
	}
}

func TestPortAllocatorRejectsBadRanges(t *testing.T) {
	tests := []struct {
		name string
		env  string
		base int
		size int
		want string
	}{
		{name: "default crosses ephemeral", base: EphemeralPortMin - 8, size: 16, want: "must stay below"},
		{name: "base in ephemeral", base: EphemeralPortMin, size: 1, want: "must stay below"},
		{name: "privileged base", base: 80, size: 1, want: ">= 1024"},
		{name: "zero size", base: 30000, size: 0, want: "must be positive"},
		{name: "non numeric env", env: "nope", base: 30000, size: 8, want: "not a port number"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			envName := "HS_TEST_PORT_BAD"
			if tc.env != "" {
				t.Setenv(envName, tc.env)
			} else {
				t.Setenv(envName, "")
			}
			a := NewPortAllocator(envName, tc.base, tc.size)
			_, err := a.Allocate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Allocate error = %v, want containing %q", err, tc.want)
			}
		})
	}
}
