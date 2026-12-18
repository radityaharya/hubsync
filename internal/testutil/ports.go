package testutil

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

// EphemeralPortMin is the start of Linux's default ephemeral port range
// (32768..60999). A port handed to a subprocess that binds it later must come
// from below this: asking the kernel for :0 then closing the listener both
// picks from the ephemeral range and races with outbound sockets (or another
// test's pooled listener) taking the port before the subprocess binds it.
const EphemeralPortMin = 32768

// PortAllocator hands out distinct loopback TCP ports from a fixed,
// deterministic range starting at an environment override (or defaultBase).
// Ports already handed out by this allocator are never returned twice. The
// range itself is validated to stay below EphemeralPortMin; callers that run
// several test invocations on one host set the env variable to move it.
type PortAllocator struct {
	env         string
	defaultBase int
	size        int

	mu       sync.Mutex
	resolved bool
	base     int
	next     int
	used     map[int]bool
}

// NewPortAllocator returns an allocator for size ports starting at defaultBase
// (or env when set and non-empty). Allocation validates that the whole range
// stays in [1024, EphemeralPortMin).
func NewPortAllocator(env string, defaultBase, size int) *PortAllocator {
	return &PortAllocator{env: env, defaultBase: defaultBase, size: size}
}

// Allocate returns the next distinct port in the allocator's range.
func (a *PortAllocator) Allocate() (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.resolved {
		base, err := a.resolveBase()
		if err != nil {
			return 0, err
		}
		a.base = base
		a.resolved = true
		a.used = make(map[int]bool)
	}
	for scanned := 0; scanned < a.size; scanned++ {
		port := a.base + a.next%a.size
		a.next++
		if a.used[port] {
			continue
		}
		a.used[port] = true
		return port, nil
	}
	return 0, fmt.Errorf("test port range %d..%d is exhausted", a.base, a.base+a.size-1)
}

func (a *PortAllocator) resolveBase() (int, error) {
	if a.size <= 0 {
		return 0, fmt.Errorf("port allocator size %d must be positive", a.size)
	}
	base := a.defaultBase
	if a.env != "" {
		if raw := strings.TrimSpace(os.Getenv(a.env)); raw != "" {
			v, err := strconv.Atoi(raw)
			if err != nil {
				return 0, fmt.Errorf("%s=%q: not a port number", a.env, raw)
			}
			base = v
		}
	}
	if base < 1024 {
		return 0, fmt.Errorf("test port base %d must be >= 1024", base)
	}
	if base+a.size > EphemeralPortMin {
		hint := ""
		if a.env != "" {
			hint = " (" + a.env + ")"
		}
		return 0, fmt.Errorf("test port range %d..%d%s must stay below %d (Linux ephemeral range)",
			base, base+a.size-1, hint, EphemeralPortMin)
	}
	return base, nil
}
