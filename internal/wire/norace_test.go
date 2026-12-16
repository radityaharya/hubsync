//go:build !race

package wire

const (
	streamRows    = 1_000_000
	maxHeapGrowth = 32 << 20
)
