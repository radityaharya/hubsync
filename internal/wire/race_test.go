//go:build race

package wire

const (
	streamRows    = 50_000
	maxHeapGrowth = 24 << 20
)
