package smoke

import (
	"fmt"
	"sort"
)

// tableChecksum is a node's row count for a table and the md5 of its rows in
// deterministic order.
type tableChecksum struct {
	RowCount int64
	MD5      string
}

// checksumMismatch describes one table whose row count or md5 differs from the
// reference node (the lexicographically first node), or whose presence differs.
type checksumMismatch struct {
	Table  string
	Node   string
	Reason string
}

// compareChecksums compares per-node table checksums against a reference node.
// The reference is the lexicographically first node name. Results are ordered
// by table, then node, so callers get deterministic output.
func compareChecksums(perNode map[string]map[string]tableChecksum) []checksumMismatch {
	if len(perNode) < 2 {
		return nil
	}
	nodes := make([]string, 0, len(perNode))
	for node := range perNode {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	refNode := nodes[0]

	tableSet := make(map[string]struct{})
	for _, node := range nodes {
		for table := range perNode[node] {
			tableSet[table] = struct{}{}
		}
	}
	tables := make([]string, 0, len(tableSet))
	for table := range tableSet {
		tables = append(tables, table)
	}
	sort.Strings(tables)

	var out []checksumMismatch
	for _, table := range tables {
		ref, okRef := perNode[refNode][table]
		for _, node := range nodes[1:] {
			got, ok := perNode[node][table]
			switch {
			case okRef && !ok:
				out = append(out, checksumMismatch{
					Table:  table,
					Node:   node,
					Reason: fmt.Sprintf("table missing (present on %s)", refNode),
				})
				continue
			case !okRef && ok:
				out = append(out, checksumMismatch{
					Table:  table,
					Node:   refNode,
					Reason: fmt.Sprintf("table missing (present on %s)", node),
				})
				continue
			case !okRef && !ok:
				continue
			}
			if ref.RowCount != got.RowCount {
				out = append(out, checksumMismatch{
					Table:  table,
					Node:   node,
					Reason: fmt.Sprintf("row_count differs: %s=%d %s=%d", refNode, ref.RowCount, node, got.RowCount),
				})
			}
			if ref.MD5 != got.MD5 {
				out = append(out, checksumMismatch{
					Table:  table,
					Node:   node,
					Reason: fmt.Sprintf("md5 differs: %s=%s %s=%s", refNode, ref.MD5, node, got.MD5),
				})
			}
		}
	}
	return out
}
