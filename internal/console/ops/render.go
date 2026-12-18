package ops

import (
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"

	"hubsync/internal/syncconf"
)

type renderRoute struct {
	tables  []string
	flows   []string
	filter  string
	lww     bool
	enabled bool
}

// Render returns the canonical sync.yaml rendering of d.
//
// The output is normalised: channels, tables and routes are sorted, channel
// defaults are explicit, routes are grouped by flow for ordinary routes and
// lww routes carry their three flows in one entry (as required by
// syncconf.Parse validation). Parsing the result yields the same Desired.
func Render(d syncconf.Desired) string {
	root := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	appendMap(root, "version", intNode(1))

	channels := append([]syncconf.ChannelRow(nil), d.Channels...)
	sort.Slice(channels, func(i, j int) bool { return channels[i].Channel < channels[j].Channel })
	chNode := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	for _, c := range channels {
		m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		appendMap(m, "priority", intNode(int64(c.Priority)))
		appendMap(m, "max_rows", intNode(int64(c.MaxRows)))
		appendMap(m, "max_bytes", intNode(c.MaxBytes))
		appendMap(m, "reserved_workers", intNode(int64(c.ReservedWorkers)))
		appendMap(m, "enabled", boolNode(c.Enabled))
		appendMap(chNode, c.Channel, m)
	}
	appendMap(root, "channels", chNode)

	tables := append([]syncconf.TableRow(nil), d.Tables...)
	sort.Slice(tables, func(i, j int) bool { return tables[i].Table < tables[j].Table })
	tblNode := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	for _, t := range tables {
		m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		appendMap(m, "channel", strNode(t.Channel))
		appendMap(m, "capture", strNode(t.Capture))
		if t.OwnerKey != "" {
			appendMap(m, "owner_key", strNode(t.OwnerKey))
		}
		appendMap(tblNode, t.Table, m)
	}
	appendMap(root, "tables", tblNode)

	routesSeq := &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
	for _, r := range collectRenderRoutes(d.Routes) {
		m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		appendMap(m, "tables", stringSeq(r.tables))
		appendMap(m, "flows", stringSeq(r.flows))
		if r.filter != "" {
			appendMap(m, "filter", strNode(r.filter))
		}
		if r.lww {
			appendMap(m, "lww", boolNode(true))
		}
		if !r.enabled {
			appendMap(m, "enabled", boolNode(false))
		}
		routesSeq.Content = append(routesSeq.Content, m)
	}
	appendMap(root, "routes", routesSeq)

	out, err := yaml.Marshal(root)
	if err != nil {
		// The tree contains only scalars, sequences and mappings.
		panic("console ops: render sync config: " + err.Error())
	}
	return string(out)
}

func collectRenderRoutes(rows []syncconf.RouteRow) []renderRoute {
	sorted := append([]syncconf.RouteRow(nil), rows...)
	sort.Slice(sorted, func(i, j int) bool {
		a, b := sorted[i], sorted[j]
		if a.Table != b.Table {
			return a.Table < b.Table
		}
		if a.FromGroup != b.FromGroup {
			return a.FromGroup < b.FromGroup
		}
		return a.ToGroup < b.ToGroup
	})

	type nonLWWKey struct {
		from, to, filter string
		enabled          bool
	}
	var nonLWW []renderRoute
	nonLWWIndex := make(map[nonLWWKey]int)
	var lwwRoutes []renderRoute
	lwwIndex := make(map[string]int)

	for _, r := range sorted {
		flow := r.FromGroup + "->" + r.ToGroup
		if r.LWW {
			key := r.Table + "\x00" + r.Filter + "\x00" + strconv.FormatBool(r.Enabled)
			i, ok := lwwIndex[key]
			if !ok {
				i = len(lwwRoutes)
				lwwIndex[key] = i
				lwwRoutes = append(lwwRoutes, renderRoute{
					tables:  []string{r.Table},
					filter:  r.Filter,
					lww:     true,
					enabled: r.Enabled,
				})
			}
			lwwRoutes[i].flows = appendUnique(lwwRoutes[i].flows, flow)
			continue
		}
		key := nonLWWKey{from: r.FromGroup, to: r.ToGroup, filter: r.Filter, enabled: r.Enabled}
		i, ok := nonLWWIndex[key]
		if !ok {
			i = len(nonLWW)
			nonLWWIndex[key] = i
			nonLWW = append(nonLWW, renderRoute{
				flows:   []string{flow},
				filter:  r.Filter,
				enabled: r.Enabled,
			})
		}
		nonLWW[i].tables = appendUnique(nonLWW[i].tables, r.Table)
	}

	for i := range lwwRoutes {
		lwwRoutes[i].flows = canonicalLWWFlows(lwwRoutes[i].flows)
	}
	all := append(nonLWW, lwwRoutes...)
	for i := range all {
		sort.Strings(all[i].tables)
	}
	sort.SliceStable(all, func(i, j int) bool {
		a, b := all[i], all[j]
		if a.tables[0] != b.tables[0] {
			return a.tables[0] < b.tables[0]
		}
		af, bf := strings.Join(a.flows, ","), strings.Join(b.flows, ",")
		if af != bf {
			return af < bf
		}
		if a.filter != b.filter {
			return a.filter < b.filter
		}
		if a.lww != b.lww {
			return !a.lww
		}
		return a.enabled && !b.enabled
	})
	return all
}

func canonicalLWWFlows(flows []string) []string {
	want := []string{"store->hub", "hub->store", "store->store"}
	set := make(map[string]bool, len(flows))
	for _, f := range flows {
		set[f] = true
	}
	if len(set) == len(want) {
		ok := true
		for _, f := range want {
			if !set[f] {
				ok = false
				break
			}
		}
		if ok {
			return want
		}
	}
	out := append([]string(nil), flows...)
	sort.Strings(out)
	return out
}

func appendUnique(list []string, v string) []string {
	for _, x := range list {
		if x == v {
			return list
		}
	}
	return append(list, v)
}

func appendMap(m *yaml.Node, key string, value *yaml.Node) {
	m.Content = append(m.Content, strNode(key), value)
}

func strNode(s string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: s}
}

func intNode(n int64) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.FormatInt(n, 10)}
}

func boolNode(b bool) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: strconv.FormatBool(b)}
}

func stringSeq(items []string) *yaml.Node {
	seq := &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq", Style: yaml.FlowStyle}
	for _, it := range items {
		seq.Content = append(seq.Content, strNode(it))
	}
	return seq
}
