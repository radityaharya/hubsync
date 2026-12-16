package admin

import (
	"fmt"
	"strings"
)

// YAML renders the proposed sync.yaml skeleton. It parses with syncconf.Parse
// as is: channels and tables are filled in, the routes are a commented TODO
// block (a file with no routes is valid and replicates nothing), and tables
// hubsync cannot replicate are listed in a trailing comment. The output is
// deterministic.
func (r DiscoverResult) YAML() string {
	var b strings.Builder
	b.WriteString("# Proposed by `hubsync admin tables discover --schema " + r.Schema + "`.\n")
	b.WriteString("# Review every line: channels group tables whose foreign keys connect them,\n")
	b.WriteString("# capture defaults to row, and no route exists until you write one.\n")
	b.WriteString("version: 1\n\n")

	if len(r.Channels) == 0 {
		if len(r.Tables) == 0 {
			b.WriteString("# no tables found in schema " + r.Schema + "\n")
		} else {
			b.WriteString("# no table in schema " + r.Schema + " can be replicated (see the end of this file)\n")
		}
		b.WriteString("channels: {}\ntables: {}\n")
		r.writeRoutesTODO(&b)
		r.writeIneligible(&b)
		return b.String()
	}

	b.WriteString("channels:\n")
	for _, c := range r.Channels {
		fmt.Fprintf(&b, "  %s: {}   # %d %s; priority 100, add reserved_workers for latency sensitive channels\n",
			c.Name, len(c.Tables), plural(len(c.Tables), "table", "tables"))
	}

	b.WriteString("\ntables:\n")
	byName := make(map[string]DiscoverTable, len(r.Tables))
	for _, t := range r.Tables {
		byName[t.Name] = t
	}
	for _, c := range r.Channels {
		for _, name := range c.Tables {
			t := byName[name]
			fmt.Fprintf(&b, "  %s:\n    channel: %s\n", t.Name, t.Channel)
			if t.StatementCandidate {
				fmt.Fprintf(&b, "    capture: row   # statement candidate: about %d writes a day; consider capture: statement (needs an immutable primary key)\n", t.WritesPerDay)
			} else {
				b.WriteString("    capture: row\n")
			}
			for _, n := range t.Notes {
				fmt.Fprintf(&b, "    # note: %s\n", n)
			}
		}
	}

	r.writeRoutesTODO(&b)
	r.writeIneligible(&b)
	return b.String()
}

func (r DiscoverResult) writeRoutesTODO(b *strings.Builder) {
	b.WriteString("\n# TODO: choose the direction of every table, then uncomment and edit.\n")
	b.WriteString("# hub->store  the hub owns the rows and spokes receive them (catalogs, prices)\n")
	b.WriteString("# store->hub  spokes own the rows and the hub collects them (sales, stocktakes)\n")
	b.WriteString("# add store->store with lww: true only for shared tables written on several nodes\n")
	b.WriteString("# A route may carry `filter:` (hub->store only) to send each spoke its own rows.\n")
	if len(r.Channels) == 0 {
		return
	}
	b.WriteString("# routes:\n")
	for _, c := range r.Channels {
		fmt.Fprintf(b, "# - tables: [%s]\n", strings.Join(c.Tables, ", "))
		b.WriteString("#   flows: [TODO]   # replace with hub->store or store->hub; an unedited TODO fails admin plan on purpose\n")
	}
}

func (r DiscoverResult) writeIneligible(b *strings.Builder) {
	var skipped []DiscoverTable
	for _, t := range r.Tables {
		if !t.Eligible {
			skipped = append(skipped, t)
		}
	}
	if len(skipped) == 0 {
		return
	}
	b.WriteString("\n# Not replicated:\n")
	for _, t := range skipped {
		fmt.Fprintf(b, "#   %s: %s\n", t.Name, strings.Join(t.Reasons, "; "))
	}
}
