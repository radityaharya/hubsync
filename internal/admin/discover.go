package admin

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strings"

	sqlfs "hubsync/sql"
)

var (
	adminDiscoverTablesSQL = sqlfs.Must("admin_discover_tables.sql")
	adminDiscoverFKsSQL    = sqlfs.Must("admin_discover_fks.sql")
	adminDiscoverWindowSQL = sqlfs.Must("admin_discover_window.sql")
)

const (
	// DefaultBulkRowsPerDay is the inserts plus updates per day from which a
	// table is reported as a statement capture candidate.
	DefaultBulkRowsPerDay int64 = 100000

	generalChannel = "general"
	secondsPerDay  = 86400
)

var identRE = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// DiscoverOptions selects what Discover reads.
type DiscoverOptions struct {
	Schema         string // default "public"
	BulkRowsPerDay int64  // statement candidate threshold, default DefaultBulkRowsPerDay
}

// DiscoverTable is one table of the scanned schema.
type DiscoverTable struct {
	Name               string   // schema-qualified
	PK                 []string // primary key columns in key order
	Eligible           bool     // hubsync can replicate it
	Reasons            []string // why it is not eligible
	Notes              []string // things to look at for an eligible table
	Channel            string   // suggested channel, empty when not eligible
	Capture            string   // suggested capture mode, always "row"
	StatementCandidate bool     // write rate suggests statement capture; a comment only
	WritesPerDay       int64    // (n_tup_ins + n_tup_upd) scaled to one day
}

// DiscoverChannel is one suggested channel and its tables.
type DiscoverChannel struct {
	Name   string
	Tables []string
}

// DiscoverResult is the catalog scan of one schema.
type DiscoverResult struct {
	Schema   string
	Tables   []DiscoverTable // sorted by name
	Channels []DiscoverChannel
}

type discoverRow struct {
	Name           string
	Kind           string // r | p
	Persistence    string // p | u | t
	PKCols         []string
	Partitions     int
	Inherits       bool
	HasChildren    bool
	IdentityAlways []string
	SerialPK       []string
	Inserts        int64
	Updates        int64
}

type discoverFK struct {
	Child  string // table name in the scanned schema, qualified or not
	Parent string // qualified, or unqualified in the scanned schema
}

// Discover reads the catalog behind q and proposes channels, capture modes and
// the tables hubsync cannot replicate. It only reads.
func Discover(ctx context.Context, q pgxQuerier, opt DiscoverOptions) (DiscoverResult, error) {
	if opt.Schema == "" {
		opt.Schema = "public"
	}
	if opt.BulkRowsPerDay <= 0 {
		opt.BulkRowsPerDay = DefaultBulkRowsPerDay
	}
	rows, err := q.Query(ctx, adminDiscoverTablesSQL, opt.Schema)
	if err != nil {
		return DiscoverResult{}, fmt.Errorf("discover: read tables: %w", err)
	}
	var tables []discoverRow
	for rows.Next() {
		var r discoverRow
		if err := rows.Scan(&r.Name, &r.Kind, &r.Persistence, &r.PKCols, &r.Partitions,
			&r.Inherits, &r.HasChildren, &r.IdentityAlways, &r.SerialPK, &r.Inserts, &r.Updates); err != nil {
			rows.Close()
			return DiscoverResult{}, fmt.Errorf("discover: scan table: %w", err)
		}
		tables = append(tables, r)
	}
	if err := rows.Err(); err != nil {
		return DiscoverResult{}, fmt.Errorf("discover: read tables: %w", err)
	}

	fkRows, err := q.Query(ctx, adminDiscoverFKsSQL, opt.Schema)
	if err != nil {
		return DiscoverResult{}, fmt.Errorf("discover: read foreign keys: %w", err)
	}
	var fks []discoverFK
	for fkRows.Next() {
		var fk discoverFK
		if err := fkRows.Scan(&fk.Child, &fk.Parent); err != nil {
			fkRows.Close()
			return DiscoverResult{}, fmt.Errorf("discover: scan foreign key: %w", err)
		}
		fks = append(fks, fk)
	}
	if err := fkRows.Err(); err != nil {
		return DiscoverResult{}, fmt.Errorf("discover: read foreign keys: %w", err)
	}

	var window int64
	if err := q.QueryRow(ctx, adminDiscoverWindowSQL).Scan(&window); err != nil {
		return DiscoverResult{}, fmt.Errorf("discover: read statistics window: %w", err)
	}
	res := buildDiscover(opt.Schema, tables, fks, window)
	res.markCandidates(opt.BulkRowsPerDay)
	return res, nil
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

func ineligibleReasons(schema string, r discoverRow) []string {
	var out []string
	if r.Kind == "p" {
		out = append(out, fmt.Sprintf("partitioned table (%d %s)", r.Partitions, plural(r.Partitions, "partition", "partitions")))
	}
	if r.Persistence == "u" {
		out = append(out, "unlogged table")
	}
	if r.Inherits {
		out = append(out, "inherits from another table")
	}
	if r.HasChildren {
		out = append(out, "has inheritance children")
	}
	if len(r.IdentityAlways) > 0 {
		out = append(out, "GENERATED ALWAYS AS IDENTITY column "+strings.Join(r.IdentityAlways, ", "))
	}
	if len(r.PKCols) == 0 {
		out = append(out, "no primary key")
	}
	if !identRE.MatchString(schema) {
		out = append(out, "schema name is not a lower-case identifier")
	} else if !identRE.MatchString(r.Name) {
		out = append(out, "name is not a lower-case identifier")
	}
	return out
}

func qualify(schema, name string) string {
	if strings.Contains(name, ".") {
		return name
	}
	return schema + "." + name
}

// channelName turns a table name into a valid channel name
// (^[a-z][a-z0-9_]{0,30}$).
func channelName(table string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(table) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	s := b.String()
	if s == "" || s[0] < 'a' || s[0] > 'z' {
		s = "c_" + s
	}
	if len(s) > 31 {
		s = s[:31]
	}
	return s
}

type unionFind map[string]string

func (u unionFind) find(x string) string {
	for u[x] != x {
		u[x] = u[u[x]]
		x = u[x]
	}
	return x
}

func (u unionFind) union(a, b string) {
	ra, rb := u.find(a), u.find(b)
	if ra == rb {
		return
	}
	if rb < ra {
		ra, rb = rb, ra
	}
	u[rb] = ra
}

// buildDiscover is the pure half of Discover. windowSeconds is the time the
// write counters cover. Tables joined by foreign keys form one connected
// component and share a channel, because a foreign key may not cross channels.
func buildDiscover(schema string, rows []discoverRow, fks []discoverFK, windowSeconds int64) DiscoverResult {
	res := DiscoverResult{Schema: schema}
	byName := make(map[string]*DiscoverTable, len(rows))
	for _, r := range rows {
		name := qualify(schema, r.Name)
		reasons := ineligibleReasons(schema, r)
		t := &DiscoverTable{
			Name:     name,
			PK:       append([]string(nil), r.PKCols...),
			Eligible: len(reasons) == 0,
			Reasons:  reasons,
			Capture:  "row",
		}
		if windowSeconds < 1 {
			windowSeconds = 1
		}
		t.WritesPerDay = (r.Inserts + r.Updates) * secondsPerDay / windowSeconds
		if t.Eligible && len(r.SerialPK) > 0 {
			t.Notes = append(t.Notes, "primary key column "+strings.Join(r.SerialPK, ", ")+
				" comes from a sequence: fine for hub-owned tables, but a table written on several nodes needs a globally unique key such as (site_id, local_id) or UUIDv7")
		}
		byName[name] = t
	}

	uf := make(unionFind)
	for name, t := range byName {
		if t.Eligible {
			uf[name] = name
		}
	}
	refs := make(map[string]int)
	type edge struct{ child, parent string }
	seen := make(map[edge]bool)
	for _, fk := range fks {
		child, parent := qualify(schema, fk.Child), qualify(schema, fk.Parent)
		ct := byName[child]
		if ct == nil || !ct.Eligible || child == parent {
			continue
		}
		pt := byName[parent]
		switch {
		case pt == nil && !strings.HasPrefix(parent, schema+"."):
			ct.addNote(fmt.Sprintf("foreign key to %s in another schema: that table must exist on every spoke or be synced too", parent))
		case pt == nil:
			ct.addNote(fmt.Sprintf("foreign key to %s, which hubsync does not manage: it must exist on every node", parent))
		case !pt.Eligible:
			ct.addNote(fmt.Sprintf("foreign key to %s, which is not replicable (%s): fix that table or the load will fail", parent, strings.Join(pt.Reasons, "; ")))
		default:
			uf.union(child, parent)
			if e := (edge{child, parent}); !seen[e] {
				seen[e] = true
				refs[parent]++
			}
		}
	}

	components := make(map[string][]string)
	for name := range uf {
		root := uf.find(name)
		components[root] = append(components[root], name)
	}
	type comp struct {
		members []string
		channel string
	}
	var multi []*comp
	var singles []string
	for _, members := range components {
		sort.Strings(members)
		if len(members) == 1 {
			singles = append(singles, members[0])
			continue
		}
		multi = append(multi, &comp{members: members})
	}
	sort.Slice(multi, func(i, j int) bool { return multi[i].members[0] < multi[j].members[0] })

	used := make(map[string]bool)
	if len(singles) > 0 {
		used[generalChannel] = true
	}
	for _, c := range multi {
		root := c.members[0]
		for _, m := range c.members {
			if refs[m] > refs[root] {
				root = m
			}
		}
		base := channelName(root[strings.LastIndex(root, ".")+1:])
		name := base
		for n := 2; used[name]; n++ {
			suffix := fmt.Sprintf("_%d", n)
			name = base
			if len(name)+len(suffix) > 31 {
				name = name[:31-len(suffix)]
			}
			name += suffix
		}
		used[name] = true
		c.channel = name
		for _, m := range c.members {
			byName[m].Channel = name
		}
	}
	for _, s := range singles {
		byName[s].Channel = generalChannel
	}

	names := make([]string, 0, len(byName))
	for n := range byName {
		names = append(names, n)
	}
	sort.Strings(names)
	perChannel := make(map[string][]string)
	for _, n := range names {
		t := byName[n]
		res.Tables = append(res.Tables, *t)
		if t.Eligible {
			perChannel[t.Channel] = append(perChannel[t.Channel], n)
		}
	}
	chNames := make([]string, 0, len(perChannel))
	for c := range perChannel {
		chNames = append(chNames, c)
	}
	sort.Strings(chNames)
	for _, c := range chNames {
		res.Channels = append(res.Channels, DiscoverChannel{Name: c, Tables: perChannel[c]})
	}
	res.markCandidates(DefaultBulkRowsPerDay)
	return res
}

func (t *DiscoverTable) addNote(n string) {
	for _, have := range t.Notes {
		if have == n {
			return
		}
	}
	t.Notes = append(t.Notes, n)
}

func (r *DiscoverResult) markCandidates(threshold int64) {
	for i := range r.Tables {
		t := &r.Tables[i]
		t.StatementCandidate = t.Eligible && t.WritesPerDay >= threshold
	}
}
