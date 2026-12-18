// Package syncconf parses, validates, normalises and diffs the declarative
// sync.yaml file. It is pure: no database access.
package syncconf

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

const Version = 1

type File struct {
	Version  int                    `yaml:"version"` // must be 1
	Channels map[string]ChannelSpec `yaml:"channels"`
	Tables   map[string]TableSpec   `yaml:"tables"`
	Routes   []RouteSpec            `yaml:"routes"`
}

type ChannelSpec struct { // nil pointer = DDL default
	Priority        *int   `yaml:"priority"`         // default 100
	MaxRows         *int   `yaml:"max_rows"`         // default 20000
	MaxBytes        *int64 `yaml:"max_bytes"`        // default 33554432
	ReservedWorkers *int   `yaml:"reserved_workers"` // default 0
	Enabled         *bool  `yaml:"enabled"`          // default true
}

type TableSpec struct {
	Channel  string `yaml:"channel"`   // required, must be a key of Channels
	Capture  string `yaml:"capture"`   // "row" (default) | "statement"
	OwnerKey string `yaml:"owner_key"` // optional column; row value must equal the pushing node's owner id
}

type RouteSpec struct {
	Tables  []string `yaml:"tables"`  // required, ≥1, each a key of Tables
	Flows   []Flow   `yaml:"flows"`   // required, ≥1
	Filter  string   `yaml:"filter"`  // optional
	LWW     bool     `yaml:"lww"`     // optional
	Enabled *bool    `yaml:"enabled"` // default true
}

// Flow is "<group>-><group>", groups in {"hub","store"}; "hub->hub" is rejected.
type Flow string

var ErrInvalid = errors.New("syncconf: invalid")

var (
	channelNameRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)
)

const (
	defaultPriority              = 100
	defaultMaxRows               = 20000
	defaultMaxBytes        int64 = 33554432
	defaultReservedWorkers       = 0
)

// maxIdentBytes is PostgreSQL's identifier length limit (NAMEDATALEN-1).
const maxIdentBytes = 63

// ValidateTableName checks a sync.yaml table key. The one canonical spelling of
// a table name everywhere Hubsync stores or compares it (hs_table, hs_outbox,
// wire rows, hs_stage, routes) is the unquoted <schema>.<relname> exactly as in
// the catalog, so reserved words, mixed case, spaces and non-ASCII characters
// are accepted as is; quoting happens only where SQL text is built. A name
// whose schema or relation part contains a dot or a double quote cannot be
// split back unambiguously, so it is rejected rather than guessed. The error
// returned wraps ErrInvalid.
func ValidateTableName(name string) error {
	if msg := tableNameProblem(name); msg != "" {
		return fmt.Errorf("%w: %s", ErrInvalid, msg)
	}
	return nil
}

// tableNameProblem returns why name is not a valid canonical table name, or "".
func tableNameProblem(name string) string {
	if !utf8.ValidString(name) {
		return fmt.Sprintf("table name %q is not valid UTF-8", name)
	}
	if strings.ContainsRune(name, '"') {
		return fmt.Sprintf("table name %q contains a double quote; schema and table names containing a double quote are not supported", name)
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			return fmt.Sprintf("table name %q contains a control character", name)
		}
	}
	if strings.Count(name, ".") != 1 {
		return fmt.Sprintf("table name %q must be schema-qualified as <schema>.<table> with exactly one dot; names containing a dot in the schema or table part are not supported", name)
	}
	schema, rel, _ := strings.Cut(name, ".")
	if schema == "" || rel == "" {
		return fmt.Sprintf("table name %q must be schema-qualified as <schema>.<table> with both parts non-empty", name)
	}
	if len(schema) > maxIdentBytes || len(rel) > maxIdentBytes {
		return fmt.Sprintf("table name %q: schema and table names are limited to 63 bytes", name)
	}
	return ""
}

// columnNameProblem returns why name is not a valid column name for
// owner_key, or "". PostgreSQL identifiers are at most 63 bytes; control
// characters and NUL cannot appear in a catalog column name.
func columnNameProblem(name string) string {
	if name == "" {
		return "column name is empty"
	}
	if !utf8.ValidString(name) {
		return fmt.Sprintf("column name %q is not valid UTF-8", name)
	}
	if len(name) > maxIdentBytes {
		return fmt.Sprintf("column name %q is longer than 63 bytes", name)
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			return fmt.Sprintf("column name %q contains a control character", name)
		}
	}
	return ""
}

// Parse decodes b strictly (unknown fields rejected, duplicate map keys are an
// error) and then validates the result.
func Parse(b []byte) (*File, error) {
	var f File
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("syncconf: parse: %w", err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: multiple YAML documents", ErrInvalid)
	}
	if err := f.Validate(); err != nil {
		return nil, err
	}
	return &f, nil
}

// Validate returns all validation problems joined with errors.Join. Each
// problem wraps ErrInvalid and names the YAML path.
func (f *File) Validate() error {
	var errs []error
	if f.Version != Version {
		errs = append(errs, fmt.Errorf("%w: version: must be %d, got %d", ErrInvalid, Version, f.Version))
	}

	channelNames := sortedKeys(f.Channels)
	for _, name := range channelNames {
		cs := f.Channels[name]
		path := "channels[" + name + "]"
		if !channelNameRE.MatchString(name) {
			errs = append(errs, fmt.Errorf("%w: %s: channel name must match %s", ErrInvalid, path, channelNameRE.String()))
		}
		if cs.Priority != nil && *cs.Priority < 0 {
			errs = append(errs, fmt.Errorf("%w: %s.priority: must be >= 0", ErrInvalid, path))
		}
		if cs.MaxRows != nil && *cs.MaxRows < 1 {
			errs = append(errs, fmt.Errorf("%w: %s.max_rows: must be >= 1", ErrInvalid, path))
		}
		if cs.MaxBytes != nil && *cs.MaxBytes < 1024 {
			errs = append(errs, fmt.Errorf("%w: %s.max_bytes: must be >= 1024", ErrInvalid, path))
		}
		if cs.ReservedWorkers != nil && *cs.ReservedWorkers < 0 {
			errs = append(errs, fmt.Errorf("%w: %s.reserved_workers: must be >= 0", ErrInvalid, path))
		}
	}

	tableNames := sortedKeys(f.Tables)
	for _, name := range tableNames {
		ts := f.Tables[name]
		path := "tables[" + name + "]"
		if msg := tableNameProblem(name); msg != "" {
			errs = append(errs, fmt.Errorf("%w: %s: %s", ErrInvalid, path, msg))
		}
		if ts.Channel == "" {
			errs = append(errs, fmt.Errorf("%w: %s.channel: required", ErrInvalid, path))
		} else if _, ok := f.Channels[ts.Channel]; !ok {
			errs = append(errs, fmt.Errorf("%w: %s.channel: unknown channel %q", ErrInvalid, path, ts.Channel))
		}
		capture := ts.Capture
		if capture == "" {
			capture = "row"
		}
		if capture != "row" && capture != "statement" {
			errs = append(errs, fmt.Errorf("%w: %s.capture: unsupported capture mode %q", ErrInvalid, path, ts.Capture))
		}
		if ts.OwnerKey != "" {
			if msg := columnNameProblem(ts.OwnerKey); msg != "" {
				errs = append(errs, fmt.Errorf("%w: %s.owner_key: %s", ErrInvalid, path, msg))
			}
		}
	}

	type routePair struct{ table, from, to string }
	seen := make(map[routePair]int)
	hasStoreHub := make(map[string]bool)
	storeStoreRoute := make(map[string]int)
	type filterRoute struct {
		index  int
		filter string
	}
	hubStoreFilter := make(map[string]filterRoute)
	storeStoreFilter := make(map[string]filterRoute)

	for i, rs := range f.Routes {
		rpath := fmt.Sprintf("routes[%d]", i)
		if len(rs.Tables) == 0 {
			errs = append(errs, fmt.Errorf("%w: %s.tables: required, at least one table", ErrInvalid, rpath))
		}
		for j, t := range rs.Tables {
			if _, ok := f.Tables[t]; !ok {
				errs = append(errs, fmt.Errorf("%w: %s.tables[%d]: unknown table %q", ErrInvalid, rpath, j, t))
			}
		}
		if len(rs.Flows) == 0 {
			errs = append(errs, fmt.Errorf("%w: %s.flows: required, at least one flow", ErrInvalid, rpath))
		}

		type parsedFlow struct{ from, to string }
		parsedFlows := make([]parsedFlow, 0, len(rs.Flows))
		flowSet := make(map[Flow]bool)
		for j, fl := range rs.Flows {
			from, to, ok := parseFlow(fl)
			if !ok {
				errs = append(errs, fmt.Errorf("%w: %s.flows[%d]: invalid flow %q; want <hub|store>-><hub|store>, not hub->hub", ErrInvalid, rpath, j, fl))
				continue
			}
			flowSet[fl] = true
			parsedFlows = append(parsedFlows, parsedFlow{from: from, to: to})
		}

		if rs.Filter != "" {
			if err := validateFilter(rs.Filter); err != nil {
				errs = append(errs, fmt.Errorf("%w: %s.filter: %v", ErrInvalid, rpath, err))
			}
			for _, fl := range rs.Flows {
				if string(fl) == "store->hub" {
					errs = append(errs, fmt.Errorf("%w: %s.filter: not allowed on a route whose flows include store->hub; split the route", ErrInvalid, rpath))
					break
				}
			}
		}

		if rs.LWW {
			exact := len(rs.Flows) == 3 && flowSet["store->hub"] && flowSet["hub->store"] && flowSet["store->store"]
			if !exact {
				errs = append(errs, fmt.Errorf("%w: %s.flows: lww requires exactly store->hub, hub->store and store->store", ErrInvalid, rpath))
			}
			for j, t := range rs.Tables {
				ts, ok := f.Tables[t]
				if !ok {
					continue
				}
				capture := ts.Capture
				if capture == "" {
					capture = "row"
				}
				if capture != "row" {
					errs = append(errs, fmt.Errorf("%w: %s.tables[%d]: lww requires capture: row for %s", ErrInvalid, rpath, j, t))
				}
			}
		}

		for _, pf := range parsedFlows {
			for _, t := range rs.Tables {
				key := routePair{table: t, from: pf.from, to: pf.to}
				if first, dup := seen[key]; dup {
					errs = append(errs, fmt.Errorf("%w: %s.flows: %s %s->%s appears more than once (first at routes[%d]); UNIQUE (table_name, from_group, to_group)", ErrInvalid, rpath, t, pf.from, pf.to, first))
				} else {
					seen[key] = i
				}
				if pf.from == "store" && pf.to == "hub" {
					hasStoreHub[t] = true
				}
				if pf.from == "hub" && pf.to == "store" {
					if _, exists := hubStoreFilter[t]; !exists {
						hubStoreFilter[t] = filterRoute{index: i, filter: rs.Filter}
					}
				}
				if pf.from == "store" && pf.to == "store" {
					if _, exists := storeStoreRoute[t]; !exists {
						storeStoreRoute[t] = i
					}
					if _, exists := storeStoreFilter[t]; !exists {
						storeStoreFilter[t] = filterRoute{index: i, filter: rs.Filter}
					}
				}
			}
		}
	}

	relayTables := make([]string, 0, len(storeStoreRoute))
	for t := range storeStoreRoute {
		relayTables = append(relayTables, t)
	}
	sort.Strings(relayTables)
	for _, t := range relayTables {
		if !hasStoreHub[t] {
			errs = append(errs, fmt.Errorf("%w: routes[%d].flows: table %s has store->store without store->hub", ErrInvalid, storeStoreRoute[t], t))
		}
	}

	// A store initial load has no row origin to choose between the hub->store
	// and store->store filters, so load_tables.sql ORs them (and an unfiltered
	// route matches everything). Require the two route filters to agree, so
	// the snapshot cannot over-deliver rows excluded by the live predicate.
	bothFlowTables := make([]string, 0, len(storeStoreFilter))
	for t := range storeStoreFilter {
		if _, ok := hubStoreFilter[t]; ok {
			bothFlowTables = append(bothFlowTables, t)
		}
	}
	sort.Strings(bothFlowTables)
	for _, t := range bothFlowTables {
		hs := hubStoreFilter[t]
		ss := storeStoreFilter[t]
		if normalizeFilterForCompare(hs.filter) == normalizeFilterForCompare(ss.filter) {
			continue
		}
		errs = append(errs, fmt.Errorf("%w: routes[%d].filter: table %s has hub->store filter %q and store->store filter %q at routes[%d].filter; filters must be identical when both routes exist because a store load combines them over rows with no origin",
			ErrInvalid, hs.index, t, hs.filter, ss.filter, ss.index))
	}

	return errors.Join(errs...)
}

// Warnings lists non-fatal problems, currently channels used by no table.
func (f *File) Warnings() []string {
	used := make(map[string]bool, len(f.Channels))
	for _, ts := range f.Tables {
		used[ts.Channel] = true
	}
	var out []string
	for _, name := range sortedKeys(f.Channels) {
		if !used[name] {
			out = append(out, fmt.Sprintf("channel %q is not used by any table", name))
		}
	}
	return out
}

// RouteRow is one hs_route row.
type RouteRow struct {
	Table     string `json:"table"`
	FromGroup string `json:"from_group"`
	ToGroup   string `json:"to_group"`
	Filter    string `json:"filter"`
	LWW       bool   `json:"lww"`
	Enabled   bool   `json:"enabled"`
}

// Expand expands tables × flows into hs_route rows, copying Filter, LWW and
// Enabled to every row, sorted by (Table, FromGroup, ToGroup).
func (f *File) Expand() []RouteRow {
	rows := make([]RouteRow, 0)
	for _, rs := range f.Routes {
		enabled := true
		if rs.Enabled != nil {
			enabled = *rs.Enabled
		}
		for _, t := range rs.Tables {
			for _, fl := range rs.Flows {
				from, to, ok := parseFlow(fl)
				if !ok {
					continue
				}
				rows = append(rows, RouteRow{
					Table:     t,
					FromGroup: from,
					ToGroup:   to,
					Filter:    rs.Filter,
					LWW:       rs.LWW,
					Enabled:   enabled,
				})
			}
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if a.Table != b.Table {
			return a.Table < b.Table
		}
		if a.FromGroup != b.FromGroup {
			return a.FromGroup < b.FromGroup
		}
		return a.ToGroup < b.ToGroup
	})
	return rows
}

func parseFlow(fl Flow) (from, to string, ok bool) {
	parts := strings.Split(string(fl), "->")
	if len(parts) != 2 {
		return "", "", false
	}
	from, to = parts[0], parts[1]
	if !validGroup(from) || !validGroup(to) {
		return "", "", false
	}
	if from == "hub" && to == "hub" {
		return "", "", false
	}
	return from, to, true
}

func validGroup(g string) bool {
	return g == "hub" || g == "store"
}

// Desired is the normalised desired state with defaults applied.
type Desired struct {
	Channels []ChannelRow `json:"channels"` // sorted by name
	Tables   []TableRow   `json:"tables"`   // sorted by name
	Routes   []RouteRow   `json:"routes"`   // Expand()
}

type ChannelRow struct {
	Channel         string `json:"channel"`
	Priority        int    `json:"priority"`
	MaxRows         int    `json:"max_rows"`
	MaxBytes        int64  `json:"max_bytes"`
	ReservedWorkers int    `json:"reserved_workers"`
	Enabled         bool   `json:"enabled"`
}

type TableRow struct {
	Table    string `json:"table"`
	Channel  string `json:"channel"`
	Capture  string `json:"capture"`
	OwnerKey string `json:"owner_key,omitempty"`
}

// Normalize applies DDL defaults and sorts channels, tables and routes.
func (f *File) Normalize() Desired {
	d := Desired{
		Channels: make([]ChannelRow, 0, len(f.Channels)),
		Tables:   make([]TableRow, 0, len(f.Tables)),
		Routes:   f.Expand(),
	}
	for _, name := range sortedKeys(f.Channels) {
		cs := f.Channels[name]
		row := ChannelRow{
			Channel:         name,
			Priority:        defaultPriority,
			MaxRows:         defaultMaxRows,
			MaxBytes:        defaultMaxBytes,
			ReservedWorkers: defaultReservedWorkers,
			Enabled:         true,
		}
		if cs.Priority != nil {
			row.Priority = *cs.Priority
		}
		if cs.MaxRows != nil {
			row.MaxRows = *cs.MaxRows
		}
		if cs.MaxBytes != nil {
			row.MaxBytes = *cs.MaxBytes
		}
		if cs.ReservedWorkers != nil {
			row.ReservedWorkers = *cs.ReservedWorkers
		}
		if cs.Enabled != nil {
			row.Enabled = *cs.Enabled
		}
		d.Channels = append(d.Channels, row)
	}
	for _, name := range sortedKeys(f.Tables) {
		ts := f.Tables[name]
		capture := ts.Capture
		if capture == "" {
			capture = "row"
		}
		d.Tables = append(d.Tables, TableRow{Table: name, Channel: ts.Channel, Capture: capture, OwnerKey: ts.OwnerKey})
	}
	return d
}

// Hash is the hex sha256 of the canonical JSON of Desired.
func (d Desired) Hash() string {
	b, err := json.Marshal(d.canonical())
	if err != nil {
		// Desired contains only strings, ints, int64 and bools.
		panic(fmt.Sprintf("syncconf: marshal desired: %v", err))
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func (d Desired) canonical() Desired {
	chans := append([]ChannelRow{}, d.Channels...)
	sort.Slice(chans, func(i, j int) bool { return chans[i].Channel < chans[j].Channel })
	tables := append([]TableRow{}, d.Tables...)
	sort.Slice(tables, func(i, j int) bool { return tables[i].Table < tables[j].Table })
	routes := append([]RouteRow{}, d.Routes...)
	sort.Slice(routes, func(i, j int) bool {
		a, b := routes[i], routes[j]
		if a.Table != b.Table {
			return a.Table < b.Table
		}
		if a.FromGroup != b.FromGroup {
			return a.FromGroup < b.FromGroup
		}
		return a.ToGroup < b.ToGroup
	})
	return Desired{Channels: chans, Tables: tables, Routes: routes}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
