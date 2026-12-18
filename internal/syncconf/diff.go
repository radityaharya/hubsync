package syncconf

import (
	"fmt"
	"sort"
	"strconv"
)

type ChangeKind string

const (
	Add    ChangeKind = "add"
	Modify ChangeKind = "modify"
	Remove ChangeKind = "remove"
)

type Risk string

const (
	RiskNone    Risk = ""
	RiskConfirm Risk = "confirm"
	RiskBlocked Risk = "blocked"
)

type Change struct {
	Kind     ChangeKind
	Object   string // "channel" | "table" | "route"
	Key      string // channel name | table name | "table:from->to"
	Field    string // for Modify, e.g. "priority"; "" otherwise
	Old, New string // display values
	Risk     Risk
	Reason   string
}

// Risk rulings recorded here (contract §7.4, advisor review):
//   - route lww change: confirm (kept as is)
//   - channel enable false->true: none (kept as is)
//   - table channel change: blocked (do not downgrade to confirm)
//   - channel remove: blocked if a desired-file table still uses it, otherwise confirm
const (
	reasonChannelRemove        = "removing a channel can strand an undelivered backlog; plan checks hs_txn and hs_batch"
	reasonChannelRemoveBlocked = "channel is referenced by a table"
	reasonChannelDisable       = "disabling a channel stops sending"
	reasonTableRemove          = "capture stops on every node; outbox history is still delivered"
	reasonTableCapture         = "agents reinstall triggers; statement mode requires an immutable primary key"
	reasonTableOwnerKey        = "changing owner_key changes which pushed rows pass ownership checks"
	reasonTableChannel         = "moving a table to another channel requires the drain procedure"
	reasonRouteAddStore        = "existing rows are not sent; run admin backfill for the target"
	reasonRouteFilter          = "rows that move between targets are not re-sent"
	reasonRouteLWW             = "changes conflict resolution for this route"
	reasonRouteRemove          = "stops sending at once; outbox rows for it are skipped"
)

// Diff compares current and desired state and returns changes in deterministic
// order: channels, tables, routes; then Key; then Field.
func Diff(current, desired Desired) []Change {
	var out []Change

	curCh := make(map[string]ChannelRow, len(current.Channels))
	for _, c := range current.Channels {
		curCh[c.Channel] = c
	}
	desCh := make(map[string]ChannelRow, len(desired.Channels))
	for _, c := range desired.Channels {
		desCh[c.Channel] = c
	}
	desTables := make(map[string]TableRow, len(desired.Tables))
	for _, t := range desired.Tables {
		desTables[t.Table] = t
	}

	for _, k := range unionKeys(curCh, desCh) {
		c, inCur := curCh[k]
		d, inDes := desCh[k]
		switch {
		case !inCur:
			out = append(out, Change{Kind: Add, Object: "channel", Key: k, New: channelDisplay(d), Risk: RiskNone})
		case !inDes:
			risk, reason := RiskConfirm, reasonChannelRemove
			for _, t := range desired.Tables {
				if t.Channel == k {
					risk, reason = RiskBlocked, reasonChannelRemoveBlocked
					break
				}
			}
			out = append(out, Change{Kind: Remove, Object: "channel", Key: k, Old: channelDisplay(c), Risk: risk, Reason: reason})
		default:
			if c.Enabled != d.Enabled {
				risk, reason := RiskNone, ""
				if !d.Enabled {
					risk, reason = RiskConfirm, reasonChannelDisable
				}
				out = append(out, Change{
					Kind: Modify, Object: "channel", Key: k, Field: "enabled",
					Old: strconv.FormatBool(c.Enabled), New: strconv.FormatBool(d.Enabled),
					Risk: risk, Reason: reason,
				})
			}
			if c.MaxBytes != d.MaxBytes {
				out = append(out, Change{
					Kind: Modify, Object: "channel", Key: k, Field: "max_bytes",
					Old: strconv.FormatInt(c.MaxBytes, 10), New: strconv.FormatInt(d.MaxBytes, 10),
					Risk: RiskNone,
				})
			}
			if c.MaxRows != d.MaxRows {
				out = append(out, Change{
					Kind: Modify, Object: "channel", Key: k, Field: "max_rows",
					Old: strconv.Itoa(c.MaxRows), New: strconv.Itoa(d.MaxRows),
					Risk: RiskNone,
				})
			}
			if c.Priority != d.Priority {
				out = append(out, Change{
					Kind: Modify, Object: "channel", Key: k, Field: "priority",
					Old: strconv.Itoa(c.Priority), New: strconv.Itoa(d.Priority),
					Risk: RiskNone,
				})
			}
			if c.ReservedWorkers != d.ReservedWorkers {
				out = append(out, Change{
					Kind: Modify, Object: "channel", Key: k, Field: "reserved_workers",
					Old: strconv.Itoa(c.ReservedWorkers), New: strconv.Itoa(d.ReservedWorkers),
					Risk: RiskNone,
				})
			}
		}
	}

	curTbl := make(map[string]TableRow, len(current.Tables))
	for _, t := range current.Tables {
		curTbl[t.Table] = t
	}
	for _, k := range unionKeys(curTbl, desTables) {
		c, inCur := curTbl[k]
		d, inDes := desTables[k]
		switch {
		case !inCur:
			out = append(out, Change{Kind: Add, Object: "table", Key: k, New: tableDisplay(d), Risk: RiskNone})
		case !inDes:
			out = append(out, Change{
				Kind: Remove, Object: "table", Key: k, Old: tableDisplay(c),
				Risk: RiskConfirm, Reason: reasonTableRemove,
			})
		default:
			if c.Capture != d.Capture {
				out = append(out, Change{
					Kind: Modify, Object: "table", Key: k, Field: "capture",
					Old: c.Capture, New: d.Capture,
					Risk: RiskConfirm, Reason: reasonTableCapture,
				})
			}
			if c.OwnerKey != d.OwnerKey {
				out = append(out, Change{
					Kind: Modify, Object: "table", Key: k, Field: "owner_key",
					Old: c.OwnerKey, New: d.OwnerKey,
					Risk: RiskConfirm, Reason: reasonTableOwnerKey,
				})
			}
			if c.Channel != d.Channel {
				out = append(out, Change{
					Kind: Modify, Object: "table", Key: k, Field: "channel",
					Old: c.Channel, New: d.Channel,
					Risk: RiskBlocked, Reason: reasonTableChannel,
				})
			}
		}
	}

	curRt := make(map[string]RouteRow, len(current.Routes))
	for _, r := range current.Routes {
		curRt[routeKey(r)] = r
	}
	desRt := make(map[string]RouteRow, len(desired.Routes))
	for _, r := range desired.Routes {
		desRt[routeKey(r)] = r
	}
	for _, k := range unionKeys(curRt, desRt) {
		c, inCur := curRt[k]
		d, inDes := desRt[k]
		switch {
		case !inCur:
			risk, reason := routeAddRisk(d)
			out = append(out, Change{Kind: Add, Object: "route", Key: k, New: routeDisplay(d), Risk: risk, Reason: reason})
		case !inDes:
			out = append(out, Change{
				Kind: Remove, Object: "route", Key: k, Old: routeDisplay(c),
				Risk: RiskConfirm, Reason: reasonRouteRemove,
			})
		default:
			if c.Enabled != d.Enabled {
				risk, reason := RiskNone, ""
				if !d.Enabled {
					risk, reason = RiskConfirm, reasonRouteRemove
				} else if d.ToGroup == "store" {
					risk, reason = RiskConfirm, reasonRouteAddStore
				}
				out = append(out, Change{
					Kind: Modify, Object: "route", Key: k, Field: "enabled",
					Old: strconv.FormatBool(c.Enabled), New: strconv.FormatBool(d.Enabled),
					Risk: risk, Reason: reason,
				})
			}
			if c.Filter != d.Filter {
				out = append(out, Change{
					Kind: Modify, Object: "route", Key: k, Field: "filter",
					Old: c.Filter, New: d.Filter,
					Risk: RiskConfirm, Reason: reasonRouteFilter,
				})
			}
			if c.LWW != d.LWW {
				out = append(out, Change{
					Kind: Modify, Object: "route", Key: k, Field: "lww",
					Old: strconv.FormatBool(c.LWW), New: strconv.FormatBool(d.LWW),
					Risk: RiskConfirm, Reason: reasonRouteLWW,
				})
			}
		}
	}

	objectRank := func(o string) int {
		switch o {
		case "channel":
			return 0
		case "table":
			return 1
		case "route":
			return 2
		}
		return 3
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if objectRank(a.Object) != objectRank(b.Object) {
			return objectRank(a.Object) < objectRank(b.Object)
		}
		if a.Key != b.Key {
			return a.Key < b.Key
		}
		return a.Field < b.Field
	})
	return out
}

func routeAddRisk(r RouteRow) (Risk, string) {
	if r.ToGroup == "store" {
		return RiskConfirm, reasonRouteAddStore
	}
	return RiskNone, ""
}

func routeKey(r RouteRow) string {
	return fmt.Sprintf("%s:%s->%s", r.Table, r.FromGroup, r.ToGroup)
}

func channelDisplay(c ChannelRow) string {
	return fmt.Sprintf("priority=%d max_rows=%d max_bytes=%d reserved_workers=%d enabled=%t",
		c.Priority, c.MaxRows, c.MaxBytes, c.ReservedWorkers, c.Enabled)
}

func tableDisplay(t TableRow) string {
	s := fmt.Sprintf("channel=%s capture=%s", t.Channel, t.Capture)
	if t.OwnerKey != "" {
		s += " owner_key=" + t.OwnerKey
	}
	return s
}

func routeDisplay(r RouteRow) string {
	return fmt.Sprintf("filter=%q lww=%t enabled=%t", r.Filter, r.LWW, r.Enabled)
}

func unionKeys[V any](a, b map[string]V) []string {
	keys := make(map[string]struct{}, len(a)+len(b))
	for k := range a {
		keys[k] = struct{}{}
	}
	for k := range b {
		keys[k] = struct{}{}
	}
	out := make([]string, 0, len(keys))
	for k := range keys {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
