package insight

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"hubsync/internal/console/dto"
)

type stateCounts struct {
	failing      int
	blocked      int
	schemaBehind int
	behind       int
	disconnected int
	inSync       int
}

// behindState reports whether state is grouped under "behind" in the console:
// the Spokes page counts and filters paced spokes with behind spokes.
func behindState(state string) bool {
	return state == dto.StateBehind || state == dto.StatePaced
}

func countStates(rows []dto.SpokeRow) stateCounts {
	var c stateCounts
	for _, r := range rows {
		switch {
		case behindState(r.State):
			c.behind++
		case r.State == dto.StateFailing:
			c.failing++
		case r.State == dto.StateBlocked:
			c.blocked++
		case r.State == dto.StateSchemaBehind:
			c.schemaBehind++
		case r.State == dto.StateDisconnected:
			c.disconnected++
		case r.State == dto.StateInSync:
			c.inSync++
		}
	}
	return c
}

func buildBanner(c stateCounts, total int, lagTarget time.Duration) dto.Banner {
	cantApply := c.failing + c.blocked
	needYou := cantApply + c.schemaBehind
	b := dto.Banner{
		Failing:      c.failing,
		Behind:       c.behind,
		Disconnected: c.disconnected,
		InSync:       c.inSync,
	}
	switch {
	case needYou > 0:
		b.Level = "error"
		verb := "need"
		if needYou == 1 {
			verb = "needs"
		}
		are := "are"
		if c.schemaBehind == 1 {
			are = "is"
		}
		var parts []string
		if cantApply > 0 {
			parts = append(parts, fmt.Sprintf("%d can't apply changes", cantApply))
		}
		if c.schemaBehind > 0 {
			parts = append(parts, fmt.Sprintf("%d %s missing a schema migration", c.schemaBehind, are))
		}
		b.Title = fmt.Sprintf("%s %s you: %s.", pluralSpokes(needYou), verb, strings.Join(parts, ", "))
	case total == 0:
		b.Level = "ok"
		b.Title = "No spokes registered"
	default:
		b.Level = "ok"
		if c.behind > 0 || c.disconnected > 0 {
			b.Level = "warn"
		}
		b.Title = "No spokes need you"
	}
	behindVerb := "are"
	if c.behind == 1 {
		behindVerb = "is"
	}
	inSyncVerb := "are"
	if c.inSync == 1 {
		inSyncVerb = "is"
	}
	b.Detail = fmt.Sprintf("%d %s behind the %s target; the other %d %s in sync.",
		c.behind, behindVerb, formatDurationShort(lagTarget), c.inSync, inSyncVerb)
	return b
}

func offlineDetail(n int) string {
	if n == 1 {
		return "1 spoke has not contacted the hub in over 60s."
	}
	return fmt.Sprintf("%d spokes have not contacted the hub in over 60s.", n)
}

func blockedDetail(n int) string {
	if n == 1 {
		return "1 spoke is blocked from syncing."
	}
	return fmt.Sprintf("%d spokes are blocked from syncing.", n)
}

func pluralSpokes(n int) string {
	if n == 1 {
		return "1 spoke"
	}
	return fmt.Sprintf("%d spokes", n)
}

func topologyCounts(rows []dto.SpokeRow) []dto.Bucket {
	labels := []string{"under 5s", "5-30s", "30s-5m", "failing", "disconnected"}
	counts := make([]int, len(labels))
	for _, r := range rows {
		switch {
		case r.State == dto.StateFailing || r.State == dto.StateBlocked:
			counts[3]++
		case r.State == dto.StateDisconnected:
			counts[4]++
		case r.LagSeconds < 5:
			counts[0]++
		case r.LagSeconds < 30:
			counts[1]++
		default:
			counts[2]++
		}
	}
	out := make([]dto.Bucket, len(labels))
	for i, label := range labels {
		out[i] = dto.Bucket{Label: label, Count: counts[i]}
	}
	return out
}

// Overview composes the Overview view from the fleet snapshot, Postgres and
// the in-memory history.
func (i *Insight) Overview(ctx context.Context, r dto.Range) (dto.Overview, error) {
	dur, err := rangeDuration(r)
	if err != nil {
		return dto.Overview{}, fmt.Errorf("insight: overview: %w", err)
	}
	if i.fleet == nil {
		return dto.Overview{}, errors.New("insight: overview: no fleet source")
	}
	snap, rows, err := i.fleet.Fleet(ctx)
	if err != nil {
		return dto.Overview{}, fmt.Errorf("insight: overview: fleet: %w", err)
	}
	now := i.now()
	fams := i.gather()

	enriched := make([]dto.SpokeRow, len(rows))
	copy(enriched, rows)
	for idx := range enriched {
		row := &enriched[idx]
		if row.LastSeen != nil && row.LastSeenSeconds == nil {
			sec := now.Sub(*row.LastSeen).Seconds()
			if sec < 0 {
				sec = 0
			}
			row.LastSeenSeconds = &sec
		}
		total, _, _ := i.history.SpokeLag(row.ID, dto.Range6h)
		if len(total) > 0 {
			row.LagSeries = total
		} else if row.LagSeries == nil {
			row.LagSeries = []dto.Point{}
		}
	}

	counts := countStates(rows)
	banner := buildBanner(counts, len(rows), i.lagTarget)

	failingSeries, behindSeries := i.history.Counts(r)
	medianSeries, p99Series := i.history.Lag(r)
	var sincePtr *time.Time
	if since := i.history.Since(); !since.IsZero() {
		s := since
		sincePtr = &s
	}
	lag := dto.LagChart{
		HistorySince: sincePtr,
		Median:       medianSeries,
		P99:          p99Series,
		Annotations:  i.history.Annotations(r),
	}
	if lag.Median == nil {
		lag.Median = []dto.Point{}
	}
	if lag.P99 == nil {
		lag.P99 = []dto.Point{}
	}
	if lag.Annotations == nil {
		lag.Annotations = []dto.Annotation{}
	}

	// Current lag distribution from the snapshot rows.
	lags := make([]float64, 0, len(rows))
	for _, row := range rows {
		lags = append(lags, row.LagSeconds)
	}
	sort.Float64s(lags)
	var medianPtr, p99Ptr *float64
	if len(lags) > 0 {
		med := medianOfSorted(lags)
		p99 := p99OfSorted(lags)
		medianPtr = &med
		p99Ptr = &p99
	}

	var worstRow *dto.SpokeRow
	for idx := range enriched {
		// Only behind spokes: the tile counts them, so "worst" must come from them.
		if !behindState(enriched[idx].State) {
			continue
		}
		if worstRow == nil || enriched[idx].LagSeconds > worstRow.LagSeconds {
			worstRow = &enriched[idx]
		}
	}
	var worstSpoke string
	var worstSeconds float64
	if worstRow != nil {
		worstSpoke = worstRow.ID
		worstSeconds = worstRow.LagSeconds
	}
	var waiting, waitingToHub int64
	allHaveHubWaiting := len(rows) > 0
	for _, row := range rows {
		waiting += row.WaitingToSpoke
		if row.WaitingToHub != nil {
			waiting += *row.WaitingToHub
			waitingToHub += *row.WaitingToHub
		} else {
			allHaveHubWaiting = false
		}
	}
	var shareToHub *float64
	if allHaveHubWaiting && waiting > 0 {
		share := float64(waitingToHub) / float64(waiting)
		shareToHub = &share
	}

	tiles := dto.Tiles{
		Failing:           counts.failing,
		FailingSince:      i.failingSince(ctx),
		FailingSeries:     failingSeries,
		Behind:            counts.behind,
		BehindSeries:      behindSeries,
		WorstBehindSpoke:  worstSpoke,
		WorstBehindSecond: worstSeconds,
		LagTargetSeconds:  i.lagTarget.Seconds(),
		OldestUnsynced:    i.oldestUnsynced(ctx, now),
		LagMedianSeconds:  medianPtr,
		LagP99Seconds:     p99Ptr,
		ChangesWaiting:    waiting,
		ShareToHub:        shareToHub,
	}

	topology := make([]dto.TopoSpoke, 0, len(enriched))
	for _, row := range enriched {
		topology = append(topology, dto.TopoSpoke{
			ID:         row.ID,
			Zone:       row.Zone,
			LagSeconds: row.LagSeconds,
			State:      row.State,
		})
	}
	sort.Slice(topology, func(a, b int) bool { return topology[a].ID < topology[b].ID })

	// Five furthest behind rows, highest lag first, id breaks ties.
	sortedRows := make([]dto.SpokeRow, len(enriched))
	copy(sortedRows, enriched)
	sort.Slice(sortedRows, func(a, b int) bool {
		if sortedRows[a].LagSeconds != sortedRows[b].LagSeconds {
			return sortedRows[a].LagSeconds > sortedRows[b].LagSeconds
		}
		return sortedRows[a].ID < sortedRows[b].ID
	})
	if len(sortedRows) > 5 {
		sortedRows = sortedRows[:5]
	}

	failing, failedBatchesTruncated := i.failingItems(ctx, snap, rows, now)
	ov := dto.Overview{
		GeneratedAt:            now,
		Range:                  r,
		Banner:                 banner,
		Tiles:                  tiles,
		Lag:                    lag,
		Failing:                failing,
		FailedBatchesTruncated: failedBatchesTruncated,
		Topology:               topology,
		TopologyCounts:         topologyCounts(rows),
		Rates:                  i.buildRates(ctx, fams, now, dur),
		FurthestBehind:         sortedRows,
		Hub:                    i.hubHealth(ctx, fams),
	}
	return ov, nil
}

type failGroup struct {
	channel   string
	lastError string
	since     time.Time
	peers     map[string]bool
	batches   []string
}

func (i *Insight) failingItems(ctx context.Context, snap dto.FleetSnapshot, rows []dto.SpokeRow, now time.Time) ([]dto.FailingItem, bool) {
	items := []dto.FailingItem{}
	since := snap.At
	if since.IsZero() {
		since = now
	}
	groups := map[string]*failGroup{}
	covered := map[string]bool{}
	batches, truncated := i.failedBatches(ctx)
	for _, b := range batches {
		key := b.channel + "\x00" + b.lastError
		g := groups[key]
		if g == nil {
			g = &failGroup{channel: b.channel, lastError: b.lastError, since: b.createdAt, peers: map[string]bool{}}
			groups[key] = g
		}
		if b.createdAt.Before(g.since) {
			g.since = b.createdAt
		}
		g.peers[b.peer] = true
		g.batches = append(g.batches, b.batchID)
		covered[b.peer] = true
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		g := groups[key]
		spokes := make([]string, 0, len(g.peers))
		for peer := range g.peers {
			spokes = append(spokes, peer)
		}
		sort.Strings(spokes)
		detail := sanitizeErrorText(g.lastError)
		if detail == "" {
			detail = "No error text recorded."
		}
		title := "Apply failed"
		if g.channel != "" {
			title = "Apply failed in " + g.channel
		}
		item := dto.FailingItem{
			Kind:    "apply_failed",
			Title:   title,
			Detail:  detail,
			Since:   g.since,
			Spokes:  spokes,
			Actions: []string{"retry", "skip", "open"},
		}
		if len(g.batches) == 1 {
			item.BatchID = g.batches[0]
		}
		items = append(items, item)
	}

	// Failing rows with no failed batch row still need to appear, unless the
	// failed-batch cap was hit: then an uncovered spoke may own an older batch
	// that was not loaded and must not be reported as missing a record.
	if !truncated {
		var uncovered []string
		for _, row := range rows {
			if row.State == dto.StateFailing && !covered[row.ID] {
				uncovered = append(uncovered, row.ID)
			}
		}
		sort.Strings(uncovered)
		if len(uncovered) > 0 {
			items = append(items, dto.FailingItem{
				Kind:    "apply_failed",
				Title:   "Apply failed",
				Detail:  fmt.Sprintf("%d spokes report an apply failure without a failed batch record.", len(uncovered)),
				Since:   since,
				Spokes:  uncovered,
				Actions: []string{"retry", "skip", "open"},
			})
		}
	}

	var schemaBehind []string
	for _, row := range rows {
		if row.State == dto.StateSchemaBehind {
			schemaBehind = append(schemaBehind, row.ID)
		}
	}
	sort.Strings(schemaBehind)
	if len(schemaBehind) > 0 {
		items = append(items, dto.FailingItem{
			Kind:    "schema_behind",
			Title:   "Missing schema migration",
			Detail:  fmt.Sprintf("%d spokes report an older schema_version than the hub.", len(schemaBehind)),
			Since:   since,
			Spokes:  schemaBehind,
			Actions: []string{"copy_migration", "show", "open"},
		})
	}

	var blocked []string
	for _, row := range rows {
		if row.State == dto.StateBlocked {
			blocked = append(blocked, row.ID)
		}
	}
	sort.Strings(blocked)
	if len(blocked) > 0 {
		items = append(items, dto.FailingItem{
			Kind:    "blocked",
			Title:   "Blocked",
			Detail:  blockedDetail(len(blocked)),
			Since:   since,
			Spokes:  blocked,
			Actions: []string{"open"},
		})
	}

	var offline []string
	var offlineSince time.Time
	for _, row := range rows {
		if row.State != dto.StateDisconnected {
			continue
		}
		offline = append(offline, row.ID)
		if row.LastSeen != nil && (offlineSince.IsZero() || row.LastSeen.Before(offlineSince)) {
			offlineSince = *row.LastSeen
		}
	}
	sort.Strings(offline)
	if len(offline) > 0 {
		if offlineSince.IsZero() {
			offlineSince = since
		}
		items = append(items, dto.FailingItem{
			Kind:    "offline",
			Title:   "Offline",
			Detail:  offlineDetail(len(offline)),
			Since:   offlineSince,
			Spokes:  offline,
			Actions: []string{"open"},
		})
	}
	return items, truncated
}

func sanitizeErrorText(s string) string {
	cleaned := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, s)
	cleaned = strings.TrimSpace(cleaned)
	const maxRunes = 500
	if utf8.RuneCountInString(cleaned) > maxRunes {
		cleaned = string([]rune(cleaned)[:maxRunes])
	}
	return cleaned
}
