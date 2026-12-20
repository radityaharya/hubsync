package insight

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	clientmodel "github.com/prometheus/client_model/go"

	"hubsync/internal/console/dto"
	"hubsync/internal/console/store"
)

// Performance composes the Performance view from what the hub actually
// measures. Sources the hub does not measure stay nil or empty.
func (i *Insight) Performance(ctx context.Context, r dto.Range) (dto.Performance, error) {
	dur, err := rangeDuration(r)
	if err != nil {
		return dto.Performance{}, fmt.Errorf("insight: performance: %w", err)
	}
	now := i.now()
	start := now.Add(-dur)
	fams := i.gather()

	var rows []dto.SpokeRow
	if i.fleet != nil {
		if _, fleetRows, err := i.fleet.Fleet(ctx); err != nil {
			i.log.Warn("console: insight performance fleet sample failed", "error", err)
		} else {
			rows = fleetRows
		}
	}
	tels := i.freshTelemetry(ctx, now)

	perf := dto.Performance{
		GeneratedAt:    now,
		Range:          r,
		Latency:        buildLatency(fams),
		ChangesByHour:  i.changesByHourHeat(ctx, now, dur),
		ChangesByTable: i.changesByTableBuckets(ctx, start, now),
		Conflicts:      i.conflictsHeat(ctx, start, now),
		ApplyTimes:     buildApplyTimes(fams),
		DB:             i.dbPressure(ctx),
		Capture:        buildCaptureCost(rows, tels),
		Network:        buildNetworkRows(rows, tels),
		Capacity:       i.capacity(ctx, now, rows, tels),
	}
	return perf, nil
}

func (i *Insight) freshTelemetry(ctx context.Context, now time.Time) map[string]store.Telemetry {
	if i.pool == nil {
		return nil
	}
	all, err := store.ReadFleetTelemetry(ctx, i.pool)
	if err != nil {
		i.queryWarn("telemetry", err)
		return nil
	}
	staleAfter := 3 * i.disconnectedAfter
	out := make(map[string]store.Telemetry, len(all))
	for id, t := range all {
		if !t.Fresh(now, staleAfter) {
			continue
		}
		out[id] = t
	}
	return out
}

func telemetrySpokeIDs(rows []dto.SpokeRow, tels map[string]store.Telemetry) []string {
	if len(rows) > 0 {
		ids := make([]string, 0, len(rows))
		for _, r := range rows {
			ids = append(ids, r.ID)
		}
		return ids
	}
	ids := make([]string, 0, len(tels))
	for id := range tels {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func buildCaptureCost(rows []dto.SpokeRow, tels map[string]store.Telemetry) dto.CaptureCost {
	cc := dto.CaptureCost{Tables: []dto.TableCost{}}
	var sum float64
	var n int
	for _, id := range telemetrySpokeIDs(rows, tels) {
		t, ok := tels[id]
		if !ok || t.CaptureMeanMs == nil {
			continue
		}
		sum += *t.CaptureMeanMs
		n++
	}
	if n > 0 {
		mean := sum / float64(n)
		cc.MeanMs = &mean
	}
	return cc
}

func buildNetworkRows(rows []dto.SpokeRow, tels map[string]store.Telemetry) []dto.NetworkRow {
	out := []dto.NetworkRow{}
	for _, id := range telemetrySpokeIDs(rows, tels) {
		t, ok := tels[id]
		if !ok {
			continue
		}
		row := dto.NetworkRow{Spoke: id}
		has := false
		if t.SentTodayRows != nil {
			row.SentTodayRows = *t.SentTodayRows
			has = true
		}
		if t.RTTMs != nil {
			v := *t.RTTMs
			row.RTTMs = &v
			has = true
		}
		if t.Timeouts != nil {
			v := *t.Timeouts
			row.Timeouts = &v
			has = true
		}
		if rate := t.RetryRate(); rate != nil {
			row.RetryRate = rate
			has = true
		}
		// Compression is a ratio while agents report only the algorithm name.
		if !has {
			continue
		}
		out = append(out, row)
	}
	sort.Slice(out, func(a, b int) bool {
		if out[a].SentTodayRows != out[b].SentTodayRows {
			return out[a].SentTodayRows > out[b].SentTodayRows
		}
		return out[a].Spoke < out[b].Spoke
	})
	return out
}

func buildDiskCapacity(rows []dto.SpokeRow, tels map[string]store.Telemetry) *dto.CapacityItem {
	var total, free int64
	var count int
	for _, id := range telemetrySpokeIDs(rows, tels) {
		t, ok := tels[id]
		if !ok || t.DiskTotalBytes == nil || t.DiskFreeBytes == nil || *t.DiskTotalBytes <= 0 {
			continue
		}
		tot := *t.DiskTotalBytes
		fr := *t.DiskFreeBytes
		if fr < 0 {
			fr = 0
		}
		if fr > tot {
			fr = tot
		}
		total += tot
		free += fr
		count++
	}
	if count == 0 || total <= 0 {
		return nil
	}
	used := total - free
	ratio := float64(used) / float64(total)
	if ratio < 0 {
		ratio = 0
	}
	if ratio > 1 {
		ratio = 1
	}
	level := "ok"
	if ratio >= 0.9 {
		level = "warn"
	}
	return &dto.CapacityItem{
		Key:   "disk",
		Label: "Spoke disk",
		Value: fmt.Sprintf("%s used of %s", formatBytes(used), formatBytes(total)),
		Ratio: ratio,
		Note:  pluralSpokes(count) + " reporting",
		Level: level,
	}
}

func formatBytes(n int64) string {
	if n < 0 {
		n = 0
	}
	units := []string{"B", "KiB", "MiB", "GiB", "TiB", "PiB"}
	v := float64(n)
	i := 0
	for v >= 1024 && i < len(units)-1 {
		v /= 1024
		i++
	}
	if i == 0 {
		return fmt.Sprintf("%d B", n)
	}
	return fmt.Sprintf("%.1f %s", v, units[i])
}

func (i *Insight) dbPressure(ctx context.Context) dto.DBPressure {
	dp := dto.DBPressure{Statements: []dto.StatementStat{}}
	if i.pool == nil {
		dp.Source = "database unavailable"
		dp.StatementsNote = "database unavailable"
		return dp
	}
	hasPgss, err := i.hasPgStatStatements(ctx)
	if err != nil {
		i.queryWarn("pg_extension", err)
		dp.Source = "pg_stat_database, pg_stat_activity"
		dp.StatementsNote = "could not check for pg_stat_statements"
	} else if hasPgss {
		dp.Source = "pg_stat_database, pg_stat_activity, pg_stat_statements"
		var ok bool
		dp.Statements, ok = i.slowStatements(ctx)
		switch {
		case !ok:
			// The usual cause: CREATE EXTENSION ran but the library is not in
			// shared_preload_libraries, so reading the view raises an error.
			dp.StatementsNote = "pg_stat_statements installed but not readable; check shared_preload_libraries"
		case len(dp.Statements) == 0:
			dp.StatementsNote = "no statements recorded yet"
		}
	} else {
		dp.Source = "pg_stat_database, pg_stat_activity; pg_stat_statements not installed"
		dp.StatementsNote = "pg_stat_statements not installed"
	}
	if hit, read, ok := i.dbStats(ctx); ok {
		var ratio float64
		if hit+read > 0 {
			ratio = float64(hit) / float64(hit+read)
		}
		dp.CacheHit = &ratio
	}
	if act, ok := i.dbActivityStats(ctx); ok {
		// pg_stat_activity exposes sessions currently waiting on a lock; the
		// DTO's field is filled with that measured count.
		waiters := float64(act.lockWaiters)
		dp.LockWaitsPerMin = &waiters
	}
	// CommitQueueP99 has no hub histogram and stays nil.
	return dp
}

func (i *Insight) changesByHourHeat(ctx context.Context, now time.Time, dur time.Duration) dto.Heat {
	hours := int(dur / time.Hour)
	if hours < 1 {
		hours = 1
	}
	endHour := now.Truncate(time.Hour).UTC()
	startHour := endHour.Add(-time.Duration(hours-1) * time.Hour)
	columns := make([]string, hours)
	colIndex := make(map[int64]int, hours)
	for h := 0; h < hours; h++ {
		t := startHour.Add(time.Duration(h) * time.Hour)
		columns[h] = t.Format(time.RFC3339)
		colIndex[t.Unix()] = h
	}
	aggs := i.changesByHour(ctx, startHour, endHour.Add(time.Hour))
	byChannel := map[string][]int64{}
	for _, a := range aggs {
		idx, ok := colIndex[a.bucket.UTC().Unix()]
		if !ok {
			continue
		}
		vals := byChannel[a.channel]
		if vals == nil {
			vals = make([]int64, hours)
			byChannel[a.channel] = vals
		}
		vals[idx] += a.rows
	}
	names := make([]string, 0, len(byChannel))
	for name := range byChannel {
		names = append(names, name)
	}
	sort.Strings(names)
	heat := dto.Heat{Columns: columns, Rows: make([]dto.HeatRow, 0, len(names))}
	var maxVal int64
	var maxChannel, maxColumn string
	for _, name := range names {
		vals := byChannel[name]
		var total int64
		for idx, v := range vals {
			total += v
			if v > maxVal {
				maxVal = v
				maxChannel = name
				maxColumn = columns[idx]
			}
		}
		heat.Rows = append(heat.Rows, dto.HeatRow{Name: name, Values: vals, Total: total})
		heat.Total += total
	}
	if heat.Total == 0 {
		heat.Insight = "No changes were recorded in the selected range."
	} else {
		heat.Insight = fmt.Sprintf("%d changes across %d channels; the busiest hour was %s in %s with %d.",
			heat.Total, len(heat.Rows), maxColumn, maxChannel, maxVal)
	}
	return heat
}

func (i *Insight) changesByTableBuckets(ctx context.Context, start, end time.Time) []dto.Bucket {
	aggs := i.changesByTable(ctx, start, end)
	out := make([]dto.Bucket, 0, len(aggs))
	for _, a := range aggs {
		out = append(out, dto.Bucket{Label: a.table, Count: int(a.rows)})
	}
	return out
}

func (i *Insight) conflictsHeat(ctx context.Context, start, end time.Time) dto.Heat {
	aggs := i.conflictCounts(ctx, start, end)
	zones := i.nodeZones(ctx)
	zoneSet := map[string]bool{}
	byTable := map[string]map[string]int64{}
	for _, a := range aggs {
		zone := zones[a.origin]
		if zone == "" {
			zone = "default"
		}
		zoneSet[zone] = true
		m := byTable[a.table]
		if m == nil {
			m = map[string]int64{}
			byTable[a.table] = m
		}
		m[zone] += a.count
	}
	columns := make([]string, 0, len(zoneSet))
	for z := range zoneSet {
		columns = append(columns, z)
	}
	sort.Strings(columns)
	tables := make([]string, 0, len(byTable))
	for table := range byTable {
		tables = append(tables, table)
	}
	sort.Strings(tables)
	heat := dto.Heat{Columns: columns, Rows: make([]dto.HeatRow, 0, len(tables))}
	for _, table := range tables {
		vals := make([]int64, len(columns))
		var total int64
		for idx, zone := range columns {
			v := byTable[table][zone]
			vals[idx] = v
			total += v
		}
		heat.Rows = append(heat.Rows, dto.HeatRow{Name: table, Values: vals, Total: total})
		heat.Total += total
	}
	if heat.Total == 0 {
		heat.Insight = "No conflicts were logged in the selected range."
		return heat
	}
	var bestTable, bestZone string
	var bestCount, bestTotal int64
	var bestShare float64
	for _, row := range heat.Rows {
		if row.Total == 0 {
			continue
		}
		var zone string
		var count int64 = -1
		for idx, z := range columns {
			if row.Values[idx] > count {
				count = row.Values[idx]
				zone = z
			}
		}
		share := float64(count) / float64(row.Total)
		if share > bestShare {
			bestShare = share
			bestTable = row.Name
			bestZone = zone
			bestCount = count
			bestTotal = row.Total
		}
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "%d conflicts across %d tables; %s from zone %s caused %d of %d (%.0f%%)",
		heat.Total, len(heat.Rows), bestTable, bestZone, bestCount, bestTotal, bestShare*100)
	if bestShare > 0.30 {
		sb.WriteString("; give one zone ownership or split records by spoke")
	}
	sb.WriteString(".")
	heat.Insight = sb.String()
	return heat
}

func (i *Insight) buildRates(ctx context.Context, fams map[string]*clientmodel.MetricFamily, now time.Time, dur time.Duration) dto.Rates {
	r := dto.Rates{
		In:  []dto.Point{},
		Out: []dto.Point{},
	}
	r.DuplicateBatches = int64(math.Round(
		sumCounter(fams, "hubsync_push_batches_total", map[string]string{"result": "duplicate"}) +
			sumCounter(fams, "hubsync_pull_batches_total", map[string]string{"result": "duplicate"})))
	r.ConflictsResolved = int64(math.Round(sumCounter(fams, "hubsync_conflicts_total", nil)))

	step := rateStep(dur)
	stepSec := int64(step.Seconds())
	start := now.Add(-dur)
	inRows, outRows, inOK, outOK := i.rateSums(ctx, start, now, stepSec)
	if inOK {
		var total int64
		for _, n := range inRows {
			total += n
		}
		r.InPerSecond = float64(total) / dur.Seconds()
		r.In = denseRateSeries(start, now, stepSec, inRows)
		for _, p := range r.In {
			if p.V > r.PeakIn {
				r.PeakIn = p.V
			}
		}
	}
	if outOK {
		var total int64
		for _, n := range outRows {
			total += n
		}
		r.OutPerSecond = float64(total) / dur.Seconds()
		r.Out = denseRateSeries(start, now, stepSec, outRows)
		for _, p := range r.Out {
			if p.V > r.PeakOut {
				r.PeakOut = p.V
			}
		}
	}
	return r
}

func rateStep(dur time.Duration) time.Duration {
	switch {
	case dur <= 6*time.Hour:
		return time.Minute
	case dur <= 24*time.Hour:
		return 5 * time.Minute
	default:
		return time.Hour
	}
}

func denseRateSeries(start, end time.Time, stepSec int64, rows map[int64]int64) []dto.Point {
	if stepSec <= 0 {
		return []dto.Point{}
	}
	first := (start.Unix() / stepSec) * stepSec
	last := (end.Unix() / stepSec) * stepSec
	out := make([]dto.Point, 0, int((last-first)/stepSec)+1)
	for b := first; b <= last; b += stepSec {
		out = append(out, dto.Point{T: b, V: float64(rows[b]) / float64(stepSec)})
	}
	return out
}

func (i *Insight) hubHealth(ctx context.Context, fams map[string]*clientmodel.MetricFamily) dto.HubHealth {
	h := dto.HubHealth{
		ApplyWorkersBusy:  int(math.Round(sumGauge(fams, "hubsync_apply_workers_in_use", nil))),
		ApplyWorkersTotal: i.cfg.ApplyWorkers,
		Primary:           i.dbPrimary(),
	}
	if act, ok := i.dbActivityStats(ctx); ok {
		h.DBConnections = act.connections
		h.DBMaxConnections = act.maxConnections
	}
	if bytes, days, ok := i.hubStorage(ctx); ok {
		h.OutboxBytes = bytes
		h.OutboxDaysKept = days
	}
	return h
}

func (i *Insight) dbPrimary() string {
	if i.pool == nil {
		return ""
	}
	cfg := i.pool.Config()
	if cfg == nil || cfg.ConnConfig == nil {
		return "primary"
	}
	if cfg.ConnConfig.Host == "" {
		return "primary"
	}
	return cfg.ConnConfig.Host
}

func (i *Insight) capacity(ctx context.Context, now time.Time, rows []dto.SpokeRow, tels map[string]store.Telemetry) []dto.CapacityItem {
	items := []dto.CapacityItem{}
	maxAge := i.cfg.MaxOutboxAge
	if maxAge <= 0 {
		return items
	}
	item := dto.CapacityItem{
		Key:   "retention",
		Label: "Outbox retention",
		Value: fmt.Sprintf("0s offline of %s max", formatDurationShort(maxAge)),
		Ratio: 0,
		Note:  "no offline spokes",
		Level: "ok",
	}
	var oldestID string
	var oldestAge time.Duration
	for _, row := range rows {
		if row.LastSeen == nil {
			continue
		}
		age := now.Sub(*row.LastSeen)
		offline := row.State == dto.StateDisconnected || age > 60*time.Second
		if !offline {
			continue
		}
		if age > oldestAge {
			oldestAge = age
			oldestID = row.ID
		}
	}
	if oldestID != "" {
		ratio := oldestAge.Seconds() / maxAge.Seconds()
		level := "ok"
		if ratio >= 1 {
			level = "warn"
		}
		if ratio > 1 {
			ratio = 1
		}
		if ratio < 0 {
			ratio = 0
		}
		item.Ratio = ratio
		item.Level = level
		item.Value = fmt.Sprintf("%s offline of %s max", formatDurationShort(oldestAge), formatDurationShort(maxAge))
		item.Note = "oldest offline spoke " + oldestID
	}
	items = append(items, item)
	if disk := buildDiskCapacity(rows, tels); disk != nil {
		items = append(items, *disk)
	}
	return items
}

func formatDurationShort(d time.Duration) string {
	if d < 0 {
		d = -d
	}
	switch {
	case d >= 24*time.Hour && d%(24*time.Hour) == 0:
		return fmt.Sprintf("%dd", int(d/(24*time.Hour)))
	case d >= time.Hour && d%time.Hour == 0:
		return fmt.Sprintf("%dh", int(d/time.Hour))
	case d >= time.Minute && d%time.Minute == 0:
		return fmt.Sprintf("%dm", int(d/time.Minute))
	case d%time.Second == 0:
		return fmt.Sprintf("%ds", int(d/time.Second))
	default:
		return fmt.Sprintf("%.1fs", d.Seconds())
	}
}

func medianOfSorted(sorted []float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

func p99OfSorted(sorted []float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	idx := int(math.Ceil(0.99*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return sorted[idx]
}
