package store

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"hubsync/internal/console/dto"
)

func int64Ptr(v int64) *int64       { return &v }
func float64Ptr(v float64) *float64 { return &v }

func TestD026_StoreNewDefaultsAndNilPool(t *testing.T) {
	s := New(nil, Options{})
	if s.pool != nil || s.clk == nil || s.log == nil ||
		s.lagTarget != defaultLagTarget ||
		s.disconnectedAfter != defaultDisconnectedAfter ||
		s.maxAttempts != defaultMaxAttempts {
		t.Errorf("New defaults not applied: %+v", s)
	}
	custom := New(nil, Options{
		LagTarget:         time.Second,
		DisconnectedAfter: 2 * time.Second,
		MaxAttempts:       3,
		TokenGrace:        4 * time.Second,
	})
	if custom.lagTarget != time.Second || custom.disconnectedAfter != 2*time.Second ||
		custom.maxAttempts != 3 || custom.tokenGrace != 4*time.Second {
		t.Errorf("custom options not preserved: %+v", custom)
	}

	ctx := context.Background()
	if _, _, err := s.Fleet(ctx); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("Fleet nil pool err = %v", err)
	}
	if _, err := s.FleetRows(ctx); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("FleetRows nil pool err = %v", err)
	}
	if _, err := s.Spokes(ctx, dto.SpokeQuery{}); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("Spokes nil pool err = %v", err)
	}
	if _, err := s.SpokeDetail(ctx, "store1"); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("SpokeDetail nil pool err = %v", err)
	}
	if _, err := s.Errors(ctx); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("Errors nil pool err = %v", err)
	}
	if _, err := s.Conflicts(ctx, dto.ConflictQuery{}); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("Conflicts nil pool err = %v", err)
	}
	if _, err := ReadTelemetry(ctx, nil, "store1"); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("ReadTelemetry nil pool err = %v", err)
	}
	if _, err := ReadFleetTelemetry(ctx, nil); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("ReadFleetTelemetry nil pool err = %v", err)
	}
	var nilStore *Store
	if err := nilStore.check(); err == nil {
		t.Error("nil receiver check = nil error, want error")
	}
}

func TestD026_StoreDirectionAndQueueHelpers(t *testing.T) {
	dirCases := []struct {
		toHub, fromHub bool
		want           string
	}{
		{true, true, "both"},
		{true, false, "to hub"},
		{false, true, "from hub"},
		{false, false, "both"},
	}
	for _, tc := range dirCases {
		if got := directionString(tc.toHub, tc.fromHub); got != tc.want {
			t.Errorf("directionString(%v, %v) = %q, want %q", tc.toHub, tc.fromHub, got, tc.want)
		}
	}

	errText := "apply failed"
	blank := "   "
	batchCases := []struct {
		name string
		b    *batchInfo
		want bool
	}{
		{name: "nil", b: nil, want: false},
		{name: "failed", b: &batchInfo{Status: "failed"}, want: true},
		{name: "retrying with error", b: &batchInfo{Status: "sent", Attempts: 1, LastError: &errText}, want: true},
		{name: "blank error", b: &batchInfo{Status: "sent", Attempts: 1, LastError: &blank}, want: false},
		{name: "no attempts", b: &batchInfo{Status: "sent", Attempts: 0, LastError: &errText}, want: false},
		{name: "ready no error", b: &batchInfo{Status: "ready"}, want: false},
	}
	for _, tc := range batchCases {
		t.Run("batchIsFailing/"+tc.name, func(t *testing.T) {
			if got := batchIsFailing(tc.b); got != tc.want {
				t.Errorf("batchIsFailing = %v, want %v", got, tc.want)
			}
		})
	}

	queueCases := []struct {
		name    string
		enabled bool
		b       *batchInfo
		backlog int64
		want    string
	}{
		{name: "disabled always idle", enabled: false, b: &batchInfo{Status: "failed"}, backlog: 5, want: "idle"},
		{name: "failed batch blocked", enabled: true, b: &batchInfo{Status: "failed"}, want: "blocked"},
		{name: "retrying batch blocked", enabled: true, b: &batchInfo{Status: "sent", Attempts: 1, LastError: &errText}, want: "blocked"},
		{name: "ready batch ok", enabled: true, b: &batchInfo{Status: "ready"}, want: "ok"},
		{name: "sent batch ok", enabled: true, b: &batchInfo{Status: "sent"}, want: "ok"},
		{name: "backlog ok", enabled: true, backlog: 3, want: "ok"},
		{name: "no work idle", enabled: true, want: "idle"},
	}
	for _, tc := range queueCases {
		t.Run("channelQueueState/"+tc.name, func(t *testing.T) {
			if got := channelQueueState(tc.enabled, tc.b, tc.backlog); got != tc.want {
				t.Errorf("channelQueueState = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestD026_StoreCopyAndTelemetryHelpers(t *testing.T) {
	var nilI *int64
	if copyInt64(nilI) != nil {
		t.Error("copyInt64(nil) != nil")
	}
	orig := int64(7)
	cp := copyInt64(&orig)
	*cp = 9
	if orig != 7 || *cp != 9 {
		t.Errorf("copyInt64 did not copy: orig=%d cp=%d", orig, *cp)
	}
	var nilF *float64
	if copyFloat64(nilF) != nil {
		t.Error("copyFloat64(nil) != nil")
	}
	origF := 1.5
	cpF := copyFloat64(&origF)
	*cpF = 2.5
	if origF != 1.5 || *cpF != 2.5 {
		t.Errorf("copyFloat64 did not copy: orig=%v cp=%v", origF, *cpF)
	}

	if telemetryLagSend(nil) != nil {
		t.Error("telemetryLagSend(nil) != nil")
	}
	if telemetryLagSend(&Telemetry{}) != nil {
		t.Error("telemetryLagSend(empty lag) != nil")
	}
	tel := &Telemetry{Lag: map[string]LagInfo{
		"a": {PendingTxns: 1, OldestAgeS: 5},
		"b": {PendingTxns: 2, OldestAgeS: 90},
		"c": {PendingTxns: 3, OldestAgeS: 30},
	}}
	send := telemetryLagSend(tel)
	if send == nil || *send != 90 {
		t.Errorf("telemetryLagSend = %v, want 90", send)
	}

	if got := agentHealthFromTelemetry(nil); !reflect.DeepEqual(got, dto.AgentHealth{}) {
		t.Errorf("agentHealthFromTelemetry(nil) = %+v, want zero", got)
	}
	full := &Telemetry{
		UptimeS:           int64Ptr(90),
		DiskFreeBytes:     int64Ptr(500),
		DiskTotalBytes:    int64Ptr(1000),
		DBBytes:           int64Ptr(4096),
		OutboxRows:        int64Ptr(12),
		OutboxOldestAgeS:  int64Ptr(172800),
		CaptureMeanMs:     float64Ptr(1.5),
		MemoryBytes:       int64Ptr(2048),
		Goroutines:        int64Ptr(42),
		OldestOpenTxnAgeS: int64Ptr(7),
		Compression:       "zstd",
	}
	hp := agentHealthFromTelemetry(full)
	if hp.UptimeSeconds == nil || *hp.UptimeSeconds != 90 ||
		hp.OutboxDaysKept == nil || *hp.OutboxDaysKept != 2 ||
		hp.OldestOpenTxnSeconds == nil || *hp.OldestOpenTxnSeconds != 7 ||
		hp.CaptureMeanMs == nil || *hp.CaptureMeanMs != 1.5 ||
		hp.Compression != "zstd" ||
		hp.DiskFreeBytes == nil || *hp.DiskFreeBytes != 500 ||
		hp.DiskTotalBytes == nil || *hp.DiskTotalBytes != 1000 ||
		hp.DBBytes == nil || *hp.DBBytes != 4096 ||
		hp.OutboxRows == nil || *hp.OutboxRows != 12 ||
		hp.MemoryBytes == nil || *hp.MemoryBytes != 2048 ||
		hp.Goroutines == nil || *hp.Goroutines != 42 {
		t.Errorf("agentHealthFromTelemetry = %+v", hp)
	}
}

func TestD026_StoreStateRankAndMatching(t *testing.T) {
	order := []string{
		dto.StateFailing,
		dto.StateSchemaBehind,
		dto.StateBlocked,
		dto.StateDisabled,
		dto.StateNeedsLoad,
		dto.StateLoading,
		dto.StateDisconnected,
		dto.StateSlowLink,
		dto.StatePaced,
		dto.StateBehind,
		dto.StateInSync,
	}
	for i := 1; i < len(order); i++ {
		if stateRank(order[i-1]) >= stateRank(order[i]) {
			t.Errorf("stateRank not monotonic between %q (%d) and %q (%d)",
				order[i-1], stateRank(order[i-1]), order[i], stateRank(order[i]))
		}
	}
	if stateRank("unknown") != stateRank(dto.StateInSync) {
		t.Errorf("stateRank(unknown) = %d, want same as in_sync %d", stateRank("unknown"), stateRank(dto.StateInSync))
	}

	rows := []dto.SpokeRow{
		{ID: "b", State: dto.StateInSync},
		{ID: "a", State: dto.StateInSync},
		{ID: "c", State: dto.StateFailing},
	}
	sortRows(rows)
	if got := []string{rows[0].ID, rows[1].ID, rows[2].ID}; !reflect.DeepEqual(got, []string{"c", "a", "b"}) {
		t.Errorf("sortRows order = %v, want [c a b]", got)
	}

	row := dto.SpokeRow{ID: "Store-East-1", Zone: "east", Tags: []string{"Pharmacy", "ssd"}, State: dto.StateFailing, AgentVersion: "1.0.0"}
	filterCases := []struct {
		filter string
		want   bool
	}{
		{"", true},
		{"all", true},
		{"failing", true},
		{"behind", false},
		{"disconnected", false},
		{"old_agent", false},
		{"bogus", false},
	}
	for _, tc := range filterCases {
		if got := matchesFilter(row, tc.filter, "1.0.0"); got != tc.want {
			t.Errorf("matchesFilter(%q) = %v, want %v", tc.filter, got, tc.want)
		}
	}
	if !matchesFilter(row, "old_agent", "2.0.0") {
		t.Error("matchesFilter(old_agent with newer latest) = false, want true")
	}

	// D-037: the paced state (agent answered 429 channel_busy) is listed under
	// the behind filter and counted with behind.
	pacedRow := dto.SpokeRow{ID: "Store-Paced-1", State: dto.StatePaced, AgentVersion: "1.0.0"}
	if !matchesFilter(pacedRow, "behind", "1.0.0") {
		t.Error("matchesFilter(behind) = false for a paced spoke, want true")
	}
	if matchesFilter(pacedRow, "failing", "1.0.0") {
		t.Error("matchesFilter(failing) = true for a paced spoke, want false")
	}

	for _, search := range []string{"store-east", "east", "pharmacy", "ssd"} {
		if !matchesSearch(row, search) {
			t.Errorf("matchesSearch(%q) = false, want true", search)
		}
	}
	for _, search := range []string{"west", "missing", "1.0.0"} {
		if matchesSearch(row, search) {
			t.Errorf("matchesSearch(%q) = true, want false", search)
		}
	}

	counts := computeCounts([]dto.SpokeRow{
		{ID: "a", State: dto.StateFailing, AgentVersion: "1.0.0"},
		{ID: "b", State: dto.StateBehind, AgentVersion: "1.0.0"},
		{ID: "c", State: dto.StateDisconnected, AgentVersion: "0.9.0"},
		{ID: "d", State: dto.StateInSync, AgentVersion: "2.0.0"},
		{ID: "e", State: dto.StatePaced, AgentVersion: "2.0.0"},
	}, "2.0.0")
	wantCounts := map[string]int{
		"all": 5, "failing": 1, "behind": 2, "disconnected": 1, "old_agent": 3,
	}
	if !reflect.DeepEqual(counts, wantCounts) {
		t.Errorf("computeCounts = %v, want %v", counts, wantCounts)
	}
}

func TestD026_StoreCompareVersionsAndRanges(t *testing.T) {
	verCases := []struct {
		a, b string
		want int
	}{
		{"1.2.3", "1.2.3", 0},
		{"1.2.3", "1.2.4", -1},
		{"1.2.4", "1.2.3", 1},
		{"1.10.0", "1.9.0", 1},
		{"2.0.0", "10.0.0", -1},
		{"alpha", "beta", -1},
		{"1.0", "1.0.1", -1},
	}
	for _, tc := range verCases {
		if got := compareVersions(tc.a, tc.b); got != tc.want {
			t.Errorf("compareVersions(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}

	rangeCases := []struct {
		r    dto.Range
		want time.Duration
		ok   bool
	}{
		{"", 0, true},
		{dto.Range1h, time.Hour, true},
		{dto.Range6h, 6 * time.Hour, true},
		{dto.Range24h, 24 * time.Hour, true},
		{dto.Range7d, 7 * 24 * time.Hour, true},
		{"2h", 0, false},
	}
	for _, tc := range rangeCases {
		got, ok := rangeDuration(tc.r)
		if got != tc.want || ok != tc.ok {
			t.Errorf("rangeDuration(%q) = (%v, %v), want (%v, %v)", tc.r, got, ok, tc.want, tc.ok)
		}
	}

	pts := []dto.Point{{T: 1, V: 1}, {T: 2, V: 2}}
	if got := lagTrend(nil); got != "flat" {
		t.Errorf("lagTrend(nil) = %q, want flat", got)
	}
	if got := lagTrend(pts[:1]); got != "flat" {
		t.Errorf("lagTrend(one) = %q, want flat", got)
	}
	if got := lagTrend([]dto.Point{{V: 2}, {V: 3}}); got != "rising" {
		t.Errorf("lagTrend(rising) = %q, want rising", got)
	}
	if got := lagTrend([]dto.Point{{V: 3}, {V: 2}}); got != "falling" {
		t.Errorf("lagTrend(falling) = %q, want falling", got)
	}
	if got := lagTrend([]dto.Point{{V: 2}, {V: 2}}); got != "flat" {
		t.Errorf("lagTrend(flat) = %q, want flat", got)
	}
}

func TestD026_StoreBuildFleet(t *testing.T) {
	schema12, schema13 := 12, 13
	rows := []dto.SpokeRow{
		{ID: "a", AgentVersion: "1.2.0", SchemaVersion: &schema12},
		{ID: "b", AgentVersion: "1.10.0", SchemaVersion: &schema13},
		{ID: "c", AgentVersion: "1.10.0", SchemaVersion: nil},
		{ID: "d", AgentVersion: "unknown", SchemaVersion: &schema13},
	}
	fleet := buildFleet(rows, 7)
	wantAgents := []dto.Bucket{
		{Label: "1.2.0", Count: 1},
		{Label: "1.10.0", Count: 2},
		{Label: "unknown", Count: 1},
	}
	if !reflect.DeepEqual(fleet.AgentVersions, wantAgents) {
		t.Errorf("AgentVersions = %+v, want %+v", fleet.AgentVersions, wantAgents)
	}
	if fleet.LatestAgent != "1.10.0" {
		t.Errorf("LatestAgent = %q, want 1.10.0", fleet.LatestAgent)
	}
	wantSchemas := []dto.Bucket{
		{Label: "12", Count: 1},
		{Label: "13", Count: 2},
		{Label: "unknown", Count: 1},
	}
	if !reflect.DeepEqual(fleet.SchemaVersions, wantSchemas) {
		t.Errorf("SchemaVersions = %+v, want %+v", fleet.SchemaVersions, wantSchemas)
	}
	if fleet.LatestSchema != 13 || fleet.Config.Version != 7 ||
		fleet.Config.Applied != nil || fleet.Config.Waiting != 0 {
		t.Errorf("fleet metadata = %+v", fleet)
	}

	unknownOnly := buildFleet([]dto.SpokeRow{{ID: "a", AgentVersion: "", SchemaVersion: nil}}, 1)
	if unknownOnly.LatestAgent != "unknown" || unknownOnly.LatestSchema != 0 {
		t.Errorf("buildFleet all unknown = %+v", unknownOnly)
	}
}

func TestD026_StoreFormattingAndComparisonHelpers(t *testing.T) {
	if got := formatRTTSeconds(3400); got != "3.4s" {
		t.Errorf("formatRTTSeconds(3400) = %q, want 3.4s", got)
	}
	if got := formatRTTSeconds(1450); got != "1.5s" {
		t.Errorf("formatRTTSeconds(1450) = %q, want 1.5s", got)
	}

	if got := sanitizeDisplay("a\x00b\nc\td", 100); got != "ab c d" {
		t.Errorf("sanitizeDisplay = %q, want %q", got, "ab c d")
	}
	if got := sanitizeDisplay("  日本語  ", 2); got != "日本" {
		t.Errorf("sanitizeDisplay truncate = %q, want 日本", got)
	}
	if got := truncateRunes("héllo", 0); got != "" {
		t.Errorf("truncateRunes n=0 = %q", got)
	}
	if got := truncateRunes("héllo", -1); got != "" {
		t.Errorf("truncateRunes n=-1 = %q", got)
	}
	if got := truncateRunes("héllo", 2); got != "hé" {
		t.Errorf("truncateRunes n=2 = %q, want hé", got)
	}

	if got := canonicalJSON([]byte(` { "b": 2, "a": 12345678901234567890 } `)); got != `{"a":12345678901234567890,"b":2}` {
		t.Errorf("canonicalJSON = %q", got)
	}
	if got := canonicalJSON([]byte(`{bad`)); got != `{bad` {
		t.Errorf("canonicalJSON invalid = %q, want trimmed input", got)
	}
	if got := parseJSONObject([]byte(" null ")); got != nil {
		t.Errorf("parseJSONObject null = %v, want nil", got)
	}
	if got := parseJSONObject([]byte(`[1,2]`)); got != nil {
		t.Errorf("parseJSONObject array = %v, want nil", got)
	}
	if got := parseJSONObject([]byte(`{"a":1}`)); len(got) != 1 {
		t.Errorf("parseJSONObject object = %v, want one key", got)
	}

	pk := convertPK([]byte(`{"id":12345678901234567890,"name":"x","ok":true}`))
	wantPK := map[string]string{"id": "12345678901234567890", "name": "x", "ok": "true"}
	if !reflect.DeepEqual(pk, wantPK) {
		t.Errorf("convertPK = %v, want %v", pk, wantPK)
	}

	cols := columnCompareIncoming([]byte(`{"id":12345678901234567890,"name":"` + strings.Repeat("x", 250) + `"}`))
	if len(cols) != 2 || cols[0].Column != "id" || cols[1].Column != "name" {
		t.Fatalf("columnCompareIncoming cols = %+v, want id then name", cols)
	}
	if cols[0].Incoming != "12345678901234567890" || cols[0].LocalKnown || cols[0].Differs {
		t.Errorf("id compare = %+v", cols[0])
	}
	if got := []rune(cols[1].Incoming); len(got) != maxCompareValueRunes {
		t.Errorf("name compare length = %d runes, want %d", len(got), maxCompareValueRunes)
	}
	if empty := columnCompareIncoming([]byte(`[1,2]`)); len(empty) != 0 || empty == nil {
		t.Errorf("columnCompareIncoming array = %#v, want non-nil empty", empty)
	}
}

func TestD026_StoreGroupFailedBatchesEdgeCases(t *testing.T) {
	if groups := groupFailedBatches(nil); len(groups) != 0 {
		t.Errorf("groupFailedBatches(nil) = %+v, want empty", groups)
	}
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	groups := groupFailedBatches([]failedBatch{
		{BatchID: "b1", Peer: "store1", Channel: "c", Table: "public.a", Error: "apply: postgres 23505 Key (id)=(1)", CreatedAt: t0},
		{BatchID: "b2", Peer: "store2", Channel: "c", Table: "public.a", Error: "apply: postgres 23505 Key (id)=(2)", CreatedAt: t0.Add(time.Minute)},
		// Same normalised error on another channel is a separate group.
		{BatchID: "b3", Peer: "store3", Channel: "a", Error: "apply: postgres 23505 Key (id)=(3)", CreatedAt: t0},
		// Blank peer/batch/table fields are ignored by the sets.
		{BatchID: "", Peer: "", Channel: "c", Table: "", Error: "apply: postgres 23505 Key (id)=(4)", CreatedAt: t0.Add(2 * time.Minute)},
	})
	if len(groups) != 2 {
		t.Fatalf("groups = %d, want 2: %+v", len(groups), groups)
	}
	// Same First timestamp: sorted by channel ascending, so "a" before "c".
	if groups[0].Channel != "a" || groups[1].Channel != "c" {
		t.Errorf("group order = [%s %s], want [a c]", groups[0].Channel, groups[1].Channel)
	}
	cGroup := groups[1]
	if cGroup.Count != 3 || len(cGroup.Spokes) != 2 || cGroup.Spokes[0] != "store1" || cGroup.Spokes[1] != "store2" {
		t.Errorf("channel c group = %+v, want count 3 with spokes store1/store2", cGroup)
	}
	if len(cGroup.Batches) != 2 || cGroup.Batches[0] != "b1" || cGroup.Batches[1] != "b2" {
		t.Errorf("channel c batches = %v, want [b1 b2]", cGroup.Batches)
	}
	if cGroup.Table != "public.a" || cGroup.Title != "duplicate key in public.a" {
		t.Errorf("channel c table/title = %q/%q", cGroup.Table, cGroup.Title)
	}
	if !cGroup.First.Equal(t0) || !cGroup.Last.Equal(t0.Add(2*time.Minute)) {
		t.Errorf("channel c first/last = %v/%v, want %v/%v", cGroup.First, cGroup.Last, t0, t0.Add(2*time.Minute))
	}

	// Identical normalised error across two tables leaves Table empty.
	same := groupFailedBatches([]failedBatch{
		{BatchID: "b1", Peer: "store1", Channel: "c", Table: "public.a", Error: "apply: postgres 23505 Key (id)=(1)", CreatedAt: t0},
		{BatchID: "b2", Peer: "store2", Channel: "c", Table: "public.b", Error: "apply: postgres 23505 Key (id)=(2)", CreatedAt: t0.Add(time.Minute)},
	})
	if len(same) != 1 || same[0].Table != "" || same[0].Count != 2 {
		t.Fatalf("same error across tables = %+v, want one group with no Table", same)
	}
	if same[0].Title != "duplicate key" {
		t.Errorf("multi-table title = %q, want duplicate key", same[0].Title)
	}

	blank := groupFailedBatches([]failedBatch{
		{BatchID: "", Peer: "", Channel: "c", Table: "", Error: "boom", CreatedAt: t0},
	})
	if len(blank) != 1 || len(blank[0].Spokes) != 0 || len(blank[0].Batches) != 0 {
		t.Errorf("blank fields group = %+v", blank)
	}
}

type coverHistory struct {
	total, send, receive []dto.Point
	calledID             string
	calledRange          dto.Range
}

func (h *coverHistory) Record(dto.FleetSnapshot) {}
func (h *coverHistory) Since() time.Time         { return time.Time{} }
func (h *coverHistory) Lag(dto.Range) ([]dto.Point, []dto.Point) {
	return nil, nil
}
func (h *coverHistory) Counts(dto.Range) ([]dto.Point, []dto.Point) { return nil, nil }
func (h *coverHistory) SpokeLag(id string, r dto.Range) ([]dto.Point, []dto.Point, []dto.Point) {
	h.calledID, h.calledRange = id, r
	return h.total, h.send, h.receive
}
func (h *coverHistory) Annotations(dto.Range) []dto.Annotation { return nil }

func TestD026_StoreHistorySpokeLag(t *testing.T) {
	noHist := &Store{}
	total, send, recv := noHist.historySpokeLag("store1")
	if total == nil || send == nil || recv == nil || len(total) != 0 || len(send) != 0 || len(recv) != 0 {
		t.Errorf("nil history series = %v/%v/%v, want non-nil empty", total, send, recv)
	}

	h := &coverHistory{}
	s := &Store{history: h}
	total, send, recv = s.historySpokeLag("store2")
	if h.calledID != "store2" || h.calledRange != dto.Range6h {
		t.Errorf("qualify history called with %q/%q, want store2/%q", h.calledID, h.calledRange, dto.Range6h)
	}
	if total == nil || send == nil || recv == nil || len(total) != 0 {
		t.Errorf("stub nil slices not normalised to empty: %v/%v/%v", total, send, recv)
	}
}
