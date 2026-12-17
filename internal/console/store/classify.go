package store

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"hubsync/internal/console/dto"
)

const (
	errClassDuplicate  = "duplicate_key"
	errClassForeignKey = "foreign_key"
	errClassCheck      = "check"
	errClassNotNull    = "not_null"
	errClassColumn     = "column_missing"
	errClassOther      = "other"
)

var (
	reQuotedSingle = regexp.MustCompile(`'(?:[^']|'')*'`)
	reKeyValue     = regexp.MustCompile(`=\([^)]*\)`)
	reUUID         = regexp.MustCompile(`(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b`)
	reSpaces       = regexp.MustCompile(`\s+`)
)

const slowLinkRTTMs = 1000.0

type classifyInput struct {
	Status            string
	SchemaVersion     *int
	HubSchema         int
	HasFailing        bool
	FailingChanges    int
	LastSeen          *time.Time
	Now               time.Time
	DisconnectedAfter time.Duration
	LagSeconds        float64
	LagTarget         time.Duration
	RTTMs             *float64
	PacedSeconds      *float64         // paced_seconds of the latest fresh telemetry
	PushError         *pushErrorRecord // hub rejected this node's last push (D-037.4)
}

// classifySpoke returns the worst state and a short human detail for one
// spoke. slow_link is produced from the reported RTT (above 1000 ms); paced
// when the latest fresh telemetry reports paced_seconds above zero (the agent
// was answered 429 channel_busy in its window); a hub-rejected push
// (push_error record) is failing until a push succeeds.
func classifySpoke(in classifyInput) (state, detail string) {
	if in.HasFailing {
		switch in.FailingChanges {
		case 0:
			return dto.StateFailing, "can't apply changes"
		case 1:
			return dto.StateFailing, "can't apply 1 change"
		default:
			return dto.StateFailing, fmt.Sprintf("can't apply %d changes", in.FailingChanges)
		}
	}
	if in.PushError != nil && canPush(in.Status) {
		return dto.StateFailing, pushErrorDetail(in.PushError)
	}
	if in.SchemaVersion != nil && *in.SchemaVersion < in.HubSchema {
		return dto.StateSchemaBehind, fmt.Sprintf("schema v%d, hub v%d", *in.SchemaVersion, in.HubSchema)
	}
	switch in.Status {
	case "blocked":
		return dto.StateBlocked, "blocked"
	case "disabled":
		return dto.StateDisabled, "disabled"
	case "needs_load":
		return dto.StateNeedsLoad, "needs initial load"
	case "loading":
		return dto.StateLoading, "loading"
	}
	if in.LastSeen == nil {
		return dto.StateDisconnected, "no hello yet"
	}
	if in.Now.Sub(*in.LastSeen) > in.DisconnectedAfter {
		age := in.Now.Sub(*in.LastSeen).Truncate(time.Second)
		return dto.StateDisconnected, fmt.Sprintf("last seen %s ago", age)
	}
	if in.RTTMs != nil && *in.RTTMs > slowLinkRTTMs {
		return dto.StateSlowLink, "slow link, rtt " + formatRTTSeconds(*in.RTTMs)
	}
	if in.PacedSeconds != nil && *in.PacedSeconds > 0 {
		return dto.StatePaced, fmt.Sprintf("paced by hub, %s busy in the last 5m", formatPacedSeconds(*in.PacedSeconds))
	}
	if in.LagSeconds > in.LagTarget.Seconds() {
		lag := time.Duration(in.LagSeconds * float64(time.Second)).Round(time.Second)
		return dto.StateBehind, fmt.Sprintf("lag %s, target %s", lag, in.LagTarget)
	}
	return dto.StateInSync, "in sync"
}

// canPush reports whether a node in this status can send pushes, so a
// push_error record still describes its current problem.
func canPush(status string) bool {
	switch status {
	case "blocked", "disabled", "needs_load", "loading":
		return false
	}
	return true
}

func formatPacedSeconds(sec float64) string {
	return time.Duration(sec * float64(time.Second)).Round(time.Second).String()
}

func formatRTTSeconds(ms float64) string {
	d := time.Duration(ms * float64(time.Millisecond)).Round(100 * time.Millisecond)
	return d.String()
}

func detectErrorClass(raw string) string {
	s := strings.ToLower(raw)
	switch {
	case strings.Contains(s, "23505") || strings.Contains(s, "duplicate key"):
		return errClassDuplicate
	case strings.Contains(s, "23503") || strings.Contains(s, "foreign key"):
		return errClassForeignKey
	case strings.Contains(s, "23514") || strings.Contains(s, "check constraint") ||
		strings.Contains(s, "check_violation") || strings.Contains(s, "violates check"):
		return errClassCheck
	case strings.Contains(s, "23502") || strings.Contains(s, "not-null") ||
		strings.Contains(s, "not null") || strings.Contains(s, "null value in column"):
		return errClassNotNull
	case strings.Contains(s, "42703") || strings.Contains(s, "missing column") ||
		strings.Contains(s, "unknown column") || strings.Contains(s, "schema_mismatch") ||
		(strings.Contains(s, "column") && strings.Contains(s, "does not exist")):
		return errClassColumn
	default:
		return errClassOther
	}
}

func failingSummary(table, raw string) string {
	suffixIn := ""
	suffixOn := ""
	if table != "" {
		suffixIn = " in " + table
		suffixOn = " on " + table
	}
	switch detectErrorClass(raw) {
	case errClassDuplicate:
		return "duplicate key" + suffixIn
	case errClassForeignKey:
		return "foreign key failed" + suffixIn
	case errClassCheck:
		return "check constraint failed" + suffixIn
	case errClassNotNull:
		return "not null column missing" + suffixIn
	case errClassColumn:
		return "column missing" + suffixOn
	default:
		if table == "" {
			return "can't apply changes"
		}
		return "can't apply changes to " + table
	}
}

// normalizeError produces the grouping key for failed batch error text:
// lower case, control characters and whitespace normalised, literal values
// and UUIDs replaced. SQLSTATE, constraint and column names stay.
func normalizeError(raw string) string {
	s := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, raw)
	s = strings.ToLower(s)
	s = reQuotedSingle.ReplaceAllString(s, "?")
	s = reKeyValue.ReplaceAllString(s, "=(?)")
	s = reUUID.ReplaceAllString(s, "<uuid>")
	s = reSpaces.ReplaceAllString(s, " ")
	return strings.TrimSpace(s)
}

func sanitizeDisplay(raw string, maxRunes int) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			continue
		}
		if unicode.IsControl(r) {
			b.WriteRune(' ')
			continue
		}
		b.WriteRune(r)
	}
	return truncateRunes(strings.TrimSpace(b.String()), maxRunes)
}

func truncateRunes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

type failedBatch struct {
	BatchID   string
	Peer      string
	Channel   string
	Table     string
	Error     string
	CreatedAt time.Time
}

// groupFailedBatches groups failed batches by (normalised error text, channel).
func groupFailedBatches(in []failedBatch) []dto.ErrorGroup {
	type key struct {
		norm    string
		channel string
	}
	type acc struct {
		group   dto.ErrorGroup
		spokes  map[string]struct{}
		batches map[string]struct{}
		tables  map[string]struct{}
		repErr  string
		first   bool
	}
	accs := make(map[key]*acc)
	for _, b := range in {
		norm := normalizeError(b.Error)
		k := key{norm: norm, channel: b.Channel}
		a := accs[k]
		if a == nil {
			a = &acc{
				group: dto.ErrorGroup{
					Kind:    "apply_failed",
					Channel: b.Channel,
					Detail:  sanitizeDisplay(b.Error, maxErrorRunes),
					First:   b.CreatedAt,
					Last:    b.CreatedAt,
				},
				spokes:  make(map[string]struct{}),
				batches: make(map[string]struct{}),
				tables:  make(map[string]struct{}),
				repErr:  b.Error,
				first:   true,
			}
			accs[k] = a
		}
		if b.Peer != "" {
			a.spokes[b.Peer] = struct{}{}
		}
		if b.BatchID != "" {
			a.batches[b.BatchID] = struct{}{}
		}
		if b.Table != "" {
			a.tables[b.Table] = struct{}{}
		}
		a.group.Count++
		if a.first || b.CreatedAt.Before(a.group.First) {
			a.group.First = b.CreatedAt
		}
		if a.first || b.CreatedAt.After(a.group.Last) {
			a.group.Last = b.CreatedAt
		}
		a.first = false
	}
	out := make([]dto.ErrorGroup, 0, len(accs))
	for _, a := range accs {
		if len(a.tables) == 1 {
			for t := range a.tables {
				a.group.Table = t
			}
		}
		a.group.Spokes = sortedSet(a.spokes)
		a.group.Batches = sortedSet(a.batches)
		a.group.Title = failingSummary(a.group.Table, a.repErr)
		out = append(out, a.group)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].First.Equal(out[j].First) {
			return out[i].First.After(out[j].First)
		}
		if out[i].Channel != out[j].Channel {
			return out[i].Channel < out[j].Channel
		}
		return out[i].Detail < out[j].Detail
	})
	return out
}

func sortedSet(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// parseNodeMeta decodes hs_meta node_meta:<node>. Missing or malformed values
// mean zone "default" and no tags.
func parseNodeMeta(raw string) (zone string, tags []string) {
	zone = "default"
	tags = []string{}
	if strings.TrimSpace(raw) == "" {
		return zone, tags
	}
	var v struct {
		Zone string   `json:"zone"`
		Tags []string `json:"tags"`
	}
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return zone, tags
	}
	if v.Zone != "" {
		zone = v.Zone
	}
	if v.Tags != nil {
		tags = v.Tags
	}
	return zone, tags
}

func parseJSONObject(raw []byte) map[string]json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &m); err != nil {
		return nil
	}
	return m
}

func canonicalJSON(raw []byte) string {
	dec := json.NewDecoder(bytes.NewReader(bytes.TrimSpace(raw)))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return string(bytes.TrimSpace(raw))
	}
	b, err := json.Marshal(v)
	if err != nil {
		return string(bytes.TrimSpace(raw))
	}
	return string(b)
}

func formatJSONValue(raw []byte) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ""
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return string(trimmed)
	}
	switch x := v.(type) {
	case nil:
		return "null"
	case string:
		return x
	case json.Number:
		return x.String()
	case bool:
		return strconv.FormatBool(x)
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return string(trimmed)
		}
		return string(b)
	}
}

// conflictFields returns only the differing top-level columns of local_row and
// incoming. LocalKnown is true when local_row is present.
func conflictFields(localRow, incoming []byte) []dto.ColumnCompare {
	local := parseJSONObject(localRow)
	inc := parseJSONObject(incoming)
	localKnown := local != nil
	keys := make(map[string]struct{}, len(local)+len(inc))
	for k := range local {
		keys[k] = struct{}{}
	}
	for k := range inc {
		keys[k] = struct{}{}
	}
	names := make([]string, 0, len(keys))
	for k := range keys {
		names = append(names, k)
	}
	sort.Strings(names)
	out := make([]dto.ColumnCompare, 0)
	for _, k := range names {
		lRaw, lOK := local[k]
		iRaw, iOK := inc[k]
		if !lOK && !iOK {
			continue
		}
		differs := lOK != iOK
		if !differs {
			differs = canonicalJSON(lRaw) != canonicalJSON(iRaw)
		}
		if !differs {
			continue
		}
		incomingText := ""
		if iOK {
			incomingText = formatJSONValue(iRaw)
		}
		localText := ""
		if lOK {
			localText = formatJSONValue(lRaw)
		}
		out = append(out, dto.ColumnCompare{
			Column:     k,
			Incoming:   incomingText,
			Local:      localText,
			LocalKnown: localKnown,
			Differs:    true,
		})
	}
	return out
}
