package store

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/console/dto"
	sqlfs "hubsync/sql"
)

var (
	sqlPushErrors  = sqlfs.Must("console_store_push_errors.sql")
	sqlPushSkipped = sqlfs.Must("console_store_push_skipped.sql")
)

const maxPushErrorDisplayRunes = 300

// pushErrorRecord is hs_meta push_error:<node_id>, written by the hub when it
// rejects a push (apply_failed, too_large, bad_batch) and deleted on the next
// successful push from that node (D-037.4). The hub sanitises the message.
type pushErrorRecord struct {
	At      *time.Time `json:"at"`
	Code    string     `json:"code"`
	Message string     `json:"message"`
	Channel string     `json:"channel"`
}

func pushErrorDetail(r *pushErrorRecord) string {
	msg := sanitizeDisplay(r.Message, maxPushErrorDisplayRunes)
	if msg == "" {
		return fmt.Sprintf("hub rejected push (%s)", r.Code)
	}
	return fmt.Sprintf("hub rejected push (%s): %s", r.Code, msg)
}

func (r *pushErrorRecord) dto() *dto.PushError {
	out := &dto.PushError{
		Code:    r.Code,
		Message: sanitizeDisplay(r.Message, maxPushErrorDisplayRunes),
		Channel: sanitizeDisplay(r.Channel, maxPushErrorDisplayRunes),
	}
	if r.At != nil {
		at := r.At.UTC()
		out.At = &at
	}
	return out
}

// readPushErrors returns the push error record of every existing node that has
// one, keyed by node id. Malformed records are skipped.
func readPushErrors(ctx context.Context, pool *pgxpool.Pool) (map[string]*pushErrorRecord, error) {
	rows, err := pool.Query(ctx, sqlPushErrors)
	if err != nil {
		return nil, fmt.Errorf("console/store: read push errors: %w", err)
	}
	defer rows.Close()
	out := make(map[string]*pushErrorRecord)
	for rows.Next() {
		var id, raw string
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, fmt.Errorf("console/store: scan push error: %w", err)
		}
		var rec pushErrorRecord
		if err := json.Unmarshal([]byte(raw), &rec); err != nil || rec.Code == "" {
			continue
		}
		out[id] = &rec
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("console/store: read push error rows: %w", err)
	}
	return out, nil
}

// pushErrorGroups turns push error records into Errors page groups, one per
// distinct (code, message, channel), listing every affected spoke.
func pushErrorGroups(recs map[string]*pushErrorRecord) []dto.ErrorGroup {
	type key struct{ code, msg, channel string }
	acc := make(map[key]*dto.ErrorGroup)
	ids := make([]string, 0, len(recs))
	for id := range recs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		r := recs[id]
		ch := sanitizeDisplay(r.Channel, maxPushErrorDisplayRunes)
		k := key{r.Code, normalizeError(r.Message), ch}
		g := acc[k]
		var at time.Time
		if r.At != nil {
			at = r.At.UTC()
		}
		if g == nil {
			g = &dto.ErrorGroup{
				Kind:    "push_rejected",
				Title:   "hub rejected push (" + r.Code + ")",
				Detail:  sanitizeDisplay(r.Message, maxErrorRunes),
				Channel: ch,
				Spokes:  []string{},
				Batches: []string{},
				First:   at,
				Last:    at,
			}
			acc[k] = g
		}
		g.Spokes = append(g.Spokes, id)
		g.Count++
		if !at.IsZero() && (g.First.IsZero() || at.Before(g.First)) {
			g.First = at
		}
		if !at.IsZero() && at.After(g.Last) {
			g.Last = at
		}
	}
	out := make([]dto.ErrorGroup, 0, len(acc))
	for _, g := range acc {
		out = append(out, *g)
	}
	return out
}

// retryRate is retries_total / attempts_total, nil when either is unknown or
// no attempt was made yet.
func retryRate(attempts, retries *int64) *float64 {
	if attempts == nil || retries == nil || *attempts <= 0 {
		return nil
	}
	v := float64(*retries) / float64(*attempts)
	if v < 0 {
		v = 0
	}
	if v > 1 {
		v = 1
	}
	return &v
}

// pushSkippedRecord is hs_meta push_skipped:<node_id>, written by the hub when
// a push had rows skipped for having no route; cleared by the next clean push.
type pushSkippedRecord struct {
	At      *time.Time `json:"at"`
	Code    string     `json:"code"`
	Message string     `json:"message"`
	Channel string     `json:"channel"`
	Tables  []string   `json:"tables"`
	Rows    int64      `json:"rows"`
}

func pushSkippedDetail(r *pushSkippedRecord) string {
	msg := sanitizeDisplay(r.Message, maxPushErrorDisplayRunes)
	if msg == "" {
		msg = "rows skipped: table has no enabled route to the hub"
	}
	if r.Rows > 0 {
		return fmt.Sprintf("%s (%d row(s))", msg, r.Rows)
	}
	return msg
}

func (r *pushSkippedRecord) dto() *dto.PushSkipped {
	out := &dto.PushSkipped{
		Code:    r.Code,
		Message: sanitizeDisplay(r.Message, maxPushErrorDisplayRunes),
		Channel: sanitizeDisplay(r.Channel, maxPushErrorDisplayRunes),
		Tables:  append([]string(nil), r.Tables...),
		Rows:    r.Rows,
	}
	if out.Tables == nil {
		out.Tables = []string{}
	}
	if r.At != nil {
		at := r.At.UTC()
		out.At = &at
	}
	return out
}

func readPushSkipped(ctx context.Context, pool *pgxpool.Pool) (map[string]*pushSkippedRecord, error) {
	rows, err := pool.Query(ctx, sqlPushSkipped)
	if err != nil {
		return nil, fmt.Errorf("console/store: read push skipped: %w", err)
	}
	defer rows.Close()
	out := make(map[string]*pushSkippedRecord)
	for rows.Next() {
		var id, raw string
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, fmt.Errorf("console/store: scan push skipped: %w", err)
		}
		var rec pushSkippedRecord
		if err := json.Unmarshal([]byte(raw), &rec); err != nil || rec.Code == "" {
			continue
		}
		out[id] = &rec
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("console/store: read push skipped rows: %w", err)
	}
	return out, nil
}

func pushSkippedGroups(recs map[string]*pushSkippedRecord) []dto.ErrorGroup {
	ids := make([]string, 0, len(recs))
	for id := range recs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var out []dto.ErrorGroup
	for _, id := range ids {
		r := recs[id]
		var at time.Time
		if r.At != nil {
			at = r.At.UTC()
		}
		out = append(out, dto.ErrorGroup{
			Kind:    "push_skipped",
			Title:   "rows skipped: no route to hub",
			Detail:  pushSkippedDetail(r),
			Channel: sanitizeDisplay(r.Channel, maxPushErrorDisplayRunes),
			Spokes:  []string{id},
			Batches: []string{},
			Count:   1,
			First:   at,
			Last:    at,
		})
	}
	return out
}
