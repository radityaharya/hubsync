package admin

import (
	"context"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/store"
	sqlfs "hubsync/sql"
)

var adminStatusMetaSQL = sqlfs.Must("admin_status_meta.sql")

// StatusFormatVersion is the format_version of the `hubsync status --json`
// document. It changes only when a key is removed or changes meaning.
const StatusFormatVersion = 1

const (
	// StatusHealthy, StatusDegraded and StatusCritical are the health values
	// of a StatusReport; they map to exit codes 0, 1 and 2.
	StatusHealthy  = "healthy"
	StatusDegraded = "degraded"
	StatusCritical = "critical"

	statusErrorColumn = 56
)

// StatusOptions configures Status.
type StatusOptions struct {
	Clock      clock.Clock   // default clock.Real{}
	LagTarget  time.Duration // hub.console.lag_target; default 30s
	CLIVersion string        // version of the running binary
}

// StatusHub identifies the hub the report was read from.
type StatusHub struct {
	// CLIVersion is the version of the hubsync binary that produced the
	// report. The hub does not store its own version in the database.
	CLIVersion    string `json:"cli_version"`
	SchemaVersion int    `json:"schema_version"`
	ConfigVersion int64  `json:"config_version"`
}

// StatusSpoke is one spoke. Pointer fields are null when the hub has no value.
type StatusSpoke struct {
	ID              string     `json:"id"`
	Zone            string     `json:"zone"`
	State           string     `json:"state"` // the console classification (dto.State*)
	StateDetail     string     `json:"state_detail"`
	LagSeconds      float64    `json:"lag_seconds"`
	WaitingToSpoke  int64      `json:"waiting_to_spoke"`
	WaitingToHub    *int64     `json:"waiting_to_hub"`
	LastSeen        *time.Time `json:"last_seen"`
	LastSeenSeconds *float64   `json:"last_seen_seconds"`
	AgentVersion    string     `json:"agent_version"`
	SchemaVersion   *int       `json:"schema_version"`
	LastError       string     `json:"last_error"` // one line, key values redacted; empty when none
}

// StatusTotals sums the fleet.
type StatusTotals struct {
	Spokes         int            `json:"spokes"`
	ByState        map[string]int `json:"by_state"`
	WaitingToSpoke int64          `json:"waiting_to_spoke"`
	WaitingToHub   int64          `json:"waiting_to_hub"` // spokes that report it
	MaxLagSeconds  float64        `json:"max_lag_seconds"`
}

// StatusReport is the document behind `hubsync status`. Its JSON form is a
// stable contract (format_version 1).
type StatusReport struct {
	FormatVersion int           `json:"format_version"`
	GeneratedAt   time.Time     `json:"generated_at"`
	Hub           StatusHub     `json:"hub"`
	Spokes        []StatusSpoke `json:"spokes"` // worst state first, then by id
	Totals        StatusTotals  `json:"totals"`
	Health        string        `json:"health"`    // healthy | degraded | critical
	ExitCode      int           `json:"exit_code"` // 0 healthy, 1 degraded, 2 critical
}

// Code returns the process exit code for the report.
func (r StatusReport) Code() int { return r.ExitCode }

// Status reads the fleet from the hub database. The spoke states come from the
// console store, so the CLI and the web console always agree.
func Status(ctx context.Context, pool *pgxpool.Pool, opt StatusOptions) (StatusReport, error) {
	if opt.Clock == nil {
		opt.Clock = clock.Real{}
	}
	st := store.New(pool, store.Options{Clock: opt.Clock, LagTarget: opt.LagTarget})
	snap, rows, err := st.Fleet(ctx)
	if err != nil {
		return StatusReport{}, fmt.Errorf("status: read fleet: %w", err)
	}
	hub := StatusHub{CLIVersion: opt.CLIVersion, ConfigVersion: snap.ConfigVersion}
	meta, err := pool.Query(ctx, adminStatusMetaSQL)
	if err != nil {
		return StatusReport{}, fmt.Errorf("status: read hub versions: %w", err)
	}
	defer meta.Close()
	for meta.Next() {
		var k, v string
		if err := meta.Scan(&k, &v); err != nil {
			return StatusReport{}, fmt.Errorf("status: scan hub versions: %w", err)
		}
		if k == "schema_version" {
			n, perr := strconv.Atoi(strings.TrimSpace(v))
			if perr != nil {
				return StatusReport{}, fmt.Errorf("status: invalid schema_version %q: %w", v, perr)
			}
			hub.SchemaVersion = n
		}
	}
	if err := meta.Err(); err != nil {
		return StatusReport{}, fmt.Errorf("status: read hub versions: %w", err)
	}
	var groups []dto.ErrorGroup
	for _, r := range rows {
		if r.State == dto.StateFailing || r.State == dto.StateBlocked {
			page, err := st.Errors(ctx)
			if err != nil {
				return StatusReport{}, fmt.Errorf("status: read errors: %w", err)
			}
			groups = page.Groups
			break
		}
	}
	return buildStatus(snap.At, hub, rows, groups), nil
}

var (
	reStatusKey    = regexp.MustCompile(`=\([^)]*\)`)
	reStatusQuoted = regexp.MustCompile(`'(?:[^']|'')*'`)
	reStatusSpace  = regexp.MustCompile(`\s+`)
)

// redactStatusError makes batch error text safe for one status line: key and
// quoted values become placeholders, whitespace collapses. SQLSTATE, constraint
// and column names stay.
func redactStatusError(raw string) string {
	s := reStatusKey.ReplaceAllString(raw, "=(?)")
	s = reStatusQuoted.ReplaceAllString(s, "'?'")
	return strings.TrimSpace(reStatusSpace.ReplaceAllString(s, " "))
}

// buildStatus is the pure half of Status. rows must be in console order (worst
// state first); the classification is never recomputed here.
func buildStatus(now time.Time, hub StatusHub, rows []dto.SpokeRow, groups []dto.ErrorGroup) StatusReport {
	lastErr := make(map[string]string)
	lastAt := make(map[string]time.Time)
	for _, g := range groups {
		// push_skipped is an accepted-push warning for unrouted rows, not a
		// failure; never let it mask a spoke's real last error in status.
		if g.Kind == "push_skipped" {
			continue
		}
		for _, id := range g.Spokes {
			if at, ok := lastAt[id]; ok && !g.Last.After(at) {
				continue
			}
			lastAt[id] = g.Last
			lastErr[id] = redactStatusError(g.Detail)
		}
	}
	rep := StatusReport{
		FormatVersion: StatusFormatVersion,
		GeneratedAt:   now.UTC(),
		Hub:           hub,
		Spokes:        make([]StatusSpoke, 0, len(rows)),
		Totals:        StatusTotals{ByState: map[string]int{}},
	}
	critical, degraded := false, false
	for _, r := range rows {
		s := StatusSpoke{
			ID: r.ID, Zone: r.Zone, State: r.State, StateDetail: r.StateDetail,
			LagSeconds: r.LagSeconds, WaitingToSpoke: r.WaitingToSpoke, WaitingToHub: r.WaitingToHub,
			LastSeen: r.LastSeen, LastSeenSeconds: r.LastSeenSeconds,
			AgentVersion: r.AgentVersion, SchemaVersion: r.SchemaVersion,
			LastError: lastErr[r.ID],
		}
		rep.Spokes = append(rep.Spokes, s)
		rep.Totals.Spokes++
		rep.Totals.ByState[r.State]++
		rep.Totals.WaitingToSpoke += r.WaitingToSpoke
		if r.WaitingToHub != nil {
			rep.Totals.WaitingToHub += *r.WaitingToHub
		}
		if r.LagSeconds > rep.Totals.MaxLagSeconds {
			rep.Totals.MaxLagSeconds = r.LagSeconds
		}
		switch r.State {
		case dto.StateFailing, dto.StateBlocked:
			critical = true
		case dto.StateInSync, dto.StateDisabled:
		default:
			degraded = true
		}
	}
	switch {
	case critical:
		rep.Health, rep.ExitCode = StatusCritical, 2
	case degraded:
		rep.Health, rep.ExitCode = StatusDegraded, 1
	default:
		rep.Health, rep.ExitCode = StatusHealthy, 0
	}
	return rep
}

// formatStatusDuration renders seconds as 40s, 2m05s, 2h03m or 1d01h.
func formatStatusDuration(sec float64) string {
	if sec < 0 {
		sec = 0
	}
	n := int64(sec + 0.5)
	switch {
	case n < 60:
		return fmt.Sprintf("%ds", n)
	case n < 3600:
		return fmt.Sprintf("%dm%02ds", n/60, n%60)
	case n < 86400:
		return fmt.Sprintf("%dh%02dm", n/3600, (n%3600)/60)
	default:
		return fmt.Sprintf("%dd%02dh", n/86400, (n%86400)/3600)
	}
}

func stateLabel(state string) string { return strings.ReplaceAll(state, "_", " ") }

func truncateStatusText(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max-3]) + "..."
}

// WriteText writes the one-screen human report.
func (r StatusReport) WriteText(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "hubsync %s (this binary)   hub schema v%d   config v%d   at %s\n",
		r.Hub.CLIVersion, r.Hub.SchemaVersion, r.Hub.ConfigVersion, r.GeneratedAt.Format(time.RFC3339))

	// States in console order: spokes arrive worst first, so first sight is rank order.
	var order []string
	seenState := make(map[string]bool)
	for _, s := range r.Spokes {
		if !seenState[s.State] {
			seenState[s.State] = true
			order = append(order, s.State)
		}
	}
	fmt.Fprintf(&b, "%d %s", r.Totals.Spokes, plural(r.Totals.Spokes, "spoke", "spokes"))
	for i, st := range order {
		sep := ", "
		if i == 0 {
			sep = ": "
		}
		fmt.Fprintf(&b, "%s%d %s", sep, r.Totals.ByState[st], stateLabel(st))
	}
	b.WriteString("\n")

	if len(r.Spokes) == 0 {
		b.WriteString("\nno spokes registered; add one with `hubsync admin node register --node ID --group store`\n")
	} else {
		b.WriteString("\n")
		tw := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "SPOKE\tSTATE\tLAG\tTO SPOKE\tTO HUB\tLAST SEEN\tAGENT\tLAST ERROR")
		for _, s := range r.Spokes {
			toHub := "-"
			if s.WaitingToHub != nil {
				toHub = strconv.FormatInt(*s.WaitingToHub, 10)
			}
			seen := "never"
			if s.LastSeenSeconds != nil {
				seen = formatStatusDuration(*s.LastSeenSeconds) + " ago"
			}
			agentV := s.AgentVersion
			if agentV == "" {
				agentV = "-"
			}
			e := "-"
			if s.LastError != "" {
				e = truncateStatusText(s.LastError, statusErrorColumn)
			}
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\t%s\t%s\n",
				s.ID, stateLabel(s.State), formatStatusDuration(s.LagSeconds), s.WaitingToSpoke, toHub, seen, agentV, e)
		}
		if err := tw.Flush(); err != nil {
			return fmt.Errorf("status: write table: %w", err)
		}
	}
	fmt.Fprintf(&b, "\nhealth: %s (exit %d)\n", r.Health, r.ExitCode)
	if _, err := io.WriteString(w, b.String()); err != nil {
		return fmt.Errorf("status: write report: %w", err)
	}
	return nil
}
