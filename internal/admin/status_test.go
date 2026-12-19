package admin

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"hubsync/internal/console/dto"
)

func dxNow() time.Time { return time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC) }

func dxSeen(sec float64) (*time.Time, *float64) {
	t := dxNow().Add(-time.Duration(sec * float64(time.Second)))
	return &t, &sec
}

// dxRows are in the order the console store returns them: worst state first.
func dxRows() []dto.SpokeRow {
	s1, a1 := dxSeen(5)
	s2, a2 := dxSeen(7)
	hub5 := int64(5)
	sv := 13
	return []dto.SpokeRow{
		{ID: "store-a", Zone: "north", State: dto.StateFailing, StateDetail: "can't apply 3 changes", LagSeconds: 40, WaitingToSpoke: 3,
			LastSeen: s1, LastSeenSeconds: a1, AgentVersion: "1.2.3", SchemaVersion: &sv},
		{ID: "store-c", Zone: "south", State: dto.StateDisconnected, StateDetail: "no hello yet"},
		{ID: "store-b", Zone: "north", State: dto.StateInSync, StateDetail: "in sync", WaitingToHub: &hub5,
			LastSeen: s2, LastSeenSeconds: a2, AgentVersion: "1.2.3", SchemaVersion: &sv},
	}
}

func dxGroups() []dto.ErrorGroup {
	return []dto.ErrorGroup{{
		Title: "duplicate key in public.sale", Detail: "apply: 23505 duplicate key value violates unique constraint sale_pkey\nDETAIL: Key (id)=(42) already exists.",
		Spokes: []string{"store-a"}, Last: dxNow().Add(-time.Minute), Count: 1,
	}}
}

func TestDX1_BuildStatus_JSONContract(t *testing.T) {
	rep := buildStatus(dxNow(), StatusHub{CLIVersion: "v1.0.0", SchemaVersion: 13, ConfigVersion: 7}, dxRows(), dxGroups())
	b, err := json.Marshal(rep)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(b, &top); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	for _, k := range []string{"format_version", "generated_at", "hub", "spokes", "totals", "health", "exit_code"} {
		if _, ok := top[k]; !ok {
			t.Errorf("top-level key %q missing: %s", k, b)
		}
	}
	if len(top) != 7 {
		t.Errorf("top-level keys = %d, want exactly 7 (the contract is frozen): %s", len(top), b)
	}
	var spokes []map[string]json.RawMessage
	if err := json.Unmarshal(top["spokes"], &spokes); err != nil {
		t.Fatalf("spokes: %v", err)
	}
	want := []string{"id", "zone", "state", "state_detail", "lag_seconds", "waiting_to_spoke", "waiting_to_hub",
		"last_seen", "last_seen_seconds", "agent_version", "schema_version", "last_error"}
	for _, s := range spokes {
		if len(s) != len(want) {
			t.Errorf("spoke has %d keys, want %d: %v", len(s), len(want), s)
		}
		for _, k := range want {
			if _, ok := s[k]; !ok {
				t.Errorf("spoke key %q missing", k)
			}
		}
	}
	if string(spokes[1]["last_seen"]) != "null" || string(spokes[1]["waiting_to_hub"]) != "null" || string(spokes[1]["schema_version"]) != "null" {
		t.Errorf("unknown values must be null: %v", spokes[1])
	}
	if string(top["format_version"]) != "1" || string(top["exit_code"]) != "2" || string(top["health"]) != `"critical"` {
		t.Errorf("format_version/exit_code/health = %s/%s/%s", top["format_version"], top["exit_code"], top["health"])
	}
	var totals struct {
		Spokes         int            `json:"spokes"`
		ByState        map[string]int `json:"by_state"`
		WaitingToSpoke int64          `json:"waiting_to_spoke"`
		WaitingToHub   int64          `json:"waiting_to_hub"`
		MaxLagSeconds  float64        `json:"max_lag_seconds"`
	}
	if err := json.Unmarshal(top["totals"], &totals); err != nil {
		t.Fatalf("totals: %v", err)
	}
	if totals.WaitingToSpoke != 3 || totals.WaitingToHub != 5 || totals.MaxLagSeconds != 40 {
		t.Errorf("totals sums = %+v", totals)
	}
	if totals.Spokes != 3 || totals.ByState["failing"] != 1 || totals.ByState["in_sync"] != 1 || totals.ByState["disconnected"] != 1 {
		t.Errorf("totals = %+v", totals)
	}
}

func TestDX1_BuildStatus_LastErrorIsRedactedAndMatchedBySpoke(t *testing.T) {
	rep := buildStatus(dxNow(), StatusHub{}, dxRows(), dxGroups())
	var a, b StatusSpoke
	for _, s := range rep.Spokes {
		switch s.ID {
		case "store-a":
			a = s
		case "store-b":
			b = s
		}
	}
	if b.LastError != "" {
		t.Errorf("healthy spoke has last_error %q", b.LastError)
	}
	if !strings.Contains(a.LastError, "duplicate key value violates unique constraint sale_pkey") {
		t.Errorf("last_error = %q", a.LastError)
	}
	if strings.Contains(a.LastError, "42") {
		t.Errorf("last_error leaks a key value: %q", a.LastError)
	}
	if !strings.Contains(a.LastError, "=(?)") {
		t.Errorf("last_error should show the redacted placeholder: %q", a.LastError)
	}
	if strings.Contains(a.LastError, "\n") {
		t.Errorf("last_error must be one line: %q", a.LastError)
	}
}

func TestDX1_BuildStatus_IgnoresPushSkippedWarnings(t *testing.T) {
	groups := []dto.ErrorGroup{
		{
			Kind:   "apply_failed",
			Detail: "apply: 23514 check constraint failed",
			Spokes: []string{"store-a"},
			Last:   dxNow().Add(-2 * time.Minute),
			Count:  1,
		},
		{
			Kind:   "push_skipped",
			Detail: "rows skipped: table has no enabled route to the hub (3 row(s))",
			Spokes: []string{"store-a", "store-b"},
			Last:   dxNow().Add(-10 * time.Second),
			Count:  1,
		},
	}
	rep := buildStatus(dxNow(), StatusHub{}, dxRows(), groups)
	var a, b StatusSpoke
	for _, s := range rep.Spokes {
		switch s.ID {
		case "store-a":
			a = s
		case "store-b":
			b = s
		}
	}
	if !strings.Contains(a.LastError, "23514") {
		t.Errorf("store-a last_error = %q, want apply_failed detail (not push_skipped warning)", a.LastError)
	}
	if b.LastError != "" {
		t.Errorf("store-b last_error = %q, want empty (push_skipped is not an error)", b.LastError)
	}
}

func TestDX1_StatusExitCodes(t *testing.T) {
	cases := []struct {
		name   string
		states []string
		code   int
		health string
	}{
		{"empty", nil, 0, "healthy"},
		{"all in sync", []string{dto.StateInSync, dto.StateInSync}, 0, "healthy"},
		{"disabled is deliberate", []string{dto.StateInSync, dto.StateDisabled}, 0, "healthy"},
		{"behind", []string{dto.StateInSync, dto.StateBehind}, 1, "degraded"},
		{"disconnected", []string{dto.StateDisconnected}, 1, "degraded"},
		{"schema behind", []string{dto.StateSchemaBehind}, 1, "degraded"},
		{"slow link", []string{dto.StateSlowLink}, 1, "degraded"},
		{"needs load", []string{dto.StateNeedsLoad}, 1, "degraded"},
		{"loading", []string{dto.StateLoading}, 1, "degraded"},
		{"failing wins", []string{dto.StateBehind, dto.StateFailing}, 2, "critical"},
		{"blocked", []string{dto.StateInSync, dto.StateBlocked}, 2, "critical"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var rows []dto.SpokeRow
			for i, s := range tc.states {
				rows = append(rows, dto.SpokeRow{ID: "s" + string(rune('a'+i)), State: s})
			}
			rep := buildStatus(dxNow(), StatusHub{}, rows, nil)
			if rep.ExitCode != tc.code || rep.Health != tc.health || rep.Code() != tc.code {
				t.Errorf("exit %d health %q, want %d %q", rep.ExitCode, rep.Health, tc.code, tc.health)
			}
		})
	}
}

func TestDX1_StatusWriteText(t *testing.T) {
	rep := buildStatus(dxNow(), StatusHub{CLIVersion: "v1.0.0", SchemaVersion: 13, ConfigVersion: 7}, dxRows(), dxGroups())
	var out bytes.Buffer
	if err := rep.WriteText(&out); err != nil {
		t.Fatalf("WriteText: %v", err)
	}
	want := `hubsync v1.0.0 (this binary)   hub schema v13   config v7   at 2026-12-16T10:00:00Z
3 spokes: 1 failing, 1 disconnected, 1 in sync

SPOKE    STATE         LAG  TO SPOKE  TO HUB  LAST SEEN  AGENT  LAST ERROR
store-a  failing       40s  3         -       5s ago     1.2.3  apply: 23505 duplicate key value violates unique cons...
store-c  disconnected  0s   0         -       never      -      -
store-b  in sync       0s   0         5       7s ago     1.2.3  -

health: critical (exit 2)
`
	if out.String() != want {
		t.Errorf("text output mismatch\n--- got ---\n%s\n--- want ---\n%s", out.String(), want)
	}
}

func TestDX1_StatusWriteText_NoSpokes(t *testing.T) {
	rep := buildStatus(dxNow(), StatusHub{CLIVersion: "dev", SchemaVersion: 5, ConfigVersion: 0}, nil, nil)
	var out bytes.Buffer
	if err := rep.WriteText(&out); err != nil {
		t.Fatal(err)
	}
	s := out.String()
	for _, want := range []string{"0 spokes", "no spokes registered", "hubsync admin node register", "health: healthy (exit 0)"} {
		if !strings.Contains(s, want) {
			t.Errorf("output missing %q:\n%s", want, s)
		}
	}
}

func TestDX1_FormatDuration(t *testing.T) {
	cases := map[float64]string{0: "0s", 0.4: "0s", 40: "40s", 59.6: "1m00s", 125: "2m05s", 3600: "1h00m", 7384: "2h03m", 90000: "1d01h"}
	for in, want := range cases {
		if got := formatStatusDuration(in); got != want {
			t.Errorf("formatStatusDuration(%v) = %q, want %q", in, got, want)
		}
	}
}
