package ops

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/admin"
	"hubsync/internal/console/dto"
	"hubsync/internal/db"
	"hubsync/internal/syncconf"
	sqlfs "hubsync/sql"
)

var (
	configVersionSQL       = sqlfs.Must("console_ops_config_version.sql")
	configAppliedSQL       = sqlfs.Must("console_ops_config_applied.sql")
	configAppliedUpsertSQL = sqlfs.Must("console_ops_config_applied_upsert.sql")
	tablePKSQL             = sqlfs.Must("console_ops_table_pk.sql")
	knownTablesSQL         = sqlfs.Must("console_ops_known_tables.sql")
)

type appliedMeta struct {
	by string
	at *time.Time
}

// Config reads the live sync config, its version and last apply metadata, and
// the catalog tables that are not synced yet.
func (o *Ops) Config(ctx context.Context) (dto.ConfigState, error) {
	if err := o.check(); err != nil {
		return dto.ConfigState{}, err
	}
	var state dto.ConfigState
	err := db.InTxOpts(ctx, o.pool, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	}, func(tx pgx.Tx) error {
		desired, err := admin.ReadCurrent(ctx, tx)
		if err != nil {
			return fmt.Errorf("read current config: %w", err)
		}
		if err := tx.QueryRow(ctx, configVersionSQL).Scan(&state.Version); err != nil {
			return fmt.Errorf("read config_version: %w", err)
		}
		applied, err := readAppliedMeta(ctx, tx)
		if err != nil {
			return err
		}
		state.AppliedBy = applied.by
		state.AppliedAt = applied.at
		state.YAML = Render(desired)

		pkByTable, err := readTablePKCols(ctx, tx)
		if err != nil {
			return err
		}
		state.Tables = make([]dto.ConfigTable, 0, len(desired.Tables))
		for _, t := range desired.Tables {
			key := pkByTable[t.Table]
			if key == nil {
				key = []string{}
			}
			state.Tables = append(state.Tables, dto.ConfigTable{
				Name:    t.Table,
				Channel: t.Channel,
				Capture: t.Capture,
				Key:     key,
				Sync:    true,
			})
		}

		state.Channels = make([]dto.ConfigChannel, 0, len(desired.Channels))
		for _, c := range desired.Channels {
			state.Channels = append(state.Channels, dto.ConfigChannel{
				Name:            c.Channel,
				Priority:        c.Priority,
				MaxRows:         c.MaxRows,
				MaxBytes:        c.MaxBytes,
				ReservedWorkers: c.ReservedWorkers,
				Enabled:         c.Enabled,
			})
		}

		state.Routes = make([]dto.ConfigRoute, 0, len(desired.Routes))
		for _, r := range desired.Routes {
			state.Routes = append(state.Routes, dto.ConfigRoute{
				Tables: []string{r.Table},
				From:   r.FromGroup,
				To:     r.ToGroup,
				Filter: r.Filter,
				LWW:    r.LWW,
			})
		}

		synced := make(map[string]bool, len(desired.Tables))
		for _, t := range desired.Tables {
			synced[t.Table] = true
		}
		known, err := readKnownTables(ctx, tx, synced)
		if err != nil {
			return err
		}
		state.Known = known
		return nil
	})
	if err != nil {
		return dto.ConfigState{}, fmt.Errorf("config: %w", err)
	}
	return state, nil
}

func readAppliedMeta(ctx context.Context, q pgx.Tx) (appliedMeta, error) {
	rows, err := q.Query(ctx, configAppliedSQL)
	if err != nil {
		return appliedMeta{}, fmt.Errorf("read apply metadata: %w", err)
	}
	defer rows.Close()
	var out appliedMeta
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return appliedMeta{}, fmt.Errorf("scan apply metadata: %w", err)
		}
		switch key {
		case configAppliedByKey:
			out.by = value
		case configAppliedAtKey:
			t, err := time.Parse(time.RFC3339Nano, value)
			if err != nil {
				return appliedMeta{}, fmt.Errorf("parse %s: %w", configAppliedAtKey, err)
			}
			u := t.UTC()
			out.at = &u
		}
	}
	if err := rows.Err(); err != nil {
		return appliedMeta{}, fmt.Errorf("read apply metadata: %w", err)
	}
	return out, nil
}

func readTablePKCols(ctx context.Context, q pgx.Tx) (map[string][]string, error) {
	rows, err := q.Query(ctx, tablePKSQL)
	if err != nil {
		return nil, fmt.Errorf("read hs_table pk_cols: %w", err)
	}
	defer rows.Close()
	out := make(map[string][]string)
	for rows.Next() {
		var table string
		var cols []string
		if err := rows.Scan(&table, &cols); err != nil {
			return nil, fmt.Errorf("scan hs_table pk_cols: %w", err)
		}
		if cols == nil {
			cols = []string{}
		}
		out[table] = cols
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read hs_table pk_cols: %w", err)
	}
	return out, nil
}

func readKnownTables(ctx context.Context, q pgx.Tx, synced map[string]bool) ([]dto.KnownTable, error) {
	rows, err := q.Query(ctx, knownTablesSQL)
	if err != nil {
		return nil, fmt.Errorf("read catalog tables: %w", err)
	}
	defer rows.Close()
	out := make([]dto.KnownTable, 0)
	for rows.Next() {
		var name string
		var cols []string
		if err := rows.Scan(&name, &cols); err != nil {
			return nil, fmt.Errorf("scan catalog table: %w", err)
		}
		if synced[name] {
			continue
		}
		if cols == nil {
			cols = []string{}
		}
		out = append(out, dto.KnownTable{Name: name, Key: cols})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read catalog tables: %w", err)
	}
	return out, nil
}

// PlanConfig parses and validates req.YAML, runs admin plan and renders the
// changes and checks for the config editor. A YAML that does not parse or
// validate returns Valid=false with Error and a nil Go error.
func (o *Ops) PlanConfig(ctx context.Context, req dto.PlanRequest) (dto.PlanResult, error) {
	if err := o.check(); err != nil {
		return dto.PlanResult{}, err
	}
	file, err := syncconf.Parse([]byte(req.YAML))
	if err != nil {
		return invalidConfigResult(err), nil
	}
	plan, err := admin.PlanWithOptions(ctx, o.pool, file, admin.PlanOptions{MaxOutboxAge: o.maxOutboxAge})
	if err != nil {
		if errors.Is(err, syncconf.ErrInvalid) {
			return invalidConfigResult(err), nil
		}
		return dto.PlanResult{}, fmt.Errorf("plan config: %w", err)
	}
	return o.planResult(file.Normalize(), plan), nil
}

func invalidConfigResult(err error) dto.PlanResult {
	return dto.PlanResult{
		Valid:     false,
		Error:     sanitizeConfigError(err),
		Changes:   []dto.PlanChange{},
		Checks:    []dto.PlanCheck{},
		Backfills: []string{},
	}
}

func sanitizeConfigError(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.Join(strings.Fields(err.Error()), " ")
	runes := []rune(msg)
	const maxRunes = 500
	if len(runes) > maxRunes {
		msg = string(runes[:maxRunes]) + "..."
	}
	if msg == "" {
		return "invalid sync config"
	}
	return msg
}

// ApplyConfig validates and plans req.YAML then applies it through admin.Apply.
// Blocked plans are refused, risky plans require req.Confirm, and the actor and
// time of the apply are recorded in hs_meta.
func (o *Ops) ApplyConfig(ctx context.Context, actor string, req dto.PlanRequest) (dto.PlanResult, error) {
	if err := o.check(); err != nil {
		return dto.PlanResult{}, err
	}
	file, err := syncconf.Parse([]byte(req.YAML))
	if err != nil {
		return invalidConfigResult(err), nil
	}
	plan, err := admin.PlanWithOptions(ctx, o.pool, file, admin.PlanOptions{MaxOutboxAge: o.maxOutboxAge})
	if err != nil {
		if errors.Is(err, syncconf.ErrInvalid) {
			return invalidConfigResult(err), nil
		}
		return dto.PlanResult{}, fmt.Errorf("apply config: %w", err)
	}
	res := o.planResult(file.Normalize(), plan)
	if res.Blocked {
		cause := error(admin.ErrBlocked)
		if !plan.Blocked {
			cause = admin.ErrPlanErrors
		}
		return res, fmt.Errorf("%w: %w", dto.ErrConflict, cause)
	}
	if res.NeedsConfirm && !req.Confirm {
		return res, fmt.Errorf("%w: %w", dto.ErrConfirm, admin.ErrNeedsConfirm)
	}
	applied, err := admin.Apply(ctx, o.pool, file, admin.ApplyOptions{Confirm: req.Confirm, MaxOutboxAge: o.maxOutboxAge})
	if err != nil {
		return dto.PlanResult{}, fmt.Errorf("apply config: %w", mapAdminError(err))
	}
	stamp := o.clock.Now().UTC().Format(time.RFC3339Nano)
	err = db.InTx(ctx, o.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, configAppliedUpsertSQL, actor, stamp); err != nil {
			return fmt.Errorf("record config apply metadata: %w", err)
		}
		return nil
	})
	if err != nil {
		return dto.PlanResult{}, fmt.Errorf("apply config: %w", err)
	}
	res.NewVersion = applied.ConfigVersion
	res.Applied = true
	o.audit(ctx, actor, "config.apply", "config", "config_version", applied.ConfigVersion)
	o.logAction(ctx, "config applied", actor, "", "config_version", applied.ConfigVersion)
	return res, nil
}

func (o *Ops) planResult(desired syncconf.Desired, plan admin.PlanResult) dto.PlanResult {
	changes := make([]dto.PlanChange, 0, len(plan.Changes))
	for _, c := range plan.Changes {
		changes = append(changes, dto.PlanChange{
			Verb:   changeVerb(c.Kind),
			Object: c.Object,
			Key:    c.Key,
			Text:   changeText(c),
			Risky:  c.Risk == syncconf.RiskConfirm || c.Risk == syncconf.RiskBlocked,
		})
	}
	checks := make([]dto.PlanCheck, 0, len(plan.Problems)+4)
	blocked := plan.Blocked
	for _, p := range plan.Problems {
		if p.Severity == admin.SeverityError {
			blocked = true
		}
		checks = append(checks, dto.PlanCheck{
			Severity: p.Severity,
			Code:     p.Code,
			Table:    p.Table,
			Text:     p.Message,
		})
	}
	checks = append(checks, o.synthesizeChecks(desired, plan.Problems)...)
	backfills := append([]string(nil), plan.Backfills...)
	if backfills == nil {
		backfills = []string{}
	}
	return dto.PlanResult{
		Valid:        true,
		Changes:      changes,
		Checks:       checks,
		Blocked:      blocked,
		NeedsConfirm: plan.NeedsConfirm,
		Backfills:    backfills,
		Hash:         plan.Hash,
	}
}

func changeVerb(k syncconf.ChangeKind) string {
	switch k {
	case syncconf.Add:
		return "add"
	case syncconf.Modify:
		return "set"
	case syncconf.Remove:
		return "remove"
	default:
		return string(k)
	}
}

func changeText(c syncconf.Change) string {
	switch c.Object {
	case "channel":
		return channelChangeText(c)
	case "table":
		return tableChangeText(c)
	case "route":
		return routeChangeText(c)
	}
	if c.Field != "" {
		return fmt.Sprintf("%s %s %s %s from %s to %s", c.Kind, c.Object, c.Key, c.Field, c.Old, c.New)
	}
	return fmt.Sprintf("%s %s %s", c.Kind, c.Object, c.Key)
}

func channelChangeText(c syncconf.Change) string {
	switch c.Kind {
	case syncconf.Add:
		return "new channel " + c.Key
	case syncconf.Remove:
		return "remove channel " + c.Key
	}
	switch c.Field {
	case "enabled":
		if c.New == "true" {
			return "enable channel " + c.Key
		}
		return "disable channel " + c.Key
	case "max_rows":
		oldRows, _ := strconv.Atoi(c.Old)
		newRows, _ := strconv.Atoi(c.New)
		return fmt.Sprintf("bulk batch size %s to %s rows", formatInt(oldRows), formatInt(newRows))
	case "max_bytes":
		oldBytes, _ := strconv.ParseInt(c.Old, 10, 64)
		newBytes, _ := strconv.ParseInt(c.New, 10, 64)
		return fmt.Sprintf("bulk batch size %s to %s", formatBytes(oldBytes), formatBytes(newBytes))
	case "priority":
		return fmt.Sprintf("channel %s priority %s to %s", c.Key, c.Old, c.New)
	case "reserved_workers":
		return fmt.Sprintf("reserved workers %s to %s on channel %s", c.Old, c.New, c.Key)
	default:
		return fmt.Sprintf("channel %s %s changes from %s to %s", c.Key, c.Field, c.Old, c.New)
	}
}

func tableChangeText(c syncconf.Change) string {
	switch c.Kind {
	case syncconf.Add:
		channel := displayField(c.New, "channel")
		if channel != "" {
			return fmt.Sprintf("new table %s on channel %s; backfill needed", c.Key, channel)
		}
		return fmt.Sprintf("new table %s; backfill needed", c.Key)
	case syncconf.Remove:
		return "remove table " + c.Key
	}
	switch c.Field {
	case "capture":
		return fmt.Sprintf("%s capture changes to %s; triggers are reinstalled on every spoke",
			c.Key, captureWords(c.New))
	case "channel":
		return fmt.Sprintf("move table %s from channel %s to %s", c.Key, c.Old, c.New)
	case "pk_cols":
		return fmt.Sprintf("primary key columns for %s change from %s to %s", c.Key, c.Old, c.New)
	case "owner_key":
		oldKey, newKey := c.Old, c.New
		if oldKey == "" {
			oldKey = "none"
		}
		if newKey == "" {
			newKey = "none"
		}
		return fmt.Sprintf("owner_key for %s changes from %s to %s", c.Key, oldKey, newKey)
	default:
		return fmt.Sprintf("table %s %s changes from %s to %s", c.Key, c.Field, c.Old, c.New)
	}
}

func routeChangeText(c syncconf.Change) string {
	table, from, to, ok := parseRouteChangeKey(c.Key)
	label := c.Key
	if ok {
		label = fmt.Sprintf("%s %s->%s", table, from, to)
	}
	switch c.Kind {
	case syncconf.Add:
		if ok && to == "store" {
			return fmt.Sprintf("new route for %s; backfill needed", label)
		}
		return "new route for " + label
	case syncconf.Remove:
		return "remove route for " + label
	}
	switch c.Field {
	case "enabled":
		if c.New == "true" {
			if ok && to == "store" {
				return fmt.Sprintf("enable route for %s; backfill needed", label)
			}
			return "enable route for " + label
		}
		return "disable route for " + label
	case "filter":
		return fmt.Sprintf("change filter on route for %s from %q to %q", label, c.Old, c.New)
	case "lww":
		if c.New == "true" {
			return "turn on last-write-wins for " + label
		}
		return "turn off last-write-wins for " + label
	default:
		return fmt.Sprintf("route %s %s changes from %s to %s", label, c.Field, c.Old, c.New)
	}
}

func parseRouteChangeKey(key string) (table, from, to string, ok bool) {
	colon := strings.LastIndex(key, ":")
	if colon <= 0 {
		return "", "", "", false
	}
	table = key[:colon]
	rest := key[colon+1:]
	from, to, found := strings.Cut(rest, "->")
	if !found || from == "" || to == "" {
		return "", "", "", false
	}
	return table, from, to, true
}

func displayField(display, field string) string {
	for _, part := range strings.Fields(display) {
		if v, ok := strings.CutPrefix(part, field+"="); ok {
			return v
		}
	}
	return ""
}

func captureWords(capture string) string {
	switch capture {
	case "row":
		return "per row"
	case "statement":
		return "per statement"
	default:
		return capture
	}
}

func formatInt(n int) string {
	neg := n < 0
	if neg {
		n = -n
	}
	s := strconv.Itoa(n)
	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	for i, r := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(r)
	}
	return b.String()
}

func formatBytes(n int64) string {
	const (
		kib = int64(1024)
		mib = 1024 * kib
		gib = 1024 * mib
	)
	switch {
	case n > 0 && n%gib == 0:
		return strconv.FormatInt(n/gib, 10) + " GiB"
	case n > 0 && n%mib == 0:
		return strconv.FormatInt(n/mib, 10) + " MiB"
	case n > 0 && n%kib == 0:
		return strconv.FormatInt(n/kib, 10) + " KiB"
	default:
		return strconv.FormatInt(n, 10) + " bytes"
	}
}

// synthesizeChecks adds pass lines for checks that actually ran in
// admin.CheckDesired and were clean, plus the reserved-worker capacity check.
func (o *Ops) synthesizeChecks(desired syncconf.Desired, problems []admin.Problem) []dto.PlanCheck {
	var out []dto.PlanCheck
	problem := func(code, table string) bool {
		for _, p := range problems {
			if p.Code == code && p.Table == table {
				return true
			}
		}
		return false
	}
	anyCode := func(code string) bool {
		for _, p := range problems {
			if p.Code == code {
				return true
			}
		}
		return false
	}

	if len(desired.Channels) > 0 {
		reserved := 0
		for _, ch := range desired.Channels {
			reserved += ch.ReservedWorkers
		}
		if reserved <= o.applyWorkers {
			out = append(out, dto.PlanCheck{
				Severity: "pass",
				Code:     "reserved_workers_ok",
				Text:     fmt.Sprintf("Reserved workers fit the hub: %d of %d", reserved, o.applyWorkers),
			})
		} else {
			out = append(out, dto.PlanCheck{
				Severity: "warning",
				Code:     "reserved_workers_exceed",
				Text:     fmt.Sprintf("Reserved workers exceed the hub: %d of %d", reserved, o.applyWorkers),
			})
		}
	}

	if len(desired.Tables) == 0 {
		return out
	}
	if !anyCode("fk_cross_channel") {
		out = append(out, dto.PlanCheck{
			Severity: "pass",
			Code:     "fk_same_channel_ok",
			Text:     "Related tables share a channel",
		})
	}
	allHavePK := true
	for _, t := range desired.Tables {
		if problem("table_missing", t.Table) || problem("pk_missing", t.Table) {
			allHavePK = false
			break
		}
	}
	if allHavePK {
		out = append(out, dto.PlanCheck{
			Severity: "pass",
			Code:     "pk_present_ok",
			Text:     "Every table has a primary key",
		})
	}
	for _, t := range desired.Tables {
		if t.Capture != "statement" {
			continue
		}
		if problem("table_missing", t.Table) || problem("pk_missing", t.Table) ||
			problem("statement_mode_pk_cascade", t.Table) {
			continue
		}
		table := t.Table
		out = append(out, dto.PlanCheck{
			Severity: "pass",
			Code:     "statement_pk_ok",
			Table:    table,
			Text:     fmt.Sprintf("Per statement capture needs a fixed primary key: %s ok", table),
		})
	}
	return out
}
