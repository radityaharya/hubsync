package ops

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/admin"
	tokenauth "hubsync/internal/auth"
	"hubsync/internal/console/dto"
	"hubsync/internal/db"
	"hubsync/internal/nodestate"
	"hubsync/internal/outbox"
	sqlfs "hubsync/sql"
)

var (
	nodeLockSQL           = sqlfs.Must("console_ops_node_lock.sql")
	nodeStatusSQL         = sqlfs.Must("console_ops_node_status.sql")
	cursorChannelsSQL     = sqlfs.Must("console_ops_cursor_channels.sql")
	storeChannelsSQL      = sqlfs.Must("console_ops_store_channels.sql")
	nodeDeleteSQL         = sqlfs.Must("console_ops_node_delete.sql")
	metaDeleteSQL         = sqlfs.Must("console_ops_meta_delete.sql")
	deleteCursorsSQL      = sqlfs.Must("console_ops_delete_cursors.sql")
	deleteBatchesSQL      = sqlfs.Must("console_ops_delete_batches.sql")
	deleteAppliedBatchSQL = sqlfs.Must("console_ops_delete_applied_batches.sql")
	deletePositionsSQL    = sqlfs.Must("console_ops_delete_positions.sql")
)

// Environment variable names read by internal/config (see collectEnvTargets).
// HUBSYNC_AGENT__TOKEN_FILE names the file holding the token; internal/config
// has no environment variable for the token value itself.
const (
	envNodeID             = "HUBSYNC_NODE_ID"
	envRole               = "HUBSYNC_ROLE"
	envDatabaseURL        = "HUBSYNC_DATABASE_URL"
	envAgentHubURL        = "HUBSYNC_AGENT__HUB_URL"
	envAgentTokenFile     = "HUBSYNC_AGENT__TOKEN_FILE" //nolint:gosec // config key name, not a credential
	envAgentTLSCAFile     = "HUBSYNC_AGENT__TLS_CA_FILE"
	envAgentPollInterval  = "HUBSYNC_AGENT__POLL_INTERVAL"
	envAgentMaxParallel   = "HUBSYNC_AGENT__MAX_PARALLEL_CHANNELS"
	envAgentMaxAttempts   = "HUBSYNC_AGENT__MAX_ATTEMPTS"
	agentPollInterval     = "5s"
	agentMaxParallelValue = "2"
	agentMaxAttemptsValue = "10"
)

func validateNewSpoke(req dto.NewSpokeRequest) (zone string, tags []string, err error) {
	if !spokeIDRE.MatchString(req.ID) {
		return "", nil, invalidf("id must match %s", spokeIDRE.String())
	}
	if req.ID == "hub" {
		return "", nil, fmt.Errorf("%w: node id %q is reserved for the hub", dto.ErrConflict, req.ID)
	}
	zone = req.Zone
	if zone == "" {
		zone = defaultZone
	}
	if !zoneRE.MatchString(zone) {
		return "", nil, invalidf("zone must match %s", zoneRE.String())
	}
	if len(req.Tags) > maxTags {
		return "", nil, invalidf("at most %d tags", maxTags)
	}
	tags = make([]string, 0, len(req.Tags))
	for _, t := range req.Tags {
		if !tagRE.MatchString(t) {
			return "", nil, invalidf("tag %q must match %s", t, tagRE.String())
		}
		tags = append(tags, t)
	}
	return zone, tags, nil
}

func resolvePublicURL(requestURL, optionURL string) string {
	for _, u := range []string{optionURL, requestURL} {
		if u = strings.TrimRight(strings.TrimSpace(u), "/"); u != "" {
			return u
		}
	}
	return placeholderPublicURL
}

func spokeChecklist() []string {
	return []string{
		"waiting for agent to connect",
		"schema matches hub",
		"initial copy from hub",
		"live changes flowing both ways",
	}
}

// CreateSpoke registers a store node, generates its API token once and stores
// its console metadata in hs_meta key node_meta:<id>.
func (o *Ops) CreateSpoke(ctx context.Context, actor string, req dto.NewSpokeRequest, publicURL string) (dto.NewSpokeResult, error) {
	if err := o.check(); err != nil {
		return dto.NewSpokeResult{}, err
	}
	zone, tags, err := validateNewSpoke(req)
	if err != nil {
		return dto.NewSpokeResult{}, err
	}
	token, err := admin.RegisterNode(ctx, o.pool, req.ID, "store", o.rand)
	if err != nil {
		return dto.NewSpokeResult{}, fmt.Errorf("create spoke %q: %w", req.ID, mapAdminError(err))
	}
	if err := putNodeMeta(ctx, o.pool, req.ID, nodeMeta{Zone: zone, Tags: tags}); err != nil {
		return dto.NewSpokeResult{}, fmt.Errorf("create spoke %q: %w", req.ID, err)
	}
	o.audit(ctx, actor, "spoke.create", req.ID)
	o.logAction(ctx, "spoke created", actor, req.ID)
	return dto.NewSpokeResult{
		ID:        req.ID,
		Token:     token,
		Install:   buildInstallSnippets(req.ID, token, resolvePublicURL(publicURL, o.publicURL)),
		Checklist: spokeChecklist(),
	}, nil
}

func buildInstallSnippets(id, token, publicURL string) dto.InstallSnippets {
	return dto.InstallSnippets{
		Docker:  dockerSnippet(id, token, publicURL),
		Systemd: systemdSnippet(id, token, publicURL),
		Windows: windowsSnippet(id, token, publicURL),
	}
}

func dockerSnippet(id, token, publicURL string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Save the token shown once; internal/config reads the file named by\n")
	fmt.Fprintf(&b, "# agent.token_file (there is no env var for the token value).\n")
	fmt.Fprintf(&b, "umask 077\n")
	fmt.Fprintf(&b, "mkdir -p /etc/hubsync\n")
	fmt.Fprintf(&b, "printf '%%s\\n' '%s' > /etc/hubsync/token\n", token)
	fmt.Fprintf(&b, "chmod 0400 /etc/hubsync/token\n\n")
	fmt.Fprintf(&b, "# optional private CA: add -e %s=/etc/hubsync/ca.pem -v /etc/hubsync/ca.pem:/etc/hubsync/ca.pem:ro before hubsync:latest\n", envAgentTLSCAFile)
	fmt.Fprintf(&b, "docker run -d --name hubsync-%s --restart unless-stopped \\\n", id)
	fmt.Fprintf(&b, "  -v /etc/hubsync/token:/etc/hubsync/token:ro \\\n")
	fmt.Fprintf(&b, "  -e %s=%s \\\n", envNodeID, id)
	fmt.Fprintf(&b, "  -e %s=agent \\\n", envRole)
	fmt.Fprintf(&b, "  -e %s=%s \\\n", envDatabaseURL, placeholderDSN)
	fmt.Fprintf(&b, "  -e %s=%s \\\n", envAgentHubURL, publicURL)
	fmt.Fprintf(&b, "  -e %s=/etc/hubsync/token \\\n", envAgentTokenFile)
	fmt.Fprintf(&b, "  -e %s=%s \\\n", envAgentPollInterval, agentPollInterval)
	fmt.Fprintf(&b, "  -e %s=%s \\\n", envAgentMaxParallel, agentMaxParallelValue)
	fmt.Fprintf(&b, "  -e %s=%s \\\n", envAgentMaxAttempts, agentMaxAttemptsValue)
	fmt.Fprintf(&b, "  hubsync:latest agent\n")
	return b.String()
}

func systemdSnippet(id, token, publicURL string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Save the token shown once; internal/config reads the file named by\n")
	fmt.Fprintf(&b, "# agent.token_file (there is no env var for the token value).\n")
	fmt.Fprintf(&b, "install -d -m 0755 /etc/hubsync\n")
	fmt.Fprintf(&b, "umask 077\n")
	fmt.Fprintf(&b, "printf '%%s\\n' '%s' > /etc/hubsync/token\n", token)
	fmt.Fprintf(&b, "chmod 0400 /etc/hubsync/token\n\n")
	fmt.Fprintf(&b, "# /etc/systemd/system/hubsync-%s.service\n", id)
	fmt.Fprintf(&b, "[Unit]\n")
	fmt.Fprintf(&b, "Description=Hubsync agent %s\n", id)
	fmt.Fprintf(&b, "After=network-online.target\n")
	fmt.Fprintf(&b, "Wants=network-online.target\n\n")
	fmt.Fprintf(&b, "[Service]\n")
	fmt.Fprintf(&b, "Environment=%s=%s\n", envNodeID, id)
	fmt.Fprintf(&b, "Environment=%s=agent\n", envRole)
	fmt.Fprintf(&b, "Environment=%s=%s\n", envDatabaseURL, placeholderDSN)
	fmt.Fprintf(&b, "Environment=%s=%s\n", envAgentHubURL, publicURL)
	fmt.Fprintf(&b, "Environment=%s=/etc/hubsync/token\n", envAgentTokenFile)
	fmt.Fprintf(&b, "Environment=%s=%s\n", envAgentPollInterval, agentPollInterval)
	fmt.Fprintf(&b, "Environment=%s=%s\n", envAgentMaxParallel, agentMaxParallelValue)
	fmt.Fprintf(&b, "Environment=%s=%s\n", envAgentMaxAttempts, agentMaxAttemptsValue)
	fmt.Fprintf(&b, "# optional private CA: Environment=%s=/etc/hubsync/ca.pem\n", envAgentTLSCAFile)
	fmt.Fprintf(&b, "ExecStart=/usr/local/bin/hubsync agent\n")
	fmt.Fprintf(&b, "Restart=always\n")
	fmt.Fprintf(&b, "RestartSec=5\n\n")
	fmt.Fprintf(&b, "[Install]\n")
	fmt.Fprintf(&b, "WantedBy=multi-user.target\n")
	return b.String()
}

func windowsSnippet(id, token, publicURL string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Save the token shown once; internal/config reads the file named by\n")
	fmt.Fprintf(&b, "# agent.token_file (there is no env var for the token value).\n")
	fmt.Fprintf(&b, "New-Item -ItemType Directory -Force C:\\ProgramData\\hubsync | Out-Null\n")
	fmt.Fprintf(&b, "Set-Content -NoNewline -Path C:\\ProgramData\\hubsync\\token -Value '%s'\n", token)
	fmt.Fprintf(&b, "icacls C:\\ProgramData\\hubsync\\token /inheritance:r /grant:r \"$env:USERNAME:(R)\"\n\n")
	fmt.Fprintf(&b, "$env:%s = \"%s\"\n", envNodeID, id)
	fmt.Fprintf(&b, "$env:%s = \"agent\"\n", envRole)
	fmt.Fprintf(&b, "$env:%s = \"%s\"\n", envDatabaseURL, placeholderDSN)
	fmt.Fprintf(&b, "$env:%s = \"%s\"\n", envAgentHubURL, publicURL)
	fmt.Fprintf(&b, "$env:%s = \"C:\\ProgramData\\hubsync\\token\"\n", envAgentTokenFile)
	fmt.Fprintf(&b, "$env:%s = \"%s\"\n", envAgentPollInterval, agentPollInterval)
	fmt.Fprintf(&b, "$env:%s = \"%s\"\n", envAgentMaxParallel, agentMaxParallelValue)
	fmt.Fprintf(&b, "$env:%s = \"%s\"\n", envAgentMaxAttempts, agentMaxAttemptsValue)
	fmt.Fprintf(&b, "# optional private CA: $env:%s = \"C:\\ProgramData\\hubsync\\ca.pem\"\n", envAgentTLSCAFile)
	fmt.Fprintf(&b, "hubsync.exe agent\n")
	return b.String()
}

func lockStoreNode(ctx context.Context, tx pgx.Tx, id string) (string, error) {
	var group, status string
	err := tx.QueryRow(ctx, nodeLockSQL, id).Scan(&group, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("%w: node %q", dto.ErrNotFound, id)
	}
	if err != nil {
		return "", fmt.Errorf("lock hs_node %q: %w", id, err)
	}
	if group == "hub" || id == "hub" {
		return "", fmt.Errorf("%w: node %q is the hub", dto.ErrConflict, id)
	}
	return status, nil
}

func checkSpokeID(id string) error {
	if id == "" {
		return invalidf("node id is required")
	}
	if id == "hub" {
		return fmt.Errorf("%w: node %q is the hub", dto.ErrConflict, id)
	}
	return nil
}

// PauseSpoke sets a store node's status to disabled through the node state
// machine.
func (o *Ops) PauseSpoke(ctx context.Context, actor, id string) error {
	if err := o.check(); err != nil {
		return err
	}
	if err := checkSpokeID(id); err != nil {
		return err
	}
	err := db.InTx(ctx, o.pool, func(tx pgx.Tx) error {
		status, err := lockStoreNode(ctx, tx, id)
		if err != nil {
			return err
		}
		from, err := nodestate.Parse(status)
		if err != nil {
			return fmt.Errorf("%w: node %q has %v", dto.ErrConflict, id, err)
		}
		if err := nodestate.Transition(from, nodestate.Disabled); err != nil {
			return fmt.Errorf("%w: cannot pause node %q from state %q: %v",
				dto.ErrConflict, id, status, err)
		}
		if _, err := tx.Exec(ctx, nodeStatusSQL, id, string(nodestate.Disabled)); err != nil {
			return fmt.Errorf("set status disabled: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("pause spoke %q: %w", id, err)
	}
	o.audit(ctx, actor, "spoke.pause", id)
	o.logAction(ctx, "spoke paused", actor, id)
	return nil
}

// ResumeSpoke leaves disabled through the node state machine: active when it
// has cursors and no delivery gap on any cursor channel or enabled store-routed
// channel, otherwise needs_load so its next /hello loads. A gap behind purged
// outbox history always selects needs_load.
func (o *Ops) ResumeSpoke(ctx context.Context, actor, id string) error {
	if err := o.check(); err != nil {
		return err
	}
	if err := checkSpokeID(id); err != nil {
		return err
	}
	err := db.InTx(ctx, o.pool, func(tx pgx.Tx) error {
		status, err := lockStoreNode(ctx, tx, id)
		if err != nil {
			return err
		}
		from, err := nodestate.Parse(status)
		if err != nil {
			return fmt.Errorf("%w: node %q has %v", dto.ErrConflict, id, err)
		}
		target, err := resumeTarget(ctx, tx, id)
		if err != nil {
			return err
		}
		if err := nodestate.Transition(from, target); err != nil {
			return fmt.Errorf("%w: cannot resume node %q from state %q to %q: %v",
				dto.ErrConflict, id, status, target, err)
		}
		if _, err := tx.Exec(ctx, nodeStatusSQL, id, string(target)); err != nil {
			return fmt.Errorf("set status %s: %w", target, err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("resume spoke %q: %w", id, err)
	}
	o.audit(ctx, actor, "spoke.resume", id)
	o.logAction(ctx, "spoke resumed", actor, id)
	return nil
}

func resumeTarget(ctx context.Context, tx pgx.Tx, id string) (nodestate.State, error) {
	cursorChannels, err := readChannels(ctx, tx, "hs_cursor", cursorChannelsSQL, id)
	if err != nil {
		return "", err
	}
	if len(cursorChannels) == 0 {
		return nodestate.NeedsLoad, nil
	}
	storeChannels, err := readChannels(ctx, tx, "store-routed", storeChannelsSQL)
	if err != nil {
		return "", err
	}
	channels := unionSorted(cursorChannels, storeChannels)
	for _, channel := range channels {
		gap, err := outbox.ReadGap(ctx, tx, id, channel)
		if err != nil {
			return "", fmt.Errorf("gap check for channel %s: %w", channel, err)
		}
		if gap.Gapped() {
			return nodestate.NeedsLoad, nil
		}
	}
	return nodestate.Active, nil
}

func readChannels(ctx context.Context, tx pgx.Tx, kind, query string, args ...any) ([]string, error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read %s channels: %w", kind, err)
	}
	defer rows.Close()
	var channels []string
	for rows.Next() {
		var channel string
		if err := rows.Scan(&channel); err != nil {
			return nil, fmt.Errorf("scan %s channel: %w", kind, err)
		}
		channels = append(channels, channel)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read %s channels: %w", kind, err)
	}
	return channels, nil
}

func unionSorted(a, b []string) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, s := range a {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	for _, s := range b {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	slices.Sort(out)
	return out
}

// ReloadSpoke delegates to admin.ReloadNode.
func (o *Ops) ReloadSpoke(ctx context.Context, actor, id string) error {
	if err := o.check(); err != nil {
		return err
	}
	if err := checkSpokeID(id); err != nil {
		return err
	}
	if err := admin.ReloadNode(ctx, o.pool, id); err != nil {
		return fmt.Errorf("reload spoke %q: %w", id, mapAdminError(err))
	}
	o.audit(ctx, actor, "spoke.reload", id)
	o.logAction(ctx, "spoke reload requested", actor, id)
	return nil
}

// RotateToken delegates to admin.RotateToken with the configured grace and
// returns the new token once.
func (o *Ops) RotateToken(ctx context.Context, actor, id string) (dto.RotateResult, error) {
	if err := o.check(); err != nil {
		return dto.RotateResult{}, err
	}
	if err := checkSpokeID(id); err != nil {
		return dto.RotateResult{}, err
	}
	res, err := admin.RotateToken(ctx, o.pool, admin.RotateTokenOptions{
		NodeID: id,
		Grace:  o.tokenGrace,
		Clock:  o.clock,
		Rand:   o.rand,
	})
	if err != nil {
		return dto.RotateResult{}, fmt.Errorf("rotate token for %q: %w", id, mapAdminError(err))
	}
	var prev *time.Time
	if !res.PreviousExpires.IsZero() {
		t := res.PreviousExpires.UTC()
		prev = &t
	}
	o.audit(ctx, actor, "node.token.rotate", id)
	o.logAction(ctx, "spoke token rotated", actor, id)
	return dto.RotateResult{Token: res.Token, PreviousValidUntil: prev}, nil
}

// RemoveSpoke deletes the hub-side state of a store node in one transaction.
// It refuses the hub and nodes that are loading, and requires confirm.
func (o *Ops) RemoveSpoke(ctx context.Context, actor, id string, confirm bool) error {
	if err := o.check(); err != nil {
		return err
	}
	if err := checkSpokeID(id); err != nil {
		return err
	}
	if !confirm {
		return fmt.Errorf("%w: removing spoke %q deletes its hub-side state", dto.ErrConfirm, id)
	}
	err := db.InTx(ctx, o.pool, func(tx pgx.Tx) error {
		status, err := lockStoreNode(ctx, tx, id)
		if err != nil {
			return err
		}
		from, err := nodestate.Parse(status)
		if err != nil {
			return fmt.Errorf("%w: node %q has %v", dto.ErrConflict, id, err)
		}
		if err := nodestate.Transition(from, nodestate.Decommissioned); err != nil {
			return fmt.Errorf("%w: cannot remove node %q from state %q: %v",
				dto.ErrConflict, id, status, err)
		}
		if _, err := tx.Exec(ctx, deleteCursorsSQL, id); err != nil {
			return fmt.Errorf("delete hs_cursor: %w", err)
		}
		if _, err := tx.Exec(ctx, deleteBatchesSQL, id); err != nil {
			return fmt.Errorf("delete hs_batch: %w", err)
		}
		if _, err := tx.Exec(ctx, deleteAppliedBatchSQL, id); err != nil {
			return fmt.Errorf("delete hs_applied_batch: %w", err)
		}
		if _, err := tx.Exec(ctx, deletePositionsSQL, id); err != nil {
			return fmt.Errorf("delete hs_peer_position: %w", err)
		}
		for _, key := range []string{
			nodeMetaKey(id),
			tokenauth.PrevKey(id),
			tokenauth.RotatedKey(id),
			tokenauth.LastUsedKey(id),
			"telemetry:" + id,
			"agent_version:" + id,
			"push_error:" + id,
			"push_skipped:" + id,
			"epoch_floor:" + id,
		} {
			if _, err := tx.Exec(ctx, metaDeleteSQL, key); err != nil {
				return fmt.Errorf("delete %s: %w", key, err)
			}
		}
		if _, err := tx.Exec(ctx, nodeDeleteSQL, id); err != nil {
			return fmt.Errorf("delete hs_node: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("remove spoke %q: %w", id, err)
	}
	o.audit(ctx, actor, "spoke.remove", id)
	o.logAction(ctx, "spoke removed", actor, id)
	return nil
}
