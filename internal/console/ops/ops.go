// Package ops implements the write side of the web console and the config
// editor backend. Every change delegates to internal/admin so the console and
// the CLI share one code path (D-026).
package ops

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/db"
	"hubsync/internal/logaudit"
	"hubsync/internal/logging"
	sqlfs "hubsync/sql"
)

const (
	defaultZone     = "default"
	defaultAppliers = 16
	maxTags         = 10

	nodeMetaPrefix       = "node_meta:"
	configAppliedByKey   = "config_applied_by"
	configAppliedAtKey   = "config_applied_at"
	placeholderPublicURL = "https://HUB_HOST:8443"
	placeholderDSN       = "postgres://USER:PASSWORD@HOST/DB" //nolint:gosec // documentation placeholder, not a credential
)

var (
	spokeIDRE = regexp.MustCompile(`^[a-z][a-z0-9-]{1,40}$`)
	zoneRE    = regexp.MustCompile(`^[a-z0-9-]{1,30}$`)
	tagRE     = regexp.MustCompile(`^[a-z0-9-]{1,20}$`)

	metaUpsertSQL = sqlfs.Must("console_ops_meta_upsert.sql")
)

// Options configures Ops. Nil fields and zero ApplyWorkers select production
// defaults; TokenGrace is taken literally, so zero revokes the previous token
// immediately (production passes the validated hub.token_grace, default 24h).
type Options struct {
	Clock     clock.Clock
	Rand      io.Reader
	Log       *slog.Logger
	PublicURL string
	// TokenGrace is the previous-token grace passed to RotateToken.
	TokenGrace time.Duration
	// ApplyWorkers is the hub's apply_worker count shown by the plan check
	// "Reserved workers fit the hub". Zero selects the default of 16.
	ApplyWorkers int
	// MaxOutboxAge is the hub's max_outbox_age passed to admin plan/apply
	// for the channel-remove backlog check. Zero selects admin's default of 7d.
	MaxOutboxAge time.Duration
}

// Ops implements dto.Writer and the config reads of dto.Reader.
type Ops struct {
	pool         *pgxpool.Pool
	clock        clock.Clock
	rand         io.Reader
	log          *slog.Logger
	publicURL    string
	tokenGrace   time.Duration
	applyWorkers int
	maxOutboxAge time.Duration
}

var (
	_ dto.Writer = (*Ops)(nil)
	_ interface {
		Config(context.Context) (dto.ConfigState, error)
	} = (*Ops)(nil)
)

// New returns an Ops using pool and o, filling unset options with defaults.
func New(pool *pgxpool.Pool, o Options) *Ops {
	op := &Ops{
		pool:         pool,
		clock:        o.Clock,
		rand:         o.Rand,
		log:          o.Log,
		publicURL:    o.PublicURL,
		tokenGrace:   o.TokenGrace,
		applyWorkers: o.ApplyWorkers,
		maxOutboxAge: o.MaxOutboxAge,
	}
	if op.clock == nil {
		op.clock = clock.Real{}
	}
	if op.rand == nil {
		op.rand = rand.Reader
	}
	if op.log == nil {
		op.log = slog.Default()
	}
	if op.applyWorkers <= 0 {
		op.applyWorkers = defaultAppliers
	}
	return op
}

func (o *Ops) check() error {
	if o == nil || o.pool == nil {
		return errors.New("console ops: nil pool")
	}
	return nil
}

func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", dto.ErrInvalid, fmt.Sprintf(format, args...))
}

// mapAdminError translates admin sentinels to the console DTO sentinels while
// keeping the original error in the chain for errors.Is and diagnostics.
func mapAdminError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, admin.ErrNodeNotFound), errors.Is(err, admin.ErrBatchNotFound):
		return fmt.Errorf("%w: %w", dto.ErrNotFound, err)
	case errors.Is(err, admin.ErrNeedsConfirm):
		return fmt.Errorf("%w: %w", dto.ErrConfirm, err)
	case errors.Is(err, admin.ErrNodeExists),
		errors.Is(err, admin.ErrReloadHub),
		errors.Is(err, admin.ErrTokenHubNode),
		errors.Is(err, admin.ErrTokenNoHash),
		errors.Is(err, admin.ErrBlocked),
		errors.Is(err, admin.ErrPlanErrors),
		errors.Is(err, admin.ErrBatchNotFailed):
		return fmt.Errorf("%w: %w", dto.ErrConflict, err)
	default:
		return err
	}
}

func (o *Ops) audit(ctx context.Context, actor, action, target string, extra ...any) {
	logaudit.Log(ctx, o.log, actor, action, target, extra...)
}

func (o *Ops) logAction(ctx context.Context, msg, actor, nodeID string, extra ...any) {
	attrs := make([]any, 0, 4+len(extra))
	attrs = append(attrs, "by", actor)
	if nodeID != "" {
		attrs = append(attrs, logging.KeyNodeID, nodeID)
	}
	attrs = append(attrs, extra...)
	o.log.InfoContext(ctx, msg, attrs...)
}

type nodeMeta struct {
	Zone string   `json:"zone"`
	Tags []string `json:"tags"`
}

func nodeMetaKey(nodeID string) string {
	return nodeMetaPrefix + nodeID
}

func writeMeta(ctx context.Context, tx pgx.Tx, key, value string) error {
	if _, err := tx.Exec(ctx, metaUpsertSQL, key, value); err != nil {
		return fmt.Errorf("write hs_meta %s: %w", key, err)
	}
	return nil
}

func putNodeMeta(ctx context.Context, pool *pgxpool.Pool, nodeID string, meta nodeMeta) error {
	if meta.Tags == nil {
		meta.Tags = []string{}
	}
	b, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("encode node metadata: %w", err)
	}
	err = db.InTx(ctx, pool, func(tx pgx.Tx) error {
		return writeMeta(ctx, tx, nodeMetaKey(nodeID), string(b))
	})
	if err != nil {
		return fmt.Errorf("write node metadata: %w", err)
	}
	return nil
}
