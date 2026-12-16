package ops

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"hubsync/internal/admin"
	"hubsync/internal/console/dto"
)

func (o *Ops) batchOps() *admin.BatchOps {
	return admin.NewBatchOps(o.pool,
		admin.WithBatchLogger(o.log),
		admin.WithBatchClock(o.clock),
	)
}

func parseBatchID(batchID string) (uuid.UUID, error) {
	id, err := uuid.Parse(batchID)
	if err != nil {
		return uuid.Nil, invalidf("invalid batch id %q", batchID)
	}
	return id, nil
}

// RetryBatch delegates to admin.BatchOps.Retry. An unknown batch is
// dto.ErrNotFound.
func (o *Ops) RetryBatch(ctx context.Context, actor, batchID string) error {
	if err := o.check(); err != nil {
		return err
	}
	id, err := parseBatchID(batchID)
	if err != nil {
		return err
	}
	if err := o.batchOps().Retry(ctx, id, actor); err != nil {
		return fmt.Errorf("retry batch %s: %w", id, mapAdminError(err))
	}
	return nil
}

// SkipBatch delegates to admin.BatchOps.Skip. It requires confirm and maps an
// unknown batch to dto.ErrNotFound.
func (o *Ops) SkipBatch(ctx context.Context, actor, batchID string, confirm bool) error {
	if err := o.check(); err != nil {
		return err
	}
	id, err := parseBatchID(batchID)
	if err != nil {
		return err
	}
	if !confirm {
		return fmt.Errorf("%w: skipping batch %s loses its data", dto.ErrConfirm, id)
	}
	if err := o.batchOps().Skip(ctx, id, actor); err != nil {
		return fmt.Errorf("skip batch %s: %w", id, mapAdminError(err))
	}
	return nil
}
