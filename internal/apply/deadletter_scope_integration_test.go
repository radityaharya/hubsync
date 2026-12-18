//go:build integration

package apply_test

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
	"hubsync/internal/db"
)

func setupRoleApplier(t *testing.T, pool *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	role := "dl_applier_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	roleIdent := pgx.Identifier{role}.Sanitize()
	mustExec(t, pool, `CREATE ROLE `+roleIdent)
	rolePool, err := newRolePool(ctx, pool, roleIdent)
	if err != nil {
		_, _ = pool.Exec(context.Background(), `DROP ROLE `+roleIdent)
		t.Fatalf("role pool: %v", err)
	}
	t.Cleanup(func() {
		rolePool.Close()
		_, _ = pool.Exec(context.Background(), `DROP OWNED BY `+roleIdent+` CASCADE`)
		_, _ = pool.Exec(context.Background(), `DROP ROLE `+roleIdent)
	})
	for _, stmt := range []string{
		`GRANT USAGE ON SCHEMA app TO ` + roleIdent,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA app TO ` + roleIdent,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO ` + roleIdent,
		`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO ` + roleIdent,
	} {
		mustExec(t, pool, stmt)
	}
	return rolePool
}

// TestApply_DeadLetterIgnoresTempTableConstraints reproduces an applier
// failure when dead-letter bisection forced every deferrable constraint in the
// database IMMEDIATE: another session's temporary table (pg_temp_N) made SET
// CONSTRAINTS fail with permission denied, aborting the whole dead-letter
// apply.
func TestApply_DeadLetterIgnoresTempTableConstraints(t *testing.T) {
	pool := setupDeadLetterCheckDB(t)
	setOnRowErrorMode(t, pool, "dead_letter")
	ctx := context.Background()

	// Another session's temporary table with deferrable constraints. Held on a
	// separate connection from the postgres pool for the duration of the apply.
	stray, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire stray connection: %v", err)
	}
	defer stray.Release()
	if _, err := stray.Exec(ctx, `CREATE TEMP TABLE stray_parent (id int PRIMARY KEY)`); err != nil {
		t.Fatalf("create stray parent: %v", err)
	}
	if _, err := stray.Exec(ctx, `CREATE TEMP TABLE stray_child (
		id int PRIMARY KEY,
		pid int REFERENCES stray_parent(id) DEFERRABLE INITIALLY DEFERRED,
		u int UNIQUE DEFERRABLE INITIALLY DEFERRED
	)`); err != nil {
		t.Fatalf("create stray child: %v", err)
	}

	rolePool := setupRoleApplier(t, pool)
	a := newApplier(t, rolePool)
	body := deadLetterCheckBody(t, uuid.New(), 4, func(c int) bool { return c == 2 })
	res, err := applyBatch(t, a, body)
	if err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v), want (%q, nil)", res, err, apply.Applied)
	}
	if got := a.LastDeadLettered(); got != 1 {
		t.Fatalf("LastDeadLettered = %d, want 1 (dead letters: %+v)", got, readDeadLetters(t, pool))
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_parent`); got != 3 {
		t.Fatalf("app.dl_parent rows = %d, want 3", got)
	}
	dls := readDeadLetters(t, pool)
	if len(dls) != 1 || dls[0].CommitNo != 2 || !strings.Contains(dls[0].Error, "23514") {
		t.Fatalf("dead letters = %+v, want one 23514 row for commit 2", dls)
	}
}

// TestApply_DeadLetterIgnoresInaccessibleSchemaConstraints reproduces the same
// permission failure for a deferrable constraint in an unrelated schema the
// non-superuser applier role has no USAGE on.
func TestApply_DeadLetterIgnoresInaccessibleSchemaConstraints(t *testing.T) {
	pool := setupDeadLetterCheckDB(t)
	setOnRowErrorMode(t, pool, "dead_letter")

	// A deferrable constraint in a schema the applier role has no USAGE on.
	mustExec(t, pool, `CREATE SCHEMA unrelated_schema`)
	mustExec(t, pool, `REVOKE ALL ON SCHEMA unrelated_schema FROM PUBLIC`)
	mustExec(t, pool, `CREATE TABLE unrelated_schema.t (
		id int PRIMARY KEY,
		u int UNIQUE DEFERRABLE INITIALLY DEFERRED
	)`)

	rolePool := setupRoleApplier(t, pool)
	a := newApplier(t, rolePool)
	body := deadLetterCheckBody(t, uuid.New(), 4, func(c int) bool { return c == 2 })
	res, err := applyBatch(t, a, body)
	if err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v), want (%q, nil)", res, err, apply.Applied)
	}
	if got := a.LastDeadLettered(); got != 1 {
		t.Fatalf("LastDeadLettered = %d, want 1 (dead letters: %+v)", got, readDeadLetters(t, pool))
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_parent`); got != 3 {
		t.Fatalf("app.dl_parent rows = %d, want 3", got)
	}
	dls := readDeadLetters(t, pool)
	if len(dls) != 1 || dls[0].CommitNo != 2 || !strings.Contains(dls[0].Error, "23514") {
		t.Fatalf("dead letters = %+v, want one 23514 row for commit 2", dls)
	}
}

// TestApply_DeadLetterAttributesDeferredFKUnderApplierRole proves deferred
// foreign-key attribution works under a non-superuser applier role: the
// violating transaction is dead-lettered as 23503 while every other
// transaction in the batch applies and is not dead-lettered.
func TestApply_DeadLetterAttributesDeferredFKUnderApplierRole(t *testing.T) {
	pool := setupDeadLetterCheckDB(t)
	setOnRowErrorMode(t, pool, "dead_letter")
	mustExec(t, pool, `CREATE TABLE app.dl_deferred_child (
		id int PRIMARY KEY,
		parent_id int NOT NULL REFERENCES app.dl_parent(id) DEFERRABLE INITIALLY DEFERRED
	)`)
	registerTable(t, pool, "app.dl_deferred_child", "trading", "id")

	rolePool := setupRoleApplier(t, pool)
	a := newApplier(t, rolePool)

	const txns = 4
	rows := make([]batchRow, 0, txns*2)
	for c := 1; c <= txns; c++ {
		parentID := c
		if c == 2 {
			parentID = 9999 // missing parent; constraint is INITIALLY DEFERRED
		}
		rows = append(rows,
			batchRow{
				c: int64(c), seq: 1, table: "app.dl_parent", op: "I",
				pk:  `{"id":` + itoa(c) + `}`,
				row: `{"id":` + itoa(c) + `,"v":"p` + itoa(c) + `"}`,
			},
			batchRow{
				c: int64(c), seq: 2, table: "app.dl_deferred_child", op: "I",
				pk:  `{"id":` + itoa(c) + `}`,
				row: `{"id":` + itoa(c) + `,"parent_id":` + itoa(parentID) + `}`,
			},
		)
	}
	body := encodeBatch(t, header(uuid.New(), 0, txns, txns, len(rows)), rows...)
	res, err := applyBatch(t, a, body)
	if err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v), want (%q, nil)", res, err, apply.Applied)
	}
	if a.LastPath() != "dead_letter" {
		t.Fatalf("LastPath = %q, want dead_letter", a.LastPath())
	}
	if got := a.LastDeadLettered(); got != 1 {
		t.Fatalf("LastDeadLettered = %d, want 1 (dead letters: %+v)", got, readDeadLetters(t, pool))
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_parent`); got != txns-1 {
		t.Fatalf("app.dl_parent rows = %d, want %d", got, txns-1)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_deferred_child`); got != txns-1 {
		t.Fatalf("app.dl_deferred_child rows = %d, want %d", got, txns-1)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_parent WHERE id = 2`); got != 0 {
		t.Fatalf("dead-lettered parent id=2 rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_deferred_child WHERE id = 2`); got != 0 {
		t.Fatalf("dead-lettered child id=2 rows = %d, want 0", got)
	}
	dls := readDeadLetters(t, pool)
	if len(dls) != 1 {
		t.Fatalf("hs_dead_letter rows = %d, want 1: %+v", len(dls), dls)
	}
	if dls[0].CommitNo != 2 || len(dls[0].Wire) != 2 {
		t.Fatalf("dead letter = commit %d rows %d, want commit 2 with 2 rows", dls[0].CommitNo, len(dls[0].Wire))
	}
	if !strings.Contains(dls[0].Error, "23503") {
		t.Fatalf("dead letter error = %q, want 23503", dls[0].Error)
	}
}

func itoa(n int) string {
	return strconv.Itoa(n)
}

func newRolePool(ctx context.Context, base *pgxpool.Pool, roleIdent string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(base.Config().ConnString())
	if err != nil {
		return nil, err
	}
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if _, err := conn.Exec(ctx, `SET ROLE `+roleIdent); err != nil {
			return err
		}
		return db.CreateStage(ctx, conn)
	}
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := p.Ping(ctx); err != nil {
		p.Close()
		return nil, err
	}
	return p, nil
}
