//go:build integration

package capture_test

import (
	"context"
	"strings"
	"testing"

	"hubsync/internal/testutil"
)

// TestStatementModeCascadeOnUpdateForeignKey records the PostgreSQL semantics
// behind admin plan's statement_mode_pk_cascade check. An ON UPDATE CASCADE
// foreign key fires an UPDATE statement on the referencing child table when
// the referenced parent key changes; the direction that can change a
// statement-mode primary key is therefore an outgoing cascade whose referencing
// columns overlap the child's primary key.
func TestStatementModeCascadeOnUpdateForeignKey(t *testing.T) {
	t.Run("child primary-key column cascade raises and rolls back", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE CASCADE DEFERRABLE INITIALLY IMMEDIATE,
			   line_no int NOT NULL,
			   qty int NOT NULL,
			   PRIMARY KEY (parent_id, line_no)
			 )`, "parent_id", "line_no")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (1, 10, 5)`)
		clearCapture(t, pool)

		_, err := pool.Exec(ctx, `UPDATE public.parent SET id = 2 WHERE id = 1`)
		if err == nil || !strings.Contains(err.Error(), "primary key of public.child cannot change in statement mode") {
			t.Fatalf("parent key update err = %v, want statement-mode primary key exception", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.parent WHERE id = 1`); n != 1 {
			t.Errorf("parent row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE parent_id = 1 AND line_no = 10`); n != 1 {
			t.Errorf("child row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
			t.Errorf("hs_outbox rows after rollback = %d, want 0", n)
		}
	})

	t.Run("child non-key column cascade is captured as an update", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   id int PRIMARY KEY,
			   parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE CASCADE DEFERRABLE INITIALLY IMMEDIATE,
			   qty int NOT NULL
			 )`, "id")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (10, 1, 5)`)
		clearCapture(t, pool)

		if _, err := pool.Exec(ctx, `UPDATE public.parent SET id = 2 WHERE id = 1`); err != nil {
			t.Fatalf("parent key update with non-key cascade: %v", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE id = 10 AND parent_id = 2`); n != 1 {
			t.Fatalf("cascaded child rows = %d, want 1 with parent_id 2", n)
		}
		rows := captureOutboxRows(t, pool, "public.child")
		if len(rows) != 1 {
			t.Fatalf("captured outbox rows = %d (%+v), want 1 update", len(rows), rows)
		}
		if rows[0].Op != "U" {
			t.Errorf("captured op = %q, want U", rows[0].Op)
		}
		if got := canonJSON(t, rows[0].PK); got != `{"id":10}` {
			t.Errorf("captured pk = %s, want unchanged key", got)
		}
		if got := canonJSON(t, rows[0].RowData); got != `{"id":10,"parent_id":2,"qty":5}` {
			t.Errorf("captured row_data = %s, want updated parent_id", got)
		}
	})

	t.Run("incoming cascade on statement-mode parent raises from parent trigger", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		createSyncedTable(t, pool, "public.parent", tradingChannel, "statement",
			`CREATE TABLE public.parent (id int PRIMARY KEY)`, "id")
		mustExec(t, pool, `CREATE TABLE public.child (
		   id int PRIMARY KEY,
		   parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE CASCADE DEFERRABLE INITIALLY IMMEDIATE
		 )`)
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (10, 1)`)
		clearCapture(t, pool)

		_, err := pool.Exec(ctx, `UPDATE public.parent SET id = 2 WHERE id = 1`)
		if err == nil || !strings.Contains(err.Error(), "primary key of public.parent cannot change in statement mode") {
			t.Fatalf("parent key update err = %v, want statement-mode primary key exception", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE parent_id = 1`); n != 1 {
			t.Errorf("child rows after rollback = %d, want 1 with parent_id 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
			t.Errorf("hs_outbox rows after rollback = %d, want 0", n)
		}
	})
}
