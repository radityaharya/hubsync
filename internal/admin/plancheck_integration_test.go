//go:build integration

package admin_test

import (
	"context"
	"errors"
	"os"
	"sort"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

func plancheckExec(t *testing.T, pool *pgxpool.Pool, query string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func plancheckLoadSQL(t *testing.T, pool *pgxpool.Pool, path string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	ctx := context.Background()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire connection: %v", err)
	}
	defer conn.Release()
	if _, err := conn.Conn().PgConn().Exec(ctx, string(raw)).ReadAll(); err != nil {
		t.Fatalf("exec %s: %v", path, err)
	}
}

func plancheckDesired(t *testing.T, yaml string) syncconf.Desired {
	t.Helper()
	f, err := syncconf.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("syncconf.Parse: %v", err)
	}
	return f.Normalize()
}

type wantProblem struct {
	severity string
	code     string
	table    string
	contains []string
}

func assertProblems(t *testing.T, got []admin.Problem, want []wantProblem) {
	t.Helper()
	if len(got) != len(want) {
		var lines []string
		for _, p := range got {
			lines = append(lines, p.String())
		}
		t.Fatalf("problems = %d (%s), want %d", len(got), strings.Join(lines, " | "), len(want))
	}
	used := make([]bool, len(got))
	for _, w := range want {
		var found bool
		for i, p := range got {
			if used[i] {
				continue
			}
			if p.Severity != w.severity || p.Code != w.code || p.Table != w.table {
				continue
			}
			ok := true
			for _, sub := range w.contains {
				if !strings.Contains(p.Message, sub) {
					ok = false
					break
				}
			}
			if !ok {
				continue
			}
			used[i] = true
			found = true
			break
		}
		if !found {
			t.Errorf("missing problem severity=%s table=%s code=%s contains=%q; got: %+v",
				w.severity, w.table, w.code, w.contains, got)
		}
	}
}

func TestM2Plancheck_CheckDesired(t *testing.T) {
	tests := []struct {
		name       string
		ddl        string
		yaml       string
		minVersion int
		want       []wantProblem
	}{
		{
			name: "missing table",
			yaml: `version: 1
channels:
  c: {}
tables:
  public.missing:
    channel: c
routes:
  - tables: [public.missing]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityError, code: "table_missing", table: "public.missing", contains: []string{"does not exist"}},
			},
		},
		{
			name: "partitioned table",
			ddl:  `CREATE TABLE public.parted (id int PRIMARY KEY) PARTITION BY RANGE (id)`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parted:
    channel: c
routes:
  - tables: [public.parted]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityError, code: "table_partitioned", table: "public.parted", contains: []string{"partition"}},
			},
		},
		{
			name: "no primary key",
			ddl:  `CREATE TABLE public.nopk (id int, name text)`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.nopk:
    channel: c
routes:
  - tables: [public.nopk]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityError, code: "pk_missing", table: "public.nopk", contains: []string{"primary key"}},
			},
		},
		{
			name: "wide primary key warning",
			ddl:  `CREATE TABLE public.wide (c1 int, c2 int, c3 int, c4 int, c5 int, c6 int, c7 int, c8 int, c9 int, PRIMARY KEY (c1,c2,c3,c4,c5,c6,c7,c8,c9))`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.wide:
    channel: c
routes:
  - tables: [public.wide]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "pk_wide", table: "public.wide", contains: []string{"c1", "c9", "9"}},
			},
		},
		{
			name: "cross channel foreign key",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  id int PRIMARY KEY,
  parent_id int REFERENCES public.parent(id) DEFERRABLE INITIALLY IMMEDIATE
);`,
			yaml: `version: 1
channels:
  catalog: {}
  trading: {}
tables:
  public.parent:
    channel: catalog
  public.child:
    channel: trading
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityError, code: "fk_cross_channel", table: "public.child", contains: []string{"public.parent", "public.child", "catalog", "trading"}},
			},
		},
		{
			name: "non-deferrable foreign key warning",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  id int PRIMARY KEY,
  parent_id int REFERENCES public.parent(id)
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityError, code: "fk_not_deferrable", table: "public.child", contains: []string{"public.parent", "DEFERRABLE"}},
			},
		},
		{
			name: "deferrable initially immediate foreign key has no warning",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  id int PRIMARY KEY,
  parent_id int REFERENCES public.parent(id) DEFERRABLE INITIALLY IMMEDIATE
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: nil,
		},
		{
			name: "statement mode referenced parent with incoming on update cascade is warning only",
			ddl: `CREATE TABLE public.st (id int PRIMARY KEY);
CREATE TABLE public.ref (
  id int PRIMARY KEY,
  st_id int REFERENCES public.st(id) ON UPDATE CASCADE DEFERRABLE INITIALLY IMMEDIATE
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.st:
    channel: c
    capture: statement
  public.ref:
    channel: c
routes:
  - tables: [public.st, public.ref]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.st", contains: []string{"immutable primary key"}},
			},
		},
		{
			name: "statement mode referencing child with on update cascade on primary key",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE CASCADE DEFERRABLE INITIALLY IMMEDIATE,
  line_no int NOT NULL,
  qty int NOT NULL,
  PRIMARY KEY (parent_id, line_no)
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
    capture: statement
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityError, code: "statement_mode_pk_cascade", table: "public.child", contains: []string{"child_parent_fk", "public.parent", "primary-key column"}},
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.child", contains: []string{"immutable primary key"}},
			},
		},
		{
			name: "statement mode referencing child with on update cascade outside primary key is warning only",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  id int PRIMARY KEY,
  parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE CASCADE DEFERRABLE INITIALLY IMMEDIATE
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
    capture: statement
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.child", contains: []string{"immutable primary key"}},
			},
		},
		{
			name: "statement mode referencing child with on update cascade on include-only column is warning only",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  id int,
  parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE CASCADE DEFERRABLE INITIALLY IMMEDIATE,
  PRIMARY KEY (id) INCLUDE (parent_id)
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
    capture: statement
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.child", contains: []string{"immutable primary key"}},
			},
		},
		{
			name: "statement mode referencing child with on update set null on primary key",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE SET NULL DEFERRABLE INITIALLY IMMEDIATE,
  line_no int NOT NULL,
  qty int NOT NULL,
  PRIMARY KEY (parent_id, line_no)
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
    capture: statement
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityError, code: "statement_mode_pk_cascade", table: "public.child", contains: []string{"ON UPDATE SET NULL", "child_parent_fk", "public.parent", "primary-key column", "NOT NULL"}},
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.child", contains: []string{"immutable primary key"}},
			},
		},
		{
			name: "statement mode referencing child with on update set default on primary key",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE SET DEFAULT DEFERRABLE INITIALLY IMMEDIATE,
  line_no int NOT NULL,
  qty int NOT NULL,
  PRIMARY KEY (parent_id, line_no)
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
    capture: statement
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityError, code: "statement_mode_pk_cascade", table: "public.child", contains: []string{"ON UPDATE SET DEFAULT", "child_parent_fk", "public.parent", "primary-key column", "default"}},
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.child", contains: []string{"immutable primary key"}},
			},
		},
		{
			name: "statement mode referencing child with on delete set null on primary key",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON DELETE SET NULL DEFERRABLE INITIALLY IMMEDIATE,
  line_no int NOT NULL,
  qty int NOT NULL,
  PRIMARY KEY (parent_id, line_no)
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
    capture: statement
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityError, code: "statement_mode_pk_cascade", table: "public.child", contains: []string{"ON DELETE SET NULL", "child_parent_fk", "public.parent", "primary-key column", "NOT NULL"}},
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.child", contains: []string{"immutable primary key"}},
			},
		},
		{
			name: "statement mode referencing child with on delete set default on primary key",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON DELETE SET DEFAULT DEFERRABLE INITIALLY IMMEDIATE,
  line_no int NOT NULL,
  qty int NOT NULL,
  PRIMARY KEY (parent_id, line_no)
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
    capture: statement
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityError, code: "statement_mode_pk_cascade", table: "public.child", contains: []string{"ON DELETE SET DEFAULT", "child_parent_fk", "public.parent", "primary-key column", "default"}},
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.child", contains: []string{"immutable primary key"}},
			},
		},
		{
			name: "statement mode referencing child with on delete cascade on primary key is warning only",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON DELETE CASCADE DEFERRABLE INITIALLY IMMEDIATE,
  line_no int NOT NULL,
  qty int NOT NULL,
  PRIMARY KEY (parent_id, line_no)
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
    capture: statement
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.child", contains: []string{"immutable primary key"}},
			},
		},
		{
			name: "statement mode referencing child with set actions outside primary key is warning only",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  id int PRIMARY KEY,
  del_null int CONSTRAINT fk_del_null REFERENCES public.parent(id) ON DELETE SET NULL DEFERRABLE INITIALLY IMMEDIATE,
  del_default int DEFAULT 0 CONSTRAINT fk_del_default REFERENCES public.parent(id) ON DELETE SET DEFAULT DEFERRABLE INITIALLY IMMEDIATE,
  upd_null int CONSTRAINT fk_upd_null REFERENCES public.parent(id) ON UPDATE SET NULL DEFERRABLE INITIALLY IMMEDIATE,
  upd_default int DEFAULT 0 CONSTRAINT fk_upd_default REFERENCES public.parent(id) ON UPDATE SET DEFAULT DEFERRABLE INITIALLY IMMEDIATE
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
    capture: statement
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.child", contains: []string{"immutable primary key"}},
			},
		},
		{
			name:       "statement mode referencing child with delete set null column list excluding primary key is warning only",
			minVersion: 150000,
			ddl: `CREATE TABLE public.parent (id1 int, id2 int, PRIMARY KEY (id1, id2));
CREATE TABLE public.child (
  k int NOT NULL,
  id1 int,
  id2 int NOT NULL,
  CONSTRAINT child_parent_fk FOREIGN KEY (id1, id2) REFERENCES public.parent(id1, id2) ON DELETE SET NULL (id1) DEFERRABLE INITIALLY IMMEDIATE,
  PRIMARY KEY (k, id2)
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
    capture: statement
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.child", contains: []string{"immutable primary key"}},
			},
		},
		{
			name:       "statement mode referencing child with delete set null column list including primary key",
			minVersion: 150000,
			ddl: `CREATE TABLE public.parent (id1 int, id2 int, PRIMARY KEY (id1, id2));
CREATE TABLE public.child (
  k int NOT NULL,
  id1 int NOT NULL,
  id2 int NOT NULL,
  CONSTRAINT child_parent_fk FOREIGN KEY (id1, id2) REFERENCES public.parent(id1, id2) ON DELETE SET NULL (id2) DEFERRABLE INITIALLY IMMEDIATE,
  PRIMARY KEY (k, id2)
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
    capture: statement
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityError, code: "statement_mode_pk_cascade", table: "public.child", contains: []string{"ON DELETE SET NULL", "child_parent_fk", "public.parent", "primary-key column", "NOT NULL"}},
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.child", contains: []string{"immutable primary key"}},
			},
		},
		{
			name: "statement mode referencing child with two hazardous actions reports both",
			ddl: `CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.child (
  parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE CASCADE ON DELETE SET DEFAULT DEFERRABLE INITIALLY IMMEDIATE,
  line_no int NOT NULL,
  qty int NOT NULL,
  PRIMARY KEY (parent_id, line_no)
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.parent:
    channel: c
  public.child:
    channel: c
    capture: statement
routes:
  - tables: [public.parent, public.child]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityError, code: "statement_mode_pk_cascade", table: "public.child", contains: []string{"ON UPDATE CASCADE", "child_parent_fk", "public.parent", "primary-key column"}},
				{severity: admin.SeverityError, code: "statement_mode_pk_cascade", table: "public.child", contains: []string{"ON DELETE SET DEFAULT", "child_parent_fk", "public.parent", "primary-key column"}},
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.child", contains: []string{"immutable primary key"}},
			},
		},
		{
			name: "statement mode without cascade is warning only",
			ddl: `CREATE TABLE public.st (id int PRIMARY KEY);
CREATE TABLE public.ref (
  id int PRIMARY KEY,
  st_id int REFERENCES public.st(id) DEFERRABLE INITIALLY IMMEDIATE
);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.st:
    channel: c
    capture: statement
  public.ref:
    channel: c
routes:
  - tables: [public.st, public.ref]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "statement_mode_pk_mutable", table: "public.st", contains: []string{"immutable primary key"}},
			},
		},
		{
			name: "secondary unique constraint warning",
			ddl:  `CREATE TABLE public.uq (id int PRIMARY KEY, code text UNIQUE)`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.uq:
    channel: c
routes:
  - tables: [public.uq]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "unique_secondary", table: "public.uq", contains: []string{"unique"}},
			},
		},
		{
			name: "secondary exclusion constraint warning",
			ddl:  `CREATE TABLE public.excl (id int PRIMARY KEY, during int4range NOT NULL, EXCLUDE USING gist (during WITH &&))`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.excl:
    channel: c
routes:
  - tables: [public.excl]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "unique_secondary", table: "public.excl", contains: []string{"exclusion constraint"}},
			},
		},
		{
			name: "secondary unique index warning",
			ddl: `CREATE TABLE public.uq_idx (id int PRIMARY KEY, code text);
CREATE UNIQUE INDEX uq_idx_code_key ON public.uq_idx (code);`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.uq_idx:
    channel: c
routes:
  - tables: [public.uq_idx]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "unique_secondary", table: "public.uq_idx", contains: []string{"unique index", "uq_idx_code_key"}},
			},
		},
		{
			name: "partial secondary unique index warning",
			ddl: `CREATE TABLE public.uq_partial (id int PRIMARY KEY, code text, active boolean NOT NULL);
CREATE UNIQUE INDEX uq_partial_active_code ON public.uq_partial (code) WHERE active;`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.uq_partial:
    channel: c
routes:
  - tables: [public.uq_partial]
    flows: [store->hub]
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "unique_secondary", table: "public.uq_partial", contains: []string{"partial unique index", "uq_partial_active_code"}},
			},
		},
		{
			name: "table without enabled route warning",
			ddl:  `CREATE TABLE public.nr (id int PRIMARY KEY)`,
			yaml: `version: 1
channels:
  c: {}
tables:
  public.nr:
    channel: c
`,
			want: []wantProblem{
				{severity: admin.SeverityWarning, code: "table_no_route", table: "public.nr", contains: []string{"route"}},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "hub")
			ctx := context.Background()
			if tc.minVersion > 0 {
				var version int
				if err := pool.QueryRow(ctx, `SELECT current_setting('server_version_num')::int`).Scan(&version); err != nil {
					t.Fatalf("read server version: %v", err)
				}
				if version < tc.minVersion {
					t.Skipf("requires PostgreSQL server_version_num >= %d, got %d", tc.minVersion, version)
				}
			}
			if tc.ddl != "" {
				plancheckExec(t, pool, tc.ddl)
			}
			desired := plancheckDesired(t, tc.yaml)
			got, err := admin.CheckDesired(ctx, pool, desired)
			if err != nil {
				t.Fatalf("CheckDesired: %v", err)
			}
			assertProblems(t, got, tc.want)
			isSorted := sort.SliceIsSorted(got, func(i, j int) bool {
				if got[i].Table != got[j].Table {
					return got[i].Table < got[j].Table
				}
				if got[i].Code != got[j].Code {
					return got[i].Code < got[j].Code
				}
				return got[i].Message < got[j].Message
			})
			if !isSorted {
				t.Errorf("problems are not sorted: %+v", got)
			}
		})
	}
}

func TestM2Plancheck_ExclusionConstraintWarningAllowsApply(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	plancheckExec(t, pool,
		`CREATE TABLE public.excl_apply (id int PRIMARY KEY, during int4range NOT NULL, EXCLUDE USING gist (during WITH &&))`)
	f := syncParse(t, `version: 1
channels:
  c: {}
tables:
  public.excl_apply:
    channel: c
routes:
  - tables: [public.excl_apply]
    flows: [hub->store]
`)
	plan, err := admin.Plan(ctx, pool, f)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	assertProblems(t, plan.Problems, []wantProblem{{
		severity: admin.SeverityWarning,
		code:     "unique_secondary",
		table:    "public.excl_apply",
		contains: []string{"exclusion constraint", "sequential path"},
	}})
	if plan.Blocked || !plan.NeedsConfirm {
		t.Fatalf("Plan Blocked/NeedsConfirm = %v/%v, want false/true (new route to store only)", plan.Blocked, plan.NeedsConfirm)
	}

	res, err := admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("Apply with warning: %v", err)
	}
	if res.NoChange || res.ConfigVersion != 1 {
		t.Errorf("Apply result = %+v, want change at version 1", res)
	}
	if v := syncVersion(t, pool); v != 1 {
		t.Errorf("config_version = %d, want 1", v)
	}
	if ch, tb, rt := syncCounts(t, pool); ch != 1 || tb != 1 || rt != 1 {
		t.Errorf("counts after apply = %d/%d/%d, want 1/1/1", ch, tb, rt)
	}
}

func TestM2Plancheck_UniqueIndexWarningAllowsApply(t *testing.T) {
	tests := []struct {
		name         string
		ddl          string
		table        string
		wantKind     string
		wantIndexKey string
	}{
		{
			name: "plain unique index",
			ddl: `CREATE TABLE public.uq_idx_apply (id int PRIMARY KEY, code text);
CREATE UNIQUE INDEX uq_idx_apply_code_key ON public.uq_idx_apply (code);`,
			table:        "public.uq_idx_apply",
			wantKind:     "unique index",
			wantIndexKey: "uq_idx_apply_code_key",
		},
		{
			name: "partial unique index",
			ddl: `CREATE TABLE public.uq_partial_apply (id int PRIMARY KEY, code text, active boolean NOT NULL);
CREATE UNIQUE INDEX uq_partial_apply_code ON public.uq_partial_apply (code) WHERE active;`,
			table:        "public.uq_partial_apply",
			wantKind:     "partial unique index",
			wantIndexKey: "uq_partial_apply_code",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "hub")
			ctx := context.Background()
			plancheckExec(t, pool, tc.ddl)
			f := syncParse(t, `version: 1
channels:
  c: {}
tables:
  `+tc.table+`:
    channel: c
routes:
  - tables: [`+tc.table+`]
    flows: [hub->store]
`)
			plan, err := admin.Plan(ctx, pool, f)
			if err != nil {
				t.Fatalf("Plan: %v", err)
			}
			assertProblems(t, plan.Problems, []wantProblem{{
				severity: admin.SeverityWarning,
				code:     "unique_secondary",
				table:    tc.table,
				contains: []string{tc.wantKind, tc.wantIndexKey, "sequential path"},
			}})
			if plan.Blocked || !plan.NeedsConfirm {
				t.Fatalf("Plan Blocked/NeedsConfirm = %v/%v, want false/true (new route to store only)", plan.Blocked, plan.NeedsConfirm)
			}

			res, err := admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
			if err != nil {
				t.Fatalf("Apply with warning: %v", err)
			}
			if res.NoChange || res.ConfigVersion != 1 {
				t.Errorf("Apply result = %+v, want change at version 1", res)
			}
			if v := syncVersion(t, pool); v != 1 {
				t.Errorf("config_version = %d, want 1", v)
			}
			if ch, tb, rt := syncCounts(t, pool); ch != 1 || tb != 1 || rt != 1 {
				t.Errorf("counts after apply = %d/%d/%d, want 1/1/1", ch, tb, rt)
			}
		})
	}
}

func TestM2Plancheck_DeploySchemaClean(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	plancheckLoadSQL(t, pool, "../../deploy/seed/schema_hub.sql")

	raw, err := os.ReadFile("../../deploy/sync.yaml")
	if err != nil {
		t.Fatalf("read deploy/sync.yaml: %v", err)
	}
	f, err := syncconf.Parse(raw)
	if err != nil {
		t.Fatalf("parse deploy/sync.yaml: %v", err)
	}

	problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
	if err != nil {
		t.Fatalf("CheckDesired: %v", err)
	}
	for _, p := range problems {
		t.Logf("problem on clean demo schema: %s", p.String())
		if p.Severity == admin.SeverityError {
			t.Errorf("unexpected error problem on clean demo schema: %s", p.String())
		}
	}
}

func TestM2Plancheck_ApplyRefusesErrorProblems(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()

	f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.missing:
    channel: c
routes:
  - tables: [public.missing]
    flows: [store->hub]
`))
	if err != nil {
		t.Fatalf("syncconf.Parse: %v", err)
	}
	_, err = admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
	if err == nil {
		t.Fatal("Apply with error problem = nil error, want refusal")
	}
	if !errors.Is(err, admin.ErrPlanErrors) {
		t.Errorf("Apply error = %v, want errors.Is(err, admin.ErrPlanErrors)", err)
	}
	if ch, tb, rt := syncCounts(t, pool); ch != 0 || tb != 0 || rt != 0 {
		t.Errorf("counts after refused apply = %d/%d/%d, want 0/0/0", ch, tb, rt)
	}
	if v := syncVersion(t, pool); v != 0 {
		t.Errorf("config_version after refused apply = %d, want 0", v)
	}
	if h := syncHash(t, pool); h != "" {
		t.Errorf("config_hash after refused apply = %q, want empty", h)
	}
}

func TestM2Plancheck_ApplyRefusesDroppedTable(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.a (id int PRIMARY KEY)`)

	f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.a:
    channel: c
routes:
  - tables: [public.a]
    flows: [store->hub]
`))
	if err != nil {
		t.Fatalf("syncconf.Parse: %v", err)
	}
	res, err := admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("Apply baseline: %v", err)
	}
	if res.ConfigVersion != 1 {
		t.Fatalf("baseline ConfigVersion = %d, want 1", res.ConfigVersion)
	}
	plancheckExec(t, pool, `DROP TABLE public.a`)

	_, err = admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
	if err == nil {
		t.Fatal("Apply after table drop = nil error, want refusal")
	}
	if !errors.Is(err, admin.ErrPlanErrors) {
		t.Errorf("Apply after table drop error = %v, want errors.Is(err, admin.ErrPlanErrors)", err)
	}
	if v := syncVersion(t, pool); v != 1 {
		t.Errorf("config_version after refused re-apply = %d, want 1", v)
	}
	if ch, tb, rt := syncCounts(t, pool); ch != 1 || tb != 1 || rt != 1 {
		t.Errorf("counts after refused re-apply = %d/%d/%d, want 1/1/1", ch, tb, rt)
	}
}
