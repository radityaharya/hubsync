package apply

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/wire"
)

func TestNew_RegistryBranches(t *testing.T) {
	reg := prometheus.NewRegistry()
	if _, err := New(Options{Pool: &pgxpool.Pool{}, Registry: reg}); err != nil {
		t.Fatalf("first New with registry: %v", err)
	}
	// Reusing the same registry finds the already registered counter.
	if _, err := New(Options{Pool: &pgxpool.Pool{}, Registry: reg}); err != nil {
		t.Fatalf("second New with same registry: %v", err)
	}

	conflict := prometheus.NewRegistry()
	if err := conflict.Register(prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hubsync_apply_path_total",
		Help: "conflicting metric",
	}, []string{"path"})); err != nil {
		t.Fatalf("register conflicting gauge: %v", err)
	}
	if _, err := New(Options{Pool: &pgxpool.Pool{}, Registry: conflict}); err == nil {
		t.Fatal("New with conflicting metric type succeeded, want error")
	}
}

func TestApplyHelpers_ValidationAndErrors(t *testing.T) {
	m := &tableMeta{localSet: map[string]struct{}{"id": {}}}
	if _, err := validateObjectKeys(m, "app.t", []byte("not json")); !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("invalid JSON error = %v, want bad_batch", err)
	}
	if _, err := validateObjectKeys(m, "app.t", []byte(`{"ghost":1}`)); !errors.Is(err, wire.ErrSchemaMismatch) {
		t.Fatalf("unknown column error = %v, want schema_mismatch", err)
	}
	if obj, err := validateObjectKeys(m, "app.t", []byte(`{}`)); err != nil || len(obj) != 0 {
		t.Fatalf("empty object = (%v, %v), want empty nil error", obj, err)
	}
	if obj, err := validateObjectKeys(m, "app.t", []byte(`{"id":1}`)); err != nil || len(obj) != 1 {
		t.Fatalf("valid object = (%v, %v)", obj, err)
	}

	u := &tableMeta{writable: []string{"a"}}
	if _, err := u.upsertSQL(map[string]json.RawMessage{}); !errors.Is(err, wire.ErrApplyFailed) {
		t.Fatalf("upsertSQL empty present error = %v, want apply_failed", err)
	}

	if isFastConflict(errors.New("plain")) {
		t.Fatal("isFastConflict(plain) = true, want false")
	}
	if !isFastConflict(&pgconn.PgError{Code: "23505"}) {
		t.Fatal("isFastConflict(23505) = false, want true")
	}
	if !isFastConflict(fmt.Errorf("wrap: %w", &pgconn.PgError{Code: "23P01"})) {
		t.Fatal("isFastConflict(wrapped 23P01) = false, want true")
	}
	if !isFastConflict(&pgconn.PgError{Code: "23503"}) {
		t.Fatal("isFastConflict(23503) = false, want true")
	}
	if isFastConflict(&pgconn.PgError{Code: "23514"}) {
		t.Fatal("isFastConflict(23514) = true, want false")
	}

	a, err := New(Options{Pool: &pgxpool.Pool{}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.applySequential(context.Background(), nil, nil); err != nil {
		t.Fatalf("applySequential no tables: %v", err)
	}

	boom := errors.New("boom")
	bad := &decoderCopySource{err: boom}
	if bad.Next() {
		t.Fatal("decoderCopySource with err returned Next true")
	}
	if _, err := bad.Values(); !errors.Is(err, boom) {
		t.Fatalf("Values error = %v, want boom", err)
	}
	empty := &decoderCopySource{}
	if _, err := empty.Values(); err == nil {
		t.Fatal("Values with no current row succeeded, want error")
	}
}
