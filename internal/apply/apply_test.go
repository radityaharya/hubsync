package apply_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
	"hubsync/internal/wire"
)

func TestApply_New_RequiresPool(t *testing.T) {
	if _, err := apply.New(apply.Options{}); err == nil {
		t.Fatal("New with nil pool succeeded, want error")
	}
}

func TestApply_New_Defaults(t *testing.T) {
	cases := []struct {
		name string
		opts apply.Options
	}{
		{name: "zero options", opts: apply.Options{Pool: &pgxpool.Pool{}}},
		{name: "explicit work_mem", opts: apply.Options{Pool: &pgxpool.Pool{}, WorkMem: "32MB"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := apply.New(tc.opts); err != nil {
				t.Fatalf("New: %v", err)
			}
		})
	}
}

func TestApply_HeaderError(t *testing.T) {
	a, err := apply.New(apply.Options{Pool: &pgxpool.Pool{}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	dec := wire.NewDecoder(bytes.NewBufferString("not a batch\n"))
	res, err := a.Apply(context.Background(), "store1", dec)
	if !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("Apply error = %v (result %q), want bad_batch", err, res)
	}
	if res != "" {
		t.Fatalf("result = %q, want empty", res)
	}
}
