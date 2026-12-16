package admin

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestRewind_ValidationBeforeDatabase(t *testing.T) {
	now := time.Now().UTC()
	tests := []struct {
		name    string
		node    string
		to      time.Time
		wantErr error
	}{
		{name: "future", node: "store1", to: now.Add(2 * time.Hour), wantErr: ErrRewindForward},
		{name: "unknown empty node", node: "", to: now.Add(-time.Hour), wantErr: ErrNodeNotFound},
		{name: "hub itself", node: "hub", to: now.Add(-time.Hour), wantErr: ErrNodeNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Rewind(context.Background(), nil, tc.node, tc.to, "tester")
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Rewind(%q, %v) err = %v, want %v", tc.node, tc.to, err, tc.wantErr)
			}
		})
	}
}

func TestRewind_NilPool(t *testing.T) {
	_, err := Rewind(context.Background(), nil, "store1", time.Now().UTC().Add(-time.Hour), "tester")
	if err == nil || !strings.Contains(err.Error(), "pool") {
		t.Fatalf("Rewind with nil pool err = %v, want pool error", err)
	}
}
