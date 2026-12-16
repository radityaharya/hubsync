package admin

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestRewindLocal_ValidationBeforeDatabase(t *testing.T) {
	now := time.Now().UTC()
	tests := []struct {
		name    string
		to      time.Time
		wantErr error
	}{
		{name: "future", to: now.Add(2 * time.Hour), wantErr: ErrRewindForward},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := RewindLocal(context.Background(), nil, tc.to, "tester")
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("RewindLocal(%v) err = %v, want %v", tc.to, err, tc.wantErr)
			}
		})
	}
}

func TestRewindLocal_NilPool(t *testing.T) {
	_, err := RewindLocal(context.Background(), nil, time.Now().UTC().Add(-time.Hour), "tester")
	if err == nil || !strings.Contains(err.Error(), "pool") {
		t.Fatalf("RewindLocal with nil pool err = %v, want pool error", err)
	}
}
