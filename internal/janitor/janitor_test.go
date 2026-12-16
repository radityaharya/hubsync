package janitor_test

import (
	"testing"

	"hubsync/internal/janitor"
)

func TestJanitorNew_RequiresPool(t *testing.T) {
	if _, err := janitor.New(janitor.Options{}); err == nil {
		t.Fatal("New with nil Pool: want error, got nil")
	}
}
