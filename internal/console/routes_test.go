package console_test

import (
	"testing"

	"hubsync/internal/console"
)

func TestSec_RoutesListsTheRouter(t *testing.T) {
	routes, err := console.Routes(console.Options{})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, r := range routes {
		seen[r.Method+" "+r.Pattern] = true
		t.Logf("%s %s", r.Method, r.Pattern)
	}
	for _, want := range []string{
		"POST /console/api/login",
		"GET /console/api/me",
		"DELETE /console/api/spokes/{id}",
		"POST /console/api/batches/{batch_id}/skip",
		"POST /console/api/config/apply",
	} {
		if !seen[want] {
			t.Errorf("Routes() lacks %q", want)
		}
	}
}
