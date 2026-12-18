package insight

import (
	"testing"

	"hubsync/internal/console/dto"
	"hubsync/internal/console/store"
)

func TestD037_NetworkRowsUseReportedRetryRate(t *testing.T) {
	i := func(v int64) *int64 { return &v }
	f := func(v float64) *float64 { return &v }
	rows := []dto.SpokeRow{{ID: "store1"}, {ID: "store2"}, {ID: "store3"}, {ID: "store4"}}
	tels := map[string]store.Telemetry{
		// Only the two D-037 counters are reported; retry_rate must still appear.
		"store1": {AttemptsTotal: i(200), RetriesTotal: i(10)},
		// Missing attempts_total leaves retry_rate unknown.
		"store2": {RetriesTotal: i(5), RTTMs: f(25)},
		// A zero attempts_total is no sample, not 0%.
		"store3": {AttemptsTotal: i(0), RetriesTotal: i(5)},
		// retries_total above attempts_total is clamped to 100%.
		"store4": {AttemptsTotal: i(2), RetriesTotal: i(5)},
	}
	network := buildNetworkRows(rows, tels)
	want := map[string]*float64{
		"store1": f(0.05),
		"store2": nil,
		"store3": nil,
		"store4": f(1),
	}
	if len(network) != 3 {
		t.Fatalf("Network = %+v, want store1, store2 and store4 (store3 has no reportable field)", network)
	}
	for _, row := range network {
		wantRate, ok := want[row.Spoke]
		if !ok {
			t.Fatalf("unexpected network row %+v", row)
		}
		if (row.RetryRate == nil) != (wantRate == nil) ||
			(row.RetryRate != nil && *row.RetryRate != *wantRate) {
			t.Errorf("%s RetryRate = %v, want %v", row.Spoke, row.RetryRate, wantRate)
		}
	}
}
