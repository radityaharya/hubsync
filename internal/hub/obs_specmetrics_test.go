package hub

import (
	"net/http"
	"testing"

	"github.com/google/uuid"

	"hubsync/internal/apply"
	"hubsync/internal/outbox"
	"hubsync/internal/wire"
)

func batchesTotal(t *testing.T, s *Server, channel, direction, result string) float64 {
	t.Helper()
	return hubMetricValue(t, s.registry, "hubsync_batches_total",
		map[string]string{"channel": channel, "direction": direction, "result": result})
}

// TestObsSpecMetrics_HubPushReceived: the push handler counts the final outcome
// of each received batch (applied, duplicate, failed) once; a transient
// (unavailable) error is not a failed batch.
func TestObsSpecMetrics_HubPushReceived(t *testing.T) {
	cases := []struct {
		name       string
		result     apply.Result
		err        error
		wantStatus int
		wantResult string
	}{
		{"applied", apply.Applied, nil, http.StatusOK, "applied"},
		{"duplicate", apply.Duplicate, nil, http.StatusOK, "duplicate"},
		{"apply_failed", "", wire.Errorf(wire.ErrApplyFailed, 0, "x"), http.StatusUnprocessableEntity, "failed"},
		{"bad_batch", "", wire.Errorf(wire.ErrBadBatch, 0, "x"), http.StatusBadRequest, "failed"},
		{"unavailable not counted", "", wire.Errorf(wire.ErrUnavailable, 0, "x"), http.StatusServiceUnavailable, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ap := &fakeBatchApplier{result: tc.result, err: tc.err}
			s := newPushServer(t, ap, 0, "active")
			rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", validPushBody(t, pushTestNode, pushTestChan))
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			for _, r := range []string{"applied", "duplicate", "failed"} {
				want := 0.0
				if r == tc.wantResult {
					want = 1
				}
				if got := batchesTotal(t, s, pushTestChan, "received", r); got != want {
					t.Errorf("received/%s = %v, want %v", r, got, want)
				}
				if got := batchesTotal(t, s, pushTestChan, "sent", r); got != 0 {
					t.Errorf("sent/%s = %v, want 0", r, got)
				}
			}
		})
	}
}

// TestObsSpecMetrics_HubPullAckSent: the agent's final ack for a pulled batch
// counts as direction=sent, with blocked counted once as failed and the
// idempotent "already acked" answer not counted again.
func TestObsSpecMetrics_HubPullAckSent(t *testing.T) {
	cases := []struct {
		name       string
		status     string
		attempts   int
		failErr    error
		body       func(id uuid.UUID) string
		wantResult string
	}{
		{name: "applied", status: "sent", body: ackBody("applied"), wantResult: "applied"},
		{name: "duplicate", status: "sent", body: ackBody("duplicate"), wantResult: "duplicate"},
		{name: "failed", status: "sent", body: ackBody("failed"), wantResult: "failed"},
		{name: "blocked counts as failed", status: "failed", attempts: 3, failErr: outbox.ErrBatchBlocked, body: ackBody("failed"), wantResult: "failed"},
		{name: "already acked failed ack not counted", status: "acked", body: ackBody("failed")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cutter := newFakePullOutbox()
			cutter.failErr = tc.failErr
			b := cutter.add(&fakePullBatch{batch: &outbox.Batch{
				ID: uuid.New(), Peer: pullTestNode, Channel: pullTestChan, FromNo: 0, ToNo: 1,
				TxnCount: 1, RowCount: 1, Status: tc.status, Attempts: tc.attempts,
			}, rows: []wire.Row{pullTestRow(1)}})
			s, _ := newPullTestServer(t, cutter, "active")
			rec := doAck(s.Handler(), pullTestNode, pullTestToken, tc.body(b.ID))
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
			}
			for _, r := range []string{"applied", "duplicate", "failed"} {
				want := 0.0
				if r == tc.wantResult {
					want = 1
				}
				if got := batchesTotal(t, s, pullTestChan, "sent", r); got != want {
					t.Errorf("sent/%s = %v, want %v", r, got, want)
				}
			}
		})
	}
}

func ackBody(result string) func(uuid.UUID) string {
	return func(id uuid.UUID) string {
		if result == "failed" {
			return `{"batch_id":"` + id.String() + `","result":"failed","error":"boom"}`
		}
		return `{"batch_id":"` + id.String() + `","result":"` + result + `"}`
	}
}
