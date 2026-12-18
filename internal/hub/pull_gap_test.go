package hub

import (
	"fmt"
	"net/http"
	"testing"

	"hubsync/internal/outbox"
)

func TestPull_DeliveryGapMapsToReloadRequired(t *testing.T) {
	cutter := newFakePullOutbox()
	cutter.nextErr = fmt.Errorf("%w: peer store1 channel catalog", outbox.ErrDeliveryGap)
	s, _ := newPullTestServer(t, cutter, "active")
	rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
	assertPullError(t, rec, http.StatusConflict, "reload_required")
}
