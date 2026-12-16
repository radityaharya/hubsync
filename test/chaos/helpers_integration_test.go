//go:build integration

package chaos

import (
	"io"
	"log/slog"
	"net/http"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/store"
)

func newConsoleStore(r *rig) *store.Store {
	return store.New(r.hub.Pool, store.Options{Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
}

func dtoSpokeQuery(limit int) dto.SpokeQuery { return dto.SpokeQuery{Limit: limit} }

func scrapeMetrics(adminURL string) (string, error) {
	c := &http.Client{Timeout: 15 * time.Second}
	resp, err := c.Get(adminURL + "/metrics") //nolint:noctx // loopback test helper
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	return string(b), err
}

func httpGet(url string) int {
	c := &http.Client{Timeout: 15 * time.Second}
	resp, err := c.Get(url) //nolint:noctx // loopback test helper
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func installHubCapture(r *rig, table string) error {
	return admin.NewCaptureInstaller(r.hub.Pool).Install(ctxBG(), table)
}
