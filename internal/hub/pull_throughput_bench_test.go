//go:build integration && bench

package hub_test

import (
	"io"
	"testing"
	"time"

	"hubsync/internal/wire"
)

// TestPull_BatchThroughput pulls one 20,000-row batch through the real hub
// (outbox cut, count, row stream, zstd) and decodes it, so a change to the pull
// path has a number to move. It reports server time (first byte) and total time
// separately.
func TestPull_BatchThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("pull throughput test builds a 20,000-row batch")
	}
	const n = 20000
	env := newPullITEnv(t)
	pullITExecTx(t, env, `INSERT INTO public.product (id, name) SELECT g, 'product-name-' || g FROM generate_series(1, 20000) g`)

	url := env.hub.URL + "/v1/pull?channel=catalog"
	start := time.Now()
	resp := pullITDo(t, "GET", url, pullITNode1, pullITToken1, "zstd", nil)
	first := time.Since(start)
	if resp.StatusCode != 200 {
		t.Fatalf("pull status %d", resp.StatusCode)
	}
	enc, err := wire.ParseEncoding(resp.Header.Get("Content-Encoding"))
	if err != nil {
		t.Fatal(err)
	}
	dr, err := wire.NewDecompressReader(resp.Body, enc)
	if err != nil {
		t.Fatal(err)
	}
	dec := wire.NewDecoder(dr)
	if _, err := dec.Header(); err != nil {
		t.Fatal(err)
	}
	rows := 0
	for {
		if _, err := dec.Next(); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatal(err)
		}
		rows++
	}
	_ = dr.Close()
	_ = resp.Body.Close()
	total := time.Since(start)
	if rows != n {
		t.Fatalf("pulled %d rows, want %d", rows, n)
	}
	t.Logf("pull: %d rows in %s (headers after %s): %.0f rows/s", rows, total, first, float64(rows)/total.Seconds())
	// PERF lines are read by test/bench/cmd/perfreport.
	t.Logf("PERF name=pull_batch_rows_per_s value=%.6g unit=rows/s better=higher gate=false", float64(rows)/total.Seconds())
}
