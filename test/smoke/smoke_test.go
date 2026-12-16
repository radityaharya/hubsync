//go:build smoke

package smoke

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	productID1   = "01940000-0000-7000-8000-000000000001"
	toxToxicUp   = "smoke-cut-up"
	toxToxicDown = "smoke-cut-down"
)

func TestSmoke1_StackHealthAndHello(t *testing.T) {
	s := getStack(t)
	comp := s.comp

	ctx, cancel := context.WithTimeout(context.Background(), smokeTimeout)
	defer cancel()

	if err := waitForSQL(ctx, comp, "pg-hub",
		`SELECT count(*) FROM hs_node WHERE node_id = 'hub'`, "1"); err != nil {
		t.Fatalf("wait hub self node row: %v", err)
	}
	tlsClient := s.tls
	if err := pollHTTP(ctx, tlsClient, hubBaseURL+"/healthz", http.StatusOK); err != nil {
		t.Fatalf("hub /healthz through lb: %v", err)
	}
	if err := pollHTTP(ctx, tlsClient, hubBaseURL+"/readyz", http.StatusOK); err != nil {
		t.Fatalf("hub /readyz through lb: %v", err)
	}
	plainClient := s.plain
	if err := pollHTTP(ctx, plainClient, store1Admin+"/readyz", http.StatusOK); err != nil {
		t.Fatalf("agent-store1 /readyz: %v", err)
	}
	if err := pollHTTP(ctx, plainClient, store2Admin+"/readyz", http.StatusOK); err != nil {
		t.Fatalf("agent-store2 /readyz: %v", err)
	}
	if err := waitForSQL(ctx, comp, "pg-hub",
		`SELECT count(*) FROM hs_node WHERE node_id IN ('store1','store2') AND last_seen IS NOT NULL`, "2"); err != nil {
		t.Fatalf("wait last_seen for both agents: %v", err)
	}

	// Every node must hold the same applied channel definitions.
	nodeChecksums := make(map[string]map[string]tableChecksum)
	for node, service := range map[string]string{
		"hub": "pg-hub", "store1": "pg-store1", "store2": "pg-store2",
	} {
		raw, err := querySQL(ctx, comp, service,
			`SELECT count(*) || '|' || md5(COALESCE(string_agg(row_to_json(c)::text, E'\n' ORDER BY channel), '')) FROM hs_channel c`)
		if err != nil {
			t.Fatalf("checksum hs_channel on %s: %v", node, err)
		}
		parts := strings.Split(strings.TrimSpace(raw), "|")
		if len(parts) != 2 {
			t.Fatalf("checksum %s output %q: want count|md5", node, raw)
		}
		count, err := parseCount(parts[0])
		if err != nil {
			t.Fatalf("checksum %s count %q: %v", node, parts[0], err)
		}
		nodeChecksums[node] = map[string]tableChecksum{
			"hs_channel": {RowCount: count, MD5: parts[1]},
		}
	}
	if mismatches := compareChecksums(nodeChecksums); len(mismatches) != 0 {
		t.Fatalf("checksum mismatches across nodes: %v", mismatches)
	}
}

// TestSmoke2_SaleAppearsOnHub checks that a sale inserted on store1 reaches the hub within 30s.
func TestSmoke2_SaleAppearsOnHub(t *testing.T) {
	s := getStack(t)
	comp := s.comp
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	saleID := time.Now().UnixNano()
	if _, err := execSQL(ctx, comp, "pg-store1", fmt.Sprintf(
		`INSERT INTO sale (site_id, sale_id, status, total, paid_at) VALUES ('store1', %d, 'completed', 42.50, now())`,
		saleID)); err != nil {
		t.Fatalf("insert sale on store1: %v", err)
	}

	waitCtx, waitCancel := context.WithTimeout(ctx, 30*time.Second)
	defer waitCancel()
	if err := waitForSQL(waitCtx, comp, "pg-hub", fmt.Sprintf(
		`SELECT count(*) FROM sale WHERE site_id = 'store1' AND sale_id = %d`, saleID), "1"); err != nil {
		t.Fatalf("sale %d did not appear on hub within 30s: %v", saleID, err)
	}
}

// TestSmoke3_PriceChangeOnlyStore2 checks that a store2 price change on the hub reaches only store2.
func TestSmoke3_PriceChangeOnlyStore2(t *testing.T) {
	s := getStack(t)
	comp := s.comp
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	price := fmt.Sprintf("%d.50", 10000+int(time.Now().UnixNano()%100000000))
	if _, err := execSQL(ctx, comp, "pg-hub", fmt.Sprintf(
		`INSERT INTO price (store_id, product_id, currency, price, effective_at)
		 VALUES ('store2', '%s', 'IDR', %s, now())
		 ON CONFLICT (store_id, product_id) DO UPDATE
		 SET price = EXCLUDED.price, effective_at = EXCLUDED.effective_at`,
		productID1, price)); err != nil {
		t.Fatalf("set store2 price on hub: %v", err)
	}

	waitCtx, waitCancel := context.WithTimeout(ctx, 45*time.Second)
	defer waitCancel()
	if err := waitForSQL(waitCtx, comp, "pg-store2", fmt.Sprintf(
		`SELECT count(*) FROM price WHERE store_id = 'store2' AND product_id = '%s' AND price = %s`,
		productID1, price), "1"); err != nil {
		t.Fatalf("store2 price change did not reach store2: %v", err)
	}

	// Give store1 a full pull interval or two to prove the filtered route
	// never delivers the store2 row to it.
	if err := sleepCtx(ctx, 7*time.Second); err != nil {
		t.Fatalf("wait for store1 pull cycle: %v", err)
	}
	got, err := querySQL(ctx, comp, "pg-store1", fmt.Sprintf(
		`SELECT count(*) FROM price WHERE store_id = 'store2' AND product_id = '%s'`, productID1))
	if err != nil {
		t.Fatalf("check price on store1: %v", err)
	}
	if strings.TrimSpace(got) != "0" {
		t.Fatalf("store1 received store2 price row: count=%s, want 0", got)
	}
}

// TestSmoke4_StocktakeAppliedWhole checks that a 10,000-line stocktake and its adjustments apply as one transaction.
func TestSmoke4_StocktakeAppliedWhole(t *testing.T) {
	s := getStack(t)
	comp := s.comp
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	const totalLines = 10000
	const chunk = 1000
	stocktakeID := time.Now().UnixNano()

	if _, err := execSQL(ctx, comp, "pg-store1", fmt.Sprintf(
		`INSERT INTO stocktake (store_id, stocktake_id, status, started_at)
		 VALUES ('store1', %d, 'counting', now())`, stocktakeID)); err != nil {
		t.Fatalf("create stocktake header: %v", err)
	}

	// HHT ingest: count lines arrive in 1,000-line transactions.
	for start := 0; start < totalLines; start += chunk {
		sql := fmt.Sprintf(
			`INSERT INTO stocktake_line (store_id, stocktake_id, line_no, product_id, counted_qty, counted_at)
			 SELECT 'store1', %d, %d + g, '%s', 10 + (g %% 50), now()
			 FROM generate_series(0, %d) g`,
			stocktakeID, start+1, productID1, chunk-1)
		if _, err := execSQL(ctx, comp, "pg-store1", sql); err != nil {
			t.Fatalf("insert stocktake lines chunk at %d: %v", start, err)
		}
	}

	linesCtx, linesCancel := context.WithTimeout(ctx, 90*time.Second)
	defer linesCancel()
	if err := waitForSQL(linesCtx, comp, "pg-hub", fmt.Sprintf(
		`SELECT count(*) FROM stocktake_line WHERE store_id = 'store1' AND stocktake_id = %d`,
		stocktakeID), strconv.Itoa(totalLines)); err != nil {
		t.Fatalf("stocktake lines did not reach hub: %v", err)
	}

	// Posting is one transaction: header moves to posted and all adjustment
	// rows are inserted together.
	posting := fmt.Sprintf(
		`BEGIN;
		 UPDATE stocktake SET status = 'posted', posted_at = now()
		 WHERE store_id = 'store1' AND stocktake_id = %d;
		 INSERT INTO stock_adjustment (store_id, stocktake_id, adjustment_no, product_id, qty_delta, at)
		 SELECT store_id, stocktake_id, line_no, product_id, counted_qty - 5, now()
		 FROM stocktake_line WHERE store_id = 'store1' AND stocktake_id = %d;
		 COMMIT;`, stocktakeID, stocktakeID)
	if _, err := execSQL(ctx, comp, "pg-store1", posting); err != nil {
		t.Fatalf("post stocktake transaction: %v", err)
	}

	// Poll the hub while the posting syncs. The hub must never expose a posted
	// header without all of its adjustments, and eventually must have the
	// header, all lines and all adjustments.
	pollCtx, pollCancel := context.WithTimeout(ctx, 4*time.Minute)
	defer pollCancel()
	stateSQL := fmt.Sprintf(
		`SELECT status || '|' ||
		        (SELECT count(*) FROM stock_adjustment WHERE store_id = 'store1' AND stocktake_id = %d) || '|' ||
		        (SELECT count(*) FROM stocktake_line WHERE store_id = 'store1' AND stocktake_id = %d)
		 FROM stocktake WHERE store_id = 'store1' AND stocktake_id = %d`,
		stocktakeID, stocktakeID, stocktakeID)
	var last string
	for {
		if pollCtx.Err() != nil {
			t.Fatalf("posted stocktake did not finish applying on hub: %v (last %q)", pollCtx.Err(), last)
		}
		raw, err := querySQL(pollCtx, comp, "pg-hub", stateSQL)
		if err == nil {
			last = raw
			if raw != "" {
				parts := strings.Split(raw, "|")
				if len(parts) != 3 {
					t.Fatalf("unexpected stocktake state %q", raw)
				}
				status := parts[0]
				adj, err := parseCount(parts[1])
				if err != nil {
					t.Fatalf("parse adjustment count: %v", err)
				}
				lines, err := parseCount(parts[2])
				if err != nil {
					t.Fatalf("parse line count: %v", err)
				}
				if status == "posted" && adj != totalLines {
					t.Fatalf("hub shows posted stocktake without its adjustments: adjustments=%d want %d (lines=%d)",
						adj, totalLines, lines)
				}
				if status == "posted" && lines != totalLines {
					t.Fatalf("hub shows posted stocktake with %d lines, want %d", lines, totalLines)
				}
				if status == "posted" && adj == totalLines && lines == totalLines {
					break
				}
			}
		}
		if err := sleepCtx(pollCtx, 200*time.Millisecond); err != nil {
			t.Fatalf("posted stocktake did not finish applying on hub: %v (last %q)", err, last)
		}
	}

	// The posting was applied through hs_applied_batch; there must be applied
	// batches and no duplicate batch ids.
	raw, err := querySQL(ctx, comp, "pg-hub",
		`SELECT count(*) || '|' || count(DISTINCT batch_id) FROM hs_applied_batch WHERE peer = 'store1'`)
	if err != nil {
		t.Fatalf("read hs_applied_batch: %v", err)
	}
	parts := strings.Split(strings.TrimSpace(raw), "|")
	if len(parts) != 2 {
		t.Fatalf("unexpected hs_applied_batch output %q", raw)
	}
	total, err := parseCount(parts[0])
	if err != nil {
		t.Fatalf("parse hs_applied_batch count: %v", err)
	}
	distinct, err := parseCount(parts[1])
	if err != nil {
		t.Fatalf("parse hs_applied_batch distinct: %v", err)
	}
	if total == 0 || total != distinct {
		t.Fatalf("hub hs_applied_batch state: count=%d distinct=%d, want non-zero and equal", total, distinct)
	}
}

// TestSmoke5_SharedCustomerConverges checks LWW convergence and the loser recorded in hs_conflict_log.
func TestSmoke5_SharedCustomerConverges(t *testing.T) {
	s := getStack(t)
	comp := s.comp
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	now := time.Now().UnixNano()
	customerID := fmt.Sprintf("01940000-0000-7000-8000-%012x", uint64(now)&0xffffffffffff)
	name1 := fmt.Sprintf("Shared %d store1", now)
	name2 := fmt.Sprintf("Shared %d store2", now)
	nameInitial := fmt.Sprintf("Shared %d initial", now)

	if _, err := execSQL(ctx, comp, "pg-store1", fmt.Sprintf(
		`INSERT INTO customer (customer_id, name, phone, email, updated_at, updated_by)
		 VALUES ('%s', '%s', '1', 'shared@example.test', now(), 'seed')`,
		customerID, nameInitial)); err != nil {
		t.Fatalf("insert shared customer on store1: %v", err)
	}
	for _, service := range []string{"pg-hub", "pg-store2"} {
		waitCtx, waitCancel := context.WithTimeout(ctx, 60*time.Second)
		err := waitForSQL(waitCtx, comp, service, fmt.Sprintf(
			`SELECT count(*) FROM customer WHERE customer_id = '%s'`, customerID), "1")
		waitCancel()
		if err != nil {
			t.Fatalf("shared customer did not reach %s: %v", service, err)
		}
	}

	// Edit the same row on both stores at nearly the same time.
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, upd := range []struct {
		service string
		name    string
	}{
		{"pg-store1", name1},
		{"pg-store2", name2},
	} {
		wg.Add(1)
		go func(service, name string) {
			defer wg.Done()
			_, err := execSQL(ctx, comp, service, fmt.Sprintf(
				`UPDATE customer SET name = '%s' WHERE customer_id = '%s'`, name, customerID))
			if err != nil {
				errs <- err
			}
		}(upd.service, upd.name)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent customer update: %v", err)
	}

	rowSQL := fmt.Sprintf(
		`SELECT name || '|' || updated_by || '|' ||
		        to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') || '|' ||
		        coalesce(deleted_at::text, '')
		 FROM customer WHERE customer_id = '%s'`, customerID)
	conflictSQL := fmt.Sprintf(
		`SELECT decision || '|' || coalesce(local_row->>'name', '') || '|' || coalesce(incoming->>'name', '')
		 FROM hs_conflict_log
		 WHERE table_name = 'public.customer' AND pk->>'customer_id' = '%s'
		 ORDER BY id`, customerID)

	pollCtx, pollCancel := context.WithTimeout(ctx, 3*time.Minute)
	defer pollCancel()
	var lastRows, lastLogs string
	for {
		if pollCtx.Err() != nil {
			t.Fatalf("shared customer did not converge with loser in hs_conflict_log: %v\nrows: %s\nconflict log: %s",
				pollCtx.Err(), lastRows, lastLogs)
		}
		rows := make([]string, 0, 3)
		var queryErr error
		for _, service := range []string{"pg-hub", "pg-store1", "pg-store2"} {
			got, err := querySQL(pollCtx, comp, service, rowSQL)
			if err != nil {
				queryErr = err
				break
			}
			rows = append(rows, got)
		}
		if queryErr == nil && rows[0] != "" && rows[0] == rows[1] && rows[1] == rows[2] {
			lastRows = rows[0]
			winner := strings.Split(rows[0], "|")[0]
			if winner == name1 || winner == name2 {
				loser := name2
				if winner == name2 {
					loser = name1
				}
				logs, err := querySQL(pollCtx, comp, "pg-hub", conflictSQL)
				if err == nil {
					lastLogs = logs
					if conflictLogRecordsLoser(logs, loser) {
						return
					}
				}
			}
		}
		if err := sleepCtx(pollCtx, 300*time.Millisecond); err != nil {
			t.Fatalf("shared customer did not converge with loser in hs_conflict_log: %v\nrows: %s\nconflict log: %s",
				err, lastRows, lastLogs)
		}
	}
}

func conflictLogRecordsLoser(raw, loser string) bool {
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		parts := strings.Split(line, "|")
		if len(parts) != 3 {
			continue
		}
		decision, local, incoming := parts[0], parts[1], parts[2]
		if local == loser && decision == "incoming_won" {
			return true
		}
		if incoming == loser && decision == "local_won" {
			return true
		}
	}
	return false
}

// TestSmoke6_LinkCutCatchesUp checks that a 30s toxiproxy cut on store1 loses no writes after restore.
func TestSmoke6_LinkCutCatchesUp(t *testing.T) {
	s := getStack(t)
	comp := s.comp
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	tox, err := newToxiproxyClient(ctx, comp)
	if err != nil {
		t.Fatalf("toxiproxy API: %v", err)
	}
	// Start from a clean link in case an earlier iteration was interrupted.
	for _, toxic := range []string{toxToxicUp, toxToxicDown} {
		if _, err := tox.deleteToxic(ctx, "store1", toxic); err != nil {
			t.Fatalf("clear old toxic %s: %v", toxic, err)
		}
	}
	// Toxiproxy only accepts stream upstream or downstream, so install a
	// timeout toxic on both directions to cut the whole link.
	if err := tox.createTimeoutToxic(ctx, "store1", toxToxicUp, "upstream"); err != nil {
		t.Fatalf("create toxiproxy upstream timeout toxic: %v", err)
	}
	if err := tox.createTimeoutToxic(ctx, "store1", toxToxicDown, "downstream"); err != nil {
		t.Fatalf("create toxiproxy downstream timeout toxic: %v", err)
	}
	restored := false
	t.Cleanup(func() {
		if restored {
			return
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		for _, toxic := range []string{toxToxicUp, toxToxicDown} {
			_, _ = tox.deleteToxic(cleanupCtx, "store1", toxic)
		}
	})

	base := time.Now().UnixNano()
	insertRange := func(from, count int) error {
		_, err := execSQL(ctx, comp, "pg-store1", fmt.Sprintf(
			`INSERT INTO sale (site_id, sale_id, status, total, paid_at)
			 SELECT 'store1', %d + g, 'completed', (g + 1)::numeric * 1.25, now()
			 FROM generate_series(0, %d) g`, base+int64(from), count-1))
		return err
	}
	if err := insertRange(0, 5); err != nil {
		t.Fatalf("write first batch during cut: %v", err)
	}
	if err := sleepCtx(ctx, 15*time.Second); err != nil {
		t.Fatalf("hold cut: %v", err)
	}
	if err := insertRange(5, 5); err != nil {
		t.Fatalf("write second batch during cut: %v", err)
	}
	if err := sleepCtx(ctx, 15*time.Second); err != nil {
		t.Fatalf("hold cut: %v", err)
	}

	// Nothing written during the cut may have reached the hub yet.
	raw, err := querySQL(ctx, comp, "pg-hub", fmt.Sprintf(
		`SELECT count(*) FROM sale WHERE site_id = 'store1' AND sale_id BETWEEN %d AND %d`,
		base, base+9))
	if err != nil {
		t.Fatalf("check hub during cut: %v", err)
	}
	if strings.TrimSpace(raw) != "0" {
		t.Fatalf("store1 link was not cut: hub received %s rows during the 30s cut", raw)
	}

	for _, toxic := range []string{toxToxicUp, toxToxicDown} {
		if _, err := tox.deleteToxic(ctx, "store1", toxic); err != nil {
			t.Fatalf("remove toxiproxy toxic %s: %v", toxic, err)
		}
	}
	restored = true

	waitCtx, waitCancel := context.WithTimeout(ctx, 3*time.Minute)
	defer waitCancel()
	if err := waitForSQL(waitCtx, comp, "pg-hub", fmt.Sprintf(
		`SELECT count(*) FROM sale WHERE site_id = 'store1' AND sale_id BETWEEN %d AND %d`,
		base, base+9), "10"); err != nil {
		t.Fatalf("store1 did not catch up after link restore: %v", err)
	}
	got, err := querySQL(ctx, comp, "pg-store1", fmt.Sprintf(
		`SELECT count(*) FROM sale WHERE site_id = 'store1' AND sale_id BETWEEN %d AND %d`,
		base, base+9))
	if err != nil {
		t.Fatalf("check store1 rows after restore: %v", err)
	}
	if strings.TrimSpace(got) != "10" {
		t.Fatalf("store1 rows after restore = %s, want 10", got)
	}
}

// TestSmoke7_HubKillNoLossNoDuplicate checks that killing hub-1 mid-batch loses and duplicates nothing.
func TestSmoke7_HubKillNoLossNoDuplicate(t *testing.T) {
	s := getStack(t)
	comp := s.comp
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	const rowCount = 20000
	base := time.Now().UnixNano()

	// Hold a SHARE lock on the hub's sale table so the batch is definitely in
	// flight (blocked in apply) when hub-1 is killed.
	lockCtx, cancelLock := context.WithCancel(context.Background())
	defer cancelLock()
	lockCmd := exec.CommandContext(lockCtx, "docker", comp.args( //nolint:gosec // docker CLI with test-controlled lock statement
		"exec", "-T", "-e", "PGAPPNAME=hubsync-smoke-lock", "pg-hub",
		"psql", "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1",
		"-c", "BEGIN; LOCK TABLE public.sale IN SHARE MODE; SELECT pg_sleep(120);")...)
	var lockBuf bytes.Buffer
	lockCmd.Stdout = &lockBuf
	lockCmd.Stderr = &lockBuf
	if err := lockCmd.Start(); err != nil {
		t.Fatalf("start hub lock session: %v", err)
	}
	lockDone := make(chan struct{})
	go func() {
		_ = lockCmd.Wait()
		close(lockDone)
	}()
	terminateLock := func() {
		termCtx, termCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer termCancel()
		_, _ = querySQL(termCtx, comp, "pg-hub",
			`SELECT count(*) FROM (
			   SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			   WHERE application_name = 'hubsync-smoke-lock'
			 ) s`)
		select {
		case <-lockDone:
		case <-time.After(5 * time.Second):
			cancelLock()
			<-lockDone
		}
	}
	defer terminateLock()

	lockCtxReady, readyCancel := context.WithTimeout(ctx, 30*time.Second)
	_, err := waitForSQLMatch(lockCtxReady, comp, "pg-hub",
		`SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
		 WHERE c.relname = 'sale' AND l.mode = 'ShareLock' AND l.granted`,
		pollInterval, func(raw string) bool {
			n, err := parseCount(raw)
			return err == nil && n >= 1
		})
	readyCancel()
	if err != nil {
		t.Fatalf("hub sale table lock not acquired: %v\nlock output: %s", err, lockBuf.String())
	}

	insertDone := make(chan error, 1)
	go func() {
		_, err := execSQL(ctx, comp, "pg-store1", fmt.Sprintf(
			`INSERT INTO sale (site_id, sale_id, status, total, paid_at)
			 SELECT 'store1', %d + g, 'completed', (g %% 1000)::numeric / 10, now()
			 FROM generate_series(0, %d) g`, base, rowCount-1))
		insertDone <- err
	}()

	// Wait until the hub apply transaction is blocked on our lock. That proves
	// the batch left store1 and is in flight.
	blockedCtx, blockedCancel := context.WithTimeout(ctx, 3*time.Minute)
	_, err = waitForSQLMatch(blockedCtx, comp, "pg-hub",
		`SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
		 WHERE c.relname = 'sale' AND l.mode = 'RowExclusiveLock' AND NOT l.granted`,
		pollInterval, func(raw string) bool {
			n, err := parseCount(raw)
			return err == nil && n >= 1
		})
	blockedCancel()
	if err != nil {
		t.Fatalf("batch never reached the hub apply lock: %v", err)
	}

	if out, err := comp.run(ctx, "kill", "hub-1"); err != nil {
		t.Fatalf("kill hub-1: %v\n%s", err, out)
	}

	// Release the lock so the surviving or restarted hub can finish the batch.
	terminateLock()

	waitLockGone, lockGoneCancel := context.WithTimeout(ctx, 15*time.Second)
	_ = waitForSQL(waitLockGone, comp, "pg-hub",
		`SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
		 WHERE c.relname = 'sale' AND l.mode = 'ShareLock' AND l.granted`, "0")
	lockGoneCancel()

	select {
	case err := <-insertDone:
		if err != nil {
			t.Fatalf("large write on store1: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("large write on store1 did not finish")
	}

	if out, err := comp.run(ctx, "start", "hub-1"); err != nil {
		t.Fatalf("restart hub-1: %v\n%s", err, out)
	}
	healthCtx, healthCancel := context.WithTimeout(ctx, 3*time.Minute)
	if err := waitExecOK(healthCtx, comp, "hub-1", "/healthcheck"); err != nil {
		healthCancel()
		t.Fatalf("hub-1 did not become healthy after restart: %v", err)
	}
	healthCancel()

	waitCtx, waitCancel := context.WithTimeout(ctx, 4*time.Minute)
	defer waitCancel()
	if err := waitForSQL(waitCtx, comp, "pg-hub", fmt.Sprintf(
		`SELECT count(*) FROM sale WHERE site_id = 'store1' AND sale_id BETWEEN %d AND %d`,
		base, base+rowCount-1), strconv.Itoa(rowCount)); err != nil {
		t.Fatalf("rows lost after hub-1 kill: %v", err)
	}

	// Wait for store1's sending side to mark the batch acked, then compare
	// row counts and full-table checksums.
	ackCtx, ackCancel := context.WithTimeout(ctx, 2*time.Minute)
	if err := waitForSQL(ackCtx, comp, "pg-store1",
		`SELECT count(*) FROM hs_batch WHERE status IN ('ready','sent','failed')`, "0"); err != nil {
		ackCancel()
		t.Fatalf("store1 batches did not settle after hub-1 restart: %v", err)
	}
	ackCancel()

	saleSpecs := []tableSpec{{key: "public.sale", name: "public.sale", pk: []string{"site_id", "sale_id"}}}
	hubCS, err := nodeTableChecksums(ctx, comp, "pg-hub", saleSpecs)
	if err != nil {
		t.Fatalf("hub sale checksum: %v", err)
	}
	storeCS, err := nodeTableChecksums(ctx, comp, "pg-store1", saleSpecs)
	if err != nil {
		t.Fatalf("store1 sale checksum: %v", err)
	}
	if hubCS["public.sale"] != storeCS["public.sale"] {
		t.Fatalf("sale checksum mismatch after kill: hub=%+v store1=%+v", hubCS["public.sale"], storeCS["public.sale"])
	}

	raw, err := querySQL(ctx, comp, "pg-hub",
		`SELECT count(*) || '|' ||
		        count(DISTINCT batch_id) || '|' ||
		        (SELECT count(*) FROM (
		           SELECT peer, batch_id FROM hs_applied_batch
		           GROUP BY peer, batch_id HAVING count(*) > 1
		         ) d)
		 FROM hs_applied_batch WHERE peer = 'store1'`)
	if err != nil {
		t.Fatalf("check hs_applied_batch: %v", err)
	}
	parts := strings.Split(strings.TrimSpace(raw), "|")
	if len(parts) != 3 {
		t.Fatalf("unexpected hs_applied_batch summary %q", raw)
	}
	total, err1 := parseCount(parts[0])
	distinct, err2 := parseCount(parts[1])
	dups, err3 := parseCount(parts[2])
	if err1 != nil || err2 != nil || err3 != nil {
		t.Fatalf("parse hs_applied_batch summary %q", raw)
	}
	if total == 0 || total != distinct || dups != 0 {
		t.Fatalf("hs_applied_batch duplicate application: total=%d distinct=%d duplicate_groups=%d",
			total, distinct, dups)
	}
}

// TestSmoke8_CrossNodeChecksums checks that row counts and per-table checksums match on every node.
func TestSmoke8_CrossNodeChecksums(t *testing.T) {
	s := getStack(t)
	comp := s.comp
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cs, mismatches, err := waitForConvergence(ctx, comp)
	if err != nil {
		diagCtx, diagCancel := context.WithTimeout(context.Background(), 3*time.Minute)
		dumpLogs(t, diagCtx, comp)
		diagCancel()
		writeChecksumFailure(t, cs, mismatches, err)
		t.Fatalf("cross-node checksum mismatch: %v", err)
	}
}

type tableSpec struct {
	key   string
	name  string
	pk    []string
	where string
}

func checksumSpecs() []tableSpec {
	return []tableSpec{
		{key: "public.product", name: "public.product", pk: []string{"product_id"}},
		{key: "public.price", name: "public.price", pk: []string{"store_id", "product_id"}},
		{key: "public.price@store1", name: "public.price", pk: []string{"store_id", "product_id"}, where: "x.store_id = 'store1'"},
		{key: "public.price@store2", name: "public.price", pk: []string{"store_id", "product_id"}, where: "x.store_id = 'store2'"},
		{key: "public.sale", name: "public.sale", pk: []string{"site_id", "sale_id"}},
		{key: "public.sale_line", name: "public.sale_line", pk: []string{"site_id", "sale_id", "line_no"}},
		{key: "public.payment", name: "public.payment", pk: []string{"site_id", "payment_id"}},
		{key: "public.stock_movement", name: "public.stock_movement", pk: []string{"site_id", "movement_id"}},
		{key: "public.customer", name: "public.customer", pk: []string{"customer_id"}},
		{key: "public.stocktake", name: "public.stocktake", pk: []string{"store_id", "stocktake_id"}},
		{key: "public.stocktake_line", name: "public.stocktake_line", pk: []string{"store_id", "stocktake_id", "line_no"}},
		{key: "public.stock_adjustment", name: "public.stock_adjustment", pk: []string{"store_id", "stocktake_id", "adjustment_no"}},
	}
}

func buildChecksumSQL(specs []tableSpec) string {
	parts := make([]string, 0, len(specs))
	for _, sp := range specs {
		order := make([]string, len(sp.pk))
		for i, col := range sp.pk {
			order[i] = "x." + col
		}
		where := ""
		if sp.where != "" {
			where = " WHERE " + sp.where
		}
		parts = append(parts, fmt.Sprintf(
			"SELECT '%s', count(*), md5(COALESCE(string_agg(row_to_json(x)::text, E'\\n' ORDER BY %s), '')) FROM %s x%s",
			sp.key, strings.Join(order, ", "), sp.name, where))
	}
	return strings.Join(parts, " UNION ALL ")
}

func parseChecksumOutput(raw string) (map[string]tableChecksum, error) {
	out := make(map[string]tableChecksum)
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		parts := strings.Split(line, "|")
		if len(parts) != 3 {
			return nil, fmt.Errorf("unexpected checksum line %q", line)
		}
		n, err := parseCount(parts[1])
		if err != nil {
			return nil, err
		}
		out[parts[0]] = tableChecksum{RowCount: n, MD5: parts[2]}
	}
	return out, nil
}

func nodeTableChecksums(ctx context.Context, comp composeCmd, service string, specs []tableSpec) (map[string]tableChecksum, error) {
	raw, err := querySQL(ctx, comp, service, buildChecksumSQL(specs))
	if err != nil {
		return nil, err
	}
	return parseChecksumOutput(raw)
}

func allNodeChecksums(ctx context.Context, comp composeCmd) (map[string]map[string]tableChecksum, error) {
	specs := checksumSpecs()
	out := make(map[string]map[string]tableChecksum, 3)
	for node, service := range map[string]string{
		"hub": "pg-hub", "store1": "pg-store1", "store2": "pg-store2",
	} {
		cs, err := nodeTableChecksums(ctx, comp, service, specs)
		if err != nil {
			return nil, fmt.Errorf("checksums on %s: %w", node, err)
		}
		out[node] = cs
	}
	return out, nil
}

func expectedChecksumMismatches(nodes map[string]map[string]tableChecksum) []checksumMismatch {
	hub, store1, store2 := nodes["hub"], nodes["store1"], nodes["store2"]
	var out []checksumMismatch

	// Hub-owned and shared tables that must exist identically on every node.
	allNodes := map[string]map[string]tableChecksum{
		"hub":    {"public.product": hub["public.product"], "public.customer": hub["public.customer"]},
		"store1": {"public.product": store1["public.product"], "public.customer": store1["public.customer"]},
		"store2": {"public.product": store2["public.product"], "public.customer": store2["public.customer"]},
	}
	out = append(out, compareChecksums(allNodes)...)

	// Spoke-owned tables live on their origin store and the hub, and must not
	// reach the other store (there is no store->store route for them).
	store1Tables := []string{
		"public.sale", "public.sale_line", "public.payment", "public.stock_movement",
		"public.stocktake", "public.stocktake_line", "public.stock_adjustment",
	}
	spokePair := map[string]map[string]tableChecksum{
		"hub":    {},
		"store1": {},
	}
	for _, table := range store1Tables {
		spokePair["hub"][table] = hub[table]
		spokePair["store1"][table] = store1[table]
		if store2[table].RowCount != 0 {
			out = append(out, checksumMismatch{
				Table:  table,
				Node:   "store2",
				Reason: fmt.Sprintf("row_count=%d, want 0 (spoke-owned table must not reach store2)", store2[table].RowCount),
			})
		}
	}
	out = append(out, compareChecksums(spokePair)...)

	// Price is filtered per store: each store must match the hub's rows for it.
	price1 := map[string]map[string]tableChecksum{
		"hub":    {"public.price": hub["public.price@store1"]},
		"store1": {"public.price": store1["public.price"]},
	}
	out = append(out, compareChecksums(price1)...)
	price2 := map[string]map[string]tableChecksum{
		"hub":    {"public.price": hub["public.price@store2"]},
		"store2": {"public.price": store2["public.price"]},
	}
	out = append(out, compareChecksums(price2)...)
	if hub["public.price"].RowCount != hub["public.price@store1"].RowCount+hub["public.price@store2"].RowCount {
		out = append(out, checksumMismatch{
			Table: "public.price",
			Node:  "hub",
			Reason: fmt.Sprintf("row count %d != store1 %d + store2 %d",
				hub["public.price"].RowCount, hub["public.price@store1"].RowCount, hub["public.price@store2"].RowCount),
		})
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].Table != out[j].Table {
			return out[i].Table < out[j].Table
		}
		if out[i].Node != out[j].Node {
			return out[i].Node < out[j].Node
		}
		return out[i].Reason < out[j].Reason
	})
	return out
}

func waitForConvergence(ctx context.Context, comp composeCmd) (map[string]map[string]tableChecksum, []checksumMismatch, error) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	var lastCS map[string]map[string]tableChecksum
	var lastMismatch []checksumMismatch
	var lastErr error
	for {
		busy, detail, err := stackBusy(ctx, comp)
		if err != nil {
			lastErr = err
		} else if busy {
			lastErr = fmt.Errorf("stack still busy: %s", detail)
		} else {
			cs, err := allNodeChecksums(ctx, comp)
			if err != nil {
				lastErr = err
			} else {
				lastCS = cs
				lastMismatch = expectedChecksumMismatches(cs)
				lastErr = nil
				if len(lastMismatch) == 0 {
					return cs, nil, nil
				}
			}
		}
		select {
		case <-ctx.Done():
			if len(lastMismatch) > 0 {
				return lastCS, lastMismatch, fmt.Errorf("%w: %d mismatches: %v", ctx.Err(), len(lastMismatch), lastMismatch)
			}
			if lastErr != nil {
				return lastCS, lastMismatch, fmt.Errorf("%w: %v", ctx.Err(), lastErr)
			}
			return lastCS, lastMismatch, ctx.Err()
		case <-ticker.C:
		}
	}
}

func stackBusy(ctx context.Context, comp composeCmd) (bool, string, error) {
	for _, service := range []string{"pg-hub", "pg-store1", "pg-store2"} {
		raw, err := querySQL(ctx, comp, service,
			`SELECT count(*) FROM hs_batch WHERE status IN ('ready','sent','failed')`)
		if err != nil {
			return false, "", fmt.Errorf("open batches on %s: %w", service, err)
		}
		n, err := parseCount(raw)
		if err != nil {
			return false, "", err
		}
		if n != 0 {
			return true, fmt.Sprintf("%s has %d open batches", service, n), nil
		}
	}
	for _, service := range []string{"pg-store1", "pg-store2"} {
		raw, err := querySQL(ctx, comp, service,
			`SELECT count(*) FROM hs_channel c
			 WHERE coalesce((SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = c.channel), 0)
			     < coalesce((SELECT max(commit_no) FROM hs_txn t WHERE t.channel = c.channel), 0)`)
		if err != nil {
			return false, "", fmt.Errorf("unacked store commits on %s: %w", service, err)
		}
		n, err := parseCount(raw)
		if err != nil {
			return false, "", err
		}
		if n != 0 {
			return true, fmt.Sprintf("%s has %d channels behind the hub cursor", service, n), nil
		}
	}
	return false, "", nil
}

func writeChecksumFailure(t *testing.T, nodes map[string]map[string]tableChecksum, mismatches []checksumMismatch, cause error) {
	t.Helper()
	if err := os.MkdirAll("out", 0o755); err != nil {
		t.Logf("create out dir: %v", err)
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "cause: %v\n", cause)
	for _, m := range mismatches {
		fmt.Fprintf(&b, "mismatch: table=%s node=%s reason=%s\n", m.Table, m.Node, m.Reason)
	}
	for _, node := range []string{"hub", "store1", "store2"} {
		for _, key := range sortedKeys(nodes[node]) {
			cs := nodes[node][key]
			fmt.Fprintf(&b, "checksum: node=%s table=%s rows=%d md5=%s\n", node, key, cs.RowCount, cs.MD5)
		}
	}
	if err := os.WriteFile("out/checksum-mismatch.log", []byte(b.String()), 0o644); err != nil {
		t.Logf("write checksum mismatch log: %v", err)
	}
}

func sortedKeys(m map[string]tableChecksum) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

type toxiproxyClient struct {
	base string
	http *http.Client
}

func newToxiproxyClient(ctx context.Context, comp composeCmd) (*toxiproxyClient, error) {
	psOut, err := comp.run(ctx, "ps", "-q", "toxiproxy")
	if err != nil {
		return nil, fmt.Errorf("find toxiproxy container: %w", err)
	}
	var id string
	for _, field := range strings.Fields(psOut) {
		id = field
		break
	}
	if id == "" {
		return nil, fmt.Errorf("toxiproxy container id not found in %q", psOut)
	}
	inspect, err := exec.CommandContext(ctx, "docker", "inspect", "-f", //nolint:gosec // container id comes from compose ps
		"{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", id).CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("inspect toxiproxy: %w\n%s", err, inspect)
	}
	fields := strings.Fields(string(inspect))
	if len(fields) == 0 {
		return nil, fmt.Errorf("toxiproxy container has no network address: %q", inspect)
	}
	c := &toxiproxyClient{
		base: "http://" + fields[0] + ":8474",
		http: &http.Client{Timeout: 5 * time.Second},
	}
	status, body, err := c.do(ctx, http.MethodGet, "/proxies", nil)
	if err != nil {
		return nil, fmt.Errorf("toxiproxy GET /proxies: %w", err)
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("toxiproxy GET /proxies: status %d body %q", status, body)
	}
	return c, nil
}

func (c *toxiproxyClient) do(ctx context.Context, method, path string, body any) (int, string, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, "", err
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, reader)
	if err != nil {
		return 0, "", err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		return resp.StatusCode, "", err
	}
	return resp.StatusCode, strings.TrimSpace(string(payload)), nil
}

func (c *toxiproxyClient) createTimeoutToxic(ctx context.Context, proxy, name, stream string) error {
	body := map[string]any{
		"name":       name,
		"type":       "timeout",
		"stream":     stream,
		"attributes": map[string]any{"timeout": 0},
	}
	status, resp, err := c.do(ctx, http.MethodPost, "/proxies/"+proxy+"/toxics", body)
	if err != nil {
		return err
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("create toxic %s on %s: status %d body %q", name, proxy, status, resp)
	}
	return nil
}

func (c *toxiproxyClient) deleteToxic(ctx context.Context, proxy, name string) (int, error) {
	status, resp, err := c.do(ctx, http.MethodDelete, "/proxies/"+proxy+"/toxics/"+name, nil)
	if err != nil {
		return 0, err
	}
	if status != http.StatusNoContent && status != http.StatusOK && status != http.StatusNotFound {
		return status, fmt.Errorf("delete toxic %s on %s: status %d body %q", name, proxy, status, resp)
	}
	return status, nil
}
