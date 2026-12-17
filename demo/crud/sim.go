package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sync/atomic"
	"time"
)

// simulator makes a node write on its own so the demo shows sync under load.
// Each node writes only what it owns: the hub edits products, a store rings up
// sales, and every node edits shared customers (last write wins).
type simulator struct {
	rate atomic.Int64 // writes per second, 0 = off
	n    atomic.Int64 // writes done
}

// simIntN returns a pseudo-random int in [0, n). It only picks fake demo
// data (which row to touch, a made-up price or phone number), so a fast,
// non-cryptographic generator is the right tool.
func simIntN(n int) int {
	return rand.IntN(n) //nolint:gosec // G404: fake demo data, not security sensitive
}

func (a *app) runSim(ctx context.Context) {
	for ctx.Err() == nil {
		rate := a.sim.rate.Load()
		if rate <= 0 {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if err := a.simOnce(ctx); err != nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		a.sim.n.Add(1)
		time.Sleep(time.Second / time.Duration(rate))
	}
}

func (a *app) simOnce(ctx context.Context) error {
	// One in four writes touches a shared customer, the rest are node-owned.
	if simIntN(4) == 0 {
		return a.simCustomer(ctx)
	}
	if a.isHub() {
		return a.simProduct(ctx)
	}
	return a.simSale(ctx)
}

func (a *app) simProduct(ctx context.Context) error {
	if simIntN(3) == 0 {
		_, err := a.pool.Exec(ctx,
			`INSERT INTO product (product_id, sku, name, category)
			 VALUES (gen_random_uuid(), $1, $2, 'sim')`,
			fmt.Sprintf("SIM-%d", time.Now().UnixMicro()), fmt.Sprintf("Sim item %d", simIntN(1000)))
		return err
	}
	_, err := a.pool.Exec(ctx,
		`UPDATE product SET name = $1
		 WHERE product_id = (SELECT product_id FROM product WHERE category = 'sim' ORDER BY random() LIMIT 1)`,
		fmt.Sprintf("Sim item %d", simIntN(1000)))
	return err
}

func (a *app) simSale(ctx context.Context) error {
	var pid string
	if err := a.pool.QueryRow(ctx,
		`SELECT product_id::text FROM product WHERE active ORDER BY random() LIMIT 1`).Scan(&pid); err != nil {
		return err
	}
	id := time.Now().UnixMicro()
	price := float64(5000 + simIntN(40)*500)
	tx, err := a.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if _, err := tx.Exec(ctx,
		`INSERT INTO sale (site_id, sale_id, total, paid_at) VALUES ($1, $2, $3, now())`,
		a.node, id, price); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO sale_line (site_id, sale_id, line_no, product_id, qty, unit_price)
		 VALUES ($1, $2, 1, $3, 1, $4)`, a.node, id, pid, price); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (a *app) simCustomer(ctx context.Context) error {
	if simIntN(3) == 0 {
		_, err := a.pool.Exec(ctx,
			`INSERT INTO customer (customer_id, name, updated_at, updated_by)
			 VALUES (gen_random_uuid(), $1, now(), $2)`,
			fmt.Sprintf("Sim customer %d", simIntN(10000)), a.node)
		return err
	}
	_, err := a.pool.Exec(ctx,
		`UPDATE customer SET phone = $1
		 WHERE customer_id = (SELECT customer_id FROM customer
		                       WHERE deleted_at IS NULL AND name LIKE 'Sim customer%' ORDER BY random() LIMIT 1)`,
		fmt.Sprintf("08%09d", simIntN(1000000000)))
	return err
}

func (a *app) getSim(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]int64{"rate": a.sim.rate.Load(), "writes": a.sim.n.Load()})
}

func (a *app) setSim(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Rate int64 `json:"rate"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Rate < 0 || in.Rate > 50 {
		fail(w, 400, fmt.Errorf("rate must be 0 to 50 writes per second"))
		return
	}
	a.sim.rate.Store(in.Rate)
	a.getSim(w, r)
}
