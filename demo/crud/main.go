// Command crud is a small point-of-sale CRUD app used to show Hubsync moving
// rows between databases. Run one instance per node, each against that node's
// own Postgres database:
//
//	crud -node store-1 -dsn postgres://.../demo_store_1 -addr 127.0.0.1:18701
//
// The app never talks to Hubsync itself. It only reads and writes its local
// tables, which is exactly what a real application does.
package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed static
var staticFS embed.FS

type app struct {
	node string
	pool *pgxpool.Pool
	sim  simulator
}

func main() {
	node := flag.String("node", "hub", "node id: hub or store-N")
	dsn := flag.String("dsn", "", "Postgres connection string for this node's database")
	addr := flag.String("addr", "127.0.0.1:18700", "listen address")
	flag.Parse()
	startPprof()
	if *dsn == "" {
		log.Fatal("crud: -dsn is required")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		log.Fatalf("crud: connect: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		log.Fatalf("crud: ping: %v", err)
	}
	a := &app{node: *node, pool: pool}

	mux := http.NewServeMux()
	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		log.Fatal(err)
	}
	mux.Handle("/", http.FileServer(http.FS(sub)))
	go a.runSim(ctx)
	mux.HandleFunc("GET /api/sim", a.getSim)
	mux.HandleFunc("POST /api/sim", a.setSim)
	mux.HandleFunc("GET /api/counts", a.counts)
	mux.HandleFunc("GET /api/info", a.info)
	mux.HandleFunc("GET /api/products", a.listProducts)
	mux.HandleFunc("POST /api/products", a.createProduct)
	mux.HandleFunc("PUT /api/products/{id}", a.updateProduct)
	mux.HandleFunc("GET /api/customers", a.listCustomers)
	mux.HandleFunc("POST /api/customers", a.createCustomer)
	mux.HandleFunc("PUT /api/customers/{id}", a.updateCustomer)
	mux.HandleFunc("DELETE /api/customers/{id}", a.deleteCustomer)
	mux.HandleFunc("GET /api/sales", a.listSales)
	mux.HandleFunc("POST /api/sales", a.createSale)

	log.Printf("crud: node %s listening on http://%s", *node, *addr)
	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(srv.ListenAndServe())
}

func (a *app) isHub() bool { return a.node == "hub" }

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

// queryJSON runs a query that returns a single json value and relays it.
func (a *app) queryJSON(w http.ResponseWriter, r *http.Request, sql string, args ...any) {
	var raw []byte
	if err := a.pool.QueryRow(r.Context(), sql, args...).Scan(&raw); err != nil {
		fail(w, http.StatusInternalServerError, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(raw)
}

func (a *app) info(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]any{"node": a.node, "hub": a.isHub()})
}

func (a *app) counts(w http.ResponseWriter, r *http.Request) {
	a.queryJSON(w, r, `SELECT json_build_object(
		'products',  (SELECT count(*) FROM product),
		'customers', (SELECT count(*) FROM customer WHERE deleted_at IS NULL),
		'sales',     (SELECT count(*) FROM sale))`)
}

// ---- products: written on the hub, delivered to every store ----------------

func (a *app) listProducts(w http.ResponseWriter, r *http.Request) {
	a.queryJSON(w, r, `SELECT coalesce(json_agg(t), '[]'::json) FROM (
		SELECT product_id, sku, name, category, unit, active
		FROM product ORDER BY created_at DESC, sku LIMIT 100) t`)
}

type productIn struct {
	SKU      string `json:"sku"`
	Name     string `json:"name"`
	Category string `json:"category"`
	Active   *bool  `json:"active"`
}

func (a *app) createProduct(w http.ResponseWriter, r *http.Request) {
	if !a.isHub() {
		fail(w, 403, errors.New("products are managed on the hub; this store receives them"))
		return
	}
	var in productIn
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.SKU == "" || in.Name == "" {
		fail(w, 400, errors.New("sku and name are required"))
		return
	}
	_, err := a.pool.Exec(r.Context(),
		`INSERT INTO product (product_id, sku, name, category) VALUES (gen_random_uuid(), $1, $2, NULLIF($3,''))`,
		in.SKU, in.Name, in.Category)
	if err != nil {
		fail(w, 500, err)
		return
	}
	writeJSON(w, 201, map[string]bool{"ok": true})
}

func (a *app) updateProduct(w http.ResponseWriter, r *http.Request) {
	if !a.isHub() {
		fail(w, 403, errors.New("products are managed on the hub; this store receives them"))
		return
	}
	var in productIn
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Name == "" {
		fail(w, 400, errors.New("name is required"))
		return
	}
	active := true
	if in.Active != nil {
		active = *in.Active
	}
	_, err := a.pool.Exec(r.Context(),
		`UPDATE product SET name=$2, category=NULLIF($3,''), active=$4 WHERE product_id=$1`,
		r.PathValue("id"), in.Name, in.Category, active)
	if err != nil {
		fail(w, 500, err)
		return
	}
	writeJSON(w, 200, map[string]bool{"ok": true})
}

// ---- customers: shared, last write wins, soft delete -----------------------

func (a *app) listCustomers(w http.ResponseWriter, r *http.Request) {
	a.queryJSON(w, r, `SELECT coalesce(json_agg(t), '[]'::json) FROM (
		SELECT customer_id, name, phone, email, updated_by, updated_at
		FROM customer WHERE deleted_at IS NULL
		ORDER BY updated_at DESC LIMIT 100) t`)
}

type customerIn struct {
	Name  string `json:"name"`
	Phone string `json:"phone"`
	Email string `json:"email"`
}

// hs_touch() stamps updated_at and updated_by, so the values here are only
// placeholders for the NOT NULL columns.
func (a *app) createCustomer(w http.ResponseWriter, r *http.Request) {
	var in customerIn
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Name == "" {
		fail(w, 400, errors.New("name is required"))
		return
	}
	_, err := a.pool.Exec(r.Context(),
		`INSERT INTO customer (customer_id, name, phone, email, updated_at, updated_by)
		 VALUES (gen_random_uuid(), $1, NULLIF($2,''), NULLIF($3,''), now(), $4)`,
		in.Name, in.Phone, in.Email, a.node)
	if err != nil {
		fail(w, 500, err)
		return
	}
	writeJSON(w, 201, map[string]bool{"ok": true})
}

func (a *app) updateCustomer(w http.ResponseWriter, r *http.Request) {
	var in customerIn
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Name == "" {
		fail(w, 400, errors.New("name is required"))
		return
	}
	_, err := a.pool.Exec(r.Context(),
		`UPDATE customer SET name=$2, phone=NULLIF($3,''), email=NULLIF($4,'') WHERE customer_id=$1`,
		r.PathValue("id"), in.Name, in.Phone, in.Email)
	if err != nil {
		fail(w, 500, err)
		return
	}
	writeJSON(w, 200, map[string]bool{"ok": true})
}

func (a *app) deleteCustomer(w http.ResponseWriter, r *http.Request) {
	_, err := a.pool.Exec(r.Context(),
		`UPDATE customer SET deleted_at = now() WHERE customer_id = $1`, r.PathValue("id"))
	if err != nil {
		fail(w, 500, err)
		return
	}
	writeJSON(w, 200, map[string]bool{"ok": true})
}

// ---- sales: written in a store, delivered to the hub -----------------------

func (a *app) listSales(w http.ResponseWriter, r *http.Request) {
	a.queryJSON(w, r, `SELECT coalesce(json_agg(t), '[]'::json) FROM (
		SELECT s.site_id, s.sale_id::text AS sale_id, s.status, s.total, s.paid_at,
		       c.name AS customer
		FROM sale s LEFT JOIN customer c ON c.customer_id = s.customer_id
		ORDER BY s.paid_at DESC LIMIT 100) t`)
}

type saleIn struct {
	CustomerID string  `json:"customer_id"`
	ProductID  string  `json:"product_id"`
	Qty        float64 `json:"qty"`
	UnitPrice  float64 `json:"unit_price"`
}

func (a *app) createSale(w http.ResponseWriter, r *http.Request) {
	if a.isHub() {
		fail(w, 403, errors.New("sales are rung up in a store; the hub receives them"))
		return
	}
	var in saleIn
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.ProductID == "" || in.Qty <= 0 {
		fail(w, 400, errors.New("product and a positive quantity are required"))
		return
	}
	saleID := time.Now().UnixMicro()
	total := in.Qty * in.UnitPrice
	err := pgx.BeginFunc(r.Context(), a.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(r.Context(),
			`INSERT INTO sale (site_id, sale_id, customer_id, total, paid_at)
			 VALUES ($1, $2, NULLIF($3,'')::uuid, $4, now())`,
			a.node, saleID, in.CustomerID, strconv.FormatFloat(total, 'f', 2, 64)); err != nil {
			return fmt.Errorf("insert sale: %w", err)
		}
		if _, err := tx.Exec(r.Context(),
			`INSERT INTO sale_line (site_id, sale_id, line_no, product_id, qty, unit_price)
			 VALUES ($1, $2, 1, $3, $4, $5)`,
			a.node, saleID, in.ProductID, in.Qty, in.UnitPrice); err != nil {
			return fmt.Errorf("insert sale line: %w", err)
		}
		return nil
	})
	if err != nil {
		fail(w, 500, err)
		return
	}
	writeJSON(w, 201, map[string]bool{"ok": true})
}
