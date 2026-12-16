-- Hubsync demo POS schema (hub node).
-- Demo data only: application tables are synced later by hubsync admin.
-- Rules (spec section 3):
--   * every table has a primary key, no multi-writer serial keys;
--   * foreign keys between synced tables stay inside one channel and are
--     DEFERRABLE INITIALLY IMMEDIATE.

BEGIN;

-- catalog channel (hub -> store)

CREATE TABLE product (
  product_id uuid PRIMARY KEY,
  sku        text NOT NULL,
  name       text NOT NULL,
  category   text,
  unit       text NOT NULL DEFAULT 'EA',
  active     boolean NOT NULL DEFAULT true,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE price (
  store_id   text NOT NULL,
  product_id uuid NOT NULL REFERENCES product (product_id) DEFERRABLE INITIALLY IMMEDIATE,
  currency   char(3) NOT NULL DEFAULT 'IDR',
  price      numeric(14,2) NOT NULL CHECK (price >= 0),
  effective_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, product_id)
);

-- trading channel (store -> hub)

CREATE TABLE sale (
  site_id    text NOT NULL,
  sale_id    bigint NOT NULL,
  customer_id uuid,
  status     text NOT NULL DEFAULT 'completed',
  total      numeric(14,2) NOT NULL DEFAULT 0,
  paid_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (site_id, sale_id)
);

CREATE TABLE sale_line (
  site_id    text NOT NULL,
  sale_id    bigint NOT NULL,
  line_no    int NOT NULL,
  product_id uuid NOT NULL,
  qty        numeric(14,3) NOT NULL,
  unit_price numeric(14,2) NOT NULL,
  PRIMARY KEY (site_id, sale_id, line_no),
  FOREIGN KEY (site_id, sale_id) REFERENCES sale (site_id, sale_id) DEFERRABLE INITIALLY IMMEDIATE
);

CREATE TABLE payment (
  site_id    text NOT NULL,
  payment_id bigint NOT NULL,
  sale_id    bigint NOT NULL,
  method     text NOT NULL,
  amount     numeric(14,2) NOT NULL,
  paid_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (site_id, payment_id),
  FOREIGN KEY (site_id, sale_id) REFERENCES sale (site_id, sale_id) DEFERRABLE INITIALLY IMMEDIATE
);

CREATE TABLE stock_movement (
  site_id     text NOT NULL,
  movement_id bigint NOT NULL,
  product_id  uuid NOT NULL,
  kind        text NOT NULL CHECK (kind IN ('sale','return','receiving','transfer')),
  qty         numeric(14,3) NOT NULL,
  at          timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (site_id, movement_id)
);

-- shared channel (last-write-wins, soft delete)

CREATE TABLE customer (
  customer_id uuid PRIMARY KEY,
  name        text NOT NULL,
  phone       text,
  email       text,
  updated_at  timestamptz NOT NULL,
  updated_by  text NOT NULL,
  deleted_at  timestamptz
);

-- stocktake channel (store -> hub)

CREATE TABLE stocktake (
  store_id     text NOT NULL,
  stocktake_id bigint NOT NULL,
  status       text NOT NULL CHECK (status IN ('counting','posted','cancelled')),
  started_at   timestamptz NOT NULL DEFAULT now(),
  posted_at    timestamptz,
  PRIMARY KEY (store_id, stocktake_id)
);

CREATE TABLE stocktake_line (
  store_id     text NOT NULL,
  stocktake_id bigint NOT NULL,
  line_no      int NOT NULL,
  product_id   uuid NOT NULL,
  counted_qty  numeric(14,3) NOT NULL,
  counted_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, stocktake_id, line_no),
  FOREIGN KEY (store_id, stocktake_id) REFERENCES stocktake (store_id, stocktake_id) DEFERRABLE INITIALLY IMMEDIATE
);

CREATE TABLE stock_adjustment (
  store_id     text NOT NULL,
  stocktake_id bigint NOT NULL,
  adjustment_no int NOT NULL,
  product_id   uuid NOT NULL,
  qty_delta    numeric(14,3) NOT NULL,
  at           timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, stocktake_id, adjustment_no),
  FOREIGN KEY (store_id, stocktake_id) REFERENCES stocktake (store_id, stocktake_id) DEFERRABLE INITIALLY IMMEDIATE
);

-- Demo catalog rows (hub only).
INSERT INTO product (product_id, sku, name, category, unit) VALUES
  ('01940000-0000-7000-8000-000000000001', 'SKU-001', 'Arabica Coffee 250g', 'Beverages', 'EA'),
  ('01940000-0000-7000-8000-000000000002', 'SKU-002', 'UHT Milk 1L', 'Dairy', 'EA'),
  ('01940000-0000-7000-8000-000000000003', 'SKU-003', 'White Rice 5kg', 'Pantry', 'BAG');

COMMIT;
