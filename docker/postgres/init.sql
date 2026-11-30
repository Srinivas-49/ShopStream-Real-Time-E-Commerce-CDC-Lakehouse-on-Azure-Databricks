CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN
  NEW.updated_at := now();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE customers (
  customer_id   SERIAL PRIMARY KEY,
  first_name    TEXT NOT NULL,
  last_name     TEXT NOT NULL,
  email         TEXT NOT NULL UNIQUE,
  phone         TEXT,
  city          TEXT NOT NULL,
  country       TEXT NOT NULL,
  segment       TEXT NOT NULL DEFAULT 'BRONZE',
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE products (
  product_id    SERIAL PRIMARY KEY,
  sku           TEXT NOT NULL UNIQUE,
  name          TEXT NOT NULL,
  category      TEXT NOT NULL,
  price         NUMERIC(10,2) NOT NULL CHECK (price >= 0),
  currency      CHAR(3) NOT NULL DEFAULT 'USD',
  is_active     BOOLEAN NOT NULL DEFAULT TRUE,
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE orders (
  order_id      BIGSERIAL PRIMARY KEY,
  customer_id   INT NOT NULL REFERENCES customers(customer_id),
  status        TEXT NOT NULL,
  currency      CHAR(3) NOT NULL,
  order_ts      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE order_items (
  order_item_id BIGSERIAL PRIMARY KEY,
  order_id      BIGINT NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
  product_id    INT NOT NULL REFERENCES products(product_id),
  quantity      INT NOT NULL CHECK (quantity > 0),
  unit_price    NUMERIC(10,2) NOT NULL,
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE reviews (
  review_id     BIGSERIAL PRIMARY KEY,
  product_id    INT NOT NULL REFERENCES products(product_id),
  customer_id   INT NOT NULL REFERENCES customers(customer_id),
  rating        INT NOT NULL CHECK (rating BETWEEN 1 AND 5),
  review_text   TEXT,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_reviews_updated ON reviews(updated_at, review_id);
CREATE INDEX ix_orders_updated  ON orders(updated_at);

CREATE TRIGGER trg_customers_upd BEFORE UPDATE ON customers   FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_products_upd  BEFORE UPDATE ON products    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_orders_upd    BEFORE UPDATE ON orders      FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_items_upd     BEFORE UPDATE ON order_items FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_reviews_upd   BEFORE UPDATE ON reviews     FOR EACH ROW EXECUTE FUNCTION set_updated_at();

ALTER TABLE customers   REPLICA IDENTITY FULL;
ALTER TABLE products    REPLICA IDENTITY FULL;
ALTER TABLE orders      REPLICA IDENTITY FULL;
ALTER TABLE order_items REPLICA IDENTITY FULL;

CREATE TABLE debezium_heartbeat (id INT PRIMARY KEY, ts TIMESTAMPTZ NOT NULL DEFAULT now());
INSERT INTO debezium_heartbeat VALUES (1, now());
CREATE TABLE debezium_signal (id VARCHAR(42) PRIMARY KEY, type VARCHAR(32) NOT NULL, data VARCHAR(2048));

INSERT INTO products (sku, name, category, price, currency)
SELECT 'SKU-' || lpad(g::text, 5, '0'),
       'Product ' || g,
       (ARRAY['Electronics','Books','Home','Fashion','Sports','Toys'])[1 + (g % 6)],
       round((5 + random() * 495)::numeric, 2),
       'USD'
FROM generate_series(1, 500) AS g;

INSERT INTO customers (first_name, last_name, email, phone, city, country, segment)
SELECT 'First' || g, 'Last' || g,
       'user' || g || '@example.com',
       '+1-555-' || lpad(g::text, 4, '0'),
       (ARRAY['Seattle','Austin','London','Berlin','Bengaluru','Hyderabad','Toronto','Sydney'])[1 + (g % 8)],
       (ARRAY['US','US','GB','DE','IN','IN','CA','AU'])[1 + (g % 8)],
       (ARRAY['BRONZE','SILVER','GOLD'])[1 + (g % 3)]
FROM generate_series(1, 2000) AS g;

INSERT INTO reviews (product_id, customer_id, rating, review_text)
SELECT 1 + (random() * 499)::int, 1 + (random() * 1999)::int,
       1 + (random() * 4)::int, 'seed review ' || g
FROM generate_series(1, 3000) AS g;
