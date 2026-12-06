-- Apply to the running source database before enabling the added tables.
-- Keep these tables empty until ingestion is ready; seed with 06-seed-create.sql.
CREATE TABLE products (
 product_id text PRIMARY KEY,
 product_name text NOT NULL
);
CREATE TABLE price_offers (
 offer_id text PRIMARY KEY,
 product_id text NOT NULL REFERENCES products(product_id),
 seller_id text NOT NULL,
 price bigint NOT NULL CHECK (price >= 0),
 status text NOT NULL CHECK (status IN ('active', 'stopped'))
);
ALTER TABLE products REPLICA IDENTITY FULL;
ALTER TABLE price_offers REPLICA IDENTITY FULL;
ALTER PUBLICATION cdc_lab ADD TABLE products, price_offers;
