-- Apply to the running source database after the products/price_offers example (FK to products).
-- Keep the table empty until ingestion is ready; seed with 05-create.sql.
CREATE TABLE seller_stock (
 seller_id text NOT NULL,
 product_id text NOT NULL REFERENCES products(product_id),
 stock bigint NOT NULL CHECK (stock >= 0),
 status text NOT NULL CHECK (status IN ('active', 'stopped')),
 PRIMARY KEY (seller_id, product_id)
);
ALTER TABLE seller_stock REPLICA IDENTITY FULL;
ALTER PUBLICATION cdc_lab ADD TABLE seller_stock;
