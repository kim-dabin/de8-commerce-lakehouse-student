-- Run once AFTER connector update, Flink submission and a completed checkpoint.
-- These INSERTs produce op=c on an already running connector (not snapshot op=r).
BEGIN;
INSERT INTO products VALUES ('PD-001', 'Sample product'), ('PD-002', 'No offers product');
INSERT INTO price_offers VALUES
 ('OF-001', 'PD-001', 'SELLER-A', 10000, 'active'),
 ('OF-002', 'PD-001', 'SELLER-B', 12000, 'active'),
 ('OF-003', 'PD-001', 'SELLER-C', 14000, 'active');
COMMIT;
SELECT * FROM products ORDER BY product_id;
SELECT * FROM price_offers ORDER BY offer_id;
