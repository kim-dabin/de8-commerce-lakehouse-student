-- Stage 1 (new): three rows; SELLER-A has two products, so seller_id alone is not a key.
INSERT INTO seller_stock VALUES ('SELLER-A', 'PD-001', 5, 'active'), ('SELLER-B', 'PD-001', 3, 'active'), ('SELLER-A', 'PD-002', 7, 'active');
SELECT * FROM seller_stock ORDER BY seller_id, product_id;
