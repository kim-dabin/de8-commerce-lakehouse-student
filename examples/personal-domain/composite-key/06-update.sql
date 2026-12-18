-- Stage 2 (update): one key (SELLER-A, PD-001); SELLER-A/PD-002 keeps 7.
UPDATE seller_stock SET stock=2 WHERE seller_id='SELLER-A' AND product_id='PD-001';
SELECT * FROM seller_stock ORDER BY seller_id, product_id;
