-- Stage 3 (delete): one key (SELLER-B, PD-001); Silver keeps the row with is_deleted=true.
DELETE FROM seller_stock WHERE seller_id='SELLER-B' AND product_id='PD-001';
SELECT * FROM seller_stock ORDER BY seller_id, product_id;
