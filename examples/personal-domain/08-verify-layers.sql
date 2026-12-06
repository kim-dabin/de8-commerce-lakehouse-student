-- Run each query with scripts/pipeline.py --sql after the relevant commit/build.
SELECT count(*) FROM lake.bronze.products;
SELECT count(*) FROM lake.bronze.price_offers;
SELECT get_json_object(payload, '$.op') op, count(*) events
FROM lake.bronze.price_offers GROUP BY get_json_object(payload, '$.op');
SELECT topic, partition_id, kafka_offset, get_json_object(payload, '$.op') op,
       get_json_object(payload, '$.before') before_row,
       get_json_object(payload, '$.after') after_row
FROM lake.bronze.price_offers ORDER BY kafka_offset;
SELECT offer_id, price, status, is_deleted, source_lsn, kafka_offset
FROM lake.silver.price_offers ORDER BY offer_id;
SELECT * FROM lake.silver.fct_price_offer ORDER BY offer_id;
SELECT * FROM lake.gold.mart_product_lowest_price ORDER BY product_id;
