-- Insert both DDLs before CREATE TEMPORARY TABLE kafka_events.
CREATE TABLE IF NOT EXISTS lake.bronze.products (
 payload STRING,
 topic STRING,
 partition_id INT,
 kafka_offset BIGINT,
 kafka_ts TIMESTAMP_LTZ(3),
 ingested_at TIMESTAMP_LTZ(3)
) WITH (
 'format-version'='2', 'write.format.default'='parquet',
 'write.metadata.delete-after-commit.enabled'='true',
 'write.metadata.previous-versions-max'='20',
 'flink.max-continuous-empty-commits'='360'
);
CREATE TABLE IF NOT EXISTS lake.bronze.price_offers (
 payload STRING,
 topic STRING,
 partition_id INT,
 kafka_offset BIGINT,
 kafka_ts TIMESTAMP_LTZ(3),
 ingested_at TIMESTAMP_LTZ(3)
) WITH (
 'format-version'='2', 'write.format.default'='parquet',
 'write.metadata.delete-after-commit.enabled'='true',
 'write.metadata.previous-versions-max'='20',
 'flink.max-continuous-empty-commits'='360'
);

-- Replace topic-pattern INSIDE kafka_events; keep its other properties.
 'topic-pattern'='cdc.public.(orders|payments|refunds|products|price_offers)',

-- Add both INSERTs INSIDE the existing EXECUTE STATEMENT SET, before END;.
INSERT INTO lake.bronze.products
SELECT payload, topic, partition_id, kafka_offset, kafka_ts, CURRENT_TIMESTAMP
FROM kafka_events WHERE payload IS NOT NULL AND topic = 'cdc.public.products';
INSERT INTO lake.bronze.price_offers
SELECT payload, topic, partition_id, kafka_offset, kafka_ts, CURRENT_TIMESTAMP
FROM kafka_events WHERE payload IS NOT NULL AND topic = 'cdc.public.price_offers';
