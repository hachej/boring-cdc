-- PostgreSQL oracle, after terminal commit
SELECT id, status, amount_cents, md5(items) FROM public.orders ORDER BY id;

-- PostgreSQL transaction 1, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 1 AND 500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 2, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 501 AND 1000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 3, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 1001 AND 1500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 4, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 1501 AND 2000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 5, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 2001 AND 2500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 6, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 2501 AND 3000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 7, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 3001 AND 3500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 8, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 3501 AND 4000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 9, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 1 AND 500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 10, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 501 AND 1000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 11, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 1001 AND 1500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 12, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 1501 AND 2000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 13, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 2001 AND 2500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 14, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 2501 AND 3000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 15, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 3001 AND 3500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 16, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 3501 AND 4000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 17, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 1 AND 500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 18, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 501 AND 1000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 19, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 1001 AND 1500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 20, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 1501 AND 2000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 21, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 2001 AND 2500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 22, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 2501 AND 3000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 23, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 3001 AND 3500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 24, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 3501 AND 4000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 25, items_edit
BEGIN;
UPDATE public.orders SET items=CASE WHEN id=201 THEN ''
 ELSE public.article4_items('edit', id) END WHERE id BETWEEN 2 AND 201;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 26, post_edit_patch
BEGIN;
UPDATE public.orders SET amount_cents=amount_cents+1 WHERE id=2;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 27, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 10001 AND 10500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 28, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 10501 AND 11000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 29, insert
BEGIN;
INSERT INTO public.orders SELECT id, 'created', id * 17 - 31, public.article4_items('insert', id)
FROM generate_series(20001, 20500) AS id;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 30, key_change
BEGIN;
UPDATE public.orders SET id=20501, items=public.article4_items('key_change', 20501)
WHERE id=4001;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 31, terminal
BEGIN;
UPDATE public.orders SET status='fence' WHERE id=20000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- MergeTree parts limits

SELECT name,value FROM system.merge_tree_settings
WHERE name IN ('parts_to_delay_insert','parts_to_throw_insert','max_parts_in_total')
ORDER BY name

-- Required preflight, selector conflicts
SELECT count() FROM boring_cdc.selector_conflicts_v1

-- Required preflight, event identity conflicts
SELECT count() FROM boring_cdc.event_identity_conflicts_v1

-- Live generation
SELECT capture_epoch,generation FROM boring_cdc.live_generation_v1

-- S0 (unmodified, also the SQL input for S3)
/* Canonical current state; FINAL is intentionally absent. Run the two conflict views as a mandatory preflight. */
WITH selected AS (SELECT generation,promotion_fence FROM boring_cdc.live_generation_v1 WHERE capture_epoch={capture_epoch:UInt64}),
dedup AS
(SELECT *,uniqExact(payload_hash) OVER (PARTITION BY capture_epoch,generation,connector_event_id) payload_variants,row_number() OVER (PARTITION BY capture_epoch,generation,connector_event_id,payload_hash ORDER BY connector_event_id) replay_number FROM boring_cdc.event_history_v1 WHERE capture_epoch={capture_epoch:UInt64} AND generation=(SELECT generation FROM selected) AND logical_table_id={logical_table_id:FixedString(64)}),
valid AS (SELECT * FROM dedup WHERE payload_variants=1 AND replay_number=1),
exploded0 AS
(SELECT v.canonical_key,cell.1 column_id,cell.2 state,cell.3 type_oid,cell.4 typmod,cell.5 value_base64,tuple(v.lsn_u64,v.origin_rank,v.transaction_ordinal,v.mutation_ordinal,v.connector_event_id) source_version FROM valid AS v ARRAY JOIN v.columns AS cell),
exploded AS
(SELECT *,countIf(state IN ('explicit_null','explicit_value')) OVER (PARTITION BY canonical_key,column_id ORDER BY source_version ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) predecessor_count FROM exploded0),
invalid_toast AS (SELECT count() invalid_count FROM exploded WHERE state='unchanged_toast' AND predecessor_count=0),
guard AS (SELECT throwIf((SELECT count() FROM boring_cdc.selector_conflicts_v1 WHERE capture_epoch={capture_epoch:UInt64})>0 OR (SELECT count() FROM boring_cdc.event_identity_conflicts_v1 WHERE capture_epoch={capture_epoch:UInt64} AND generation=(SELECT generation FROM selected))>0 OR (SELECT invalid_count FROM invalid_toast)>0,'BCDC_CH_INTEGRITY_CONFLICT') ok),
latest_operation AS (SELECT canonical_key,argMax(tuple(operation,mutation_kind),tuple(lsn_u64,origin_rank,transaction_ordinal,mutation_ordinal,connector_event_id)) latest_mutation FROM valid GROUP BY canonical_key),
cells AS (SELECT canonical_key,column_id,argMaxIf(tuple(state,type_oid,typmod,value_base64),source_version,state IN ('absent_for_schema','explicit_null','explicit_value')) raw_value FROM exploded GROUP BY canonical_key,column_id),
projected_cells AS (SELECT canonical_key,column_id,if(raw_value.1='absent_for_schema',tuple(if(raw_value.1='absent_for_schema','explicit_null',toString(raw_value.1)),raw_value.2,raw_value.3,if(raw_value.1='absent_for_schema','',raw_value.4)),raw_value) value FROM cells),
rows AS (SELECT o.canonical_key AS canonical_key,o.latest_mutation AS latest_mutation,arraySort(x->x.1,groupArray((c.column_id,c.value.1,c.value.2,c.value.3,c.value.4))) explicit_cells FROM latest_operation o LEFT JOIN projected_cells c ON o.canonical_key=c.canonical_key CROSS JOIN guard GROUP BY o.canonical_key,o.latest_mutation)
SELECT canonical_key,explicit_cells FROM rows WHERE latest_mutation.1!='delete' AND latest_mutation.2!='delete' ORDER BY canonical_key;

-- Runtime readback log sample (query text used only to match batch IDs)

SELECT event_time_microseconds,query_duration_ms,read_rows,read_bytes,result_rows,query
FROM system.query_log
WHERE type='QueryFinish' AND initial_user='boring_cdc_runtime' AND query_kind='Select'
  AND positionCaseInsensitive(query,'FROM boring_cdc.event_history_v1 WHERE')>0
  AND positionCaseInsensitive(query,'AND batch_id =')>0
ORDER BY event_time_microseconds

-- Control fixture bench.orders_full
CREATE TABLE bench.orders_full
(id Int64, status String, amount_cents Int64, items Nullable(String), version UInt64, is_deleted UInt8)
ENGINE=ReplacingMergeTree(version,is_deleted) ORDER BY id
SETTINGS fsync_after_insert=1,fsync_part_directory=1

-- Control fixture bench.orders_naive
CREATE TABLE bench.orders_naive
(id Int64, status String, amount_cents Int64, items Nullable(String), version UInt64, is_deleted UInt8)
ENGINE=ReplacingMergeTree(version,is_deleted) ORDER BY id
SETTINGS fsync_after_insert=1,fsync_part_directory=1

-- Active ClickHouse parts (storage)

SELECT concat(database,'.',table) AS target, count() AS parts, sum(rows) AS rows, sum(bytes_on_disk) AS bytes,
       sum(data_compressed_bytes) AS compressed_bytes, sum(data_uncompressed_bytes) AS uncompressed_bytes
FROM system.parts WHERE active AND (database, table) IN (('boring_cdc','event_history_v1'),('bench','orders_full'),('bench','orders_naive'))
GROUP BY target ORDER BY target

-- PostgreSQL relation size (storage)
SELECT pg_total_relation_size('public.orders')

-- S3 view DDL (probe-sql)
CREATE VIEW bench.orders_current AS SELECT reinterpretAsInt64(reverse(base64URLDecode(tupleElement(explicit_cells[1], 5)))) AS id, base64URLDecode(tupleElement(explicit_cells[2], 5)) AS status, reinterpretAsInt64(reverse(base64URLDecode(tupleElement(explicit_cells[3], 5)))) AS amount_cents, base64URLDecode(tupleElement(explicit_cells[4], 5)) AS items FROM (/* Canonical current state; FINAL is intentionally absent. Run the two conflict views as a mandatory preflight. */
WITH selected AS (SELECT generation,promotion_fence FROM boring_cdc.live_generation_v1 WHERE capture_epoch=1),
dedup AS
(SELECT *,uniqExact(payload_hash) OVER (PARTITION BY capture_epoch,generation,connector_event_id) payload_variants,row_number() OVER (PARTITION BY capture_epoch,generation,connector_event_id,payload_hash ORDER BY connector_event_id) replay_number FROM boring_cdc.event_history_v1 WHERE capture_epoch=1 AND generation=(SELECT generation FROM selected) AND logical_table_id='2f6b302c9e0237fd7a9348b4f65b0ff11049781b2db10e3c2c464fe28ca8922b'),
valid AS (SELECT * FROM dedup WHERE payload_variants=1 AND replay_number=1),
exploded0 AS
(SELECT v.canonical_key,cell.1 column_id,cell.2 state,cell.3 type_oid,cell.4 typmod,cell.5 value_base64,tuple(v.lsn_u64,v.origin_rank,v.transaction_ordinal,v.mutation_ordinal,v.connector_event_id) source_version FROM valid AS v ARRAY JOIN v.columns AS cell),
exploded AS
(SELECT *,countIf(state IN ('explicit_null','explicit_value')) OVER (PARTITION BY canonical_key,column_id ORDER BY source_version ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) predecessor_count FROM exploded0),
invalid_toast AS (SELECT count() invalid_count FROM exploded WHERE state='unchanged_toast' AND predecessor_count=0),
guard AS (SELECT throwIf((SELECT count() FROM boring_cdc.selector_conflicts_v1 WHERE capture_epoch=1)>0 OR (SELECT count() FROM boring_cdc.event_identity_conflicts_v1 WHERE capture_epoch=1 AND generation=(SELECT generation FROM selected))>0 OR (SELECT invalid_count FROM invalid_toast)>0,'BCDC_CH_INTEGRITY_CONFLICT') ok),
latest_operation AS (SELECT canonical_key,argMax(tuple(operation,mutation_kind),tuple(lsn_u64,origin_rank,transaction_ordinal,mutation_ordinal,connector_event_id)) latest_mutation FROM valid GROUP BY canonical_key),
cells AS (SELECT canonical_key,column_id,argMaxIf(tuple(state,type_oid,typmod,value_base64),source_version,state IN ('absent_for_schema','explicit_null','explicit_value')) raw_value FROM exploded GROUP BY canonical_key,column_id),
projected_cells AS (SELECT canonical_key,column_id,if(raw_value.1='absent_for_schema',tuple(if(raw_value.1='absent_for_schema','explicit_null',toString(raw_value.1)),raw_value.2,raw_value.3,if(raw_value.1='absent_for_schema','',raw_value.4)),raw_value) value FROM cells),
rows AS (SELECT o.canonical_key AS canonical_key,o.latest_mutation AS latest_mutation,arraySort(x->x.1,groupArray((c.column_id,c.value.1,c.value.2,c.value.3,c.value.4))) explicit_cells FROM latest_operation o LEFT JOIN projected_cells c ON o.canonical_key=c.canonical_key CROSS JOIN guard GROUP BY o.canonical_key,o.latest_mutation)
SELECT canonical_key,explicit_cells FROM rows WHERE latest_mutation.1!='delete' AND latest_mutation.2!='delete' ORDER BY canonical_key)

-- S3 scan
SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_current

-- S3 A1
SELECT status, count() AS orders FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_current) GROUP BY status ORDER BY status

-- S3 A2
SELECT status, sum(amount_cents) AS cents FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_current) GROUP BY status ORDER BY status

-- S3 A3
SELECT id, status, amount_cents, lower(hex(MD5(items))) AS items_md5 FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_current) WHERE id=1

-- S3 A4
SELECT countIf(isNull(items) OR empty(items)) AS null_or_empty FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_current)

-- S1 scan
SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full WHERE is_deleted=0

-- S1 A1
SELECT status, count() AS orders FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full WHERE is_deleted=0) GROUP BY status ORDER BY status

-- S1 A2
SELECT status, sum(amount_cents) AS cents FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full WHERE is_deleted=0) GROUP BY status ORDER BY status

-- S1 A3
SELECT id, status, amount_cents, lower(hex(MD5(items))) AS items_md5 FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full WHERE is_deleted=0) WHERE id=1

-- S1 A4
SELECT countIf(isNull(items) OR empty(items)) AS null_or_empty FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full WHERE is_deleted=0)

-- S2 scan
SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full FINAL WHERE is_deleted=0

-- S2 A1
SELECT status, count() AS orders FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full FINAL WHERE is_deleted=0) GROUP BY status ORDER BY status

-- S2 A2
SELECT status, sum(amount_cents) AS cents FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full FINAL WHERE is_deleted=0) GROUP BY status ORDER BY status

-- S2 A3
SELECT id, status, amount_cents, lower(hex(MD5(items))) AS items_md5 FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full FINAL WHERE is_deleted=0) WHERE id=1

-- S2 A4
SELECT countIf(isNull(items) OR empty(items)) AS null_or_empty FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full FINAL WHERE is_deleted=0)

-- S2n scan
SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_naive FINAL WHERE is_deleted=0

-- S2n A1
SELECT status, count() AS orders FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_naive FINAL WHERE is_deleted=0) GROUP BY status ORDER BY status

-- S2n A2
SELECT status, sum(amount_cents) AS cents FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_naive FINAL WHERE is_deleted=0) GROUP BY status ORDER BY status

-- S2n A3
SELECT id, status, amount_cents, lower(hex(MD5(items))) AS items_md5 FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_naive FINAL WHERE is_deleted=0) WHERE id=1

-- S2n A4
SELECT countIf(isNull(items) OR empty(items)) AS null_or_empty FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_naive FINAL WHERE is_deleted=0)

-- Active merge sampling

SELECT concat(database,'.',table) AS target, result_part_name,
       toUnixTimestamp64Micro(now64(6)) AS observed_us, num_parts
FROM system.merges WHERE (database, table) IN (('boring_cdc','event_history_v1'),('bench','orders_full'),('bench','orders_naive'))

-- Timed query profiles

SELECT log_comment, memory_usage, read_rows, read_bytes, result_rows, query_duration_ms,
       toUnixTimestamp64Micro(query_start_time_microseconds) AS started_us,
       toUnixTimestamp64Micro(event_time_microseconds) AS finished_us
FROM system.query_log WHERE type='QueryFinish' AND startsWith(log_comment,'article4-timed-')
  AND initial_user='fixture_admin'
