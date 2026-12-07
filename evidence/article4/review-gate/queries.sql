-- PostgreSQL oracle, after terminal commit
SELECT id, status, amount_cents, md5(items) FROM public.orders ORDER BY id;

-- PostgreSQL transaction 1, terminal
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id=1;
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
