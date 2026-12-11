//! Read a committed JSONL archive checkpoint and compare reconstructed rows with an oracle.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::params;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::m1_source_identity::{
    CanonicalKeyComponent, Fingerprint, LogicalTableIdentity, PhysicalKeyHash,
    RelationSchemaVersion,
};
use crate::m2_journal::sha256;
use crate::m2_jsonl::{ArchiveError, SegmentIntent, SegmentReader};
use crate::m2_schema::open_reader_with_limits;
use crate::m5_archive_loop::{ArchiveProfile, Binding, DESTINATION};

const SELECTOR_FENCE: u64 = 1;
const READ_TIMEOUT: Duration = Duration::from_secs(2);
const RECEIPT_PAGE: usize = 128;

pub struct ReconstructedArchive {
    pub capture_epoch: String,
    pub generation: u64,
    pub selector_fence: u64,
    pub checkpoint: u64,
    pub rows: BTreeMap<i64, Value>,
    pub snapshot_rows: u64,
    pub journal_events: u64,
    binding: Binding,
}

#[derive(Debug, Serialize)]
pub struct ArchiveVerification {
    pub matches: bool,
    pub oracle_rows: usize,
    pub reconstructed_rows: usize,
    pub missing_keys: usize,
    pub extra_keys: usize,
    pub wrong_rows: usize,
    pub oracle_sha256: String,
    pub reconstructed_sha256: String,
}

impl ReconstructedArchive {
    /// Compare typed source rows without reading PostgreSQL from the connector process.
    pub fn verify(&self, oracle: &Value) -> Result<ArchiveVerification, ArchiveError> {
        let expected = oracle.as_array().ok_or(ArchiveError::Invalid(
            "expected a JSON array of oracle rows",
        ))?;
        let mut keys = BTreeMap::new();
        for row in expected {
            let key = row_key(&self.binding, row)?;
            if keys.insert(key, row).is_some() {
                return Err(ArchiveError::Invalid("duplicate PostgreSQL oracle key"));
            }
        }
        let missing_keys = keys
            .keys()
            .filter(|key| !self.rows.contains_key(key))
            .count();
        let extra_keys = self
            .rows
            .keys()
            .filter(|key| !keys.contains_key(key))
            .count();
        let wrong_rows = keys
            .iter()
            .filter(|(key, expected)| self.rows.get(key).is_some_and(|row| row != **expected))
            .count();
        Ok(ArchiveVerification {
            matches: missing_keys == 0 && extra_keys == 0 && wrong_rows == 0,
            oracle_rows: keys.len(),
            reconstructed_rows: self.rows.len(),
            missing_keys,
            extra_keys,
            wrong_rows,
            oracle_sha256: state_digest(keys.into_values())?,
            reconstructed_sha256: state_digest(self.rows.values())?,
        })
    }
}

fn state_digest<'a>(rows: impl Iterator<Item = &'a Value>) -> Result<String, ArchiveError> {
    let mut hash = Sha256::new();
    for row in rows {
        serde_json::to_writer(&mut hash, row)?;
        hash.update(b"\n");
    }
    Ok(format!("{:x}", hash.finalize()))
}

/// Read the fenced generation at one locally committed checkpoint. Segment receipts
/// are immutable. Later progress does not change the segment set below this checkpoint.
pub fn reconstruct(
    profile: &ArchiveProfile,
    destination: &str,
    fence: u64,
) -> Result<ReconstructedArchive, ArchiveError> {
    if destination != DESTINATION || fence != SELECTOR_FENCE {
        return Err(ArchiveError::Invalid("archive selector is unavailable"));
    }
    let (binding, checkpoint) = read_target(profile)?;
    let files = SegmentReader::open(&profile.root)?;
    let mut baseline = BTreeMap::new();
    visit_receipts(
        profile,
        &files,
        &binding,
        binding.snapshot_last,
        true,
        |seq, line| {
            let row: SnapshotRow = serde_json::from_slice(line)?;
            if row.snapshot_seq != seq {
                return Err(ArchiveError::Blocked("archive snapshot sequence mismatch"));
            }
            let key = row_key(&binding, &row.row)?;
            if baseline.insert(key, row.row).is_some() {
                return Err(ArchiveError::Blocked("duplicate archive snapshot key"));
            }
            Ok(())
        },
    )?;
    let snapshot_rows = baseline.len() as u64;
    let mut replay = Replay {
        epoch: binding
            .epoch
            .parse::<u64>()
            .map_err(|_| ArchiveError::Blocked("archive capture epoch is invalid"))?,
        binding: &binding,
        baseline: Some(baseline),
        rows: BTreeMap::new(),
        event_ids: HashSet::new(),
        last_version: None,
        observed_fence: false,
    };
    visit_receipts(profile, &files, &binding, checkpoint, false, |seq, line| {
        replay.apply(seq, line)
    })?;
    if !replay.observed_fence {
        return Err(ArchiveError::Blocked("archive anchor fence is missing"));
    }
    let rows = replay.finish();
    Ok(ReconstructedArchive {
        capture_epoch: binding.epoch.clone(),
        generation: binding.generation,
        selector_fence: fence,
        checkpoint,
        rows,
        snapshot_rows,
        journal_events: checkpoint - binding.start,
        binding,
    })
}

fn read_target(profile: &ArchiveProfile) -> Result<(Binding, u64), ArchiveError> {
    let reader = open_reader_with_limits(&profile.journal, READ_TIMEOUT, 1)?;
    let target = reader.query_one_bounded_params(
        "SELECT j.binding,c.journal_seq,a.snapshot_boundary_lsn,p.canonical_schema,
                p.schema_checksum,p.relation_id,p.namespace,p.relation_name,
                s.source_system_id,s.database_id
         FROM archive_replay_jobs j JOIN destinations d USING(destination_id)
         JOIN archive_generations g ON g.generation_id=j.generation_id AND g.destination_id=d.destination_id
         JOIN destination_checkpoints c USING(destination_id)
         JOIN source_state s ON s.capture_epoch=d.capture_epoch
         JOIN bootstrap_anchors a ON a.anchor_id=g.anchor_id
         JOIN m3_snapshot_schema_proofs p ON p.intent_id=a.bootstrap_intent_id
           AND p.capture_epoch=a.capture_epoch AND p.schema_fingerprint=json_extract(j.binding,'$.schema')
         WHERE j.destination_id=?1 AND d.kind='archive' AND d.configuration_fingerprint=?2
           AND g.state='live' AND d.capture_epoch=g.capture_epoch AND d.generation=g.generation
           AND c.capture_epoch=g.capture_epoch AND c.generation=g.generation AND c.anchor_id=g.anchor_id
           AND c.configuration_fingerprint=d.configuration_fingerprint
           AND a.capture_epoch=g.capture_epoch AND a.generation=g.generation
           AND a.state IN ('complete','expired') AND a.generation_id=json_extract(j.binding,'$.snapshot_generation')
           AND g.generation_id=json_extract(j.binding,'$.generation_id') AND g.anchor_id=json_extract(j.binding,'$.anchor')
           AND g.capture_epoch=json_extract(j.binding,'$.epoch') AND g.generation=json_extract(j.binding,'$.generation')
           AND a.start_seq=json_extract(j.binding,'$.start')
           AND a.snapshot_complete_seq=json_extract(j.binding,'$.snapshot_last')
           AND a.post_copy_fence_seq=json_extract(j.binding,'$.fence')
           AND j.snapshot_next=a.snapshot_complete_seq+1 AND c.journal_seq>=a.post_copy_fence_seq",
        params![DESTINATION, profile.fingerprint],
        |r| Ok((
            r.get::<_, String>(0)?, r.get::<_, u64>(1)?, r.get::<_, String>(2)?,
            r.get::<_, Vec<u8>>(3)?, r.get::<_, String>(4)?, r.get::<_, String>(5)?,
            r.get::<_, String>(6)?, r.get::<_, String>(7)?, r.get::<_, String>(8)?, r.get::<_, String>(9)?,
        )),
    )?;
    drop(reader);
    let Some((
        encoded,
        checkpoint,
        snapshot_lsn,
        canonical,
        checksum,
        relation,
        namespace,
        name,
        system,
        database,
    )) = target
    else {
        return Err(ArchiveError::Blocked(
            "archive has no live committed checkpoint",
        ));
    };
    let binding: Binding = serde_json::from_str(&encoded)?;
    let invalid = || ArchiveError::Blocked("archive checkpoint binding is invalid");
    let logical = LogicalTableIdentity::for_database(
        system.parse().map_err(|_| invalid())?,
        database.parse().map_err(|_| invalid())?,
        &namespace,
        &name,
    );
    let mut columns = binding.columns.iter();
    let mut compatible = true;
    let version = RelationSchemaVersion::derive_with_columns(
        logical,
        relation.parse().map_err(|_| invalid())?,
        &canonical,
        |column| {
            compatible &= columns.next().is_some_and(|selected| {
                selected.name == column.name
                    && selected.oid == column.type_oid
                    && matches!(selected.oid, 20 | 25)
                    && !column.nullable
            });
        },
    )
    .map_err(|_| invalid())?;
    if !compatible
        || columns.next().is_some()
        || !binding
            .columns
            .iter()
            .any(|column| column.name == binding.key && column.oid == 20)
        || sha256(&canonical) != checksum
        || Some(version.fingerprint()) != Fingerprint::from_lower_hex(&binding.schema)
        || Some(logical.fingerprint()) != Fingerprint::from_lower_hex(&binding.logical_table)
        || u64::from_str_radix(&snapshot_lsn, 16).ok() != Some(binding.snapshot_lsn)
        || binding.snapshot_last < binding.start
        || binding.fence <= binding.start
    {
        return Err(invalid());
    }
    Ok((binding, checkpoint))
}

struct Receipt {
    id: String,
    first: u64,
    last: u64,
    manifest_digest: String,
    marker_digest: String,
    selection_digest: Option<String>,
}

fn read_receipts(
    profile: &ArchiveProfile,
    binding: &Binding,
    after: u64,
    through: u64,
    snapshot: bool,
) -> Result<Vec<Receipt>, ArchiveError> {
    let reader = open_reader_with_limits(&profile.journal, READ_TIMEOUT, RECEIPT_PAGE)?;
    let sql = if snapshot {
        "SELECT intent_id,first_seq,last_seq,manifest_digest,ready_marker_digest,NULL
         FROM archive_baseline_segments WHERE generation_id=?1 AND first_seq>?2 AND first_seq<=?3
         ORDER BY first_seq LIMIT ?4"
    } else {
        "SELECT i.intent_id,i.first_seq,i.last_seq,s.manifest_digest,s.ready_marker_digest,i.selection_digest
         FROM archive_segment_intents i JOIN archive_segments s USING(intent_id)
         WHERE i.generation_id=?1 AND i.first_seq>?2 AND i.first_seq<=?3 AND i.state='published'
           AND s.first_seq=i.first_seq AND s.last_seq=i.last_seq
         ORDER BY i.first_seq LIMIT ?4"
    };
    let mut receipts = Vec::new();
    reader.for_each_bounded_params(
        sql,
        params![binding.generation_id, after, through, RECEIPT_PAGE],
        |row| {
            receipts.push(Receipt {
                id: row.get(0)?,
                first: row.get(1)?,
                last: row.get(2)?,
                manifest_digest: row.get(3)?,
                marker_digest: row.get(4)?,
                selection_digest: row.get(5)?,
            });
            Ok(())
        },
    )?;
    Ok(receipts)
}

fn visit_receipts(
    profile: &ArchiveProfile,
    files: &SegmentReader,
    binding: &Binding,
    end: u64,
    snapshot: bool,
    mut visit: impl FnMut(u64, &[u8]) -> Result<(), ArchiveError>,
) -> Result<(), ArchiveError> {
    let mut after = 0;
    let mut cursor = binding.start;
    loop {
        let receipts = read_receipts(profile, binding, after, end, snapshot)?;
        if receipts.is_empty() {
            break;
        }
        for receipt in receipts {
            if Some(receipt.first) != cursor.checked_add(1)
                || receipt.last < receipt.first
                || receipt.last > end
            {
                return Err(ArchiveError::Blocked(
                    "archive segment receipts are not contiguous",
                ));
            }
            let domain = if snapshot { "snapshot" } else { "wal" };
            let first = receipt.first;
            let last = receipt.last;
            let id = format!(
                "{domain}-{}",
                sha256(
                    format!(
                        "{}:{}:{first}:{last}",
                        binding.generation_id, profile.fingerprint
                    )
                    .as_bytes()
                )
            );
            if receipt.id != id {
                return Err(ArchiveError::Blocked(
                    "archive receipt has the wrong intent",
                ));
            }
            let intent = SegmentIntent {
                intent_id: id,
                destination_id: DESTINATION.into(),
                generation_id: binding.generation_id.clone(),
                capture_epoch: binding.epoch.clone(),
                generation: binding.generation,
                anchor_id: Some(binding.anchor.clone()),
                start_seq: first,
                end_seq: last,
                writer_configuration_hash: profile.fingerprint.clone(),
            };
            if let Some(selection_digest) = receipt.selection_digest {
                if selection_digest != sha256(&serde_json::to_vec(&intent)?) {
                    return Err(ArchiveError::Blocked(
                        "archive intent selection digest mismatch",
                    ));
                }
            }
            files.visit(
                &intent,
                &receipt.manifest_digest,
                &receipt.marker_digest,
                snapshot,
                &binding.schema,
                |line| {
                    cursor += 1;
                    visit(cursor, line)
                },
            )?;
            after = first;
        }
    }
    if cursor != end {
        return Err(ArchiveError::Blocked(
            "archive receipts do not reach the checkpoint",
        ));
    }
    Ok(())
}

#[derive(Deserialize)]
struct SnapshotRow {
    snapshot_seq: u64,
    row: Value,
}

fn row_key(binding: &Binding, row: &Value) -> Result<i64, ArchiveError> {
    let invalid = || ArchiveError::Blocked("row differs from archive schema");
    let fields = row.as_object().ok_or_else(invalid)?;
    if fields.len() != binding.columns.len()
        || binding.columns.iter().any(|column| {
            !fields
                .get(&column.name)
                .is_some_and(|value| match column.oid {
                    20 => value.as_i64().is_some(),
                    25 => value.is_string(),
                    _ => false,
                })
        })
    {
        return Err(invalid());
    }
    fields
        .get(&binding.key)
        .and_then(Value::as_i64)
        .ok_or_else(invalid)
}

#[derive(Deserialize)]
struct WalRow {
    journal_seq: u64,
    connector_event_id: String,
    payload_sha256: String,
    payload_hex: String,
}

#[derive(Deserialize, Eq, Ord, PartialEq, PartialOrd)]
struct Version {
    lsn_u64: u64,
    origin_rank: u8,
    transaction_ordinal: u64,
    mutation_ordinal: u8,
    connector_event_id: String,
}

#[derive(Deserialize)]
struct Envelope {
    schema_version: String,
    connector_event_id: String,
    journal_seq: u64,
    capture_epoch: u64,
    source_version: Version,
    routing: String,
    operation: String,
    #[serde(flatten)]
    body: EventBody,
}

#[derive(Deserialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
enum EventBody {
    Control {
        control: Control,
    },
    Mutation {
        logical_table_id: String,
        relation_fingerprint: String,
        canonical_key: [Key; 1],
        key_hash: String,
        mutation_kind: String,
        columns: Vec<Cell>,
    },
}

#[derive(Deserialize)]
struct Control {
    kind: String,
    generation: Option<u64>,
}

#[derive(Deserialize)]
struct Key {
    kind: String,
    type_oid: u32,
    type_modifier: i32,
    value: i64,
}

#[derive(Deserialize)]
struct Cell {
    column_id: u32,
    state: String,
    type_oid: Option<u32>,
    type_modifier: Option<i32>,
    bytes: Option<String>,
}

struct Replay<'a> {
    epoch: u64,
    binding: &'a Binding,
    baseline: Option<BTreeMap<i64, Value>>,
    rows: BTreeMap<i64, Value>,
    event_ids: HashSet<Fingerprint>,
    last_version: Option<Version>,
    observed_fence: bool,
}

impl Replay<'_> {
    fn apply(&mut self, seq: u64, line: &[u8]) -> Result<(), ArchiveError> {
        let record: WalRow = serde_json::from_slice(line)?;
        if record.journal_seq != seq {
            return Err(ArchiveError::Blocked("archive journal sequence mismatch"));
        }
        let invalid = || ArchiveError::Blocked("archive journal event is invalid");
        let body = record.payload_hex.as_bytes();
        if body.len() % 2 != 0 {
            return Err(invalid());
        }
        let payload = body
            .chunks_exact(2)
            .map(|pair| {
                std::str::from_utf8(pair)
                    .ok()
                    .and_then(|hex| u8::from_str_radix(hex, 16).ok())
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(invalid)?;
        if sha256(&payload) != record.payload_sha256 {
            return Err(ArchiveError::Blocked(
                "archive event payload digest mismatch",
            ));
        }
        let event: Envelope = serde_json::from_slice(&payload)?;
        let version = event.source_version;
        if event.schema_version != "boring-cdc/event/v1"
            || event.journal_seq != seq
            || event.capture_epoch != self.epoch
            || event.connector_event_id != record.connector_event_id
            || version.connector_event_id != record.connector_event_id
            || version.origin_rank != 1
            || self
                .last_version
                .as_ref()
                .is_some_and(|last| version <= *last)
        {
            return Err(invalid());
        }
        let id = Fingerprint::from_lower_hex(&record.connector_event_id).ok_or_else(invalid)?;
        if !self.event_ids.insert(id) {
            return Err(ArchiveError::Blocked("duplicate archive event ID"));
        }
        if version.lsn_u64 >= self.binding.snapshot_lsn {
            self.apply_baseline();
        }
        self.last_version = Some(version);
        match event.body {
            EventBody::Control { control } => {
                if event.routing != "control"
                    || event.operation != "control"
                    || !matches!(
                        (control.kind.as_str(), control.generation),
                        ("heartbeat", None) | ("capture_fence", Some(1..))
                    )
                {
                    return Err(invalid());
                }
                if seq == self.binding.fence {
                    self.observed_fence = control.kind == "capture_fence"
                        && control.generation == Some(self.binding.generation);
                }
            }
            EventBody::Mutation {
                logical_table_id,
                relation_fingerprint,
                canonical_key: [key],
                key_hash,
                mutation_kind,
                columns,
            } => {
                if event.routing != "business"
                    || logical_table_id != self.binding.logical_table
                    || relation_fingerprint != self.binding.schema
                    || key.kind != "int64"
                    || key.type_oid != 20
                    || key.type_modifier != -1
                {
                    return Err(invalid());
                }
                let key_bytes = ((key.value as u64) ^ (1u64 << 63)).to_be_bytes();
                let component = CanonicalKeyComponent::from_canonical(20, key_bytes.to_vec())
                    .map_err(|_| invalid())?;
                let expected_key_hash =
                    PhysicalKeyHash::derive(&[component]).map_err(|_| invalid())?;
                if Fingerprint::from_lower_hex(&key_hash).map(Fingerprint::bytes)
                    != Some(expected_key_hash.bytes())
                {
                    return Err(invalid());
                }
                match (event.operation.as_str(), mutation_kind.as_str()) {
                    ("delete" | "update", "delete") if columns.is_empty() => {
                        self.rows.remove(&key.value);
                    }
                    ("insert" | "update", "upsert") => {
                        self.upsert(key.value, columns, event.operation == "update")?;
                    }
                    _ => return Err(invalid()),
                }
            }
        }
        Ok(())
    }

    fn upsert(&mut self, key: i64, cells: Vec<Cell>, update: bool) -> Result<(), ArchiveError> {
        let invalid = || ArchiveError::Blocked("archive mutation cells differ from schema");
        if cells.len() != self.binding.columns.len() {
            return Err(invalid());
        }
        let previous = self.rows.get(&key);
        let mut fields = serde_json::Map::new();
        for (index, (cell, column)) in cells.into_iter().zip(&self.binding.columns).enumerate() {
            if cell.column_id as usize != index {
                return Err(invalid());
            }
            let value = match (
                cell.state.as_str(),
                cell.type_oid,
                cell.type_modifier,
                cell.bytes,
            ) {
                ("explicit_value", Some(oid), Some(-1), Some(encoded)) if oid == column.oid => {
                    let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| invalid())?;
                    match oid {
                        20 => Value::from(i64::from_be_bytes(
                            bytes.try_into().map_err(|_| invalid())?,
                        )),
                        25 => Value::from(String::from_utf8(bytes).map_err(|_| invalid())?),
                        _ => return Err(invalid()),
                    }
                }
                ("unchanged_toast", None, None, None)
                    if update && column.name != self.binding.key =>
                {
                    previous
                        .and_then(|row| row.get(&column.name))
                        .ok_or(ArchiveError::Blocked(
                            "archive unchanged TOAST has no predecessor",
                        ))?
                        .clone()
                }
                _ => return Err(invalid()),
            };
            fields.insert(column.name.clone(), value);
        }
        let row = Value::Object(fields);
        if row_key(self.binding, &row)? != key {
            return Err(ArchiveError::Blocked(
                "archive row key differs from event key",
            ));
        }
        self.rows.insert(key, row);
        Ok(())
    }

    fn apply_baseline(&mut self) {
        if let Some(mut rows) = self.baseline.take() {
            self.rows.append(&mut rows);
        }
    }

    fn finish(mut self) -> BTreeMap<i64, Value> {
        self.apply_baseline();
        self.rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn baseline_patches_and_exact_oracle_comparison() {
        let binding: Binding = serde_json::from_value(json!({
            "epoch":"1","generation":1,"generation_id":"generation",
            "anchor":"anchor","snapshot_generation":"snapshot","start":0,
            "snapshot_last":1,"snapshot_lsn":100,"fence":5,
            "schema":"fixture-schema","logical_table":"fixture-table","key":"id",
            "columns":[{"name":"id","oid":20},{"name":"payload","oid":25}]
        }))
        .unwrap();
        let mut replay = Replay {
            epoch: 1,
            binding: &binding,
            baseline: Some(BTreeMap::new()),
            rows: BTreeMap::new(),
            event_ids: HashSet::new(),
            last_version: None,
            observed_fence: false,
        };
        let row = json!({"id":-7,"payload":"snapshot"});
        let patch = || {
            serde_json::from_value(json!([
                {"column_id":0,"state":"explicit_value","type_oid":20,"type_modifier":-1,
                    "bytes":URL_SAFE_NO_PAD.encode((-7_i64).to_be_bytes())},
                {"column_id":1,"state":"unchanged_toast"},
            ]))
            .unwrap()
        };
        assert!(matches!(
            replay.upsert(-7, patch(), true),
            Err(ArchiveError::Blocked(
                "archive unchanged TOAST has no predecessor"
            ))
        ));
        replay.baseline.as_mut().unwrap().insert(-7, row.clone());
        replay.apply_baseline();
        replay.upsert(-7, patch(), true).unwrap();
        let rebuilt = ReconstructedArchive {
            capture_epoch: "1".into(),
            generation: 1,
            selector_fence: 1,
            checkpoint: 5,
            rows: replay.finish(),
            snapshot_rows: 1,
            journal_events: 5,
            binding,
        };
        let same = rebuilt.verify(&json!([row])).unwrap();
        assert!(same.matches);
        assert_eq!(same.oracle_sha256, same.reconstructed_sha256);
        let different = rebuilt
            .verify(&json!([{"id":-7,"payload":"changed"}]))
            .unwrap();
        assert!(!different.matches);
        assert_eq!(different.wrong_rows, 1);
    }
}
