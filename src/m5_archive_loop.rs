//! Scheduled JSONL delivery from one retained baseline and the shared journal.
use std::path::PathBuf;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};

use crate::failure_policy::{
    CompletionToken, DestinationOutcome, FailedBoundary, FailureRecord, PolicyEvent,
    PreparedFailureOperation, load_failure, transition,
};
use crate::m1_config::{DeliveryMode, LoadedConfig, Table};
use crate::m1_source_identity::{Fingerprint, LogicalTableIdentity, RelationSchemaVersion};
use crate::m1_transition_kernel::{SplitMix64, TransitionContext, VirtualClock};
use crate::m2_journal::{JournalError, read_complete_range, read_exact_complete_range, sha256};
use crate::m2_jsonl::{
    ArchiveError, ArchiveFailureAdapter, SegmentIntent, finish_jsonl_segment, load_segment_intent,
    publish_jsonl_segment, publish_snapshot_segment, select_jsonl_intent,
};
use crate::m2_leases::{LeaseIdentity, LeaseToken, acquire, renew, valid_in};
use crate::m2_schema::{WriterConnection, open_reader_with_limits};
use crate::m5_clickhouse_loop::{DestinationWriterClient, monotonic_ms, random_u64, unix_ms};

pub(crate) const DESTINATION: &str = "archive";
const HOLD: Duration = Duration::from_secs(2);
const SNAPSHOT_ROWS: u64 = 128;
const DDL: &str = r#"
CREATE TABLE IF NOT EXISTS archive_replay_jobs(
 generation_id TEXT PRIMARY KEY REFERENCES archive_generations(generation_id),
 destination_id TEXT NOT NULL UNIQUE REFERENCES destinations(destination_id),
 binding TEXT NOT NULL, snapshot_next INTEGER NOT NULL, output_bytes INTEGER NOT NULL DEFAULT 0,
 state TEXT NOT NULL DEFAULT 'attached' CHECK(state IN ('attached','paused','detached')),
 revision INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS archive_baseline_segments(
 generation_id TEXT NOT NULL REFERENCES archive_replay_jobs(generation_id),
 intent_id TEXT NOT NULL UNIQUE,
 first_seq INTEGER NOT NULL, last_seq INTEGER NOT NULL,
 manifest_digest TEXT NOT NULL, ready_marker_digest TEXT NOT NULL,
 PRIMARY KEY(generation_id, first_seq)
);
"#;

#[derive(Clone, Debug)]
pub struct ArchiveProfile {
    pub(crate) root: PathBuf,
    pub(crate) journal: PathBuf,
    pub(crate) fingerprint: String,
    table_set: String,
    table: Table,
    auto_attach: bool,
    budget_bytes: u64,
    schedule: Duration,
    segment_bytes: usize,
    max_events: usize,
    max_copy_bytes: usize,
    lease_ttl: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) struct Binding {
    pub(crate) epoch: String,
    pub(crate) generation: u64,
    pub(crate) generation_id: String,
    pub(crate) anchor: String,
    snapshot_generation: String,
    pub(crate) start: u64,
    pub(crate) snapshot_last: u64,
    pub(crate) snapshot_lsn: u64,
    pub(crate) fence: u64,
    pub(crate) logical_table: String,
    pub(crate) schema: String,
    pub(crate) columns: Vec<ArchiveColumn>,
    pub(crate) key: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) struct ArchiveColumn {
    pub(crate) name: String,
    pub(crate) oid: u32,
}

struct AnchorRecord {
    anchor: String,
    generation: u64,
    snapshot_generation: String,
    start: u64,
    snapshot_last: u64,
    lsn: String,
    fence: u64,
    expires: String,
    bootstrap_intent: String,
    proof_schemas: String,
}

impl ArchiveProfile {
    pub fn from_config(config: &LoadedConfig) -> Option<Self> {
        let public = config.public();
        if !public.archive.formats.contains("jsonl") || public.archive.formats.len() != 1 {
            return None;
        }
        let [table] = public.tables.as_slice() else {
            return None;
        };
        let max_events = usize::try_from(public.limits.max_transaction_events).ok()?;
        let transaction_bytes = usize::try_from(public.limits.max_transaction_bytes.0).ok()?;
        let segment_bytes = usize::try_from(public.archive.segment_bytes.0).ok()?;
        Some(Self {
            root: public.archive.root.clone().into(),
            journal: public.storage.sqlite_path.clone().into(),
            fingerprint: config.fingerprints().archive.clone(),
            table_set: config.fingerprints().table_set.clone(),
            table: table.clone(),
            auto_attach: public.delivery != DeliveryMode::ClickHouse,
            budget_bytes: public.archive.budget_bytes.0,
            schedule: Duration::from_millis(public.archive.schedule_ms.0),
            segment_bytes,
            max_events,
            // A copied mutation holds both its canonical preimage and JSON envelope.
            max_copy_bytes: transaction_bytes
                .checked_mul(4)?
                .checked_add(max_events.checked_mul(512)?)?
                .max(segment_bytes),
            lease_ttl: public
                .source
                .maximum_operation_ms
                .0
                .saturating_mul(3)
                .max(30_000),
        })
    }

    pub(crate) fn inspect_attach(
        &self,
        db: &Connection,
        anchor: Option<&str>,
        now: u64,
    ) -> Result<Binding, JournalError> {
        let (epoch, system, database, head): (String, String, String, u64) = db.query_row(
            "SELECT capture_epoch,source_system_id,database_id,coalesce(durable_journal_seq,0)
             FROM source_state WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
        let row =
            db.query_row(
                "SELECT a.anchor_id,a.generation,a.generation_id,a.start_seq,a.snapshot_complete_seq,
                        a.snapshot_boundary_lsn,a.post_copy_fence_seq,a.expires_at,a.bootstrap_intent_id,
                        a.snapshot_schema_fingerprints
                 FROM bootstrap_anchors a
                 WHERE a.capture_epoch=?1 AND a.table_set_fingerprint=?2 AND a.state='complete'
                   AND (a.start_seq=0 OR a.lower_stitch_lsn=a.snapshot_boundary_lsn)
                   AND (?3 IS NULL OR a.anchor_id=?3)
                 ORDER BY a.generation DESC LIMIT 1",
                params![epoch, self.table_set, anchor],
                |r| Ok(AnchorRecord {
                    anchor:r.get(0)?,generation:r.get(1)?,snapshot_generation:r.get(2)?,
                    start:r.get(3)?,snapshot_last:r.get(4)?,lsn:r.get(5)?,fence:r.get(6)?,
                    expires:r.get(7)?,bootstrap_intent:r.get(8)?,proof_schemas:r.get(9)?,
                }),
            ).optional()?;
        let AnchorRecord {
            anchor,
            generation,
            snapshot_generation,
            start,
            snapshot_last,
            lsn,
            fence,
            expires,
            bootstrap_intent,
            proof_schemas,
        } = row.ok_or(JournalError::Unavailable("M5_ARCHIVE_ANCHOR_UNAVAILABLE"))?;
        if expires
            .strip_prefix("unix-ms:")
            .and_then(|ms| ms.parse::<u64>().ok())
            .is_none_or(|ms| ms <= now)
            || fence <= start
            || fence > head
            || snapshot_last < start
        {
            return Err(JournalError::Unavailable(
                "M5_ARCHIVE_REPLAY_WINDOW_EXPIRED",
            ));
        }
        let removed: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM source_transactions
                           WHERE capture_epoch=?1 AND last_seq>?2 AND state='gc_removed')",
            params![epoch, start],
            |r| r.get(0),
        )?;
        let first = db.query_row(
            "SELECT min(first_seq) FROM source_transactions WHERE capture_epoch=?1 AND first_seq>?2 AND state='committed'",
            params![epoch, start], |r| r.get::<_, Option<u64>>(0),
        )?;
        if removed || first != start.checked_add(1) {
            return Err(JournalError::Unavailable("M5_ARCHIVE_JOURNAL_GAP"));
        }
        let (namespace, name) = self
            .table
            .source_relation
            .split_once('.')
            .ok_or(JournalError::Invalid("M5_ARCHIVE_RELATION_UNSUPPORTED"))?;
        let (id, schema, canonical, checksum): (String, String, Vec<u8>, String) = db.query_row(
            "SELECT p.relation_id,p.schema_fingerprint,p.canonical_schema,p.schema_checksum
             FROM m3_snapshot_schema_proofs p JOIN relation_schemas s
              ON s.capture_epoch=p.capture_epoch AND s.relation_id=p.relation_id
               AND s.schema_fingerprint=p.schema_fingerprint AND s.canonical_schema=p.canonical_schema
             WHERE p.intent_id=?1 AND p.capture_epoch=?2 AND p.namespace=?3 AND p.relation_name=?4
               AND NOT EXISTS(SELECT 1 FROM relation_schemas newer
                 WHERE newer.capture_epoch=p.capture_epoch AND newer.relation_id=p.relation_id
                   AND newer.schema_fingerprint!=p.schema_fingerprint)",
            params![bootstrap_intent, epoch, namespace, name], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
        ).optional()?.ok_or(JournalError::Unavailable("M5_ARCHIVE_ANCHOR_SCHEMA_INCOMPATIBLE"))?;
        let invalid = || JournalError::Invalid("M5_ARCHIVE_RELATION_UNSUPPORTED");
        let logical = LogicalTableIdentity::for_database(
            system.parse().map_err(|_| invalid())?,
            database.parse().map_err(|_| invalid())?,
            namespace,
            name,
        );
        let [key] = self.table.replica_key.as_slice() else {
            return Err(invalid());
        };
        let mut columns = Vec::new();
        let mut compatible = true;
        let version = RelationSchemaVersion::derive_with_columns(
            logical,
            id.parse().map_err(|_| invalid())?,
            &canonical,
            |column| {
                let spec = match column.type_oid {
                    20 => "int8:not-null",
                    25 => "text:not-null",
                    _ => "",
                };
                compatible &= !spec.is_empty()
                    && !column.nullable
                    && self
                        .table
                        .relation_contract
                        .get(column.name)
                        .is_some_and(|got| got == spec)
                    && column.ordinal as usize == columns.len();
                columns.push(ArchiveColumn {
                    name: column.name.into(),
                    oid: column.type_oid,
                });
            },
        )
        .map_err(|_| invalid())?;
        let schemas: Vec<String> = serde_json::from_str(&proof_schemas).map_err(|_| invalid())?;
        if !compatible
            || columns.len() != self.table.relation_contract.len()
            || !columns
                .iter()
                .any(|column| column.name == *key && column.oid == 20)
            || Some(version.fingerprint()) != Fingerprint::from_lower_hex(&schema)
            || sha256(&canonical) != checksum
            || schemas != [schema.clone()]
        {
            return Err(invalid());
        }
        let snapshot_lsn = u64::from_str_radix(&lsn, 16).map_err(|_| invalid())?;
        Ok(Binding {
            generation_id: format!("archive-{}", sha256(anchor.as_bytes())),
            epoch,
            generation,
            anchor,
            snapshot_generation,
            start,
            snapshot_last,
            snapshot_lsn,
            fence,
            logical_table: logical
                .fingerprint()
                .bytes()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect(),
            schema,
            columns,
            key: key.clone(),
        })
    }

    pub(crate) fn register(
        &self,
        tx: &Transaction<'_>,
        binding: &Binding,
    ) -> Result<(), JournalError> {
        tx.execute(
            "INSERT INTO destinations(destination_id,kind,configuration_fingerprint,capture_epoch,generation)
             VALUES(?1,'archive',?2,?3,?4) ON CONFLICT(destination_id) DO NOTHING",
            params![DESTINATION,self.fingerprint,binding.epoch,binding.generation],
        )?;
        let compatible: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM destinations WHERE destination_id=?1 AND kind='archive'
                           AND configuration_fingerprint=?2 AND capture_epoch=?3 AND generation=?4)",
            params![DESTINATION,self.fingerprint,binding.epoch,binding.generation], |r| r.get(0),
        )?;
        if !compatible {
            return Err(JournalError::Conflict("M5_ARCHIVE_DESTINATION_MISMATCH"));
        }
        tx.execute(
            "INSERT INTO archive_generations(generation_id,destination_id,capture_epoch,generation,anchor_id,state)
             VALUES(?1,?2,?3,?4,?5,'candidate')",
            params![binding.generation_id,DESTINATION,binding.epoch,binding.generation,binding.anchor],
        )?;
        let encoded = serde_json::to_string(binding)
            .map_err(|_| JournalError::Invalid("M5_ARCHIVE_BINDING_INVALID"))?;
        tx.execute(
            "INSERT INTO archive_replay_jobs(generation_id,destination_id,binding,snapshot_next)
             VALUES(?1,?2,?3,?4)",
            params![
                binding.generation_id,
                DESTINATION,
                encoded,
                binding.start + 1
            ],
        )?;
        Ok(())
    }
}

pub(crate) fn install(writer: &WriterConnection) -> Result<(), JournalError> {
    writer.connection().execute_batch(DDL)?;
    Ok(())
}

pub(crate) fn load_binding(db: &Connection, encoded: &str) -> Result<Binding, JournalError> {
    let binding: Binding = serde_json::from_str(encoded)
        .map_err(|_| JournalError::Conflict("M5_ARCHIVE_BINDING_INVALID"))?;
    let same: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM archive_generations g JOIN bootstrap_anchors a ON a.anchor_id=g.anchor_id
         WHERE g.generation_id=?1 AND g.destination_id=?2 AND g.capture_epoch=?3
          AND g.generation=?4 AND g.anchor_id=?5 AND a.state='complete' AND a.generation_id=?6
          AND a.start_seq=?7 AND a.snapshot_complete_seq=?8 AND a.post_copy_fence_seq=?9)",
        params![binding.generation_id,DESTINATION,binding.epoch,binding.generation,binding.anchor,
                binding.snapshot_generation,binding.start,binding.snapshot_last,binding.fence], |r| r.get(0),
    )?;
    if !same {
        return Err(JournalError::Conflict("M5_ARCHIVE_BINDING_INVALID"));
    }
    Ok(binding)
}

struct Progress {
    binding: Binding,
    checkpoint: u64,
    snapshot_next: u64,
    output_bytes: u64,
    failure: Option<FailureRecord>,
    pending: Option<SegmentIntent>,
    head: u64,
}

fn progress(
    db: &WriterConnection,
    profile: &ArchiveProfile,
) -> Result<Option<Progress>, JournalError> {
    let row: Option<(String, u64, u64, u64, u64, Option<String>)> = db
        .connection()
        .query_row(
            "SELECT j.binding,j.snapshot_next,j.output_bytes,coalesce(c.journal_seq,0),
                coalesce(s.durable_journal_seq,0),d.current_failure_id
         FROM archive_replay_jobs j JOIN destinations d USING(destination_id)
         JOIN source_state s ON s.capture_epoch=d.capture_epoch
         LEFT JOIN destination_checkpoints c USING(destination_id)
         WHERE j.destination_id=?1 AND j.state='attached' AND d.configuration_fingerprint=?2",
            params![DESTINATION, profile.fingerprint],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )
        .optional()?;
    let Some((encoded, snapshot_next, output_bytes, checkpoint, head, failure_id)) = row else {
        return Ok(None);
    };
    let binding = load_binding(db.connection(), &encoded)?;
    let checkpoint = checkpoint.max(binding.start);
    let intent_id: Option<String> = db.connection().query_row(
        "SELECT intent_id FROM archive_segment_intents WHERE generation_id=?1 AND state IN ('selected','writing')",
        [&binding.generation_id], |r| r.get(0),
    ).optional()?;
    let pending = intent_id
        .map(|id| load_segment_intent(db, &id))
        .transpose()
        .map_err(|_| JournalError::Conflict("M5_ARCHIVE_INTENT_INVALID"))?
        .flatten();
    let failure = if let Some(id) = failure_id {
        let (first_seq,last_seq) = db.connection().query_row(
            "SELECT failed_boundary_start_seq,failed_boundary_end_seq FROM processing_failures WHERE failure_id=?1",
            [&id], |r| Ok((r.get(0)?,r.get(1)?)),
        )?;
        load_failure(
            db.connection(),
            &id,
            FailedBoundary::Destination {
                capture_epoch: binding.epoch.clone(),
                generation: binding.generation,
                first_seq,
                last_seq,
            },
        )?
    } else {
        None
    };
    Ok(Some(Progress {
        binding,
        checkpoint,
        snapshot_next,
        output_bytes,
        failure,
        pending,
        head,
    }))
}

pub(crate) struct ArchivePump {
    profile: ArchiveProfile,
    run_id: String,
    lease: Option<LeaseToken>,
    flush_by: Instant,
    next_check: Instant,
}

impl ArchivePump {
    pub(crate) fn start(
        writer: &DestinationWriterClient,
        profile: ArchiveProfile,
        run_id: String,
    ) -> Result<Option<Self>, &'static str> {
        let startup = profile.clone();
        writer
            .service_destination(HOLD, move |db| {
                install(db)?;
                let exists: bool = db.connection().query_row(
                    "SELECT EXISTS(SELECT 1 FROM archive_replay_jobs WHERE destination_id=?1)",
                    [DESTINATION],
                    |r| r.get(0),
                )?;
                if !exists && startup.auto_attach {
                    let tx = db.connection_mut().transaction()?;
                    let binding = startup.inspect_attach(
                        &tx,
                        None,
                        unix_ms().map_err(JournalError::Unavailable)?,
                    )?;
                    startup.register(&tx, &binding)?;
                    tx.commit()?;
                }
                Ok(())
            })
            .map_err(|error| error_code(&error))?;
        Ok(Some(Self {
            profile,
            run_id,
            lease: None,
            flush_by: Instant::now(),
            next_check: Instant::now(),
        }))
    }

    pub(crate) fn tick(&mut self, writer: &DestinationWriterClient) -> Result<(), &'static str> {
        if Instant::now() < self.next_check {
            return Ok(());
        }
        self.next_check = Instant::now() + self.profile.schedule.min(Duration::from_millis(250));
        let profile = self.profile.clone();
        let Some(p) = writer
            .service_destination(HOLD, move |db| progress(db, &profile))
            .map_err(|error| error_code(&error))?
        else {
            return Ok(());
        };
        let now = unix_ms()?;
        if p.failure
            .as_ref()
            .is_some_and(|f| f.next_retry_at_ms.is_none_or(|retry| retry > now))
        {
            return Ok(());
        }
        let ttl = self.profile.lease_ttl;
        let mono = monotonic_ms()?;
        let generation_id = p.binding.generation_id.clone();
        if self
            .lease
            .as_ref()
            .is_none_or(|lease| lease.expires_mono_ms <= mono)
        {
            let identity = LeaseIdentity {
                lease_id: format!("{}:archive:{}", self.run_id, p.binding.generation),
                run_id: self.run_id.clone(),
                destination_id: DESTINATION.into(),
                anchor_id: Some(p.binding.anchor.clone()),
                capture_epoch: p.binding.epoch.clone(),
                generation: p.binding.generation,
                configuration_fingerprint: self.profile.fingerprint.clone(),
            };
            self.lease = writer
                    .service_destination(HOLD, move |db| {
                        if !is_attached(db.connection(), &generation_id)? {
                            return Ok(None);
                        }
                        db.connection().execute(
                            "UPDATE destination_generation_leases SET state='fenced',revision=revision+1
                             WHERE destination_id=?1 AND run_id!=?2 AND state='held'
                               AND NOT EXISTS(SELECT 1 FROM runtime_ownership o
                                 WHERE o.run_id=destination_generation_leases.run_id
                                   AND o.state='held' AND o.ownership_deadline_mono_ms>?3)",
                            params![DESTINATION,identity.run_id,mono],
                        )?;
                        acquire(db, identity, mono, ttl)
                            .map(Some)
                            .map_err(|_| JournalError::Conflict("M5_ARCHIVE_LEASE_UNAVAILABLE"))
                    })
                    .map_err(|error| error_code(&error))?;
        } else if let Some(lease) = self
            .lease
            .clone()
            .filter(|lease| lease.expires_mono_ms - mono < ttl / 2)
        {
            let updated = writer
                .service_destination(HOLD, move |db| {
                    if !is_attached(db.connection(), &generation_id)? {
                        return Ok(None);
                    }
                    renew(db, &lease, mono, ttl)
                        .map(Some)
                        .map_err(|_| JournalError::Conflict("M5_ARCHIVE_LEASE_UNAVAILABLE"))
                })
                .map_err(|error| error_code(&error))?;
            let Some(updated) = updated else {
                return Ok(());
            };
            self.lease = Some(updated);
        }
        let Some(lease) = self.lease.clone() else {
            return Ok(());
        };
        let remaining = self.profile.budget_bytes.saturating_sub(p.output_bytes);
        if p.snapshot_next <= p.binding.snapshot_last {
            let last = p
                .binding
                .snapshot_last
                .min(p.snapshot_next + SNAPSHOT_ROWS - 1);
            let intent = self.intent(&p.binding, p.snapshot_next, last, "snapshot");
            let result =
                read_snapshot(&self.profile, &p.binding, p.snapshot_next, last).and_then(|rows| {
                    publish_snapshot_segment(&self.profile.root, &intent, &rows, remaining)
                });
            match result {
                Ok(segment) => {
                    leased_write(writer, lease, move |tx| {
                        let changed = tx.execute(
                            "UPDATE archive_replay_jobs SET snapshot_next=?1,output_bytes=output_bytes+?2
                             WHERE generation_id=?3 AND snapshot_next=?4 AND state='attached'",
                            params![last+1,segment.bytes,intent.generation_id,intent.start_seq],
                        )?;
                        if changed != 1 {
                            return Err(ArchiveError::Blocked("snapshot cursor changed"));
                        }
                        tx.execute(
                            "INSERT INTO archive_baseline_segments VALUES(?1,?2,?3,?4,?5,?6)",
                            params![
                                intent.generation_id,
                                intent.intent_id,
                                intent.start_seq,
                                last,
                                segment.publication.manifest_hash,
                                segment.marker_hash
                            ],
                        )?;
                        complete_failure(tx, p.failure.as_ref())?;
                        Ok(())
                    })?;
                }
                Err(error) => record_failure(writer, lease, intent, p.failure, error)?,
            }
            return Ok(());
        }
        if p.head <= p.checkpoint {
            if Instant::now() >= self.flush_by {
                self.flush_by = Instant::now() + self.profile.schedule;
            }
            return Ok(());
        }
        let range = match &p.pending {
            Some(intent) => read_exact_complete_range(
                &self.profile.journal,
                intent.start_seq,
                intent.end_seq,
                self.profile.max_events,
                self.profile.max_copy_bytes,
                HOLD,
            )
            .map(Some),
            None => read_complete_range(
                &self.profile.journal,
                p.checkpoint,
                self.profile.max_events,
                self.profile.max_copy_bytes,
                HOLD,
            ),
        };
        let range = match range {
            Ok(Some(range)) => range,
            Ok(None) | Err(JournalError::Unavailable(_)) => {
                let intent = p.pending.unwrap_or_else(|| {
                    self.intent(&p.binding, p.checkpoint + 1, p.checkpoint + 1, "wal")
                });
                record_failure(
                    writer,
                    lease,
                    intent,
                    p.failure,
                    ArchiveError::Blocked("M5_ARCHIVE_JOURNAL_GAP"),
                )?;
                return Ok(());
            }
            Err(error) => return Err(error_code(&error)),
        };
        if p.pending.is_none()
            && Instant::now() < self.flush_by
            && range
                .events
                .iter()
                .map(|event| event.payload.len())
                .sum::<usize>()
                < self.profile.segment_bytes
        {
            return Ok(());
        }
        let intent = p
            .pending
            .unwrap_or_else(|| self.intent(&p.binding, range.first_seq, range.last_seq, "wal"));
        let selected = intent.clone();
        let initial_seq = p.binding.start + 1;
        if !leased_write(writer, lease.clone(), move |tx| {
            select_jsonl_intent(tx, &selected, initial_seq)
        })? {
            return Ok(());
        }
        crate::m2_fault_status::fault_hook(crate::m2_fault_status::FaultHook::ArchiveIntentDurable);
        match publish_jsonl_segment(&self.profile.root, &intent, &range, remaining) {
            Ok(segment) => {
                if leased_write(writer, lease, move |tx| {
                    finish_jsonl_segment(tx, &intent, &segment, initial_seq, p.failure.as_ref())?;
                    tx.execute("UPDATE archive_replay_jobs SET output_bytes=output_bytes+?1 WHERE generation_id=?2",
                               params![segment.bytes,intent.generation_id])?;
                    if intent.end_seq >= p.binding.fence {
                        tx.execute("UPDATE archive_generations SET state='live' WHERE generation_id=?1 AND state='candidate'",
                                   [&intent.generation_id])?;
                    }
                    Ok(())
                })? {
                    crate::m2_fault_status::fault_hook(
                        crate::m2_fault_status::FaultHook::CheckpointAfterCommit,
                    );
                    self.flush_by = Instant::now() + self.profile.schedule;
                }
            }
            Err(error) => record_failure(writer, lease, intent, p.failure, error)?,
        }
        Ok(())
    }

    fn intent(&self, b: &Binding, start: u64, end: u64, domain: &str) -> SegmentIntent {
        SegmentIntent {
            intent_id: format!(
                "{domain}-{}",
                sha256(
                    format!(
                        "{}:{}:{start}:{end}",
                        b.generation_id, self.profile.fingerprint
                    )
                    .as_bytes()
                )
            ),
            destination_id: DESTINATION.into(),
            generation_id: b.generation_id.clone(),
            capture_epoch: b.epoch.clone(),
            generation: b.generation,
            anchor_id: Some(b.anchor.clone()),
            start_seq: start,
            end_seq: end,
            writer_configuration_hash: self.profile.fingerprint.clone(),
        }
    }
}

fn is_attached(db: &Connection, generation_id: &str) -> Result<bool, JournalError> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM archive_replay_jobs WHERE generation_id=?1 AND state='attached')",
        [generation_id], |r| r.get(0),
    ).map_err(JournalError::from)
}

fn read_snapshot(
    profile: &ArchiveProfile,
    b: &Binding,
    first: u64,
    last: u64,
) -> Result<Vec<(u64, Vec<u8>)>, ArchiveError> {
    let reader = open_reader_with_limits(&profile.journal, HOLD, SNAPSHOT_ROWS as usize)?;
    let mut rows = Vec::new();
    let mut copied = 0usize;
    reader
        .for_each_bounded_params(
            "SELECT e.snapshot_seq,e.canonical_key,e.payload,e.payload_hash
         FROM m3_snapshot_events e JOIN backfill_chunks c USING(chunk_id,generation_id)
         WHERE e.generation_id=?1 AND e.snapshot_seq BETWEEN ?2 AND ?3 AND c.state='complete'
         ORDER BY e.snapshot_seq",
            params![b.snapshot_generation, first, last],
            |r| {
                let seq: u64 = r.get(0)?;
                let key: Vec<u8> = r.get(1)?;
                let payload: Vec<u8> = r.get(2)?;
                let hash: String = r.get(3)?;
                copied = copied.saturating_add(payload.len());
                if copied > profile.max_copy_bytes || sha256(&payload) != hash {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                rows.push((seq, key, payload));
                Ok(())
            },
        )
        .map_err(|_| ArchiveError::Blocked("snapshot range unavailable or invalid"))?;
    drop(reader);
    rows.into_iter()
        .map(|(seq, key, payload)| {
            let row: serde_json::Value = serde_json::from_slice(&payload)?;
            let id = row
                .get(&b.key)
                .and_then(serde_json::Value::as_i64)
                .ok_or(ArchiveError::Blocked("snapshot row key is invalid"))?;
            if key.first() != Some(&1)
                || key.get(1..) != Some(&((id as u64) ^ (1u64 << 63)).to_be_bytes())
                || row
                    .as_object()
                    .is_none_or(|values| values.len() != b.columns.len())
                || b.columns.iter().any(|column| {
                    !row.get(&column.name).is_some_and(|v| match column.oid {
                        20 => v.as_i64().is_some(),
                        25 => v.is_string(),
                        _ => false,
                    })
                })
            {
                return Err(ArchiveError::Blocked("snapshot row differs from binding"));
            }
            Ok((seq, payload))
        })
        .collect()
}

fn leased_write(
    writer: &DestinationWriterClient,
    token: LeaseToken,
    action: impl FnOnce(&Transaction<'_>) -> Result<(), ArchiveError> + Send + 'static,
) -> Result<bool, &'static str> {
    writer
        .service_destination(HOLD, move |db| {
            let tx = db.connection_mut().transaction()?;
            let current = |tx: &Transaction<'_>| -> Result<bool, JournalError> {
                let now = monotonic_ms().map_err(JournalError::Unavailable)?;
                valid_in(tx, &token, now)
                    .map_err(|_| JournalError::Conflict("M5_ARCHIVE_LEASE_LOST"))
            };
            let attached: bool = tx.query_row(
                "SELECT state='attached' FROM archive_replay_jobs WHERE destination_id=?1",
                [DESTINATION],
                |r| r.get(0),
            )?;
            // A pause/detach may race a file write. A result without a committed
            // receipt stays invisible and a resumed worker can adopt the exact intent.
            if !attached || !current(&tx)? {
                return Ok(false);
            }
            action(&tx).map_err(|_| JournalError::Conflict("M5_ARCHIVE_COMMIT_REJECTED"))?;
            if !current(&tx)? {
                return Ok(false);
            }
            tx.commit()?;
            Ok(true)
        })
        .map_err(|error| error_code(&error))
}

fn complete_failure(
    tx: &Transaction<'_>,
    record: Option<&FailureRecord>,
) -> Result<(), ArchiveError> {
    let Some(record) = record else { return Ok(()) };
    let FailedBoundary::Destination {
        capture_epoch,
        generation,
        ..
    } = &record.boundary
    else {
        return Err(ArchiveError::Blocked("invalid archive failure boundary"));
    };
    let action = transition(
        Some(record),
        PolicyEvent::Completed(CompletionToken {
            failure_id: record.failure_id.clone(),
            fingerprint: record.fingerprint.clone(),
            capture_epoch: capture_epoch.clone(),
            generation: Some(*generation),
            attempt: record.attempt,
        }),
        &mut TransitionContext {
            clock: &VirtualClock::new(record.last_failed_at_ms),
            randomness: &mut SplitMix64::new(0),
        },
    );
    PreparedFailureOperation::from_policy_action(action, None)
        .ok_or(ArchiveError::Blocked("archive retry completion rejected"))?
        .execute(tx)?;
    Ok(())
}

fn record_failure(
    writer: &DestinationWriterClient,
    lease: LeaseToken,
    intent: SegmentIntent,
    failure: Option<FailureRecord>,
    error: ArchiveError,
) -> Result<(), &'static str> {
    let outcome = match error {
        ArchiveError::Io(_) | ArchiveError::Sqlite(_) | ArchiveError::Fault(_) => {
            DestinationOutcome::RetryEligible
        }
        ArchiveError::Blocked("M5_ARCHIVE_JOURNAL_GAP") => {
            DestinationOutcome::ContinuityRecoveryRequired
        }
        _ => DestinationOutcome::IntegrityRecoveryRequired,
    };
    eprintln!("M5_ARCHIVE_DELIVERY_FAILED outcome={outcome:?}");
    let now = unix_ms()?;
    let mut randomness = SplitMix64::new(random_u64()?);
    leased_write(writer, lease, move |tx| {
        let action = ArchiveFailureAdapter::prepare_failure(
            failure.as_ref(),
            outcome,
            DESTINATION,
            &intent.capture_epoch,
            intent.generation,
            intent.start_seq,
            intent.end_seq,
            &intent.writer_configuration_hash,
            &mut TransitionContext {
                clock: &VirtualClock::new(now),
                randomness: &mut randomness,
            },
        );
        if let Some(op) =
            PreparedFailureOperation::from_policy_action(action, failure.map(|f| f.failure_id))
        {
            op.execute(tx)?;
        }
        Ok(())
    })
    .map(|_| ())
}

pub(crate) fn error_code(error: &JournalError) -> &'static str {
    match error {
        JournalError::Invalid(code)
        | JournalError::Conflict(code)
        | JournalError::Unavailable(code)
            if code.starts_with("M5_ARCHIVE_") =>
        {
            code
        }
        _ => "M5_ARCHIVE_STORE_FAILED",
    }
}
