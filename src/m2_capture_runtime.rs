//! Durable CopyBoth capture orchestration.
//!
//! This is the single integration boundary between the M1 decoder, the capped M2 spool,
//! SQLite publication and PostgreSQL feedback.  A connection generation is consumed once:
//! every unexpected transport or ownership loss returns to the external supervisor and is
//! never repaired in process.

use crate::article1_capture::{CaptureConfig, CaptureFailure, setup_runtime};
use crate::m1_decoder::{
    ControlContract, CopyBothEvent, Decoder, PgoutputEvent, RelationContract, RowChange,
    TupleValue, WireLimits,
};
use crate::m2_journal::{
    CommitFault, DurableCommit, JournalError, JournalEvent, JournalStore, JournalWriterService,
    SourceCommit, WorkOutcome, transaction_checksum,
};
use crate::m2_spool::{SpoolError, TxnBuffer};
use crate::m5_clickhouse_loop::{
    ClickHousePump, DestinationWriterClient, DestinationWriterInbox, PumpStart,
};
use pg_walstream::{CancellationToken, PgReplicationConnection};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

pub const OWNER_BEAD: &str = "boring-cdc-m2-capture-runtime";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FeedbackPacket {
    pub write_lsn: u64,
    pub flush_lsn: u64,
    pub apply_lsn: u64,
    pub reply_requested: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FeedbackPermit {
    /// No snapshot generation is attached; ordinary durable transaction progress is safe.
    AllowSafeBoundary { lsn: u64 },
    /// A downstream importer gate is closed. M2 does not persist or mutate that gate.
    Hold,
    /// The supplied generation/permit is stale and must not produce feedback.
    Stale,
}

pub trait FeedbackGate {
    fn permit(&mut self, durable_end_lsn: Option<u64>) -> FeedbackPermit;
}

pub struct NoSnapshotGate;
impl FeedbackGate for NoSnapshotGate {
    fn permit(&mut self, durable_end_lsn: Option<u64>) -> FeedbackPermit {
        FeedbackPermit::AllowSafeBoundary {
            lsn: durable_end_lsn.unwrap_or(0),
        }
    }
}

pub trait RuntimeSpool {
    fn push(&mut self, event: &[u8]) -> Result<(), SpoolError>;
    fn drain(&mut self) -> Result<Vec<Vec<u8>>, SpoolError>;
    fn finish(self: Box<Self>) -> Result<(), SpoolError>;
}
impl RuntimeSpool for TxnBuffer {
    fn push(&mut self, event: &[u8]) -> Result<(), SpoolError> {
        let mut receive = self.admit_receive(event.len())?;
        receive.extend_from_slice(event)?;
        self.push_received(receive)
    }
    fn drain(&mut self) -> Result<Vec<Vec<u8>>, SpoolError> {
        self.collect_for_commit()
    }
    fn finish(self: Box<Self>) -> Result<(), SpoolError> {
        (*self).finish()
    }
}

pub trait SpoolFactory {
    fn begin(&mut self, xid: u32) -> Result<Box<dyn RuntimeSpool>, RuntimeError>;
}
impl<F> SpoolFactory for F
where
    F: FnMut(u32) -> Result<Box<dyn RuntimeSpool>, RuntimeError>,
{
    fn begin(&mut self, xid: u32) -> Result<Box<dyn RuntimeSpool>, RuntimeError> {
        self(xid)
    }
}

pub trait DurableJournal {
    fn commit_with_fence(
        &mut self,
        commit: &SourceCommit,
        fence_row: Option<Vec<u8>>,
    ) -> Result<DurableCommit, JournalError> {
        if fence_row.is_some() {
            return Err(JournalError::Unavailable(
                "M3_FENCE_EVIDENCE_WRITER_REQUIRED",
            ));
        }
        self.commit(commit)
    }

    fn commit(&mut self, commit: &SourceCommit) -> Result<DurableCommit, JournalError>;
    fn load_failure(
        &self,
        _failure_id: &str,
        _boundary: crate::failure_policy::FailedBoundary,
    ) -> Result<Option<crate::failure_policy::FailureRecord>, JournalError> {
        Ok(None)
    }
    fn persist_failure(
        &mut self,
        _operation: crate::failure_policy::PreparedFailureOperation,
    ) -> Result<(), JournalError> {
        Ok(())
    }
    fn active_capture_failure_id(&self) -> Result<Option<String>, JournalError> {
        Ok(None)
    }
    fn pressure_tick(
        &mut self,
        _thresholds: crate::m2_pressure::PressureThresholds,
        _observation: crate::m2_pressure::PressureObservation<'_>,
    ) -> Result<Option<crate::m2_pressure::PressureServiceResult>, JournalError> {
        Ok(None)
    }
}
impl DurableJournal for JournalStore {
    fn commit(&mut self, commit: &SourceCommit) -> Result<DurableCommit, JournalError> {
        self.commit_atomic(commit, crate::m2_journal::CommitFault::None)
    }

    fn commit_with_fence(
        &mut self,
        commit: &SourceCommit,
        fence_row: Option<Vec<u8>>,
    ) -> Result<DurableCommit, JournalError> {
        self.commit_atomic_with_fence(commit, CommitFault::None, fence_row.as_deref())
    }
}
impl DurableJournal for JournalWriterService {
    fn commit(&mut self, commit: &SourceCommit) -> Result<DurableCommit, JournalError> {
        self.commit_with_fence(commit, None)
    }

    fn commit_with_fence(
        &mut self,
        commit: &SourceCommit,
        fence_row: Option<Vec<u8>>,
    ) -> Result<DurableCommit, JournalError> {
        self.enqueue_capture_with_fence(commit.clone(), CommitFault::None, fence_row)
            .map_err(|_| JournalError::BusyBoundExceeded)?;
        loop {
            match self
                .service_next()
                .ok_or(JournalError::Conflict("writer queue lost capture"))??
            {
                WorkOutcome::Durable(durable) => return Ok(durable),
                WorkOutcome::Serviced(_) => continue,
            }
        }
    }
    fn load_failure(
        &self,
        failure_id: &str,
        boundary: crate::failure_policy::FailedBoundary,
    ) -> Result<Option<crate::failure_policy::FailureRecord>, JournalError> {
        JournalWriterService::load_failure(self, failure_id, boundary)
    }
    fn persist_failure(
        &mut self,
        operation: crate::failure_policy::PreparedFailureOperation,
    ) -> Result<(), JournalError> {
        JournalWriterService::persist_failure(self, operation)
    }
    fn active_capture_failure_id(&self) -> Result<Option<String>, JournalError> {
        JournalWriterService::active_capture_failure_id(self)
    }
    fn pressure_tick(
        &mut self,
        thresholds: crate::m2_pressure::PressureThresholds,
        observation: crate::m2_pressure::PressureObservation<'_>,
    ) -> Result<Option<crate::m2_pressure::PressureServiceResult>, JournalError> {
        self.pressure_tick_reserved(thresholds, observation)
            .map(Some)
            .map_err(|_| JournalError::BusyBoundExceeded)
    }
}

impl<J: DurableJournal, S: SpoolFactory, G: FeedbackGate> CaptureRuntime<J, S, G> {
    /// Persist a capture failure through the shared policy and sole fair writer before the
    /// generation is returned to the supervisor. The persisted deadline is therefore authoritative
    /// after process restart.
    pub fn enable_failure_policy(&mut self, capture_epoch: String, config_fingerprint: String) {
        let boundary = crate::failure_policy::FailedBoundary::Capture {
            capture_epoch: capture_epoch.clone(),
            end_lsn: format!("{:016X}", self.durable_end_lsn.unwrap_or(0)),
        };
        self.active_failure = self
            .journal
            .active_capture_failure_id()
            .ok()
            .flatten()
            .and_then(|id| self.journal.load_failure(&id, boundary).ok().flatten());
        self.failure_policy_identity = Some((capture_epoch, config_fingerprint));
    }
    pub fn enable_capture_limits(&mut self, fingerprint: String, bytes: u64, events: u64) {
        self.limit_failure_fingerprint = Some(fingerprint);
        self.capture_limits = Some((bytes, events));
    }
    fn persist_if_enabled(
        &mut self,
        class: crate::failure_policy::FailureClass,
        code: crate::failure_policy::StableErrorCode,
    ) -> Result<(), RuntimeError> {
        if self.failure_policy_identity.is_none() {
            Ok(())
        } else {
            self.persist_capture_failure(class, code)
        }
    }
    fn wire_limit_safe_stop(&mut self, observed: usize) -> Result<(), RuntimeError> {
        let error = RuntimeError::SpoolLimit {
            kind: "wire_frame",
            observed: u64::try_from(observed).ok(),
        };
        self.record_capture_failure(None, &error);
        self.state = RuntimeState::CaptureSafeStopped;
        self.persist_if_enabled(
            crate::failure_policy::FailureClass::Configuration,
            crate::failure_policy::StableErrorCode::ResourceLimit,
        )
    }
    fn persist_capture_failure(
        &mut self,
        class: crate::failure_policy::FailureClass,
        code: crate::failure_policy::StableErrorCode,
    ) -> Result<(), RuntimeError> {
        use std::time::{SystemTime, UNIX_EPOCH};
        if self.last_failure_telemetry.is_none() {
            self.record_capture_failure(None, &RuntimeError::ReconciliationRequired);
        }
        let (capture_epoch, mut config_fingerprint) =
            self.failure_policy_identity.clone().ok_or_else(|| {
                RuntimeError::JournalTransient("failure policy identity unavailable".into())
            })?;
        if class == crate::failure_policy::FailureClass::Configuration
            && code == crate::failure_policy::StableErrorCode::ResourceLimit
        {
            config_fingerprint = self.limit_failure_fingerprint.clone().ok_or_else(|| {
                RuntimeError::JournalTransient("capture limit fingerprint unavailable".into())
            })?;
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| RuntimeError::JournalTransient("failure policy clock invalid".into()))?
            .as_millis() as u64;
        let mut random_bytes = [0_u8; 8];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut source| std::io::Read::read_exact(&mut source, &mut random_bytes))
            .map_err(|_| {
                RuntimeError::JournalTransient("failure policy randomness unavailable".into())
            })?;
        let random_sample = u64::from_be_bytes(random_bytes);
        use crate::failure_policy::{
            CaptureFailureTelemetry, Component, FailedBoundary, FailureObservation,
            FingerprintInput, PolicyAction, PolicyEvent, PreparedFailureOperation,
        };
        use crate::m1_transition_kernel::{Randomness, TransitionContext, VirtualClock};
        struct One(u64);
        impl Randomness for One {
            fn next_u64(&mut self) -> u64 {
                self.0
            }
        }
        let boundary = FailedBoundary::Capture {
            capture_epoch: capture_epoch.clone(),
            end_lsn: self
                .last_failure_telemetry
                .as_ref()
                .and_then(|t| t.final_lsn.clone())
                .unwrap_or_else(|| format!("{:016X}", self.durable_end_lsn.unwrap_or(0))),
        };
        let observation = FailureObservation {
            destination_id: None,
            fingerprint: FingerprintInput {
                component: Component::Capture,
                class,
                code,
                boundary: boundary.clone(),
                relevant_configuration_fingerprint: config_fingerprint.clone(),
                context: BTreeMap::from([(
                    crate::failure_policy::SafeContextKey::Operation,
                    crate::failure_policy::SafeContextValue::Capture,
                )]),
            },
        };
        let clock = VirtualClock::new(now_ms);
        let mut random = One(random_sample);
        let mut context = TransitionContext {
            clock: &clock,
            randomness: &mut random,
        };
        let candidate = crate::failure_policy::transition(
            None,
            PolicyEvent::Observe(observation.clone()),
            &mut context,
        );
        let PolicyAction::Persist(candidate_record) = candidate else {
            return Err(RuntimeError::JournalTransient(
                "failure policy did not persist".into(),
            ));
        };
        let current = self
            .journal
            .load_failure(&candidate_record.failure_id, boundary)
            .map_err(|e| RuntimeError::JournalTransient(e.to_string()))?;
        let action = crate::failure_policy::transition(
            current.as_ref(),
            PolicyEvent::Observe(observation),
            &mut context,
        );
        let mut operation = PreparedFailureOperation::from_policy_action(
            action,
            current.as_ref().map(|record| record.failure_id.clone()),
        )
        .ok_or_else(|| {
            RuntimeError::JournalTransient("failure policy suppressed persistence".into())
        })?;
        if let Some(previous) = self.active_failure.as_ref()
            && previous.failure_id != candidate_record.failure_id
            && previous.last_rearm_token_digest.is_some()
        {
            operation = PreparedFailureOperation::supersede_rearmed_capture(previous, operation)
                .ok_or_else(|| {
                    RuntimeError::JournalTransient("capture failure supersession invalid".into())
                })?;
        }
        let persisted = match &operation {
            PreparedFailureOperation::StoreAndArm { record, .. }
            | PreparedFailureOperation::Rearm { record, .. } => Some(record.clone()),
            PreparedFailureOperation::SupersedeRearmedCapture { replacement, .. } => {
                match replacement.as_ref() {
                    PreparedFailureOperation::StoreAndArm { record, .. } => Some(record.clone()),
                    _ => None,
                }
            }
            PreparedFailureOperation::Clear { .. } => None,
            PreparedFailureOperation::WithCaptureTelemetry { .. } => {
                unreachable!("policy transition does not attach runtime telemetry")
            }
        };
        let telemetry = self
            .last_failure_telemetry
            .take()
            .unwrap_or(CaptureFailureTelemetry {
                capture_epoch,
                xid: None,
                final_lsn: None,
                observed_bytes: None,
                observed_events: None,
                limit_bytes: self.capture_limits.map(|limits| limits.0),
                limit_events: self.capture_limits.map(|limits| limits.1),
            });
        if matches!(
            operation,
            PreparedFailureOperation::StoreAndArm { .. }
                | PreparedFailureOperation::SupersedeRearmedCapture { .. }
        ) {
            operation = operation.with_capture_telemetry(telemetry).ok_or_else(|| {
                RuntimeError::JournalTransient("capture telemetry identity mismatch".into())
            })?;
        }
        self.journal
            .persist_failure(operation)
            .map_err(|e| RuntimeError::JournalTransient(e.to_string()))?;
        self.active_failure = persisted;
        Ok(())
    }
    fn clear_completed_failure(&mut self) -> Result<(), RuntimeError> {
        use crate::failure_policy::{CompletionToken, PolicyEvent, PreparedFailureOperation};
        use crate::m1_transition_kernel::{Randomness, TransitionContext, VirtualClock};
        let Some(record) = self.active_failure.clone() else {
            return Ok(());
        };
        struct Zero;
        impl Randomness for Zero {
            fn next_u64(&mut self) -> u64 {
                0
            }
        }
        let clock = VirtualClock::new(record.last_failed_at_ms.saturating_add(1));
        let mut random = Zero;
        let mut context = TransitionContext {
            clock: &clock,
            randomness: &mut random,
        };
        let action = crate::failure_policy::transition(
            Some(&record),
            PolicyEvent::Completed(CompletionToken {
                failure_id: record.failure_id.clone(),
                fingerprint: record.fingerprint.clone(),
                capture_epoch: record.boundary.capture_epoch().to_owned(),
                generation: record.boundary.generation(),
                attempt: record.attempt,
            }),
            &mut context,
        );
        let operation = PreparedFailureOperation::from_policy_action(action, None)
            .ok_or(RuntimeError::Protocol("capture_failure_clear_rejected"))?;
        self.journal
            .persist_failure(operation)
            .map_err(|e| RuntimeError::JournalTransient(e.to_string()))?;
        self.active_failure = None;
        Ok(())
    }
    pub fn rearm_capture_failure(
        &mut self,
        current: &crate::failure_policy::FailureRecord,
        request: crate::failure_policy::RearmRequest,
        now_ms: u64,
    ) -> Result<(), RuntimeError> {
        use crate::failure_policy::{PolicyAction, PolicyEvent, PreparedFailureOperation};
        use crate::m1_transition_kernel::{Randomness, TransitionContext, VirtualClock};
        struct Zero;
        impl Randomness for Zero {
            fn next_u64(&mut self) -> u64 {
                0
            }
        }
        let clock = VirtualClock::new(now_ms);
        let mut randomness = Zero;
        let mut context = TransitionContext {
            clock: &clock,
            randomness: &mut randomness,
        };
        let action = crate::failure_policy::transition(
            Some(current),
            PolicyEvent::Rearm(request),
            &mut context,
        );
        if !matches!(action, PolicyAction::Rearmed { .. }) {
            return Err(RuntimeError::Protocol("capture_rearm_rejected"));
        }
        let operation = PreparedFailureOperation::from_policy_action(action, None)
            .ok_or(RuntimeError::Protocol("capture_rearm_missing_operation"))?;
        self.journal
            .persist_failure(operation)
            .map_err(|error| RuntimeError::JournalTransient(error.to_string()))?;
        // Re-arm authorizes only a supervised successor. Frames were deliberately discarded while
        // fenced, so resuming this CopyBoth generation would be unsafe.
        self.state = RuntimeState::ExpectedClose;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeState {
    Starting,
    Capturing,
    CaptureSafeStopped,
    ExpectedClose,
    OwnershipLost,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RuntimeError {
    Decode(&'static str),
    SchemaChange(&'static str),
    Spool(String),
    SpoolLimit {
        kind: &'static str,
        observed: Option<u64>,
    },
    JournalTransient(String),
    JournalIntegrity(String),
    Protocol(&'static str),
    Feedback,
    UnexpectedCopyBothLoss,
    OwnershipLost,
    RetryNotDue {
        next_retry_at_ms: u64,
    },
    ReconciliationRequired,
}
impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for RuntimeError {}

struct ActiveTransaction {
    xid: u32,
    final_lsn: u64,
    observed_bytes: u64,
    observed_events: u64,
    origin: Option<(u64, String)>,
    spool: Box<dyn RuntimeSpool>,
}

#[derive(Clone, Debug)]
struct RuntimePressureFilesystem {
    observation_path: std::path::PathBuf,
    thresholds: crate::m2_pressure::PressureThresholds,
    capture_critical: bool,
}

#[derive(Clone, Debug)]
struct RuntimePressureConfig {
    filesystems: Vec<RuntimePressureFilesystem>,
    capture_epoch: String,
    replay_window_ms: u64,
}

struct CanonicalRelation {
    version: crate::m1_source_identity::RelationSchemaVersion,
    schema: crate::m2_journal::RelationSchema,
}

struct CanonicalCaptureContext {
    source: crate::m1_source_identity::SourceIdentity,
    capture_epoch: crate::m1_transition_kernel::CaptureEpoch,
    publication: String,
    catalog: PgReplicationConnection,
    relations: BTreeMap<u32, CanonicalRelation>,
}

pub struct CaptureRuntime<J, S, G> {
    decoder: Decoder,
    contracts: BTreeMap<u32, RelationContract>,
    journal: J,
    spools: S,
    gate: G,
    active: Option<ActiveTransaction>,
    durable_end_lsn: Option<u64>,
    state: RuntimeState,
    feedback: Vec<FeedbackPacket>,
    committed_transactions: u64,
    failure_policy_identity: Option<(String, String)>,
    limit_failure_fingerprint: Option<String>,
    capture_limits: Option<(u64, u64)>,
    last_failure_telemetry: Option<crate::failure_policy::CaptureFailureTelemetry>,
    active_failure: Option<crate::failure_policy::FailureRecord>,
    pressure: Option<RuntimePressureConfig>,
    canonical: Option<CanonicalCaptureContext>,
    bootstrap_raw_control_rows: bool,
}

impl<J: DurableJournal, S: SpoolFactory, G: FeedbackGate> CaptureRuntime<J, S, G> {
    pub fn new(
        journal: J,
        spools: S,
        gate: G,
        contracts: BTreeMap<u32, RelationContract>,
        durable_end_lsn: Option<u64>,
    ) -> Self {
        Self {
            decoder: Decoder::new(WireLimits::default()),
            contracts,
            journal,
            spools,
            gate,
            active: None,
            durable_end_lsn,
            state: RuntimeState::Starting,
            feedback: Vec::new(),
            committed_transactions: 0,
            failure_policy_identity: None,
            limit_failure_fingerprint: None,
            capture_limits: None,
            last_failure_telemetry: None,
            active_failure: None,
            pressure: None,
            canonical: None,
            bootstrap_raw_control_rows: false,
        }
    }

    /// Activate M0 event rendering for a bootstrap-owned capture connection after the imported
    /// snapshot schema and source identity have been proved. Relation messages still trigger a
    /// fresh catalog read before any row reaches the journal.
    pub fn enable_canonical_bootstrap_capture(
        &mut self,
        source: crate::m1_source_identity::SourceIdentity,
        capture_epoch: crate::m1_transition_kernel::CaptureEpoch,
        publication: String,
        catalog: PgReplicationConnection,
    ) -> Result<(), RuntimeError> {
        if self.state != RuntimeState::Starting || self.active.is_some() || self.canonical.is_some()
        {
            return Err(RuntimeError::Protocol("canonical_capture_already_started"));
        }
        self.canonical = Some(CanonicalCaptureContext {
            source,
            capture_epoch,
            publication,
            catalog,
            relations: BTreeMap::new(),
        });
        self.bootstrap_raw_control_rows = true;
        Ok(())
    }
    pub fn state(&self) -> RuntimeState {
        self.state
    }
    /// Return the sole journal after a clean transaction boundary and expected close.
    pub fn into_journal(self) -> Result<J, RuntimeError> {
        if self.state != RuntimeState::ExpectedClose
            || self.active.is_some()
            || !self.feedback.is_empty()
        {
            return Err(RuntimeError::ReconciliationRequired);
        }
        Ok(self.journal)
    }
    pub fn durable_end_lsn(&self) -> Option<u64> {
        self.durable_end_lsn
    }
    pub fn committed_transactions(&self) -> u64 {
        self.committed_transactions
    }
    pub fn take_feedback(&mut self) -> Vec<FeedbackPacket> {
        std::mem::take(&mut self.feedback)
    }

    pub fn enable_pressure_service(
        &mut self,
        journal_path: std::path::PathBuf,
        thresholds: crate::m2_pressure::PressureThresholds,
        capture_epoch: String,
        replay_window_ms: u64,
    ) {
        self.enable_pressure_filesystems(
            vec![RuntimePressureFilesystem {
                observation_path: journal_path,
                thresholds,
                capture_critical: true,
            }],
            capture_epoch,
            replay_window_ms,
        );
    }
    fn enable_pressure_filesystems(
        &mut self,
        filesystems: Vec<RuntimePressureFilesystem>,
        capture_epoch: String,
        replay_window_ms: u64,
    ) {
        self.pressure = Some(RuntimePressureConfig {
            filesystems,
            capture_epoch,
            replay_window_ms,
        });
    }
    fn service_pressure(&mut self) -> Result<(), RuntimeError> {
        let Some(config) = self.pressure.clone() else {
            return Ok(());
        };
        let observations = config
            .filesystems
            .iter()
            .map(|filesystem| {
                filesystem_free_bytes(&filesystem.observation_path)
                    .map(|free| (free, filesystem.thresholds))
                    .map_err(|_| {
                        RuntimeError::JournalTransient(
                            "pressure filesystem observation failed".into(),
                        )
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let (worst_index, decision) =
            crate::m2_pressure::decide_pressure_filesystems(&observations)
                .map_err(|error| RuntimeError::JournalTransient(error.to_string()))?;
        let capture_hard = capture_filesystem_is_hard(&config.filesystems, &observations)?;
        let free = decision.free_bytes;
        let thresholds = observations[worst_index].1;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| RuntimeError::JournalTransient("pressure clock invalid".into()))?
            .as_millis() as i64;
        let cutoff = now.saturating_sub(config.replay_window_ms.min(i64::MAX as u64) as i64);
        let result = self
            .journal
            .pressure_tick(
                thresholds,
                crate::m2_pressure::PressureObservation {
                    free_bytes: free,
                    capture_epoch: &config.capture_epoch,
                    replay_from_seq: 1,
                    replay_cutoff_unix_ms: Some(cutoff),
                    now_unix_ms: now,
                },
            )
            .map_err(|e| RuntimeError::JournalTransient(e.to_string()))?;
        let result = result
            .ok_or_else(|| RuntimeError::JournalTransient("pressure service unavailable".into()))?;
        if pressure_stops_capture(&result.decision, capture_hard) {
            self.state = RuntimeState::CaptureSafeStopped;
        }
        Ok(())
    }

    pub fn receive(&mut self, frame: &[u8]) -> Result<(), RuntimeError> {
        if self.state == RuntimeState::CaptureSafeStopped {
            if frame.len() == 18 && frame[0] == b'k' && frame[17] == 1 {
                self.queue_feedback(true);
                return Ok(());
            }
            return Ok(()); // alive and fenced: drain transport without decoding or dispatch
        }
        if matches!(
            self.state,
            RuntimeState::OwnershipLost | RuntimeState::ExpectedClose
        ) {
            return Err(RuntimeError::Protocol("runtime_not_receiving"));
        }
        self.state = RuntimeState::Capturing;
        self.last_failure_telemetry = None;
        if frame.len() > WireLimits::default().max_copy_data_bytes {
            let error = RuntimeError::Spool("transport frame exceeds admitted limit".into());
            self.record_capture_failure(None, &error);
            return self.safe_stop(error);
        }
        let decoded = match self.decoder.decode_copy_data(frame) {
            Ok(decoded) => decoded,
            Err(failure) => {
                let error = RuntimeError::Decode(failure.fingerprint);
                self.record_capture_failure(None, &error);
                self.state = RuntimeState::CaptureSafeStopped;
                return Err(error);
            }
        };
        let prior_transaction = self.active.as_ref().map(|active| {
            (
                active.xid,
                active.final_lsn,
                active.observed_bytes,
                active.observed_events,
            )
        });
        let result = self.route(decoded);
        if let Err(error) = &result
            && self.last_failure_telemetry.is_none()
        {
            self.record_capture_failure(prior_transaction, error);
        }
        if result.is_err() && self.state == RuntimeState::Capturing {
            self.state = RuntimeState::CaptureSafeStopped;
        }
        result
    }

    fn record_capture_failure(
        &mut self,
        prior: Option<(u32, u64, u64, u64)>,
        error: &RuntimeError,
    ) {
        let Some((capture_epoch, _)) = &self.failure_policy_identity else {
            return;
        };
        let transaction = self
            .active
            .as_ref()
            .map(|active| {
                (
                    active.xid,
                    active.final_lsn,
                    active.observed_bytes,
                    active.observed_events,
                )
            })
            .or(prior);
        self.last_failure_telemetry = Some(crate::failure_policy::CaptureFailureTelemetry {
            capture_epoch: capture_epoch.clone(),
            xid: transaction.map(|x| x.0.to_string()),
            final_lsn: transaction.map(|x| format!("{:016X}", x.1)),
            observed_bytes: match error {
                RuntimeError::SpoolLimit {
                    kind: "transaction_bytes",
                    observed: Some(value),
                } => Some(*value),
                _ => transaction.map(|x| x.2),
            },
            observed_events: match error {
                RuntimeError::SpoolLimit {
                    kind: "transaction_events",
                    observed: Some(value),
                } => Some(*value),
                _ => transaction.map(|x| x.3),
            },
            limit_bytes: self.capture_limits.map(|limits| limits.0),
            limit_events: self.capture_limits.map(|limits| limits.1),
        });
    }

    fn route(&mut self, decoded: CopyBothEvent) -> Result<(), RuntimeError> {
        match decoded {
            CopyBothEvent::Keepalive {
                reply_requested, ..
            } => {
                if reply_requested {
                    self.queue_feedback(true);
                }
                Ok(())
            }
            CopyBothEvent::XLogData { event, .. } => self.route_pgoutput(event),
        }
    }

    fn route_pgoutput(&mut self, event: PgoutputEvent) -> Result<(), RuntimeError> {
        match event {
            PgoutputEvent::Begin { xid, final_lsn, .. } => {
                if self.active.is_some() {
                    return self.safe_stop(RuntimeError::Protocol("nested_transaction"));
                }
                let spool = match self.spools.begin(xid) {
                    Ok(spool) => spool,
                    Err(error) => {
                        self.record_capture_failure(Some((xid, final_lsn, 0, 0)), &error);
                        return Err(error);
                    }
                };
                self.active = Some(ActiveTransaction {
                    xid,
                    final_lsn,
                    observed_bytes: 0,
                    observed_events: 0,
                    origin: None,
                    spool,
                });
                Ok(())
            }
            PgoutputEvent::RelationNeedsValidation(relation) => {
                let contract = self
                    .contracts
                    .get(&relation.id)
                    .filter(|c| c.relation == relation)
                    .cloned()
                    .ok_or(RuntimeError::SchemaChange("relation_contract_mismatch"))?;
                if contract.control.is_none()
                    && let Some(canonical) = self.canonical.as_mut()
                {
                    let catalog = crate::m2_catalog_reader::read_simple_relation(
                        &mut canonical.catalog,
                        &canonical.publication,
                        &canonical.source,
                        &contract,
                    )
                    .map_err(|_| RuntimeError::SchemaChange("catalog_relation_not_admitted"))?;
                    let bytes = catalog
                        .encode()
                        .map_err(|_| RuntimeError::SchemaChange("catalog_relation_invalid"))?;
                    let version = crate::m1_source_identity::RelationSchemaVersion::derive(
                        catalog.logical_table,
                        catalog.relation_id,
                        &bytes,
                    )
                    .map_err(|_| RuntimeError::SchemaChange("catalog_relation_invalid"))?;
                    let fingerprint = version
                        .fingerprint()
                        .bytes()
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect();
                    canonical.relations.insert(
                        relation.id,
                        CanonicalRelation {
                            version,
                            schema: crate::m2_journal::RelationSchema {
                                fingerprint,
                                relation_id: relation.id.to_string(),
                                checksum: format!("{:x}", Sha256::digest(&bytes)),
                                canonical_schema: bytes,
                            },
                        },
                    );
                }
                self.decoder
                    .admit_relation(contract)
                    .map_err(|failure| RuntimeError::Decode(failure.fingerprint))
            }
            PgoutputEvent::RelationMetadata(_) => Ok(()),
            PgoutputEvent::Origin { origin_lsn, name } => {
                let active = self
                    .active
                    .as_mut()
                    .ok_or(RuntimeError::Protocol("origin_without_transaction"))?;
                active.origin = Some((origin_lsn, name));
                Ok(())
            }
            PgoutputEvent::Row(row) => {
                let control_kind = self
                    .contracts
                    .get(&row.relation_id)
                    .and_then(|contract| contract.control.as_ref())
                    .map(|_| {
                        if self.contracts[&row.relation_id].relation.name == "heartbeat" {
                            "heartbeat"
                        } else {
                            "capture_fence"
                        }
                    });
                let payload =
                    encode_row(&row, self.active.as_ref().and_then(|a| a.origin.as_ref()))?;
                let staged = serde_json::to_vec(&StagedEvent {
                    relation_id: row.relation_id,
                    control_kind,
                    payload,
                })
                .map_err(|_| RuntimeError::Protocol("event_encoding"))?;
                let active = self
                    .active
                    .as_mut()
                    .ok_or(RuntimeError::Protocol("row_without_transaction"))?;
                active.observed_bytes = active.observed_bytes.saturating_add(staged.len() as u64);
                active.observed_events = active.observed_events.saturating_add(1);
                active.spool.push(&staged).map_err(|e| {
                    self.state = RuntimeState::CaptureSafeStopped;
                    spool_runtime_error(e)
                })
            }
            PgoutputEvent::Commit {
                commit_lsn,
                end_lsn,
                row_count,
                ..
            } => self.publish(commit_lsn, end_lsn, row_count),
        }
    }

    fn publish(
        &mut self,
        commit_lsn: u64,
        end_lsn: u64,
        row_count: u64,
    ) -> Result<(), RuntimeError> {
        let mut active = self
            .active
            .take()
            .ok_or(RuntimeError::Protocol("commit_without_spool"))?;
        let payloads = active.spool.drain().map_err(spool_runtime_error)?;
        if payloads.len() as u64 != row_count {
            return self.safe_stop(RuntimeError::Protocol("row_count_mismatch"));
        }
        let mut events = Vec::new();
        let mut fence_row = None;
        let mut schemas = BTreeMap::new();
        for (row_ordinal, staged) in payloads.into_iter().enumerate() {
            let staged: StagedEventOwned = serde_json::from_slice(&staged)
                .map_err(|_| RuntimeError::Protocol("staged_event_corrupt"))?;
            if let Some(canonical) = self.canonical.as_ref()
                && !self.bootstrap_raw_control_rows
                && let Some(kind) = staged.control_kind.as_deref()
            {
                let row = decode_staged_row(&staged.payload, active.xid)?;
                if row.relation_id != staged.relation_id
                    || row.ordinal != row_ordinal as u64
                    || row.kind != crate::m1_decoder::RowKind::Update
                {
                    return self
                        .safe_stop(RuntimeError::Protocol("staged_control_position_mismatch"));
                }
                let parse_column = |index| {
                    let bytes = match row.new.as_deref()?.get(index)? {
                        TupleValue::Text(bytes) => bytes,
                        _ => return None,
                    };
                    std::str::from_utf8(bytes).ok()?.parse::<u64>().ok()
                };
                let generation = if kind == "capture_fence" {
                    if fence_row.replace(staged.payload).is_some() {
                        return self.safe_stop(RuntimeError::Protocol("multiple_capture_fences"));
                    }

                    if parse_column(1) != Some(canonical.capture_epoch.get()) {
                        return self.safe_stop(RuntimeError::Protocol("fence_epoch_mismatch"));
                    }
                    Some(
                        parse_column(2)
                            .ok_or(RuntimeError::Protocol("fence_generation_invalid"))?,
                    )
                } else {
                    None
                };
                let (event_id, envelope) = crate::m2_event_envelope::render_control_template(
                    &canonical.source,
                    canonical.capture_epoch,
                    crate::m2_event_envelope::ControlPosition {
                        kind,
                        generation,
                        xid: active.xid,
                        row_ordinal: row.ordinal,
                        commit_lsn: crate::m1_transition_kernel::ReceivedLsn::from_wire(commit_lsn),
                        end_lsn: crate::m1_transition_kernel::ReceivedLsn::from_wire(end_lsn),
                    },
                )
                .map_err(|_| RuntimeError::Protocol("control_canonicalization_failed"))?;
                let ordinal = u32::try_from(events.len())
                    .map_err(|_| RuntimeError::Protocol("event_ordinal_overflow"))?;
                let source_row_ordinal = u32::try_from(row.ordinal)
                    .map_err(|_| RuntimeError::Protocol("row_ordinal_overflow"))?;
                events.push(JournalEvent {
                    event_id,
                    transaction_ordinal: ordinal,
                    source_row_ordinal,
                    source_mutation_ordinal: 0,
                    relation_schema_fingerprint: None,
                    control_kind: Some(kind.to_owned()),
                    payload_hash: format!("{:x}", Sha256::digest(&envelope.json)),
                    payload: envelope.json,
                    canonical_payload: Some(envelope.canonical_preimage),
                    canonical_payload_hash: Some(envelope.canonical_payload_hash),
                });
            } else if let Some(canonical) = self.canonical.as_ref()
                && staged.control_kind.is_none()
            {
                let row = decode_staged_row(&staged.payload, active.xid)?;
                if row.relation_id != staged.relation_id || row.ordinal != row_ordinal as u64 {
                    return self.safe_stop(RuntimeError::Protocol("staged_row_position_mismatch"));
                }
                let contract = self
                    .contracts
                    .get(&row.relation_id)
                    .ok_or(RuntimeError::SchemaChange("row_relation_unadmitted"))?;
                let relation = canonical
                    .relations
                    .get(&row.relation_id)
                    .ok_or(RuntimeError::SchemaChange("row_catalog_unadmitted"))?;
                let templates = crate::m2_event_envelope::render_wal_row_templates(
                    &canonical.source,
                    canonical.capture_epoch,
                    contract,
                    relation.version,
                    &row,
                    crate::m1_transition_kernel::ReceivedLsn::from_wire(commit_lsn),
                    crate::m1_transition_kernel::ReceivedLsn::from_wire(end_lsn),
                )
                .map_err(|error| {
                    let shape = |tuple: Option<&Vec<TupleValue>>| {
                        tuple.map(|values| {
                            values
                                .iter()
                                .map(|value| match value {
                                    TupleValue::Null => 'N',
                                    TupleValue::UnchangedToast => 'U',
                                    TupleValue::Text(_) => 'T',
                                })
                                .collect::<String>()
                        })
                    };
                    eprintln!(
                        "M2_ROW_CANONICALIZATION_REJECTED kind={:?} old_kind={:?} old_shape={:?} new_shape={:?} error={error:?}",
                        row.kind,
                        row.old_kind,
                        shape(row.old.as_ref()),
                        shape(row.new.as_ref()),
                    );
                    RuntimeError::SchemaChange("row_canonicalization_failed")
                })?;
                schemas.insert(relation.schema.fingerprint.clone(), relation.schema.clone());
                for template in templates {
                    let ordinal = u32::try_from(events.len())
                        .map_err(|_| RuntimeError::Protocol("event_ordinal_overflow"))?;
                    let payload_hash = format!("{:x}", Sha256::digest(&template.envelope.json));
                    events.push(JournalEvent {
                        event_id: template.event_id,
                        transaction_ordinal: ordinal,
                        source_row_ordinal: template.source_row_ordinal,
                        source_mutation_ordinal: template.source_mutation_ordinal,
                        relation_schema_fingerprint: Some(template.relation_fingerprint),
                        control_kind: None,
                        payload: template.envelope.json,
                        payload_hash,
                        canonical_payload: Some(template.envelope.canonical_preimage),
                        canonical_payload_hash: Some(template.envelope.canonical_payload_hash),
                    });
                }
            } else {
                let ordinal = u32::try_from(events.len())
                    .map_err(|_| RuntimeError::Protocol("event_ordinal_overflow"))?;
                let source_row_ordinal = u32::try_from(row_ordinal)
                    .map_err(|_| RuntimeError::Protocol("row_ordinal_overflow"))?;
                let payload_hash = format!("{:x}", Sha256::digest(&staged.payload));
                events.push(JournalEvent {
                    event_id: format!("wal:{end_lsn:016X}:{row_ordinal}"),
                    transaction_ordinal: ordinal,
                    source_row_ordinal,
                    source_mutation_ordinal: 0,
                    relation_schema_fingerprint: None,
                    control_kind: staged.control_kind,
                    payload: staged.payload,
                    payload_hash,
                    canonical_payload: None,
                    canonical_payload_hash: None,
                });
            }
        }
        if events.is_empty() {
            return self.safe_stop(RuntimeError::Protocol("empty_transaction"));
        }
        let control_kind = events
            .iter()
            .find_map(|event| event.control_kind.as_deref());
        if control_kind.is_some()
            && events
                .iter()
                .any(|event| event.control_kind.as_deref() != control_kind)
        {
            return self.safe_stop(RuntimeError::Protocol("mixed_control_transaction"));
        }
        let commit = SourceCommit {
            transaction_id: format!("wal:{end_lsn:016X}"),
            xid: active.xid.to_string(),
            end_lsn: format!("{end_lsn:016X}"),
            payload_checksum: transaction_checksum(&events),
            schemas: schemas.into_values().collect(),
            events,
        };
        let durable = self
            .journal
            .commit_with_fence(&commit, fence_row)
            .map_err(|error| {
                self.state = RuntimeState::CaptureSafeStopped;
                match error {
                    JournalError::Sqlite(_)
                    | JournalError::BusyBoundExceeded
                    | JournalError::BusyBoundExceededAfterCommit
                    | JournalError::AmbiguousAfterCommit => {
                        RuntimeError::JournalTransient(error.to_string())
                    }
                    _ => RuntimeError::JournalIntegrity(error.to_string()),
                }
            })?;
        let durable_lsn = parse_lsn(durable.feedback_eligible_end_lsn())?;
        if durable_lsn != end_lsn || commit_lsn > end_lsn {
            return self.safe_stop(RuntimeError::Protocol("durable_boundary_mismatch"));
        }
        active.spool.finish().map_err(spool_runtime_error)?;
        self.committed_transactions = self.committed_transactions.saturating_add(1);
        self.durable_end_lsn = Some(
            self.durable_end_lsn
                .map_or(durable_lsn, |old| old.max(durable_lsn)),
        );
        self.clear_completed_failure()?;
        self.queue_feedback(false);
        Ok(())
    }

    fn queue_feedback(&mut self, _requested: bool) {
        let durable = self.durable_end_lsn;
        if let FeedbackPermit::AllowSafeBoundary { lsn: permitted } = self.gate.permit(durable) {
            let safe = durable.map_or(0, |value| value.min(permitted));
            self.feedback.push(FeedbackPacket {
                write_lsn: safe,
                flush_lsn: safe,
                apply_lsn: safe,
                reply_requested: false,
            });
        }
    }
    fn safe_stop<T>(&mut self, error: RuntimeError) -> Result<T, RuntimeError> {
        self.state = RuntimeState::CaptureSafeStopped;
        Err(error)
    }
    pub fn graceful_shutdown(&mut self) -> Result<(), RuntimeError> {
        if self.active.is_some() {
            return self.safe_stop(RuntimeError::ReconciliationRequired);
        }
        self.state = RuntimeState::ExpectedClose;
        Ok(())
    }
    pub fn unexpected_eof(&mut self) -> RuntimeError {
        self.state = RuntimeState::OwnershipLost;
        RuntimeError::UnexpectedCopyBothLoss
    }
    pub fn ownership_lost(&mut self) -> RuntimeError {
        crate::m2_fault_status::fault_hook(crate::m2_fault_status::FaultHook::OwnershipLost);
        self.state = RuntimeState::OwnershipLost;
        RuntimeError::OwnershipLost
    }
}

#[derive(Serialize)]
struct StagedEvent<'a> {
    relation_id: u32,
    control_kind: Option<&'a str>,
    payload: Vec<u8>,
}
#[derive(Deserialize)]
struct StagedEventOwned {
    relation_id: u32,
    control_kind: Option<String>,
    payload: Vec<u8>,
}

#[derive(Serialize)]
struct EncodedRow<'a> {
    kind: &'static str,
    relation_id: u32,
    ordinal: u64,
    old_kind: Option<&'static str>,
    old: Option<Vec<EncodedTuple>>,
    new: Option<Vec<EncodedTuple>>,
    origin_lsn: Option<u64>,
    origin_name: Option<&'a str>,
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "state", content = "bytes", rename_all = "snake_case")]
enum EncodedTuple {
    Null,
    UnchangedToast,
    Text(Vec<u8>),
}
#[derive(Deserialize)]
struct EncodedRowOwned {
    kind: String,
    relation_id: u32,
    ordinal: u64,
    old_kind: Option<String>,
    old: Option<Vec<EncodedTuple>>,
    new: Option<Vec<EncodedTuple>>,
    origin_lsn: Option<u64>,
    origin_name: Option<String>,
}

fn decode_staged_row(bytes: &[u8], xid: u32) -> Result<RowChange, RuntimeError> {
    let encoded: EncodedRowOwned =
        serde_json::from_slice(bytes).map_err(|_| RuntimeError::Protocol("staged_row_corrupt"))?;
    if encoded.origin_lsn.is_some() || encoded.origin_name.is_some() {
        return Err(RuntimeError::Protocol("origin_row_not_admitted"));
    }
    let kind = match encoded.kind.as_str() {
        "insert" => crate::m1_decoder::RowKind::Insert,
        "update" => crate::m1_decoder::RowKind::Update,
        "delete" => crate::m1_decoder::RowKind::Delete,
        _ => return Err(RuntimeError::Protocol("staged_row_kind_invalid")),
    };
    let old_kind = match encoded.old_kind.as_deref() {
        Some("key") => Some(crate::m1_decoder::OldTupleKind::Key),
        Some("full") => Some(crate::m1_decoder::OldTupleKind::Full),
        None => None,
        _ => return Err(RuntimeError::Protocol("staged_old_kind_invalid")),
    };
    let values = |tuple: Option<Vec<EncodedTuple>>| {
        tuple.map(|items| {
            items
                .into_iter()
                .map(|item| match item {
                    EncodedTuple::Null => TupleValue::Null,
                    EncodedTuple::UnchangedToast => TupleValue::UnchangedToast,
                    EncodedTuple::Text(bytes) => TupleValue::Text(bytes),
                })
                .collect()
        })
    };
    Ok(RowChange {
        xid,
        ordinal: encoded.ordinal,
        relation_id: encoded.relation_id,
        kind,
        old_kind,
        old: values(encoded.old),
        new: values(encoded.new),
    })
}
fn tuples(value: Option<Vec<TupleValue>>) -> Option<Vec<EncodedTuple>> {
    value.map(|values| {
        values
            .into_iter()
            .map(|v| match v {
                TupleValue::Null => EncodedTuple::Null,
                TupleValue::UnchangedToast => EncodedTuple::UnchangedToast,
                TupleValue::Text(b) => EncodedTuple::Text(b),
            })
            .collect()
    })
}
pub(crate) fn encode_row(
    row: &RowChange,
    origin: Option<&(u64, String)>,
) -> Result<Vec<u8>, RuntimeError> {
    serde_json::to_vec(&EncodedRow {
        kind: match row.kind {
            crate::m1_decoder::RowKind::Insert => "insert",
            crate::m1_decoder::RowKind::Update => "update",
            crate::m1_decoder::RowKind::Delete => "delete",
        },
        relation_id: row.relation_id,
        ordinal: row.ordinal,
        old_kind: row.old_kind.map(|v| match v {
            crate::m1_decoder::OldTupleKind::Key => "key",
            crate::m1_decoder::OldTupleKind::Full => "full",
        }),
        old: tuples(row.old.clone()),
        new: tuples(row.new.clone()),
        origin_lsn: origin.map(|v| v.0),
        origin_name: origin.map(|v| v.1.as_str()),
    })
    .map_err(|_| RuntimeError::Protocol("event_encoding"))
}
fn parse_lsn(value: &str) -> Result<u64, RuntimeError> {
    if let Some((high, low)) = value.split_once('/') {
        let high = u64::from_str_radix(high, 16)
            .map_err(|_| RuntimeError::Protocol("invalid_durable_lsn"))?;
        let low = u64::from_str_radix(low, 16)
            .map_err(|_| RuntimeError::Protocol("invalid_durable_lsn"))?;
        return high
            .checked_shl(32)
            .and_then(|prefix| prefix.checked_add(low))
            .ok_or(RuntimeError::Protocol("invalid_durable_lsn"));
    }
    u64::from_str_radix(value, 16).map_err(|_| RuntimeError::Protocol("invalid_durable_lsn"))
}

pub trait RetrySchedule {
    fn next_retry_at_ms(&self) -> Option<u64>;
}
pub fn reconcile_startup(
    schedule: &impl RetrySchedule,
    now_ms: u64,
    ownership_reconciled: bool,
    spool_reconciled: bool,
) -> Result<(), RuntimeError> {
    if !ownership_reconciled || !spool_reconciled {
        return Err(RuntimeError::ReconciliationRequired);
    }
    if let Some(next) = schedule.next_retry_at_ms().filter(|next| *next > now_ms) {
        return Err(RuntimeError::RetryNotDue {
            next_retry_at_ms: next,
        });
    }
    Ok(())
}

/// Production Article-1 transport, consumed directly rather than forked. It opens one CopyBoth
/// generation, delegates every payload to the durable kernel, and sends only queued safe packets.
pub async fn capture_copyboth<J: DurableJournal, S: SpoolFactory, G: FeedbackGate>(
    config: &CaptureConfig,
    cancellation: &CancellationToken,
    runtime: &mut CaptureRuntime<J, S, G>,
) -> Result<(), CaptureFailure> {
    capture_copyboth_until(config, cancellation, runtime, u64::MAX).await
}

pub async fn capture_copyboth_until<J: DurableJournal, S: SpoolFactory, G: FeedbackGate>(
    config: &CaptureConfig,
    cancellation: &CancellationToken,
    runtime: &mut CaptureRuntime<J, S, G>,
    stop_after_commits: u64,
) -> Result<(), CaptureFailure> {
    capture_copyboth_until_with_probe(
        config,
        cancellation,
        runtime,
        stop_after_commits,
        std::time::Duration::from_millis(250),
        |_| Ok(true),
        || Ok(()),
        |_| Ok(()),
    )
    .await
}
fn spool_runtime_error(error: SpoolError) -> RuntimeError {
    match error {
        SpoolError::DiskReserve { .. } => RuntimeError::SpoolLimit {
            kind: "spool_disk_reserve",
            observed: None,
        },
        SpoolError::MemoryLimit(_) => RuntimeError::SpoolLimit {
            kind: "process_memory",
            observed: None,
        },
        SpoolError::FrameLimit { .. } => RuntimeError::SpoolLimit {
            kind: "wire_frame",
            observed: None,
        },
        SpoolError::EventLimit { .. } => RuntimeError::SpoolLimit {
            kind: "event_bytes",
            observed: None,
        },
        SpoolError::TransactionBytesLimit { observed, .. } => RuntimeError::SpoolLimit {
            kind: "transaction_bytes",
            observed: Some(observed),
        },
        SpoolError::TransactionEventsLimit { observed, .. } => RuntimeError::SpoolLimit {
            kind: "transaction_events",
            observed: Some(observed),
        },
        other => RuntimeError::Spool(other.to_string()),
    }
}

fn classify_runtime_failure(
    error: &RuntimeError,
) -> (
    crate::failure_policy::FailureClass,
    crate::failure_policy::StableErrorCode,
    bool,
) {
    use crate::failure_policy::{FailureClass as Class, StableErrorCode as Code};
    match error {
        RuntimeError::JournalTransient(_) => (Class::TransientIo, Code::TransportUnavailable, true),
        RuntimeError::JournalIntegrity(_) => (Class::Integrity, Code::InvalidRecord, false),
        RuntimeError::Spool(message) if message.contains("Io(") || message.contains("Enospc") => {
            (Class::TransientIo, Code::TransportUnavailable, true)
        }
        RuntimeError::OwnershipLost | RuntimeError::UnexpectedCopyBothLoss => {
            (Class::OwnershipLost, Code::TransportUnavailable, false)
        }
        RuntimeError::SpoolLimit { .. } => (Class::Configuration, Code::ResourceLimit, false),
        RuntimeError::Spool(_) => (Class::Integrity, Code::ResourceLimit, false),
        RuntimeError::SchemaChange(_) => {
            (Class::Unsupported, Code::UnsupportedConfiguration, false)
        }
        RuntimeError::Decode(_)
        | RuntimeError::Protocol(_)
        | RuntimeError::ReconciliationRequired => (Class::Integrity, Code::InvalidRecord, false),
        RuntimeError::Feedback => (Class::TransientSource, Code::TransportUnavailable, true),
        RuntimeError::RetryNotDue { .. } => (Class::TransientSource, Code::DeadlineExceeded, true),
    }
}

fn capture_filesystem_is_hard(
    filesystems: &[RuntimePressureFilesystem],
    observations: &[(u64, crate::m2_pressure::PressureThresholds)],
) -> Result<bool, RuntimeError> {
    if filesystems.len() != observations.len() {
        return Err(RuntimeError::JournalTransient(
            "pressure filesystem profile mismatch".into(),
        ));
    }
    filesystems
        .iter()
        .zip(observations)
        .filter(|(filesystem, _)| filesystem.capture_critical)
        .try_fold(false, |hard, (_, (free, thresholds))| {
            crate::m2_pressure::decide_pressure(*free, *thresholds)
                .map(|decision| hard || decision.state == crate::m2_pressure::PressureState::Hard)
                .map_err(|error| RuntimeError::JournalTransient(error.to_string()))
        })
}

fn pressure_stops_capture(
    decision: &crate::m2_pressure::PressureDecision,
    capture_filesystem_hard: bool,
) -> bool {
    decision.actions.safe_stop_capture && capture_filesystem_hard
}

fn validate_pressure_role_devices(
    budget_devices: &[u64],
    roles: &[(usize, u64, bool)],
) -> Result<std::collections::BTreeSet<usize>, &'static str> {
    let mut capture_budget_indexes = std::collections::BTreeSet::new();
    for &(budget_index, role_device, capture_critical) in roles {
        if budget_devices.get(budget_index).copied() != Some(role_device) {
            return Err(
                "pressure role path is on a different physical filesystem than its budget root",
            );
        }
        if capture_critical {
            capture_budget_indexes.insert(budget_index);
        }
    }
    Ok(capture_budget_indexes)
}

fn configured_pressure_filesystems(
    config: &crate::m1_config::PublicConfig,
) -> Result<Vec<RuntimePressureFilesystem>, CaptureFailure> {
    use std::os::unix::fs::MetadataExt;
    let sqlite_path = std::path::Path::new(&config.storage.sqlite_path);
    let sqlite_root = sqlite_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    let role_paths = [
        (sqlite_root, true),
        (std::path::Path::new(&config.storage.sqlite_temp_path), true),
        (std::path::Path::new(&config.storage.spool_path), true),
        (std::path::Path::new(&config.archive.root), false),
    ];
    let budget_devices = config
        .budgets
        .iter()
        .map(|budget| {
            std::fs::metadata(&budget.root)
                .map(|metadata| metadata.dev())
                .map_err(|_| CaptureFailure::at("storage", "M2_PRESSURE_BUDGET_PATH_UNAVAILABLE"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let roles = role_paths
        .iter()
        .map(|(path, capture_critical)| {
            let budget_index = crate::m1_config::filesystem_budget_for_path(&config.budgets, path)
                .map_err(|_| {
                    CaptureFailure::at("configuration", "M2_PRESSURE_BUDGET_PATH_UNCOVERED")
                })?;
            let device = std::fs::metadata(path)
                .map_err(|_| CaptureFailure::at("storage", "M2_PRESSURE_ROLE_PATH_UNAVAILABLE"))?
                .dev();
            Ok((budget_index, device, *capture_critical))
        })
        .collect::<Result<Vec<_>, CaptureFailure>>()?;
    let capture_budget_indexes =
        validate_pressure_role_devices(&budget_devices, &roles).map_err(|_| {
            CaptureFailure::at(
                "configuration",
                "M2_PRESSURE_FILESYSTEM_ASSOCIATION_MISMATCH",
            )
        })?;

    let mut paths = BTreeMap::new();
    let mut budgets = Vec::with_capacity(config.budgets.len());
    for (index, budget) in config.budgets.iter().enumerate() {
        let device = budget_devices[index];
        paths
            .entry(device)
            .or_insert_with(|| std::path::PathBuf::from(&budget.root));
        budgets.push(crate::m2_pressure::FilesystemBudget {
            filesystem_id: device,
            total_bytes: budget.total_bytes.0,
            reserved_free_bytes: budget.reserved_free_bytes.0,
            capture_critical: capture_budget_indexes.contains(&index),
        });
    }
    let derived = crate::m2_pressure::derive_physical_filesystem_thresholds(
        &budgets,
        [
            config.conditions.warning,
            config.conditions.action,
            config.conditions.critical,
            config.conditions.hard,
        ],
    )
    .map_err(|_| CaptureFailure::at("configuration", "M2_PRESSURE_BUDGET_INVALID"))?;
    derived
        .into_iter()
        .map(|profile| {
            let observation_path = paths
                .remove(&profile.filesystem_id)
                .ok_or_else(|| CaptureFailure::at("configuration", "M2_PRESSURE_DEVICE_MISSING"))?;
            Ok(RuntimePressureFilesystem {
                observation_path,
                thresholds: profile.thresholds,
                capture_critical: profile.capture_critical,
            })
        })
        .collect()
}

fn filesystem_free_bytes(path: &std::path::Path) -> std::io::Result<u64> {
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::InvalidInput))?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    if unsafe { libc::statvfs(c.as_ptr(), stat.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let stat = unsafe { stat.assume_init() };
    Ok(stat.f_bavail.saturating_mul(stat.f_frsize))
}

struct TransportReceiveLane {
    admitted_bytes: usize,
    _reservation: Vec<u8>,
}
impl TransportReceiveLane {
    fn admit(max_frame_bytes: usize) -> Result<Self, CaptureFailure> {
        if max_frame_bytes == 0 {
            return Err(CaptureFailure::at(
                "admission",
                "M2_RECEIVE_ADMISSION_INVALID",
            ));
        }
        let mut reservation = Vec::new();
        reservation
            .try_reserve_exact(max_frame_bytes)
            .map_err(|_| CaptureFailure::at("admission", "M2_RECEIVE_ADMISSION_DENIED"))?;
        Ok(Self {
            admitted_bytes: max_frame_bytes,
            _reservation: reservation,
        })
    }
    fn validate(self, observed: usize) -> Result<(), CaptureFailure> {
        if observed > self.admitted_bytes {
            Err(CaptureFailure::at("admission", "M2_RECEIVE_FRAME_LIMIT"))
        } else {
            Ok(())
        }
    }
}
fn bind_production_control_contracts(
    contracts: &mut BTreeMap<u32, RelationContract>,
) -> Result<(), CaptureFailure> {
    type ControlColumns = &'static [(&'static str, u32, bool)];
    let mut seen = [false; 2];
    for contract in contracts.values_mut() {
        if contract.relation.namespace != "boring_cdc_control" {
            continue;
        }
        let (index, columns, mutable_columns): (usize, ControlColumns, Vec<usize>) =
            match contract.relation.name.as_str() {
                "heartbeat" => (
                    0,
                    &[
                        ("id", 21, true),
                        ("nonce", 20, false),
                        ("updated_at", 1184, false),
                    ],
                    vec![1, 2],
                ),
                "capture_fences" => (
                    1,
                    &[
                        ("id", 21, true),
                        ("capture_epoch", 20, false),
                        ("generation", 20, false),
                        ("table_set_fingerprint", 17, false),
                        ("unique_nonce", 17, false),
                    ],
                    vec![1, 2, 3, 4],
                ),
                _ => {
                    return Err(CaptureFailure::at(
                        "control_relation",
                        "M2_CONTROL_RELATION_SCHEMA_MISMATCH",
                    ));
                }
            };
        if seen[index]
            || contract.relation.replica_identity != b'd'
            || contract.key_columns != [0]
            || contract.relation.columns.len() != columns.len()
            || !contract
                .relation
                .columns
                .iter()
                .zip(columns)
                .all(|(actual, expected)| {
                    actual.name == expected.0
                        && actual.type_oid == expected.1
                        && actual.key == expected.2
                        && actual.type_modifier == -1
                })
        {
            return Err(CaptureFailure::at(
                "control_relation",
                "M2_CONTROL_RELATION_SCHEMA_MISMATCH",
            ));
        }
        seen[index] = true;
        contract.control = Some(ControlContract {
            immutable_key: vec![b"1".to_vec()],
            mutable_columns,
        });
    }
    if !seen.into_iter().all(|present| present) {
        return Err(CaptureFailure::at(
            "control_relation",
            "M2_CONTROL_RELATION_SCHEMA_MISMATCH",
        ));
    }
    Ok(())
}

fn enforce_capture_ownership<J: DurableJournal, S: SpoolFactory, G: FeedbackGate>(
    runtime: &mut CaptureRuntime<J, S, G>,
    probe: &mut impl FnMut(&mut CaptureRuntime<J, S, G>) -> Result<bool, JournalError>,
) -> Result<(), CaptureFailure> {
    match probe(runtime) {
        Ok(true) => Ok(()),
        Ok(false) => {
            runtime.ownership_lost();
            runtime
                .persist_if_enabled(
                    crate::failure_policy::FailureClass::OwnershipLost,
                    crate::failure_policy::StableErrorCode::TransportUnavailable,
                )
                .map_err(|_| CaptureFailure::at("failure_policy", "M2_FAILURE_PERSIST_FAILED"))?;
            Err(CaptureFailure::at("ownership", "M2_OWNERSHIP_LOST"))
        }
        Err(_) => {
            // A locked journal cannot renew the lease. Fence feedback and let the
            // persisted transient retry own the failure once the lock clears.
            runtime
                .persist_if_enabled(
                    crate::failure_policy::FailureClass::TransientIo,
                    crate::failure_policy::StableErrorCode::TransportUnavailable,
                )
                .map_err(|_| CaptureFailure::at("failure_policy", "M2_FAILURE_PERSIST_FAILED"))?;
            Err(CaptureFailure::at("ownership", "M2_CAPTURE_FAILED"))
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "capture loop lifecycle callbacks are independently owned"
)]
async fn capture_copyboth_until_with_probe<J: DurableJournal, S: SpoolFactory, G: FeedbackGate>(
    config: &CaptureConfig,
    cancellation: &CancellationToken,
    runtime: &mut CaptureRuntime<J, S, G>,
    stop_after_commits: u64,
    control_cadence: std::time::Duration,
    ownership_probe: impl FnMut(&mut CaptureRuntime<J, S, G>) -> Result<bool, JournalError>,
    on_ready: impl FnOnce() -> Result<(), CaptureFailure>,
    destination_tick: impl FnMut(&mut CaptureRuntime<J, S, G>) -> Result<(), CaptureFailure>,
) -> Result<(), CaptureFailure> {
    if runtime.state() == RuntimeState::ExpectedClose {
        return Err(CaptureFailure::at(
            "runtime",
            "M2_SUPERVISED_RESTART_REQUIRED",
        ));
    }
    let (mut connection, contracts) = setup_runtime(config)?;
    capture_copyboth_on_connection_until_with_probe(
        &mut connection,
        contracts,
        cancellation,
        runtime,
        CaptureLoopBounds {
            stop_after_commits,
            control_cadence,
        },
        ownership_probe,
        on_ready,
        destination_tick,
    )
    .await
}

/// Consume a bootstrap-owned CopyBoth generation after an active-slot catalog preflight.
/// The caller retains the connection and owns its source lock for this entire future.
pub(crate) async fn capture_existing_copyboth_until<
    J: DurableJournal,
    S: SpoolFactory,
    G: FeedbackGate,
>(
    config: &CaptureConfig,
    connection: &mut PgReplicationConnection,
    expected_backend_pid: i32,
    cancellation: &CancellationToken,
    runtime: &mut CaptureRuntime<J, S, G>,
    stop_after_commits: u64,
    ownership_probe: impl FnMut(&mut CaptureRuntime<J, S, G>) -> Result<bool, JournalError>,
) -> Result<(), CaptureFailure> {
    if runtime.state() == RuntimeState::ExpectedClose {
        return Err(CaptureFailure::at(
            "runtime",
            "M2_SUPERVISED_RESTART_REQUIRED",
        ));
    }
    let contracts =
        crate::article1_capture::preflight_active_capture(config, expected_backend_pid)?;
    capture_copyboth_on_connection_until_with_probe(
        connection,
        contracts,
        cancellation,
        runtime,
        CaptureLoopBounds {
            stop_after_commits,
            control_cadence: std::time::Duration::from_millis(250),
        },
        ownership_probe,
        || Ok(()),
        |_| Ok(()),
    )
    .await
}

struct CaptureLoopBounds {
    stop_after_commits: u64,
    control_cadence: std::time::Duration,
}

#[expect(
    clippy::too_many_arguments,
    reason = "capture loop lifecycle callbacks are independently owned"
)]
async fn capture_copyboth_on_connection_until_with_probe<
    J: DurableJournal,
    S: SpoolFactory,
    G: FeedbackGate,
>(
    connection: &mut PgReplicationConnection,
    mut contracts: BTreeMap<u32, RelationContract>,
    cancellation: &CancellationToken,
    runtime: &mut CaptureRuntime<J, S, G>,
    bounds: CaptureLoopBounds,
    mut ownership_probe: impl FnMut(&mut CaptureRuntime<J, S, G>) -> Result<bool, JournalError>,
    on_ready: impl FnOnce() -> Result<(), CaptureFailure>,
    mut destination_tick: impl FnMut(&mut CaptureRuntime<J, S, G>) -> Result<(), CaptureFailure>,
) -> Result<(), CaptureFailure> {
    if runtime.state() == RuntimeState::ExpectedClose {
        return Err(CaptureFailure::at(
            "runtime",
            "M2_SUPERVISED_RESTART_REQUIRED",
        ));
    }
    connection
        .set_copy_data_limit(WireLimits::default().max_copy_data_bytes)
        .map_err(|_| CaptureFailure::at("admission", "M2_RECEIVE_ADMISSION_INVALID"))?;
    bind_production_control_contracts(&mut contracts)?;
    runtime.contracts = contracts;
    let mut on_ready = Some(on_ready);
    loop {
        if runtime.state() == RuntimeState::ExpectedClose {
            return Err(CaptureFailure::at(
                "runtime",
                "M2_SUPERVISED_RESTART_REQUIRED",
            ));
        }
        runtime
            .service_pressure()
            .map_err(|_| CaptureFailure::at("pressure", "M2_PRESSURE_SERVICE_FAILED"))?;
        enforce_capture_ownership(runtime, &mut ownership_probe)?;
        if cancellation.is_cancelled() {
            runtime.graceful_shutdown().map_err(|_| {
                CaptureFailure::at("runtime", "M2_SHUTDOWN_RECONCILIATION_REQUIRED")
            })?;
            return Ok(());
        }
        destination_tick(runtime)?;
        // Reserve the application frame budget; the native transport rejects an oversized
        // CopyData header before reading its full payload. The read future is cancelled and
        // awaited at every control tick so a quiet source cannot starve ownership.
        let admission = TransportReceiveLane::admit(WireLimits::default().max_copy_data_bytes)?;
        if let Some(start) = on_ready.take() {
            start()?;
        }
        let read_cancellation = cancellation.child_token();
        let mut read = Box::pin(connection.get_copy_data_async(&read_cancellation));
        let control_tick = tokio::time::sleep(bounds.control_cadence);
        tokio::pin!(control_tick);
        let received = tokio::select! {
            result = &mut read => Some(result),
            _ = &mut control_tick => {
                read_cancellation.cancel();
                let result = read.as_mut().await;
                if cancellation.is_cancelled() { Some(result) } else {
                    enforce_capture_ownership(runtime, &mut ownership_probe)?;
                    match result {
                        Ok(frame) => Some(Ok(frame)),
                        Err(pg_walstream::ReplicationError::Cancelled(_)) => None,
                        Err(error) => Some(Err(error)),
                    }
                }
            }
        };
        let Some(received) = received else { continue };
        drop(read); // completed or cooperatively cancelled and awaited above
        let frame = match received {
            Ok(frame) => frame,
            Err(pg_walstream::ReplicationError::CopyDataLimit { observed, .. }) => {
                runtime.wire_limit_safe_stop(observed).map_err(|_| {
                    CaptureFailure::at("failure_policy", "M2_FAILURE_PERSIST_FAILED")
                })?;
                eprintln!(
                    "M2_CAPTURE_RESOURCE_LIMIT kind=wire_frame recovery=changed_limit_required"
                );
                return Err(CaptureFailure::at("admission", "M2_RECEIVE_FRAME_LIMIT"));
            }
            Err(_) if cancellation.is_cancelled() => {
                runtime.graceful_shutdown().map_err(|_| {
                    CaptureFailure::at("runtime", "M2_SHUTDOWN_RECONCILIATION_REQUIRED")
                })?;
                return Ok(());
            }
            Err(_) => {
                // The durable deterministic failure already owns this stopped capture
                // boundary. A later unmatched EOF still exits, but must not arm a second
                // capture failure that makes successor startup ambiguous.
                let preserve_safe_stop_failure = runtime.state()
                    == RuntimeState::CaptureSafeStopped
                    && runtime.active_failure.is_some();
                runtime.unexpected_eof();
                if !preserve_safe_stop_failure {
                    runtime
                        .persist_if_enabled(
                            crate::failure_policy::FailureClass::TransientSource,
                            crate::failure_policy::StableErrorCode::TransportUnavailable,
                        )
                        .map_err(|_| {
                            CaptureFailure::at("failure_policy", "M2_FAILURE_PERSIST_FAILED")
                        })?;
                }
                return Err(CaptureFailure::at("runtime", "M2_COPYBOTH_UNEXPECTED_LOSS"));
            }
        };
        admission.validate(frame.len())?;
        if let Err(error) = runtime.receive(&frame) {
            eprintln!("M2_CAPTURE_RUNTIME_ERROR detail={error}");
            let (class, code, supervisor_retry) = classify_runtime_failure(&error);
            let schema_change_detail = match &error {
                RuntimeError::SchemaChange(detail) => Some(*detail),
                _ => None,
            };
            let spool_limit_kind = match &error {
                RuntimeError::SpoolLimit { kind, .. } => Some(*kind),
                _ => None,
            };
            runtime
                .persist_if_enabled(class, code)
                .map_err(|_| CaptureFailure::at("failure_policy", "M2_FAILURE_PERSIST_FAILED"))?;
            if let Some(detail) = schema_change_detail {
                eprintln!(
                    "M2_RELATION_SCHEMA_CHANGE_UNSUPPORTED detail={detail} recovery=confirmed_reseed"
                );
            }
            if let Some(kind) = spool_limit_kind {
                eprintln!("M2_CAPTURE_RESOURCE_LIMIT kind={kind} recovery=changed_limit_required");
            }
            if supervisor_retry {
                return Err(CaptureFailure::at("runtime", "M2_CAPTURE_FAILED"));
            }
            // Deterministic failures stay connected but fenced: subsequent frames are drained,
            // requested keepalives reply only at the durable boundary, and an explicit re-arm API
            // may restore decoding after external recovery proof.
            continue;
        }
        for packet in runtime.take_feedback() {
            enforce_capture_ownership(runtime, &mut ownership_probe)?;
            crate::m2_fault_status::fault_hook(crate::m2_fault_status::FaultHook::BeforeFeedback);
            if connection
                .send_standby_status_update(
                    packet.write_lsn,
                    packet.flush_lsn,
                    packet.apply_lsn,
                    packet.reply_requested,
                )
                .await
                .is_err()
            {
                runtime.unexpected_eof();
                runtime
                    .persist_if_enabled(
                        crate::failure_policy::FailureClass::TransientSource,
                        crate::failure_policy::StableErrorCode::TransportUnavailable,
                    )
                    .map_err(|_| {
                        CaptureFailure::at("failure_policy", "M2_FAILURE_PERSIST_FAILED")
                    })?;
                return Err(CaptureFailure::at("runtime", "M2_FEEDBACK_TRANSPORT_LOSS"));
            }
            crate::m2_fault_status::fault_hook(crate::m2_fault_status::FaultHook::AfterFeedback);
        }
        if runtime.committed_transactions() >= bounds.stop_after_commits {
            runtime.graceful_shutdown().map_err(|_| {
                CaptureFailure::at("runtime", "M2_SHUTDOWN_RECONCILIATION_REQUIRED")
            })?;
            return Ok(());
        }
    }
}

async fn hold_capture_safe_stop(
    cancellation: &CancellationToken,
    probe_interval: std::time::Duration,
    mut ownership_probe: impl FnMut() -> bool,
) -> Result<(), CaptureFailure> {
    loop {
        if !ownership_probe() {
            return Err(CaptureFailure::at("ownership", "M2_OWNERSHIP_LOST"));
        }
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            _ = tokio::time::sleep(probe_interval) => {}
        }
    }
}

pub struct PgSourceLock {
    connection: PgReplicationConnection,
    backend_pid: i32,
    nonce: String,
    key: i64,
}
impl crate::m2_ownership::SourceLockSession for PgSourceLock {
    fn backend_pid(&self) -> i32 {
        self.backend_pid
    }
    fn connection_nonce(&self) -> &str {
        &self.nonce
    }
    fn advisory_lock_key(&self) -> i64 {
        self.key
    }
    fn try_lock(&mut self) -> Result<bool, crate::m2_ownership::OwnershipError> {
        self.connection
            .exec(&format!("SELECT pg_try_advisory_lock({})::int", self.key))
            .ok()
            .and_then(|r| r.get_value(0, 0))
            .map(|v| v == "1")
            .ok_or(crate::m2_ownership::OwnershipError::SourceSessionLost)
    }
    fn healthy(&mut self) -> bool {
        self.connection.is_alive() && self.connection.exec("SELECT 1").is_ok()
    }
    fn unlock(&mut self) -> Result<(), crate::m2_ownership::OwnershipError> {
        self.connection
            .exec(&format!("SELECT pg_advisory_unlock({})::int", self.key))
            .map(|_| ())
            .map_err(|_| crate::m2_ownership::OwnershipError::SourceSessionLost)
    }
}

fn enforce_capture_startup_gate(
    gate: Option<(String, Option<u64>)>,
    now_ms: u64,
) -> Result<(), CaptureFailure> {
    let Some((retry_class, deadline)) = gate else {
        return Ok(());
    };
    match retry_class.as_str() {
        "rearmed" => Ok(()),
        "transient" => match deadline {
            Some(deadline) if deadline <= now_ms => Ok(()),
            Some(_) => Err(CaptureFailure::at("failure_policy", "M2_RETRY_NOT_DUE")),
            None => Err(CaptureFailure::at(
                "failure_policy",
                "M2_FAILURE_LOAD_FAILED",
            )),
        },
        _ => Err(CaptureFailure::at(
            "failure_policy",
            "M2_EXPLICIT_REARM_REQUIRED",
        )),
    }
}

fn changed_limit_rearm_candidate(
    connection: &rusqlite::Connection,
    runtime_fingerprint: &str,
    fingerprints: &CaptureRecoveryFingerprints,
) -> Result<bool, CaptureFailure> {
    use rusqlite::OptionalExtension;

    // This admits a candidate to ownership and live-WAL validation only. The writer later
    // verifies the incident fingerprint and boundary, then atomically consumes its re-arm token.
    let candidate = connection
        .query_row(
            "SELECT f.failure_class,f.retry_class,f.limit_bytes,f.limit_events,\
                    r.runtime_fingerprint,r.non_limit_fingerprint,r.limit_fingerprint \
             FROM processing_failures f \
             JOIN source_state s ON s.singleton=1 AND s.capture_epoch=f.failed_capture_epoch \
             JOIN capture_configuration_receipts r ON r.singleton=1 AND r.capture_epoch=s.capture_epoch \
             WHERE f.component='capture' AND f.armed=1",
            [],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<u64>>(2)?,
                    row.get::<_, Option<u64>>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                ))
            },
        )
        .optional()
        .map_err(|_| CaptureFailure::at("failure_policy", "M2_FAILURE_LOAD_FAILED"))?;
    Ok(candidate.is_some_and(
        |(class, retry, bytes, events, runtime, non_limit, limits)| {
            class == "configuration"
                && retry == "deterministic"
                && (bytes.is_some() || events.is_some())
                && runtime != runtime_fingerprint
                && non_limit == fingerprints.non_limit
                && limits != fingerprints.limits
        },
    ))
}

fn enforce_capture_startup_gate_for_config(
    connection: &rusqlite::Connection,
    config: &crate::m1_config::LoadedConfig,
    now_ms: u64,
) -> Result<(), CaptureFailure> {
    let gate = crate::m2_journal::capture_startup_gate(connection)
        .map_err(|_| CaptureFailure::at("failure_policy", "M2_FAILURE_LOAD_FAILED"))?;
    match enforce_capture_startup_gate(gate, now_ms) {
        Err(error) if error.code == "M2_EXPLICIT_REARM_REQUIRED" => {
            let fingerprints = capture_recovery_fingerprints(config.public())?;
            if changed_limit_rearm_candidate(
                connection,
                &config.fingerprints().runtime,
                &fingerprints,
            )? {
                Ok(())
            } else {
                Err(error)
            }
        }
        result => result,
    }
}

pub fn acquire_production_ownership(
    config: &crate::m1_config::LoadedConfig,
    run_id: &str,
) -> Result<crate::m2_ownership::OwnershipGuard<PgSourceLock>, CaptureFailure> {
    // Read the persisted schedule before any source connection or lock attempt. A supervisor
    // restart therefore cannot shorten a transient delay or bypass deterministic safe-stop.
    let journal_path = std::path::Path::new(&config.public().storage.sqlite_path);
    if journal_path.exists() {
        let connection = rusqlite::Connection::open_with_flags(
            journal_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .map_err(|_| CaptureFailure::at("failure_policy", "M2_FAILURE_LOAD_FAILED"))?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| CaptureFailure::at("clock", "M2_CLOCK_INVALID"))?
            .as_millis() as u64;
        enforce_capture_startup_gate_for_config(&connection, config, now)?;
    }
    use crate::m2_ownership::{OwnerKind, OwnershipGuard};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    let dsn = config
        .runtime_dsn()
        .ok_or_else(|| CaptureFailure::at("ownership", "M2_RUNTIME_DSN_UNAVAILABLE"))?;
    let mut connection = PgReplicationConnection::connect(dsn)
        .map_err(|_| CaptureFailure::at("ownership", "M2_SOURCE_LOCK_CONNECTION_FAILED"))?;
    let live = observe_live_source(
        dsn,
        &config.public().source.publication,
        &config.public().source.slot,
    )?;
    let system_identifier: u64 = live
        .source_system_id
        .parse()
        .map_err(|_| CaptureFailure::at("ownership", "M2_SOURCE_LOCK_IDENTITY_FAILED"))?;
    let timeline: u32 = live
        .timeline_id
        .parse()
        .map_err(|_| CaptureFailure::at("ownership", "M2_SOURCE_LOCK_IDENTITY_FAILED"))?;
    let database_identity: u32 = live
        .database_id
        .parse()
        .map_err(|_| CaptureFailure::at("ownership", "M2_SOURCE_LOCK_IDENTITY_FAILED"))?;
    let backend_pid = connection
        .exec("SELECT pg_backend_pid()::text")
        .ok()
        .and_then(|r| r.get_value(0, 0))
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| CaptureFailure::at("ownership", "M2_SOURCE_LOCK_PID_FAILED"))?;
    let expected_publication = crate::m1_control_fixtures::PublicationSpec::new(
        &config.public().source.publication,
        crate::m2_init_recovery::ADMIN_ROLE,
        config
            .public()
            .tables
            .iter()
            .map(|table| table.source_relation.clone()),
    );
    let key = crate::m2_init_recovery::source_advisory_key(
        system_identifier,
        timeline,
        database_identity,
        &config.public().source.slot,
        &expected_publication,
    )
    .map_err(|_| CaptureFailure::at("ownership", "M2_SOURCE_LOCK_IDENTITY_FAILED"))?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| CaptureFailure::at("ownership", "M2_CLOCK_INVALID"))?
        .as_nanos();
    let nonce = format!(
        "{:x}",
        Sha256::digest(format!("{run_id}:{backend_pid}:{now}").as_bytes())
    );
    let source = PgSourceLock {
        connection,
        backend_pid,
        nonce,
        key,
    };
    let mut guard = OwnershipGuard::acquire(
        std::path::Path::new(&config.public().storage.sqlite_path),
        run_id.into(),
        OwnerKind::Runtime,
        Duration::from_millis(config.public().source.ownership_deadline_ms.0),
        source,
    )
    .map_err(|_| CaptureFailure::at("ownership", "M2_OWNERSHIP_UNAVAILABLE"))?;
    guard
        .reconcile_after_unclean_release(|| true)
        .map_err(|_| CaptureFailure::at("ownership", "M2_STARTUP_RECONCILIATION_FAILED"))?;
    Ok(guard)
}

struct ProductionControlLane {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ownership_lost: std::sync::Arc<std::sync::atomic::AtomicBool>,
    worker: Option<std::thread::JoinHandle<()>>,
}
impl ProductionControlLane {
    fn start(
        dsn: String,
        backend_pid: i32,
        cadence: std::time::Duration,
    ) -> Result<Self, CaptureFailure> {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        if cadence.is_zero() {
            return Err(CaptureFailure::at(
                "control_lane",
                "M2_CONTROL_CADENCE_INVALID",
            ));
        }
        let stop = Arc::new(AtomicBool::new(false));
        let ownership_lost = Arc::new(AtomicBool::new(false));
        let worker_stop = stop.clone();
        let worker_lost = ownership_lost.clone();
        let worker = std::thread::Builder::new().name("capture-control-lane".into()).spawn(move || {
            let mut connection = match PgReplicationConnection::connect(&dsn) {
                Ok(connection) => connection,
                Err(_) => { worker_lost.store(true, Ordering::Release); return; }
            };
            while !worker_stop.load(Ordering::Acquire) {
                let healthy = connection.exec(&format!(
                    "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND pid={backend_pid} AND granted)::int"
                )).ok().and_then(|r| r.get_value(0, 0)).is_some_and(|v| v == "1");
                if !healthy { worker_lost.store(true, Ordering::Release); return; }
                std::thread::sleep(cadence);
            }
        }).map_err(|_| CaptureFailure::at("control_lane", "M2_CONTROL_LANE_START_FAILED"))?;
        Ok(Self {
            stop,
            ownership_lost,
            worker: Some(worker),
        })
    }
    fn ownership_live(&self) -> bool {
        !self
            .ownership_lost
            .load(std::sync::atomic::Ordering::Acquire)
    }
}
impl Drop for ProductionControlLane {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub fn observe_live_source(
    dsn: &str,
    publication_name: &str,
    slot_name: &str,
) -> Result<crate::m2_reconcile::LiveSourceObservation, CaptureFailure> {
    use crate::m1_control_fixtures::PublicationSpec;
    use std::collections::BTreeSet;

    if !crate::article1_capture::valid_pg_identifier(publication_name)
        || !crate::article1_capture::valid_pg_slot_name(slot_name)
    {
        return Err(CaptureFailure::at(
            "configuration",
            "M2_PROTOCOL_CONFIG_INVALID",
        ));
    }
    let has_replication_parameter = dsn.split_once('?').is_some_and(|(_, query)| {
        query.split('&').any(|item| {
            item.split_once('=')
                .is_some_and(|(key, _)| key == "replication")
        })
    });
    let observation_dsn = if has_replication_parameter {
        dsn.to_owned()
    } else if dsn.contains('?') {
        format!("{dsn}&replication=database")
    } else {
        format!("{dsn}?replication=database")
    };
    let mut connection = PgReplicationConnection::connect(&observation_dsn).map_err(|_| {
        CaptureFailure::at("reconciliation", "M2_SOURCE_OBSERVATION_CONNECT_FAILED")
    })?;
    let identity = connection
        .exec("IDENTIFY_SYSTEM")
        .map_err(|_| CaptureFailure::at("reconciliation", "M2_SOURCE_IDENTITY_QUERY_FAILED"))?;
    let value = |column| {
        identity
            .get_value(0, column)
            .ok_or_else(|| CaptureFailure::at("reconciliation", "M2_SOURCE_IDENTITY_QUERY_FAILED"))
    };
    let source_system_id = value(0)?;
    let timeline_id = value(1)?;
    // The database OID, unlike a database name or IDENTIFY_SYSTEM's xlog position, is the
    // immutable database identity bound by the source contract. pg_database is readable by the
    // runtime role without granting administrative mutation privileges.
    let database = connection
        .exec("SELECT oid::text FROM pg_database WHERE datname=current_database()")
        .map_err(|_| CaptureFailure::at("reconciliation", "M2_DATABASE_IDENTITY_QUERY_FAILED"))?;
    let database_id = database
        .get_value(0, 0)
        .ok_or_else(|| CaptureFailure::at("reconciliation", "M2_DATABASE_IDENTITY_QUERY_FAILED"))?;

    // Fingerprint the observed catalog definition, not the configured expectation. The two
    // catalog reads use stable order and the same typed canonical representation as init.
    let publication = connection.exec(&format!(
        "SELECT p.pubname,pg_get_userbyid(p.pubowner),concat_ws(',',CASE WHEN p.pubdelete THEN 'delete' END,CASE WHEN p.pubinsert THEN 'insert' END,CASE WHEN p.pubtruncate THEN 'truncate' END,CASE WHEN p.pubupdate THEN 'update' END) FROM pg_publication p WHERE p.pubname='{publication_name}'"
    )).map_err(|_| CaptureFailure::at("reconciliation", "M2_PUBLICATION_OBSERVATION_FAILED"))?;
    let publication_value = |column| {
        publication.get_value(0, column).ok_or_else(|| {
            CaptureFailure::at("reconciliation", "M2_PUBLICATION_OBSERVATION_FAILED")
        })
    };
    let publication_name = publication_value(0)?;
    let owner_role = publication_value(1)?;
    let operations = publication_value(2)?;
    let relations = connection.exec(&format!(
        "SELECT coalesce(string_agg(schemaname||'.'||tablename,chr(31) ORDER BY schemaname,tablename),'') FROM pg_publication_tables WHERE pubname='{publication_name}'"
    )).map_err(|_| CaptureFailure::at("reconciliation", "M2_PUBLICATION_OBSERVATION_FAILED"))?
        .get_value(0, 0)
        .ok_or_else(|| CaptureFailure::at("reconciliation", "M2_PUBLICATION_OBSERVATION_FAILED"))?;
    let observed_publication = PublicationSpec {
        name: publication_name,
        owner_role,
        relations: relations
            .split('\u{1f}')
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .collect::<BTreeSet<_>>(),
        operations: operations
            .split(',')
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .collect::<BTreeSet<_>>(),
    };

    let slot = connection.exec(&format!("SELECT plugin,coalesce(confirmed_flush_lsn::text,''),coalesce(restart_lsn::text,''),coalesce(wal_status,''),coalesce(invalidation_reason,'') FROM pg_replication_slots WHERE slot_name='{slot_name}'"))
        .map_err(|_| CaptureFailure::at("reconciliation", "M2_SLOT_OBSERVATION_FAILED"))?;
    let plugin = slot.get_value(0, 0);
    let position = |column| {
        slot.get_value(0, column)
            .filter(|v| !v.is_empty())
            .and_then(|v| parse_lsn(&v).ok())
            .map(|v| format!("{v:016X}"))
    };
    let wal_status = slot.get_value(0, 3).filter(|value| !value.is_empty());
    let invalidation_reason = slot.get_value(0, 4).filter(|value| !value.is_empty());
    let restart_lsn = position(2);
    let slot_exists = plugin.is_some();
    let slot_valid =
        slot_exists && plugin.as_deref() == Some("pgoutput") && invalidation_reason.is_none();
    let resume_wal_available = slot_valid
        && restart_lsn.is_some()
        && wal_status
            .as_deref()
            .is_some_and(|value| matches!(value, "reserved" | "extended"));
    Ok(crate::m2_reconcile::LiveSourceObservation {
        source_system_id,
        timeline_id,
        database_id,
        slot_name: slot_name.into(),
        plugin: plugin.clone().unwrap_or_default(),
        publication_fingerprint: observed_publication.fingerprint(),
        protocol_fingerprint: "pgoutput-v1".into(),
        slot_exists,
        slot_valid,
        invalidation_reason,
        wal_status,
        resume_wal_available,
        confirmed_flush_lsn: position(1),
        restart_lsn,
    })
}

struct ProductionArchiveInspection;
impl crate::m2_reconcile::ArchiveReconciler for ProductionArchiveInspection {
    fn inspect(&mut self) -> crate::m2_reconcile::ArchiveReconciliation {
        crate::m2_reconcile::ArchiveReconciliation::Compatible
    }
}

pub(crate) struct CaptureRecoveryFingerprints {
    pub(crate) non_limit: String,
    pub(crate) limits: String,
}

pub(crate) fn capture_recovery_fingerprints(
    public: &crate::m1_config::PublicConfig,
) -> Result<CaptureRecoveryFingerprints, CaptureFailure> {
    let mut stable = serde_json::to_value(public)
        .map_err(|_| CaptureFailure::at("configuration", "M2_RECOVERY_CONFIG_INVALID"))?;
    let root = stable
        .as_object_mut()
        .ok_or_else(|| CaptureFailure::at("configuration", "M2_RECOVERY_CONFIG_INVALID"))?;
    let limits = root
        .remove("limits")
        .ok_or_else(|| CaptureFailure::at("configuration", "M2_RECOVERY_CONFIG_INVALID"))?;
    let budgets = root
        .get_mut("budgets")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| CaptureFailure::at("configuration", "M2_RECOVERY_CONFIG_INVALID"))?;
    let mut admission_budgets = Vec::with_capacity(budgets.len());
    for budget in budgets {
        let budget = budget
            .as_object_mut()
            .ok_or_else(|| CaptureFailure::at("configuration", "M2_RECOVERY_CONFIG_INVALID"))?;
        let name = budget
            .get("name")
            .cloned()
            .ok_or_else(|| CaptureFailure::at("configuration", "M2_RECOVERY_CONFIG_INVALID"))?;
        let mut admission = serde_json::Map::new();
        admission.insert("name".into(), name);
        for field in ["total_bytes", "reserved_free_bytes", "capture_spool_bytes"] {
            admission.insert(
                field.into(),
                budget.remove(field).ok_or_else(|| {
                    CaptureFailure::at("configuration", "M2_RECOVERY_CONFIG_INVALID")
                })?,
            );
        }
        admission_budgets.push(serde_json::Value::Object(admission));
    }
    let limits = serde_json::json!({"limits":limits,"admission_budgets":admission_budgets});
    let bytes = serde_json::to_vec(&stable)
        .map_err(|_| CaptureFailure::at("configuration", "M2_RECOVERY_CONFIG_INVALID"))?;
    let non_limit = format!("{:x}", Sha256::digest(bytes));
    let bytes = serde_json::to_vec(&limits)
        .map_err(|_| CaptureFailure::at("configuration", "M2_RECOVERY_CONFIG_INVALID"))?;
    let limits = format!("{:x}", Sha256::digest(bytes));
    Ok(CaptureRecoveryFingerprints { non_limit, limits })
}

struct CaptureConfigurationReceipt {
    capture_epoch: String,
    runtime_fingerprint: String,
    non_limit_fingerprint: String,
    limit_fingerprint: String,
    revision: i64,
}

fn load_capture_configuration_receipt(
    writer: &mut crate::m2_schema::WriterConnection,
    capture_epoch: &str,
    runtime_fingerprint: &str,
    fingerprints: &CaptureRecoveryFingerprints,
) -> Result<CaptureConfigurationReceipt, CaptureFailure> {
    use rusqlite::OptionalExtension;
    let read = |connection: &rusqlite::Connection| {
        connection
            .query_row(
                "SELECT capture_epoch,runtime_fingerprint,non_limit_fingerprint,limit_fingerprint,revision FROM capture_configuration_receipts WHERE singleton=1",
                [],
                |row| {
                    Ok(CaptureConfigurationReceipt {
                        capture_epoch: row.get(0)?,
                        runtime_fingerprint: row.get(1)?,
                        non_limit_fingerprint: row.get(2)?,
                        limit_fingerprint: row.get(3)?,
                        revision: row.get(4)?,
                    })
                },
            )
            .optional()
    };
    let receipt = read(writer.connection())
        .map_err(|_| CaptureFailure::at("journal", "M2_RECOVERY_RECEIPT_INVALID"))?;
    let receipt = match receipt {
        Some(receipt) => receipt,
        None if capture_epoch == runtime_fingerprint => {
            writer
                .connection()
                .execute(
                    "INSERT INTO capture_configuration_receipts(singleton,capture_epoch,runtime_fingerprint,non_limit_fingerprint,limit_fingerprint) VALUES(1,?1,?2,?3,?4)",
                    rusqlite::params![capture_epoch,runtime_fingerprint,fingerprints.non_limit,fingerprints.limits],
                )
                .map_err(|_| CaptureFailure::at("journal", "M2_RECOVERY_RECEIPT_CREATE_FAILED"))?;
            read(writer.connection())
                .map_err(|_| CaptureFailure::at("journal", "M2_RECOVERY_RECEIPT_INVALID"))?
                .ok_or_else(|| CaptureFailure::at("journal", "M2_RECOVERY_RECEIPT_INVALID"))?
        }
        None => return Err(CaptureFailure::at("journal", "M2_RECOVERY_RECEIPT_MISSING")),
    };
    if receipt.capture_epoch != capture_epoch {
        return Err(CaptureFailure::at("journal", "M2_RECOVERY_EPOCH_MISMATCH"));
    }
    Ok(receipt)
}

fn rearm_changed_capture_limit(
    journal_path: &std::path::Path,
    run_id: &str,
    now_ms: i64,
    receipt: &CaptureConfigurationReceipt,
    replacement_runtime_fingerprint: &str,
    replacement_limit_fingerprint: &str,
    live: &crate::m2_reconcile::LiveSourceObservation,
) -> Result<(), CaptureFailure> {
    use crate::failure_policy::{
        Component, FailedBoundary, FailureClass, FingerprintInput, PolicyAction, PolicyEvent,
        PreparedFailureOperation, RearmAuthorizationToken, RearmRequest,
        RelevantConfigurationChange, SafeContextKey, SafeContextValue, StableErrorCode,
    };
    use crate::m1_transition_kernel::{Randomness, TransitionContext, VirtualClock};
    use crate::m2_schema::open_writer;
    use rusqlite::OptionalExtension;

    let mut writer = open_writer(journal_path, run_id, 1, now_ms)
        .map_err(|_| CaptureFailure::at("journal", "M2_LIMIT_REARM_STORE_UNAVAILABLE"))?;
    let (durable, floor): (Option<String>, Option<String>) = writer
        .connection()
        .query_row(
            "SELECT durable_transaction_end_lsn,slot_creation_floor_lsn FROM source_state WHERE singleton=1 AND capture_epoch=?1",
            [&receipt.capture_epoch],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|_| CaptureFailure::at("journal", "M2_LIMIT_REARM_STATE_UNAVAILABLE"))?;
    let boundary_lsn = durable.as_deref().or(floor.as_deref()).ok_or_else(|| {
        CaptureFailure::at("reconciliation", "M2_LIMIT_REARM_BOUNDARY_UNAVAILABLE")
    })?;
    let boundary_value = parse_lsn(boundary_lsn)
        .map_err(|_| CaptureFailure::at("journal", "M2_LIMIT_REARM_BOUNDARY_INVALID"))?;
    let retained_restart = live
        .restart_lsn
        .as_deref()
        .ok_or_else(|| CaptureFailure::at("reconciliation", "M2_LIMIT_REARM_WAL_UNAVAILABLE"))?;
    let retained_restart = parse_lsn(retained_restart)
        .map_err(|_| CaptureFailure::at("reconciliation", "M2_LIMIT_REARM_WAL_UNAVAILABLE"))?;
    let confirmed = live
        .confirmed_flush_lsn
        .as_deref()
        .ok_or_else(|| CaptureFailure::at("reconciliation", "M2_LIMIT_REARM_WAL_UNAVAILABLE"))?;
    let confirmed = parse_lsn(confirmed)
        .map_err(|_| CaptureFailure::at("reconciliation", "M2_LIMIT_REARM_WAL_UNAVAILABLE"))?;
    if !live.slot_exists
        || !live.slot_valid
        || !live.resume_wal_available
        || retained_restart > boundary_value
        || confirmed > boundary_value
    {
        return Err(CaptureFailure::at(
            "reconciliation",
            "M2_LIMIT_REARM_WAL_UNAVAILABLE",
        ));
    }
    let failure_id: String = writer
        .connection()
        .query_row(
            "SELECT failure_id FROM processing_failures WHERE component='capture' AND failure_class='configuration' AND retry_class='deterministic' AND armed=1",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(|_| CaptureFailure::at("failure_policy", "M2_LIMIT_REARM_FAILURE_INVALID"))?
        .ok_or_else(|| {
            CaptureFailure::at("failure_policy", "M2_LIMIT_REARM_FAILURE_MISSING")
        })?;
    let boundary = FailedBoundary::Capture {
        capture_epoch: receipt.capture_epoch.clone(),
        end_lsn: format!(
            "{durable:016X}",
            durable = durable.map_or(0, |_| boundary_value)
        ),
    };
    let record =
        crate::failure_policy::load_failure(writer.connection(), &failure_id, boundary.clone())
            .map_err(|_| CaptureFailure::at("failure_policy", "M2_LIMIT_REARM_FAILURE_INVALID"))?
            .ok_or_else(|| {
                CaptureFailure::at("failure_policy", "M2_LIMIT_REARM_FAILURE_MISSING")
            })?;
    let input = |limit_fingerprint: &str| FingerprintInput {
        component: Component::Capture,
        class: FailureClass::Configuration,
        code: StableErrorCode::ResourceLimit,
        boundary: record.boundary.clone(),
        relevant_configuration_fingerprint: limit_fingerprint.into(),
        context: BTreeMap::from([(SafeContextKey::Operation, SafeContextValue::Capture)]),
    };
    struct Zero;
    impl Randomness for Zero {
        fn next_u64(&mut self) -> u64 {
            0
        }
    }
    let clock = VirtualClock::new((now_ms as u64).max(record.last_failed_at_ms.saturating_add(1)));
    let mut randomness = Zero;
    let mut context = TransitionContext {
        clock: &clock,
        randomness: &mut randomness,
    };
    let action = crate::failure_policy::transition(
        Some(&record),
        PolicyEvent::Rearm(RearmRequest {
            expected_failure_id: record.failure_id.clone(),
            expected_fingerprint: record.fingerprint.clone(),
            authorization_token: RearmAuthorizationToken {
                token_id: format!(
                    "capture-limit:{}:{}:{}",
                    receipt.revision, receipt.limit_fingerprint, replacement_limit_fingerprint
                ),
                expected_last_rearm_token_digest: record.last_rearm_token_digest.clone(),
            },
            relevant_configuration_change: Some(RelevantConfigurationChange {
                previous: input(&receipt.limit_fingerprint),
                replacement: input(replacement_limit_fingerprint),
            }),
            retained_wal_proven: true,
            integrity_recovery_proven: false,
            continuity_recovery_proven: false,
            explicit_operator_authorization: false,
        }),
        &mut context,
    );
    if !matches!(action, PolicyAction::Rearmed { .. }) {
        return Err(CaptureFailure::at(
            "failure_policy",
            "M2_LIMIT_REARM_REJECTED",
        ));
    }
    let operation = PreparedFailureOperation::from_policy_action(action, None)
        .ok_or_else(|| CaptureFailure::at("failure_policy", "M2_LIMIT_REARM_REJECTED"))?;
    let tx = writer
        .connection_mut()
        .transaction()
        .map_err(|_| CaptureFailure::at("journal", "M2_LIMIT_REARM_WRITE_FAILED"))?;
    operation
        .execute(&tx)
        .map_err(|_| CaptureFailure::at("journal", "M2_LIMIT_REARM_WRITE_FAILED"))?;
    let changed = tx
        .execute(
            "UPDATE capture_configuration_receipts SET runtime_fingerprint=?1,limit_fingerprint=?2,revision=revision+1 WHERE singleton=1 AND capture_epoch=?3 AND runtime_fingerprint=?4 AND limit_fingerprint=?5 AND revision=?6",
            rusqlite::params![replacement_runtime_fingerprint,replacement_limit_fingerprint,receipt.capture_epoch,receipt.runtime_fingerprint,receipt.limit_fingerprint,receipt.revision],
        )
        .map_err(|_| CaptureFailure::at("journal", "M2_LIMIT_REARM_WRITE_FAILED"))?;
    if changed != 1 {
        return Err(CaptureFailure::at(
            "journal",
            "M2_LIMIT_REARM_STALE_RECEIPT",
        ));
    }
    tx.commit()
        .map_err(|_| CaptureFailure::at("journal", "M2_LIMIT_REARM_WRITE_FAILED"))?;
    Ok(())
}

fn spawn_destination_worker<T: 'static>(
    name: &'static str,
    mut writer: DestinationWriterClient,
    ready: Arc<AtomicBool>,
    stopped: Arc<AtomicBool>,
    start: impl FnOnce(&mut DestinationWriterClient) -> Result<Option<T>, &'static str> + Send + 'static,
    tick: impl Fn(&mut T, &mut DestinationWriterClient) -> Result<(), &'static str> + Send + 'static,
) -> Result<(), CaptureFailure> {
    let cadence = std::time::Duration::from_millis(50);
    std::thread::Builder::new()
        .name(name.into())
        .spawn(move || {
            while !ready.load(Ordering::Acquire) {
                if stopped.load(Ordering::Acquire) {
                    return;
                }
                std::thread::sleep(cadence);
            }
            if stopped.load(Ordering::Acquire) {
                return;
            }
            let mut pump = match start(&mut writer) {
                Ok(Some(pump)) => pump,
                Ok(None) => return,
                Err(code) => {
                    if !stopped.load(Ordering::Acquire) {
                        eprintln!("M5_DESTINATION_START_FAILED code={code} worker={name}");
                    }
                    return;
                }
            };
            while !stopped.load(Ordering::Acquire) {
                if let Err(code) = tick(&mut pump, &mut writer) {
                    if !stopped.load(Ordering::Acquire) {
                        eprintln!("M5_DESTINATION_WORKER_STOPPED code={code} worker={name}");
                    }
                    return;
                }
                std::thread::sleep(cadence);
            }
        })
        .map(|_| ())
        .map_err(|_| CaptureFailure::at("destination", "M5_DESTINATION_THREAD_UNAVAILABLE"))
}

/// Builds the bounded durable runtime from the canonical loaded configuration. The caller owns
/// process supervision and the source advisory-lock guard for the full future lifetime.
pub async fn run_loaded_config(
    config: &crate::m1_config::LoadedConfig,
    cancellation: &CancellationToken,
    ownership: &mut crate::m2_ownership::OwnershipGuard<PgSourceLock>,
    destination_writer: DestinationWriterClient,
    mut destination_inbox: DestinationWriterInbox,
    bootstrap: bool,
) -> Result<(), CaptureFailure> {
    use crate::m2_journal::{CommitLimits, SourceIdentity};
    use crate::m2_schema::open_writer;
    use crate::m2_spool::{
        DiskAdmission, FilesystemAdmissionController, FilesystemLimit, MemoryBudget, MemoryLimits,
        PosixAllocation, SpoolLimits, StatvfsSpace,
    };
    use rusqlite::OptionalExtension;
    use std::os::unix::fs::MetadataExt;
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    let public = config.public();
    let dsn = config
        .runtime_dsn()
        .ok_or_else(|| CaptureFailure::at("configuration", "M2_RUNTIME_DSN_UNAVAILABLE"))?
        .to_owned();
    let capture_config = CaptureConfig::production(
        dsn.clone(),
        public.source.publication.clone(),
        public.source.slot.clone(),
        public
            .tables
            .iter()
            .map(|table| table.source_relation.clone()),
    )?;
    let heartbeat_dsn = config
        .control_writer_dsn()
        .ok_or_else(|| CaptureFailure::at("configuration", "M2_CONTROL_DSN_UNAVAILABLE"))?
        .to_owned();
    let journal_path = PathBuf::from(&public.storage.sqlite_path);
    let spool_path = PathBuf::from(&public.storage.spool_path);
    if let Some(parent) = journal_path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|_| CaptureFailure::at("storage", "M2_STATE_DIRECTORY_UNAVAILABLE"))?;
    }
    std::fs::create_dir_all(&spool_path)
        .map_err(|_| CaptureFailure::at("storage", "M2_SPOOL_DIRECTORY_UNAVAILABLE"))?;
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| CaptureFailure::at("clock", "M2_CLOCK_INVALID"))?;
    let now = elapsed.as_millis() as i64;
    let startup_run_id = ownership.run_id.clone();
    let live_source = observe_live_source(&dsn, &public.source.publication, &public.source.slot)?;
    let recovery_fingerprints = capture_recovery_fingerprints(public)?;
    let capture_epoch;
    let recovery_receipt;
    // Initialization is keyed by durable schema/source state, never by path existence. A crash
    // after migrations but before this transaction leaves no partial identity receipt; retrying
    // observes zero rows and atomically writes the full live identity.
    {
        let mut initial = open_writer(&journal_path, &startup_run_id, 1, now)
            .map_err(|_| CaptureFailure::at("journal", "M2_JOURNAL_OPEN_FAILED"))?;
        let source_rows: i64 = initial
            .connection()
            .query_row("SELECT count(*) FROM source_state", [], |row| row.get(0))
            .map_err(|_| CaptureFailure::at("journal", "M2_SOURCE_STATE_READ_FAILED"))?;
        if source_rows == 0 {
            #[cfg(debug_assertions)]
            if let (Some(marker), Some(release)) = (
                std::env::var_os("M2_RECONCILE_FAULT_BEFORE_SOURCE_RECEIPT_MARKER"),
                std::env::var_os("M2_RECONCILE_FAULT_BEFORE_SOURCE_RECEIPT_RELEASE"),
            ) {
                std::fs::write(&marker, b"before-source-state-receipt").map_err(|_| {
                    CaptureFailure::at("journal", "M2_SOURCE_STATE_FAULT_MARKER_FAILED")
                })?;
                while !std::path::Path::new(&release).exists() {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            let tx = initial
                .connection_mut()
                .transaction()
                .map_err(|_| CaptureFailure::at("journal", "M2_SOURCE_STATE_INIT_FAILED"))?;
            tx.execute("INSERT INTO source_state(singleton,capture_epoch,source_system_id,timeline_id,database_id,slot_name,plugin,publication_fingerprint,protocol_fingerprint) VALUES(1,?1,?2,?3,?4,?5,?6,?7,?8)",rusqlite::params!["1",live_source.source_system_id,live_source.timeline_id,live_source.database_id,live_source.slot_name,live_source.plugin,live_source.publication_fingerprint,live_source.protocol_fingerprint]).map_err(|_|CaptureFailure::at("journal","M2_SOURCE_STATE_INIT_FAILED"))?;
            tx.execute(
                "INSERT INTO capture_configuration_receipts(singleton,capture_epoch,runtime_fingerprint,non_limit_fingerprint,limit_fingerprint) VALUES(1,'1',?1,?2,?3)",
                rusqlite::params![config.fingerprints().runtime,recovery_fingerprints.non_limit,recovery_fingerprints.limits],
            )
            .map_err(|_| CaptureFailure::at("journal", "M2_RECOVERY_RECEIPT_CREATE_FAILED"))?;
            tx.commit()
                .map_err(|_| CaptureFailure::at("journal", "M2_SOURCE_STATE_INIT_FAILED"))?;
        } else if source_rows != 1 {
            return Err(CaptureFailure::at(
                "journal",
                "M2_SOURCE_STATE_CARDINALITY_INVALID",
            ));
        }
        capture_epoch = initial
            .connection()
            .query_row(
                "SELECT capture_epoch FROM source_state WHERE singleton=1",
                [],
                |row| row.get::<_, String>(0),
            )
            .map_err(|_| CaptureFailure::at("journal", "M2_SOURCE_STATE_READ_FAILED"))?;
        if capture_epoch
            .parse::<u64>()
            .ok()
            .filter(|epoch| *epoch > 0)
            .is_none()
        {
            return Err(CaptureFailure::at(
                "journal",
                "M2_CAPTURE_EPOCH_NOT_CANONICAL",
            ));
        }
        recovery_receipt = load_capture_configuration_receipt(
            &mut initial,
            &capture_epoch,
            &config.fingerprints().runtime,
            &recovery_fingerprints,
        )?;
    }
    let changed_limit = recovery_receipt.runtime_fingerprint != config.fingerprints().runtime;
    if changed_limit
        && (recovery_receipt.non_limit_fingerprint != recovery_fingerprints.non_limit
            || recovery_receipt.limit_fingerprint == recovery_fingerprints.limits)
    {
        return Err(CaptureFailure::at(
            "configuration",
            "M2_RECOVERY_UNRELATED_CONFIG_CHANGE",
        ));
    }
    if !changed_limit
        && (recovery_receipt.non_limit_fingerprint != recovery_fingerprints.non_limit
            || recovery_receipt.limit_fingerprint != recovery_fingerprints.limits)
    {
        return Err(CaptureFailure::at(
            "configuration",
            "M2_RECOVERY_RECEIPT_MISMATCH",
        ));
    }
    let restart_backfill = bootstrap && live_source.slot_exists;
    let initial_bootstrap = bootstrap && !restart_backfill;
    let restart_drain_target = if restart_backfill {
        Some(crate::m3_live_run::restart_drain_target(&dsn)?)
    } else {
        None
    };
    if bootstrap {
        let initial = rusqlite::Connection::open_with_flags(
            &journal_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .map_err(|_| CaptureFailure::at("bootstrap", "M3_SOURCE_STATE_UNAVAILABLE"))?;
        let identity_matches: bool = initial.query_row(
            "SELECT EXISTS(SELECT 1 FROM source_state WHERE singleton=1 AND source_system_id=?1 AND timeline_id=?2 AND database_id=?3 AND slot_name=?4 AND publication_fingerprint=?5 AND protocol_fingerprint=?6 AND plugin='pgoutput')",
            rusqlite::params![live_source.source_system_id, live_source.timeline_id, live_source.database_id, live_source.slot_name, live_source.publication_fingerprint, live_source.protocol_fingerprint],
            |row| row.get(0),
        ).map_err(|_| CaptureFailure::at("bootstrap", "M3_SOURCE_STATE_UNAVAILABLE"))?;
        if !identity_matches {
            return Err(CaptureFailure::at(
                "bootstrap",
                "M3_SOURCE_IDENTITY_MISMATCH",
            ));
        }
        if changed_limit {
            return Err(CaptureFailure::at(
                "bootstrap",
                "M3_BOOTSTRAP_CONFIG_CHANGED",
            ));
        }
    }
    if !initial_bootstrap {
        let receipt = crate::m2_reconcile::reconcile_startup(
            &journal_path,
            &startup_run_id,
            &live_source,
            &[],
            &mut ProductionArchiveInspection,
        )
        .map_err(|_| CaptureFailure::at("reconciliation", "M2_STARTUP_RECONCILIATION_FAILED"))?;
        if matches!(
            receipt.outcome,
            crate::m2_reconcile::StartupOutcome::Blocked
                | crate::m2_reconcile::StartupOutcome::RequiresReseed
                | crate::m2_reconcile::StartupOutcome::BootstrapAmbiguousRequiresRestart
        ) {
            return Err(CaptureFailure::at("reconciliation", "M2_STARTUP_BLOCKED"));
        }
    }
    if changed_limit {
        ownership
            .probe(Duration::from_millis(public.source.ownership_deadline_ms.0))
            .map_err(|_| CaptureFailure::at("ownership", "M2_OWNERSHIP_LOST"))?;
        rearm_changed_capture_limit(
            &journal_path,
            &startup_run_id,
            now,
            &recovery_receipt,
            &config.fingerprints().runtime,
            &recovery_fingerprints.limits,
            &live_source,
        )?;
    }
    let writer = open_writer(&journal_path, &startup_run_id, 1, now)
        .map_err(|_| CaptureFailure::at("journal", "M2_JOURNAL_OPEN_FAILED"))?;
    let durable = writer
        .connection()
        .query_row(
            "SELECT durable_transaction_end_lsn FROM source_state WHERE singleton=1",
            [],
            |r| r.get::<_, Option<String>>(0),
        )
        .ok()
        .flatten()
        .map(|v| parse_lsn(&v))
        .transpose()
        .map_err(|_| CaptureFailure::at("journal", "M2_DURABLE_LSN_INVALID"))?;
    let mut startup_memory = MemoryBudget::new(MemoryLimits {
        process_limit: public.limits.process_memory_bytes.0 as usize,
        runtime_fixed: 1,
        receive: public.limits.max_wire_frame_bytes.0 as usize,
        decoder: public.limits.max_event_bytes.0 as usize,
        staging: public.limits.max_transaction_bytes.0 as usize,
    })
    .map_err(|_| CaptureFailure::at("reconciliation", "M2_STARTUP_MEMORY_INVALID"))?;
    crate::m2_spool::classify_startup_spools(
        ownership.state_lock(),
        &journal_path,
        &spool_path,
        capture_epoch.as_str(),
        &startup_run_id,
        public.limits.max_event_bytes.0 as usize,
        public.limits.max_transaction_bytes.0,
        public.limits.max_transaction_events,
        1024,
        &mut startup_memory,
        |epoch, xid| {
            let count = writer
                .connection()
                .query_row(
                    "SELECT count(*) FROM source_transactions WHERE capture_epoch=?1 AND xid=?2",
                    rusqlite::params![epoch, xid],
                    |r| r.get::<_, u64>(0),
                )
                .unwrap_or(u64::MAX);
            if count == 0 {
                crate::m2_spool::ExistingTransaction::Uncommitted
            } else if count == 1 {
                crate::m2_spool::ExistingTransaction::CommittedSame
            } else {
                crate::m2_spool::ExistingTransaction::Contradictory
            }
        },
    )
    .map_err(|_| CaptureFailure::at("reconciliation", "M2_STARTUP_SPOOL_RECONCILIATION_FAILED"))?;
    let canonical_source = crate::m1_source_identity::SourceIdentity {
        system_identifier: live_source
            .source_system_id
            .parse()
            .map_err(|_| CaptureFailure::at("reconciliation", "M2_SOURCE_IDENTITY_INVALID"))?,
        timeline: live_source
            .timeline_id
            .parse()
            .map_err(|_| CaptureFailure::at("reconciliation", "M2_SOURCE_IDENTITY_INVALID"))?,
        database_identity: live_source
            .database_id
            .parse()
            .map_err(|_| CaptureFailure::at("reconciliation", "M2_SOURCE_IDENTITY_INVALID"))?,
        slot_name: live_source.slot_name.clone(),
        plugin: if bootstrap {
            // The guarded slot creation uses pgoutput and verifies it before capture starts.
            crate::m1_source_identity::SUPPORTED_SOURCE_PLUGIN.into()
        } else {
            live_source.plugin.clone()
        },
        publication_fingerprint: crate::m1_source_identity::Fingerprint::from_lower_hex(
            &live_source.publication_fingerprint,
        )
        .ok_or_else(|| CaptureFailure::at("reconciliation", "M2_SOURCE_IDENTITY_INVALID"))?,
        protocol_fingerprint: crate::m1_source_identity::supported_protocol_fingerprint(),
    };
    canonical_source
        .validate()
        .map_err(|_| CaptureFailure::at("reconciliation", "M2_SOURCE_IDENTITY_INVALID"))?;
    let numeric_epoch = capture_epoch
        .parse::<u64>()
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| CaptureFailure::at("journal", "M2_CAPTURE_EPOCH_NOT_CANONICAL"))?;
    let mut catalog = PgReplicationConnection::connect(&dsn)
        .map_err(|_| CaptureFailure::at("catalog", "M2_CATALOG_CONNECT_FAILED"))?;
    let (writer, mut bootstrap_copy, bootstrap_connection) = if initial_bootstrap {
        let started = crate::m3_live_run::start(
            writer,
            config,
            &capture_config,
            &capture_epoch,
            &startup_run_id,
            now,
        )?;
        // Record the active slot's creation floor through the normal startup receipt.
        // Capture owns the source lock throughout and holds only one writer at a time.
        drop(started.writer);
        let live_bootstrap =
            observe_live_source(&dsn, &public.source.publication, &public.source.slot)?;
        let receipt = crate::m2_reconcile::reconcile_startup(
            &journal_path,
            &startup_run_id,
            &live_bootstrap,
            &[],
            &mut ProductionArchiveInspection,
        )
        .map_err(|_| CaptureFailure::at("bootstrap", "M3_BOOTSTRAP_RECONCILIATION_FAILED"))?;
        if receipt.outcome != crate::m2_reconcile::StartupOutcome::CreationFloorOnly {
            return Err(CaptureFailure::at(
                "bootstrap",
                "M3_BOOTSTRAP_CREATION_FLOOR_INVALID",
            ));
        }
        let writer = open_writer(&journal_path, &startup_run_id, 1, now)
            .map_err(|_| CaptureFailure::at("journal", "M2_JOURNAL_OPEN_FAILED"))?;
        (
            writer,
            Some(started.copy),
            Some((started.connection, started.contracts)),
        )
    } else {
        (writer, None, None)
    };
    let anchored_clickhouse = if bootstrap || !public.delivery.includes_clickhouse() {
        None
    } else {
        writer
            .connection()
            .prepare(
                "SELECT d.destination_id,a.anchor_id FROM bootstrap_anchors a
               JOIN backfill_generations g ON g.generation_id=a.generation_id
               JOIN backfill_runs r ON r.run_id=g.run_id
               JOIN destinations d ON d.destination_id=r.destination_id
                 AND d.capture_epoch=a.capture_epoch AND d.generation=a.generation
             WHERE a.capture_epoch=?1 AND d.kind='clickhouse'
               AND d.configuration_fingerprint=?2
               AND a.state='complete'
               AND (a.start_seq=0 OR a.lower_stitch_lsn=a.snapshot_boundary_lsn)",
            )
            .map_err(|_| CaptureFailure::at("destination", "M5_BASELINE_STORE_FAILED"))?
            .query_one(
                rusqlite::params![capture_epoch, config.fingerprints().destination],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()
            .map_err(|_| CaptureFailure::at("destination", "M5_BASELINE_STORE_FAILED"))?
    };
    let recovered_relation = anchored_clickhouse.as_ref().and_then(|(_, anchor)| {
        let table = &public.tables.first()?.source_relation;
        let contracts = crate::article1_capture::preflight_idle_capture(&capture_config).ok()?;
        let relation = contracts.into_values().find(|contract| {
            format!("{}.{}", contract.relation.namespace, contract.relation.name) == *table
        })?;
        let current = crate::m2_catalog_reader::read_simple_relation(
            &mut catalog,
            &public.source.publication,
            &canonical_source,
            &relation,
        )
        .ok()?
        .encode()
        .ok()?;
        let matches = writer
            .connection()
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM bootstrap_anchors a
               JOIN m3_snapshot_schema_proofs p ON p.intent_id=a.bootstrap_intent_id
               WHERE a.anchor_id=?1 AND p.relation_id=?2 AND p.canonical_schema=?3)",
                rusqlite::params![anchor, relation.relation.id.to_string(), current],
                |row| row.get::<_, bool>(0),
            )
            .ok()?;
        matches.then_some(relation)
    });
    let gate_reader = if initial_bootstrap {
        Some(
            rusqlite::Connection::open_with_flags(
                &journal_path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .map_err(|_| CaptureFailure::at("bootstrap", "M3_FEEDBACK_GATE_OPEN_FAILED"))?,
        )
    } else {
        None
    };
    let intent_id = bootstrap_copy.as_ref().map(|copy| copy.intent_id());
    let feedback_gate = match (
        gate_reader.as_ref(),
        bootstrap_copy.as_ref(),
        intent_id.as_deref(),
    ) {
        (Some(reader), Some(copy), Some(intent)) => {
            crate::m3_live_run::BootstrapFeedbackGate::Initial(
                crate::m3_fence::PersistedFeedbackGate::new(reader, intent, copy.generation()),
            )
        }
        _ => crate::m3_live_run::BootstrapFeedbackGate::None,
    };
    let store = JournalStore::new(
        writer,
        SourceIdentity {
            capture_epoch: capture_epoch.clone(),
            source_system_id: live_source.source_system_id,
            timeline_id: live_source.timeline_id,
            database_id: live_source.database_id,
            slot_name: public.source.slot.clone(),
            publication_fingerprint: live_source.publication_fingerprint.clone(),
            protocol_fingerprint: "pgoutput-v1".into(),
        },
        CommitLimits {
            max_events: public.limits.max_transaction_events as usize,
            max_copied_bytes: public.limits.max_transaction_bytes.0 as usize,
            max_writer_hold: Duration::from_millis(public.source.maximum_operation_ms.0),
        },
    )
    .map_err(|_| CaptureFailure::at("journal", "M2_JOURNAL_CONFIG_INVALID"))?;
    let dev = std::fs::metadata(&spool_path)
        .map_err(|_| CaptureFailure::at("storage", "M2_SPOOL_METADATA_FAILED"))?
        .dev();
    let budget = public
        .budgets
        .iter()
        .filter(|b| b.capture_spool_bytes.0 > 0)
        .max_by_key(|b| b.capture_spool_bytes.0)
        .ok_or_else(|| CaptureFailure::at("configuration", "M2_SPOOL_BUDGET_MISSING"))?;
    let disk = FilesystemAdmissionController::new(DiskAdmission::default());
    disk.configure(
        dev,
        FilesystemLimit {
            total_budget: budget.capture_spool_bytes.0,
            emergency_reserve: budget.reserved_free_bytes.0,
        },
    )
    .map_err(|_| CaptureFailure::at("configuration", "M2_SPOOL_BUDGET_INVALID"))?;
    let limits = public.limits.clone();
    let make_disk = disk.clone();
    let make_path = spool_path.clone();
    let epoch = capture_epoch.clone();
    let spool_run_id = startup_run_id.clone();
    let factory = move |xid: u32| -> Result<Box<dyn RuntimeSpool>, RuntimeError> {
        let memory = MemoryBudget::new(MemoryLimits {
            process_limit: limits.process_memory_bytes.0 as usize,
            runtime_fixed: 1,
            receive: limits.max_wire_frame_bytes.0 as usize,
            decoder: limits.max_event_bytes.0 as usize,
            staging: limits.max_transaction_bytes.0 as usize,
        })
        .map_err(spool_runtime_error)?;
        TxnBuffer::new(
            make_path.clone(),
            epoch.clone(),
            xid.to_string(),
            spool_run_id.clone(),
            SpoolLimits {
                max_frame_bytes: limits.max_wire_frame_bytes.0 as usize,
                max_event_bytes: limits.max_event_bytes.0 as usize,
                max_transaction_bytes: limits.max_transaction_bytes.0,
                max_transaction_events: limits.max_transaction_events,
                memory_prefix_bytes: limits.max_event_bytes.0 as usize,
            },
            memory,
            make_disk.clone(),
            Box::new(StatvfsSpace),
            Box::new(PosixAllocation),
        )
        .map(|v| Box::new(v) as Box<dyn RuntimeSpool>)
        .map_err(spool_runtime_error)
    };
    // M0-PROVISIONAL: boring-cdc-m2-capture-runtime.1 (writer queue caps and capture burst).
    let mut writer_service = JournalWriterService::new(store, [8, 4, 2, 1], 4)
        .map_err(|_| CaptureFailure::at("journal", "M2_WRITER_SERVICE_INVALID"))?;
    let gate = writer_service
        .capture_startup_gate()
        .map_err(|_| CaptureFailure::at("failure_policy", "M2_FAILURE_LOAD_FAILED"))?;
    let now_ms = u64::try_from(now).map_err(|_| CaptureFailure::at("clock", "M2_CLOCK_INVALID"))?;
    enforce_capture_startup_gate(gate, now_ms)?;
    let owner_deadline = Duration::from_millis(public.source.ownership_deadline_ms.0);
    let lease = ownership
        .refreshed_lease(1, owner_deadline)
        .map_err(|_| CaptureFailure::at("ownership", "M2_OWNERSHIP_LOST"))?;
    writer_service
        .insert_owner_lease(&lease)
        .map_err(|_| CaptureFailure::at("ownership", "M2_OWNER_LEASE_STORE_FAILED"))?;
    let select_relation = |contracts: &BTreeMap<u32, RelationContract>| {
        let table = &public.tables.first()?.source_relation;
        contracts
            .values()
            .find(|contract| {
                format!("{}.{}", contract.relation.namespace, contract.relation.name) == *table
            })
            .cloned()
    };

    let (restart_connection, restart_request) = if let Some(drained_through) = restart_drain_target
    {
        let (connection, contracts) = setup_runtime(&capture_config)?;
        let relation = select_relation(&contracts)
            .ok_or_else(|| CaptureFailure::at("bootstrap", "M3_RELATION_CONTRACT_MISSING"))?;
        let request = crate::m3_live_run::RestartSnapshot {
            public: public.clone(),
            fingerprints: config.fingerprints().clone(),
            dsn: dsn.clone(),
            control_dsn: heartbeat_dsn.clone(),
            source: canonical_source.clone(),
            relation,
            capture_epoch: capture_epoch.clone(),
            run_id: startup_run_id.clone(),
            drained_through,
            now_ms: now,
        };
        (Some((connection, contracts)), Some(request))
    } else {
        (None, None)
    };
    let destination_stopped = Arc::new(AtomicBool::new(false));
    let destination_ready = Arc::new(AtomicBool::new(!bootstrap));
    let archive_profile = crate::m5_archive_loop::ArchiveProfile::from_config(config);
    let gc_enabled = archive_profile.is_some();
    if let Some(profile) = archive_profile {
        use crate::m5_archive_loop::ArchivePump;
        let run_id = startup_run_id.clone();
        spawn_destination_worker(
            "archive-worker",
            destination_writer.clone(),
            Arc::clone(&destination_ready),
            Arc::clone(&destination_stopped),
            |writer| ArchivePump::start(writer, profile, run_id),
            |pump, writer| pump.tick(writer),
        )?;
    }
    if public.delivery.includes_clickhouse() {
        let snapshot_relation = bootstrap_connection
            .as_ref()
            .and_then(|(_, contracts)| select_relation(contracts))
            .or_else(|| restart_request.as_ref().map(|req| req.relation.clone()))
            .or(recovered_relation);
        let destination_start = PumpStart {
            snapshot_relation,
            journal_path: journal_path.clone(),
            capture_epoch: capture_epoch.clone(),
            run_id: startup_run_id.clone(),
            destination_id: anchored_clickhouse
                .map(|(id, _)| id)
                .unwrap_or_else(|| "clickhouse".into()),
            destination_fingerprint: config.fingerprints().destination.clone(),
            public_endpoint: public.clickhouse.endpoint.clone(),
            runtime_dsn: config.clickhouse_runtime_dsn().unwrap_or("").to_owned(),
            max_events: usize::try_from(public.limits.max_transaction_events)
                .map_err(|_| CaptureFailure::at("destination", "M5_RANGE_LIMIT_INVALID"))?,
            max_bytes: usize::try_from(public.limits.max_transaction_bytes.0)
                .map_err(|_| CaptureFailure::at("destination", "M5_RANGE_LIMIT_INVALID"))?,
            lease_ttl_ms: public
                .source
                .maximum_operation_ms
                .0
                .saturating_mul(3)
                .max(30_000),
        };
        spawn_destination_worker(
            "clickhouse-worker",
            destination_writer.clone(),
            Arc::clone(&destination_ready),
            Arc::clone(&destination_stopped),
            |writer| ClickHousePump::start(writer, destination_start),
            ClickHousePump::tick,
        )?;
    }
    let bootstrap_connection = bootstrap_connection.or(restart_connection);
    let restart_writer = destination_writer.clone();
    let mut runtime = CaptureRuntime::new(
        writer_service,
        factory,
        feedback_gate,
        Default::default(),
        durable,
    );
    runtime.canonical = Some(CanonicalCaptureContext {
        source: canonical_source,
        capture_epoch: crate::m1_transition_kernel::CaptureEpoch::from_store(numeric_epoch),
        publication: public.source.publication.clone(),
        catalog,
        relations: BTreeMap::new(),
    });
    runtime.enable_failure_policy(capture_epoch.clone(), config.fingerprints().runtime.clone());
    runtime.enable_capture_limits(
        recovery_fingerprints.limits.clone(),
        public.limits.max_transaction_bytes.0,
        public.limits.max_transaction_events,
    );
    runtime.enable_pressure_filesystems(
        configured_pressure_filesystems(public)?,
        capture_epoch.clone(),
        public.retention.replay_window_ms.0,
    );
    let control_lane = ProductionControlLane::start(
        dsn.clone(),
        ownership.backend_pid(),
        Duration::from_millis(public.source.lock_probe_interval_ms.0),
    )?;
    let mut heartbeat_lane = None;
    let probe = |runtime: &mut CaptureRuntime<JournalWriterService, _, _>| {
        if !control_lane.ownership_live() {
            return Ok(false);
        }
        let Ok(lease) = ownership.refreshed_lease(1, owner_deadline) else {
            return Ok(false);
        };
        match runtime.journal.refresh_owner_lease(&lease) {
            Ok(()) => Ok(true),
            Err(JournalError::Conflict(_)) => Ok(false),
            Err(error) => Err(error),
        }
    };
    let start_heartbeat = || {
        let cadence_ms = public.source.heartbeat_cadence_ms.0;
        let initial_retry_ms = (cadence_ms / 10).max(1);
        heartbeat_lane = Some(
            crate::m2_heartbeat::PublishedHeartbeatLane::start(
                heartbeat_dsn,
                crate::m2_heartbeat::HeartbeatPolicy {
                    cadence_ms,
                    initial_retry_ms,
                    max_retry_ms: (cadence_ms / 2).max(initial_retry_ms),
                },
                now as u64,
                Duration::from_millis(public.source.maximum_operation_ms.0),
                crate::m2_heartbeat::HeartbeatLogContext {
                    scenario_id: "SCN-HEARTBEAT-PERMISSION-OUTAGE".into(),
                    correlation_id: format!("heartbeat:{startup_run_id}"),
                    run_id: startup_run_id.clone(),
                    capture_epoch: capture_epoch.clone(),
                    config_fingerprint: config.fingerprints().runtime.clone(),
                },
            )
            .map_err(|_| CaptureFailure::at("heartbeat", "M2_HEARTBEAT_LANE_INVALID"))?,
        );
        Ok(())
    };
    let mut restart_request = restart_request;
    let mut restart_worker = None;
    let mut next_replay_gc = std::time::Instant::now() + Duration::from_secs(1);
    let mut service_work = |runtime: &mut CaptureRuntime<JournalWriterService, _, _>| {
        if let Some(request) = &restart_request
            && runtime
                .durable_end_lsn()
                .is_some_and(|lsn| lsn >= request.drained_through)
        {
            let request = restart_request.take().expect("known pending restart");
            let writer = restart_writer.clone();
            let (sender, receiver) = std::sync::mpsc::sync_channel(1);
            std::thread::Builder::new()
                .name("existing-slot-snapshot".into())
                .spawn(move || {
                    let _ = sender.send(request.start(&writer));
                })
                .map_err(|_| {
                    CaptureFailure::at("restart_backfill", "M3_RESTART_WORKER_UNAVAILABLE")
                })?;
            restart_worker = Some(receiver);
        }
        if let Some(worker) = &restart_worker {
            use std::sync::mpsc::TryRecvError;
            match worker.try_recv() {
                Ok(result) => {
                    bootstrap_copy = Some(result.map_err(|error| match error {
                        JournalError::Invalid(code)
                        | JournalError::Conflict(code)
                        | JournalError::Unavailable(code) => {
                            CaptureFailure::at("restart_backfill", code)
                        }
                        _ => CaptureFailure::at("restart_backfill", "M3_RESTART_SNAPSHOT_FAILED"),
                    })?);
                    restart_worker = None;
                }
                Err(TryRecvError::Empty) => {}
                Err(TryRecvError::Disconnected) => {
                    return Err(CaptureFailure::at(
                        "restart_backfill",
                        "M3_RESTART_WORKER_UNAVAILABLE",
                    ));
                }
            }
        }
        if let Some(copy) = bootstrap_copy.as_mut() {
            copy.tick(&mut runtime.journal)?;
            if copy.complete() {
                destination_ready.store(true, Ordering::Release);
            }
        }
        destination_inbox.service_one(&mut runtime.journal);
        if gc_enabled
            && destination_ready.load(Ordering::Acquire)
            && std::time::Instant::now() >= next_replay_gc
        {
            next_replay_gc = std::time::Instant::now() + Duration::from_secs(1);
            if runtime
                .journal
                .service_replay_gc(capture_epoch.clone(), public.retention.replay_window_ms.0)
                .is_err()
            {
                eprintln!("M5_REPLAY_GC_DEFERRED");
            }
        }
        Ok(())
    };
    let control_cadence = Duration::from_millis(public.source.lock_probe_interval_ms.0);
    let mut result = if let Some((mut connection, contracts)) = bootstrap_connection {
        capture_copyboth_on_connection_until_with_probe(
            &mut connection,
            contracts,
            cancellation,
            &mut runtime,
            CaptureLoopBounds {
                stop_after_commits: u64::MAX,
                control_cadence: control_cadence.min(Duration::from_millis(25)),
            },
            probe,
            start_heartbeat,
            &mut service_work,
        )
        .await
    } else {
        capture_copyboth_until_with_probe(
            &capture_config,
            cancellation,
            &mut runtime,
            u64::MAX,
            control_cadence,
            probe,
            start_heartbeat,
            service_work,
        )
        .await
    };
    if let Some(copy) = bootstrap_copy.as_mut() {
        let lost = if matches!(&result, Err(error) if error.code == "M3_DDL_WAITER") {
            "guard"
        } else {
            "importer"
        };
        if let Err(error) = copy.invalidate(&mut runtime.journal, lost) {
            result = Err(error);
        }
    }
    destination_stopped.store(true, Ordering::Release);
    drop(heartbeat_lane);
    if matches!(&result, Err(error) if error.code == "M2_RECEIVE_FRAME_LIMIT") {
        let held = hold_capture_safe_stop(
            cancellation,
            Duration::from_millis(public.source.lock_probe_interval_ms.0),
            || {
                control_lane.ownership_live()
                    && ownership
                        .probe(Duration::from_millis(public.source.ownership_deadline_ms.0))
                        .is_ok()
            },
        )
        .await;
        if held.is_err() {
            let _ = ownership.unexpected_transport_loss();
        }
        return held;
    }
    if result.is_err() {
        let _ = ownership.unexpected_transport_loss();
    }
    result
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::m2_journal::{CommitFault, CommitLimits, SourceIdentity};
    use crate::m2_schema::open_writer;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;
    static NEXT: AtomicU64 = AtomicU64::new(1);

    #[test]
    fn a_failed_destination_worker_does_not_stop_its_peer() {
        let (writer, _inbox) = crate::m5_clickhouse_loop::writer_channel();
        let ready = Arc::new(AtomicBool::new(false));
        let stopped = Arc::new(AtomicBool::new(false));
        let (failed, failure) = std::sync::mpsc::channel();
        let (tick, progress) = std::sync::mpsc::channel();

        spawn_destination_worker(
            "failing-destination-test",
            writer.clone(),
            Arc::clone(&ready),
            Arc::clone(&stopped),
            |_| Ok(Some(())),
            move |_, _| {
                failed.send(()).map_err(|_| "TEST_FAILURE_CHANNEL_CLOSED")?;
                Err("TEST_DESTINATION_FAILED")
            },
        )
        .unwrap();
        spawn_destination_worker(
            "working-destination-test",
            writer,
            Arc::clone(&ready),
            Arc::clone(&stopped),
            |_| Ok(Some(())),
            move |_, _| tick.send(()).map_err(|_| "TEST_PROGRESS_CHANNEL_CLOSED"),
        )
        .unwrap();

        ready.store(true, Ordering::Release);
        let failure = failure.recv_timeout(Duration::from_secs(2));
        let progress = progress.recv_timeout(Duration::from_secs(2));
        stopped.store(true, Ordering::Release);
        assert!(failure.is_ok());
        assert!(progress.is_ok());
    }

    #[test]
    fn startup_gate_requires_a_valid_persisted_rearm_before_ownership() {
        let connection = rusqlite::Connection::open_in_memory().unwrap();
        connection.execute_batch("CREATE TABLE processing_failures(component TEXT,armed INTEGER,retry_class TEXT,next_retry_at TEXT,last_failed_at TEXT);").unwrap();
        let load = || crate::m2_journal::capture_startup_gate(&connection);
        assert_eq!(load().unwrap(), None);
        connection.execute("INSERT INTO processing_failures VALUES('capture',1,'deterministic',NULL,'unix-ms:10')",[]).unwrap();
        assert_eq!(
            enforce_capture_startup_gate(load().unwrap(), 20)
                .unwrap_err()
                .code,
            "M2_EXPLICIT_REARM_REQUIRED"
        );
        connection
            .execute(
                "UPDATE processing_failures SET last_failed_at='unix-ms:10;rearm-token=invalid'",
                [],
            )
            .unwrap();
        assert!(load().is_err());
        let valid_token = format!("sha256:{}", "a".repeat(64));
        connection
            .execute(
                "UPDATE processing_failures SET last_failed_at=?1",
                [format!("invalid;rearm-token={valid_token}")],
            )
            .unwrap();
        assert!(load().is_err());
        connection
            .execute(
                "UPDATE processing_failures SET last_failed_at=?1",
                [format!("unix-ms:10;rearm-token={valid_token}")],
            )
            .unwrap();
        assert_eq!(enforce_capture_startup_gate(load().unwrap(), 20), Ok(()));
        connection.execute("UPDATE processing_failures SET retry_class='transient',next_retry_at='unix-ms:30',last_failed_at='unix-ms:10'",[]).unwrap();
        assert_eq!(
            enforce_capture_startup_gate(load().unwrap(), 20)
                .unwrap_err()
                .code,
            "M2_RETRY_NOT_DUE"
        );
        assert_eq!(enforce_capture_startup_gate(load().unwrap(), 30), Ok(()));
        connection.execute("INSERT INTO processing_failures VALUES('capture',1,'transient','unix-ms:30','unix-ms:10')",[]).unwrap();
        assert!(load().is_err());
    }

    #[test]
    fn production_control_contracts_require_exact_published_shapes() {
        use crate::m1_decoder::{Column, Relation};
        let make = |id, name: &str, fields: &[(&str, u32)]| RelationContract {
            relation: Relation {
                id,
                namespace: "boring_cdc_control".into(),
                name: name.into(),
                replica_identity: b'd',
                columns: fields
                    .iter()
                    .enumerate()
                    .map(|(index, (name, type_oid))| Column {
                        key: index == 0,
                        name: (*name).into(),
                        type_oid: *type_oid,
                        type_modifier: -1,
                    })
                    .collect(),
            },
            key_columns: vec![0],
            control: None,
        };
        let heartbeat = make(
            1,
            "heartbeat",
            &[("id", 21), ("nonce", 20), ("updated_at", 1184)],
        );
        let fence = make(
            2,
            "capture_fences",
            &[
                ("id", 21),
                ("capture_epoch", 20),
                ("generation", 20),
                ("table_set_fingerprint", 17),
                ("unique_nonce", 17),
            ],
        );
        let mut contracts = BTreeMap::from([(1, heartbeat), (2, fence)]);
        bind_production_control_contracts(&mut contracts).unwrap();
        assert_eq!(
            contracts[&1].control.as_ref().unwrap().immutable_key,
            [b"1".to_vec()]
        );
        assert_eq!(
            contracts[&1].control.as_ref().unwrap().mutable_columns,
            [1, 2]
        );
        assert_eq!(
            contracts[&2].control.as_ref().unwrap().mutable_columns,
            [1, 2, 3, 4]
        );

        for mut bad in [
            {
                let mut c = contracts.clone();
                c.remove(&2);
                c
            },
            {
                let mut c = contracts.clone();
                c.get_mut(&1).unwrap().relation.columns[1].type_oid = 25;
                c
            },
            {
                let mut c = contracts.clone();
                c.get_mut(&2).unwrap().relation.replica_identity = b'f';
                c
            },
            {
                let mut c = contracts.clone();
                c.get_mut(&1).unwrap().key_columns = vec![1];
                c
            },
            {
                let mut c = contracts.clone();
                c.get_mut(&2).unwrap().relation.name = "other".into();
                c
            },
        ] {
            assert_eq!(
                bind_production_control_contracts(&mut bad)
                    .unwrap_err()
                    .code,
                "M2_CONTROL_RELATION_SCHEMA_MISMATCH"
            );
        }
    }

    #[test]
    fn postgresql_and_canonical_lsn_text_parse_identically() {
        assert_eq!(parse_lsn("0/193A370").unwrap(), 0x193A370);
        assert_eq!(parse_lsn("000000000193A370").unwrap(), 0x193A370);
        assert!(parse_lsn("0/not-hex").is_err());
    }

    #[derive(Default)]
    struct MemorySpools;
    struct MemorySpool(Vec<Vec<u8>>);
    impl RuntimeSpool for MemorySpool {
        fn push(&mut self, b: &[u8]) -> Result<(), SpoolError> {
            self.0.push(b.to_vec());
            Ok(())
        }
        fn drain(&mut self) -> Result<Vec<Vec<u8>>, SpoolError> {
            Ok(std::mem::take(&mut self.0))
        }
        fn finish(self: Box<Self>) -> Result<(), SpoolError> {
            Ok(())
        }
    }
    impl SpoolFactory for MemorySpools {
        fn begin(&mut self, _: u32) -> Result<Box<dyn RuntimeSpool>, RuntimeError> {
            Ok(Box::new(MemorySpool(Vec::new())))
        }
    }
    struct LimitSpools;
    struct LimitSpool;
    impl RuntimeSpool for LimitSpool {
        fn push(&mut self, _: &[u8]) -> Result<(), SpoolError> {
            Err(SpoolError::TransactionBytesLimit {
                limit: 100,
                observed: 101,
            })
        }
        fn drain(&mut self) -> Result<Vec<Vec<u8>>, SpoolError> {
            Ok(Vec::new())
        }
        fn finish(self: Box<Self>) -> Result<(), SpoolError> {
            Ok(())
        }
    }
    impl SpoolFactory for LimitSpools {
        fn begin(&mut self, _: u32) -> Result<Box<dyn RuntimeSpool>, RuntimeError> {
            Ok(Box::new(LimitSpool))
        }
    }
    struct BeginFailureSpools;
    impl SpoolFactory for BeginFailureSpools {
        fn begin(&mut self, _: u32) -> Result<Box<dyn RuntimeSpool>, RuntimeError> {
            Err(RuntimeError::SpoolLimit {
                kind: "process_memory",
                observed: None,
            })
        }
    }
    struct Gate(FeedbackPermit);
    impl FeedbackGate for Gate {
        fn permit(&mut self, _: Option<u64>) -> FeedbackPermit {
            self.0
        }
    }
    fn frame(tag: u8, payload: &[u8]) -> Vec<u8> {
        let mut v = vec![b'w'];
        v.extend_from_slice(&0u64.to_be_bytes());
        v.extend_from_slice(&0u64.to_be_bytes());
        v.extend_from_slice(&0i64.to_be_bytes());
        v.push(tag);
        v.extend_from_slice(payload);
        v
    }
    fn begin(xid: u32, end: u64) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&end.to_be_bytes());
        p.extend_from_slice(&0i64.to_be_bytes());
        p.extend_from_slice(&xid.to_be_bytes());
        frame(b'B', &p)
    }
    fn insert(xid: u32, relation: u32, value: &[u8]) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&relation.to_be_bytes());
        p.push(b'N');
        p.extend_from_slice(&1u16.to_be_bytes());
        p.push(b't');
        p.extend_from_slice(&(value.len() as u32).to_be_bytes());
        p.extend_from_slice(value);
        let _ = xid;
        frame(b'I', &p)
    }
    fn commit(end: u64) -> Vec<u8> {
        let mut p = vec![0];
        p.extend_from_slice(&end.to_be_bytes());
        p.extend_from_slice(&end.to_be_bytes());
        p.extend_from_slice(&0i64.to_be_bytes());
        frame(b'C', &p)
    }
    fn relation() -> (Vec<u8>, RelationContract) {
        let mut p = Vec::new();
        p.extend_from_slice(&7u32.to_be_bytes());
        p.extend_from_slice(b"public\0items\0");
        p.push(b'd');
        p.extend_from_slice(&1u16.to_be_bytes());
        p.push(1);
        p.extend_from_slice(b"id\0");
        p.extend_from_slice(&20u32.to_be_bytes());
        p.extend_from_slice(&(-1i32).to_be_bytes());
        let relation = crate::m1_decoder::Relation {
            id: 7,
            namespace: "public".into(),
            name: "items".into(),
            replica_identity: b'd',
            columns: vec![crate::m1_decoder::Column {
                key: true,
                name: "id".into(),
                type_oid: 20,
                type_modifier: -1,
            }],
        };
        (
            frame(b'R', &p),
            RelationContract {
                relation,
                key_columns: vec![0],
                control: None,
            },
        )
    }
    fn keepalive(wal: u64, requested: bool) -> Vec<u8> {
        let mut v = vec![b'k'];
        v.extend_from_slice(&wal.to_be_bytes());
        v.extend_from_slice(&0i64.to_be_bytes());
        v.push(u8::from(requested));
        v
    }
    fn store(tag: &str) -> (PathBuf, JournalStore) {
        let p = std::env::temp_dir().join(format!(
            "m2-runtime-{tag}-{}-{}.sqlite",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_file(&p);
        let w = open_writer(&p, "run", 1, 1).unwrap();
        let s = JournalStore::new(
            w,
            SourceIdentity {
                capture_epoch: "epoch-a".into(),
                source_system_id: "sys".into(),
                timeline_id: "timeline".into(),
                database_id: "db".into(),
                slot_name: crate::article1_capture::SLOT.into(),
                publication_fingerprint: "publication".into(),
                protocol_fingerprint: "protocol".into(),
            },
            CommitLimits {
                max_events: 16,
                max_copied_bytes: 1 << 20,
                max_writer_hold: Duration::from_secs(2),
            },
        )
        .unwrap();
        (p, s)
    }
    fn runtime(
        gate: FeedbackPermit,
    ) -> (PathBuf, CaptureRuntime<JournalStore, MemorySpools, Gate>) {
        let (p, s) = store("main");
        let (_, c) = relation();
        (
            p,
            CaptureRuntime::new(s, MemorySpools, Gate(gate), BTreeMap::from([(7, c)]), None),
        )
    }

    #[test]
    fn failed_copyboth_setup_never_starts_published_heartbeat() {
        let (path, mut capture) = runtime(FeedbackPermit::Hold);
        let config = CaptureConfig::production(
            "postgresql://127.0.0.1:1/postgres",
            "boring_publication",
            "boring_slot",
            ["public.orders".to_owned()],
        )
        .unwrap();
        let started = std::cell::Cell::new(false);
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let failure = executor.block_on(capture_copyboth_until_with_probe(
            &config,
            &CancellationToken::new(),
            &mut capture,
            1,
            Duration::from_millis(10),
            |_| Ok(true),
            || {
                started.set(true);
                Ok(())
            },
            |_| Ok(()),
        ));
        assert!(failure.is_err());
        assert!(
            !started.get(),
            "publisher must not start before CopyBoth preflight"
        );
        drop(capture);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("sqlite-wal"));
        let _ = std::fs::remove_file(path.with_extension("sqlite-shm"));
    }

    #[test]
    fn expected_close_rejects_copyboth_before_opening_a_successor_connection() {
        let (path, mut capture) = runtime(FeedbackPermit::Hold);
        capture.graceful_shutdown().unwrap();
        let config = CaptureConfig::production(
            "postgresql://127.0.0.1:1/postgres",
            "boring_publication",
            "boring_slot",
            ["public.orders".to_owned()],
        )
        .unwrap();
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = executor.block_on(capture_copyboth_until_with_probe(
            &config,
            &CancellationToken::new(),
            &mut capture,
            1,
            Duration::from_millis(10),
            |_| Ok(true),
            || panic!("old generation must not become ready"),
            |_| Ok(()),
        ));
        assert_eq!(result.unwrap_err().code, "M2_SUPERVISED_RESTART_REQUIRED");
        drop(capture);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("sqlite-wal"));
        let _ = std::fs::remove_file(path.with_extension("sqlite-shm"));
    }

    #[test]
    fn receive_spool_atomic_journal_then_feedback_and_origin() {
        let (p, mut r) = runtime(FeedbackPermit::AllowSafeBoundary { lsn: 0x20 });
        let (rel, _) = relation();
        r.receive(&rel).unwrap();
        r.receive(&begin(9, 0x20)).unwrap();
        let mut o = Vec::new();
        o.extend_from_slice(&0x10u64.to_be_bytes());
        o.extend_from_slice(b"upstream\0");
        r.receive(&frame(b'O', &o)).unwrap();
        r.receive(&insert(9, 7, b"one")).unwrap();
        r.receive(&insert(9, 7, b"two")).unwrap();
        r.receive(&commit(0x20)).unwrap();
        assert_eq!(r.durable_end_lsn(), Some(0x20));
        assert_eq!(
            r.take_feedback(),
            vec![FeedbackPacket {
                write_lsn: 0x20,
                flush_lsn: 0x20,
                apply_lsn: 0x20,
                reply_requested: false
            }]
        );
        let c = rusqlite::Connection::open(&p).unwrap();
        assert_eq!(
            c.query_row("SELECT count(*) FROM journal_events", [], |x| x
                .get::<_, u64>(0))
                .unwrap(),
            2
        );
        assert!(
            c.query_row(
                "SELECT CAST(payload AS TEXT) FROM journal_events LIMIT 1",
                [],
                |x| x.get::<_, String>(0)
            )
            .unwrap()
            .contains("upstream")
        );
        drop(c);
        let _ = std::fs::remove_file(p);
    }
    #[test]
    fn requested_keepalive_never_copies_server_wal_end_and_gate_holds() {
        let (p, mut r) = runtime(FeedbackPermit::AllowSafeBoundary { lsn: 0x10 });
        r.durable_end_lsn = Some(0x10);
        r.receive(&keepalive(0xFFFF, true)).unwrap();
        assert_eq!(r.take_feedback()[0].write_lsn, 0x10);
        r.gate.0 = FeedbackPermit::Hold;
        r.receive(&keepalive(0xFFFF, true)).unwrap();
        assert!(r.take_feedback().is_empty());
        r.gate.0 = FeedbackPermit::Stale;
        r.receive(&keepalive(0xFFFF, true)).unwrap();
        assert!(r.take_feedback().is_empty());
        let _ = std::fs::remove_file(p);
    }
    #[test]
    fn crash_boundaries_never_create_a_feedback_token() {
        let (_p, mut s) = store("fault");
        let payload = b"x".to_vec();
        let e = JournalEvent {
            event_id: "e".into(),
            transaction_ordinal: 0,
            source_row_ordinal: 0,
            source_mutation_ordinal: 0,
            relation_schema_fingerprint: None,
            control_kind: None,
            payload: payload.clone(),
            payload_hash: crate::m2_journal::sha256(&payload),
            canonical_payload: None,
            canonical_payload_hash: None,
        };
        let c = SourceCommit {
            transaction_id: "t".into(),
            xid: "1".into(),
            end_lsn: "0000000000000010".into(),
            payload_checksum: transaction_checksum(std::slice::from_ref(&e)),
            schemas: vec![],
            events: vec![e],
        };
        assert_eq!(
            s.commit_atomic(&c, CommitFault::BeforeSqliteCommit),
            Err(JournalError::FaultBeforeCommit)
        );
        assert_eq!(
            s.commit_atomic(&c, CommitFault::AfterSqliteCommit),
            Err(JournalError::AmbiguousAfterCommit)
        );
        assert!(
            s.commit_atomic(&c, CommitFault::None)
                .unwrap()
                .was_duplicate()
        );
    }
    #[test]
    fn changed_relation_is_named_unsupported_failure_before_feedback() {
        let (p, mut runtime) = runtime(FeedbackPermit::AllowSafeBoundary { lsn: u64::MAX });
        let (initial, _) = relation();
        runtime.receive(&initial).unwrap();

        let mut changed = Vec::new();
        changed.extend_from_slice(&7u32.to_be_bytes());
        changed.extend_from_slice(b"public\0items\0");
        changed.push(b'd');
        changed.extend_from_slice(&2u16.to_be_bytes());
        changed.push(1);
        changed.extend_from_slice(b"id\0");
        changed.extend_from_slice(&20u32.to_be_bytes());
        changed.extend_from_slice(&(-1i32).to_be_bytes());
        changed.push(0);
        changed.extend_from_slice(b"extra\0");
        changed.extend_from_slice(&25u32.to_be_bytes());
        changed.extend_from_slice(&(-1i32).to_be_bytes());

        assert_eq!(
            runtime.receive(&frame(b'R', &changed)),
            Err(RuntimeError::SchemaChange("relation_contract_mismatch"))
        );
        assert_eq!(runtime.state(), RuntimeState::CaptureSafeStopped);
        assert!(runtime.take_feedback().is_empty());
        assert_eq!(
            classify_runtime_failure(&RuntimeError::SchemaChange("relation_contract_mismatch")),
            (
                crate::failure_policy::FailureClass::Unsupported,
                crate::failure_policy::StableErrorCode::UnsupportedConfiguration,
                false
            )
        );
        let _ = std::fs::remove_file(p);
    }

    #[test]
    fn deterministic_safe_stop_shutdown_and_no_in_process_reopen() {
        let (p, mut r) = runtime(FeedbackPermit::AllowSafeBoundary { lsn: u64::MAX });
        assert!(r.receive(b"bad").is_err());
        assert_eq!(r.state(), RuntimeState::CaptureSafeStopped);
        assert!(r.receive(&keepalive(1, true)).is_ok());
        let safe_reply = r.take_feedback();
        assert_eq!(safe_reply.len(), 1);
        assert_eq!(safe_reply[0].write_lsn, 0);
        let (p2, mut r2) = runtime(FeedbackPermit::Hold);
        r2.receive(&begin(1, 0x10)).unwrap();
        assert_eq!(
            r2.graceful_shutdown(),
            Err(RuntimeError::ReconciliationRequired)
        );
        assert_eq!(r2.state(), RuntimeState::CaptureSafeStopped);
        assert_eq!(r2.unexpected_eof(), RuntimeError::UnexpectedCopyBothLoss);
        assert_eq!(r2.state(), RuntimeState::OwnershipLost);
        for x in [p, p2] {
            let _ = std::fs::remove_file(x);
        }
    }
    #[test]
    fn production_writer_persists_retry_deadline_for_successor() {
        let (p, store) = store("failure-policy");
        let service = JournalWriterService::new(store, [2, 2, 1, 1], 1).unwrap();
        let (_, contract) = relation();
        let mut runtime = CaptureRuntime::new(
            service,
            MemorySpools,
            Gate(FeedbackPermit::Hold),
            BTreeMap::from([(7, contract)]),
            Some(0x10),
        );
        runtime.enable_failure_policy("epoch-a".into(), "config-a".into());
        runtime
            .persist_capture_failure(
                crate::failure_policy::FailureClass::TransientSource,
                crate::failure_policy::StableErrorCode::TransportUnavailable,
            )
            .unwrap();
        let deadline: String = rusqlite::Connection::open(&p).unwrap().query_row(
            "SELECT next_retry_at FROM processing_failures WHERE component='capture' AND armed=1",
            [], |row| row.get(0),
        ).unwrap();
        assert!(deadline.starts_with("unix-ms:"));
        assert!(
            runtime
                .journal
                .active_capture_retry_at_ms()
                .unwrap()
                .is_some()
        );
        runtime.clear_completed_failure().unwrap();
        let armed: i64 = rusqlite::Connection::open(&p)
            .unwrap()
            .query_row(
                "SELECT armed FROM processing_failures WHERE component='capture'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(armed, 0);
        drop(runtime);
        let _ = std::fs::remove_file(p);
    }
    #[test]
    fn capture_limit_failure_retains_known_transaction_telemetry_after_restart() {
        let (p, store) = store("failure-telemetry");
        let service = JournalWriterService::new(store, [2, 2, 1, 1], 1).unwrap();
        let (rel, contract) = relation();
        let mut runtime = CaptureRuntime::new(
            service,
            LimitSpools,
            Gate(FeedbackPermit::Hold),
            BTreeMap::from([(7, contract)]),
            None,
        );
        runtime.enable_failure_policy("epoch-a".into(), "config-a".into());
        runtime.enable_capture_limits("limits-a".into(), 100, 2);
        runtime.receive(&rel).unwrap();
        runtime.receive(&begin(42, 0x10)).unwrap();
        let failure = runtime.receive(&insert(42, 7, b"value"));
        assert!(
            matches!(
                failure,
                Err(RuntimeError::SpoolLimit {
                    kind: "transaction_bytes",
                    observed: Some(101)
                })
            ),
            "{failure:?}"
        );
        runtime
            .persist_if_enabled(
                crate::failure_policy::FailureClass::Configuration,
                crate::failure_policy::StableErrorCode::ResourceLimit,
            )
            .unwrap();
        drop(runtime);
        let c = rusqlite::Connection::open(&p).unwrap();
        let telemetry: (String, String, String, u64, u64, u64, u64) = c.query_row(
            "SELECT failed_capture_epoch,failed_xid,failed_final_lsn,observed_transaction_bytes,observed_transaction_events,limit_bytes,limit_events FROM processing_failures WHERE component='capture' AND armed=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?)),
        ).unwrap();
        assert_eq!(
            telemetry,
            (
                "epoch-a".into(),
                "42".into(),
                "0000000000000010".into(),
                101,
                1,
                100,
                2
            )
        );
        let failure_id: String = c
            .query_row(
                "SELECT failure_id FROM processing_failures WHERE component='capture' AND armed=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let loaded = crate::failure_policy::load_failure(
            &c,
            &failure_id,
            crate::failure_policy::FailedBoundary::Capture {
                capture_epoch: "epoch-a".into(),
                end_lsn: "0000000000000000".into(),
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            loaded.boundary,
            crate::failure_policy::FailedBoundary::Capture {
                capture_epoch: "epoch-a".into(),
                end_lsn: "0000000000000010".into()
            }
        );
        drop(c);
        let c = rusqlite::Connection::open(&p).unwrap();
        c.execute("INSERT OR IGNORE INTO source_state(singleton,capture_epoch,source_system_id,timeline_id,database_id,slot_name,plugin,publication_fingerprint,protocol_fingerprint) VALUES(1,'epoch-a','sys','timeline','db',?1,'pgoutput','publication','protocol')",[crate::article1_capture::SLOT]).unwrap();
        c.execute("INSERT INTO source_transactions(transaction_id,capture_epoch,source_system_id,database_id,slot_name,xid,end_lsn,first_seq,last_seq,event_count,payload_checksum,state) VALUES('prior','epoch-a','sys','db',?1,'prior','0000000000000008',1,1,0,'sum','committed')",[crate::article1_capture::SLOT]).unwrap();
        c.execute("UPDATE source_state SET durable_transaction_id='prior',durable_transaction_end_lsn='0000000000000008',durable_journal_seq=1,control_revision=control_revision+1 WHERE singleton=1",[]).unwrap();
        c.execute("INSERT INTO capture_configuration_receipts(singleton,capture_epoch,runtime_fingerprint,non_limit_fingerprint,limit_fingerprint) VALUES(1,'epoch-a','runtime-a','non-limit-a','limits-a')",[]).unwrap();
        drop(c);
        let receipt = CaptureConfigurationReceipt {
            capture_epoch: "epoch-a".into(),
            runtime_fingerprint: "runtime-a".into(),
            non_limit_fingerprint: "non-limit-a".into(),
            limit_fingerprint: "limits-a".into(),
            revision: 0,
        };
        let live = crate::m2_reconcile::LiveSourceObservation {
            source_system_id: "sys".into(),
            timeline_id: "timeline".into(),
            database_id: "db".into(),
            slot_name: crate::article1_capture::SLOT.into(),
            plugin: "pgoutput".into(),
            publication_fingerprint: "publication".into(),
            protocol_fingerprint: "protocol".into(),
            slot_exists: true,
            slot_valid: true,
            invalidation_reason: None,
            wal_status: Some("reserved".into()),
            resume_wal_available: true,
            confirmed_flush_lsn: Some("0000000000000008".into()),
            restart_lsn: Some("0000000000000008".into()),
        };
        rearm_changed_capture_limit(
            &p,
            "rearm-test",
            2000,
            &receipt,
            "runtime-b",
            "limits-b",
            &live,
        )
        .unwrap();
        let _ = std::fs::remove_file(p);
    }
    #[test]
    fn disconnect_mid_transaction_persists_known_boundary_before_restart() {
        let (p, store) = store("disconnect-telemetry");
        let service = JournalWriterService::new(store, [2, 2, 1, 1], 1).unwrap();
        let (rel, contract) = relation();
        let mut runtime = CaptureRuntime::new(
            service,
            MemorySpools,
            Gate(FeedbackPermit::Hold),
            BTreeMap::from([(7, contract)]),
            None,
        );
        runtime.enable_failure_policy("epoch-a".into(), "config-a".into());
        runtime.enable_capture_limits("limits-a".into(), 1000, 5);
        runtime.receive(&rel).unwrap();
        runtime.receive(&begin(42, 0x10)).unwrap();
        runtime.receive(&insert(42, 7, b"value")).unwrap();
        assert_eq!(
            runtime.unexpected_eof(),
            RuntimeError::UnexpectedCopyBothLoss
        );
        runtime
            .persist_if_enabled(
                crate::failure_policy::FailureClass::TransientSource,
                crate::failure_policy::StableErrorCode::TransportUnavailable,
            )
            .unwrap();
        drop(runtime);
        let c = rusqlite::Connection::open(&p).unwrap();
        let (xid, lsn, bytes, events): (String, String, u64, u64) = c.query_row("SELECT failed_xid,failed_final_lsn,observed_transaction_bytes,observed_transaction_events FROM processing_failures WHERE component='capture' AND armed=1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
        assert_eq!(
            (xid.as_str(), lsn.as_str(), events),
            ("42", "0000000000000010", 1)
        );
        assert!(bytes > 0);
        drop(c);
        let _ = std::fs::remove_file(p);
    }
    #[test]
    fn failed_spool_creation_retains_decoded_begin_identity() {
        let (p, store) = store("begin-telemetry");
        let service = JournalWriterService::new(store, [2, 2, 1, 1], 1).unwrap();
        let mut runtime = CaptureRuntime::new(
            service,
            BeginFailureSpools,
            Gate(FeedbackPermit::Hold),
            BTreeMap::new(),
            None,
        );
        runtime.enable_failure_policy("epoch-a".into(), "config-a".into());
        runtime.enable_capture_limits("limits-a".into(), 100, 2);
        assert!(matches!(
            runtime.receive(&begin(42, 0x10)),
            Err(RuntimeError::SpoolLimit {
                kind: "process_memory",
                ..
            })
        ));
        runtime
            .persist_if_enabled(
                crate::failure_policy::FailureClass::Configuration,
                crate::failure_policy::StableErrorCode::ResourceLimit,
            )
            .unwrap();
        drop(runtime);
        let c = rusqlite::Connection::open(&p).unwrap();
        let telemetry: (String, String, u64, u64) = c.query_row("SELECT failed_xid,failed_final_lsn,observed_transaction_bytes,observed_transaction_events FROM processing_failures WHERE component='capture' AND armed=1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
        assert_eq!(telemetry, ("42".into(), "0000000000000010".into(), 0, 0));
        drop(c);
        let _ = std::fs::remove_file(p);
    }
    #[test]
    fn wire_limit_persists_safe_stop_and_waits_for_shutdown_without_reopening() {
        let (path, store) = store("wire-limit-safe-stop");
        let service = JournalWriterService::new(store, [2, 2, 1, 1], 1).unwrap();
        let mut runtime = CaptureRuntime::new(
            service,
            MemorySpools,
            Gate(FeedbackPermit::AllowSafeBoundary { lsn: u64::MAX }),
            BTreeMap::new(),
            None,
        );
        runtime.enable_failure_policy("epoch-a".into(), "config-a".into());
        runtime.enable_capture_limits("limits-a".into(), 1_048_576, 10);
        runtime.wire_limit_safe_stop(1_048_577).unwrap();
        assert_eq!(runtime.state(), RuntimeState::CaptureSafeStopped);
        assert!(runtime.take_feedback().is_empty());
        drop(runtime);
        let connection = rusqlite::Connection::open(&path).unwrap();
        let (class, retry): (String, String) = connection
            .query_row(
                "SELECT failure_class,retry_class FROM processing_failures WHERE component='capture' AND armed=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            (class.as_str(), retry.as_str()),
            ("configuration", "deterministic")
        );
        connection.execute("INSERT INTO source_state(singleton,capture_epoch,source_system_id,timeline_id,database_id,slot_name,plugin,publication_fingerprint,protocol_fingerprint) VALUES(1,'epoch-a','sys','timeline','db',?1,'pgoutput','publication','protocol')",[crate::article1_capture::SLOT]).unwrap();
        connection.execute("INSERT INTO capture_configuration_receipts(singleton,capture_epoch,runtime_fingerprint,non_limit_fingerprint,limit_fingerprint) VALUES(1,'epoch-a','runtime-a','non-limit-a','limits-a')",[]).unwrap();
        let fingerprints = CaptureRecoveryFingerprints {
            non_limit: "non-limit-a".into(),
            limits: "limits-b".into(),
        };
        let candidate = |runtime: &str, fingerprints: &CaptureRecoveryFingerprints| {
            changed_limit_rearm_candidate(&connection, runtime, fingerprints).unwrap()
        };
        assert!(candidate("runtime-b", &fingerprints));
        assert!(!candidate("runtime-a", &fingerprints));
        assert!(!candidate(
            "runtime-b",
            &CaptureRecoveryFingerprints {
                non_limit: "unrelated".into(),
                limits: "limits-b".into(),
            }
        ));
        assert!(!candidate(
            "runtime-b",
            &CaptureRecoveryFingerprints {
                non_limit: "non-limit-a".into(),
                limits: "limits-a".into(),
            }
        ));
        connection.execute("UPDATE processing_failures SET failed_capture_epoch='other' WHERE component='capture'",[]).unwrap();
        assert!(!candidate("runtime-b", &fingerprints));
        connection.execute("UPDATE processing_failures SET failed_capture_epoch='epoch-a',failure_class='integrity' WHERE component='capture'",[]).unwrap();
        assert!(!candidate("runtime-b", &fingerprints));
        drop(connection);
        let _ = std::fs::remove_file(path);

        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        executor.block_on(async {
            let cancellation = CancellationToken::new();
            let signal = cancellation.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(15)).await;
                signal.cancel();
            });
            let mut probes = 0;
            hold_capture_safe_stop(&cancellation, Duration::from_millis(1), || {
                probes += 1;
                true
            })
            .await
            .unwrap();
            assert!(probes > 1);

            let lost =
                hold_capture_safe_stop(&CancellationToken::new(), Duration::from_millis(1), || {
                    false
                })
                .await
                .unwrap_err();
            assert_eq!(lost.code, "M2_OWNERSHIP_LOST");
        });
    }
    #[test]
    fn archive_only_hard_pressure_does_not_safe_stop_capture() {
        let thresholds = crate::m2_pressure::PressureThresholds {
            warning: 100,
            action: 80,
            critical: 60,
            hard: 40,
            reserve: 40,
        };
        let hard = crate::m2_pressure::decide_pressure(40, thresholds).unwrap();
        let archive = RuntimePressureFilesystem {
            observation_path: PathBuf::from("archive"),
            thresholds,
            capture_critical: false,
        };
        let shared_state_archive = RuntimePressureFilesystem {
            observation_path: PathBuf::from("state"),
            thresholds,
            capture_critical: true,
        };
        assert!(!pressure_stops_capture(&hard, false));
        assert!(hard.actions.stop_new_archive_backfill);
        assert!(pressure_stops_capture(&hard, true));
        assert!(
            capture_filesystem_is_hard(
                &[archive, shared_state_archive],
                &[(40, thresholds), (40, thresholds)],
            )
            .unwrap()
        );
        assert_eq!(
            validate_pressure_role_devices(&[7, 9], &[(0, 7, true), (1, 9, false)]),
            Ok(std::collections::BTreeSet::from([0]))
        );
        assert!(validate_pressure_role_devices(&[7], &[(0, 9, true)]).is_err());
    }

    #[test]
    fn capture_reserve_breach_safe_stops_before_accepting_more_wal() {
        use std::io::Write;

        struct RemoveOnDrop(PathBuf);
        impl Drop for RemoveOnDrop {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }

        let (path, store) = store("pressure-hard-stop");
        let writer = JournalWriterService::new(store, [2, 2, 1, 1], 1).unwrap();
        let (_, relation) = relation();
        let mut runtime = CaptureRuntime::new(
            writer,
            MemorySpools,
            Gate(FeedbackPermit::AllowSafeBoundary { lsn: u64::MAX }),
            BTreeMap::from([(7, relation)]),
            None,
        );
        let free = filesystem_free_bytes(&path).unwrap();
        assert!(free > 128 << 20, "pressure fault needs 128 MiB of headroom");
        let hard = free - (16 << 20);
        let thresholds = crate::m2_pressure::PressureThresholds {
            warning: free - (8 << 20),
            action: free - (10 << 20),
            critical: free - (12 << 20),
            hard,
            reserve: hard,
        };
        runtime.enable_pressure_service(path.clone(), thresholds, "epoch-a".into(), 0);
        assert_eq!(runtime.state(), RuntimeState::Starting);
        runtime.service_pressure().unwrap();
        assert_eq!(runtime.state(), RuntimeState::Starting);

        let before_fill = filesystem_free_bytes(&path).unwrap();
        assert!(
            before_fill > hard,
            "filesystem crossed Hard before the fault"
        );
        let fill_path = path.with_extension("pressure-fill");
        let _cleanup = RemoveOnDrop(fill_path.clone());
        let mut fill = std::fs::File::create(&fill_path).unwrap();
        let chunk = vec![0u8; 1 << 20];
        let mut written = 0u64;
        let mut after_fill = before_fill;
        for _ in 0..4 {
            for _ in 0..32 {
                fill.write_all(&chunk).unwrap();
                written += chunk.len() as u64;
            }
            fill.sync_all().unwrap();
            after_fill = filesystem_free_bytes(&path).unwrap();
            if after_fill <= hard {
                break;
            }
        }
        assert!(
            after_fill <= hard,
            "bounded physical fill did not reach Hard"
        );
        runtime.service_pressure().unwrap();
        assert_eq!(runtime.state(), RuntimeState::CaptureSafeStopped);
        runtime.receive(&begin(42, 0x10)).unwrap();
        runtime.receive(&commit(0x20)).unwrap();
        assert_eq!(runtime.committed_transactions(), 0);
        assert!(runtime.take_feedback().is_empty());
        println!(
            "PRESSURE_CAPTURE_OBSERVATION {}",
            serde_json::json!({
                "before_free_bytes": before_fill,
                "after_free_bytes": after_fill,
                "hard_free_bytes": hard,
                "physical_fill_bytes": written,
                "safe_stopped": true,
                "committed_transactions": 0,
                "feedback_packets": 0,
            })
        );
        drop(runtime);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn receive_lane_is_admitted_before_frame_validation() {
        assert!(TransportReceiveLane::admit(0).is_err());
        assert!(TransportReceiveLane::admit(8).unwrap().validate(8).is_ok());
        assert_eq!(
            TransportReceiveLane::admit(8)
                .unwrap()
                .validate(9)
                .unwrap_err()
                .code,
            "M2_RECEIVE_FRAME_LIMIT"
        );
    }
    #[test]
    fn ownership_lost_hook_crosses_runtime_boundary() {
        let (_path, mut runtime) = runtime(FeedbackPermit::Hold);
        assert_eq!(runtime.ownership_lost(), RuntimeError::OwnershipLost);
    }
    #[test]
    fn persisted_retry_schedule_gates_successor_startup() {
        struct S(Option<u64>);
        impl RetrySchedule for S {
            fn next_retry_at_ms(&self) -> Option<u64> {
                self.0
            }
        }
        assert_eq!(
            reconcile_startup(&S(Some(200)), 100, true, true),
            Err(RuntimeError::RetryNotDue {
                next_retry_at_ms: 200
            })
        );
        assert_eq!(reconcile_startup(&S(Some(200)), 200, true, true), Ok(()));
        assert_eq!(
            reconcile_startup(&S(None), 200, false, true),
            Err(RuntimeError::ReconciliationRequired)
        );
    }
}
