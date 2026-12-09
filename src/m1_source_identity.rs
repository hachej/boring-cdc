//! Pure source-identity and startup-reconciliation model.
//!
//! This leaf deliberately owns no SQLite schema, source queries, or startup I/O. M2 owners
//! `boring-cdc-m2-schema` and `boring-cdc-m2-reconcile` persist and collect these facts.

use crate::m1_transition_kernel::{
    CaptureEpoch, DurableSourceBoundary, ReceivedLsn, SlotCreationFloor, SourceVersion,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::fmt;

// M0-RECONCILED: boring-cdc-d-pg-protocol
pub(crate) const SUPPORTED_SOURCE_PLUGIN: &str = "pgoutput";
// M0-RECONCILED: boring-cdc-d-pg-protocol (RECOMMENDED protocol zero sentinel).
pub const PROTOCOL_ZERO_SENTINEL: ReceivedLsn = ReceivedLsn::from_wire(0);
// M0-RECONCILED: boring-cdc-d-pg-protocol (RECOMMENDED origin policy).
pub const ORIGIN_POLICY: &str = "any";
// M0-RECONCILED: boring-cdc-d-pg-protocol (RECOMMENDED non-streamed pgoutput options).
pub const START_REPLICATION_OPTIONS: [&str; 4] = [
    "proto_version=1",
    "streaming=false",
    "two_phase=false",
    "binary=false",
];
// M0-RECONCILED: boring-cdc-d-pg-protocol (RECOMMENDED canonical lock-key domain/version).
const ADVISORY_LOCK_DOMAIN: &[u8] = b"boring-cdc/source-advisory-lock/v1";
// M0-RECONCILED: boring-cdc-d-pg-protocol (RECOMMENDED canonical protocol fingerprint domain).
const PROTOCOL_FINGERPRINT_DOMAIN: &[u8] = b"boring-cdc/pgoutput-protocol/v1";
// M0-RECONCILED: boring-cdc-d-publication (RECOMMENDED canonical publication fingerprint domain).
const PUBLICATION_FINGERPRINT_DOMAIN: &[u8] = b"boring-cdc/publication-definition/v1";
// M0-RECONCILED: boring-cdc-d-ddl (RECOMMENDED stable logical-table identity domain).
const LOGICAL_TABLE_DOMAIN: &[u8] = b"boring-cdc/logical-table/v1";
// M0-RECONCILED: boring-cdc-d-ddl (RECOMMENDED relation-schema identity domain).
const RELATION_SCHEMA_DOMAIN: &[u8] = b"boring-cdc/relation-schema/v1";
// M0-RECONCILED: boring-cdc-d-ddl (RECOMMENDED canonical physical-key hash domain).
const PHYSICAL_KEY_DOMAIN: &[u8] = b"boring-cdc/physical-key/v1";

#[derive(Clone, Copy, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Fingerprint([u8; 32]);

impl Fingerprint {
    /// Parse a persisted lowercase SHA-256 fingerprint without hashing its text again.
    pub fn from_lower_hex(value: &str) -> Option<Self> {
        if value.len() != 64
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return None;
        }
        let mut bytes = [0_u8; 32];
        for (index, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&value[index * 2..index * 2 + 2], 16).ok()?;
        }
        Some(Self(bytes))
    }

    #[must_use]
    pub fn digest(bytes: &[u8]) -> Self {
        Self(Sha256::digest(bytes).into())
    }

    fn canonical(domain: &[u8], fields: &[&[u8]]) -> Self {
        let mut hash = Sha256::new();
        hash_len_prefixed(&mut hash, domain);
        for field in fields {
            hash_len_prefixed(&mut hash, field);
        }
        Self(hash.finalize().into())
    }

    #[must_use]
    pub const fn bytes(self) -> [u8; 32] {
        self.0
    }
}

impl fmt::Debug for Fingerprint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Fingerprint(")?;
        for byte in self.0 {
            write!(formatter, "{byte:02x}")?;
        }
        formatter.write_str(")")
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SourceIdentity {
    pub system_identifier: u64,
    pub timeline: u32,
    pub database_identity: u32,
    pub slot_name: String,
    pub plugin: String,
    pub publication_fingerprint: Fingerprint,
    pub protocol_fingerprint: Fingerprint,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdentityValidationError {
    ZeroSystemIdentifier,
    ZeroTimeline,
    ZeroDatabaseIdentity,
    InvalidSlotName,
    InvalidPlugin,
    UnsupportedPlugin,
    UnsupportedProtocolFingerprint,
}

impl SourceIdentity {
    /// M0's UTF-8 catalog identity for a PostgreSQL database OID.
    #[must_use]
    pub fn event_database_identity(&self) -> String {
        event_database_identity(self.database_identity)
    }

    pub fn validate(&self) -> Result<(), IdentityValidationError> {
        if self.system_identifier == 0 {
            return Err(IdentityValidationError::ZeroSystemIdentifier);
        }
        if self.timeline == 0 {
            return Err(IdentityValidationError::ZeroTimeline);
        }
        if self.database_identity == 0 {
            return Err(IdentityValidationError::ZeroDatabaseIdentity);
        }
        if !is_pg_identifier(&self.slot_name) {
            return Err(IdentityValidationError::InvalidSlotName);
        }
        if !is_pg_identifier(&self.plugin) {
            return Err(IdentityValidationError::InvalidPlugin);
        }
        if self.plugin != SUPPORTED_SOURCE_PLUGIN {
            return Err(IdentityValidationError::UnsupportedPlugin);
        }
        if self.protocol_fingerprint != supported_protocol_fingerprint() {
            return Err(IdentityValidationError::UnsupportedProtocolFingerprint);
        }
        Ok(())
    }

    /// Deterministic signed PostgreSQL advisory-lock key over the source ownership tuple.
    #[must_use]
    pub fn advisory_lock_key(&self) -> i64 {
        let mut hash = Sha256::new();
        hash.update(ADVISORY_LOCK_DOMAIN);
        hash.update(self.system_identifier.to_be_bytes());
        hash.update(self.database_identity.to_be_bytes());
        hash.update(self.publication_fingerprint.bytes());
        hash_len_prefixed(&mut hash, self.slot_name.as_bytes());
        let bytes: [u8; 8] = hash.finalize()[..8]
            .try_into()
            .expect("fixed SHA-256 prefix");
        i64::from_be_bytes(bytes)
    }
}

fn event_database_identity(database_oid: u32) -> String {
    format!("database-oid:{database_oid}")
}

fn hash_len_prefixed(hash: &mut Sha256, value: &[u8]) {
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value);
}

/// Fingerprint of the exact owner-pending pgoutput option and origin policy set.
#[must_use]
pub fn supported_protocol_fingerprint() -> Fingerprint {
    Fingerprint::canonical(
        PROTOCOL_FINGERPRINT_DOMAIN,
        &[
            START_REPLICATION_OPTIONS[0].as_bytes(),
            START_REPLICATION_OPTIONS[1].as_bytes(),
            START_REPLICATION_OPTIONS[2].as_bytes(),
            START_REPLICATION_OPTIONS[3].as_bytes(),
            ORIGIN_POLICY.as_bytes(),
        ],
    )
}

/// Fingerprint a caller-supplied canonical publication definition under a fixed domain.
#[must_use]
pub fn publication_fingerprint(publication_name: &str, canonical_definition: &[u8]) -> Fingerprint {
    Fingerprint::canonical(
        PUBLICATION_FINGERPRINT_DOMAIN,
        &[publication_name.as_bytes(), canonical_definition],
    )
}

fn is_pg_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value.is_ascii()
        && value
            .bytes()
            .all(|byte| byte == b'_' || byte.is_ascii_lowercase() || byte.is_ascii_digit())
        && !value.as_bytes()[0].is_ascii_digit()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdentityField {
    SystemIdentifier,
    Timeline,
    DatabaseIdentity,
    SlotName,
    Plugin,
    PublicationFingerprint,
    ProtocolFingerprint,
}

fn first_identity_mismatch(local: &SourceIdentity, live: &SourceIdentity) -> Option<IdentityField> {
    if local.system_identifier != live.system_identifier {
        Some(IdentityField::SystemIdentifier)
    } else if local.timeline != live.timeline {
        Some(IdentityField::Timeline)
    } else if local.database_identity != live.database_identity {
        Some(IdentityField::DatabaseIdentity)
    } else if local.slot_name != live.slot_name {
        Some(IdentityField::SlotName)
    } else if local.plugin != live.plugin {
        Some(IdentityField::Plugin)
    } else if local.publication_fingerprint != live.publication_fingerprint {
        Some(IdentityField::PublicationFingerprint)
    } else if local.protocol_fingerprint != live.protocol_fingerprint {
        Some(IdentityField::ProtocolFingerprint)
    } else {
        None
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapProvenance {
    None,
    PreparedWithoutPersistedFloorOrSnapshot,
    NonterminalWithPersistedFloor,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FeedbackPosition {
    ProtocolZero,
    RepeatedCreationFloor(SlotCreationFloor),
    DurableTransactionEnd(ReceivedLsn),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StateValidationError {
    LocalIdentity(IdentityValidationError),
    LiveIdentity(IdentityValidationError),
    ZeroCaptureEpoch,
    PreparedBootstrapHasProgress,
    NonterminalBootstrapMissingFloor,
    FeedbackDoesNotMatchEvidence,
    DurableAheadOfReceived,
    DurableBeforeCreationFloor,
    EmptyActiveIntent,
}

#[derive(Clone, Debug)]
pub struct LocalSourceState {
    pub capture_epoch: CaptureEpoch,
    pub identity: SourceIdentity,
    pub bootstrap: BootstrapProvenance,
    pub creation_floor: Option<SlotCreationFloor>,
    pub received_lsn: Option<ReceivedLsn>,
    pub durable_transaction: Option<DurableSourceBoundary>,
    pub feedback_position: FeedbackPosition,
}

impl LocalSourceState {
    pub fn validate(&self) -> Result<(), StateValidationError> {
        self.identity
            .validate()
            .map_err(StateValidationError::LocalIdentity)?;
        if self.capture_epoch.get() == 0 {
            return Err(StateValidationError::ZeroCaptureEpoch);
        }
        if self.bootstrap == BootstrapProvenance::PreparedWithoutPersistedFloorOrSnapshot
            && (self.creation_floor.is_some() || self.durable_transaction.is_some())
        {
            return Err(StateValidationError::PreparedBootstrapHasProgress);
        }
        if self.bootstrap == BootstrapProvenance::NonterminalWithPersistedFloor
            && self.creation_floor.is_none()
        {
            return Err(StateValidationError::NonterminalBootstrapMissingFloor);
        }
        let feedback_matches = match self.feedback_position {
            FeedbackPosition::ProtocolZero => self.durable_transaction.is_none(),
            FeedbackPosition::RepeatedCreationFloor(value) => {
                self.durable_transaction.is_none() && self.creation_floor == Some(value)
            }
            FeedbackPosition::DurableTransactionEnd(value) => self
                .durable_transaction
                .is_some_and(|durable| durable.transaction_end_lsn() == value),
        };
        if !feedback_matches {
            return Err(StateValidationError::FeedbackDoesNotMatchEvidence);
        }
        if self.durable_transaction.is_some_and(|durable| {
            self.received_lsn
                .is_none_or(|received| received.get() < durable.transaction_end_lsn().get())
        }) {
            return Err(StateValidationError::DurableAheadOfReceived);
        }
        if self.durable_transaction.is_some_and(|durable| {
            self.creation_floor
                .is_some_and(|floor| durable.transaction_end_lsn().get() < floor.get())
        }) {
            return Err(StateValidationError::DurableBeforeCreationFloor);
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct LiveSourceState {
    pub identity: SourceIdentity,
    pub slot_exists: bool,
    pub slot_valid: bool,
    pub resume_wal_available: bool,
    pub confirmed_flush_lsn: Option<ReceivedLsn>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestedPosition {
    ProtocolZero,
    CreationFloor(SlotCreationFloor),
    DurableTransactionEnd(ReceivedLsn),
}

impl RequestedPosition {
    #[must_use]
    pub const fn lsn(self) -> ReceivedLsn {
        match self {
            Self::ProtocolZero => PROTOCOL_ZERO_SENTINEL,
            Self::CreationFloor(floor) => ReceivedLsn::from_wire(floor.get()),
            Self::DurableTransactionEnd(lsn) => lsn,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReseedReason {
    ServerAheadOfLocalEvidence,
    SlotInvalid,
    ResumeWalUnavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StartupDecision {
    BlockInvalidState {
        reason: StateValidationError,
    },
    BlockIdentityMismatch {
        field: IdentityField,
    },
    BootstrapAmbiguousRequiresRestart,
    RetryPreparedBootstrapSlotCreation,
    CreationFloorOnly {
        requested: RequestedPosition,
    },
    RequiresReseed {
        reason: ReseedReason,
    },
    Resume {
        requested: RequestedPosition,
        effective_restart_lsn: ReceivedLsn,
        duplicate_delivery_expected: bool,
    },
}

/// Apply the normative first-match startup table without persistence or external effects.
#[must_use]
pub fn reconcile_startup(local: &LocalSourceState, live: &LiveSourceState) -> StartupDecision {
    if let Err(reason) = local.validate() {
        return StartupDecision::BlockInvalidState { reason };
    }
    if let Some(field) = first_identity_mismatch(&local.identity, &live.identity) {
        return StartupDecision::BlockIdentityMismatch { field };
    }
    if let Err(reason) = live.identity.validate() {
        return StartupDecision::BlockInvalidState {
            reason: StateValidationError::LiveIdentity(reason),
        };
    }

    if local.bootstrap == BootstrapProvenance::PreparedWithoutPersistedFloorOrSnapshot {
        if live.slot_exists {
            return StartupDecision::BootstrapAmbiguousRequiresRestart;
        }
        return StartupDecision::RetryPreparedBootstrapSlotCreation;
    }

    if local.bootstrap == BootstrapProvenance::NonterminalWithPersistedFloor
        && local.durable_transaction.is_none()
        && live.slot_exists
        && live.slot_valid
        && live.resume_wal_available
        && live.confirmed_flush_lsn.is_none_or(|confirmed| {
            local
                .creation_floor
                .is_some_and(|floor| confirmed.get() == floor.get())
        })
    {
        return StartupDecision::CreationFloorOnly {
            requested: local.creation_floor.map_or(
                RequestedPosition::ProtocolZero,
                RequestedPosition::CreationFloor,
            ),
        };
    }

    let durable_lsn = local
        .durable_transaction
        .map(DurableSourceBoundary::transaction_end_lsn);
    let creation_floor_lsn = local
        .creation_floor
        .map(|floor| ReceivedLsn::from_wire(floor.get()));
    let greatest_local_evidence = max_lsn(creation_floor_lsn, durable_lsn);
    if live.confirmed_flush_lsn.is_some_and(|confirmed| {
        greatest_local_evidence.is_none_or(|local_lsn| confirmed.get() > local_lsn.get())
    }) {
        return StartupDecision::RequiresReseed {
            reason: ReseedReason::ServerAheadOfLocalEvidence,
        };
    }

    if !live.slot_exists || !live.slot_valid {
        return StartupDecision::RequiresReseed {
            reason: ReseedReason::SlotInvalid,
        };
    }
    if !live.resume_wal_available {
        return StartupDecision::RequiresReseed {
            reason: ReseedReason::ResumeWalUnavailable,
        };
    }

    let requested = durable_lsn.map_or(
        RequestedPosition::ProtocolZero,
        RequestedPosition::DurableTransactionEnd,
    );
    let requested_lsn = requested.lsn();
    let effective_restart_lsn = max_lsn(Some(requested_lsn), live.confirmed_flush_lsn)
        .expect("requested position is always present");
    StartupDecision::Resume {
        requested,
        effective_restart_lsn,
        duplicate_delivery_expected: live
            .confirmed_flush_lsn
            .is_some_and(|server| server.get() < requested_lsn.get()),
    }
}

/// Capability produced only by the source-identity owner's complete reconciliation table.
#[derive(Clone, Debug)]
pub struct VerifiedRetainedSlotContinuity {
    capture_epoch: CaptureEpoch,
    active_intent_id: String,
    identity: SourceIdentity,
}
impl VerifiedRetainedSlotContinuity {
    /// Match the entire persisted source identity and the active bootstrap intent. Partial
    /// publication/slot matching cannot authorize retained-slot recovery.
    #[must_use]
    pub fn matches(
        &self,
        capture_epoch: CaptureEpoch,
        active_intent_id: &str,
        expected_identity: &SourceIdentity,
    ) -> bool {
        self.capture_epoch == capture_epoch
            && self.active_intent_id == active_intent_id
            && &self.identity == expected_identity
    }
}

/// Reconcile and mint retained-slot continuity only for a fully validated resumable source and
/// the non-empty active bootstrap intent that will consume it.
pub fn verify_retained_slot_continuity(
    local: &LocalSourceState,
    live: &LiveSourceState,
    active_intent_id: &str,
) -> Result<VerifiedRetainedSlotContinuity, StartupDecision> {
    if active_intent_id.is_empty() {
        return Err(StartupDecision::BlockInvalidState {
            reason: StateValidationError::EmptyActiveIntent,
        });
    }
    let decision = reconcile_startup(local, live);
    let lost_token_continuity =
        matches!(decision, StartupDecision::BootstrapAmbiguousRequiresRestart)
            && local.validate().is_ok()
            && live.identity.validate().is_ok()
            && first_identity_mismatch(&local.identity, &live.identity).is_none()
            && live.slot_exists
            && live.slot_valid
            && live.resume_wal_available;
    if matches!(decision, StartupDecision::Resume { .. }) || lost_token_continuity {
        Ok(VerifiedRetainedSlotContinuity {
            capture_epoch: local.capture_epoch,
            active_intent_id: active_intent_id.to_owned(),
            identity: live.identity.clone(),
        })
    } else {
        Err(decision)
    }
}

fn max_lsn(left: Option<ReceivedLsn>, right: Option<ReceivedLsn>) -> Option<ReceivedLsn> {
    match (left, right) {
        (Some(left), Some(right)) => Some(if left.get() >= right.get() {
            left
        } else {
            right
        }),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecodedTransactionPosition {
    pub commit_lsn: ReceivedLsn,
    pub end_lsn: ReceivedLsn,
}

impl DecodedTransactionPosition {
    pub fn validate(self) -> Result<Self, TransactionPositionError> {
        if self.end_lsn.get() < self.commit_lsn.get() {
            Err(TransactionPositionError::EndBeforeCommit)
        } else {
            Ok(self)
        }
    }

    #[must_use]
    pub const fn source_version(
        self,
        capture_epoch: CaptureEpoch,
        transaction_id: u32,
        ordinal: u32,
    ) -> SourceVersion {
        SourceVersion::from_decoded(capture_epoch, self.commit_lsn, transaction_id, ordinal)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransactionPositionError {
    EndBeforeCommit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StandbyStatus {
    pub write_lsn: ReceivedLsn,
    pub flush_lsn: ReceivedLsn,
    pub apply_lsn: ReceivedLsn,
    pub client_timestamp_micros: i64,
    pub requested_reply: bool,
}

/// Only a validated durable transaction boundary can construct feedback progress.
#[must_use]
pub fn standby_status(
    durable: DurableSourceBoundary,
    client_timestamp_micros: i64,
    requested_reply: bool,
) -> StandbyStatus {
    let end = durable.transaction_end_lsn();
    StandbyStatus {
        write_lsn: end,
        flush_lsn: end,
        apply_lsn: end,
        client_timestamp_micros,
        requested_reply,
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct LogicalTableIdentity(Fingerprint);

impl LogicalTableIdentity {
    #[must_use]
    pub const fn fingerprint(self) -> Fingerprint {
        self.0
    }

    #[must_use]
    pub fn derive(source: &SourceIdentity, schema: &str, table: &str) -> Self {
        Self::for_database(
            source.system_identifier,
            source.database_identity,
            schema,
            table,
        )
    }

    pub(crate) fn for_database(
        system_identifier: u64,
        database_oid: u32,
        schema: &str,
        table: &str,
    ) -> Self {
        let database_identity = event_database_identity(database_oid);
        Self(Fingerprint::canonical(
            LOGICAL_TABLE_DOMAIN,
            &[
                &system_identifier.to_be_bytes(),
                database_identity.as_bytes(),
                schema.as_bytes(),
                table.as_bytes(),
            ],
        ))
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct RelationSchemaVersion {
    pub logical_table: LogicalTableIdentity,
    pub relation_id: u32,
    pub schema_fingerprint: Fingerprint,
}

impl RelationSchemaVersion {
    #[must_use]
    pub const fn fingerprint(self) -> Fingerprint {
        self.schema_fingerprint
    }

    pub fn derive(
        logical_table: LogicalTableIdentity,
        relation_id: u32,
        canonical_schema: &[u8],
    ) -> Result<Self, RelationEncodingError> {
        Self::derive_with_columns(logical_table, relation_id, canonical_schema, |_| {})
    }

    pub(crate) fn derive_with_columns<'a>(
        logical_table: LogicalTableIdentity,
        relation_id: u32,
        canonical_schema: &'a [u8],
        column: impl FnMut(CapturedColumn<'a>),
    ) -> Result<Self, RelationEncodingError> {
        if canonical_schema.len() < 44 {
            return Err(RelationEncodingError::Truncated);
        }
        let table_length =
            u64::from_be_bytes(canonical_schema[..8].try_into().expect("eight-byte slice"));
        if table_length != 32
            || canonical_schema[8..40] != logical_table.fingerprint().bytes()
            || canonical_schema[40..44] != relation_id.to_be_bytes()
        {
            return Err(RelationEncodingError::BindingMismatch);
        }
        read_relation_encoding(&canonical_schema[44..], column)?;
        Ok(Self {
            logical_table,
            relation_id,
            schema_fingerprint: Fingerprint::canonical(RELATION_SCHEMA_DOMAIN, &[canonical_schema]),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RelationEncodingError {
    Truncated,
    BindingMismatch,
    InvalidEncoding,
}

pub(crate) struct CapturedColumn<'a> {
    pub ordinal: u32,
    pub name: &'a str,
    pub type_oid: u32,
    pub nullable: bool,
}

fn read_relation_encoding<'a>(
    bytes: &'a [u8],
    mut column: impl FnMut(CapturedColumn<'a>),
) -> Result<(), RelationEncodingError> {
    struct Reader<'a> {
        bytes: &'a [u8],
    }
    impl<'a> Reader<'a> {
        fn take(&mut self, length: usize) -> Result<&'a [u8], RelationEncodingError> {
            let (head, tail) = self
                .bytes
                .split_at_checked(length)
                .ok_or(RelationEncodingError::Truncated)?;
            self.bytes = tail;
            Ok(head)
        }
        fn number(&mut self, length: usize) -> Result<u32, RelationEncodingError> {
            let mut value = 0_u32;
            for byte in self.take(length)? {
                value = (value << 8) | u32::from(*byte);
            }
            Ok(value)
        }
        fn field(&mut self) -> Result<&'a [u8], RelationEncodingError> {
            let length = u64::from_be_bytes(self.take(8)?.try_into().expect("eight-byte slice"));
            let length =
                usize::try_from(length).map_err(|_| RelationEncodingError::InvalidEncoding)?;
            self.take(length)
        }
        fn optional_hash(&mut self) -> Result<(), RelationEncodingError> {
            if !matches!(self.field()?.len(), 0 | 32) {
                return Err(RelationEncodingError::InvalidEncoding);
            }
            Ok(())
        }
        fn flag(&mut self) -> Result<(), RelationEncodingError> {
            if self.number(1)? > 1 {
                return Err(RelationEncodingError::InvalidEncoding);
            }
            Ok(())
        }
    }

    let mut reader = Reader { bytes };
    let column_count = reader.number(4)?;
    let mut previous_attnum = None;
    for _ in 0..column_count {
        let attnum = i16::from_be_bytes(reader.take(2)?.try_into().expect("two-byte slice"));
        if attnum <= 0 || previous_attnum.is_some_and(|previous| attnum <= previous) {
            return Err(RelationEncodingError::InvalidEncoding);
        }
        previous_attnum = Some(attnum);
        let ordinal = reader.number(4)?;
        let name = std::str::from_utf8(reader.field()?)
            .map_err(|_| RelationEncodingError::InvalidEncoding)?;
        let dropped = reader.number(1)?;
        if dropped > 1
            || (dropped == 1) != (ordinal == u32::MAX)
            || (dropped == 1) != name.is_empty()
        {
            return Err(RelationEncodingError::InvalidEncoding);
        }
        let type_oid = reader.number(4)?;
        reader.take(4)?; // typmod
        reader.take(4)?; // collation OID
        let nullable = match reader.number(1)? {
            0 => false,
            1 => true,
            _ => return Err(RelationEncodingError::InvalidEncoding),
        };
        for _ in 0..3 {
            reader.optional_hash()?;
        }
        if dropped == 0 {
            column(CapturedColumn {
                ordinal,
                name,
                type_oid,
                nullable,
            });
        }
    }
    if reader.number(1)? > 3 {
        return Err(RelationEncodingError::InvalidEncoding);
    }
    for _ in 0..6 {
        reader.optional_hash()?;
    }
    if reader.number(1)? > 15 {
        return Err(RelationEncodingError::InvalidEncoding);
    }
    reader.flag()?; // publication member
    for _ in 0..2 {
        reader.optional_hash()?;
    }
    if !reader.bytes.is_empty() {
        return Err(RelationEncodingError::InvalidEncoding);
    }
    Ok(())
}

/// A validated key component contains the PostgreSQL type OID and its contract-canonical bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CanonicalKeyComponent {
    type_oid: u32,
    bytes: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyEncodingError {
    Arity,
    UnsupportedType,
    PayloadWidth,
    PayloadTooLarge,
    InvalidText,
    NonCanonicalNumeric,
}

impl CanonicalKeyComponent {
    pub fn from_canonical(type_oid: u32, bytes: Vec<u8>) -> Result<Self, KeyEncodingError> {
        if bytes.len() > 1024 {
            return Err(KeyEncodingError::PayloadTooLarge);
        }
        match type_oid {
            21 if bytes.len() == 2 => {}
            23 | 1082 if bytes.len() == 4 => {}
            20 | 1114 | 1184 if bytes.len() == 8 => {}
            2950 if bytes.len() == 16 => {}
            1700 if canonical_numeric_key(&bytes) => {}
            17 => {}
            25 | 1042 | 1043 => {
                std::str::from_utf8(&bytes).map_err(|_| KeyEncodingError::InvalidText)?;
            }
            21 | 23 | 20 | 1082 | 1114 | 1184 | 2950 => {
                return Err(KeyEncodingError::PayloadWidth);
            }
            1700 => return Err(KeyEncodingError::NonCanonicalNumeric),
            _ => return Err(KeyEncodingError::UnsupportedType),
        }
        Ok(Self { type_oid, bytes })
    }

    #[must_use]
    pub const fn type_oid(&self) -> u32 {
        self.type_oid
    }

    #[must_use]
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

fn canonical_numeric_key(bytes: &[u8]) -> bool {
    if bytes.len() < 5 || !matches!(bytes[0], b'+' | b'-') {
        return false;
    }
    let exponent = i16::from_be_bytes([bytes[1], bytes[2]]);
    let digits = &bytes[4..];
    if digits.len() != usize::from(bytes[3])
        || digits.is_empty()
        || digits.len() > 100
        || !digits.iter().all(u8::is_ascii_digit)
    {
        return false;
    }
    if digits == b"0" {
        bytes[0] == b'+' && exponent == 0
    } else {
        digits[0] != b'0' && digits[digits.len() - 1] != b'0' && (-18..=18).contains(&exponent)
    }
}

pub fn canonical_key_encoding(
    components: &[CanonicalKeyComponent],
) -> Result<Vec<u8>, KeyEncodingError> {
    if !(1..=8).contains(&components.len()) {
        return Err(KeyEncodingError::Arity);
    }
    let mut encoded = vec![1, components.len() as u8];
    for component in components {
        encoded.extend(component.type_oid.to_be_bytes());
        encoded.extend((component.bytes.len() as u32).to_be_bytes());
        encoded.extend(&component.bytes);
    }
    Ok(encoded)
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct PhysicalKeyHash(Fingerprint);

impl PhysicalKeyHash {
    #[must_use]
    pub const fn bytes(self) -> [u8; 32] {
        self.0.bytes()
    }

    pub fn derive(components: &[CanonicalKeyComponent]) -> Result<Self, KeyEncodingError> {
        let encoded = canonical_key_encoding(components)?;
        Ok(Self(Fingerprint::canonical(
            PHYSICAL_KEY_DOMAIN,
            &[&encoded],
        )))
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct CanonicalRowIdentity {
    pub logical_table: LogicalTableIdentity,
    pub physical_key_hash: PhysicalKeyHash,
}

impl CanonicalRowIdentity {
    #[must_use]
    pub const fn derive(
        logical_table: LogicalTableIdentity,
        physical_key_hash: PhysicalKeyHash,
    ) -> Self {
        Self {
            logical_table,
            physical_key_hash,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::m1_transition_kernel::{JournalCursor, synthetic_durable_boundary};

    const EPOCH: CaptureEpoch = CaptureEpoch::from_store(7);

    fn int8_key(value: i64) -> CanonicalKeyComponent {
        let mut bytes = value.to_be_bytes();
        bytes[0] ^= 0x80;
        CanonicalKeyComponent::from_canonical(20, bytes.to_vec()).unwrap()
    }

    fn text_key(value: &str) -> CanonicalKeyComponent {
        CanonicalKeyComponent::from_canonical(25, value.as_bytes().to_vec()).unwrap()
    }

    fn identity() -> SourceIdentity {
        SourceIdentity {
            system_identifier: 42,
            timeline: 1,
            database_identity: 16_384,
            slot_name: "boring_cdc".into(),
            plugin: "pgoutput".into(),
            publication_fingerprint: publication_fingerprint(
                "boring_publication",
                b"public.t1:insert,update,delete,truncate",
            ),
            protocol_fingerprint: supported_protocol_fingerprint(),
        }
    }

    fn durable(transaction_end_lsn: u64) -> DurableSourceBoundary {
        let decoded = DecodedTransactionPosition {
            commit_lsn: ReceivedLsn::from_wire(transaction_end_lsn - 8),
            end_lsn: ReceivedLsn::from_wire(transaction_end_lsn),
        }
        .validate()
        .unwrap();
        synthetic_durable_boundary(decoded.end_lsn, JournalCursor::from_store(3))
    }

    fn local() -> LocalSourceState {
        LocalSourceState {
            capture_epoch: EPOCH,
            identity: identity(),
            bootstrap: BootstrapProvenance::None,
            creation_floor: None,
            received_lsn: Some(ReceivedLsn::from_wire(120)),
            durable_transaction: Some(durable(100)),
            feedback_position: FeedbackPosition::DurableTransactionEnd(ReceivedLsn::from_wire(100)),
        }
    }

    fn live() -> LiveSourceState {
        LiveSourceState {
            identity: identity(),
            slot_exists: true,
            slot_valid: true,
            resume_wal_available: true,
            confirmed_flush_lsn: Some(ReceivedLsn::from_wire(100)),
        }
    }

    #[test]
    fn identity_validation_and_lock_derivation_are_canonical() {
        let source = identity();
        assert_eq!(source.validate(), Ok(()));
        assert_eq!(source.advisory_lock_key(), identity().advisory_lock_key());
        assert_eq!(source.advisory_lock_key(), 2_303_614_348_662_131_884);
        assert_eq!(
            supported_protocol_fingerprint().bytes(),
            [
                0xcd, 0xca, 0x44, 0xde, 0x40, 0xd9, 0xd6, 0x86, 0x12, 0xee, 0x9f, 0x0e, 0x3c, 0x92,
                0x60, 0x0c, 0x47, 0xb4, 0x7c, 0xb1, 0x5a, 0xd8, 0x83, 0x0b, 0xd7, 0x92, 0x81, 0x5b,
                0x01, 0xde, 0x23, 0xee,
            ]
        );
        let mut moved_slot = identity();
        moved_slot.slot_name = "other_slot".into();
        assert_ne!(source.advisory_lock_key(), moved_slot.advisory_lock_key());
        let mut invalid = identity();
        invalid.plugin = "PGOUTPUT".into();
        assert_eq!(
            invalid.validate(),
            Err(IdentityValidationError::InvalidPlugin)
        );
    }

    #[test]
    fn matching_unsupported_plugin_fails_closed_before_startup_decisions() {
        let mut local = local();
        local.identity.plugin = "test_decoding".into();
        let observed = LiveSourceState {
            identity: local.identity.clone(),
            ..live()
        };

        assert_eq!(
            reconcile_startup(&local, &observed),
            StartupDecision::BlockInvalidState {
                reason: StateValidationError::LocalIdentity(
                    IdentityValidationError::UnsupportedPlugin
                )
            }
        );
    }

    #[test]
    fn every_identity_mismatch_blocks_before_position_rules() {
        let local = local();
        let mut variants = Vec::new();
        let mut value = identity();
        value.system_identifier += 1;
        variants.push((value, IdentityField::SystemIdentifier));
        let mut value = identity();
        value.timeline += 1;
        variants.push((value, IdentityField::Timeline));
        let mut value = identity();
        value.database_identity += 1;
        variants.push((value, IdentityField::DatabaseIdentity));
        let mut value = identity();
        value.slot_name = "moved_slot".into();
        variants.push((value, IdentityField::SlotName));
        let mut value = identity();
        value.plugin = "other".into();
        variants.push((value, IdentityField::Plugin));
        let mut value = identity();
        value.publication_fingerprint = Fingerprint::digest(b"changed");
        variants.push((value, IdentityField::PublicationFingerprint));
        let mut value = identity();
        value.protocol_fingerprint = Fingerprint::digest(b"changed");
        variants.push((value, IdentityField::ProtocolFingerprint));
        for (changed, field) in variants {
            let observed = LiveSourceState {
                identity: changed,
                confirmed_flush_lsn: Some(ReceivedLsn::from_wire(999)),
                ..live()
            };
            assert_eq!(
                reconcile_startup(&local, &observed),
                StartupDecision::BlockIdentityMismatch { field }
            );
        }
    }

    #[test]
    fn ambiguous_bootstrap_precedes_server_ahead() {
        let mut local = local();
        local.bootstrap = BootstrapProvenance::PreparedWithoutPersistedFloorOrSnapshot;
        local.creation_floor = None;
        local.durable_transaction = None;
        local.feedback_position = FeedbackPosition::ProtocolZero;
        let observed = LiveSourceState {
            confirmed_flush_lsn: Some(ReceivedLsn::from_wire(500)),
            ..live()
        };
        assert_eq!(
            reconcile_startup(&local, &observed),
            StartupDecision::BootstrapAmbiguousRequiresRestart
        );
    }

    #[test]
    fn prepared_bootstrap_without_remote_slot_retries_creation() {
        let mut local = local();
        local.bootstrap = BootstrapProvenance::PreparedWithoutPersistedFloorOrSnapshot;
        local.creation_floor = None;
        local.durable_transaction = None;
        local.feedback_position = FeedbackPosition::ProtocolZero;
        let observed = LiveSourceState {
            slot_exists: false,
            slot_valid: false,
            confirmed_flush_lsn: None,
            ..live()
        };
        assert_eq!(
            reconcile_startup(&local, &observed),
            StartupDecision::RetryPreparedBootstrapSlotCreation
        );
    }

    #[test]
    fn creation_floor_null_and_equal_are_not_durable_progress() {
        for confirmed in [None, Some(ReceivedLsn::from_wire(80))] {
            let mut local = local();
            local.bootstrap = BootstrapProvenance::NonterminalWithPersistedFloor;
            local.creation_floor = Some(SlotCreationFloor::from_server(80));
            local.durable_transaction = None;
            local.feedback_position =
                FeedbackPosition::RepeatedCreationFloor(SlotCreationFloor::from_server(80));
            let observed = LiveSourceState {
                confirmed_flush_lsn: confirmed,
                ..live()
            };
            assert_eq!(
                reconcile_startup(&local, &observed),
                StartupDecision::CreationFloorOnly {
                    requested: RequestedPosition::CreationFloor(SlotCreationFloor::from_server(80))
                }
            );
            assert!(local.durable_transaction.is_none());
            assert_eq!(local.validate(), Ok(()));
        }
    }

    #[test]
    fn creation_floor_still_requires_valid_slot_and_available_wal() {
        let mut local = local();
        local.bootstrap = BootstrapProvenance::NonterminalWithPersistedFloor;
        local.creation_floor = Some(SlotCreationFloor::from_server(80));
        local.durable_transaction = None;
        local.feedback_position =
            FeedbackPosition::RepeatedCreationFloor(SlotCreationFloor::from_server(80));
        for (slot_valid, wal, reason) in [
            (false, true, ReseedReason::SlotInvalid),
            (true, false, ReseedReason::ResumeWalUnavailable),
        ] {
            let observed = LiveSourceState {
                slot_valid,
                resume_wal_available: wal,
                confirmed_flush_lsn: None,
                ..live()
            };
            assert_eq!(
                reconcile_startup(&local, &observed),
                StartupDecision::RequiresReseed { reason }
            );
        }
    }

    #[test]
    fn server_ahead_requires_reseed_before_generic_slot_checks() {
        let observed = LiveSourceState {
            slot_valid: false,
            confirmed_flush_lsn: Some(ReceivedLsn::from_wire(101)),
            ..live()
        };
        assert_eq!(
            reconcile_startup(&local(), &observed),
            StartupDecision::RequiresReseed {
                reason: ReseedReason::ServerAheadOfLocalEvidence
            }
        );
    }

    #[test]
    fn invalid_slot_and_missing_wal_require_reseed() {
        for (slot_valid, wal, reason) in [
            (false, true, ReseedReason::SlotInvalid),
            (true, false, ReseedReason::ResumeWalUnavailable),
        ] {
            let observed = LiveSourceState {
                slot_valid,
                resume_wal_available: wal,
                ..live()
            };
            assert_eq!(
                reconcile_startup(&local(), &observed),
                StartupDecision::RequiresReseed { reason }
            );
        }
    }

    #[test]
    fn local_ahead_requests_durable_end_and_expects_duplicates() {
        let observed = LiveSourceState {
            confirmed_flush_lsn: Some(ReceivedLsn::from_wire(90)),
            ..live()
        };
        assert_eq!(
            reconcile_startup(&local(), &observed),
            StartupDecision::Resume {
                requested: RequestedPosition::DurableTransactionEnd(ReceivedLsn::from_wire(100)),
                effective_restart_lsn: ReceivedLsn::from_wire(100),
                duplicate_delivery_expected: true,
            }
        );
    }

    #[test]
    fn compatible_positions_apply_postgresql_effective_max_rule() {
        let observed = LiveSourceState {
            confirmed_flush_lsn: Some(ReceivedLsn::from_wire(100)),
            ..live()
        };
        assert_eq!(
            reconcile_startup(&local(), &observed),
            StartupDecision::Resume {
                requested: RequestedPosition::DurableTransactionEnd(ReceivedLsn::from_wire(100)),
                effective_restart_lsn: ReceivedLsn::from_wire(100),
                duplicate_delivery_expected: false,
            }
        );
        let mut empty = local();
        empty.durable_transaction = None;
        empty.feedback_position = FeedbackPosition::ProtocolZero;
        empty.received_lsn = Some(ReceivedLsn::from_wire(999));
        let observed = LiveSourceState {
            confirmed_flush_lsn: None,
            ..live()
        };
        assert_eq!(
            reconcile_startup(&empty, &observed),
            StartupDecision::Resume {
                requested: RequestedPosition::ProtocolZero,
                effective_restart_lsn: PROTOCOL_ZERO_SENTINEL,
                duplicate_delivery_expected: false,
            }
        );
    }

    #[test]
    fn invalid_local_progress_relationships_fail_closed() {
        let mut state = local();
        state.feedback_position =
            FeedbackPosition::RepeatedCreationFloor(SlotCreationFloor::from_server(80));
        assert_eq!(
            reconcile_startup(&state, &live()),
            StartupDecision::BlockInvalidState {
                reason: StateValidationError::FeedbackDoesNotMatchEvidence
            }
        );
        state.feedback_position =
            FeedbackPosition::DurableTransactionEnd(ReceivedLsn::from_wire(100));
        state.received_lsn = Some(ReceivedLsn::from_wire(99));
        assert_eq!(
            state.validate(),
            Err(StateValidationError::DurableAheadOfReceived)
        );

        let mut state = local();
        state.creation_floor = Some(SlotCreationFloor::from_server(200));
        assert_eq!(
            reconcile_startup(
                &state,
                &LiveSourceState {
                    confirmed_flush_lsn: Some(ReceivedLsn::from_wire(150)),
                    ..live()
                }
            ),
            StartupDecision::BlockInvalidState {
                reason: StateValidationError::DurableBeforeCreationFloor
            }
        );
    }

    #[test]
    fn commit_and_end_lsn_roles_remain_distinct() {
        let position = DecodedTransactionPosition {
            commit_lsn: ReceivedLsn::from_wire(120),
            end_lsn: ReceivedLsn::from_wire(128),
        }
        .validate()
        .unwrap();
        assert_eq!(
            position.source_version(EPOCH, 9, 1).commit_lsn(),
            position.commit_lsn
        );
        assert_eq!(position.end_lsn, ReceivedLsn::from_wire(128));
        assert_eq!(
            DecodedTransactionPosition {
                commit_lsn: ReceivedLsn::from_wire(129),
                end_lsn: ReceivedLsn::from_wire(128),
            }
            .validate(),
            Err(TransactionPositionError::EndBeforeCommit)
        );
    }

    #[test]
    fn feedback_uses_only_durable_transaction_end_for_all_three_positions() {
        let status = standby_status(durable(123), 77, true);
        assert_eq!(status.write_lsn, ReceivedLsn::from_wire(123));
        assert_eq!(status.flush_lsn, status.write_lsn);
        assert_eq!(status.apply_lsn, status.write_lsn);
        assert!(status.requested_reply);
    }

    #[test]
    fn source_versions_never_compare_across_capture_epochs() {
        let left = SourceVersion::from_decoded(EPOCH, ReceivedLsn::from_wire(10), 2, 3);
        let later = SourceVersion::from_decoded(EPOCH, ReceivedLsn::from_wire(11), 1, 0);
        let other_epoch = SourceVersion::from_decoded(
            CaptureEpoch::from_store(8),
            ReceivedLsn::from_wire(1),
            1,
            0,
        );
        assert_eq!(left.capture_epoch(), later.capture_epoch());
        assert_ne!(left.commit_lsn(), later.commit_lsn());
        assert_ne!(left.capture_epoch(), other_epoch.capture_epoch());
    }

    #[test]
    fn table_schema_and_row_identities_are_distinct_dimensions() {
        let table = LogicalTableIdentity::derive(&identity(), "public", "accounts");
        let contract = |relation_id: u32, columns: &[u8]| {
            let mut bytes = Vec::from(32_u64.to_be_bytes());
            bytes.extend(table.fingerprint().bytes());
            bytes.extend(relation_id.to_be_bytes());
            bytes.extend(1_u32.to_be_bytes());
            bytes.extend(1_i16.to_be_bytes());
            bytes.extend(0_u32.to_be_bytes());
            bytes.extend((columns.len() as u64).to_be_bytes());
            bytes.extend(columns);
            bytes.extend([0]);
            bytes.extend(20_u32.to_be_bytes());
            bytes.extend((-1_i32).to_be_bytes());
            bytes.extend(0_u32.to_be_bytes());
            bytes.extend([0]);
            bytes.extend_from_slice(&[0; 3 * 8]);
            bytes.extend([0]);
            bytes.extend_from_slice(&[0; 6 * 8]);
            bytes.extend([0, 0]);
            bytes.extend_from_slice(&[0; 2 * 8]);
            bytes
        };
        let schema_v1 =
            RelationSchemaVersion::derive(table, 12, &contract(12, b"id:int8,name:text")).unwrap();
        let schema_v2 = RelationSchemaVersion::derive(
            table,
            13,
            &contract(13, b"id:int8,name:text,email:text"),
        )
        .unwrap();
        let key = PhysicalKeyHash::derive(&[int8_key(42), text_key("tenant-a")]).unwrap();
        let row = CanonicalRowIdentity::derive(table, key);
        assert_ne!(schema_v1, schema_v2);
        assert_eq!(row.logical_table, schema_v2.logical_table);
        assert_ne!(
            key,
            PhysicalKeyHash::derive(&[text_key("tenant-a"), int8_key(42)]).unwrap()
        );
    }

    #[test]
    fn relation_fingerprint_matches_m0_binary_contract_vector() {
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../fixtures/m0/event-format/golden-vectors.json"
        ))
        .unwrap();
        let relation = &vectors["identity_primitives"]["relation_fingerprint"];
        let mut source = identity();
        source.system_identifier =
            vectors["identity_primitives"]["logical_table"]["input"]["system_identifier"]
                .as_u64()
                .unwrap();
        let table = LogicalTableIdentity::derive(&source, "public", "orders");
        let relation_id = relation["input"]["relation_id"].as_u64().unwrap() as u32;
        let canonical = include_bytes!("../tests/fixtures/m1_ordering/relation-contract.bin");
        let version = RelationSchemaVersion::derive(table, relation_id, canonical).unwrap();
        let actual: String = version
            .fingerprint()
            .bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(actual, relation["expected_sha256"].as_str().unwrap());
        assert_eq!(
            RelationSchemaVersion::derive(table, relation_id + 1, canonical),
            Err(RelationEncodingError::BindingMismatch)
        );
        assert_eq!(
            RelationSchemaVersion::derive(table, relation_id, &canonical[..40]),
            Err(RelationEncodingError::Truncated)
        );
        let mut malformed = canonical.to_vec();
        malformed.push(0);
        assert_eq!(
            RelationSchemaVersion::derive(table, relation_id, &malformed),
            Err(RelationEncodingError::InvalidEncoding)
        );
    }

    #[test]
    fn physical_key_matches_m0_key_change_vector() {
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../fixtures/m0/event-format/golden-vectors.json"
        ))
        .unwrap();
        let case = vectors["vectors"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["fixture_id"] == "SCN-M0-EVENT-KEY-CHANGE-ORDER")
            .unwrap();
        let event = &case["events"][0];
        assert_eq!(event["canonical_key"][0]["kind"], "int64");
        assert_eq!(event["canonical_key"][0]["type_oid"], 20);
        let value = event["canonical_key"][0]["value"].as_i64().unwrap();
        let component = int8_key(value);
        let encoded = canonical_key_encoding(std::slice::from_ref(&component)).unwrap();
        assert_eq!(&encoded[..10], &[1, 1, 0, 0, 0, 20, 0, 0, 0, 8]);
        assert_eq!(encoded[10], value.to_be_bytes()[0] ^ 0x80);
        let actual: String = PhysicalKeyHash::derive(&[component])
            .unwrap()
            .bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(actual, event["key_hash"].as_str().unwrap());
    }

    #[test]
    fn every_admitted_key_type_uses_the_same_oid_length_payload_frame() {
        let cases: [(u32, &[u8]); 12] = [
            (21, &[0x80, 0x01]),
            (23, &[0x80, 0, 0, 1]),
            (20, &[0x80, 0, 0, 0, 0, 0, 0, 1]),
            (1700, b"+\0\0\x01\x31"),
            (2950, &[1; 16]),
            (1082, &[0; 4]),
            (1114, &[0; 8]),
            (1184, &[0; 8]),
            (25, b"text"),
            (1043, b"varchar"),
            (1042, b"bpchar "),
            (17, &[0, 255]),
        ];
        for (oid, payload) in cases {
            let key = CanonicalKeyComponent::from_canonical(oid, payload.to_vec()).unwrap();
            let mut expected = vec![1, 1];
            expected.extend(oid.to_be_bytes());
            expected.extend((payload.len() as u32).to_be_bytes());
            expected.extend(payload);
            assert_eq!(canonical_key_encoding(&[key]).unwrap(), expected);
        }
    }

    #[test]
    fn key_component_validation_rejects_noncanonical_values() {
        for (oid, width) in [
            (21, 2),
            (23, 4),
            (20, 8),
            (1082, 4),
            (1114, 8),
            (1184, 8),
            (2950, 16),
        ] {
            assert!(CanonicalKeyComponent::from_canonical(oid, vec![0; width]).is_ok());
            assert_eq!(
                CanonicalKeyComponent::from_canonical(oid, vec![0; width - 1]),
                Err(KeyEncodingError::PayloadWidth)
            );
        }
        for oid in [17, 25, 1042, 1043] {
            assert!(CanonicalKeyComponent::from_canonical(oid, Vec::new()).is_ok());
        }
        assert_eq!(
            CanonicalKeyComponent::from_canonical(16, vec![1]),
            Err(KeyEncodingError::UnsupportedType)
        );
        assert_eq!(
            CanonicalKeyComponent::from_canonical(25, vec![0xff]),
            Err(KeyEncodingError::InvalidText)
        );
        assert_eq!(
            CanonicalKeyComponent::from_canonical(17, vec![0; 1025]),
            Err(KeyEncodingError::PayloadTooLarge)
        );
        assert!(CanonicalKeyComponent::from_canonical(1700, b"+\0\0\x01\x30".to_vec()).is_ok());
        assert_eq!(
            CanonicalKeyComponent::from_canonical(1700, b"-\0\0\x01\x30".to_vec()),
            Err(KeyEncodingError::NonCanonicalNumeric)
        );
    }

    #[test]
    fn source_identity_case_inventory_is_complete() {
        let inventory: serde_json::Value =
            serde_json::from_str(include_str!("../contracts/m1/source-identity-cases.json"))
                .unwrap();
        assert_eq!(inventory["owner_bead"], "boring-cdc-m1-source-identity");
        assert_eq!(inventory["evidence_tier"], "leaf");
        assert_eq!(inventory["cases"].as_array().unwrap().len(), 16);
        let ids: std::collections::BTreeSet<_> = inventory["cases"]
            .as_array()
            .unwrap()
            .iter()
            .map(|case| case["scenario_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids.len(), 16);
        assert!(
            ids.iter()
                .all(|id| id.starts_with("SCN-M1-SOURCE-IDENTITY-"))
        );
    }
}
