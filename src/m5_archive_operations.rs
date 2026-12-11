//! Live-owner commands for the initial JSONL archive lineage.
use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::m1_cli_contract::{
    ActionPlan, BoundRevision, CliEnvelope, Confirmation, ConfirmationPolicy, MutationTerminal,
    MutationTrace, OperatorWireRequest, OperatorWireResponse,
};
use crate::m2_destination_rearm::{digest, owner_is_current, timestamp};
use crate::m2_journal::JournalError;
use crate::m2_schema::WriterConnection;
use crate::m5_archive_loop::{ArchiveProfile, Binding, DESTINATION, error_code};
use crate::m5_clickhouse_loop::{random_u64, unix_ms};

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
enum Action {
    Attach(String),
    Pause,
    Resume,
    Detach,
}

impl Action {
    fn from_argv(argv: &[String]) -> Option<Self> {
        if argv.get(2).map(String::as_str) != Some(DESTINATION) {
            return None;
        }
        match (argv.first()?.as_str(), argv.get(1)?.as_str()) {
            ("archive", "attach") => argv
                .windows(2)
                .find(|pair| pair[0] == "--from-anchor")
                .map(|pair| Self::Attach(pair[1].clone())),
            ("destination", "pause") => Some(Self::Pause),
            ("destination", "resume") => Some(Self::Resume),
            ("destination", "detach") => Some(Self::Detach),
            _ => None,
        }
    }

    fn command(&self) -> &'static str {
        match self {
            Self::Attach(_) => "CMD-ARCHIVE-ATTACH",
            Self::Pause => "CMD-DESTINATION-PAUSE",
            Self::Resume => "CMD-DESTINATION-RESUME",
            Self::Detach => "CMD-DESTINATION-DETACH",
        }
    }

    fn description(&self) -> &'static str {
        match self {
            Self::Attach(_) => {
                "Pin a retained baseline and start archive delivery from this anchor"
            }
            Self::Pause => "Pause archive delivery and keep its journal pin",
            Self::Resume => "Resume the paused archive from its existing checkpoint",
            Self::Detach => "Fence archive delivery and release its journal pin",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
struct Target {
    action: Action,
    binding: Binding,
    fingerprint: String,
    revision: u64,
    checkpoint: Option<u64>,
}

fn inspect(
    profile: &ArchiveProfile,
    db: &Connection,
    action: Action,
    now: u64,
) -> Result<Target, JournalError> {
    let existing: Option<(String, String, u64, Option<u64>)> = db
        .query_row(
            "SELECT j.binding,j.state,j.revision,c.journal_seq
         FROM archive_replay_jobs j JOIN destinations d USING(destination_id)
         LEFT JOIN destination_checkpoints c USING(destination_id)
         WHERE j.destination_id=?1 AND d.configuration_fingerprint=?2",
            params![DESTINATION, profile.fingerprint],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let (binding, revision, checkpoint) = if let Action::Attach(anchor) = &action {
        // Check the requested range even for a detached lineage, so an expired
        // anchor reports the history problem explicitly.
        let binding = profile.inspect_attach(db, Some(anchor), now)?;
        if existing.is_some() {
            return Err(JournalError::Conflict("M5_ARCHIVE_DESTINATION_EXISTS"));
        }
        (binding, 0, None)
    } else {
        let (encoded, state, revision, checkpoint) = existing.ok_or(JournalError::Unavailable(
            "M5_ARCHIVE_DESTINATION_UNAVAILABLE",
        ))?;
        match (&action, state.as_str()) {
            (Action::Pause, "attached") | (Action::Resume | Action::Detach, "paused") => (),
            _ => return Err(JournalError::Conflict("M5_ARCHIVE_STATE_INCOMPATIBLE")),
        }
        let binding = crate::m5_archive_loop::load_binding(db, &encoded)?;
        (
            binding,
            revision,
            if action == Action::Detach {
                checkpoint
            } else {
                None
            },
        )
    };
    Ok(Target {
        action,
        binding,
        fingerprint: profile.fingerprint.clone(),
        revision,
        checkpoint,
    })
}

fn mutate(
    profile: &ArchiveProfile,
    tx: &Transaction<'_>,
    target: &Target,
) -> Result<(), JournalError> {
    let next = match target.action {
        Action::Attach(_) => return profile.register(tx, &target.binding),
        Action::Pause => "paused",
        Action::Resume => "attached",
        Action::Detach => "detached",
    };
    let changed = tx.execute(
        "UPDATE archive_replay_jobs SET state=?1,revision=revision+1 WHERE generation_id=?2 AND revision=?3",
        params![next,target.binding.generation_id,target.revision],
    )?;
    if changed != 1 {
        return Err(JournalError::Conflict("M5_ARCHIVE_PLAN_STALE"));
    }
    if target.action == Action::Detach {
        tx.execute(
            "UPDATE destination_generation_leases SET state='fenced',revision=revision+1
                    WHERE destination_id=?1 AND state='held'",
            [DESTINATION],
        )?;
        tx.execute(
            "UPDATE archive_segment_intents SET state='failed' WHERE generation_id=?1
                    AND state IN ('selected','writing')",
            [&target.binding.generation_id],
        )?;
    }
    Ok(())
}

pub fn routes(db: &WriterConnection, request: &OperatorWireRequest) -> bool {
    match request {
        OperatorWireRequest::Invoke { argv, .. } => Action::from_argv(argv).is_some(),
        OperatorWireRequest::Apply { request_id, .. } => db
            .connection()
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM operator_command_requests
                           WHERE request_id=?1 AND immutable_intent_id LIKE 'archive:%')",
                [request_id],
                |r| r.get(0),
            )
            .unwrap_or(false),
        _ => false,
    }
}

fn wire_error(code: &str) -> OperatorWireResponse {
    let message = match code {
        "M5_ARCHIVE_REPLAY_WINDOW_EXPIRED"
        | "M5_ARCHIVE_JOURNAL_GAP"
        | "M5_ARCHIVE_ANCHOR_UNAVAILABLE"
        | "M5_ARCHIVE_ANCHOR_SCHEMA_INCOMPATIBLE" => {
            "no compatible retained baseline; initialize and bootstrap a fresh state, slot and archive root"
        }
        _ => "archive operation unavailable or stale",
    };
    OperatorWireResponse::Error {
        schema_version: 1,
        code: code.into(),
        message: message.into(),
    }
}

fn token_prefix(argv: &[String]) -> String {
    let verb = argv.get(1).map_or("", String::as_str);
    let anchor = argv
        .windows(2)
        .find(|pair| pair[0] == "--from-anchor")
        .map_or("", |pair| pair[1].as_str());
    digest(format!("archive:{verb}:{DESTINATION}:{anchor}").as_bytes())
}

pub fn confirmation_prefix(argv: &[String]) -> Option<String> {
    Action::from_argv(argv).map(|_| token_prefix(argv))
}

fn confirm_argv(action: &Action) -> Vec<String> {
    match action {
        Action::Attach(anchor) => vec![
            "archive".into(),
            "attach".into(),
            DESTINATION.into(),
            "--from-anchor".into(),
            anchor.clone(),
            "--confirm".into(),
        ],
        action => vec![
            "destination".into(),
            action
                .command()
                .rsplit('-')
                .next()
                .unwrap_or("")
                .to_ascii_lowercase(),
            DESTINATION.into(),
            "--confirm".into(),
        ],
    }
}

fn token_value(
    action: &Action,
    request_id: &str,
    payload_digest: &str,
    plan_digest: &str,
    nonce: &str,
) -> String {
    format!(
        "{}.{request_id}.{payload_digest}.{plan_digest}.{}",
        token_prefix(&confirm_argv(action)),
        digest(format!("{nonce}:{plan_digest}").as_bytes())
    )
}

pub fn handle(
    owner: &mut WriterConnection,
    run_id: &str,
    profile: Option<&ArchiveProfile>,
    request: OperatorWireRequest,
) -> OperatorWireResponse {
    let Some(profile) = profile else {
        return wire_error("M5_ARCHIVE_JSONL_CONFIG_REQUIRED");
    };
    if !owner_is_current(owner, run_id) {
        return wire_error("M5_ARCHIVE_OWNER_STALE");
    }
    let Ok(now) = unix_ms() else {
        return wire_error("M5_ARCHIVE_CLOCK_UNAVAILABLE");
    };
    let result = match request {
        OperatorWireRequest::Invoke {
            expected_run_id,
            argv,
            ..
        } if expected_run_id == run_id => dry_run(owner, run_id, profile, argv, now),
        OperatorWireRequest::Apply {
            expected_run_id,
            request_id,
            canonical_payload_digest,
            plan_digest,
            confirm_token,
            ..
        } if expected_run_id == run_id => apply(
            owner,
            run_id,
            profile,
            request_id,
            canonical_payload_digest,
            plan_digest,
            confirm_token,
            now,
        ),
        _ => Err(JournalError::Conflict("M5_ARCHIVE_OWNER_STALE")),
    };
    result.unwrap_or_else(|error| wire_error(error_code(&error)))
}

fn dry_run(
    owner: &mut WriterConnection,
    run_id: &str,
    profile: &ArchiveProfile,
    argv: Vec<String>,
    now: u64,
) -> Result<OperatorWireResponse, JournalError> {
    let invalid = || JournalError::Invalid("M5_ARCHIVE_PLAN_INVALID");
    let action = Action::from_argv(&argv)
        .filter(|_| argv.iter().any(|arg| arg == "--dry-run"))
        .ok_or_else(invalid)?;
    let target = inspect(profile, owner.connection(), action, now)?;
    let expires_at = timestamp(now.saturating_add(300_000)).ok_or_else(invalid)?;
    let nonce = format!(
        "{:016x}{:016x}{:016x}",
        random_u64().map_err(JournalError::Unavailable)?,
        random_u64().map_err(JournalError::Unavailable)?,
        random_u64().map_err(JournalError::Unavailable)?
    );
    let payload = serde_json::to_vec(&target).map_err(|_| invalid())?;
    let payload_digest = digest(&payload);
    let request_id = digest(format!("archive:{nonce}:{payload_digest}").as_bytes());
    let plan_digest = digest(format!("{request_id}:{payload_digest}:{run_id}").as_bytes());
    let intent = format!("archive:{request_id}");
    let peer = format!("uid:{}", unsafe { libc::geteuid() });
    owner.connection().execute(
        "INSERT INTO operator_command_requests(request_id,dry_run_nonce,canonical_payload,payload_digest,run_id,
         peer_identity,state,observation_revision,control_revision,expires_at,plan_digest,immutable_intent_id)
         VALUES(?1,?2,?3,?4,?5,?6,'accepted',?7,?7,?8,?9,?10)",
        params![request_id,nonce,payload,payload_digest,run_id,peer,target.revision,expires_at,plan_digest,intent],
    )?;
    let continuity = if target.action == Action::Detach {
        "Eligible unconsumed history may be reclaimed after detaching. A fresh bootstrap may be required."
    } else {
        "The source cursor and any existing archive checkpoint stay at their current boundaries."
    };
    let token = token_value(
        &target.action,
        &request_id,
        &payload_digest,
        &plan_digest,
        &nonce,
    );
    let plan = ActionPlan {
        schema_version: 1,
        plan_id: request_id.clone(),
        plan_digest,
        request_id,
        canonical_payload_digest: payload_digest.clone(),
        command_id: target.action.command().into(),
        observed_snapshot_id: payload_digest,
        observed_state_revision: target.revision,
        bound_control_revisions: vec![BoundRevision {
            name: "archive_attachment_revision".into(),
            value: target.revision.to_string(),
            owner_bead: "boring-cdc-m5-ops-cli".into(),
        }],
        bound_fingerprints: BTreeMap::from([("archive".into(), target.fingerprint)]),
        preconditions: vec!["Live capture owner and unchanged archive attachment".into()],
        current_predicates: vec!["Same capture epoch and anchor".into()],
        intended_transitions: vec![target.action.description().into()],
        immutable_intents: vec![intent],
        external_effects: vec![],
        resource_consequences: vec![target.action.description().into()],
        continuity_consequences: vec![continuity.into()],
        affected_objects: vec![format!("destination:{DESTINATION}")],
        allowed_remaining_actions: vec![],
        rollback_boundary: "The confirmation commits one archive attachment transition.".into(),
        expected_postconditions: vec![target.action.description().into()],
        evidence_requirements: vec![
            "Durable attachment and request result in the ownership store".into(),
        ],
        confirmation: ConfirmationPolicy {
            kind: Confirmation::DryRunThenConfirm,
            expires_at: Some(expires_at.clone()),
            canonical_argv: confirm_argv(&target.action),
            confirm_token: Some(token),
        },
        expires_at,
        extensions: BTreeMap::from([
            ("anchor_id".into(), json!(target.binding.anchor)),
            ("anchor_start_seq".into(), json!(target.binding.start)),
            (
                "snapshot_end_seq".into(),
                json!(target.binding.snapshot_last),
            ),
            ("checkpoint".into(), json!(target.checkpoint)),
        ]),
    };
    Ok(OperatorWireResponse::Plan {
        schema_version: 1,
        plan,
    })
}

struct SavedRequest {
    nonce: String,
    payload: Vec<u8>,
    expires: String,
    state: String,
    digest: String,
    result: Option<Vec<u8>>,
}

#[allow(clippy::too_many_arguments)]
fn apply(
    owner: &mut WriterConnection,
    run_id: &str,
    profile: &ArchiveProfile,
    request_id: String,
    payload_digest: String,
    plan_digest: String,
    supplied_token: String,
    now: u64,
) -> Result<OperatorWireResponse, JournalError> {
    let invalid = || JournalError::Conflict("M5_ARCHIVE_CONFIRMATION_INVALID");
    let row = owner.connection().query_row(
        "SELECT dry_run_nonce,canonical_payload,expires_at,state,payload_digest,result FROM operator_command_requests
         WHERE request_id=?1 AND run_id=?2 AND plan_digest=?3 AND peer_identity=?4 AND immutable_intent_id=?5",
        params![request_id,run_id,plan_digest,format!("uid:{}",unsafe {libc::geteuid()}),format!("archive:{request_id}")],
        |r| Ok(SavedRequest {nonce:r.get(0)?,payload:r.get(1)?,expires:r.get(2)?,state:r.get(3)?,digest:r.get(4)?,result:r.get(5)?}),
    ).optional()?;
    let SavedRequest {
        nonce,
        payload,
        expires,
        state,
        digest: stored_digest,
        result: saved_result,
    } = row.ok_or_else(invalid)?;
    let target: Target = serde_json::from_slice(&payload).map_err(|_| invalid())?;
    if digest(&payload) != payload_digest
        || stored_digest != payload_digest
        || token_value(
            &target.action,
            &request_id,
            &payload_digest,
            &plan_digest,
            &nonce,
        ) != supplied_token
    {
        return Err(invalid());
    }
    if state == "completed" {
        let result = saved_result
            .and_then(|body| serde_json::from_slice(&body).ok())
            .ok_or_else(invalid)?;
        return Ok(OperatorWireResponse::Result {
            schema_version: 1,
            result,
        });
    }
    if state != "accepted" || timestamp(now).is_none_or(|current| current > expires) {
        return Err(invalid());
    }
    let tx = owner.connection_mut().transaction()?;
    if inspect(profile, &tx, target.action.clone(), now)? != target {
        return Err(JournalError::Conflict("M5_ARCHIVE_PLAN_STALE"));
    }
    mutate(profile, &tx, &target)?;
    let data = json!({"destination_id":DESTINATION,"anchor_id":target.binding.anchor,
        "attachment_revision":target.revision+1,"anchor_start_seq":target.binding.start,
        "previous_checkpoint":target.checkpoint});
    let evidence_digest = digest(&serde_json::to_vec(&data).map_err(|_| invalid())?);
    let result = CliEnvelope {
        schema_version: 1,
        command: target.action.command().into(),
        outcome: "success".into(),
        code: match target.action {
            Action::Attach(_) => "M5_ARCHIVE_ATTACHED",
            Action::Pause => "M5_ARCHIVE_PAUSED",
            Action::Resume => "M5_ARCHIVE_RESUMED",
            Action::Detach => "M5_ARCHIVE_DETACHED",
        }
        .into(),
        message: target.action.description().into(),
        request_id: Some(request_id.clone()),
        run_id: Some(run_id.into()),
        capture_epoch: Some(target.binding.epoch),
        condition: None,
        runbook_id: None,
        data,
        warnings: vec![],
        next_commands: vec![],
        plan_digest: Some(plan_digest.clone()),
        postcondition_evidence_digest: Some(evidence_digest.clone()),
        mutation_trace: Some(MutationTrace {
            before_snapshot_id: payload_digest,
            plan_digest,
            immutable_intent_id: format!("archive:{request_id}"),
            external_effect_evidence_digest: None,
            terminal: MutationTerminal::AfterSnapshot {
                after_snapshot_id: evidence_digest,
            },
        }),
    };
    let bytes = serde_json::to_vec(&result).map_err(|_| invalid())?;
    let changed = tx.execute(
        "UPDATE operator_command_requests SET state='completed',result=?1,
      postcondition_evidence_digest=?2,request_revision=request_revision+1
      WHERE request_id=?3 AND state='accepted' AND run_id=?4",
        params![
            bytes,
            result.postcondition_evidence_digest,
            request_id,
            run_id
        ],
    )?;
    if changed != 1 {
        return Err(invalid());
    }
    tx.commit()?;
    Ok(OperatorWireResponse::Result {
        schema_version: 1,
        result,
    })
}
