use boring_cdc::article1_capture::{CaptureConfig, CaptureFailure, capture_jsonl};
use boring_cdc::m1_cli_contract::{
    CLI_SCHEMA_VERSION, CliEnvelope, Condition, ExitCode, MutationTerminal, MutationTrace,
    NextCommand, OperatorWireRequest, OperatorWireResponse, SystemSnapshot, command_help,
    encode_operator_request_frame, error_envelope, parse, root_help, unavailable,
};
use boring_cdc::m1_config::{LoadPurpose, ProcessEnvironment, load_str_for};
use boring_cdc::m1_preflight::{
    CheckStatus, PreflightObservation, envelope, evaluate_untrusted, input_failure,
};
use boring_cdc::m2_capture_runtime::{acquire_production_ownership, run_loaded_config};
use boring_cdc::m2_fault_status::{
    M2SystemSnapshot, prometheus_metrics, snapshot as status_snapshot,
};
use boring_cdc::m2_init_recovery::{complete_plan, consume_plan, execute_confirmed, issue_plan};
use boring_cdc::m2_journal::journal_inspect_event;
use boring_cdc::m2_operator_requests::{
    ResultLookup, ResultLookupError, StoredResult, lookup_result_readonly,
};
use boring_cdc::m2_operator_socket::OperatorSocket;
use boring_cdc::m2_reconcile::{journal_report, recover_report};
use boring_cdc::m2_status_listener::{StatusListener, server_tls_config};
use boring_cdc::m5_archive_loop::ArchiveProfile;
use boring_cdc::{m5_archive_operations, m5_archive_reader};
use pg_walstream::CancellationToken;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

const REQUEST_LIMIT_BYTES: u64 = 1_048_576;
const RESPONSE_LIMIT_BYTES: u64 = 4_194_304;
const READ_TIMEOUT_SECONDS: u64 = 10;
const WRITE_TIMEOUT_SECONDS: u64 = 30;
const CONFIRMATION_EXPIRY_SECONDS: u64 = 300;
const RETRY_BASE_MILLISECONDS: u64 = 250;
const RETRY_CAP_SECONDS: u64 = 30;
const RETRY_MAX_ATTEMPTS: u16 = 10;
const SQLITE_BUSY_TIMEOUT_MILLISECONDS: u64 = 5_000;
const SQLITE_MAX_READERS: u16 = 16;
const SLOT_WAL_CAP_BYTES: u64 = 68_719_476_736;
const WAL_REACTION_RESERVE_SECONDS: u64 = 120;
const READINESS_TIMEOUT_SECONDS: u64 = 120;
const OWNERSHIP_TAKEOVER_SECONDS: u64 = 90;
const ARTICLE1_CONFIG_PATH: &str = "config/article1-reader.toml";
const ARTICLE1_CONFIG_LIMIT_BYTES: u64 = 16_384;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Article1ReaderConfig {
    schema_version: u32,
    dsn_env: String,
    stop_after_commits: usize,
}

#[derive(Clone, Copy)]
struct ReaderFailure {
    code: &'static str,
    message: &'static str,
    exit: ExitCode,
}

impl ReaderFailure {
    fn unavailable(code: &'static str, message: &'static str) -> Self {
        Self {
            code,
            message,
            exit: ExitCode::Unavailable,
        }
    }
}

fn load_article1_config() -> Result<CaptureConfig, ReaderFailure> {
    let file = std::fs::File::open(ARTICLE1_CONFIG_PATH).map_err(|_| {
        ReaderFailure::unavailable(
            "ARTICLE1_CONFIG_UNAVAILABLE",
            "reader configuration is unavailable",
        )
    })?;
    let metadata = file.metadata().map_err(|_| {
        ReaderFailure::unavailable(
            "ARTICLE1_CONFIG_UNAVAILABLE",
            "reader configuration is unavailable",
        )
    })?;
    if !metadata.is_file() || metadata.len() > ARTICLE1_CONFIG_LIMIT_BYTES {
        return Err(ReaderFailure::unavailable(
            "ARTICLE1_CONFIG_INVALID",
            "reader configuration is invalid",
        ));
    }
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(ARTICLE1_CONFIG_LIMIT_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| {
            ReaderFailure::unavailable(
                "ARTICLE1_CONFIG_UNAVAILABLE",
                "reader configuration is unavailable",
            )
        })?;
    if bytes.len() as u64 > ARTICLE1_CONFIG_LIMIT_BYTES {
        return Err(ReaderFailure::unavailable(
            "ARTICLE1_CONFIG_INVALID",
            "reader configuration is invalid",
        ));
    }
    let text = String::from_utf8(bytes).map_err(|_| {
        ReaderFailure::unavailable("ARTICLE1_CONFIG_INVALID", "reader configuration is invalid")
    })?;
    let reader: Article1ReaderConfig = toml::from_str(&text).map_err(|_| {
        ReaderFailure::unavailable("ARTICLE1_CONFIG_INVALID", "reader configuration is invalid")
    })?;
    if reader.schema_version != 1
        || reader.dsn_env != "BORING_CDC_ARTICLE1_DSN"
        || reader.stop_after_commits != 1
    {
        return Err(ReaderFailure::unavailable(
            "ARTICLE1_CONFIG_INVALID",
            "reader configuration is invalid",
        ));
    }
    let dsn = std::env::var(&reader.dsn_env).map_err(|_| {
        ReaderFailure::unavailable(
            "ARTICLE1_DSN_UNAVAILABLE",
            "reader source credential is unavailable",
        )
    })?;
    CaptureConfig::article1(dsn, reader.stop_after_commits)
        .map_err(|error| ReaderFailure::unavailable(error.code, "reader configuration is invalid"))
}

#[cfg(unix)]
static ARTICLE1_SIGNAL_RECEIVED: AtomicBool = AtomicBool::new(false);

#[cfg(unix)]
type SignalHandler = extern "C" fn(i32);

#[cfg(unix)]
unsafe extern "C" {
    fn signal(number: i32, handler: SignalHandler) -> SignalHandler;
}

#[cfg(unix)]
extern "C" fn article1_signal_handler(_: i32) {
    ARTICLE1_SIGNAL_RECEIVED.store(true, Ordering::Relaxed);
}

fn cancellation_for_signals() -> CancellationToken {
    #[cfg(unix)]
    {
        ARTICLE1_SIGNAL_RECEIVED.store(false, Ordering::Relaxed);
        // `signal` installs a handler that performs only an async-signal-safe atomic store.
        unsafe {
            signal(2, article1_signal_handler);
            signal(15, article1_signal_handler);
        }
    }
    CancellationToken::new()
}

#[cfg(unix)]
fn signal_received() -> bool {
    ARTICLE1_SIGNAL_RECEIVED.load(Ordering::Relaxed)
}

#[cfg(not(unix))]
fn signal_received() -> bool {
    false
}

fn capture_article1(
    config: CaptureConfig,
    cancellation: CancellationToken,
) -> Result<(), ReaderFailure> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|_| {
            ReaderFailure::unavailable(
                "ARTICLE1_RUNTIME_UNAVAILABLE",
                "reader runtime is unavailable",
            )
        })?;
    let mut stdout = io::stdout().lock();
    let mut broken_pipe = false;
    let result = runtime.block_on(capture_jsonl(&config, &cancellation, |line| {
        if let Err(error) = writeln!(stdout, "{line}").and_then(|_| stdout.flush()) {
            broken_pipe = error.kind() == io::ErrorKind::BrokenPipe;
            return Err(CaptureFailure {
                boundary: "output",
                code: "ARTICLE1_STDOUT_FAILED",
            });
        }
        Ok(())
    }));
    match result {
        Ok(_) => Ok(()),
        Err(_) if broken_pipe || cancellation.is_cancelled() => Ok(()),
        Err(error) => Err(ReaderFailure {
            code: error.code,
            message: "reader capture failed",
            exit: if error.boundary == "protocol" {
                ExitCode::Integrity
            } else {
                ExitCode::Unavailable
            },
        }),
    }
}

fn run_m2(bootstrap: bool) -> Result<(), ReaderFailure> {
    let text = std::fs::read_to_string("boring-cdc.toml").map_err(|_| {
        ReaderFailure::unavailable(
            "M2_CONFIG_UNAVAILABLE",
            "runtime configuration is unavailable",
        )
    })?;
    let config = load_str_for(&text, &ProcessEnvironment, LoadPurpose::Run)
        .map_err(|e| ReaderFailure::unavailable(e.code, "runtime configuration is invalid"))?;
    let mut random = [0u8; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut source| source.read_exact(&mut random))
        .map_err(|_| {
            ReaderFailure::unavailable("M2_RUN_ID_UNAVAILABLE", "run identity unavailable")
        })?;
    let run_id = format!(
        "production-{}",
        random
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    );
    let mut ownership = acquire_production_ownership(&config, &run_id)
        .map_err(|e| ReaderFailure::unavailable(e.code, "capture ownership unavailable"))?;
    let journal_path = std::path::PathBuf::from(&config.public().storage.sqlite_path);
    let owner_run_id = run_id.clone();
    let (destination_writer, destination_inbox) = boring_cdc::m5_clickhouse_loop::writer_channel();
    let operator_writer = destination_writer.clone();
    let archive_profile = ArchiveProfile::from_config(&config);
    let _operator_socket =
        OperatorSocket::start(&config.public().operator, move |request| match request {
            request @ (OperatorWireRequest::Invoke { .. } | OperatorWireRequest::Apply { .. }) => {
                operator_mutation_dispatch(
                    &operator_writer,
                    &owner_run_id,
                    archive_profile.clone(),
                    request,
                )
            }
            request => operator_result_dispatch(&journal_path, &owner_run_id, request),
        })
        .map_err(|code| ReaderFailure::unavailable(code, "operator socket unavailable"))?;
    let status_address = config
        .public()
        .observability
        .status_listen_addr
        .parse()
        .map_err(|_| ReaderFailure::unavailable("M2_STATUS_BIND_FAILED", "invalid status bind"))?;
    let status_tls = if config.public().observability.tls {
        let (cert, key, client_ca) = config.status_tls_material().ok_or_else(|| {
            ReaderFailure::unavailable(
                "M2_STATUS_TLS_MATERIAL_INVALID",
                "status TLS material unavailable",
            )
        })?;
        Some(
            server_tls_config(cert, key, client_ca)
                .map_err(|code| ReaderFailure::unavailable(code, "status TLS material invalid"))?,
        )
    } else {
        None
    };
    let _status_listener = StatusListener::start(status_address, status_tls.clone(), || {
        serde_json::to_vec(&status_command().map_err(|_| ())?).map_err(|_| ())
    })
    .map_err(|code| ReaderFailure::unavailable(code, "status listener unavailable"))?;
    let metrics_address = config
        .public()
        .observability
        .prometheus_listen_addr
        .parse()
        .map_err(|_| ReaderFailure::unavailable("M2_STATUS_BIND_FAILED", "invalid metrics bind"))?;
    let _metrics_listener = StatusListener::start_metrics(metrics_address, status_tls, || {
        Ok(prometheus_metrics(&fresh_status_report().map_err(|_| ())?).into_bytes())
    })
    .map_err(|code| ReaderFailure::unavailable(code, "metrics listener unavailable"))?;
    let cancellation = cancellation_for_signals();
    let signal_cancellation = cancellation.clone();
    thread::spawn(move || {
        while !signal_received() {
            thread::sleep(Duration::from_millis(25));
        }
        signal_cancellation.cancel();
    });
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|_| {
            ReaderFailure::unavailable("M2_RUNTIME_UNAVAILABLE", "capture runtime is unavailable")
        })?;
    runtime
        .block_on(run_loaded_config(
            &config,
            &cancellation,
            &mut ownership,
            destination_writer,
            destination_inbox,
            bootstrap,
        ))
        .map_err(|e| ReaderFailure::unavailable(e.code, "capture runtime failed"))
}

fn operator_error(code: &str, message: &str) -> OperatorWireResponse {
    OperatorWireResponse::Error {
        schema_version: 1,
        code: code.into(),
        message: message.into(),
    }
}

fn operator_mutation_dispatch(
    writer: &boring_cdc::m5_clickhouse_loop::DestinationWriterClient,
    current_run_id: &str,
    archive_profile: Option<ArchiveProfile>,
    request: OperatorWireRequest,
) -> OperatorWireResponse {
    let run_id = current_run_id.to_owned();
    writer
        .service_destination(Duration::from_secs(5), move |owner| {
            if m5_archive_operations::routes(owner, &request) {
                Ok(m5_archive_operations::handle(
                    owner,
                    &run_id,
                    archive_profile.as_ref(),
                    request,
                ))
            } else {
                Ok(boring_cdc::m2_destination_rearm::handle(
                    owner, &run_id, request,
                ))
            }
        })
        .unwrap_or_else(|_| {
            operator_error(
                "M2_OPERATOR_OWNER_UNAVAILABLE",
                "operator owner is unavailable",
            )
        })
}

fn destination_owner_command(parsed: &boring_cdc::m1_cli_contract::ParsedCommand) {
    let report = match fresh_status_report() {
        Ok(report) => report,
        Err(error) => {
            eprintln!("{}: {}", error.code, error.message);
            std::process::exit(error.exit as i32);
        }
    };
    let Some(run_id) = report.run_id else {
        eprintln!("M2_OPERATOR_OWNER_UNAVAILABLE: operator owner is unavailable");
        std::process::exit(ExitCode::Unavailable as i32);
    };
    let config_text = std::fs::read_to_string("boring-cdc.toml").unwrap_or_default();
    let config = match load_str_for(&config_text, &ProcessEnvironment, LoadPurpose::Status) {
        Ok(config) => config,
        Err(_) => {
            eprintln!("M2_STATUS_CONFIG_UNAVAILABLE: status configuration is unavailable");
            std::process::exit(ExitCode::Unavailable as i32);
        }
    };
    let request = if parsed.argv.iter().any(|part| part == "--dry-run") {
        OperatorWireRequest::Invoke {
            schema_version: 1,
            expected_run_id: run_id,
            argv: parsed.argv.clone(),
        }
    } else {
        let Some(token) = parsed
            .argv
            .iter()
            .position(|part| part == "--confirm-token")
            .and_then(|index| parsed.argv.get(index + 1))
        else {
            eprintln!("CLI_ARGUMENT_VALUE_REQUIRED: confirmation token required");
            std::process::exit(ExitCode::Invalid as i32);
        };
        let parts: Vec<_> = token.split('.').collect();
        let target_digest = m5_archive_operations::confirmation_prefix(&parsed.argv)
            .unwrap_or_else(|| format!("sha256:{:x}", Sha256::digest(parsed.argv[2].as_bytes())));
        if parts.len() != 5
            || parts.iter().any(|part| !part.starts_with("sha256:"))
            || parts[0] != target_digest
        {
            eprintln!("CLI_INVALID_CONFIRMATION: confirmation token is invalid");
            std::process::exit(ExitCode::Invalid as i32);
        }
        OperatorWireRequest::Apply {
            schema_version: 1,
            expected_run_id: run_id,
            request_id: parts[1].into(),
            canonical_payload_digest: parts[2].into(),
            plan_digest: parts[3].into(),
            confirm_token: token.clone(),
        }
    };
    let response = (|| -> Result<OperatorWireResponse, ()> {
        let root = std::env::current_dir().map_err(|_| ())?;
        let path = root.join(&config.public().operator.socket_path);
        let mut stream = UnixStream::connect(path).map_err(|_| ())?;
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .map_err(|_| ())?;
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .map_err(|_| ())?;
        let limit =
            usize::try_from(config.public().operator.max_request_bytes.0).map_err(|_| ())?;
        let frame = encode_operator_request_frame(&request, limit).map_err(|_| ())?;
        stream.write_all(&frame).map_err(|_| ())?;
        stream.shutdown(std::net::Shutdown::Write).map_err(|_| ())?;
        let mut prefix = [0u8; 4];
        stream.read_exact(&mut prefix).map_err(|_| ())?;
        let size = u32::from_be_bytes(prefix) as usize;
        let max = usize::try_from(config.public().operator.max_response_bytes.0).map_err(|_| ())?;
        if size == 0 || size > max {
            return Err(());
        }
        let mut body = vec![0u8; size];
        stream.read_exact(&mut body).map_err(|_| ())?;
        serde_json::from_slice(&body).map_err(|_| ())
    })();
    match response {
        Ok(OperatorWireResponse::Plan { plan, .. }) => {
            if parsed.json {
                println!("{}", serde_json::to_string(&plan).expect("plan"));
            } else {
                println!(
                    "destination plan: {}\nconfirm token: {}",
                    plan.plan_id,
                    plan.confirmation.confirm_token.as_deref().unwrap_or("")
                );
            }
        }
        Ok(OperatorWireResponse::Result { result, .. }) => {
            if parsed.json {
                println!("{}", serde_json::to_string(&result).expect("result"));
            } else {
                println!("{}: {}", result.code, result.message);
            }
        }
        Ok(OperatorWireResponse::Error { code, message, .. }) => {
            eprintln!("{code}: {message}");
            std::process::exit(ExitCode::Unavailable as i32);
        }
        Err(()) => {
            eprintln!("M2_OPERATOR_OWNER_UNAVAILABLE: operator owner is unavailable");
            std::process::exit(ExitCode::Unavailable as i32);
        }
    }
}

fn operator_result_dispatch(
    journal_path: &std::path::Path,
    current_run_id: &str,
    request: OperatorWireRequest,
) -> OperatorWireResponse {
    let OperatorWireRequest::Result {
        expected_run_id,
        request_id,
        canonical_payload_digest,
        ..
    } = request
    else {
        return operator_error(
            "CLI_OPERATOR_COMMAND_NOT_ROUTABLE",
            "operator command is unavailable",
        );
    };
    let mut time = std::mem::MaybeUninit::<libc::timespec>::uninit();
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, time.as_mut_ptr()) } != 0 {
        return operator_error(
            "M2_OPERATOR_CLOCK_UNAVAILABLE",
            "operator result is unavailable",
        );
    }
    let time = unsafe { time.assume_init() };
    let now = u64::try_from(time.tv_sec)
        .ok()
        .and_then(|seconds| seconds.checked_mul(1000))
        .and_then(|millis| {
            u64::try_from(time.tv_nsec / 1_000_000)
                .ok()
                .and_then(|fraction| millis.checked_add(fraction))
        });
    let Some(now) = now else {
        return operator_error(
            "M2_OPERATOR_CLOCK_UNAVAILABLE",
            "operator result is unavailable",
        );
    };
    let peer_identity = format!("uid:{}", unsafe { libc::geteuid() });
    match lookup_result_readonly(
        journal_path,
        ResultLookup {
            current_run_id,
            connection_generation: 1,
            expected_run_id: &expected_run_id,
            request_id: &request_id,
            canonical_payload_digest: &canonical_payload_digest,
            peer_identity: &peer_identity,
            now_mono_ms: now,
        },
    ) {
        Ok(StoredResult::Terminal(result)) => OperatorWireResponse::Result {
            schema_version: 1,
            result: *result,
        },
        Ok(StoredResult::Pending) => {
            operator_error("CLI_OPERATOR_RESULT_PENDING", "operator result is pending")
        }
        Ok(StoredResult::AbortedByRestart) => OperatorWireResponse::Result {
            schema_version: 1,
            result: CliEnvelope {
                schema_version: 1,
                command: "operator result".into(),
                outcome: "aborted_by_restart".into(),
                code: "M2_OPERATOR_ABORTED_BY_RESTART".into(),
                message: "operator request was aborted by restart".into(),
                request_id: Some(request_id),
                run_id: Some(expected_run_id),
                capture_epoch: None,
                condition: None,
                runbook_id: None,
                data: serde_json::Value::Null,
                warnings: Vec::new(),
                next_commands: Vec::new(),
                plan_digest: None,
                postcondition_evidence_digest: None,
                mutation_trace: None,
            },
        },
        Err(ResultLookupError::Stale) => {
            operator_error("M2_OPERATOR_RESULT_STALE", "operator result is unavailable")
        }
        Err(ResultLookupError::Corrupt | ResultLookupError::Store) => operator_error(
            "M2_OPERATOR_RESULT_UNAVAILABLE",
            "operator result is unavailable",
        ),
    }
}

fn run_article1() -> Result<(), ReaderFailure> {
    let config = load_article1_config()?;
    let cancellation = cancellation_for_signals();
    let worker_cancellation = cancellation.clone();
    let (sender, receiver) = mpsc::sync_channel(1);
    thread::Builder::new()
        .name("article1-capture".into())
        .spawn(move || {
            let _ = sender.send(capture_article1(config, worker_cancellation));
        })
        .map_err(|_| {
            ReaderFailure::unavailable(
                "ARTICLE1_RUNTIME_UNAVAILABLE",
                "reader runtime is unavailable",
            )
        })?;
    loop {
        if signal_received() {
            cancellation.cancel();
            // Do not join potentially blocked synchronous connection setup. Process exit
            // terminates this stdout-only provisional reader without publishing feedback.
            return Ok(());
        }
        match receiver.recv_timeout(Duration::from_millis(25)) {
            Ok(result) => return result,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err(ReaderFailure::unavailable(
                    "ARTICLE1_RUNTIME_UNAVAILABLE",
                    "reader runtime is unavailable",
                ));
            }
        }
    }
}

fn scaffold_check() -> io::Result<()> {
    let mut out = io::stdout().lock();
    writeln!(
        out,
        "{{\"schema_version\":\"scaffold-check/v1\",\"status\":\"ready\",\"topology\":\"one-binary\",\"request_limit_bytes\":{REQUEST_LIMIT_BYTES},\"response_limit_bytes\":{RESPONSE_LIMIT_BYTES},\"read_timeout_seconds\":{READ_TIMEOUT_SECONDS},\"write_timeout_seconds\":{WRITE_TIMEOUT_SECONDS},\"confirmation_expiry_seconds\":{CONFIRMATION_EXPIRY_SECONDS},\"retry_base_milliseconds\":{RETRY_BASE_MILLISECONDS},\"retry_cap_seconds\":{RETRY_CAP_SECONDS},\"retry_max_attempts\":{RETRY_MAX_ATTEMPTS},\"sqlite_busy_timeout_milliseconds\":{SQLITE_BUSY_TIMEOUT_MILLISECONDS},\"sqlite_max_readers\":{SQLITE_MAX_READERS},\"slot_wal_cap_bytes\":{SLOT_WAL_CAP_BYTES},\"wal_reaction_reserve_seconds\":{WAL_REACTION_RESERVE_SECONDS},\"readiness_timeout_seconds\":{READINESS_TIMEOUT_SECONDS},\"ownership_takeover_seconds\":{OWNERSHIP_TAKEOVER_SECONDS}}}"
    )
}

fn serve() -> ! {
    loop {
        thread::sleep(Duration::from_secs(60));
    }
}

fn write_stdout(bytes: &[u8]) -> Result<(), ()> {
    let mut out = io::stdout().lock();
    out.write_all(bytes)
        .and_then(|_| out.flush())
        .map_err(|_| ())
}

fn archive_reader_command(
    parsed: &boring_cdc::m1_cli_contract::ParsedCommand,
) -> Result<(CliEnvelope, ExitCode), ReaderFailure> {
    let unavailable = || {
        ReaderFailure::unavailable(
            "M5_ARCHIVE_CONFIG_UNAVAILABLE",
            "JSONL archive configuration is unavailable",
        )
    };
    let text = std::fs::read_to_string("boring-cdc.toml").map_err(|_| unavailable())?;
    let config =
        load_str_for(&text, &ProcessEnvironment, LoadPurpose::Status).map_err(|_| unavailable())?;
    let profile = ArchiveProfile::from_config(&config).ok_or_else(unavailable)?;
    let value = |flag: &str| {
        parsed
            .argv
            .windows(2)
            .find(|pair| pair[0] == flag)
            .map(|pair| pair[1].as_str())
    };
    let invalid = || ReaderFailure {
        code: "M5_ARCHIVE_ARGUMENT_INVALID",
        message: "archive argument is invalid",
        exit: ExitCode::Invalid,
    };
    let fence = value("--selector-fence")
        .and_then(|v| v.parse().ok())
        .ok_or_else(invalid)?;
    let archive =
        m5_archive_reader::reconstruct(&profile, &parsed.argv[2], fence).map_err(|error| {
            match error {
                boring_cdc::m2_jsonl::ArchiveError::Invalid(_) => invalid(),
                boring_cdc::m2_jsonl::ArchiveError::Blocked(_)
                | boring_cdc::m2_jsonl::ArchiveError::Json(_) => ReaderFailure {
                    code: "M5_ARCHIVE_INTEGRITY_FAILED",
                    message: "published archive cannot be verified",
                    exit: ExitCode::Integrity,
                },
                _ => ReaderFailure::unavailable(
                    "M5_ARCHIVE_UNAVAILABLE",
                    "no readable committed archive exists",
                ),
            }
        })?;
    let mut data = serde_json::json!({"checkpoint":archive.checkpoint,"generation":archive.generation,
        "selector_fence":archive.selector_fence,"snapshot_rows":archive.snapshot_rows,
        "journal_events":archive.journal_events,"duplicate_events":0,"rows":archive.rows.len()});
    let matches = if let Some(path) = value("--oracle-manifest") {
        let file = std::fs::File::open(path).map_err(|_| invalid())?;
        let limit = config.public().limits.process_memory_bytes.0 / 2;
        if file.metadata().map_err(|_| invalid())?.len() > limit {
            return Err(invalid());
        }
        let oracle = serde_json::from_reader(file.take(limit + 1)).map_err(|_| invalid())?;
        let compared = archive.verify(&oracle).map_err(|_| invalid())?;
        data["verification"] = serde_json::to_value(&compared).expect("verification serializes");
        compared.matches
    } else {
        use std::os::unix::fs::OpenOptionsExt;
        let path = value("--output").ok_or_else(invalid)?;
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .map_err(|_| {
                ReaderFailure::unavailable(
                    "M5_ARCHIVE_OUTPUT_UNAVAILABLE",
                    "reconstruction output cannot be created exclusively",
                )
            })?;
        let rows: Vec<_> = archive.rows.into_values().collect();
        serde_json::to_writer(&file, &rows).map_err(|_| {
            ReaderFailure::unavailable("M5_ARCHIVE_OUTPUT_FAILED", "reconstruction output failed")
        })?;
        true
    };
    Ok((
        CliEnvelope {
            schema_version: CLI_SCHEMA_VERSION,
            command: parsed.spec.id.into(),
            outcome: if matches { "success" } else { "failed" }.into(),
            code: if matches {
                "M5_ARCHIVE_READ_OK"
            } else {
                "M5_ARCHIVE_ORACLE_MISMATCH"
            }
            .into(),
            message: if matches {
                "archive checkpoint read complete"
            } else {
                "archive differs from PostgreSQL oracle"
            }
            .into(),
            capture_epoch: Some(archive.capture_epoch),
            data,
            request_id: None,
            run_id: None,
            condition: None,
            runbook_id: None,
            warnings: vec![],
            next_commands: vec![],
            plan_digest: None,
            postcondition_evidence_digest: None,
            mutation_trace: None,
        },
        if matches {
            ExitCode::Success
        } else {
            ExitCode::Integrity
        },
    ))
}

fn read_only_journal_command(
    parsed: &boring_cdc::m1_cli_contract::ParsedCommand,
) -> Result<CliEnvelope, ReaderFailure> {
    let text = std::fs::read_to_string("boring-cdc.toml").map_err(|_| {
        ReaderFailure::unavailable(
            "JOURNAL_CONFIG_UNAVAILABLE",
            "journal configuration is unavailable",
        )
    })?;
    let config = load_str_for(&text, &ProcessEnvironment, LoadPurpose::Status).map_err(|_| {
        ReaderFailure::unavailable("JOURNAL_CONFIG_INVALID", "journal configuration is invalid")
    })?;
    let path = std::path::Path::new(&config.public().storage.sqlite_path);
    let data = match parsed.spec.id {
        "CMD-JOURNAL-VERIFY" => {
            serde_json::to_value(journal_report(path).map_err(|_| ReaderFailure {
                code: "JOURNAL_INTEGRITY_FAILED",
                message: "journal integrity verification failed",
                exit: ExitCode::Integrity,
            })?)
            .expect("serializable journal report")
        }
        "CMD-RECOVER-INSPECT" => {
            serde_json::to_value(recover_report(path).map_err(|_| ReaderFailure {
                code: "RECOVERY_STATE_UNAVAILABLE",
                message: "recovery state is unavailable",
                exit: ExitCode::Integrity,
            })?)
            .expect("serializable recovery report")
        }
        "CMD-JOURNAL-INSPECT" => {
            let event_id = parsed
                .argv
                .windows(2)
                .find(|w| w[0] == "--event-id")
                .map(|w| w[1].as_str());
            if let Some(event_id) = event_id {
                match journal_inspect_event(path, event_id, Duration::from_secs(30)).map_err(
                    |_| ReaderFailure {
                        code: "JOURNAL_INSPECTION_FAILED",
                        message: "journal inspection failed",
                        exit: ExitCode::Integrity,
                    },
                )? {
                    Some(item) => {
                        serde_json::json!({"event_id":item.event_id,"transaction_id":item.transaction_id,"journal_seq":item.journal_seq,"transaction_boundary":{"first_seq":item.transaction_boundary.0,"last_seq":item.transaction_boundary.1},"payload_hash":item.payload_hash,"durable_end_lsn":item.durable_end_lsn})
                    }
                    None => serde_json::Value::Null,
                }
            } else {
                serde_json::to_value(journal_report(path).map_err(|_| ReaderFailure {
                    code: "JOURNAL_INTEGRITY_FAILED",
                    message: "journal integrity verification failed",
                    exit: ExitCode::Integrity,
                })?)
                .expect("serializable journal report")
            }
        }
        _ => unreachable!("read-only journal handler called for unrelated command"),
    };
    Ok(CliEnvelope {
        schema_version: CLI_SCHEMA_VERSION,
        command: parsed.spec.id.into(),
        outcome: "success".into(),
        code: "OK".into(),
        message: "read-only journal state inspected".into(),
        request_id: None,
        run_id: None,
        capture_epoch: None,
        condition: None,
        runbook_id: None,
        data,
        warnings: vec![],
        next_commands: vec![],
        plan_digest: None,
        postcondition_evidence_digest: None,
        mutation_trace: None,
    })
}
fn load_status_config() -> Result<boring_cdc::m1_config::LoadedConfig, ReaderFailure> {
    let text = std::fs::read_to_string("boring-cdc.toml").map_err(|_| {
        ReaderFailure::unavailable(
            "M2_STATUS_CONFIG_UNAVAILABLE",
            "status configuration is unavailable",
        )
    })?;
    load_str_for(&text, &ProcessEnvironment, LoadPurpose::Status)
        .map_err(|e| ReaderFailure::unavailable(e.code, "status configuration is invalid"))
}

fn fresh_status_report() -> Result<M2SystemSnapshot, ReaderFailure> {
    fresh_status_report_for(&load_status_config()?)
}

fn fresh_status_report_for(
    config: &boring_cdc::m1_config::LoadedConfig,
) -> Result<M2SystemSnapshot, ReaderFailure> {
    status_snapshot(
        std::path::Path::new(&config.public().storage.sqlite_path),
        &config.fingerprints().runtime,
        std::time::SystemTime::now(),
    )
    .map_err(|_| ReaderFailure {
        code: "M2_STATUS_UNAVAILABLE",
        message: "fresh status evidence is unavailable",
        exit: ExitCode::Unavailable,
    })
}

fn status_command() -> Result<CliEnvelope, ReaderFailure> {
    let config = load_status_config()?;
    let report = fresh_status_report_for(&config)?;
    let mut extensions = std::collections::BTreeMap::new();
    extensions.insert(
        "overall_health".into(),
        serde_json::json!(report.overall_health),
    );
    extensions.insert("failures".into(), serde_json::json!(report.failures));
    extensions.insert(
        "control_revisions".into(),
        serde_json::json!(report.control_revisions),
    );
    extensions.insert(
        "condition_details".into(),
        serde_json::json!(report.conditions),
    );
    extensions.insert(
        "action_causality".into(),
        serde_json::json!(report.action_causality),
    );
    if let Some(backfill) = boring_cdc::m3_live_run::status_extension(std::path::Path::new(
        &config.public().storage.sqlite_path,
    ))
    .map_err(|_| {
        ReaderFailure::unavailable("M3_STATUS_UNAVAILABLE", "backfill progress unavailable")
    })? {
        extensions.insert("backfill".into(), backfill);
    }
    let canonical = SystemSnapshot {
        schema_version: 1,
        snapshot_id: report.snapshot_id.clone(),
        state_revision: report.state_revision,
        observed_at: report.observed_at.clone(),
        fresh_until: report.fresh_until.clone(),
        freshness: report.freshness.clone(),
        source_identity: report.source_identity_fingerprint.clone(),
        capture_epoch: report.capture_epoch.clone(),
        run_id: report.run_id.clone(),
        ownership: report.ownership.clone(),
        fingerprints: std::collections::BTreeMap::from([(
            "configuration".into(),
            report.configuration_fingerprint.clone(),
        )]),
        durability_boundaries: report.boundaries.clone(),
        budgets: report.budgets.clone(),
        destinations: report.destinations.clone(),
        conditions: report
            .conditions
            .iter()
            .map(|c| Condition {
                code: c.condition_id.clone(),
                severity: c.severity.clone(),
                runbook_id: c.runbook_id.clone(),
                evidence_digest: c.evidence_digest.clone(),
            })
            .collect(),
        blocked_by: report.blocked_by.clone(),
        allowed_actions: report.allowed_actions.clone(),
        next_commands: report
            .next_commands
            .iter()
            .filter_map(|v| serde_json::from_value(v.clone()).ok())
            .collect(),
        evidence_digest: report.evidence_digest.clone(),
        extensions,
    };
    Ok(CliEnvelope {
        schema_version: CLI_SCHEMA_VERSION,
        command: "CMD-STATUS".into(),
        outcome: "success".into(),
        code: "OK".into(),
        message: "fresh read-only system snapshot".into(),
        request_id: None,
        run_id: report.run_id,
        capture_epoch: report.capture_epoch,
        condition: Some(report.overall_health),
        runbook_id: None,
        data: serde_json::to_value(canonical).expect("status snapshot"),
        warnings: vec![],
        next_commands: vec![],
        plan_digest: None,
        postcondition_evidence_digest: None,
        mutation_trace: None,
    })
}

fn init_command(
    parsed: &boring_cdc::m1_cli_contract::ParsedCommand,
) -> Result<CliEnvelope, ReaderFailure> {
    let text = std::fs::read_to_string("boring-cdc.toml").map_err(|_| {
        ReaderFailure::unavailable(
            "M2_INIT_CONFIG_UNAVAILABLE",
            "init configuration is unavailable",
        )
    })?;
    let confirmed = parsed.argv.iter().any(|v| v == "--confirm");
    // Confirmation is authorized against public configuration before the admin secret is loaded.
    let config = load_str_for(&text, &ProcessEnvironment, LoadPurpose::Status)
        .map_err(|e| ReaderFailure::unavailable(e.code, "init configuration is invalid"))?;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| ReaderFailure::unavailable("M2_INIT_CLOCK_INVALID", "init clock is invalid"))?
        .as_millis() as u64;
    let store = std::path::PathBuf::from(&config.public().storage.sqlite_path);
    if !confirmed {
        let (plan_digest, token) = issue_plan(&store, &config.fingerprints().runtime, now_ms)
            .map_err(|e| ReaderFailure {
                code: e.code,
                message: "init dry-run could not be issued",
                exit: ExitCode::SafetyBlocked,
            })?;
        return Ok(CliEnvelope {
            schema_version: CLI_SCHEMA_VERSION,
            command: parsed.spec.id.into(),
            outcome: "dry_run".into(),
            code: "M2_INIT_CONFIRMATION_REQUIRED".into(),
            message: "init plan is ready for confirmation".into(),
            request_id: Some(plan_digest.clone()),
            run_id: None,
            capture_epoch: None,
            condition: None,
            runbook_id: None,
            data: serde_json::json!({"effects":["initialize_sqlite","prepare_source_publication_and_control_relations","persist_source_identity"],"creates_logical_slot":false,"confirm_token":token}),
            warnings: vec![],
            next_commands: vec![NextCommand {
                command_id: "CMD-INIT".into(),
                argv: vec![
                    "init".into(),
                    "--confirm".into(),
                    "--confirm-token".into(),
                    token.clone(),
                    "--json".into(),
                ],
            }],
            plan_digest: Some(plan_digest),
            postcondition_evidence_digest: None,
            mutation_trace: None,
        });
    }
    let supplied = parsed
        .argv
        .windows(2)
        .find(|w| w[0] == "--confirm-token")
        .map(|w| w[1].as_str());
    let supplied = supplied.ok_or(ReaderFailure {
        code: "M2_INIT_CONFIRMATION_INVALID",
        message: "init confirmation is invalid or stale",
        exit: ExitCode::SafetyBlocked,
    })?;
    let execution = consume_plan(&store, &config.fingerprints().runtime, supplied, now_ms)
        .map_err(|e| ReaderFailure {
            code: e.code,
            message: "init confirmation is invalid, stale, or ambiguous",
            exit: ExitCode::SafetyBlocked,
        })?;
    let plan_digest = execution.plan_digest.clone();
    drop(config);
    let config =
        load_str_for(&text, &ProcessEnvironment, LoadPurpose::PostgresAdmin).map_err(|e| {
            ReaderFailure::unavailable(e.code, "init administration configuration is invalid")
        })?;
    let admin = config.administration_dsn().ok_or_else(|| {
        ReaderFailure::unavailable(
            "M2_INIT_ADMIN_UNAVAILABLE",
            "administration credential is unavailable",
        )
    })?;
    let run_id = format!("init-{}", &plan_digest[..16]);
    let receipt = execute_confirmed(&config, admin, &run_id).map_err(|e| ReaderFailure {
        code: e.code,
        message: "init failed closed at a verified boundary",
        exit: if e.boundary == "ownership" {
            ExitCode::SafetyBlocked
        } else {
            ExitCode::Integrity
        },
    })?;
    drop(config); // immediately volatile-zeroizes the request-scoped administration DSN
    complete_plan(execution, &store).map_err(|e| ReaderFailure {
        code: e.code,
        message: "init completion could not be made durable",
        exit: ExitCode::Integrity,
    })?;
    let evidence_digest = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&receipt).expect("init receipt"))
    );
    Ok(CliEnvelope {
        schema_version: CLI_SCHEMA_VERSION,
        command: parsed.spec.id.into(),
        outcome: "success".into(),
        code: "OK".into(),
        message: "source and local state initialized".into(),
        request_id: Some(plan_digest.clone()),
        run_id: Some(run_id),
        capture_epoch: None,
        condition: None,
        runbook_id: None,
        data: serde_json::to_value(receipt).expect("init receipt"),
        warnings: vec![],
        next_commands: vec![],
        plan_digest: Some(plan_digest.clone()),
        postcondition_evidence_digest: Some(evidence_digest.clone()),
        mutation_trace: Some(MutationTrace {
            before_snapshot_id: format!("init-before:{}", &plan_digest[..16]),
            plan_digest: plan_digest.clone(),
            immutable_intent_id: plan_digest.clone(),
            external_effect_evidence_digest: Some(evidence_digest),
            terminal: MutationTerminal::AfterSnapshot {
                after_snapshot_id: format!("init-after:{}", &plan_digest[..16]),
            },
        }),
    })
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    match argv.as_slice() {
        [command] if command == "scaffold-check" => {
            if scaffold_check().is_err() {
                std::process::exit(75);
            }
            return;
        }
        [command] if command == "serve" => serve(),
        _ => {}
    }
    if argv.is_empty() || matches!(argv.first().map(String::as_str), Some("-h" | "--help")) {
        let _ = write_stdout(root_help().as_bytes());
        return;
    }
    match parse(&argv) {
        Ok(parsed) if parsed.help => {
            let _ = write_stdout(command_help(parsed.spec).as_bytes());
        }
        Ok(parsed) => {
            if parsed.spec.id == "CMD-DESTINATION-REARM"
                || m5_archive_operations::confirmation_prefix(&parsed.argv).is_some()
            {
                destination_owner_command(&parsed);
                return;
            }
            if matches!(
                parsed.spec.id,
                "CMD-ARCHIVE-RECONSTRUCT" | "CMD-ARCHIVE-VERIFY"
            ) {
                match archive_reader_command(&parsed) {
                    Ok((result, exit)) => {
                        let text = if parsed.json {
                            serde_json::to_string(&result).expect("archive envelope")
                        } else {
                            format!("{}: {}", result.code, result.message)
                        };
                        if write_stdout(format!("{text}\n").as_bytes()).is_err() {
                            return;
                        }
                        std::process::exit(exit as i32);
                    }
                    Err(error) => {
                        eprintln!("{}: {}", error.code, error.message);
                        std::process::exit(error.exit as i32);
                    }
                }
            }
            if parsed.spec.id == "CMD-STATUS" {
                match status_command() {
                    Ok(result) => {
                        if parsed.json {
                            let mut bytes = serde_json::to_vec(&result).expect("envelope");
                            bytes.push(b'\n');
                            if write_stdout(&bytes).is_err() {
                                std::process::exit(0);
                            }
                        } else {
                            let report = &result.data;
                            let mut text = format!(
                                "overall_health: {}\nsnapshot_id: {}\nstate_revision: {}\n",
                                report["overall_health"].as_str().unwrap_or("unknown"),
                                report["snapshot_id"].as_str().unwrap_or("unknown"),
                                report["state_revision"]
                            );
                            for condition in
                                report["condition_details"].as_array().into_iter().flatten()
                            {
                                text.push_str(&format!(
                                    "condition: {} severity={} reason={} runbook={} procedure={}\n",
                                    condition["condition"].as_str().unwrap_or("unknown"),
                                    condition["severity"].as_str().unwrap_or("unknown"),
                                    condition["reason"].as_str().unwrap_or("unknown"),
                                    condition["runbook_id"].as_str().unwrap_or("unknown"),
                                    condition["procedure_status"].as_str().unwrap_or("unknown")
                                ));
                            }
                            text.push_str(&format!(
                                "facts_json: {}\n",
                                serde_json::to_string(report).expect("status facts")
                            ));
                            if write_stdout(text.as_bytes()).is_err() {
                                std::process::exit(0);
                            }
                        }
                        return;
                    }
                    Err(error) => {
                        eprintln!("{}: {}", error.code, error.message);
                        std::process::exit(error.exit as i32);
                    }
                }
            }
            if parsed.spec.id == "CMD-INIT" {
                match init_command(&parsed) {
                    Ok(result) => {
                        if parsed.json {
                            let mut bytes = serde_json::to_vec(&result).expect("envelope");
                            bytes.push(b'\n');
                            if write_stdout(&bytes).is_err() {
                                std::process::exit(0);
                            }
                        } else {
                            let text = format!(
                                "{}: {}\n{}\n",
                                result.code,
                                result.message,
                                serde_json::to_string_pretty(&result.data).expect("init data")
                            );
                            if write_stdout(text.as_bytes()).is_err() {
                                std::process::exit(0);
                            }
                        }
                        return;
                    }
                    Err(error) => {
                        eprintln!("{}: {}", error.code, error.message);
                        std::process::exit(error.exit as i32);
                    }
                }
            }
            if matches!(
                parsed.spec.id,
                "CMD-JOURNAL-INSPECT" | "CMD-JOURNAL-VERIFY" | "CMD-RECOVER-INSPECT"
            ) {
                match read_only_journal_command(&parsed) {
                    Ok(result) => {
                        if parsed.json {
                            let mut bytes = serde_json::to_vec(&result).expect("envelope");
                            bytes.push(b'\n');
                            if write_stdout(&bytes).is_err() {
                                std::process::exit(0);
                            }
                        } else {
                            let mut text = format!("{}: {}\n", result.code, result.message);
                            text.push_str(
                                &serde_json::to_string_pretty(&result.data).expect("report"),
                            );
                            text.push('\n');
                            if write_stdout(text.as_bytes()).is_err() {
                                std::process::exit(0);
                            }
                        }
                        return;
                    }
                    Err(error) => {
                        eprintln!("{}: {}", error.code, error.message);
                        std::process::exit(error.exit as i32);
                    }
                }
            }
            if parsed.spec.id == "CMD-RUN-BOOTSTRAP" {
                match run_m2(true) {
                    Ok(()) => return,
                    Err(error) => {
                        eprintln!("{}: {}", error.code, error.message);
                        std::process::exit(error.exit as i32);
                    }
                }
            }
            if parsed.spec.id == "CMD-RUN" {
                let result = if std::path::Path::new("boring-cdc.toml").exists() {
                    run_m2(false)
                } else {
                    run_article1()
                };
                match result {
                    Ok(()) => return,
                    Err(error) => {
                        eprintln!("{}: {}", error.code, error.message);
                        std::process::exit(error.exit as i32);
                    }
                }
            }
            let check_result = if parsed.spec.id == "CMD-CHECK" {
                Some(match std::fs::read_to_string("boring-cdc.toml") {
                    Err(_) => input_failure(
                        "SCN-M1-PREFLIGHT-CONFIG-INPUT",
                        "PREFLIGHT_CONFIG_UNAVAILABLE",
                    ),
                    Ok(config_text) => {
                        match load_str_for(&config_text, &ProcessEnvironment, LoadPurpose::Check) {
                            Err(error) => {
                                input_failure("SCN-M1-PREFLIGHT-CONFIG-INPUT", error.code)
                            }
                            Ok(config) => {
                                match std::fs::read_to_string("preflight-observation.json") {
                                    Err(_) => input_failure(
                                        "SCN-M1-PREFLIGHT-OBSERVATION-INPUT",
                                        "PREFLIGHT_OBSERVATION_UNAVAILABLE",
                                    ),
                                    Ok(observation_text) => {
                                        match serde_json::from_str::<PreflightObservation>(
                                            &observation_text,
                                        ) {
                                            Err(_) => input_failure(
                                                "SCN-M1-PREFLIGHT-SCHEMA",
                                                "PREFLIGHT_OBSERVATION_SCHEMA_UNSUPPORTED",
                                            ),
                                            Ok(observation) => evaluate_untrusted(
                                                config.public(),
                                                config.fingerprints().runtime.as_str(),
                                                &observation,
                                            ),
                                        }
                                    }
                                }
                            }
                        }
                    }
                })
            } else {
                None
            };
            let result = check_result
                .as_ref()
                .map(envelope)
                .unwrap_or_else(|| unavailable(parsed.spec));
            let exit = check_result
                .as_ref()
                .map_or(ExitCode::Unavailable, |report| match report.outcome {
                    CheckStatus::Healthy => ExitCode::Success,
                    CheckStatus::Degraded | CheckStatus::Unverified => ExitCode::Unavailable,
                    CheckStatus::Blocked => ExitCode::SafetyBlocked,
                });
            if parsed.json {
                let mut bytes = serde_json::to_vec(&result).expect("envelope");
                bytes.push(b'\n');
                if write_stdout(&bytes).is_err() {
                    std::process::exit(0)
                }
            } else if parsed.spec.id == "CMD-CHECK" {
                let mut text = format!("{}: {}\n", result.code, result.message);
                if let Some(report) = &check_result {
                    for check in report
                        .checks
                        .iter()
                        .filter(|check| check.reason != "PREFLIGHT_OK")
                    {
                        text.push_str(&format!("{}: {}\n", check.scenario_id, check.reason));
                    }
                }
                if write_stdout(text.as_bytes()).is_err() {
                    std::process::exit(0);
                }
            } else {
                eprintln!("{}: {}", result.code, result.message);
            }
            std::process::exit(exit as i32);
        }
        Err(error) => {
            if error.code == "CLI_ROOT_HELP" {
                let _ = write_stdout(root_help().as_bytes());
                return;
            }
            if argv.iter().any(|arg| arg == "--json") {
                let mut bytes = serde_json::to_vec(&error_envelope(&error)).expect("envelope");
                bytes.push(b'\n');
                if write_stdout(&bytes).is_err() {
                    std::process::exit(0);
                }
            } else {
                eprintln!("{}: {}", error.code, error.message);
            }
            std::process::exit(error.exit as i32);
        }
    }
}

#[cfg(test)]
mod m0_scaffold {
    mod tests {
        use super::super::*;

        #[test]
        fn article1_config_is_secret_indirect_and_bounded() {
            let text = include_str!("../config/article1-reader.toml");
            let config: Article1ReaderConfig = toml::from_str(text).unwrap();
            assert_eq!(config.schema_version, 1);
            assert_eq!(config.dsn_env, "BORING_CDC_ARTICLE1_DSN");
            assert_eq!(config.stop_after_commits, 1);
            assert!(!text.contains("postgresql://"));
            assert!((text.len() as u64) < ARTICLE1_CONFIG_LIMIT_BYTES);
        }

        #[test]
        fn constants_are_bounded_and_takeover_exceeds_reap_bound() {
            assert!(std::hint::black_box(REQUEST_LIMIT_BYTES) < RESPONSE_LIMIT_BYTES);
            assert!(std::hint::black_box(RETRY_BASE_MILLISECONDS) < RETRY_CAP_SECONDS * 1_000);
            assert_eq!(std::hint::black_box(RETRY_MAX_ATTEMPTS), 10);
            assert!(std::hint::black_box(SQLITE_MAX_READERS) <= 16);
            assert!(std::hint::black_box(WAL_REACTION_RESERVE_SECONDS) < 3_600);
            assert!(std::hint::black_box(OWNERSHIP_TAKEOVER_SECONDS) >= 70);
            assert!(std::hint::black_box(READINESS_TIMEOUT_SECONDS) >= OWNERSHIP_TAKEOVER_SECONDS);
        }

        #[test]
        fn package_license_is_apache_2() {
            assert_eq!(env!("CARGO_PKG_LICENSE"), "Apache-2.0");
        }
    }
}
