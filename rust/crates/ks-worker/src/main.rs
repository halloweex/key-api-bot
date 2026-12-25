//! `ks-worker`: the core's jobs in Rust (plan, revision 4). К1 runs one,
//! `ch_sync`, the hourly ClickHouse copy.
//!
//! ```text
//! ks-worker ch-sync [--history-chunk N] [--dump DIR]
//! ks-worker k2-live
//! ks-worker gender --names FILE
//! ks-worker gender-check
//! ks-worker catalogue-versions --accept-mass-retirement
//! ks-worker utm --comments FILE
//! ks-worker derive --target shadow|live [--force] [--seed]
//! ks-worker keycrm-ask --questions FILE
//! ks-worker run
//! ```
//!
//! `derive` is one run of the `pg_warehouse_derive` job (`ks_worker::derive`,
//! К3), on one pooled connection and its lease's. Its answer on stdout in
//! Python's keys: a skip record, exit 0, or the run's result, exit 1 when the
//! derivation, the seed, the parse or the capture failed. `--force` derives
//! whatever is owed, past the floor. Somebody asked for that run, so one that
//! was not made is exit 3, neither done nor failed, and a line on stderr says
//! what was in the way: another run, a job of web's, or the job Python's.
//!
//! - `--target shadow`, under the lease `derive:shadow`: the decision against
//!   the live signal and the shadow's own journal, Silver and Gold rebuilt
//!   into their `_rust` tables, validated, journalled, then the UTM parse of
//!   what changed and the verdict log's capture. A shadow never seeded copies
//!   the live UTM table and verdict log first; `--seed` copies them again.
//!   `run` runs it every minute while `KS_WORKER_SHADOW` lists `derive`.
//! - `--target live`, the job itself: only when К0's switch says so,
//!   `meta.chain_watermarks['executor:pg_warehouse_derive']` exactly `rust`,
//!   anything else `executed_by_python`; then under the job's lease and web's
//!   heavy-job lock, `heavy_lock_held` when web has it. `run` asks every
//!   minute whatever `KS_WORKER_SHADOW` says. `--force` is the forced refresh:
//!   web's `POST /api/warehouse/refresh` answers 409 while the job is the
//!   worker's.
//!
//! `utm` parses the order comments in FILE, a JSON list of texts and nulls,
//! as `core.utm_classify` does (`ks_worker::utm`, К3), and prints a list of
//! `[pairs, row]` in their order: what `parse_utm_from_comment` returns, as
//! `[key, value]` pairs in its order, and the row `utm_columns` writes. The
//! CI comparison with Python's copy runs it. Nothing reaches Postgres. Exit 2
//! on a file that cannot be read or is not such a list.
//!
//! `gender` decides the names in FILE, a JSON list of texts and nulls, as
//! `core.gender.classify` does (`ks_worker::gender`), and prints a list of
//! `[gender, method, confidence, decided_from]` in their order: the CI
//! comparison with Python's copy runs it. Nothing reaches Postgres. Exit 2
//! on a file that cannot be read or is not such a list, 1 when the
//! classifier cannot be had.
//!
//! `keycrm-ask` asks a KeyCRM on this machine the questions in FILE with the
//! client of К5 and prints how each ended (`ks_worker::keycrm::bench`): the CI
//! comparison with Python's client runs it. No other subcommand has the client.
//! Exit 2 on a file that cannot be read, or an address that is not this machine.
//!
//! `gender-check` decides again every stored verdict of the current rules
//! that a human did not set, read-only, on one connection
//! (`ks_worker::gender::check`), and prints the counts, the differences by
//! kind and the buyers' ids of each, never a name. Exit 0 when every one
//! agrees, 1 on a difference, 2 when the check could not run.
//!
//! `catalogue-versions --accept-mass-retirement` keeps the catalogue's history
//! once without its mass-delete guard (`ks_worker::catalogue_versions`), for a
//! retirement a person has confirmed in KeyCRM: `{"catalogue_versions": n}`,
//! or `{"error": …}` and exit 1. Every products write keeps the history by
//! itself, guard and all.
//!
//! `ch-sync` is one ship of the ClickHouse copy, its answer on stdout:
//! `silver_rows`, `gold_rows` and `history`, or `error`, exit 1 when either
//! half failed; or a skip record in К0's shape — `{"skipped": true, "reason":
//! …}` — exit 0, because a skip is not an error. `--dump` writes every
//! statement sent to ClickHouse (`statements.jsonl`) and every finding
//! (`findings.jsonl`): what the harness compares with Python's, recorded.
//!
//! It ships only while К0's switch says so:
//! `meta.chain_watermarks['executor:ch_sync']` exactly `rust`. Anything else
//! is `executed_by_python`, and nothing is sent anywhere, though Python has no
//! ship left to make (К1's last step). It then takes the job's lease,
//! `ch_sync`, and a lease another process holds is `lease_held`.
//!
//! `run` is the long-running worker. It ships the copy every hour, the first
//! time an hour after the last good ship (`meta.mirror_state`'s
//! `clickhouse.silver_orders`) or at once when that has passed, so a restart
//! never postpones it, but never within ten minutes of the last try, so a ship
//! that takes the worker down does not go round with it; a ship that failed
//! waits the hour like any other, and each asks the switch afresh. When `KS_WORKER_SHADOW` lists `derive`, the
//! derivation's shadow is asked every minute, as `pg_warehouse_derive` is; the
//! live derivation is asked every minute too, its switch first; and beside
//! them, whatever it lists, the К2 batches Python hands over are written as
//! they come (`ks_worker::k2_live`). `k2-live` is that last part alone, until
//! a signal.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ks_core::alert::{AlertSink, LogSink, MemorySink, Severity};
use ks_core::ch::{ClickHouse, Recorder};
use ks_core::lease::{
    ChainSwitch, Executor, ExecutorSwitch, JobLease, Lease, PgAdvisoryLease, lease_key, lease_name,
};
use ks_core::pg::PgSettings;
use ks_core::watermark::{self, Since};
use ks_core::{ch, config};
use ks_worker::ch_sync::{self, ChSync, HISTORY_CHUNK, JOB_ID, Names};
use ks_worker::derive;
use ks_worker::gender::{self, Classifier};
use ks_worker::k2_live;
use ks_worker::keycrm;
use ks_worker::utm;
use serde_json::{Value, json};
use sqlx::PgPool;

const USAGE: &str = "usage:
  ks-worker ch-sync [--history-chunk N] [--dump DIR]
  ks-worker k2-live
  ks-worker gender --names FILE
  ks-worker gender-check
  ks-worker catalogue-versions --accept-mass-retirement
  ks-worker utm --comments FILE
  ks-worker derive --target shadow|live [--force] [--seed]
  ks-worker keycrm-ask --questions FILE
  ks-worker run";

/// Which jobs the long-running worker shadows.
const SHADOW_ENV: &str = "KS_WORKER_SHADOW";
/// Names the list may still carry and nothing here shadows any more.
const SHADOWS_GONE: [&str; 2] = [JOB_ID, "k2"];
/// How often the ClickHouse copy is shipped.
const PERIOD: Duration = Duration::from_secs(3600);

/// Whether `KS_WORKER_SHADOW` lists `name`.
fn shadows(name: &str) -> bool {
    config::trimmed(SHADOW_ENV).is_some_and(|jobs| lists(&jobs, name))
}

/// Whether `jobs`, names between commas, lists `name`. A name nothing asks
/// about does nothing.
fn lists(jobs: &str, name: &str) -> bool {
    jobs.split(',').any(|job| job.trim() == name)
}

struct Once {
    chunk: usize,
    dump: Option<PathBuf>,
}

fn parse(args: &[String]) -> Result<Once, String> {
    let mut chunk = HISTORY_CHUNK;
    let mut dump = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let mut value = || args.next().ok_or(format!("{arg} needs a value"));
        match arg.as_str() {
            "--history-chunk" => {
                chunk = value()?
                    .parse()
                    .ok()
                    .filter(|n: &usize| *n > 0)
                    .ok_or("--history-chunk is a positive number")?;
            }
            "--dump" => dump = Some(PathBuf::from(value()?)),
            other => return Err(format!("unknown argument {other}")),
        }
    }
    Ok(Once { chunk, dump })
}

/// The stand-down without a `KS_CH_URL`.
fn stood_down(reason: &str) -> Value {
    json!({ "skipped": reason, "history": { "skipped": reason } })
}

fn failed(reason: &str) -> Value {
    json!({ "error": reason, "history": { "error": reason } })
}

fn has_error(result: &Value) -> bool {
    result.get("error").is_some() || result["history"].get("error").is_some()
}

/// К0's switch, asked before every live run: Ok when it gives `job_id` to
/// this worker, else the skip record of a run that is not its to make.
async fn switched(settings: &PgSettings, pool: &PgPool, job_id: &str) -> Result<(), Value> {
    match ChainSwitch::new(pool.clone(), settings.timeout)
        .executor(job_id)
        .await
    {
        Ok(Executor::Rust) => Ok(()),
        Ok(Executor::Python) => {
            Err(json!({ "skipped": true, "reason": "executed_by_python", "executor": "python" }))
        }
        Err(error) => {
            tracing::warn!(
                "{job_id}: the switch could not be read, so the run is not Rust's: {error}"
            );
            Err(
                json!({ "skipped": true, "reason": "switch_unreadable", "detail": error.to_string() }),
            )
        }
    }
}

/// The ClickHouse copy shipped once, if it is this process's to ship: the
/// switch, then the job's lease.
async fn run_once(
    settings: &PgSettings,
    pool: &PgPool,
    clickhouse: &ClickHouse,
    chunk: usize,
    alerts: &dyn AlertSink,
) -> Value {
    if let Err(skip) = switched(settings, pool, JOB_ID).await {
        return skip;
    }
    let name = lease_name(JOB_ID, false);
    let lease = match PgAdvisoryLease::new(settings).try_acquire(&name).await {
        Ok(Some(lease)) => lease,
        Ok(None) => {
            return json!({
                "skipped": true,
                "reason": "lease_held",
                "lease": name,
                "lease_key": lease_key(&name).to_string(),
            });
        }
        Err(error) => return failed(&error.to_string()),
    };
    let result = ChSync {
        pg: pool,
        timeout: settings.timeout,
        ch: clickhouse,
        names: Names::new(&ch_sync::history_db()),
        history_chunk: chunk,
        alerts,
    }
    .run()
    .await;
    if let Err(error) = lease.release().await {
        tracing::warn!("{name}: {error}");
    }
    result
}

/// How long after its start the worker first ships the copy
/// (`ch_sync::first_run_in`): the last good ship and the last try, asked of
/// their state row once. A row that cannot be read is a ship nobody can call
/// fresh, so at once.
async fn first_ship(pool: &PgPool, timeout: Duration) -> Duration {
    let row = Names::new(&ch_sync::history_db()).silver_state;
    let ago = |what: &str, since: Option<f64>| match since {
        Some(since) => format!("last {what} {since:.0} s ago"),
        None => format!("no {what} recorded"),
    };
    let (since, last) = match watermark::since(pool, timeout, &row).await {
        Ok(since) => (
            since,
            format!(
                "{}, {}",
                ago("good ship", since.ok),
                ago("try", since.tried)
            ),
        ),
        Err(error) => (
            Since::default(),
            format!("its last good ship could not be read: {error}"),
        ),
    };
    let due = ch_sync::first_run_in(since, PERIOD);
    tracing::info!(
        "ks-worker: {JOB_ID} first in {} s ({last}), then every {} s",
        due.as_secs(),
        PERIOD.as_secs()
    );
    due
}

/// A derivation's lease (К0), or the record a run that did not get it
/// answers: held elsewhere, a skip; not to be had, the run's error.
async fn leased(settings: &PgSettings, name: &str) -> Result<Lease, Value> {
    match PgAdvisoryLease::new(settings).try_acquire(name).await {
        Ok(Some(lease)) => Ok(lease),
        Ok(None) => Err(json!({
            "skipped": true,
            "reason": "lease_held",
            "lease": name,
            "lease_key": lease_key(name).to_string(),
        })),
        Err(error) => {
            let mut answer =
                json!({ "status": "error", "stage": "lease", "error": error.to_string() });
            if error.login_full() {
                answer["reason"] = json!(LOGIN_FULL);
            }
            Err(answer)
        }
    }
}

/// One run of the derivation's shadow under its lease, `derive:shadow` (К0),
/// so a run by hand and the loop's never overlap.
async fn derive_shadow(
    settings: &PgSettings,
    pool: &PgPool,
    floor: chrono::TimeDelta,
    force: bool,
    first_tick: bool,
    seed: bool,
) -> Value {
    let name = lease_name(derive::NAME, true);
    let lease = match leased(settings, &name).await {
        Ok(lease) => lease,
        Err(answer) => return answer,
    };
    let run = derive::Settings {
        timeout: settings.timeout,
        floor,
        last_started: None,
    };
    let answer = derive::run_shadow(pool, &run, force, first_tick, seed).await;
    if let Err(error) = lease.release().await {
        tracing::warn!("{name}: {error}");
    }
    answer
}

/// What the live derivation remembers between ticks, as Python's scheduler
/// does: whether this process has derived yet (`_pg_derive_ran`; only a run
/// that started clears it), and when it last started (`_pg_derive_started`).
struct LiveRuns {
    first_tick: bool,
    started: Option<chrono::DateTime<chrono::Utc>>,
}

/// The live derivation once, if it is this worker's to run: the switch, then
/// the job's lease, held for the whole run as Python holds it.
async fn derive_live(
    settings: &PgSettings,
    pool: &PgPool,
    floor: Option<chrono::TimeDelta>,
    force: bool,
    runs: &mut LiveRuns,
) -> Value {
    if let Err(skip) = switched(settings, pool, derive::JOB_ID).await {
        return skip;
    }
    let name = lease_name(derive::JOB_ID, false);
    let mut lease = match leased(settings, &name).await {
        Ok(lease) => lease,
        Err(answer) => return answer,
    };
    let answer = derive_under(&mut lease, settings, pool, floor, force, runs).await;
    if let Err(error) = lease.release().await {
        tracing::error!(
            "{name}: its lease was lost during the run, and web's heavy-job lock with it: \
             another process could have run beside it: {error}"
        );
    }
    answer
}

/// The decision and, once a run is due, web's heavy-job lock on the lease's
/// own session: tried, never waited for (`ks_worker::derive`).
async fn derive_under(
    lease: &mut Lease,
    settings: &PgSettings,
    pool: &PgPool,
    floor: Option<chrono::TimeDelta>,
    force: bool,
    runs: &mut LiveRuns,
) -> Value {
    let refused =
        |stage: &str, error: String| json!({ "status": "error", "stage": stage, "error": error });
    let Some(floor) = floor else {
        return refused(
            "floor",
            format!(
                "{} is not a whole number of seconds",
                derive::CONTRACT.floor_env
            ),
        );
    };
    let run = derive::Settings {
        timeout: settings.timeout,
        floor,
        last_started: runs.started,
    };
    let trigger =
        match derive::decide(pool, derive::Target::Live, &run, force, runs.first_tick).await {
            Ok(trigger) => trigger,
            Err(skip) => return skip,
        };
    match lease.try_also(derive::CONTRACT.heavy_lock_key).await {
        Ok(true) => {}
        Ok(false) => {
            return json!({ "skipped": true, "reason": derive::HEAVY_LOCK_HELD, "trigger": trigger });
        }
        Err(error) => return refused("heavy_lock", error.to_string()),
    }
    runs.first_tick = false;
    runs.started = Some(chrono::Utc::now());
    derive::run_live(pool, &run, &trigger).await
}

/// Whether a run's answer says something failed: the derivation, the seed,
/// the parse or the capture.
fn derive_failed(answer: &Value) -> bool {
    [
        "/status",
        "/seed/status",
        "/order_utm/status",
        "/order_channel_verdicts/status",
    ]
    .iter()
    .any(|pointer| answer.pointer(pointer).and_then(Value::as_str) == Some("error"))
}

/// Why a lease's session was refused when the login holds every connection it
/// may: the long-running worker's pool and its own run's lease are three of the
/// four, and a run by hand needs two.
const LOGIN_FULL: &str = "login_full";

/// The exit code of a forced run that was not made: neither done nor failed.
const NOT_MADE: u8 = 3;

/// For the person who forced a run that was not made: what was in the way.
/// None of a run that was, whose answer gives no `reason`.
fn not_made(answer: &Value) -> Option<String> {
    let reason = answer.get("reason")?.as_str()?;
    let why = match reason {
        "executed_by_python" => "the job is Python's: ask web, POST /api/warehouse/refresh",
        "lease_held" | LOGIN_FULL => "another run is in progress: ask again in a few seconds",
        derive::HEAVY_LOCK_HELD => {
            "a job of web's is in progress: ask again in a few seconds, or once it is done"
        }
        _ => "ask again; if the answer is the same, its reason is the thing to mend",
    };
    Some(format!("the forced run was not made, {reason}: {why}"))
}

/// Whether a live derivation's answer is one of the everyday ones: a run, or
/// a skip nobody need read. A signal it cannot read and a lease held
/// elsewhere are not: web's page for a derivation that is due and does not
/// run sends its reader to this process's log.
fn routine(answer: &Value) -> bool {
    match answer.get("reason").and_then(Value::as_str) {
        None => true,
        Some("executed_by_python" | "nothing owed" | "floor" | derive::HEAVY_LOCK_HELD) => true,
        Some(_) => false,
    }
}

async fn accept_mass_retirement(args: &[String]) -> ExitCode {
    if args != ["--accept-mass-retirement"] {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    }
    let kept = match PgSettings::from_env() {
        Err(error) => Err(error.to_string()),
        Ok(settings) => {
            let pool = settings.pool();
            let kept =
                ks_worker::catalogue_versions::accept_mass_retirement(&pool, settings.timeout)
                    .await;
            pool.close().await;
            kept
        }
    };
    match kept {
        Ok(versions) => {
            println!("{}", json!({ "catalogue_versions": versions }));
            ExitCode::SUCCESS
        }
        Err(why) => {
            println!("{}", json!({ "error": why }));
            ExitCode::from(1)
        }
    }
}

async fn once(args: &[String]) -> ExitCode {
    let options = match parse(args) {
        Ok(options) => options,
        Err(error) => {
            eprintln!("{error}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let recorder = Recorder::default();
    let alerts = MemorySink::default();
    let result = match (ClickHouse::from_env(), PgSettings::from_env()) {
        (Ok(None), _) => stood_down(&format!("{} is not set", ch::URL_ENV)),
        (Err(error), _) => failed(&error.to_string()),
        (_, Err(error)) => failed(&error.to_string()),
        (Ok(Some(clickhouse)), Ok(settings)) => {
            let clickhouse = clickhouse.recording(recorder.clone());
            let pool = settings.pool();
            let result = run_once(&settings, &pool, &clickhouse, options.chunk, &alerts).await;
            pool.close().await;
            result
        }
    };
    if let Some(dir) = &options.dump
        && let Err(error) = dump(dir, &recorder, &alerts)
    {
        eprintln!("--dump {}: {error}", dir.display());
        return ExitCode::from(2);
    }
    println!("{result}");
    if has_error(&result) {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    }
}

fn dump(dir: &std::path::Path, recorder: &Recorder, alerts: &MemorySink) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    let mut statements = String::new();
    for sent in recorder.sent() {
        let body = sent.body.map(|b| String::from_utf8_lossy(&b).into_owned());
        statements.push_str(&json!({ "sql": sent.sql, "body": body }).to_string());
        statements.push('\n');
    }
    std::fs::write(dir.join("statements.jsonl"), statements)?;
    let mut findings = String::new();
    for finding in alerts.findings() {
        let severity = match finding.severity {
            Severity::Info => "INFO",
            Severity::Warn => "WARN",
            Severity::Critical => "CRITICAL",
        };
        findings.push_str(
            &json!({
                "key": finding.key,
                "severity": severity,
                "count": finding.count,
                "message": finding.message,
            })
            .to_string(),
        );
        findings.push('\n');
    }
    std::fs::write(dir.join("findings.jsonl"), findings)
}

/// `derive --target shadow|live [--force] [--seed]`: one run of the job, on
/// one pooled connection and its lease's whatever `KS_PG_POOL_MAX` says. The
/// login has four, and the running worker's pool holds two of them.
async fn derive_once(args: &[String]) -> ExitCode {
    let (live, flags) = match args {
        [flag, target, flags @ ..] if flag == "--target" && target == "shadow" => (false, flags),
        [flag, target, flags @ ..] if flag == "--target" && target == "live" => (true, flags),
        _ => {
            eprintln!("derive needs --target shadow or live\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let force = flags.iter().any(|a| a == "--force");
    // The seed is the shadow's: the live tables have nothing to be copied from.
    let seed = flags.iter().any(|a| a == "--seed");
    let known = |a: &String| a == "--force" || (a == "--seed" && !live);
    if !flags.iter().all(known) {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    }
    let settings = match PgSettings::from_env() {
        Ok(settings) => PgSettings {
            pool_min: 0,
            pool_max: 1,
            ..settings
        },
        Err(error) => {
            println!(
                "{}",
                json!({ "skipped": true, "reason": error.to_string() })
            );
            return ExitCode::from(1);
        }
    };
    let Some(floor) = derive::floor_from_env() else {
        eprintln!(
            "{} is not a whole number of seconds",
            derive::CONTRACT.floor_env
        );
        return ExitCode::from(2);
    };
    let pool = settings.pool();
    let result = if live {
        let mut runs = LiveRuns {
            first_tick: false,
            started: None,
        };
        derive_live(&settings, &pool, Some(floor), force, &mut runs).await
    } else {
        derive_shadow(&settings, &pool, floor, force, false, seed).await
    };
    pool.close().await;
    println!("{result}");
    if force && let Some(why) = not_made(&result) {
        eprintln!("{why}");
        ExitCode::from(NOT_MADE)
    } else if derive_failed(&result) {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    }
}

/// `utm --comments FILE`: each comment in FILE parsed, `[pairs, row]` on
/// stdout as one JSON list in the comments' order.
fn utm_comments(args: &[String]) -> ExitCode {
    let [flag, path] = args else {
        eprintln!("utm needs --comments FILE\n{USAGE}");
        return ExitCode::from(2);
    };
    if flag != "--comments" {
        eprintln!("utm needs --comments FILE\n{USAGE}");
        return ExitCode::from(2);
    }
    let comments: Vec<Value> = match std::fs::read(path)
        .map_err(|e| e.to_string())
        .and_then(|bytes| serde_json::from_slice(&bytes).map_err(|e| e.to_string()))
    {
        Ok(comments) => comments,
        Err(error) => {
            eprintln!("--comments {path}: {error}");
            return ExitCode::from(2);
        }
    };
    if let Some(at) = comments
        .iter()
        .position(|c| !(c.is_string() || c.is_null()))
    {
        eprintln!("--comments {path}: entry {at} is neither a text nor null");
        return ExitCode::from(2);
    }
    let parsed: Vec<Value> = comments
        .iter()
        .map(|comment| {
            let pairs = utm::parse(comment.as_str().unwrap_or(""));
            json!([pairs, utm::columns(comment.as_str())])
        })
        .collect();
    println!("{}", Value::Array(parsed));
    ExitCode::SUCCESS
}

/// `keycrm-ask --questions FILE`: how each question in FILE ended, on stdout
/// as one JSON list in their order.
async fn keycrm_ask(args: &[String]) -> ExitCode {
    let ends = match args {
        [flag, path] if flag == "--questions" => match std::fs::read_to_string(path) {
            Ok(file) => keycrm::bench::ask(&file).await,
            Err(error) => Err(format!("--questions {path}: {error}")),
        },
        _ => Err(format!("keycrm-ask needs --questions FILE\n{USAGE}")),
    };
    match ends {
        Ok(ends) => {
            println!("{ends}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(2)
        }
    }
}

/// `gender --names FILE`: each name in FILE decided, the verdicts on stdout
/// as one JSON list in the names' order.
fn gender_names(args: &[String]) -> ExitCode {
    let [flag, path] = args else {
        eprintln!("gender needs --names FILE\n{USAGE}");
        return ExitCode::from(2);
    };
    if flag != "--names" {
        eprintln!("gender needs --names FILE\n{USAGE}");
        return ExitCode::from(2);
    }
    let names: Vec<Value> = match std::fs::read(path)
        .map_err(|e| e.to_string())
        .and_then(|bytes| serde_json::from_slice(&bytes).map_err(|e| e.to_string()))
    {
        Ok(names) => names,
        Err(error) => {
            eprintln!("--names {path}: {error}");
            return ExitCode::from(2);
        }
    };
    if let Some(at) = names.iter().position(|n| !(n.is_string() || n.is_null())) {
        eprintln!("--names {path}: entry {at} is neither a text nor null");
        return ExitCode::from(2);
    }
    let classifier = match Classifier::embedded() {
        Ok(classifier) => classifier,
        Err(error) => {
            println!("{}", json!({ "error": error.to_string() }));
            return ExitCode::from(1);
        }
    };
    let verdicts: Vec<Value> = names
        .iter()
        .map(|name| json!(classifier.classify(name.as_str()).texts()))
        .collect();
    println!("{}", Value::Array(verdicts));
    ExitCode::SUCCESS
}

/// `gender-check`: the stored verdicts against this copy's, on one
/// connection whatever `KS_PG_POOL_MAX` says: the login has four, and the
/// running worker holds three of them.
async fn gender_check(args: &[String]) -> ExitCode {
    if !args.is_empty() {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    }
    let settings = match PgSettings::from_env() {
        Ok(settings) => PgSettings {
            pool_min: 0,
            pool_max: 1,
            ..settings
        },
        Err(error) => {
            println!("{}", json!({ "error": error.to_string() }));
            return ExitCode::from(2);
        }
    };
    let pool = settings.pool();
    let result = gender::check::check(&pool, settings.timeout).await;
    pool.close().await;
    match result {
        Ok(report) => {
            println!("{}", report.to_json());
            if report.different == 0 {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            }
        }
        Err(error) => {
            println!("{}", json!({ "error": error.to_string() }));
            ExitCode::from(2)
        }
    }
}

async fn shutdown() {
    let mut terminate =
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(signal) => signal,
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}

/// К2's live writes alone, until a signal: what `run` spawns beside the
/// hourly copy, for a harness or a host that wants the loop by itself.
async fn k2_live_alone() -> ExitCode {
    let settings = match PgSettings::from_env() {
        Ok(settings) => settings,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::from(2);
        }
    };
    let pool = settings.pool();
    tracing::info!(
        "ks-worker: К2 live writes, looked for every {} s",
        k2_live::POLL.as_secs()
    );
    // A stop finishes the batch in flight (`k2_live::STOP_GRACE`).
    let stop = Arc::new(AtomicBool::new(false));
    let live = tokio::spawn(k2_live::serve(pool.clone(), settings.timeout, stop.clone()));
    shutdown().await;
    stop.store(true, Ordering::SeqCst);
    k2_live::stopped(live).await;
    pool.close().await;
    ExitCode::SUCCESS
}

async fn run() -> ExitCode {
    let settings = match PgSettings::from_env() {
        Ok(settings) => settings,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::from(2);
        }
    };
    let live_floor = derive::floor_from_env();
    let derive_floor = if shadows(derive::NAME) {
        let floor = live_floor;
        if floor.is_none() {
            tracing::error!(
                "{} is not a whole number of seconds: the derivation's shadow does not run",
                derive::CONTRACT.floor_env
            );
        }
        floor
    } else {
        None
    };
    let k3 = derive_floor.is_some();
    let pool = settings.pool();
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + PERIOD, PERIOD);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut derives =
        tokio::time::interval_at(tokio::time::Instant::now() + derive::PERIOD, derive::PERIOD);
    derives.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Python's `_pg_derive_ran`: the first run that derives is the first
    // tick's, and only a run that derived clears it.
    let mut first_derive = true;
    // К3 step 4: the live job, asked whatever the shadow does. Its switch is
    // read on every tick, so handing it over and back needs no restart.
    let mut live_derives =
        tokio::time::interval_at(tokio::time::Instant::now() + derive::PERIOD, derive::PERIOD);
    live_derives.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut live_runs = LiveRuns {
        first_tick: true,
        started: None,
    };
    if k3 {
        tracing::info!(
            "ks-worker: the derivation's shadow asked every {} s",
            derive::PERIOD.as_secs()
        );
    }
    for gone in SHADOWS_GONE.into_iter().filter(|name| shadows(name)) {
        tracing::info!(
            "ks-worker: {SHADOW_ENV} lists {gone}, whose shadow is gone: it does nothing"
        );
    }
    // К2 step 4: the live writes, on this pool and no connection of their
    // own (the login has four: the pool's two and the lease's one). Always
    // on: the per-landing switch in Postgres decides whether a batch is ever
    // handed over (`executor:k2:<landing>`), and nothing is written live
    // without it.
    // A signal stops it at once, whatever the run below is doing; the batch in
    // flight is finished (`k2_live::STOP_GRACE`).
    let live = tokio::spawn(k2_live::serve(
        pool.clone(),
        settings.timeout,
        k2_live::stop_on(shutdown()),
    ));
    tracing::info!(
        "ks-worker: К2 live writes looked for every {} s, for the landings switched to rust",
        k2_live::POLL.as_secs()
    );
    let stop = shutdown();
    tokio::pin!(stop);
    // When the copy is first due, asked beside the loop so that nothing waits
    // for the answer. Until it comes, the tick an hour after the start stands.
    let mut first = Box::pin(first_ship(&pool, settings.timeout));
    let mut asked = false;
    loop {
        tokio::select! {
            _ = ticks.tick() => {}
            due = &mut first, if !asked => {
                asked = true;
                ticks.reset_after(due);
                continue;
            }
            _ = derives.tick(), if k3 => {
                let floor = derive_floor.unwrap_or_default();
                let answer = derive_shadow(&settings, &pool, floor, false, first_derive, false).await;
                if answer.get("skipped").is_none() {
                    first_derive = false;
                }
                if derive_failed(&answer) {
                    tracing::warn!("К3 derive (shadow): {answer}");
                } else if answer.get("skipped").is_none() {
                    tracing::info!("К3 derive (shadow): {answer}");
                } else {
                    tracing::debug!("К3 derive (shadow): {answer}");
                }
                continue;
            }
            _ = live_derives.tick() => {
                let answer =
                    derive_live(&settings, &pool, live_floor, false, &mut live_runs).await;
                if answer["reason"] == derive::HEAVY_LOCK_HELD {
                    live_derives.reset_after(derive::RETRY_HELD);
                }
                if derive_failed(&answer) || !routine(&answer) {
                    tracing::warn!("К3 derive (live): {answer}");
                } else if answer.get("skipped").is_none() {
                    tracing::info!("К3 derive (live): {answer}");
                } else {
                    tracing::debug!("К3 derive (live): {answer}");
                }
                continue;
            }
            _ = &mut stop => break,
        }
        let clickhouse = match ClickHouse::from_env() {
            Ok(Some(clickhouse)) => clickhouse,
            Ok(None) => continue,
            Err(error) => {
                tracing::error!("{error}");
                continue;
            }
        };
        let result = run_once(&settings, &pool, &clickhouse, HISTORY_CHUNK, &LogSink).await;
        if result["reason"] == "executed_by_python" {
            tracing::warn!(
                "ClickHouse sync: {result}: Python has no ship left, so nothing ships the copy"
            );
        } else {
            tracing::info!("ClickHouse sync: {result}");
        }
    }
    // Before the pool closes: a question still in flight holds a connection.
    drop(first);
    k2_live::stopped(live).await;
    pool.close().await;
    ExitCode::SUCCESS
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_target(false)
        .init();
    // Python's local zone, in which asyncpg sends a stamp without an
    // offset: the worker's `TZ` is set as web's (docker-compose.yml).
    let zone = ks_worker::py::process_zone();
    ks_worker::py::set_local_zone(zone);
    if zone.is_none() {
        tracing::warn!(
            "the local zone (TZ, /etc/localtime) is one this build cannot name: a stamp \
             without an offset is refused"
        );
    }
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("ch-sync") => once(&args[1..]).await,
        Some("k2-live") => k2_live_alone().await,
        Some("gender") => gender_names(&args[1..]),
        Some("gender-check") => gender_check(&args[1..]).await,
        Some("catalogue-versions") => accept_mass_retirement(&args[1..]).await,
        Some("utm") => utm_comments(&args[1..]),
        Some("derive") => derive_once(&args[1..]).await,
        Some("keycrm-ask") => keycrm_ask(&args[1..]).await,
        Some("run") => run().await,
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_that_still_names_the_gone_shadows_finds_the_one_that_is_left() {
        for jobs in ["ch_sync,k2,derive", " derive , k2, ch_sync "] {
            assert!(lists(jobs, derive::NAME), "{jobs:?}");
            for gone in SHADOWS_GONE {
                assert!(lists(jobs, gone), "{jobs:?}");
            }
        }
        assert!(!SHADOWS_GONE.contains(&derive::NAME));
    }

    #[test]
    fn a_name_nothing_asks_about_is_no_error_and_no_job() {
        for jobs in ["", ",", "k2", "ch_sync", "nobody,ch_sync2,derive:shadow"] {
            assert!(!lists(jobs, derive::NAME), "{jobs:?}");
        }
        assert!(lists("nobody,derive", derive::NAME));
    }

    #[test]
    fn a_ship_by_hand_takes_no_target() {
        let args = |line: &str| -> Vec<String> { line.split(' ').map(str::to_owned).collect() };
        let options = parse(&args("--history-chunk 7 --dump d")).unwrap();
        assert_eq!((options.chunk, options.dump), (7, Some(PathBuf::from("d"))));
        assert_eq!(parse(&[]).map(|o| o.chunk), Ok(HISTORY_CHUNK));
        for refused in ["--target live", "--target shadow", "--history-chunk 0"] {
            assert!(parse(&args(refused)).is_err(), "{refused}");
        }
    }

    #[test]
    fn a_forced_run_that_was_not_made_says_what_was_in_the_way() {
        let skipped = |reason: &str| json!({ "skipped": true, "reason": reason });
        for (answer, says) in [
            (skipped("executed_by_python"), "POST /api/warehouse/refresh"),
            (skipped("lease_held"), "ask again"),
            (skipped(derive::HEAVY_LOCK_HELD), "ask again"),
            (
                skipped("signal unreadable: the database is at x"),
                "ask again",
            ),
            (
                json!({ "status": "error", "stage": "lease", "reason": LOGIN_FULL }),
                "ask again",
            ),
        ] {
            let line = not_made(&answer).unwrap_or_default();
            assert!(line.contains(says), "{answer}: {line:?}");
            assert!(
                line.contains(answer["reason"].as_str().unwrap()),
                "{line:?}"
            );
        }
        for made in [
            json!({ "status": "success", "trigger": "manual" }),
            json!({ "status": "error", "stage": "gold.daily_revenue", "error": "x" }),
        ] {
            assert_eq!(not_made(&made), None);
        }
    }
}
