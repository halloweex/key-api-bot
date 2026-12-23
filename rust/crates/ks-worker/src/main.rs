//! `ks-worker`: the core's jobs in Rust (plan, revision 4). К1 runs one,
//! `ch_sync`, the hourly ClickHouse copy.
//!
//! ```text
//! ks-worker ch-sync --target shadow|live [--history-chunk N] [--dump DIR]
//! ks-worker buyers --payloads FILE
//! ks-worker expense-types --payloads FILE
//! ks-worker managers --payloads FILE
//! ks-worker categories --payloads FILE
//! ks-worker orders --payloads FILE [--force-update] [--skip-products]
//! ks-worker products --payloads FILE
//! ks-worker offers --payloads FILE
//! ks-worker stocks --payloads FILE
//! ks-worker k2-replay [--max N]
//! ks-worker gender --names FILE
//! ks-worker gender-check
//! ks-worker catalogue-versions --accept-mass-retirement
//! ks-worker utm --comments FILE
//! ks-worker derive --target shadow [--force] [--seed]
//! ks-worker run
//! ```
//!
//! `derive` is one run of the `pg_warehouse_derive` job into the shadow
//! (`ks_worker::derive`, К3), under the lease `derive:shadow`: the decision
//! against the live signal and the shadow's own journal (`--force` derives
//! regardless), Silver and Gold rebuilt into their `_rust` tables,
//! validated, journalled, then the UTM parse of what changed and the
//! verdict log's capture. A shadow never seeded copies the live UTM table
//! and verdict log first; `--seed` copies them again. Its answer on stdout
//! in Python's keys: a skip record, exit 0, or the run's result, exit 1 when
//! the derivation, the seed, the parse or the capture failed. `run` runs it
//! every minute while `KS_WORKER_SHADOW` lists `derive`.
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
//! `expense-types` is К2's first table (`ks_worker::landing::expense_types`):
//! the KeyCRM payloads in FILE, a JSON list as Python's full sync hands it
//! to `upsert_expense_types`, written into the shadow beside chain 6a's
//! dictionary and never into the dictionary. Its answer on stdout is in
//! `full_sync`'s keys, `{"expense_types": n}` or `{"expense_types_error":
//! …}`, exit 1 on a refusal. Nothing schedules it: the harness runs it, and
//! the journal of KeyCRM's answers it will replay comes with a migration.
//!
//! `managers` is the second (`ks_worker::landing::managers`), the same way:
//! the users KeyCRM lists, as the managers step hands them to
//! `upsert_managers`, written into the shadows beside chain 5's two tables,
//! `{"managers": n}` or `{"managers_error": …}`. `categories` is the third
//! (`ks_worker::landing::categories`): the tree the full sync hands to
//! `upsert_categories`, into the shadow beside chain 6's categories,
//! `{"categories": n}` or `{"categories_error": …}`. `products` is the
//! fourth (`ks_worker::landing::products`), the catalogue the hourly step
//! hands to `upsert_products`, `{"products": n}` or `{"products_error": …}`. `offers` opens chain 1
//! (`ks_worker::landing::offers`): the offer→product map the inventory step
//! hands to `upsert_offers`, `{"offers": n}` or `{"offers_error": …}`. `stocks`
//! follows (`ks_worker::landing::stocks`): the levels the same step hands to
//! `upsert_stocks` and the movements they imply, `{"stocks": n}` or
//! `{"stocks_error": …}`.
//! `orders` opens chain 3 (`ks_worker::landing::orders`): a page of orders as
//! the sync hands it to `upsert_orders_with_expenses`, headers, lines and
//! expenses into the shadows beside chain 3's three tables, with that
//! function's two flags; its answer carries `UpsertResult`'s counts and the
//! expenses', `{"orders": n, …, "expenses": n, "expenses_deleted": n}`, or
//! `{"orders_error": …}`.
//! `buyers` is chain 4's (`ks_worker::landing::buyers`): the buyers the
//! buyers step fetches by id and hands to `upsert_buyers`, into the shadows
//! beside `bronze.buyers` and `bronze.buyer_contacts`, `{"buyers": n}` or
//! `{"buyers_error": …}`.
//!
//! `ch-sync` is one run, its answer on stdout: Python's keys
//! (`_run_ch_sync`'s result) when it ran, exit 1 when either half failed; or
//! a skip record in К0's shape — `{"skipped": true, "reason": …}` — exit 0,
//! because a skip is not an error. `--dump` writes every statement sent to
//! ClickHouse (`statements.jsonl`) and every finding (`findings.jsonl`):
//! what the harness compares with Python's.
//!
//! The live run (`--target live`) is the job's only when К0's switch says so:
//! `meta.chain_watermarks['executor:ch_sync']` exactly `rust`. Anything else
//! is `executed_by_python`, and nothing is sent anywhere. Either target then
//! takes its lease — `ch_sync` for live, `ch_sync:shadow` for the shadow —
//! and a lease another process holds is `lease_held`.
//!
//! `k2-replay` is one pass over the journal of what Python's К2 writers were
//! handed (`ks_worker::k2_replay`), into the shadows, under the lease
//! `k2:shadow`; its answer on stdout, exit 1 on an error.
//!
//! `run` is the long-running worker: an hourly tick, as `IntervalTrigger(hours=1)`
//! fires — the first an hour after the start — each tick asking the switch
//! afresh, and running the shadow too when `KS_WORKER_SHADOW` lists
//! `ch_sync`; when it lists `k2`, the К2 journal replayed every minute; and
//! when it lists `derive`, the derivation's shadow asked every minute, as
//! `pg_warehouse_derive` is.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ks_core::alert::{AlertSink, LogSink, MemorySink, Severity};
use ks_core::ch::{ClickHouse, Recorder};
use ks_core::lease::{
    ChainSwitch, Executor, ExecutorSwitch, JobLease, PgAdvisoryLease, lease_key, lease_name,
};
use ks_core::pg::PgSettings;
use ks_core::{ch, config};
use ks_worker::ch_sync::{self, ChSync, HISTORY_CHUNK, JOB_ID, Names, Target};
use ks_worker::derive;
use ks_worker::gender::{self, Classifier};
use ks_worker::k2_live;
use ks_worker::k2_replay;
use ks_worker::landing::Landing;
use ks_worker::utm;
use serde_json::{Value, json};
use sqlx::PgPool;

const USAGE: &str = "usage:
  ks-worker ch-sync --target shadow|live [--history-chunk N] [--dump DIR]
  ks-worker buyers --payloads FILE
  ks-worker expense-types --payloads FILE
  ks-worker managers --payloads FILE
  ks-worker categories --payloads FILE
  ks-worker orders --payloads FILE [--force-update] [--skip-products]
  ks-worker products --payloads FILE
  ks-worker offers --payloads FILE
  ks-worker stocks --payloads FILE
  ks-worker k2-replay [--max N]
  ks-worker k2-live
  ks-worker gender --names FILE
  ks-worker gender-check
  ks-worker catalogue-versions --accept-mass-retirement
  ks-worker utm --comments FILE
  ks-worker derive --target shadow [--force] [--seed]
  ks-worker run";

/// Which jobs the long-running worker shadows.
const SHADOW_ENV: &str = "KS_WORKER_SHADOW";
const PERIOD: Duration = Duration::from_secs(3600);
/// The most К2 batches one minute's pass replays; the rest wait a minute.
const REPLAY_PER_TICK: u64 = 500;

/// Whether `KS_WORKER_SHADOW` lists `name`.
fn shadows(name: &str) -> bool {
    config::trimmed(SHADOW_ENV).is_some_and(|jobs| jobs.split(',').any(|job| job.trim() == name))
}

struct Once {
    target: Target,
    chunk: usize,
    dump: Option<PathBuf>,
}

fn parse(args: &[String]) -> Result<Once, String> {
    let mut target = None;
    let mut chunk = HISTORY_CHUNK;
    let mut dump = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let mut value = || args.next().ok_or(format!("{arg} needs a value"));
        match arg.as_str() {
            "--target" => {
                target = Some(match value()?.as_str() {
                    "live" => Target::Live,
                    "shadow" => Target::Shadow,
                    other => return Err(format!("--target is live or shadow, not {other}")),
                });
            }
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
    Ok(Once {
        target: target.ok_or("--target is required: live or shadow")?,
        chunk,
        dump,
    })
}

/// Python's own stand-down, in Python's shape: no `KS_CH_URL`.
fn stood_down(reason: &str) -> Value {
    json!({ "skipped": reason, "history": { "skipped": reason } })
}

fn failed(reason: &str) -> Value {
    json!({ "error": reason, "history": { "error": reason } })
}

fn has_error(result: &Value) -> bool {
    result.get("error").is_some() || result["history"].get("error").is_some()
}

/// The job once, if it is this process's to run: the switch for the live
/// tables, then the target's lease.
async fn run_once(
    settings: &PgSettings,
    pool: &PgPool,
    clickhouse: &ClickHouse,
    target: Target,
    chunk: usize,
    alerts: &dyn AlertSink,
) -> Value {
    if target == Target::Live {
        match ChainSwitch::new(pool.clone(), settings.timeout)
            .executor(JOB_ID)
            .await
        {
            Ok(Executor::Rust) => {}
            Ok(Executor::Python) => {
                return json!({ "skipped": true, "reason": "executed_by_python", "executor": "python" });
            }
            Err(error) => {
                tracing::warn!(
                    "{JOB_ID}: the switch could not be read, so the run is not Rust's: {error}"
                );
                return json!({ "skipped": true, "reason": "switch_unreadable", "detail": error.to_string() });
            }
        }
    }
    let name = lease_name(JOB_ID, target == Target::Shadow);
    let lease = match PgAdvisoryLease::new(settings.options.clone(), settings.timeout)
        .try_acquire(&name)
        .await
    {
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
        names: Names::new(target, &ch_sync::history_db()),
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

/// One pass over the К2 journal under its lease, `k2:shadow` (К0): the seed
/// and the night's judge take it to keep the shadows still while they read.
async fn replay_k2(settings: &PgSettings, pool: &PgPool, limit: u64) -> Value {
    let name = lease_name(k2_replay::NAME, true);
    let lease = match PgAdvisoryLease::new(settings.options.clone(), settings.timeout)
        .try_acquire(&name)
        .await
    {
        Ok(Some(lease)) => lease,
        Ok(None) => {
            return json!({
                "skipped": true,
                "reason": "lease_held",
                "lease": name,
                "lease_key": lease_key(&name).to_string(),
            });
        }
        Err(error) => return json!({ "error": error.to_string() }),
    };
    let answer = match k2_replay::replay(pool, settings.timeout, limit).await {
        Ok(outcome) => outcome.answer(),
        Err(error) => json!({ "error": error.to_string() }),
    };
    if let Err(error) = lease.release().await {
        tracing::warn!("{name}: {error}");
    }
    answer
}

/// One run of the derivation's shadow under its lease, `derive:shadow` (К0),
/// so a run by hand and the loop's never overlap. A lease held elsewhere is
/// К0's skip record.
async fn derive_shadow(
    settings: &PgSettings,
    pool: &PgPool,
    floor: chrono::TimeDelta,
    force: bool,
    first_tick: bool,
    seed: bool,
) -> Value {
    let name = lease_name(derive::NAME, true);
    let lease = match PgAdvisoryLease::new(settings.options.clone(), settings.timeout)
        .try_acquire(&name)
        .await
    {
        Ok(Some(lease)) => lease,
        Ok(None) => {
            return json!({
                "skipped": true,
                "reason": "lease_held",
                "lease": name,
                "lease_key": lease_key(&name).to_string(),
            });
        }
        Err(error) => {
            return json!({ "status": "error", "stage": "lease", "error": error.to_string() });
        }
    };
    let run = derive::Settings {
        timeout: settings.timeout,
        floor,
    };
    let answer = derive::run(pool, derive::Target::Shadow, &run, force, first_tick, seed).await;
    if let Err(error) = lease.release().await {
        tracing::warn!("{name}: {error}");
    }
    answer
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

/// `k2-replay [--max N]`: one pass, its answer on stdout; exit 1 on an error.
async fn k2_replay_once(args: &[String]) -> ExitCode {
    let limit = match args {
        [] => u64::MAX,
        [flag, value] if flag == "--max" => match value.parse::<u64>() {
            Ok(limit) => limit,
            Err(_) => {
                eprintln!("--max needs a count\n{USAGE}");
                return ExitCode::from(2);
            }
        },
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    let answer = match PgSettings::from_env() {
        Err(error) => json!({ "error": error.to_string() }),
        Ok(settings) => {
            let pool = settings.pool();
            let answer = replay_k2(&settings, &pool, limit).await;
            pool.close().await;
            answer
        }
    };
    println!("{answer}");
    if answer.get("error").is_some() {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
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
            let result = run_once(
                &settings,
                &pool,
                &clickhouse,
                options.target,
                options.chunk,
                &alerts,
            )
            .await;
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

/// `--payloads FILE`, and for the orders their two flags.
fn landing_options(landing: Landing, args: &[String]) -> Option<(PathBuf, Landing)> {
    let mut path = None;
    let mut landing = landing;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match (arg.as_str(), &mut landing) {
            ("--payloads", _) if path.is_none() => path = Some(PathBuf::from(args.next()?)),
            ("--force-update", Landing::Orders(mode)) => mode.force_update = true,
            ("--skip-products", Landing::Orders(mode)) => mode.skip_products = true,
            _ => return None,
        }
    }
    Some((path?, landing))
}

/// One К2 table, once: the payloads in `--payloads FILE` into the shadow
/// beside it. A file that cannot be read is a usage error (exit 2) and
/// touches nothing; a file that is not a JSON list is a refusal, counted on
/// the shadow's state row like any other.
async fn landing_once(landing: Landing, args: &[String]) -> ExitCode {
    let Some((path, landing)) = landing_options(landing, args) else {
        eprintln!("{} needs --payloads FILE\n{USAGE}", landing.command());
        return ExitCode::from(2);
    };
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) => {
            eprintln!("--payloads {}: {error}", path.display());
            return ExitCode::from(2);
        }
    };
    let error_key = landing.error_key();
    let answer = match PgSettings::from_env() {
        Err(error) => json!({ error_key: error.to_string() }),
        Ok(settings) => {
            let pool = settings.pool();
            let answer = landing.ship_text(&pool, settings.timeout, &bytes).await;
            pool.close().await;
            answer
        }
    };
    println!("{answer}");
    if answer.get(error_key).is_some() {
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

/// `derive --target shadow [--force]`: one run of the job into the shadow.
async fn derive_once(args: &[String]) -> ExitCode {
    let force = args.iter().any(|a| a == "--force");
    let seed = args.iter().any(|a| a == "--seed");
    let known = |a: &String| matches!(a.as_str(), "--target" | "shadow" | "--force" | "--seed");
    if args.len() < 2 || args[0] != "--target" || args[1] != "shadow" || !args.iter().all(known) {
        eprintln!("derive needs --target shadow\n{USAGE}");
        return ExitCode::from(2);
    }
    let settings = match PgSettings::from_env() {
        Ok(settings) => settings,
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
    let result = derive_shadow(&settings, &pool, floor, force, false, seed).await;
    pool.close().await;
    println!("{result}");
    if derive_failed(&result) {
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
    let shadow = shadows(JOB_ID);
    let k2 = shadows(k2_replay::NAME);
    // The floor is read once, as the scheduler reads it at registration.
    let derive_floor = if shadows(derive::NAME) {
        let floor = derive::floor_from_env();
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
    let mut replays = tokio::time::interval_at(
        tokio::time::Instant::now() + k2_replay::PERIOD,
        k2_replay::PERIOD,
    );
    replays.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut derives =
        tokio::time::interval_at(tokio::time::Instant::now() + derive::PERIOD, derive::PERIOD);
    derives.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Python's `_pg_derive_ran`: the first run that derives is the first
    // tick's, and only a run that derived clears it.
    let mut first_derive = true;
    tracing::info!(shadow, "ks-worker: {JOB_ID} every {} s", PERIOD.as_secs());
    if k3 {
        tracing::info!(
            "ks-worker: the derivation's shadow asked every {} s",
            derive::PERIOD.as_secs()
        );
    }
    if k2 {
        tracing::info!(
            "ks-worker: the К2 journal replayed every {} s",
            k2_replay::PERIOD.as_secs()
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
    loop {
        tokio::select! {
            _ = ticks.tick() => {}
            _ = replays.tick(), if k2 => {
                let answer = replay_k2(&settings, &pool, REPLAY_PER_TICK).await;
                if answer.get("error").is_some() {
                    tracing::warn!("К2 replay: {answer}");
                } else if answer["replayed"].as_u64().is_some_and(|n| n > 0) {
                    tracing::info!("К2 replay: {answer}");
                } else {
                    tracing::debug!("К2 replay: {answer}");
                }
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
        for target in [Target::Live, Target::Shadow] {
            if target == Target::Shadow && !shadow {
                continue;
            }
            let result = run_once(
                &settings,
                &pool,
                &clickhouse,
                target,
                HISTORY_CHUNK,
                &LogSink,
            )
            .await;
            if result["reason"] == "executed_by_python" {
                tracing::debug!(?target, "ClickHouse sync: {result}");
            } else {
                tracing::info!(?target, "ClickHouse sync: {result}");
            }
        }
    }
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
        Some("k2-replay") => k2_replay_once(&args[1..]).await,
        Some("k2-live") => k2_live_alone().await,
        Some("gender") => gender_names(&args[1..]),
        Some("gender-check") => gender_check(&args[1..]).await,
        Some("catalogue-versions") => accept_mass_retirement(&args[1..]).await,
        Some("utm") => utm_comments(&args[1..]),
        Some("derive") => derive_once(&args[1..]).await,
        Some("run") => run().await,
        Some(command) => match Landing::from_command(command) {
            Some(landing) => landing_once(landing, &args[1..]).await,
            None => {
                eprintln!("{USAGE}");
                ExitCode::from(2)
            }
        },
        None => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}
