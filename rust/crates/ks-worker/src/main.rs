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
//! ks-worker run
//! ```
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
//! `run` is the long-running worker: an hourly tick, as `IntervalTrigger(hours=1)`
//! fires — the first an hour after the start — each tick asking the switch
//! afresh, and running the shadow too when `KS_WORKER_SHADOW` lists
//! `ch_sync`. Nothing in К1 starts this process anywhere.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use ks_core::alert::{AlertSink, LogSink, MemorySink, Severity};
use ks_core::ch::{ClickHouse, Recorder};
use ks_core::lease::{
    ChainSwitch, Executor, ExecutorSwitch, JobLease, PgAdvisoryLease, lease_key, lease_name,
};
use ks_core::pg::PgSettings;
use ks_core::{ch, config};
use ks_worker::ch_sync::{self, ChSync, HISTORY_CHUNK, JOB_ID, Names, Target};
use ks_worker::landing::{
    buyers, categories, expense_types, managers, offers, orders, products, stocks,
};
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
  ks-worker run";

/// Which jobs the long-running worker shadows.
const SHADOW_ENV: &str = "KS_WORKER_SHADOW";
const PERIOD: Duration = Duration::from_secs(3600);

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

/// К2's tables, each run once on a file of KeyCRM payloads.
#[derive(Clone, Copy)]
enum Landing {
    Buyers,
    ExpenseTypes,
    Managers,
    Categories,
    /// The orders, with `upsert_orders_with_expenses`' two flags.
    Orders(orders::Mode),
    Products,
    Offers,
    Stocks,
}

impl Landing {
    fn command(self) -> &'static str {
        match self {
            Landing::Buyers => "buyers",
            Landing::ExpenseTypes => "expense-types",
            Landing::Managers => "managers",
            Landing::Categories => "categories",
            Landing::Orders(_) => "orders",
            Landing::Products => "products",
            Landing::Offers => "offers",
            Landing::Stocks => "stocks",
        }
    }

    /// What one payload is, as a refusal names it.
    fn kind(self) -> &'static str {
        match self {
            Landing::Buyers => "buyer",
            Landing::ExpenseTypes => "expense-type",
            Landing::Managers => "manager",
            Landing::Categories => "category",
            Landing::Orders(_) => "order",
            Landing::Products => "product",
            Landing::Offers => "offer",
            Landing::Stocks => "stock",
        }
    }

    fn error_key(self) -> &'static str {
        match self {
            Landing::Buyers => buyers::ERROR_KEY,
            Landing::ExpenseTypes => expense_types::ERROR_KEY,
            Landing::Managers => managers::ERROR_KEY,
            Landing::Categories => categories::ERROR_KEY,
            Landing::Orders(_) => orders::ERROR_KEY,
            Landing::Products => products::ERROR_KEY,
            Landing::Offers => offers::ERROR_KEY,
            Landing::Stocks => stocks::ERROR_KEY,
        }
    }

    async fn ship(self, pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
        match self {
            Landing::Buyers => buyers::ship_shadow(pool, timeout, payloads).await,
            Landing::ExpenseTypes => expense_types::ship_shadow(pool, timeout, payloads).await,
            Landing::Managers => managers::ship_shadow(pool, timeout, payloads).await,
            Landing::Categories => categories::ship_shadow(pool, timeout, payloads).await,
            Landing::Orders(mode) => orders::ship_shadow(pool, timeout, payloads, mode).await,
            Landing::Products => products::ship_shadow(pool, timeout, payloads).await,
            Landing::Offers => offers::ship_shadow(pool, timeout, payloads).await,
            Landing::Stocks => stocks::ship_shadow(pool, timeout, payloads).await,
        }
    }

    async fn refused(self, pool: &PgPool, timeout: Duration, why: &str) -> Value {
        match self {
            Landing::Buyers => buyers::refused(pool, timeout, why).await,
            Landing::ExpenseTypes => expense_types::refused(pool, timeout, why).await,
            Landing::Managers => managers::refused(pool, timeout, why).await,
            Landing::Categories => categories::refused(pool, timeout, why).await,
            Landing::Orders(_) => orders::refused(pool, timeout, why).await,
            Landing::Products => products::refused(pool, timeout, why).await,
            Landing::Offers => offers::refused(pool, timeout, why).await,
            Landing::Stocks => stocks::refused(pool, timeout, why).await,
        }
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
            let kind = landing.kind();
            let answer = match serde_json::from_slice::<Value>(&bytes) {
                Ok(Value::Array(payloads)) => {
                    landing.ship(&pool, settings.timeout, &payloads).await
                }
                Ok(_) => {
                    let why = format!("the {kind} payloads are not a JSON list");
                    landing.refused(&pool, settings.timeout, &why).await
                }
                Err(error) => {
                    let why = format!("the {kind} payloads are not JSON this port reads: {error}");
                    landing.refused(&pool, settings.timeout, &why).await
                }
            };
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

async fn run() -> ExitCode {
    let settings = match PgSettings::from_env() {
        Ok(settings) => settings,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::from(2);
        }
    };
    let shadow = config::trimmed(SHADOW_ENV)
        .is_some_and(|jobs| jobs.split(',').any(|job| job.trim() == JOB_ID));
    let pool = settings.pool();
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + PERIOD, PERIOD);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tracing::info!(shadow, "ks-worker: {JOB_ID} every {} s", PERIOD.as_secs());
    let stop = shutdown();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            _ = ticks.tick() => {}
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
    pool.close().await;
    ExitCode::SUCCESS
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_target(false)
        .init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("ch-sync") => once(&args[1..]).await,
        Some("buyers") => landing_once(Landing::Buyers, &args[1..]).await,
        Some("expense-types") => landing_once(Landing::ExpenseTypes, &args[1..]).await,
        Some("managers") => landing_once(Landing::Managers, &args[1..]).await,
        Some("categories") => landing_once(Landing::Categories, &args[1..]).await,
        Some("orders") => landing_once(Landing::Orders(orders::Mode::default()), &args[1..]).await,
        Some("products") => landing_once(Landing::Products, &args[1..]).await,
        Some("offers") => landing_once(Landing::Offers, &args[1..]).await,
        Some("stocks") => landing_once(Landing::Stocks, &args[1..]).await,
        Some("run") => run().await,
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}
