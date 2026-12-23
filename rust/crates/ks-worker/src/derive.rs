//! К3 (the plan, revision 4): the `pg_warehouse_derive` job. One run is what
//! Python's `_derive_pg_layers` does (`core/scheduler.py`): read the signal,
//! decide ([`due`]), rebuild Silver, then Gold, validate both from one
//! snapshot, journal the run, and then — whatever the derivation did — parse
//! the UTM tags of what changed ([`crate::utm`]) and, the parse committed,
//! append what it moved to the verdict log (`pg_utm_parse.capture_verdicts`).
//!
//! TWO TARGETS
//!
//! [`Target::Shadow`] (step 3): the long-running worker runs one every
//! [`PERIOD`] while `KS_WORKER_SHADOW` lists [`NAME`], under the lease
//! `derive:shadow` (К0), and `core/rust_k3_shadow.py` judges the shadow
//! against the live tables at night. It writes the `_rust` tables beside the
//! live ones, stamps `rust_shadow.*` state rows, journals into its own table
//! and parses under its own advisory key. It reads the live signal and never
//! settles it: it is owed when the live `requested` has moved past what its
//! own last good run saw. Its UTM table and verdict log start as copies of
//! the live ones ([`Seed`]), taken before the first parse, so its
//! incremental parse starts where the live one stands.
//!
//! [`Target::Live`] (step 4): the job itself, over its own tables, signal,
//! journal and state rows, while the switch `executor:pg_warehouse_derive`
//! says `rust` (К0) and Python's tick stands aside. `main.rs` asks the
//! switch, takes the job's lease and, once a run is due, web's heavy-job
//! lock on the lease's session ([`Contract::heavy_lock_key`]), tried and
//! never waited for: web holds it while it waits for this very worker to
//! write a К2 batch, so a worker that waited for it in turn would be waiting
//! for itself. A run refused it is asked for again [`RETRY_HELD`] later.
//! The run settles the signal, heals the dropped marks a validated rebuild
//! covered and clears the journal's own failures, as Python's does. The
//! `warehouse_pg:*` pages stay web's: `core/rust_derive_live.py` raises them
//! from the journal's rows.
//!
//! Postgres runs the SQL, and every statement sent is Python's own text:
//! `contract/derive.json`, recorded from Python's steps by
//! `tests/rust_k3_derive_contract.py` and held to them by a unit test. What
//! moves here is the order of the steps, their transactions, the decision,
//! the validation's verdict and document, the journal row and the parse.
//!
//! What differs from Python on purpose: an error's text is this process's,
//! not a Python exception's class and message, and the run's clocks are its
//! own. `tests/integration/test_rust_k3_derive.py` (the shadow) and
//! `test_rust_k3_live.py` (the live run) compare everything else with
//! Python's run on one Postgres, tolerance zero.

use std::str::FromStr;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeDelta, Utc};
use ks_core::pg::{PgError, within};
use ks_core::watermark;
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};
use sqlx::postgres::types::PgInterval;
use sqlx::{PgConnection, PgPool, Row};

use crate::{catalogue_versions, k2_live, utm};

/// The shadow's name where `KS_WORKER_SHADOW` lists it, and its lease's
/// (`derive:shadow`).
pub const NAME: &str = "derive";
/// The job as the scheduler registers it: its switch's row
/// (`executor:pg_warehouse_derive`) and the live run's lease.
pub const JOB_ID: &str = "pg_warehouse_derive";
/// The scheduler's `IntervalTrigger(minutes=1)` for `pg_warehouse_derive`:
/// how often the worker asks whether a run is owed, the live job's and the
/// shadow's.
pub const PERIOD: Duration = Duration::from_secs(60);
/// Why a live run that was due did not start: web holds its heavy-job lock.
pub const HEAVY_LOCK_HELD: &str = "heavy_lock_held";
/// When a run refused the heavy-job lock is asked for again. Not at the next
/// minute: web's order sync takes the lock every minute too, so a worker
/// started in the same second of the minute would be refused every time.
pub const RETRY_HELD: Duration = Duration::from_secs(5);

/// The file, as built into this binary.
pub const DERIVE_JSON: &str = include_str!("../../../contract/derive.json");

/// Which tables a run writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    /// The `_rust` tables beside the live ones, judged at night.
    Shadow,
    /// The job's own, while its switch says `rust`.
    Live,
}

/// How a target knows what it last built, and how it settles the debt.
#[derive(Debug)]
pub enum Settling {
    /// The live signal's `built` is the live job's, so the shadow reads its
    /// own last good run instead and writes the signal nothing.
    Shadow { built: String },
    /// `pg_derivation.complete`, and `heal_dropped_marks` after a run that
    /// passed its validation.
    Live {
        complete: String,
        heal: String,
        heal_state_row: String,
        heal_margin: PgInterval,
    },
}

/// A rebuild's statements: Silver's or Gold's.
#[derive(Debug)]
pub struct Rebuild {
    pub lock_timeout: String,
    pub clear: String,
    pub insert: String,
    pub count: String,
    /// Gold's roll-up cells; Silver has none.
    pub cells: Option<String>,
    pub state_row: String,
}

/// One target's statements, as `derive.json` names them.
#[derive(Debug)]
pub struct Statements {
    /// "live" or "shadow", for the log.
    pub word: &'static str,
    pub read_owed: String,
    pub last_attempt: String,
    pub settling: Settling,
    pub watermark_ok: String,
    pub silver: Rebuild,
    pub gold: Rebuild,
    /// `asyncpg`'s `transaction(isolation=…, readonly=…)` for the validation.
    pub validation_isolation: String,
    pub validation_readonly: bool,
    pub totals: String,
    pub missing: String,
    pub extra: String,
    pub rollup: String,
    pub unknown: String,
    pub journal_insert: String,
    pub journal_bound: String,
    /// The validation's failure row: the journal's, as Python's.
    pub runs_state_row: String,
    /// `pg_derivation.clear_tail_failures`: that row's count reset after a
    /// run that journalled itself.
    pub tail_ok: String,
    pub utm_lock_timeout: String,
    pub utm_advisory: String,
    pub utm_advisory_key: i64,
    pub utm_select: String,
    pub utm_upsert: String,
    pub utm_count: String,
    pub utm_watermark_ok: String,
    pub utm_state_row: String,
    pub capture: Capture,
}

/// The verdict log's capture after a parse: `pg_utm_parse._append_verdicts`
/// in `analytics_captures.run_own_transaction`'s transaction.
#[derive(Debug)]
pub struct Capture {
    /// The parse's table, for the self-check's refusal.
    pub utm_table: String,
    pub lock_timeout: String,
    pub advisory: String,
    pub advisory_key: i64,
    pub clock: String,
    pub unlogged: String,
    pub insert: String,
    pub check: String,
    pub watermark_ok: String,
    pub state_row: String,
    pub rule_version: String,
    pub kind: String,
    pub earlier_rules: String,
    pub self_check_mark: String,
    /// The five columns a verdict is, in `VERDICT_COLUMNS`' order.
    pub verdict_columns: Vec<String>,
}

/// What only the shadow does, before its first parse: the live UTM table and
/// verdict log copied into their shadows in one REPEATABLE READ snapshot,
/// under the shadow parse's key. Nothing live is locked.
#[derive(Debug)]
pub struct Seed {
    pub isolation: String,
    pub seeded: String,
    pub utm_clear: String,
    pub utm_copy: String,
    pub verdicts_clear: String,
    pub verdicts_copy: String,
    pub state_row: String,
}

/// `derive.json`, read.
#[derive(Debug)]
pub struct Contract {
    pub layer: String,
    pub heartbeat: TimeDelta,
    pub floor_env: String,
    pub floor_default_s: i64,
    pub runs_kept: i64,
    pub first_tick: String,
    pub high_water: String,
    pub known_sales_types: Vec<String>,
    /// `core.heavy_lock.HEAVY_LOCK_KEY`: web's heavy-job lock, which a live
    /// run holds for its length.
    pub heavy_lock_key: i64,
    pub shadow: Statements,
    pub live: Statements,
    pub seed: Seed,
}

impl Contract {
    /// The contract in `text`, or what in it is not as this module reads it.
    pub fn read(text: &str) -> Result<Contract, String> {
        let json: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let target = |name: &str| {
            json.pointer(&format!("/targets/{name}"))
                .ok_or(format!("targets.{name} is missing"))
        };
        let utm_table = text_at(&json, "/targets/live/utm/state_row")?;
        let utm_shadow = json
            .get("shadow_tables")
            .and_then(|tables| tables.get(&utm_table))
            .and_then(Value::as_str)
            .ok_or("the parse's table has no shadow")?;
        Ok(Contract {
            layer: text_at(&json, "/layer")?,
            heartbeat: TimeDelta::seconds(int_at(&json, "/heartbeat_s")?),
            floor_env: text_at(&json, "/floor_env")?,
            floor_default_s: int_at(&json, "/floor_default_s")?,
            runs_kept: int_at(&json, "/runs_kept")?,
            first_tick: text_at(&json, "/first_tick")?,
            high_water: text_at(&json, "/high_water")?,
            known_sales_types: json
                .get("known_sales_types")
                .and_then(Value::as_array)
                .ok_or("known_sales_types is not a list")?
                .iter()
                .map(|t| {
                    t.as_str()
                        .map(str::to_owned)
                        .ok_or("a sales type is not text")
                })
                .collect::<Result<_, _>>()?,
            heavy_lock_key: int_at(&json, "/heavy_lock_key")?,
            shadow: Statements::read(Target::Shadow, target("shadow")?, utm_shadow)?,
            live: Statements::read(Target::Live, target("live")?, &utm_table)?,
            seed: Seed::read(json.get("seed").ok_or("seed is missing")?)?,
        })
    }
}

impl Seed {
    fn read(seed: &Value) -> Result<Seed, String> {
        let text = |pointer: &str| text_at(seed, pointer);
        Ok(Seed {
            isolation: text("/isolation")?,
            seeded: text("/seeded")?,
            utm_clear: text("/utm_clear")?,
            utm_copy: text("/utm_copy")?,
            verdicts_clear: text("/verdicts_clear")?,
            verdicts_copy: text("/verdicts_copy")?,
            state_row: text("/state_row")?,
        })
    }
}

impl Settling {
    fn read(target: Target, signal: &Value) -> Result<Settling, String> {
        let text = |pointer: &str| text_at(signal, pointer);
        Ok(match target {
            Target::Shadow => Settling::Shadow {
                built: text("/built")?,
            },
            Target::Live => Settling::Live {
                complete: text("/complete")?,
                heal: text("/heal")?,
                heal_state_row: text("/heal_state_row")?,
                heal_margin: PgInterval {
                    months: 0,
                    days: 0,
                    microseconds: int_at(signal, "/heal_margin_s")? * 1_000_000,
                },
            },
        })
    }
}

impl Capture {
    fn read(capture: &Value, utm_table: &str) -> Result<Capture, String> {
        let text = |pointer: &str| text_at(capture, pointer);
        let verdict_columns: Vec<String> = capture
            .get("verdict_columns")
            .and_then(Value::as_array)
            .ok_or("capture.verdict_columns is not a list")?
            .iter()
            .map(|c| {
                c.as_str()
                    .map(str::to_owned)
                    .ok_or("a verdict column is not text")
            })
            .collect::<Result<_, _>>()?;
        if let Some(unknown) = verdict_columns
            .iter()
            .find(|c| !utm::VERDICT_COLUMNS.contains(&c.as_str()))
        {
            return Err(format!(
                "{unknown}: a verdict column the parse does not write"
            ));
        }
        Ok(Capture {
            utm_table: utm_table.to_owned(),
            lock_timeout: text("/lock_timeout")?,
            advisory: text("/advisory")?,
            advisory_key: int_at(capture, "/advisory_key")?,
            clock: text("/clock")?,
            unlogged: text("/unlogged")?,
            insert: text("/insert")?,
            check: text("/check")?,
            watermark_ok: text("/watermark_ok")?,
            state_row: text("/state_row")?,
            rule_version: text("/rule_version")?,
            kind: text("/kind")?,
            earlier_rules: text("/earlier_rules")?,
            self_check_mark: text("/self_check_mark")?,
            verdict_columns,
        })
    }
}

impl Statements {
    fn read(which: Target, target: &Value, utm_table: &str) -> Result<Statements, String> {
        let text = |pointer: &str| text_at(target, pointer);
        let rebuild = |step: &str| -> Result<Rebuild, String> {
            Ok(Rebuild {
                lock_timeout: text(&format!("/{step}/lock_timeout"))?,
                clear: text(&format!("/{step}/clear"))?,
                insert: text(&format!("/{step}/insert"))?,
                count: text(&format!("/{step}/count"))?,
                cells: target
                    .pointer(&format!("/{step}/cells"))
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                state_row: text(&format!("/{step}/state_row"))?,
            })
        };
        Ok(Statements {
            word: which.word(),
            read_owed: text("/signal/read_owed")?,
            last_attempt: text("/signal/last_attempt")?,
            settling: Settling::read(which, target.get("signal").ok_or("signal is missing")?)?,
            watermark_ok: text("/watermark_ok")?,
            silver: rebuild("silver")?,
            gold: rebuild("gold")?,
            validation_isolation: text("/validation/options/isolation")?,
            validation_readonly: target
                .pointer("/validation/options/readonly")
                .and_then(Value::as_bool)
                .ok_or("validation.options.readonly is not a boolean")?,
            totals: text("/validation/totals")?,
            missing: text("/validation/missing")?,
            extra: text("/validation/extra")?,
            rollup: text("/validation/rollup")?,
            unknown: text("/validation/unknown")?,
            journal_insert: text("/journal/insert")?,
            journal_bound: text("/journal/bound")?,
            runs_state_row: text("/signal/tail_state_row")?,
            tail_ok: text("/signal/tail_ok")?,
            utm_lock_timeout: text("/utm/lock_timeout")?,
            utm_advisory: text("/utm/advisory")?,
            utm_advisory_key: int_at(target, "/utm/advisory_key")?,
            utm_select: text("/utm/select")?,
            utm_upsert: text("/utm/upsert")?,
            utm_count: text("/utm/count")?,
            utm_watermark_ok: text("/utm/watermark_ok")?,
            utm_state_row: text("/utm/state_row")?,
            capture: Capture::read(
                target.get("capture").ok_or("capture is missing")?,
                utm_table,
            )?,
        })
    }
}

fn text_at(json: &Value, pointer: &str) -> Result<String, String> {
    json.pointer(pointer)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| format!("{pointer} is not text"))
}

fn int_at(json: &Value, pointer: &str) -> Result<i64, String> {
    let value = json
        .pointer(pointer)
        .ok_or_else(|| format!("{pointer} is missing"))?;
    value
        .as_i64()
        .or_else(|| {
            value
                .as_f64()
                .filter(|f| f.fract() == 0.0)
                .map(|f| f as i64)
        })
        .ok_or_else(|| format!("{pointer} is not a whole number"))
}

/// The contract built into this binary.
pub static CONTRACT: LazyLock<Contract> = LazyLock::new(|| {
    // Read and held to Python by the contract test: a file that does not
    // read is a defect of the build.
    Contract::read(DERIVE_JSON).expect("contract/derive.json is the job's statements")
});

impl Target {
    pub fn statements(self) -> &'static Statements {
        match self {
            Target::Shadow => &CONTRACT.shadow,
            Target::Live => &CONTRACT.live,
        }
    }

    fn word(self) -> &'static str {
        match self {
            Target::Shadow => "shadow",
            Target::Live => "live",
        }
    }
}

// ─── the decision ────────────────────────────────────────────────────────────

/// `pg_derivation.due`: whether to derive now, and why. The floor is
/// measured against the last attempt, the heartbeat against the last build.
#[allow(clippy::too_many_arguments)]
pub fn due(
    requested: i64,
    built: i64,
    built_at: Option<DateTime<Utc>>,
    last_attempt: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
    floor: TimeDelta,
    first_tick: bool,
    force: bool,
) -> (bool, String) {
    if force {
        return (true, "manual".to_owned());
    }
    let owed = requested > built;
    let heartbeat = built_at.is_none_or(|at| now - at >= CONTRACT.heartbeat);
    if !(owed || first_tick || heartbeat) {
        return (false, "nothing owed".to_owned());
    }
    if last_attempt.is_some_and(|at| now - at < floor) {
        return (false, "floor".to_owned());
    }
    if owed {
        return (true, "signal".to_owned());
    }
    let why = if first_tick {
        CONTRACT.first_tick.clone()
    } else {
        "heartbeat".to_owned()
    };
    (true, why)
}

/// The floor the job reads, `KS_PG_SILVER_INTERVAL_S` seconds (600 unset),
/// as `int(os.getenv(…))` reads it; None for a value it would refuse.
pub fn floor_from_env() -> Option<TimeDelta> {
    let given = std::env::var(&CONTRACT.floor_env).ok();
    let seconds = match given.as_deref() {
        None => CONTRACT.floor_default_s,
        Some(text) => crate::py::int_of_text(text).and_then(|(negative, digits)| {
            let value: i64 = digits.parse().ok()?;
            Some(if negative { -value } else { value })
        })?,
    };
    Some(TimeDelta::seconds(seconds))
}

// ─── one run ─────────────────────────────────────────────────────────────────

/// What a run is given.
#[derive(Clone, Debug)]
pub struct Settings {
    /// Each statement's bound, `KS_PG_TIMEOUT`, as the pool's command
    /// timeout bounds Python's.
    pub timeout: Duration,
    pub floor: TimeDelta,
    /// When this process last started a run of the target, if it did:
    /// Python's `_pg_derive_started` (DN-05a). The floor counts from the
    /// later of it and the journal's last attempt, or a run whose journal
    /// row could not be written would be followed by another every minute.
    pub last_started: Option<DateTime<Utc>>,
}

/// A step's failure: the stage it is journalled under and what went wrong.
struct Failed {
    stage: &'static str,
    error: String,
}

fn failed(stage: &'static str) -> impl Fn(PgError) -> Failed {
    move |error| Failed {
        stage,
        error: error.to_string(),
    }
}

/// One run of the job into the shadow, its answer in Python's keys:
/// `{"skipped": true, "reason": …}`, or the derivation's result with the
/// parse's under `order_utm`, the capture's under `order_channel_verdicts`
/// and the seed's under `seed` when this run took one. `first_tick` is the
/// process's first run; `seed` copies the live UTM table and verdict log
/// again before the parse, which a shadow never seeded does anyway.
pub async fn run_shadow(
    pool: &PgPool,
    settings: &Settings,
    force: bool,
    first_tick: bool,
    seed: bool,
) -> Value {
    let statements = Target::Shadow.statements();
    let trigger = match decide(pool, Target::Shadow, settings, force, first_tick).await {
        Ok(trigger) => trigger,
        Err(skip) => return skip,
    };
    let mut result = derive(pool, statements, settings, &trigger).await;
    match ensure_seeded(pool, statements, &CONTRACT.seed, settings.timeout, seed).await {
        Ok(copied) => {
            if let Some((utm_rows, verdict_rows)) = copied {
                result.insert(
                    "seed".to_owned(),
                    json!({"order_utm": utm_rows, "order_channel_verdicts": verdict_rows}),
                );
            }
        }
        Err(error) => {
            // No parse into a table that is not the live one's copy: its
            // first parse would read every order as new.
            let error = format!("seed: {error}");
            tracing::error!("К3 shadow: the seed failed: {error}");
            watermark::mark_failed(pool, settings.timeout, &CONTRACT.seed.state_row, &error).await;
            result.insert(
                "seed".to_owned(),
                json!({"status": "error", "error": error}),
            );
            result.insert(
                "order_utm".to_owned(),
                json!({"status": "error", "error": "not parsed: the shadow is not seeded"}),
            );
            return Value::Object(result);
        }
    }
    parse_and_capture(pool, statements, settings, &mut result).await;
    Value::Object(result)
}

/// The live run, for a caller that [`decide`]d it is due and holds the job's
/// lease and web's heavy-job lock: Silver and Gold rebuilt, validated and
/// journalled, the signal settled, then the parse and its capture, whatever
/// the derivation did. The answer in Python's keys, the capture's beside
/// them as the shadow has it.
pub async fn run_live(pool: &PgPool, settings: &Settings, trigger: &str) -> Value {
    let statements = Target::Live.statements();
    let mut result = derive(pool, statements, settings, trigger).await;
    parse_and_capture(pool, statements, settings, &mut result).await;
    Value::Object(result)
}

/// The run's last step, in a try of its own as Python's is: nothing is
/// computed from the UTM table, so a derivation that failed does not stop it.
async fn parse_and_capture(
    pool: &PgPool,
    s: &'static Statements,
    settings: &Settings,
    result: &mut Map<String, Value>,
) {
    let parsed = parse_utm(pool, s, settings).await;
    let committed = parsed.get("status").is_none();
    result.insert("order_utm".to_owned(), parsed);
    if committed {
        result.insert(
            "order_channel_verdicts".to_owned(),
            capture_verdicts(pool, s, settings).await,
        );
    }
}

/// The signal read and the decision: the trigger to journal the run under,
/// or Python's skip record.
pub async fn decide(
    pool: &PgPool,
    target: Target,
    settings: &Settings,
    force: bool,
    first_tick: bool,
) -> Result<String, Value> {
    let s = target.statements();
    let unreadable =
        |why: String| json!({"skipped": true, "reason": format!("signal unreadable: {why}")});
    match k2_live::revision_differs(pool).await {
        Ok(None) => {}
        Ok(Some(why)) => return Err(unreadable(why)),
        Err(error) => return Err(unreadable(error.to_string())),
    }
    let read = async {
        let mut owed = read_owed(pool, s, settings.timeout).await?;
        if let Settling::Shadow { built } = &s.settling {
            let row = within(
                settings.timeout,
                sqlx::query(static_text(built))
                    .bind(CONTRACT.layer.as_str())
                    .fetch_optional(pool),
            )
            .await?;
            (owed.built, owed.built_at) = match row {
                Some(row) => (
                    row.try_get::<Option<i64>, _>(0)
                        .map_err(PgError::Sql)?
                        .unwrap_or(0),
                    row.try_get(1).map_err(PgError::Sql)?,
                ),
                None => (0, None),
            };
        }
        let last_attempt: Option<DateTime<Utc>> = within(
            settings.timeout,
            sqlx::query_scalar(static_text(&s.last_attempt))
                .bind(CONTRACT.layer.as_str())
                .fetch_one(pool),
        )
        .await?;
        Ok::<_, PgError>((owed, last_attempt))
    };
    let (owed, last_attempt) = read.await.map_err(|e| unreadable(e.to_string()))?;
    let (run, why) = due(
        owed.requested,
        owed.built,
        owed.built_at,
        last_attempt.max(settings.last_started),
        Utc::now(),
        settings.floor,
        first_tick,
        force,
    );
    if run {
        Ok(why)
    } else {
        Err(json!({"skipped": true, "reason": why}))
    }
}

/// The live signal's row, as `pg_derivation.read_owed` reads it.
struct Owed {
    requested: i64,
    built: i64,
    built_at: Option<DateTime<Utc>>,
}

async fn read_owed(
    pool: &PgPool,
    s: &'static Statements,
    timeout: Duration,
) -> Result<Owed, PgError> {
    let row = within(
        timeout,
        sqlx::query(static_text(&s.read_owed))
            .bind(CONTRACT.layer.as_str())
            .fetch_optional(pool),
    )
    .await?
    .ok_or_else(|| {
        PgError::Config(format!(
            "meta.derivation_signal has no row for layer '{}'",
            CONTRACT.layer
        ))
    })?;
    Ok(Owed {
        requested: row.try_get(0).map_err(PgError::Sql)?,
        built: row.try_get(1).map_err(PgError::Sql)?,
        built_at: row.try_get(2).map_err(PgError::Sql)?,
    })
}

/// The statements are the contract's, which is `'static`; sqlx takes only
/// `'static` text.
fn static_text(text: &'static str) -> &'static str {
    text
}

/// `_derive_and_journal_pg_layers`: the rebuilds, the validation, the
/// signal settled (the live run's alone) and the journal row, or the stage
/// that failed, its failure row and a journal row that says so.
async fn derive(
    pool: &PgPool,
    s: &'static Statements,
    settings: &Settings,
    trigger: &str,
) -> Map<String, Value> {
    let started = Utc::now();
    let mut counts = Counts::default();
    let mut seen: Option<i64> = None;
    let outcome = async {
        let owed = read_owed(pool, s, settings.timeout)
            .await
            .map_err(failed("signal"))?;
        seen = Some(owed.requested);
        let silver = rebuild(pool, &s.silver, &s.watermark_ok, settings.timeout)
            .await
            .map_err(failed("silver.orders"))?;
        counts.silver_rows = Some(silver.0);
        let gold = rebuild(pool, &s.gold, &s.watermark_ok, settings.timeout)
            .await
            .map_err(failed("gold.daily_revenue"))?;
        counts.gold_rows = Some(gold.0);
        counts.gold_cells = gold.1;
        let validation = validate(pool, s, settings.timeout)
            .await
            .map_err(failed("validation"))?;
        let passed = validation["passed"].as_bool() == Some(true);
        settle(pool, s, settings.timeout, owed.requested, started, passed)
            .await
            .map_err(failed("validation"))?;
        let run_id = journal(
            pool,
            s,
            settings.timeout,
            Journal {
                trigger,
                started,
                requested_seen: seen,
                counts: &counts,
                validation: Some(&validation),
                error: None,
            },
        )
        .await
        .map_err(failed("validation"))?;
        clear_tail_failures(pool, s, settings.timeout).await;
        Ok::<_, Failed>((run_id, passed))
    }
    .await;
    let mut result = Map::new();
    match outcome {
        Ok((run_id, passed)) => {
            result.insert("status".into(), json!("success"));
            result.insert("trigger".into(), json!(trigger));
            result.insert("requested_seen".into(), json!(seen));
            counts.put(&mut result);
            result.insert("validation_passed".into(), json!(passed));
            result.insert("run_id".into(), json!(run_id));
        }
        Err(Failed { stage, error }) => {
            tracing::error!(
                "Postgres derivation ({}) failed at {stage}: {error}",
                s.word
            );
            let state_row = match stage {
                "silver.orders" => Some(&s.silver.state_row),
                "gold.daily_revenue" => Some(&s.gold.state_row),
                "validation" => Some(&s.runs_state_row),
                _ => None,
            };
            if let Some(state_row) = state_row {
                watermark::mark_failed(pool, settings.timeout, state_row, &error).await;
            }
            let said = format!("{stage}: {error}");
            if let Err(journal_error) = journal(
                pool,
                s,
                settings.timeout,
                Journal {
                    trigger,
                    started,
                    requested_seen: seen,
                    counts: &counts,
                    validation: None,
                    error: Some(&said),
                },
            )
            .await
            {
                tracing::error!("Postgres derivation journal unwritable: {journal_error}");
            }
            result.insert("status".into(), json!("error"));
            result.insert("stage".into(), json!(stage));
            result.insert("error".into(), json!(error));
            result.insert("trigger".into(), json!(trigger));
        }
    }
    result
}

/// `pg_derivation.complete` and, after a run that passed its validation,
/// `heal_dropped_marks`; nothing for the shadow. A debt that could not be
/// settled is the run's failure, as in Python; a heal that failed is not:
/// the next validated run clears the count.
async fn settle(
    pool: &PgPool,
    s: &'static Statements,
    timeout: Duration,
    seen: i64,
    started: DateTime<Utc>,
    passed: bool,
) -> Result<(), PgError> {
    let Settling::Live {
        complete,
        heal,
        heal_state_row,
        heal_margin,
    } = &s.settling
    else {
        return Ok(());
    };
    within(
        timeout,
        sqlx::query(static_text(complete))
            .bind(seen)
            .bind(CONTRACT.layer.as_str())
            .execute(pool),
    )
    .await?;
    if !passed {
        return Ok(());
    }
    let healed = within(
        timeout,
        sqlx::query(static_text(heal))
            .bind(heal_state_row.as_str())
            .bind(started)
            .bind(*heal_margin)
            .execute(pool),
    )
    .await;
    match healed {
        Ok(done) if done.rows_affected() > 0 => tracing::info!(
            "dropped derivation marks healed by the rebuild started at {}",
            isoformat(started)
        ),
        Ok(_) => {}
        Err(error) => tracing::warn!("dropped derivation marks not healed: {error}"),
    }
    Ok(())
}

/// `pg_derivation.clear_tail_failures`: never fails the run, which has
/// already succeeded; a count left standing is cleared by the next one.
async fn clear_tail_failures(pool: &PgPool, s: &'static Statements, timeout: Duration) {
    let cleared = within(
        timeout,
        sqlx::query(static_text(&s.tail_ok))
            .bind(s.runs_state_row.as_str())
            .execute(pool),
    )
    .await;
    if let Err(error) = cleared {
        tracing::warn!("derivation tail failures not cleared ({}): {error}", s.word);
    }
}

/// The counts a run journals: `silver_rows`, `gold_rows`, `gold_cells`.
/// `profile_rows` is NULL since the owner's decision O6.
#[derive(Default)]
struct Counts {
    silver_rows: Option<i64>,
    gold_rows: Option<i64>,
    gold_cells: Option<i64>,
}

impl Counts {
    fn put(&self, result: &mut Map<String, Value>) {
        for (key, value) in [
            ("silver_rows", self.silver_rows),
            ("gold_rows", self.gold_rows),
            ("gold_cells", self.gold_cells),
        ] {
            if let Some(value) = value {
                result.insert(key.into(), json!(value));
            }
        }
    }
}

/// `rebuild_silver` or `rebuild_gold`: in one transaction, the lock bound,
/// the clear, the insert, the counts and the state row. The rows and, for
/// Gold, the roll-up cells.
async fn rebuild(
    pool: &PgPool,
    step: &'static Rebuild,
    watermark_ok: &'static str,
    timeout: Duration,
) -> Result<(i64, Option<i64>), PgError> {
    let mut tx = within(timeout, pool.begin()).await?;
    let conn: &mut PgConnection = &mut tx;
    for sql in [&step.lock_timeout, &step.clear, &step.insert] {
        within(timeout, sqlx::query(static_text(sql)).execute(&mut *conn)).await?;
    }
    let rows: i64 = within(
        timeout,
        sqlx::query_scalar(static_text(&step.count)).fetch_one(&mut *conn),
    )
    .await?;
    let cells: Option<i64> = match &step.cells {
        Some(sql) => Some(
            within(
                timeout,
                sqlx::query_scalar(static_text(sql)).fetch_one(&mut *conn),
            )
            .await?,
        ),
        None => None,
    };
    within(
        timeout,
        sqlx::query(watermark_ok)
            .bind(step.state_row.as_str())
            .bind(rows)
            .execute(&mut *conn),
    )
    .await?;
    within(timeout, tx.commit()).await?;
    Ok((rows, cells))
}

// ─── the validation ──────────────────────────────────────────────────────────

/// `0.01` as Python's float, exactly as far as a NUMERIC can say it: the
/// double nearest 0.01 is 0.01000000000000000020816681711721685…, and
/// `abs(a - b) < 0.01` compares a `Decimal` with it exactly. A NUMERIC of 28
/// places or fewer is below that double when, and only when, it is at most
/// this, its first 28 places — so a difference of exactly one kopeck passes,
/// as it does in Python.
static UNDER_PYTHONS_CENT: LazyLock<Decimal> = LazyLock::new(|| {
    Decimal::from_str("0.0100000000000000002081668171").expect("28 places is a Decimal")
});

fn within_a_cent(a: Decimal, b: Decimal) -> bool {
    (a - b).abs() <= *UNDER_PYTHONS_CENT
}

/// `float(d)` of a NUMERIC: the nearest double, as Python rounds it.
fn py_float(d: Decimal) -> f64 {
    d.to_string()
        .parse()
        .expect("a Decimal's text reads as a float")
}

/// `datetime.isoformat()` of an aware UTC instant, as asyncpg hands one to
/// Python: the fraction only when it is not zero.
pub fn isoformat(at: DateTime<Utc>) -> String {
    if at.timestamp_subsec_micros() == 0 {
        at.format("%Y-%m-%dT%H:%M:%S+00:00").to_string()
    } else {
        at.format("%Y-%m-%dT%H:%M:%S%.6f+00:00").to_string()
    }
}

/// `pg_derivation.validate`: the checks over the derived tables from one
/// snapshot, and the document the journal keeps.
async fn validate(
    pool: &PgPool,
    s: &'static Statements,
    timeout: Duration,
) -> Result<Value, PgError> {
    let known: Vec<String> = CONTRACT.known_sales_types.clone();
    let mut tx = within(timeout, pool.begin()).await?;
    let conn: &mut PgConnection = &mut tx;
    within(
        timeout,
        sqlx::query(transaction_mode(s)).execute(&mut *conn),
    )
    .await?;
    let totals = within(
        timeout,
        sqlx::query(static_text(&s.totals))
            .bind(&known)
            .fetch_one(&mut *conn),
    )
    .await?;
    let mut counted = [0_i64; 3];
    for (sql, count) in [&s.missing, &s.extra, &s.rollup]
        .into_iter()
        .zip(&mut counted)
    {
        *count = within(
            timeout,
            sqlx::query_scalar(static_text(sql)).fetch_one(&mut *conn),
        )
        .await?;
    }
    let [missing, extra, rollup] = counted;
    let get = |name: &str| totals.try_get::<Decimal, _>(name).map_err(PgError::Sql);
    let bronze_orders: i64 = totals.try_get("bronze_orders").map_err(PgError::Sql)?;
    let silver_rows: i64 = totals.try_get("silver_rows").map_err(PgError::Sql)?;
    let high_water: Option<DateTime<Utc>> = totals
        .try_get("bronze_max_mirrored_at")
        .map_err(PgError::Sql)?;
    let (silver_revenue, gold_revenue, gold_revenue_known) = (
        get("silver_revenue")?,
        get("gold_revenue")?,
        get("gold_revenue_known")?,
    );
    let partition_exhaustive = within_a_cent(silver_revenue, gold_revenue_known);
    let mut unknown = Vec::new();
    if !partition_exhaustive {
        let rows = within(
            timeout,
            sqlx::query(static_text(&s.unknown))
                .bind(&known)
                .fetch_all(&mut *conn),
        )
        .await?;
        for row in rows {
            let sales_type: Option<String> = row.try_get("sales_type").map_err(PgError::Sql)?;
            let revenue: Decimal = row.try_get("revenue").map_err(PgError::Sql)?;
            unknown.push(json!({"sales_type": sales_type, "revenue": py_float(revenue)}));
        }
    }
    within(timeout, tx.commit()).await?;

    let row_count_match = bronze_orders == silver_rows;
    let checksum_match = within_a_cent(silver_revenue, gold_revenue);
    let cells_match = missing == 0 && extra == 0;
    let rollup_match = rollup == 0;
    let mut document = Map::new();
    document.insert(
        CONTRACT.high_water.clone(),
        json!(high_water.map(isoformat)),
    );
    for (key, value) in [
        (
            "passed",
            json!(row_count_match && checksum_match && cells_match && rollup_match),
        ),
        ("row_count_match", json!(row_count_match)),
        ("checksum_match", json!(checksum_match)),
        ("cells_match", json!(cells_match)),
        ("rollup_match", json!(rollup_match)),
        ("partition_exhaustive", json!(partition_exhaustive)),
        ("bronze_orders", json!(bronze_orders)),
        ("silver_rows", json!(silver_rows)),
        ("silver_revenue", json!(py_float(silver_revenue))),
        ("gold_revenue", json!(py_float(gold_revenue))),
        ("gold_revenue_known", json!(py_float(gold_revenue_known))),
        ("missing_cells", json!(missing)),
        ("extra_cells", json!(extra)),
        ("rollup_mismatch_cells", json!(rollup)),
        ("unknown_sales_types", Value::Array(unknown)),
    ] {
        document.insert(key.to_owned(), value);
    }
    Ok(Value::Object(document))
}

/// asyncpg's `BEGIN ISOLATION LEVEL … READ ONLY` for the contract's
/// options, as the transaction's first statement.
fn transaction_mode(s: &Statements) -> &'static str {
    match (s.validation_isolation.as_str(), s.validation_readonly) {
        ("repeatable_read", true) => "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
        other => panic!("no transaction mode for {other:?}: the contract moved"),
    }
}

// ─── the journal ─────────────────────────────────────────────────────────────

struct Journal<'a> {
    trigger: &'a str,
    started: DateTime<Utc>,
    requested_seen: Option<i64>,
    counts: &'a Counts,
    validation: Option<&'a Value>,
    error: Option<&'a str>,
}

/// `pg_derivation.record_run`: one row and the bound, in one transaction.
async fn journal(
    pool: &PgPool,
    s: &'static Statements,
    timeout: Duration,
    run: Journal<'_>,
) -> Result<i64, PgError> {
    let int4 = |count: Option<i64>| -> Result<Option<i32>, PgError> {
        count
            .map(|n| {
                i32::try_from(n)
                    .map_err(|_| PgError::Config(format!("{n} is past an INTEGER column")))
            })
            .transpose()
    };
    let passed = run
        .validation
        .and_then(|v| v.get("passed"))
        .and_then(Value::as_bool);
    let mut tx = within(timeout, pool.begin()).await?;
    let run_id: i64 = within(
        timeout,
        sqlx::query_scalar(static_text(&s.journal_insert))
            .bind(CONTRACT.layer.as_str())
            .bind(run.trigger)
            .bind(run.started)
            .bind(Utc::now())
            .bind(run.requested_seen)
            .bind(int4(run.counts.silver_rows)?)
            .bind(int4(run.counts.gold_rows)?)
            .bind(int4(run.counts.gold_cells)?)
            .bind(None::<i32>)
            .bind(passed)
            .bind(run.validation.map(Value::to_string))
            .bind(run.error.map(|e| e.chars().take(4000).collect::<String>()))
            .fetch_one(&mut *tx),
    )
    .await?;
    within(
        timeout,
        sqlx::query(static_text(&s.journal_bound))
            .bind(run_id - CONTRACT.runs_kept)
            .execute(&mut *tx),
    )
    .await?;
    within(timeout, tx.commit()).await?;
    Ok(run_id)
}

// ─── the UTM parse ───────────────────────────────────────────────────────────

/// `pg_utm_parse.parse_incremental`: in one transaction, the lock bound and
/// the parse's advisory key, what is new or changed, each parsed by
/// [`utm::columns`] and upserted, the table's count and its state row. The
/// verdict log's capture follows it once it has committed
/// ([`capture_verdicts`]). Never raises: a failure is the parse's own,
/// stamped on its state row, never the derivation's.
async fn parse_utm(pool: &PgPool, s: &'static Statements, settings: &Settings) -> Value {
    let started = Instant::now();
    match parse_utm_once(pool, s, settings.timeout).await {
        Ok((parsed, rows)) => json!({
            "parsed": parsed,
            "rows": rows,
            "duration_ms": u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        }),
        Err(error) => {
            let error = error.to_string();
            tracing::error!(
                "Order UTM parse ({}) failed after the derivation: {error}",
                s.word
            );
            watermark::mark_failed(pool, settings.timeout, &s.utm_state_row, &error).await;
            json!({"status": "error", "error": error})
        }
    }
}

async fn parse_utm_once(
    pool: &PgPool,
    s: &'static Statements,
    timeout: Duration,
) -> Result<(usize, i64), PgError> {
    let mut tx = within(timeout, pool.begin()).await?;
    let conn: &mut PgConnection = &mut tx;
    within(
        timeout,
        sqlx::query(static_text(&s.utm_lock_timeout)).execute(&mut *conn),
    )
    .await?;
    within(
        timeout,
        sqlx::query(static_text(&s.utm_advisory))
            .bind(s.utm_advisory_key)
            .execute(&mut *conn),
    )
    .await?;
    let records = within(
        timeout,
        sqlx::query(static_text(&s.utm_select)).fetch_all(&mut *conn),
    )
    .await?;
    for record in &records {
        let order_id: i32 = record.try_get(0).map_err(PgError::Sql)?;
        let comment: Option<String> = record.try_get(1).map_err(PgError::Sql)?;
        let updated_at: Option<DateTime<Utc>> = record.try_get(2).map_err(PgError::Sql)?;
        let mut upsert = sqlx::query(static_text(&s.utm_upsert)).bind(order_id);
        for column in utm::columns(comment.as_deref()) {
            upsert = upsert.bind(column);
        }
        within(timeout, upsert.bind(updated_at).execute(&mut *conn)).await?;
    }
    let total: i64 = within(
        timeout,
        sqlx::query_scalar(static_text(&s.utm_count)).fetch_one(&mut *conn),
    )
    .await?;
    within(
        timeout,
        sqlx::query(static_text(&s.utm_watermark_ok))
            .bind(s.utm_state_row.as_str())
            .bind(total)
            .execute(&mut *conn),
    )
    .await?;
    within(timeout, tx.commit()).await?;
    Ok((records.len(), total))
}

// ─── the seed ────────────────────────────────────────────────────────────────

/// Seeds the shadow when asked to, or when it never was (the seed's state
/// row has no success): the counts copied, or None when it was seeded.
async fn ensure_seeded(
    pool: &PgPool,
    s: &'static Statements,
    seed: &'static Seed,
    timeout: Duration,
    force: bool,
) -> Result<Option<(u64, u64)>, PgError> {
    if !force {
        let seeded: Option<Option<DateTime<Utc>>> = within(
            timeout,
            sqlx::query_scalar(static_text(&seed.seeded))
                .bind(seed.state_row.as_str())
                .fetch_optional(pool),
        )
        .await?;
        if matches!(seeded, Some(Some(_))) {
            return Ok(None);
        }
    }
    copy_live(pool, s, seed, timeout).await.map(Some)
}

/// One transaction: the snapshot's isolation, the shadow parse's lock bound
/// and key, each shadow cleared and copied from its live table, the shadow
/// UTM table's state row and the seed's. The UTM rows and verdicts copied.
async fn copy_live(
    pool: &PgPool,
    s: &'static Statements,
    seed: &'static Seed,
    timeout: Duration,
) -> Result<(u64, u64), PgError> {
    let mut tx = within(timeout, pool.begin()).await?;
    let conn: &mut PgConnection = &mut tx;
    for statement in [&seed.isolation, &s.utm_lock_timeout] {
        within(
            timeout,
            sqlx::query(static_text(statement)).execute(&mut *conn),
        )
        .await?;
    }
    within(
        timeout,
        sqlx::query(static_text(&s.utm_advisory))
            .bind(s.utm_advisory_key)
            .execute(&mut *conn),
    )
    .await?;
    within(
        timeout,
        sqlx::query(static_text(&seed.utm_clear)).execute(&mut *conn),
    )
    .await?;
    let utm_rows = within(
        timeout,
        sqlx::query(static_text(&seed.utm_copy)).execute(&mut *conn),
    )
    .await?
    .rows_affected();
    within(
        timeout,
        sqlx::query(static_text(&seed.verdicts_clear)).execute(&mut *conn),
    )
    .await?;
    let verdict_rows = within(
        timeout,
        sqlx::query(static_text(&seed.verdicts_copy)).execute(&mut *conn),
    )
    .await?
    .rows_affected();
    let count = i64::try_from(utm_rows).unwrap_or(i64::MAX);
    for (statement, state_row) in [
        (&s.utm_watermark_ok, &s.utm_state_row),
        (&s.watermark_ok, &seed.state_row),
    ] {
        within(
            timeout,
            sqlx::query(static_text(statement))
                .bind(state_row.as_str())
                .bind(count)
                .execute(&mut *conn),
        )
        .await?;
    }
    within(timeout, tx.commit()).await?;
    Ok((utm_rows, verdict_rows))
}

// ─── the verdict log ─────────────────────────────────────────────────────────

/// Why a capture kept nothing.
enum Refused {
    /// Its self-check: `CaptureRefused`.
    SelfCheck(String),
    Pg(PgError),
}

impl From<PgError> for Refused {
    fn from(error: PgError) -> Refused {
        Refused::Pg(error)
    }
}

/// `pg_utm_parse.capture_verdicts(conn, full=False)` after a committed
/// parse: with `KS_ANALYTICS_CAPTURES` off, nothing (`run_own_transaction`'s
/// `False`); else the rows appended, or the failure stamped on the
/// capture's state row and answered. Never raises.
async fn capture_verdicts(pool: &PgPool, s: &'static Statements, settings: &Settings) -> Value {
    let c = &s.capture;
    if !catalogue_versions::captures_on() {
        return json!({"skipped": "captures are off"});
    }
    match capture_once(pool, c, settings.timeout).await {
        Ok(appended) => json!({"appended": appended}),
        Err(refused) => {
            let reason = match refused {
                Refused::SelfCheck(text) => format!("{}CaptureRefused: {text}", c.self_check_mark),
                Refused::Pg(error) => error.to_string(),
            };
            tracing::error!("capture failed: {} ({}): {reason}", c.state_row, s.word);
            watermark::mark_failed(pool, settings.timeout, &c.state_row, &reason).await;
            json!({"status": "error", "error": reason})
        }
    }
}

/// `_append_verdicts` in a transaction of its own: the parse's lock bound and
/// key, the clock, the orders not logged yet and which of them the current
/// rules would not decide as stored, the rows, the self-check, the stamp.
async fn capture_once(
    pool: &PgPool,
    c: &'static Capture,
    timeout: Duration,
) -> Result<u64, Refused> {
    let mut tx = within(timeout, pool.begin()).await?;
    let conn: &mut PgConnection = &mut tx;
    within(
        timeout,
        sqlx::query(static_text(&c.lock_timeout)).execute(&mut *conn),
    )
    .await?;
    within(
        timeout,
        sqlx::query(static_text(&c.advisory))
            .bind(c.advisory_key)
            .execute(&mut *conn),
    )
    .await?;
    let known_from: DateTime<Utc> = within(
        timeout,
        sqlx::query_scalar(static_text(&c.clock)).fetch_one(&mut *conn),
    )
    .await?;
    let unlogged = within(
        timeout,
        sqlx::query(static_text(&c.unlogged)).fetch_all(&mut *conn),
    )
    .await?;
    let earlier = not_these_rules(&unlogged, &c.verdict_columns).map_err(PgError::Sql)?;
    let appended = within(
        timeout,
        sqlx::query(static_text(&c.insert))
            .bind(known_from)
            .bind(c.rule_version.as_str())
            .bind(c.kind.as_str())
            .bind(earlier)
            .bind(c.earlier_rules.as_str())
            .execute(&mut *conn),
    )
    .await?
    .rows_affected();
    let check = within(
        timeout,
        sqlx::query(static_text(&c.check)).fetch_one(&mut *conn),
    )
    .await?;
    let count = |name: &str| check.try_get::<i64, _>(name).map_err(PgError::Sql);
    let ids = |name: &str| {
        check
            .try_get::<Option<Vec<i32>>, _>(name)
            .map(Option::unwrap_or_default)
            .map_err(PgError::Sql)
    };
    let (differing, mishashed) = (count("differing")?, count("mishashed")?);
    if differing != 0 || mishashed != 0 {
        // Dropped without a commit: nothing appended.
        return Err(Refused::SelfCheck(format!(
            "{differing} order(s) whose latest captured verdict is not {}'s after the \
             capture (e.g. {:?}), {mishashed} whose latest row_hash is not its columns' \
             (e.g. {:?}); nothing appended",
            c.utm_table,
            ids("differing_ids")?,
            ids("mishashed_ids")?,
        )));
    }
    within(
        timeout,
        sqlx::query(static_text(&c.watermark_ok))
            .bind(c.state_row.as_str())
            .bind(i64::try_from(appended).unwrap_or(i64::MAX))
            .execute(&mut *conn),
    )
    .await?;
    within(timeout, tx.commit()).await?;
    Ok(appended)
}

/// `pg_utm_parse.not_these_rules`: of the orders not logged yet, those whose
/// stored verdict is not what [`utm::columns`] makes of their comment today.
fn not_these_rules(
    records: &[sqlx::postgres::PgRow],
    verdict_columns: &[String],
) -> Result<Vec<i32>, sqlx::Error> {
    let index: Vec<usize> = verdict_columns
        .iter()
        .map(|name| {
            utm::VERDICT_COLUMNS
                .iter()
                .position(|column| column == name)
                .expect("Capture::read holds every verdict column to the parse's")
        })
        .collect();
    let mut out = Vec::new();
    for record in records {
        let comment: Option<String> = record.try_get("manager_comment")?;
        let decided = utm::columns(comment.as_deref());
        for (name, &at) in verdict_columns.iter().zip(&index) {
            let stored: Option<String> = record.try_get(name.as_str())?;
            if decided[at] != stored {
                out.push(record.try_get::<i32, _>("order_id")?);
                break;
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_contract_reads() {
        assert_eq!(CONTRACT.layer, "warehouse");
        assert!(matches!(&CONTRACT.shadow.settling,
            Settling::Shadow { built } if built.contains("derivation_runs_rust")));
        assert!(matches!(&CONTRACT.live.settling,
            Settling::Live { heal_margin, .. } if heal_margin.microseconds == 30_000_000));
        assert_eq!(CONTRACT.heartbeat, TimeDelta::minutes(60));
    }

    #[test]
    fn a_kopeck_is_under_pythons_cent_and_a_hair_more_is_not() {
        let d = |text: &str| Decimal::from_str(text).expect("a decimal");
        assert!(within_a_cent(d("100.01"), d("100.00")));
        assert!(within_a_cent(d("100.00"), d("100.01")));
        assert!(!within_a_cent(d("100.02"), d("100.00")));
        assert!(within_a_cent(d("0.0100000000000000002081668171"), d("0")));
        assert!(!within_a_cent(d("0.0100000000000000002081668172"), d("0")));
    }

    #[test]
    fn isoformat_drops_a_zero_fraction() {
        let at = DateTime::parse_from_rfc3339("2026-12-11T10:00:00Z")
            .expect("an instant")
            .with_timezone(&Utc);
        assert_eq!(isoformat(at), "2026-12-11T10:00:00+00:00");
        let at = at + TimeDelta::microseconds(120);
        assert_eq!(isoformat(at), "2026-12-11T10:00:00.000120+00:00");
    }
}
