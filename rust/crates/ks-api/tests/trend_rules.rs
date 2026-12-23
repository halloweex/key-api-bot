//! The chart's rules: what stands beside what under the bars, and what the
//! two badges over them say.
//!
//! THE COMPARISON IS THE WHOLE PERIOD'S (the owner's decision of 2026-11-12).
//! This month and this week run to today and are drawn to their last day,
//! with forecast bars on the days ahead. The line under them is the window
//! before the whole of it, day by day — for November the thirty days before
//! it, for a week the week before, Monday beside Monday — and the growth badge
//! adds up the days through today on both sides. Until then the comparison was
//! that of the days so far, and a forecast day stood beside the day as many
//! days back as there were forecast days: on 12 November the line under 19–30
//! November drew 1–12 November, the month's own days.
//!
//! THE FORECAST BADGE IS WHAT THE BARS ADD UP TO. A day with a forecast stands
//! at the larger of its actual and its forecast, so today's sales so far are
//! not counted again inside its forecast, a day that beat its forecast adds
//! nothing, and the week counts the days behind it. Until 2026-11-05 the month
//! counted today twice and the week began today.
//!
//! THE FORECAST IS THE STORED ONE (the owner's decision of 2026-11-04): what a
//! training left in the table for the days from today on, retail alone, and
//! never the model run on the request.
//!
//! In `named` every day's revenue names its day, so a line that reads the
//! wrong day says which one it read.

use std::future::{Future, ready};
use std::sync::Mutex;

use chrono::{DateTime, Datelike, NaiveDate, Utc};
use ks_api::outage::ReadError;
use ks_api::trend::{DayRow, Gold, PredictionRow, SilverFilter, revenue_trend};
use serde_json::{Value, json};

type Window = (NaiveDate, NaiveDate);

/// Gold with a row for every day through `today`, and a stored forecast of
/// retail, the one sales type trained.
struct Shop {
    today: NaiveDate,
    sold: fn(NaiveDate) -> f64,
    forecast: fn(NaiveDate) -> Option<f64>,
    /// What the series was read for, in order.
    windows: Mutex<Vec<Window>>,
    /// And the stored forecast.
    forecasts: Mutex<Vec<Window>>,
}

impl Gold for Shop {
    fn series(
        &self,
        start: NaiveDate,
        end: NaiveDate,
        _sales_type: &str,
        _source_id: Option<i32>,
    ) -> impl Future<Output = Result<Vec<DayRow>, ReadError>> + Send {
        self.windows.lock().unwrap().push((start, end));
        let rows = days(start, end)
            .into_iter()
            .filter(|day| *day <= self.today)
            .map(|date| DayRow {
                date,
                revenue: (self.sold)(date),
                orders: 1,
            })
            .collect();
        ready(Ok(rows))
    }

    fn stored_forecast(
        &self,
        start: NaiveDate,
        end: NaiveDate,
        sales_type: &str,
    ) -> impl Future<Output = Result<Vec<PredictionRow>, ReadError>> + Send {
        self.forecasts.lock().unwrap().push((start, end));
        let rows = days(start, end)
            .into_iter()
            .filter(|_| sales_type == "retail")
            .filter_map(|date| {
                (self.forecast)(date).map(|revenue| PredictionRow {
                    date,
                    revenue: Some(revenue),
                    mae: None,
                    mape: None,
                    wape: None,
                    created_at: None,
                })
            })
            .collect();
        ready(Ok(rows))
    }

    fn silver_series(
        &self,
        _start: NaiveDate,
        _end: NaiveDate,
        _filter: &SilverFilter,
    ) -> impl Future<Output = Result<Vec<DayRow>, ReadError>> + Send {
        unreachable!("no filter here reads Silver");
        #[allow(unreachable_code)]
        ready(Ok(Vec::new()))
    }

    fn category_tree(
        &self,
        _category_id: i32,
    ) -> impl Future<Output = Result<Vec<i32>, ReadError>> + Send {
        unreachable!("no filter here reads a category");
        #[allow(unreachable_code)]
        ready(Ok(Vec::new()))
    }
}

fn day(iso: &str) -> NaiveDate {
    iso.parse().unwrap()
}

fn days(first: NaiveDate, last: NaiveDate) -> Vec<NaiveDate> {
    first.iter_days().take_while(|day| *day <= last).collect()
}

fn between(first: &str, last: &str) -> Vec<NaiveDate> {
    days(day(first), day(last))
}

/// A day's revenue that names the day: 2 October 2026 is 261002.
fn value(day: NaiveDate) -> f64 {
    f64::from(day.year() % 100) * 10_000.0 + f64::from(day.month() * 100 + day.day())
}

fn named(today: &str) -> Shop {
    Shop {
        today: day(today),
        sold: value,
        forecast: |_| Some(5_000.0),
        windows: Mutex::default(),
        forecasts: Mutex::default(),
    }
}

/// The route's answer at 13:00 UTC on the shop's own day.
fn ask(shop: &Shop, query: &str) -> Value {
    let now: DateTime<Utc> = shop.today.and_hms_opt(13, 0, 0).unwrap().and_utc();
    let body = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(revenue_trend(shop, query, now, || Ok(())))
        .expect("the route answers");
    serde_json::from_slice(&body).unwrap()
}

fn labels(days: &[NaiveDate]) -> Value {
    days.iter()
        .map(|day| day.format("%d.%m").to_string())
        .collect()
}

fn values(days: &[NaiveDate]) -> Value {
    days.iter().map(|day| json!(value(*day))).collect()
}

fn totals(current: f64, previous: f64, growth: f64) -> Value {
    json!({"current": current, "previous": previous, "growth_percent": growth})
}

// ─── The comparison ──────────────────────────────────────────────────────────

// Thursday 12 November 2026, the day it was decided.
const TODAY: &str = "2026-11-12";
const MONTH: &str = "period=month&compare_type=previous_period";

#[test]
fn the_line_runs_under_the_whole_month_day_by_day() {
    let out = ask(&named(TODAY), &format!("{MONTH}&include_forecast=true"));
    let november = between("2026-11-01", "2026-11-30");
    assert_eq!(out["labels"], labels(&november));
    // The thirty days before it.
    let before = between("2026-10-02", "2026-10-31");
    assert_eq!(out["comparison"]["revenue"], values(&before));
    assert_eq!(out["datasets"][1]["data"], values(&before));
    assert_eq!(
        out["comparison"]["period"],
        json!({"start": "2026-10-02", "end": "2026-10-31", "type": "previous_period"})
    );
    // The days ahead are forecast bars, not revenue.
    let mut sold = values(&november[..12]);
    sold.as_array_mut().unwrap().extend(vec![json!(0); 18]);
    assert_eq!(out["revenue"], sold);
}

/// 1–12 November beside 2–13 October, with the forecast drawn and without it.
#[test]
fn the_growth_badge_counts_the_days_so_far_on_both_sides() {
    let so_far = totals(3_133_278.0, 3_132_090.0, 0.0);
    let drawn = ask(&named(TODAY), &format!("{MONTH}&include_forecast=true"));
    assert_eq!(drawn["comparison"]["totals"], so_far);

    let plain = ask(&named(TODAY), MONTH);
    let days = between("2026-11-01", TODAY);
    assert_eq!(plain["labels"], labels(&days));
    let before = between("2026-10-02", "2026-10-13");
    assert_eq!(plain["comparison"]["revenue"], values(&before));
    assert_eq!(plain["comparison"]["totals"], so_far);
}

/// One read of one grain a window: the forecast days' comparison came from a
/// second read, of Silver, while the rest came from Gold.
#[test]
fn each_window_is_read_once() {
    let shop = named(TODAY);
    ask(&shop, &format!("{MONTH}&include_forecast=true"));
    assert_eq!(
        *shop.windows.lock().unwrap(),
        [
            (day("2026-11-01"), day(TODAY)),
            (day("2026-10-02"), day("2026-10-31")),
        ]
    );
}

/// The chart's default comparison: 1–12 November beside 1–12 November.
#[test]
fn a_year_ago_goes_day_by_day_to_the_months_end() {
    let query = "period=month&compare_type=year_ago&include_forecast=true";
    let out = ask(&named(TODAY), query);
    let year_ago = between("2025-11-01", "2025-11-30");
    assert_eq!(out["comparison"]["revenue"], values(&year_ago));
    let counted = totals(3_133_278.0, 3_013_278.0, 4.0);
    assert_eq!(out["comparison"]["totals"], counted);
}

/// A day the stored forecast lacks is not drawn, and the days after it keep
/// their own comparison: by date, never by place in a list.
#[test]
fn a_forecast_day_is_placed_by_its_date() {
    let shop = Shop {
        forecast: |day| (day.day() != 20).then_some(5_000.0),
        ..named(TODAY)
    };
    let out = ask(&shop, &format!("{MONTH}&include_forecast=true"));
    let mut drawn = between("2026-11-01", "2026-11-30");
    drawn.retain(|day| day.day() != 20);
    assert_eq!(out["labels"], labels(&drawn));
    let mut before = between("2026-10-02", "2026-10-31");
    before.retain(|day| *day != self::day("2026-10-21"));
    assert_eq!(out["comparison"]["revenue"], values(&before));
}

/// It set Monday to Thursday beside the Thursday to Sunday before.
#[test]
fn a_week_stands_monday_beside_monday() {
    let query = "period=week&compare_type=previous_period&include_forecast=true";
    let out = ask(&named(TODAY), query);
    assert_eq!(out["labels"], labels(&between("2026-11-09", "2026-11-15")));
    let before = between("2026-11-02", "2026-11-08");
    assert_eq!(out["comparison"]["revenue"], values(&before));
    let four_days = totals(1_044_442.0, 1_044_414.0, 0.0);
    assert_eq!(out["comparison"]["totals"], four_days);
}

/// Its days ahead are zeros on one side and whole days on the other: the
/// badge set three days of November beside eleven before them.
#[test]
fn a_range_into_the_future_counts_only_the_days_behind_it() {
    let query = "start_date=2026-11-10&end_date=2026-11-20&include_forecast=true";
    let out = ask(&named(TODAY), query);
    assert_eq!(out["labels"], labels(&between("2026-11-10", "2026-11-20")));
    let before = between("2026-10-30", "2026-11-09");
    assert_eq!(out["comparison"]["revenue"], values(&before));
    let three_days = totals(783_333.0, 783_162.0, 0.0);
    assert_eq!(out["comparison"]["totals"], three_days);
}

#[test]
fn a_past_month_is_compared_whole() {
    let out = ask(&named(TODAY), "period=last_month");
    assert_eq!(out["labels"], labels(&between("2026-10-01", "2026-10-31")));
    let before = between("2026-08-31", "2026-09-30");
    assert_eq!(out["comparison"]["revenue"], values(&before));
    let whole = totals(8_091_496.0, 8_088_296.0, 0.0);
    assert_eq!(out["comparison"]["totals"], whole);
}

/// 31 October beside a month back: September has thirty days.
#[test]
fn a_day_past_the_window_draws_zero() {
    let out = ask(&named("2026-10-31"), "period=month&compare_type=month_ago");
    assert_eq!(
        out["comparison"]["period"],
        json!({"start": "2026-09-01", "end": "2026-09-30", "type": "month_ago"})
    );
    let mut expected = values(&between("2026-09-01", "2026-09-30"));
    expected.as_array_mut().unwrap().push(json!(0));
    assert_eq!(out["comparison"]["revenue"], expected);
}

/// The first and last days that may be asked for, a range backwards across all
/// of them, and 29 February: what stands beside each stays on the calendar.
/// Eight routes answered such dates with a 500 until 2026-10-22.
#[test]
fn every_date_the_window_admits_is_answered_under_every_comparison() {
    for (start, end, drawn) in [
        ("2000-01-01", "2000-01-01", 1),
        ("2099-12-31", "2099-12-31", 1),
        ("2099-12-31", "2000-01-01", 0),
        ("2024-02-29", "2024-03-31", 32),
        ("2024-02-01", "2024-02-29", 29),
        ("2028-02-29", "2028-02-29", 1),
    ] {
        for compare in ["previous_period", "year_ago", "month_ago"] {
            let range = format!("start_date={start}&end_date={end}");
            let out = ask(&named(TODAY), &format!("{range}&compare_type={compare}"));
            let labels = out["labels"].as_array().unwrap();
            assert_eq!(labels.len(), drawn, "{range} {compare}");
            assert_eq!(out["comparison"]["period"]["type"], compare, "{range}");
        }
    }
}

#[test]
fn a_month_is_drawn_to_its_own_last_day() {
    for (today, last, window) in [
        ("2028-02-10", "2028-02-29", ("2028-01-03", "2028-01-31")),
        ("2026-12-05", "2026-12-31", ("2026-10-31", "2026-11-30")),
    ] {
        let out = ask(&named(today), &format!("{MONTH}&include_forecast=true"));
        let first = day(today).with_day(1).unwrap();
        assert_eq!(out["labels"], labels(&days(first, day(last))), "{today}");
        let (start, end) = window;
        let expected = json!({"start": start, "end": end, "type": "previous_period"});
        assert_eq!(out["comparison"]["period"], expected, "{today}");
    }
}

// ─── The forecast badge ──────────────────────────────────────────────────────

/// Wednesday 4 November: ₴100 on Monday, ₴200 on Tuesday, and today's sales
/// so far; ₴100 forecast for today and ₴1 000 for Thursday.
fn wednesday(sold: fn(NaiveDate) -> f64) -> Value {
    let shop = Shop {
        sold,
        forecast: |day| match day.day() {
            4 => Some(100.0),
            5 => Some(1_000.0),
            _ => None,
        },
        ..named("2026-11-04")
    };
    let forecast = &ask(&shop, "period=week&include_forecast=true")["forecast"];
    json!([
        forecast["actual_to_date"],
        forecast["predicted_remaining"],
        forecast["predicted_total"]
    ])
}

#[test]
fn today_below_its_forecast_adds_the_rest_of_it() {
    let badge = wednesday(|day| match day.day() {
        2 => 100.0,
        3 => 200.0,
        _ => 40.0,
    });
    assert_eq!(badge, json!([340.0, 1_060.0, 1_400.0]));
}

#[test]
fn a_day_that_beat_its_forecast_adds_nothing() {
    let badge = wednesday(|day| match day.day() {
        2 => 100.0,
        3 => 200.0,
        _ => 300.0,
    });
    assert_eq!(badge, json!([600.0, 1_000.0, 1_600.0]));
}

/// The month reads the stored forecast over its own days to its last, and
/// today is counted once.
#[test]
fn the_month_counts_today_once() {
    let shop = Shop {
        sold: |day| if day.day() == 12 { 300.0 } else { 0.0 },
        forecast: |day| Some(if day.day() == 12 { 100.0 } else { 1_000.0 }),
        ..named(TODAY)
    };
    let forecast = &ask(&shop, "period=month&include_forecast=true")["forecast"];
    let predictions = forecast["daily_predictions"].as_array().unwrap();
    assert_eq!(predictions.first().unwrap()["date"], TODAY);
    assert_eq!(predictions.last().unwrap()["date"], "2026-11-30");
    assert_eq!(forecast["actual_to_date"], 300.0);
    assert_eq!(forecast["predicted_total"], 18_300.0);
}

// ─── The stored forecast ─────────────────────────────────────────────────────

/// A training stores sixty days, and the page's date picker stops there.
#[test]
fn the_forecast_runs_from_today_to_sixty_days_ahead() {
    let shop = named(TODAY);
    let query = "start_date=2026-11-07&end_date=2027-12-17&include_forecast=true";
    let forecast = &ask(&shop, query)["forecast"];
    let predictions = forecast["daily_predictions"].as_array().unwrap();
    assert_eq!(predictions.len(), 61);
    assert_eq!(predictions[0]["date"], TODAY);
    assert_eq!(predictions[60]["date"], "2027-01-11");
    let read = [(day(TODAY), day("2027-01-11"))];
    assert_eq!(*shop.forecasts.lock().unwrap(), read);
}

/// It ended yesterday, or it starts past the horizon.
#[test]
fn a_range_with_no_day_in_that_window_reads_no_forecast() {
    for dates in [
        "start_date=2026-11-01&end_date=2026-11-11",
        "start_date=2027-01-12&end_date=2027-02-01",
    ] {
        let shop = named(TODAY);
        let out = ask(&shop, &format!("{dates}&include_forecast=true"));
        assert!(out.get("forecast").is_none(), "{dates}");
        assert!(shop.forecasts.lock().unwrap().is_empty(), "{dates}");
    }
}

/// The model used to run over any type's history all the same, and answered
/// numbers nobody had trained for.
#[test]
fn a_sales_type_never_trained_has_no_forecast() {
    let query = "period=month&sales_type=b2b&include_forecast=true";
    let out = ask(&named(TODAY), query);
    assert!(out.get("forecast").is_none());
    assert_eq!(out["labels"], labels(&between("2026-11-01", TODAY)));
}

// ─── By month ────────────────────────────────────────────────────────────────

/// The whole history by day is a thousand bars whose labels repeat every year.
/// Every month the range touches is a point, one with no orders included, and
/// holds its days in the range; the window beside it is not even read.
#[test]
fn a_month_is_the_sum_of_its_days_beside_nothing() {
    let shop = Shop {
        sold: |day| match (day.month(), day.day()) {
            (12, 2) => 100.0,
            (12, 31) => 50.5,
            (1, 1) => 10.0,
            (2, 29) => 7.25,
            _ => 0.0,
        },
        ..named("2024-02-29")
    };
    let range = "start_date=2023-12-02&end_date=2024-03-10";
    let out = ask(
        &shop,
        &format!("{range}&granularity=monthly&compare_type=year_ago"),
    );
    let months = json!(["12.2023", "01.2024", "02.2024", "03.2024"]);
    assert_eq!(out["labels"], months);
    assert_eq!(out["revenue"], json!([150.5, 10.0, 7.25, 0.0]));
    assert_eq!(out["orders"], json!([30, 31, 29, 0]));
    assert_eq!(out["granularity"], "monthly");
    assert!(out.get("comparison").is_none());
    let read = [(day("2023-12-02"), day("2024-03-10"))];
    assert_eq!(*shop.windows.lock().unwrap(), read);
}
