//! The Postgres half of the chart: Gold's daily series, the stored forecast
//! (`GoalsMixin.get_stored_forecast`'s statement), and under a header filter
//! Silver's series and the filter bar's category tree (`_CATEGORY_TREE_SQL`,
//! `core/repositories/revenue.py`).

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use sqlx::postgres::PgRow;
use sqlx::{AssertSqlSafe, PgPool, Row};

use crate::outage::{ReadError, Reason};
use crate::pgread;
use crate::schema::Schema;
use crate::trend::{BrandFilter, DayRow, Gold, PredictionRow, SilverFilter};

// Gold's daily series, a text for each shape of the question. The roll-up row
// (`source_id IS NULL`) answers "all sources", a fine row one source; reading
// both would count every order twice. Static, which sqlx 0.9 asks of any
// statement it is not told is safe, and which is also what makes each one
// prepared once per connection.
const ONE_TYPE_ALL_SOURCES: &str = "SELECT date, revenue, orders_count \
     FROM gold.daily_revenue \
     WHERE date BETWEEN $1 AND $2 AND source_id IS NULL AND sales_type = $3 \
     ORDER BY date";
const ONE_TYPE_ONE_SOURCE: &str = "SELECT date, revenue, orders_count \
     FROM gold.daily_revenue \
     WHERE date BETWEEN $1 AND $2 AND source_id = $3 AND sales_type = $4 \
     ORDER BY date";
const ALL_TYPES_ALL_SOURCES: &str = "SELECT date, SUM(revenue), SUM(orders_count) \
     FROM gold.daily_revenue \
     WHERE date BETWEEN $1 AND $2 AND source_id IS NULL \
     GROUP BY date ORDER BY date";
const ALL_TYPES_ONE_SOURCE: &str = "SELECT date, SUM(revenue), SUM(orders_count) \
     FROM gold.daily_revenue \
     WHERE date BETWEEN $1 AND $2 AND source_id = $3 \
     GROUP BY date ORDER BY date";

/// `_PREDICTIONS_SQL`, with `{revenue_predictions}` rendered as `_goals_run`
/// renders it.
const STORED_FORECAST: &str = "SELECT prediction_date, predicted_revenue, model_mae, model_mape, \
     model_wape, created_at \
     FROM app.revenue_predictions \
     WHERE sales_type = $1 \
       AND prediction_date >= $2 \
       AND prediction_date <= $3 \
     ORDER BY prediction_date";

/// `_CATEGORY_TREE_SQL`, with `{categories}` rendered as `_lookups_run`
/// renders it: the category and every descendant, ordered by id because the
/// result becomes an `IN (...)` list.
const CATEGORY_TREE: &str = "WITH RECURSIVE category_tree AS ( \
     SELECT id FROM bronze.categories WHERE id = $1 \
     UNION ALL \
     SELECT c.id FROM bronze.categories c \
     JOIN category_tree ct ON c.parent_id = ct.id \
     ) \
     SELECT id FROM category_tree \
     ORDER BY id";

/// A parameter after the two dates, in the order the statement names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Bind {
    Text(String),
    Int(i32),
}

/// The statement that reads Silver for `filter`, `$1` and `$2` the dates, with
/// the parameters after them. The order lines and the value of the goods under
/// a line-level filter, whole orders and their `grand_total` otherwise: the
/// money those orders brought in, which is Gold's own measure (`crate::trend`
/// says why there are two).
pub fn silver_statement(filter: &SilverFilter) -> (String, Vec<Bind>) {
    let mut binds = Vec::new();
    let mut bind = |value: Bind| {
        binds.push(value);
        format!("${}", binds.len() + 2)
    };
    let sql = match &filter.lines {
        Some(lines) => {
            let mut wheres = vec![
                "l.order_date BETWEEN $1 AND $2".to_owned(),
                "NOT l.is_return".to_owned(),
                "l.is_active_source".to_owned(),
            ];
            if filter.sales_type != "all" {
                let p = bind(Bind::Text(filter.sales_type.clone()));
                wheres.push(format!("l.sales_type = {p}"));
            }
            if let Some(source) = filter.source_id {
                let p = bind(Bind::Int(source));
                wheres.push(format!("l.source_id = {p}"));
            }
            if let Some(categories) = &lines.categories {
                let ps: Vec<String> = categories.iter().map(|&c| bind(Bind::Int(c))).collect();
                wheres.push(format!("l.category_id IN ({})", ps.join(",")));
            }
            match &lines.brand {
                // `brand_where`: both spellings of absent.
                Some(BrandFilter::Unknown) => {
                    wheres.push("(l.brand IS NULL OR TRIM(l.brand) = '')".to_owned());
                }
                Some(BrandFilter::Named(brand)) => {
                    let p = bind(Bind::Text(brand.clone()));
                    wheres.push(format!("LOWER(l.brand) = LOWER({p})"));
                }
                None => {}
            }
            if let Some(promocode) = &filter.promocode {
                let p = bind(Bind::Text(promocode.clone()));
                wheres.push(format!("UPPER(l.promocode) = UPPER({p})"));
            }
            format!(
                "SELECT l.order_date AS day, \
                 COALESCE(SUM(l.line_amount), 0) AS revenue, \
                 COUNT(DISTINCT l.order_id) AS order_count \
                 FROM silver.order_lines l \
                 WHERE {} \
                 GROUP BY l.order_date \
                 ORDER BY l.order_date",
                wheres.join(" AND ")
            )
        }
        None => {
            let mut wheres = vec![
                "order_date BETWEEN $1 AND $2".to_owned(),
                "NOT is_return".to_owned(),
                "is_active_source".to_owned(),
            ];
            if filter.sales_type != "all" {
                let p = bind(Bind::Text(filter.sales_type.clone()));
                wheres.push(format!("sales_type = {p}"));
            }
            if let Some(source) = filter.source_id {
                let p = bind(Bind::Int(source));
                wheres.push(format!("source_id = {p}"));
            }
            if let Some(promocode) = &filter.promocode {
                let p = bind(Bind::Text(promocode.clone()));
                wheres.push(format!("UPPER(promocode) = UPPER({p})"));
            }
            format!(
                "SELECT order_date AS day, \
                 COALESCE(SUM(grand_total), 0) AS revenue, \
                 COUNT(*) AS order_count \
                 FROM silver.orders \
                 WHERE {} \
                 GROUP BY order_date \
                 ORDER BY order_date",
                wheres.join(" AND ")
            )
        }
    };
    (sql, binds)
}

pub struct PgGold {
    pool: PgPool,
    /// asyncpg's `command_timeout` (`KS_PG_TIMEOUT`, 30 s).
    timeout: Duration,
    /// Asked before every read: a build ahead of its schema refuses, because
    /// nobody else answers the request.
    schema: Arc<Schema>,
}

impl PgGold {
    pub fn new(pool: PgPool, timeout: Duration, schema: Arc<Schema>) -> Self {
        Self {
            pool,
            timeout,
            schema,
        }
    }
}

/// The rows as `decode` reads them; one it cannot read is a failed read.
fn decoded<T>(
    rows: &[PgRow],
    decode: impl Fn(&PgRow) -> Result<T, sqlx::Error>,
) -> Result<Vec<T>, ReadError> {
    rows.iter()
        .map(decode)
        .collect::<Result<_, _>>()
        .map_err(|e| ReadError::of(&e, Reason::Read))
}

/// `float(Decimal)`. CPython computes it as `float(str(d))` — the double
/// nearest the exact decimal — and so does this, through the same text.
/// `rust_decimal`'s own `to_f64` scales and rounds in binary instead: it
/// happens to agree for two places below 2^53 cents and promises nothing.
pub fn decimal_to_float(d: Decimal) -> f64 {
    d.to_string()
        .parse()
        .expect("a decimal's text is a float literal")
}

fn decode(row: &PgRow, summed: bool) -> Result<DayRow, sqlx::Error> {
    // `SUM(integer)` is `bigint` in Postgres and the per-type rows are
    // `integer`. asyncpg hands Python an `int` either way; sqlx refuses the
    // wrong width, so the statement decides how the column is read.
    let orders = if summed {
        row.try_get::<i64, _>(2)?
    } else {
        i64::from(row.try_get::<i32, _>(2)?)
    };
    Ok(DayRow {
        date: row.try_get(0)?,
        revenue: decimal_to_float(row.try_get(1)?),
        orders,
    })
}

fn decode_prediction(row: &PgRow) -> Result<PredictionRow, sqlx::Error> {
    let number = |i: usize| -> Result<Option<f64>, sqlx::Error> {
        Ok(row.try_get::<Option<Decimal>, _>(i)?.map(decimal_to_float))
    };
    Ok(PredictionRow {
        date: row.try_get(0)?,
        revenue: number(1)?,
        mae: number(2)?,
        mape: number(3)?,
        wape: number(4)?,
        created_at: row.try_get::<Option<DateTime<Utc>>, _>(5)?,
    })
}

impl Gold for PgGold {
    async fn series(
        &self,
        start: NaiveDate,
        end: NaiveDate,
        sales_type: &str,
        source_id: Option<i32>,
    ) -> Result<Vec<DayRow>, ReadError> {
        let summed = sales_type == "all";
        let query = match (summed, source_id) {
            (false, None) => sqlx::query(ONE_TYPE_ALL_SOURCES)
                .bind(start)
                .bind(end)
                .bind(sales_type),
            (false, Some(source)) => sqlx::query(ONE_TYPE_ONE_SOURCE)
                .bind(start)
                .bind(end)
                .bind(source)
                .bind(sales_type),
            (true, None) => sqlx::query(ALL_TYPES_ALL_SOURCES).bind(start).bind(end),
            (true, Some(source)) => sqlx::query(ALL_TYPES_ONE_SOURCE)
                .bind(start)
                .bind(end)
                .bind(source),
        };
        let mut conn = pgread::connection(&self.pool, &self.schema, self.timeout).await?;
        let rows = query.fetch_all(&mut *conn);
        let rows = pgread::within(self.timeout, Reason::Read, rows).await?;
        decoded(&rows, |row| decode(row, summed))
    }

    async fn stored_forecast(
        &self,
        start: NaiveDate,
        end: NaiveDate,
        sales_type: &str,
    ) -> Result<Vec<PredictionRow>, ReadError> {
        let query = sqlx::query(STORED_FORECAST)
            .bind(sales_type)
            .bind(start)
            .bind(end);
        let mut conn = pgread::connection(&self.pool, &self.schema, self.timeout).await?;
        let rows = query.fetch_all(&mut *conn);
        let rows = pgread::within(self.timeout, Reason::Read, rows).await?;
        decoded(&rows, decode_prediction)
    }

    async fn silver_series(
        &self,
        start: NaiveDate,
        end: NaiveDate,
        filter: &SilverFilter,
    ) -> Result<Vec<DayRow>, ReadError> {
        // A statement built per request: its text varies with the filter and
        // the category tree, every value in it a bound parameter.
        let (sql, binds) = silver_statement(filter);
        let mut query = sqlx::query(AssertSqlSafe(sql)).bind(start).bind(end);
        for value in binds {
            query = match value {
                Bind::Text(text) => query.bind(text),
                Bind::Int(int) => query.bind(int),
            };
        }
        let mut conn = pgread::connection(&self.pool, &self.schema, self.timeout).await?;
        let rows = query.fetch_all(&mut *conn);
        let rows = pgread::within(self.timeout, Reason::Read, rows).await?;
        // `SUM(numeric)` is numeric and `COUNT` bigint, at either grain.
        decoded(&rows, |row| decode(row, true))
    }

    async fn category_tree(&self, category_id: i32) -> Result<Vec<i32>, ReadError> {
        let query = sqlx::query(CATEGORY_TREE).bind(category_id);
        let mut conn = pgread::connection(&self.pool, &self.schema, self.timeout).await?;
        let rows = query.fetch_all(&mut *conn);
        let rows = pgread::within(self.timeout, Reason::Read, rows).await?;
        decoded(&rows, |row| row.try_get::<i32, _>(0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::trend::LineFilter;

    /// Gold holds both grains in one table, and a read of both looks right by
    /// accident: the index hands a day's roll-up over last, and the last row
    /// of a day is the one kept.
    #[test]
    fn all_sources_is_the_roll_up_and_one_source_its_own_row() {
        for all in [ONE_TYPE_ALL_SOURCES, ALL_TYPES_ALL_SOURCES] {
            assert!(all.contains(" AND source_id IS NULL "), "{all}");
        }
        for one in [ONE_TYPE_ONE_SOURCE, ALL_TYPES_ONE_SOURCE] {
            assert!(one.contains(" AND source_id = $3 "), "{one}");
        }
    }

    #[test]
    fn the_lines_query_binds_in_the_order_it_names() {
        let (sql, binds) = silver_statement(&SilverFilter {
            sales_type: "retail".into(),
            source_id: Some(4),
            lines: Some(LineFilter {
                categories: Some(vec![3, 8]),
                brand: Some(BrandFilter::Named("BrandA".into())),
            }),
            promocode: Some("SALE".into()),
        });
        assert!(
            sql.contains(
                "WHERE l.order_date BETWEEN $1 AND $2 AND NOT l.is_return AND l.is_active_source \
             AND l.sales_type = $3 AND l.source_id = $4 AND l.category_id IN ($5,$6) \
             AND LOWER(l.brand) = LOWER($7) AND UPPER(l.promocode) = UPPER($8) GROUP BY"
            ),
            "{sql}"
        );
        assert!(sql.contains("FROM silver.order_lines l "), "{sql}");
        assert_eq!(
            binds,
            vec![
                Bind::Text("retail".into()),
                Bind::Int(4),
                Bind::Int(3),
                Bind::Int(8),
                Bind::Text("BrandA".into()),
                Bind::Text("SALE".into()),
            ]
        );
    }

    #[test]
    fn the_unknown_bucket_and_all_bind_nothing() {
        let (sql, binds) = silver_statement(&SilverFilter {
            sales_type: "all".into(),
            source_id: None,
            lines: Some(LineFilter {
                categories: None,
                brand: Some(BrandFilter::Unknown),
            }),
            promocode: None,
        });
        assert!(
            sql.contains("l.is_active_source AND (l.brand IS NULL OR TRIM(l.brand) = '') GROUP BY"),
            "{sql}"
        );
        assert!(binds.is_empty());
    }

    #[test]
    fn whole_orders_for_a_promocode_or_a_source() {
        let (sql, binds) = silver_statement(&SilverFilter {
            sales_type: "b2b".into(),
            source_id: Some(3),
            lines: None,
            promocode: Some("Sale".into()),
        });
        assert!(
            sql.starts_with(
                "SELECT order_date AS day, COALESCE(SUM(grand_total), 0) AS revenue, \
             COUNT(*) AS order_count FROM silver.orders WHERE order_date BETWEEN $1 AND $2 \
             AND NOT is_return AND is_active_source AND sales_type = $3 AND source_id = $4 \
             AND UPPER(promocode) = UPPER($5) GROUP BY order_date ORDER BY order_date"
            ),
            "{sql}"
        );
        assert_eq!(
            binds,
            vec![
                Bind::Text("b2b".into()),
                Bind::Int(3),
                Bind::Text("Sale".into())
            ]
        );
    }

    #[test]
    fn a_numeric_becomes_the_nearest_double() {
        let d = |s: &str| decimal_to_float(s.parse().unwrap());
        assert_eq!(d("1234.50"), 1234.5);
        assert_eq!(d("0.10"), 0.1);
        assert_eq!(d("999999999999.99"), 999_999_999_999.99);
        assert_eq!(d("0.00"), 0.0);
    }
}
