# KoreanStory Sales Bot - Project Documentation

## Project Overview
Automated sales reporting Telegram bot for KoreanStory with interactive web dashboard, Docker containerization, and CI/CD auto-deployment to Hetzner VPS. Uses KeyCRM as data source.

## Architecture

Selective — only the entries worth naming. `core/` alone holds 122 modules;
the listing below is not a directory dump and should not be read as one.

```
key-api-bot/
├── core/                         # Shared modules (bot + web), 122 files
│   ├── config.py                # Shared configuration
│   ├── keycrm.py                # Unified async KeyCRM client
│   ├── store.py                 # The analytics store (AnalyticsStore), over Postgres;
│   │                            # its old name's shim, duckdb_store.py, went at the final stage
│   ├── repositories/            # Nine mixins composed into AnalyticsStore
│   ├── pg_*_write.py            # The write chains, one writer per table set; К2's
│   │                            # landings are written by the Rust worker (rust/)
│   ├── pg_derivation.py         # Silver, Gold and UTM derived in Postgres on a signal
│   ├── models.py                # Data models (Order, OrderProduct, Buyer, Manager) and the source/status enums
│   ├── filters.py               # Date period parsing (DateRange, parse_period)
│   ├── scheduler.py             # APScheduler jobs, addressed by string id
│   ├── prediction_service.py    # LightGBM revenue prediction (train, predict, forecast)
│   ├── promotions.py            # The promotions calendar: its one writer and the as-of reads
│   ├── promo_asks.py            # The bot's Monday question about promotions
│   └── promo_from_sms.py        # A promotion an SMS send creates by itself, and its one-tap confirm
│
├── bot/                          # Telegram bot package
│   ├── config.py                # Configuration, constants, enums
│   ├── services.py              # Business logic (sales aggregation, reports)
│   ├── handlers_legacy.py       # Every command/callback handler actually lives here
│   ├── handlers/__init__.py     # Re-export facade over handlers_legacy; adds nothing
│   ├── keyboards.py             # Keyboards; bound to handlers only by callback_data
│   └── main.py                  # Bot entry point; registers handlers imperatively
│
├── web/                          # Web dashboard (FastAPI + React)
│   ├── main.py                  # FastAPI app entry point
│   ├── routes/
│   │   ├── api/                 # Package, 17 modules; __init__ include_routers them
│   │   ├── auth.py              # Authentication routes
│   │   └── pages.py             # HTML page routes (React SPA)
│   ├── services/
│   │   └── dashboard_service.py # Data transformations (async)
│   ├── frontend/                # React Dashboard (TypeScript + Vite)
│   │   └── src/
│   │       ├── api/             # API client with error handling
│   │       ├── components/      # ALL components, flat; co-located *.stories.tsx (Storybook)
│   │       ├── hooks/           # TanStack Query hooks
│   │       ├── store/           # Zustand filter store
│   │       └── utils/           # Formatters, colors
│   ├── static/                  # Static assets
│   └── static-v2/               # Built React app (generated, gitignored)
│
├── scripts/                      # Utility scripts. Whole dir is COPYied into the
│   │                            # web image. The DuckDB compaction
│   │                            # (compact_duckdb.py, weekly_compact.sh) went in
│   │                            # step 14's S14-18; the pinned image keeps it.
│   ├── check_turbosms_signature.py  # Is TURBOSMS_WEBHOOK_SECRET the one the gateway signs with?
│   └── utm_reclassify_dryrun.py # What a UTM reclassify would move; read-only, snapshots the verdicts
│
├── deploy/                       # Reached only from host cron, never imported
│   ├── offsite_check.sh         # 09:00 daily — freshness, in-app watchdog liveness
│   ├── daily_soak.sh            # The daily soak report, by hand; checks in daily_soak/
│   ├── api_fingerprint.py       # sha256 of past-window API answers, before/after a deploy
│   └── restore_from_export.py   # The only restore path, on the pinned image. Never delete.
│
├── tests/                        # 399 test modules. pytest.ini sets testpaths, so only
│                                # this tree is collected — scripts/ is not.
│
├── rust/                         # Rust: /api/revenue/trend, which web has no copy
│                                # of (nginx/rust/routes.conf), and the core's
│                                # worker (rust/README.md).
├── nginx/nginx.conf             # Reverse proxy configuration
├── .github/workflows/deploy.yml # GitHub Actions auto-deployment
├── Dockerfile                   # Bot container
├── Dockerfile.web               # Web dashboard container (multi-stage with Node.js)
├── Dockerfile.rust              # The Rust images: the trend's service, the worker, their harness
└── docker-compose.yml           # Container orchestration
```

## Technology Stack

| Component | Technology |
|-----------|------------|
| Python | 3.14 |
| Bot | python-telegram-bot v22.0 |
| Web | FastAPI + Uvicorn |
| Frontend | React 19 + TypeScript + Vite 7 |
| Charts | Recharts |
| State | TanStack Query 5 + Zustand 5 |
| Styling | Tailwind CSS 4 |
| Database | PostgreSQL 17 (every store: landing, warehouse, operational) + ClickHouse 24.8 (second Gold, cohorts); DuckDB until step 14 |
| ML | LightGBM + scikit-learn |
| Hosting | Hetzner VPS |

## Configuration

### Environment Variables (.env)
```
BOT_TOKEN=<telegram_bot_token>
KEYCRM_API_KEY=<keycrm_api_key>
ADMIN_USER_IDS=123456789,987654321
DASHBOARD_URL=https://ksanalytics.duckdns.org
# Optional: the Meta ad spend import (revision 0043), see "Ad spend from Meta"
KS_META_ACCESS_TOKEN=<system_user_token_with_ads_read>
KS_META_AD_ACCOUNT_IDS=<ad_account_id>[,<another_ad_account_id>]
KS_META_APP_SECRET=<app_secret>        # optional: adds appsecret_proof
KS_META_API_VERSION=<vNN.N>            # optional: v27.0 unless set
# The checkout watch, see "Checkout monitoring" (nobody is told while empty)
KS_CHECKOUT_ALERT_RECIPIENTS=<telegram_id>[,<telegram_id>]
KS_CHECKOUT_WATCH_PROBE=off            # optional: stops the probe, on while somebody is told
```

**Copies of `.env` on the server go to `/root/env-backups/key-api-bot/`, never
into the repository root.** A copy carries every secret and the repository is
public. On 2026-09-16 the server's tree root held twelve `.env.bak*` files, all
world-readable, none ignored — one `git add .` from being published. Ten were
moved there; `.env.*` is now in `.gitignore`, as the second line of defence and
not the first. Make a copy with

```
install -m 600 /opt/key-api-bot/.env \
  /root/env-backups/key-api-bot/.env.bak-<what>-$(date -u +%Y%m%d-%H%M%S)
```

and keep `.env` itself at mode 600. Everything that reads it — compose, the
root crontab, `ks-alert-agent.service` — runs as root, and no container mounts
the file.

### Key Constants
```python
# bot/config.py
DEFAULT_TIMEZONE = "Europe/Kyiv"
RETURN_STATUS_IDS = [15, 18, 19, 21, 22, 23]   # KeyCRM lost/cancel group (6)
SOURCE_MAPPING = {1: 'Instagram', 2: 'Telegram', 3: 'Opencart', 4: 'Shopify', 5: 'Виставка',
                  7: 'Офлайн-магазин'}

# core/duckdb_constants.py
B2B_MANAGER_ID = 15                             # the wholesale manager
RETAIL_MANAGER_IDS = [4, 8, 11, 16, 17, 19, 22]  # seeds managers.is_retail for NEW rows only
EXHIBITION_SOURCE_ID = 5                        # the fair: sales_type exhibition, whoever staffed it
OFFLINE_STORE_SOURCE_ID = 7                     # the offline store: sales_type offline, whoever sells (2026-11-15)
SYNCED_SOURCE_IDS = (1, 2, 3, 4, 5, 7)          # what we pull, reconcile and know (KNOWN_SOURCE_IDS, ACTIVE_SOURCES)
REVENUE_SOURCE_IDS = (1, 2, 4, 5, 7)            # what counts as revenue (is_active_source)
OWN_ENTITY_BUYER_IDS = (17358,)                 # our own second legal entity: revenue nowhere (2026-11-14)
KNOWN_SALES_TYPES = ("retail", "b2b", "internal", "exhibition", "offline")
```

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `/api/health` | Health check (status, version, uptime, the blocks the canary judges); `status` is `healthy` and `degraded_by` empty since step 14's S14-17 took DuckDB's block, its ledger and their three causes out |
| `/api/summary` | Summary statistics |
| `/api/revenue/trend` | Revenue time series (+ `include_forecast=true` for ML predictions). **Not in web**: the Rust service `ks-rust-api` answers it (`nginx/rust/routes.conf`) since the owner's yes of 2026-12-02, under the header's filters (a category, a brand, a promocode, source 3) since 2026-12-06, and web's copy was deleted on the yes of 2026-12-03. Its rules are in `rust/crates/ks-api/src/trend.rs`, its gates and parameters in `tests/rust_owned_routes.py`. What the service cannot read is its own 503, and one that does not answer pages (`trend_service_down`; `rust/README.md`, "When it cannot answer") |
| `/api/revenue/customer-split` | The trend's sold days split into returning and new customers' money, for the chart's toggle «Постоянные и новые» (tab `dashboard`): the trend's own parameters (period or dates, `source_id`, `category_id`, `brand`, `promocode`, `sales_type`, `granularity` daily\|monthly), read through min(end, today in Kyiv). `points` holds only the days (months) that sold, `{date, returning, new}`, keyed by ISO date or the trend's `MM.YYYY`; on each `returning + new` is the trend's revenue there. Beside them `returning_total`, `new_total`, `returning_share` (0..1) and `previous_returning_share` over the same dates a year earlier, null for `all_time` or a year ago that sold nothing — see "The trend split into returning and new customers". A route of its own: `/api/revenue/trend`'s request and answer are unchanged |
| `/api/revenue/forecast` | ML revenue forecast for current month, with `month_range` (the month total's 80% range: `lo`, `hi`, `coverage`, `days_left`) and `black_friday` (what last year's Black Friday would add, its days still ahead: `extra`, `total`, `size_days`, `normal_day`, `last_year_start`, `last_year_end`, `kind`) and `planned_promotions` (the calendar's promotions planned for today..the month's end: `id`, `name`, `starts_on`, `ends_on`, `kind`, `extra` — what a past noticeable promotion added, null for `black_friday`; `[]` when nothing is planned; null for a caller without `marketing` view, the calendar being that tab's), retail only, each null when it cannot be said — see "Revenue Prediction" and "Календарь акций". The trend's `forecast` carries none of them |
| `/api/revenue/forecast/train` | Manually trigger model training (POST, admin). Retail only, as the scheduled training is: there is one model, in memory and in `data/revenue_model.joblib`, and its forecast in `app.revenue_predictions` is read as retail's. Any other `sales_type` is a 400 naming the field: `PredictionService.train` refuses it, for every caller. Until 2026-11-20 a b2b training replaced the retail model |
| `/api/revenue/forecast/evaluate` | Walk-forward CV evaluation with baselines (GET) |
| `/api/revenue/forecast/tune` | Hyperparameter grid search, reported and never applied (POST) |
| `/api/sales/by-source` | Sales breakdown by source |
| `/api/products/top` | Top 10 products by quantity |
| `/api/products/performance` | Top by revenue, category breakdown |
| `/api/stock-margin` | The margin of every offer in stock now — price, cost, margin, the last 90 days (retail revenue; units out through every channel), days of supply, what to check — and the tiles: the last section of /margin. **The admin role only** (`require_admin` at its include, not the `margin` tab, which can be ticked for a non-admin). Gift certificates and testers or ₴1 giveaways are reported apart; a price of 0 is flagged as missing data (`core/stock_margin.py`) |
| `/api/stocks/restock` | «Дозаказ», the section /inventory opens on (tab `inventory`): every good's days of cover on the pace over its days in stock, how many to order, the money a month. `lead_time` (1..120, default 14 days). The profit (`gpMonth`, `noCost`) is the admin role's only and null for anybody else, whose list is ranked by revenue. Each item carries `stop`, the «больше не закупаем» mark that stops it (`{id, brand, since}`), null while it is bought; a stopped good has no order. The marks are read in the list's batch, so marks that cannot be read refuse it — see "Restock: what to order" (`core/restock.py`). `/api/stocks/alerts` stays, unread by the page |
| `/api/stocks/warehouses` | The main warehouse and the offline store apart (tab `inventory`): units available and goods in stock for all, warehouse and store; `onlineOut`, what the website is out of while the store has it; `toStore`, what to bring to the store and how many; `asOf` and `stale` (over 3 h). Units only, no money — see "The warehouse and the store apart" (`core/warehouse_stocks.py`) |
| `/api/assortment/matrix` | The assortment matrices for «Дозаказ» (tab `inventory`): which goods are in the profit core and which in the traffic matrix, by rule, over the last six full Kyiv months, member by member with the figures its roles give (null for the rest) — see "The assortment matrices" (`core/assortment_matrix.py`). `retailGpMonth` is the admin role's only and null for anybody else; a failed read is the 503 naming `inventory` |
| `/api/assortment/stops` | The goods no longer bought (tab `inventory`): every standing mark — a product, with its name from `bronze.products`, or a whole brand — oldest first, with `stoppedByMe`, never who. POST (`inventory` edit) marks one: `{"productId"}` or `{"brand"}`, `note` optional; a good marked already answers the mark that stands, `created: false`. See "The goods no longer bought" (`core/purchase_stops.py`) |
| `/api/assortment/stops/{id}` | Bring a good back (DELETE, `inventory` edit): its mark stops standing and stays in the history; 404 when no standing mark has this id |
| `/api/categories` | Root categories list |
| `/api/categories/{id}/children` | Subcategories for parent |
| `/api/brands` | All brands list |
| `/api/brands/analytics` | Top brands by revenue and quantity; the header's source, category, brand and promocode narrow it like the product charts (since 2026-11-27) |
| `/api/customers/insights` | New vs returning, AOV trend, repeat rate. Under a source, brand, category or promocode every figure is the filtered slice's, measured as the cards above measure it — a source or promocode by whole orders' `grand_total`, a brand or category by the matching lines (`insights_filter_scope`); the lifetime figures are that slice over the whole history. It read only the promocode, and only for the period's buyers, until 2026-11-27 |
| `/api/goals/smart` | The month's goals — monthly, weekly, daily — for `year`/`month` (default: this Kyiv month). The automatic goal is the one frozen on the 1st once the month is frozen, else computed now; `monthly.frozenAt` says which; a goal typed on /goals overrides either; a sales type with no history of its own has none (`calculationMethod` `no_history`, every `amount` null) — see "Revenue goals: the month's goal is frozen on the 1st" |
| `/api/goals/forecast` | `generate_smart_goals`' whole answer for any month, through the same door: the frozen one for a frozen month (`monthly.frozenAt`), else computed now |
| `/api/customers/sms-segments` | Campaign audience — one arm or one per value level, one or more groups ORed (`or_groups`) (needs `sms` view; customer rows need `sms` edit); `follow_up_of=X` previews a follow-up |
| `/api/customers/sms-segments/export/csv` | Campaign list as CSV, holdout excluded (needs `sms` edit) |
| `/api/customers/sms-campaigns` | Freeze the audience as a campaign, no CSV needed (POST, needs `sms` edit); `follow_up_of=X` freezes a follow-up |
| `/api/customers/sms-campaigns/{c}/send` | Send through TurboSMS (POST, needs `sms` edit); requires `confirm_campaign`, refuses on balance or a recent overlap — see "What stops an SMS send" |
| `/api/customers/sms-campaigns/{c}/send-progress` | How far a send has got, counts read off the roster (`sms` view); the send dialog polls it while the send runs |
| `/api/customers/sms-campaigns/{c}/send-rest` | Send the rest of a send that broke off: only `NotSent` targets, the campaign's own text (POST, needs `sms` edit, `confirm_campaign`) |
| `/api/customers/sms/channels` | Configured channels and tariff; `include_balance=true` adds the gateway's balance |
| `/api/customers/sms-audience-presets` | Saved audiences; PUT/DELETE by name (needs `sms` view/edit) |
| `/api/traffic/funnel` | The site's purchase funnel from GA4, live: the period, the one before and a year ago, by traffic type, channel group and device (tab `traffic`). `country=ua` (default: Ukraine and the visitors GA4 could not place; abroad is mostly bots) or `all`. 503 "not configured" without the key — see "Воронка сайта из GA4" |
| `/api/marketing/ad-spend` | Ad spend imported from Meta (revision 0043), by day or calendar month (`granularity`), in UAH at each day's NBU rate and in each account's own currency, per account and, with `by_campaign=true`, per campaign; beside it the new retail customers of the same days and `cost_per_new_customer` (tab `marketing`). Only the days the import covers (`spend_from`..`spend_through`). 503 "not configured" or "not imported yet" while nothing is imported — see "Ad spend from Meta" |
| `/api/me/send-file` | A CSV the page already holds, sent by the bot to the requester's own chat — how every export works inside the Telegram Mini App, whose WebView saves no download (POST, any session; `utils/deliverFile.ts`) |
| `/api/admin/users/{id}/features` | Which tabs one account may open (PATCH, admin) |
| `/api/managers` | Managers with sales_type and 365d revenue (admin only) |
| `/api/managers/{id}/retail-status` | Classify a manager; raises the Postgres derivation signal (POST, admin) |
| `/api/health/data-quality` | Latest run of every watched layer (`data_quality.WATCHED_LAYERS`: integrity, mirror_landing, reconciliation_pg, reconciliation_ch, rust_shadow, landing_values, load_completeness, load_orders) with its top 20 issues, or diffs for the two reconciliation arms (за сессией) (admin) |
| `/api/health/detailed` | Component status — Meilisearch, WebSocket rooms, the sync, the forecast model — and process metrics (admin, O8 (a), 2026-11-11) |
| `/api/metrics` | Uptime, request counts and timings per route template (admin, O8 (a), 2026-11-11) |
| `/api/warehouse/status` | The Postgres derivation: owed or not, when built, the last journalled run (`cutover` and `duckdb_frozen` went with step 13's switch in step 14's S14-15) |
| `/api/warehouse/refresh` | Force a FULL rebuild of Silver + Gold (POST, admin) |
| `/api/reconcile` | Run `dq_reconciliation` over any window now, all three stores (POST, admin) |
| `/api/jobs` | Scheduler jobs with live next_run and history. A run not made in this process — the job switched to Rust, or its lease held by another process — is `skipped` (`last_status` and the history entry), and only that entry carries a `result`: `reason` `executed_by_rust` or `lease_held`, with the holder's pid and `application_name`; see "Who executes a job" |
| `/api/jobs/{job_id}/trigger` | Run a job now (POST, admin); a job switched to Rust is recorded `skipped` |
| `/api/tg-bot/activity` | The customer Telegram bot's activity — daily/weekly active, new, registrations, WAU/MAU, activation, the entry funnel and the press table (which button people leave after) — for page `/tg-bot` (tab `tgbot`: admins and the marketing presets). `days` ∈ 30/90/180. Asked of ks-tg-bot's `GET /internal/activity` at `KS_TG_BOT_URL` (default `http://ks-tg-bot:8081`, the shared `key-api-bot_default` network) with bearer `KS_TG_BOT_TOKEN`; counts only, no customer data. Unset token → 503 "not configured". Last good answer kept 120 s per window and served `stale: true` while the bot is unreachable — `web/services/tg_bot_service.py` |
| `/api/financial/overview` | The /financial page, admin role only: `months` (2–25, default 13) Kyiv calendar months, the current one partial, of revenue, cost of goods, expenses in fixed groups, the remainder for complete months only, stock and bank — see "The /financial page: where the money goes" |
| `/api/promotions` | The promotions calendar (tab `marketing`, view): each promotion's current state whose days overlap `from`..`to` (default today − 90 .. today + 365, Kyiv), by first day then id; `include_cancelled=true` adds the cancelled. A Postgres failure is a 503 naming `promotions`. Every answer here carries `sms_campaign` only for a caller with `sms` view, null otherwise. POST (edit) saves a new one: 201 and the promotion; 400 for a first day past today + 365, 403 for an SMS link without `sms` view — see "Календарь акций" |
| `/api/promotions/{id}/versions` | One promotion's versions, newest first, each with `recorded_at` and `recorded_by_me` — never the author's id (tab `marketing`, view). 404 for an unknown id |
| `/api/promotions/{id}` | PUT (marketing edit): the body as a new version — none when nothing changed, a reorder of `scope_items` included; 404 unknown, 409 when cancelled, 403 when it changes the SMS link without `sms` view |
| `/api/promotions/{id}/cancel`, `/restore` | POST (marketing edit): a version with `status` `cancelled` / `planned`, the content kept; 409 when it already is / is not cancelled |
| `/api/promotions/{id}/confirm` | POST (marketing edit): confirms a promotion an SMS send created by itself (current `source` `sms_auto`, owner's request 2026-11-30): a version with the same content and `form_from_sms`; 409 when there is nothing to confirm. Every real send of a campaign that is not a follow-up, with at least one message accepted, creates one unless a promotion already names the campaign: dates and discount read from the SMS text, `kind` black_friday when it says so; the bot asks the Monday question's readers [Верно] [Изменить] [Не акция] (`core/promo_from_sms.py`). A failure there never touches the send |

**Retired by the owner's decision OD-10 (2026-09-30)**, and kept retired by
`tests/unit/test_od10_retired_doors.py`: `GET /api/buyers/{id}`,
`/api/orders/{id}`, `/api/products/{id}`, `/api/buyers/stats`,
`/api/debug/stale-returns`, `/api/debug/order-status/{id}`,
`/api/reconciliation`, and `POST /api/reconciliation/run`,
`/api/duckdb/purge-orders`. See "History of the DuckDB exit". A retired
GET answers a JSON 404, as does any `/api/` GET no route matches. The SPA
catch-all used to serve those the shell with a 200, which a script reads as
success.

**Query params**: `period` (today/yesterday/week/last_week/month/last_month/last_7_days/last_28_days/all_time) or `start_date` + `end_date`, `category_id`, `brand`, `sales_type`

`all_time` («За весь час», 2026-11-05) runs from `core.filters.HISTORY_START`
— 2023-12-02, KeyCRM's first order, measured on the 2026-08-31 backup — to
today. It has nothing before it to compare with (`has_comparison`): its
previous period is zeros and a year back is two thirds the same orders. So
the trend reads no comparison, the marketing report and its CSV read neither
of theirs (`include_comparison=False`, the four dates and both periods
null), and the page hides the change column of the organic block. The page
asks the trend `granularity=monthly` for it: one bar a month, labelled
`MM.YYYY`, never a comparison or a forecast — by day it is a thousand bars
whose `dd.mm` repeats every year. `/api/customers/insights` takes the same
`granularity` for its AOV trend, a month's AOV being its revenue over its
orders (never a mean of daily AOVs; `core.filters.by_month` folds both), and
the traffic trend's additive days are folded on the page
(`utils/trafficTrend.trafficByMonth`). The GA4 funnel sees 14 months of it and
says so; the CRM's order count beside it starts at GA4's `earliest` too. Nine
digits of hryvnia do not fit a narrow tile: `StatCard` takes a
`shortFormatter` (`formatCurrencyShort`: `₴68,1 млн`, and no tenth from three
digits up, `₴109 млн`) and shows it only when the full figure, measured on a
hidden copy, does not fit — the full one stays in the tooltip and the label.
`TileGrid`'s five-tile row is three-up below `xl` (1280 px): beside the
sidebar at 1024 px a fifth of the row held 74 px of figure. The marketing report's range gives its start a year
when the two differ (`formatReportRange`). Its «Кол-во клиентов», new and
returning count **people**, by the dashboard's own statement over Silver
(`_INSIGHTS_PERIOD_SQL`; with a brand or category, over the matching lines),
in every window, the comparisons included (owner's decision, 2026-11-11).
They summed Gold's daily distinct buyers until then — buyer-days, within a
few of the orders on a month (October 2026: 1 295 against 1 299 orders and
1 231 people) and 42 880 against 19 425 people over the whole history. A
person new in the window who comes back in it is in both new and returning,
as on the dashboard. `tests/integration/test_marketing_counts_people.py`
holds the report to the dashboard's answer. Its brand table's «Заказов» is
the orders that contained the brand, each once, by the dashboard brand
card's statement (`_BRAND_ANALYTICS_SQL`; owner's decision, 2026-11-12), and
the brand's average check is its revenue over those. It summed DuckDB's
per-product cells until then, one order per product of the brand it held:
NEOGEN, October 2026, 1 429 against 748. These figures go to suppliers.
`test_marketing_two_engines.py` names the recorded values the decision moved
(`BRAND_ORDERS_SINCE_2026_11_12`) and holds the table to the brand card.

`start_date` and `end_date` are read by `strptime("%Y-%m-%d")` in
`core/filters.parse_period`, and only as a pair: one alone is ignored, and a
known `period` wins over both. The forms `strptime` forgives (`2026-1-5`,
`2026-01- 5`) stay accepted — decided 2026-10-21, refusing them would only
turn working requests into errors. A date it refuses is a 400 naming the field;
it was a 500 until then. Each date must also lie in 2000-01-01..2099-12-31
(`EARLIEST_DATE`, `LATEST_DATE`, the owner's decision of 2026-10-22), the
start judged before the end, or it is a 400 naming its field: `Date must be
between 2000-01-01 and 2099-12-31`. Python's calendar ends at 0001-01-01 and
9999-12-31, and eight routes stepped off it and answered 500 —
`end_date=9999-12-31` under the per-day loops, a start in year 1 under a
comparison, a backwards range whose previous period runs past 9999-12-31 —
while a date beyond the window answered zeros everywhere else. Inside it every
date a route derives lies between 1989-12-24 and 2199-12-30, which
`tests/unit/test_filters_parse_period.py` holds the comparison windows to.
29 February is an ordinary date: a year back from it is 28 February, by
`RevenueMixin._comparison_window`, which the marketing report has read too
since its own `date.replace(year=…)` answered 500 on a range starting or
ending there; the trend's copy of it is `period::comparison_window` in
`rust/crates/ks-api`. A range longer than `MAX_RANGE_DAYS` (3 660 days, ten
years and a week) is a 400 naming `date_range`: expenses summary and profit
and customer insights build one list entry per day of the range on web's event
loop, as the trend and its comparison did before Rust took them, and
0002-01-01..9999-12-30 cost the trend 6.8 s and 95 MB of JSON. The trend's
`include_forecast` shows at most `FORECAST_HORIZON_DAYS` (60) ahead, where
the date picker stops. Until 2026-11-04 it ran the model for the week and a
custom range, and eight years ahead had held the single ML thread for 70 s;
it reads the stored forecast now (see "Revenue Prediction").

An integer parameter past the width of the column it meets, or a NUL in an
`/api/` path or query string, is a 400 naming the field. Both used to reach
asyncpg and fail there, and the engine routers read that as the store failing:
a 503 naming the page and a `read_refused` page, for a request no page sends
(found by the Rust ports, #330–#332). Integers are held to their column where
the route reads them (`core.validators.validate_db_int`, and
`validate_category_id`'s int32 ceiling); a NUL is refused before routing by
`web.middleware.RejectNulMiddleware`. `tests/unit/test_input_bounds.py` walks
every `/api/` route: each integer parameter is bounded on both sides by
FastAPI (`ge`/`le`) or passed to a bounded validator, or is exempt there with
the reason it never reaches SQL.

## Postgres schema

PostgreSQL 17, one database, five schemas, every one migrated by Alembic
(`migrations/versions/`, `REQUIRED_REVISION` in `core/pg.py`; `migrate` runs
before web and the bot on every deploy). DuckDB held all of this until step
14 — see "History of the DuckDB exit".

**The revenue trend is served from the old image for two to four minutes after
a migration** (`ks-rust-api` is replaced last, and serves while the database is
ahead of it). A column dropped under it is a 503 for those minutes. A column
that keeps its name and changes what it means would be a wrong chart: such a
migration needs a release of the service that reads both first
(`rust/README.md`, "When it cannot answer").

```
bronze ── what KeyCRM serves, as one parse writes it        (the write chains)
  orders ─┬─ order_products      products ── categories      offers ── offer_stocks
          └─ expenses ── expense_types     buyers ── buyer_contacts     managers
  nbu_rates (the NBU's official rate a day, for the ad spend; revision 0043)
silver ── derived from bronze by pg_warehouse_derive, on a signal
  orders (one row per order: sales_type, order_date in Kyiv, is_return …)
  order_utm (the parsed attribution)       order_lines (a view)
gold ──── derived from silver in the same tick
  daily_revenue (date × sales_type × source_id, plus the roll-up row)
  v_* (the inventory views over app.* and bronze.*)
app ───── what nothing can rebuild, and the application's own state
meta ──── the store's own bookkeeping
```

**Key tables:**
- `bronze.orders` - Core order facts with source_id, status_id, `status_group_id`, grand_total, ordered_at, buyer_id, manager_id, `manager_comment` (the UTM attribution's text), and since revision 0038 the discount: `products_total` (the lines before the order's discount), `total_discount` (that discount in money), `discount_amount`/`discount_percent` (as typed), `discount_data` (KeyCRM's object, JSONB: a `loyalty` key when a programme applied)
- `bronze.order_products` - Line items with product_id, quantity, price_sold; ids are `order_id * 1000 + position`, replaced per order, never upserted. Since revision 0038 also `price` (before any discount), `total_discount` — **per unit**, so a line's discount in money is `total_discount * quantity` — `discount_percent`, `discount_amount`, `loyalty_discount`, `individual_discount`. **A gift-certificate redemption is an order discount in KeyCRM** — its face value as `discount_amount`, so in `total_discount`, `discount_percent` 0, no promocode (measured on the 2026-08-22 certificate orders) — so `total_discount > 0` is not "bought at a discount"; revision 0038's docstring has the split. NULL on all eleven means not landed yet (before 0038, until `scripts/backfill_discounts.py` reached the order); a figure KeyCRM sends that its column cannot hold also lands NULL, never refusing the order (`core.landing_rows._discount`). Not versioned: `app.order_versions` compares none of them; the 05:30 reconciliation compares `products_total`, `total_discount` and the lines' discount in money with KeyCRM (see "Postgres against KeyCRM")
- `bronze.products` / `bronze.categories` - The catalogue (hierarchical categories by parent_id); a product KeyCRM retires stays, never deleted
- `bronze.expenses` / `bronze.expense_types` - Order-level expenses (delivery, commission, etc.)
- `bronze.bank_transactions` - The bank statement KeyCRM holds, every operation both ways, signed `amount`, the payment's purpose in `description` (names people: admins only on any page); revision 0046
- `bronze.finance_payments` - KeyCRM's payment journal, the entries no order carries (`kind`: `global` general expenses and incomes, `source`, `balance_adjustment`, `transfer`), each with its `expense_type_id`, read nightly by the robot from the web cabinet (descriptions name people: admins only on any page); revision 0047
- `bronze.goods_movements` / `bronze.goods_movement_lines` - KeyCRM's stock movements other than sales (`event`: `edit`, `receipt`, `transfer`, `stocktaking` and the rest of «Рух товарів»), with each one's positions (`quantity` signed; `price` the document's own; `purchased_price` the offer's when read, not the movement day's), read nightly by the robot; never deleted, a movement KeyCRM stops listing keeps its row; revision 0048
- `bronze.offer_warehouse_stocks` / `app.offer_warehouse_history` - The stock per offer and warehouse, replaced whole by every stock sync, and the Kyiv day's first reading of it, kept because KeyCRM keeps no history (revision 0050). `bronze.offer_stocks` holds the sum
- `silver.orders` - One row per order with `sales_type` materialised and the Kyiv `order_date`; what every tab reads
- `gold.daily_revenue` - Pre-aggregated daily revenue; `source_id IS NULL` is the roll-up, because distinct buyer counts do not add up across sources
- `app.order_versions` - The only record that an order ever changed; append-only, fed from what a write actually changed
- `app.stock_movements`, `app.inventory_sku_history`, `app.sku_inventory_status`, `app.inventory_history` - The stock history KeyCRM does not keep
- `app.manager_classifications` - Who sells retail, wholesale or internally, as of when; only a human knows
- `app.revenue_predictions`, `app.seasonal_indices`, `app.growth_metrics`, `app.weekly_patterns`, `app.revenue_goals` - The forecast and the goals
- `app.frozen_month_goals` - Each month's automatic goal per sales type, frozen once on its 1st (revision 0037): what `/api/goals/smart` and `/api/goals/forecast` answer for that month. One writer, the job `month_goal_freeze`; insert-only, ~72 rows a year (see "Revenue goals: the month's goal is frozen on the 1st")
- `app.data_quality_runs` / `_issues` / `_diffs` - one row per check run plus its findings; the digest and `/api/health/data-quality` read these. A failed run writes a row too, with `error_message` set — never treat row-existence as "the check ran"
- `app.order_backfill_misses` - ids KeyCRM cannot supply, or supplies without line items, so a repair job cannot loop on them forever. The two kinds are skipped differently (`core/pg_orders_read.py`): an id the gap scan found absent upstream is never asked for again (`order_id_gaps` excludes every ledgered id, whatever its age), while an order KeyCRM served without line items is re-fetched by the half-written repair once its `checked_at` is 30 days old (`MISS_RETRY_DAYS`), and each such re-fetch that comes back empty restamps it
- `app.weekly_report_sends` / `app.traffic_report_sends` - one row per week delivered; what keeps a daily job to one message a week and makes a missed Monday recoverable
- `app.promotion_versions` - every saved state of a planned promotion (revision 0039): the current state is the highest `version`, the state as of T the highest recorded at T or earlier; a promotion's id comes from the sequence `app.promotion_ids`. Append-only, one writer, `core/promotions.py` (see "Календарь акций"). `source` is `form`, `form_from_sms`, or `sms_auto` (revision 0040: written by the server when an SMS send creates the promotion; the promotion is unconfirmed while its current version carries it)
- `app.purchase_stops` - the goods the shop no longer buys (revision 0045): a product, or a whole brand by `brand_key` (casefolded and stripped, in Python), standing while `restored_at` is NULL. Never deleted: the history of the decisions. One writer, `core/purchase_stops.py` (see "The goods no longer bought")
- `app.promotion_checkins` - the answers to the bot's Monday question; `none` is an answer and is kept. Written by the bot through its store port (`core.promo_asks.RECORD_NONE_SQL`)
- `app.promotion_asks` - one row per ISO week the Monday question went out (`week_start`, its Monday): the ledger of the daily `promo_weekly_ask`
- `app.ad_spend_daily` / `app.ad_accounts` - the ad spend imported from Meta (revision 0043): one row per (platform, account, campaign, day) in the account's currency, `campaign_id IS NULL` the account's own total (read one grain or the other, never their sum), and the accounts with the import's progress (`synced_from`..`synced_through`). `app` because Meta keeps 37 months and older spend exists here alone; one writer, `core/ad_spend.py`. `bronze.nbu_rates` - the NBU's rate per (currency, day) for them, `rate_date` earlier than `date` when carried forward; one writer, `core/nbu_rates.py` (see "Ad spend from Meta")
- `app.dashboard_users`, `app.role_permissions` - Access (see "Which tabs one person may open"); `app.authorized_users`, `app.user_preferences` - the bot's
- `app.sms_campaigns`, `app.sms_campaign_members`, `app.sms_dlr_events`, `app.marketing_optouts` - The SMS campaigns, their rosters, delivery reports and opt-outs
- `app.alert_series` / `app.alert_events` - The alert journal
- `app.offer_cost_daily`, `app.catalogue_versions`, `app.revenue_prediction_vintages`, `app.revenue_goal_history`, `app.order_channel_verdicts`, `app.expense_deletions`, `app.ga4_funnel` - The analysts' captures (revision 0036): what Postgres overwrites, kept as it was, each by one writer; `app.analytics_buyer_key` and the person key's three tables are created and written by nothing yet (see "The analysts' captures")
- `meta.chain_watermarks` - Each chain's `last_sync_*` keys and its `owner:<table>` rows; `meta.mirror_state` - per-table write stamps, each capture's `capture.<table>`, and the Meta import's run under `app.ad_spend_daily`; `meta.derivation_signal` / `meta.derivation_runs` - the derivation's request counter and journal
- History, written by nothing (OD-11): `app.sync_metadata`, `app.warehouse_refreshes` (~65k rows back to 2026-03-14, still the best forensic trail of the DuckDB warehouse), `app.reconciliation_log`

ClickHouse holds a second copy of Silver and derives its own Gold from it
(the Rust worker's hourly `ch_sync`), the archive of order versions
(`history.order_versions`) and the cohorts' reads.

**Source filtering** (`REVENUE_SOURCE_IDS`, materialised as Silver's `is_active_source`):
- Included: Instagram (1), Telegram (2), Shopify (4), Виставка (5) — the exhibition, its own `sales_type`
- Included: Офлайн-магазин (7) — the offline store, opened 2026-11, its own
  `sales_type` `offline` (owner's decision 2026-11-15); see "The offline
  store" under "Retail / B2B / Internal"
- Excluded: Opencart (3) - deprecated; still synced and reconciled (`SYNCED_SOURCE_IDS`), never revenue
- A new KeyCRM source is registered once, in `SYNCED_SOURCE_IDS`: the
  integrity layer's `KNOWN_SOURCE_IDS` (whose `pg_value_domain_orders_source_id`
  WARN names an unregistered one, and whose lever line says so) and the
  reconciliation's `ACTIVE_SOURCES` read it; `REVENUE_SOURCE_IDS` and a
  branch in Silver's sales_type CASE are decisions beside it. They were
  literals of their own until source 7, which stood as a WARN from its first
  order and was compared by no reconciliation arm.
- Excluded on every source and in every sales type: an order whose buyer is the
  company's own second legal entity (`OWN_ENTITY_BUYER_IDS`, owner's decision
  2026-11-14) — a sale to ourselves. So `is_active_source` means "counts as
  revenue", not only "an active source"; see "A sale to ourselves" under
  "Retail / B2B / Internal".

## Deployment

### GitHub Secrets
Names only — this repository is public. Host, user, registry account and key
live in the repo's Actions secrets and in the owner's private notes.

```
DOCKER_USERNAME   DOCKER_PASSWORD
VPS_HOST          VPS_USER          EC2_SSH_KEY
```

### Auto-Deployment
Push to `main` → GitHub Actions builds images → pushes to Docker Hub → SSHs to
the VPS → pulls and restarts. Concurrency group `deploy-production`,
`cancel-in-progress: false` — deploys queue instead of racing.

**A merge reaches live containers on its own.** The `deploy` job names
`environment: production`, but that environment has **no required reviewers** —
the owner removed them on 2026-08-09 — so nothing waits for a human. Verified
2026-08-12: merging #70 went from merge to `completed/success` in one step. Read
the declaration as a label, not a gate. If a run ever does sit in `waiting`,
that is a reviewer requirement someone added back.

`paths-ignore` covers `**/*.md`, `.claude/**`, `.planning/**`, `tests/**` — a
commit touching only those does not deploy. A commit touching code *and* a doc
deploys as normal, because the skip needs every changed file to match.

### Manual Deployment
```bash
ssh <vps>                       # host and user: private notes
cd /opt/key-api-bot
docker compose pull && docker compose up -d
```

### nginx's configuration lands with the deploy

`nginx/` reaches nginx as a directory (`/etc/nginx/ks`), and every Python
deploy runs `nginx -t`, then `nginx -s reload`, after `up -d` and before the
health gate. An edit of `nginx.conf`, `security-headers.conf` or `error.html`
is live once the deploy is green, with no restart. A file nginx rejects fails
the deploy at `-t`, and nginx goes on serving what it has.

Until 2026-11-29 those three files were single-file bind mounts. Such a mount
keeps the inode it saw when the container was created, and `git reset --hard`
replaces the file. The reload re-read the old file and reported success, and
an edit waited for something to recreate nginx: #420's SMS send timeout was
recreated in by hand. `nginx/entry.conf` is now the one file mounted alone, at
`/etc/nginx/nginx.conf`. It only includes the configuration and never
changes, so every `nginx -t` and `-s reload` needs no `-c`. No service may
bind-mount a single file of the checkout
(`tests/unit/test_nginx_config_reaches_nginx.py`).

`worker_shutdown_timeout 330s` bounds the old worker each reload leaves: a
WebSocket can hold one for hours. It is longer than any request is given (300
s for the SMS send and the other slow endpoints), so a reload cuts only a
WebSocket, which the page reconnects at once.

What still recreates nginx is a change to its own service in
`docker-compose.yml`, or a new `nginx:alpine` image pulled by `docker compose
pull`. In a deploy, nginx is then down from its stop until web is healthy
again, because it waits for web. That was 19 s on 2026-11-29, #421's own
deploy, inside web's restart, and the browser got a refused connection
instead of the error page. Recreated by hand with `--no-deps`, nginx takes up
to Docker's 10 s stop timeout while the old one waits out its connections (12
s that afternoon).

### Other sites on this host

nginx holds 80 and 443 for the whole host. Another app on the host that needs
those ports brings its own server blocks in a folder of its own, under
`/opt/nginx-sites/<app>/` on the host. That folder is mounted read-only at
`/etc/nginx/sites` and included by `include /etc/nginx/sites/*/*.conf;` at the
end of `http`.

- **Not in this repository.** Those files are not this project's. Each app's
  own installer writes its folder, certificates included, and reloads nginx.
  No deploy here writes there, and nothing here depends on what is there.
- **Separate by name.** nginx routes by name, so nothing addressed to
  ksanalytics.duckdns.org reaches those servers.
- **Never a subdomain of ksanalytics.duckdns.org.** A subdomain would be the
  same site as the dashboard, whose session cookie is Lax.
- **Checked by every `nginx -t`.** A broken file there fails a deploy at
  `-t`, and nginx goes on serving what it has. It also turns the healthcheck
  unhealthy until its app fixes it.

`tests/unit/test_nginx_config_reaches_nginx.py` pins the mount and the include.
Adding the mount recreated nginx once, in its own deploy.

### Before any rollback to an image from before step 14

Every image built before S14-00 routes by the latch, the flags and the
step-13 and `KS_DUCKDB=off` verdicts: 3.0.292 up to the one production runs
when S14-00 deploys (3.0.298 on 2026-10-25), and every one of them requires
revision `0035_batch_e_chains`. Every step-14 image routes by none of them
(S14-00). **The target is `rollback-step14`, the last image before step 14,
pinned at S14-00's deploy** (the plan's H1; 3.0.292 is kept as
`rollback-step14-3.0.292`), or, for a later step-14 PR, the image before it
(`:s14-NN`, H8, which needs none of the three steps below — but, like every
image that requires a revision earlier than the database's, it needs
"Rolling back below a revision" first). Not 3.0.292 by number:
the images after it carry fixes a rollback to it would undo, among them
`/api/health`'s `sync` block and the web memory watchdog's alerts (3.0.293),
a malformed dashboard date or an over-long range answered 400 (3.0.295), the
customer bot's page and its `tgbot` tab (3.0.296, 3.0.298), and a dashboard
date outside 2000-01-01..2099-12-31 answered 400 and a marketing report on
29 February answered rather than a 500 (3.0.297). Before tagging
`rollback-step14` back to `latest`:

1. **Markers against owner rows.** `ls data/write-chain-owners/` and, as
   `ks_readonly`, `SELECT key, updated_at FROM meta.chain_watermarks WHERE key
   LIKE 'owner:%'`: every chain with owner rows has its marker. An image from
   before step 14 routes a chain whose marker is lost by its flag and its
   preconditions, and an unmet one sends its writes to DuckDB. Restore the
   marker (its content is the latch's ISO time from the owner row) or do not
   roll back.
2. **`.env` by exact names** (the plan's H3): every one at production's value
   — that image reads them all again, and for many an absent value means
   `duckdb` (`KS_USER_STORE` absent is a 401 for everybody). Above all
   `KS_DUCKDB=off`: the final stage deleted the DuckDB file (2026-11-12), and
   that image runs without it only under `off`. `off` is necessary, not
   enough: that image falls back to `on` whenever a coherence key is unmet
   (OD-S5-1 (a)), a start that cannot reach Postgres included, and under `on`
   it creates an empty `data/analytics.duckdb` and starts the empty-DuckDB
   boot sync. Right after such a rollback, confirm `/api/health`'s
   `duckdb_switch.held_back` is empty, no `duckdb_off_held_back` page fired
   and no new `data/analytics.duckdb` appeared; if any did, stop that image.
3. **`meta.alembic_version`** is the revision that image requires
   (`0035_batch_e_chains` for every image built before S14-00, and for every
   image before revision 0036). From `0036_analytics_captures` on it is not:
   "Rolling back below a revision", below, comes first, and its step 1 goes
   before the retag.

Every image before the own-entity rule (2026-11-14), this target among them,
counts the company's own legal entity's orders as revenue again from its
first derivation tick (758 755.00 of 2026), and the roll forward takes them
out again on its own; see "A sale to ourselves is revenue nowhere".

Every image before the offline store (2026-11-15), this target among them,
treats source 7 as unknown and not revenue from its first derivation tick:
the store's orders leave revenue and fall back to the manager rule (its
seller's are `internal`), `sales_type=offline` and `source_id=7` are a 400,
the reconciliation compares none of them, and the integrity layer files
`pg_value_domain_orders_source_id` (WARN) again. A page or a filter left on
"Офлайн-магазин" answers 400 until the roll forward. Nothing to undo by
hand either way: Silver is derived whole on the next tick.

Fast: `docker tag …:rollback-step14 …:latest` for web, bot and migrate, then
`docker compose up -d` without `pull` — after the stamp has moved, from 0036
on. Proper, for an image that requires the database's revision: `git revert`
the PR and let CI deploy. For one below it, Proper is the Fast rollback
first and the revert after, for the record (below).

### Rolling back below a revision

From revision 0036 on, a rollback to any image that requires an earlier
revision than the database is at — `rollback-step14`, an `:s14-NN`, the
image just before 0036's, 0037's, 0038's or 0039's own PR, any earlier version by
number — moves `meta.alembic_version` down first, with a migrate image that
knows the revision the database is at. Alembic steps down from a revision
only through that revision's own module, and an older migrate image has none.

1. **The stamp, while `keycrm-migrate:latest` is still the image at the
   database's revision** — before any retag or pull, down to the revision
   the target requires:
   `docker compose run --rm --no-deps migrate alembic downgrade 0035_batch_e_chains`
   for `rollback-step14` and every image before 0036,
   `… alembic downgrade 0036_analytics_captures` for an image between 0036's
   PR and 0037's, `… alembic downgrade 0037_frozen_month_goals` for one
   between 0037's and 0038's, `… alembic downgrade 0038_order_discounts`
   for one between 0038's and 0039's. Each moves the stamp and executes nothing
   else: the eleven tables of the analysts' captures (owner decision D2),
   the frozen month goals (0037) and their rows stay; the captures and the
   goal freeze stop while the older image runs, and it computes every
   month's goal live. The eleven discount columns of `bronze.orders` and
   `bronze.order_products` (0038) stay the same way: an image below 0038
   names its order columns one by one and never sees them. An order such an
   image rewrites keeps its header's discount, but the lines it rewrites lose
   theirs: it deletes them and inserts them back naming its own six columns,
   so the six discount columns read NULL; and an order it inserts holds NULL
   in the header's five. After the roll forward the 05:30 reconciliation
   names those inside its 90 days and re-fetches them by id, behind the
   revenue drifts; for older ones, or sooner, re-run
   `scripts/backfill_discounts.py` from the page holding the first order it
   wrote. The promotions calendar's three tables and its sequence
   (0039) stay too: an image below 0039 has no calendar, no Monday question
   and no `planned_promotions`, and a [Немає] tapped meanwhile is refused by
   a bot that does not know the button. For an image between 0040's PR and
   0041's, `… alembic downgrade 0040_promotion_source_sms_auto`; that one
   also drops the Rust worker's journal (0041), a working buffer. Every step
   down through 0051 makes К2's thirteen `*_rust` shadow tables again, empty
   (0051 dropped them); nothing reads them until somebody seeds them there,
   and 0041's own way down drops them for good. For one
   between 0041's and 0042's, `… alembic downgrade 0041_k2_shadow`, which
   revokes the worker's live grants and drops two columns of its journal
   (0042, К2's live write). An image that knows the switch, 0042's and up to
   К2 step 5c, writes a landing itself once `executor:k2:<landing>` says
   `python`: set them with that image's own `scripts/job_executor.py` once it
   runs, because a web since step 5c refuses to. For one between 0042's and
   0043's, `… alembic downgrade
   0042_k2_live`. In every case the ad spend imported from Meta (0043,
   three tables) stays, an image below 0043 has no import and no
   `/api/marketing/ad-spend`, and the next run of a 0043 image after the
   roll forward pulls the days it missed, from where its last completed
   pull stopped. For one between 0043's and 0044's, `… alembic downgrade
   0043_ad_spend`. Every step down through 0044 drops the two functions
   through which the worker keeps the catalogue's record and revokes its
   grants on the catalogue's history (0044, the catalogue written live):
   `executor:k2:categories` and `executor:k2:products` are among the ones to
   set to `python` in the older image.
2. **The images, at once**: tag the target as `latest` for web, bot and
   migrate — `…:rollback-step14`, or `docker pull …/keycrm-<image>:<VERSION>`
   for an earlier version by number, which every deploy pushes beside
   `latest` — and `docker compose up -d` without `pull`. The older migrate's
   `upgrade head` is then a no-op, and web and bot start.
3. **A `git revert` only after**, if one is wanted for the record: its deploy
   meets a database at the revision it requires, and its migrate is a no-op.

**Skipped, the stamp move stops the running web and bot — they do not merely
stay old.** A retag's `up -d`, or a revert's deploy, recreates them, and they
wait for `migrate` to complete successfully; the older migrate image's own
`alembic upgrade head` exits 255 ("Can't locate revision identified by" the
database's revision, `'0036_analytics_captures'`, `'0037_frozen_month_goals'`,
`'0038_order_discounts'`, `'0039_promotions'`, `'0040_promotion_source_sms_auto'`,
`'0041_k2_shadow'`, `'0042_k2_live'`, `'0043_ad_spend'` or a later one), so web
and bot are left `Created`, not running
(measured with Compose 2.23). A revert deployed first is the same outage for
the whole CI build and deploy, and by then `latest` is the older migrate
image, which cannot step down. The other order costs seconds: between steps
1 and 2 the running web refuses every Postgres read (`require_revision`
asks the stamp on each, uncached: a 401 for every session but a hardcoded
admin's, a 503 on every tab), so the two go together, in one sitting.

**A stamp move missed**: the image at the database's revision is still on
Docker Hub under its version (`deploy.yml` pushes `:<VERSION>` beside
`:latest`; the host's `docker image prune -f` may have taken it locally).
Bring it back as `latest` for migrate alone, step down, and go on with step 2:

```bash
docker pull …/keycrm-migrate:<the version at the database's revision>
docker tag …/keycrm-migrate:<that version> …/keycrm-migrate:latest
docker compose run --rm --no-deps migrate alembic downgrade <the target's revision>
# then step 2: tag the target as latest for web, bot and migrate; up -d
```

Measured 2026-11-13 on a throwaway Postgres with origin/main's migrate tree
(0035): at 0036 its `upgrade head` exited 255 and its `require_revision`
raised; after the downgrade its `upgrade head` was a no-op and
`require_revision` passed, every table and row intact; the 0036 tree's
`upgrade head` then put the stamp back and moved nothing else.

## Docker Commands

```bash
# Run all services but the Rust ones, which sit in profiles of their own
docker-compose up -d

# The revenue chart's service (without it that chart is a 503)
docker-compose --profile rust up -d rust-api

# View logs
docker-compose logs -f web
docker-compose logs -f bot

# Restart specific service
docker-compose restart web

# Rebuild
docker-compose up -d --build
```

### Local Development
```bash
# Terminal 1: FastAPI backend
uvicorn web.main:app --host 0.0.0.0 --port 8080 --reload

# Terminal 2: the revenue chart's service, which web has no copy of. What it
# wants exported is in rust/README.md, "The chart on a laptop". Without it
# that chart alone fails.
cd rust && cargo run -p ks-api

# Terminal 3: Vite dev server (with proxy to both)
cd web/frontend && npm run dev

# Build frontend for production
cd web/frontend && npm run build

# Component library (Storybook): dev on :6006, static build to storybook-static/
cd web/frontend && npm run storybook
cd web/frontend && npm run build-storybook
```

## Monitoring

```bash
docker-compose ps
docker-compose logs --tail=50 bot
docker-compose logs --tail=50 web
docker-compose logs --tail=50 nginx
```

### The /api request log

`docker logs` goes with the container, and on 2026-10-29 the dead-route audit
found four hours of it: too little to call a lever run by hand once a month
dead. So nginx also writes one JSON line per HTTPS request under `/api/` to
`/var/log/ks-api/api.log` on the host (`nginx/nginx.conf`, `ks_api`): time,
method, path, status, bytes, both timings, the upstream by name and by
address. **No client address, no user agent, no query string**: the query of
a search is what somebody typed. The path is cut out of the request line as
it arrived, so a request answered with the 502 page keeps its own path.

The bound is the `api-log` service, declared beside the mount that creates
the log (`nginx/api-log/rotate.sh`, every five minutes): the file is cut at
the first pass after midnight UTC, or past 32 MiB, compressed, and the newest
62 cuts are kept. That is two months on an ordinary day, and in a flood never
much more than 62 × 32 MiB of text. Copy, then truncate, because nothing
there can signal nginx: a line written inside the copy can be lost.
`tests/unit/test_api_request_log.py` holds the path, the format and the bound
to each other and runs the script.

Which routes were asked, on the host:

```bash
zcat -f /var/log/ks-api/api.log /var/log/ks-api/api-*.log.gz | python3 -c '
import collections, json, sys
c = collections.Counter((r["m"], r["p"]) for r in map(json.loads, sys.stdin))
for (m, p), n in c.most_common(): print(n, m, p)'
```

### The requests we send KeyCRM

`/api/health`'s `keycrm` block (`core/keycrm_meter.py`, К5's step 1) counts
what web sends the KeyCRM API from its start, retries included: the last 60
seconds and the last hour, the largest of each within the last day, the
answers 429, and KeyCRM's own `X-RateLimit-*` (null: it has sent none).
`listings` holds every listing read to its end against the `total` KeyCRM
gave. Nothing judges any of it.

**It is web's alone, and KeyCRM counts more against the key**: the bot is
another process and `ks-tg-bot` another project. The cabinet robot
(`core/keycrm_cabinet.py`) asks another API and is not in it. It is held in
memory, so a deploy starts it again. The endpoint is public: no count by
endpoint goes into it (one request a buyer is the number of new customers),
and no count of orders.

### Checkout monitoring: is buying on the site broken? (2026-12-10)

The owner asked to hear at once when buying on koreanstory.com.ua breaks.
Eight jobs of the web scheduler, every ten minutes on the clock, the
seven-day one counting once a day (`core/checkout_watch.py`), each with its own
switch:

| Job | Watches | An incident when |
|---|---|---|
| `checkout_cart_watch` (`KS_CHECKOUT_WATCH_CART`, on) | GA4 realtime: product views since the last `add_to_cart`, from Ukraine and "(not set)" | 140 views and 45 min since the last add (`KS_CHECKOUT_CART_VIEWS`, `KS_CHECKOUT_CART_MINUTES`); 350 until 2026-12-21, 230 until the GTM custom pixel was disconnected on 2026-12-23 |
| `checkout_probe` (`KS_CHECKOUT_WATCH_PROBE`, on while `KS_CHECKOUT_ALERT_RECIPIENTS` names somebody; off until 2026-12-24) | one item in a cart, `/cart.js`, Chekly's checkout page, Chekly's cart API (`core/checkout_probe.py`) | 2 failed probes in a row (`KS_CHECKOUT_PROBE_FAILURES`), over after 3 good ones |
| `checkout_orders_watch` (`KS_CHECKOUT_WATCH_ORDERS`, on) | the last Shopify order (source 4) in `bronze.orders` | 240 minutes without one, counted inside 09-24 Kyiv (`KS_CHECKOUT_ORDERS_GAP_MINUTES`, `KS_CHECKOUT_ORDERS_HOURS`), judged only while the order sync lands |
| `checkout_script_watch` (`KS_CHECKOUT_WATCH_SCRIPT`, on) | the shop's cart page as this server gets it: the `<script>` tags that load Chekly's script | not exactly one, 2 readings in a row (`KS_CHECKOUT_SCRIPT_FAILURES`) |
| `checkout_begin_watch` (`KS_CHECKOUT_WATCH_BEGIN`, on) | GA4 realtime: minutes with an `add_to_cart` since the last `begin_checkout`, from Ukraine and "(not set)" | 30 such minutes and 90 minutes inside 09-24 Kyiv since the last checkout, raised only inside those hours (`KS_CHECKOUT_BEGIN_ADD_MINUTES`, `KS_CHECKOUT_BEGIN_MINUTES`, `KS_CHECKOUT_BEGIN_HOURS`) |
| `checkout_chekly_watch` (`KS_CHECKOUT_WATCH_CHEKLY`, on) | GA4 realtime: people on Shopify's own checkout and on Chekly's over two hours, from Ukraine and "(not set)" | 3 people on Shopify's who are at least 25 % of those on Chekly's (`KS_CHECKOUT_CHEKLY_PEOPLE`, `KS_CHECKOUT_CHEKLY_SHARE`) |
| `checkout_week_watch` (`KS_CHECKOUT_WATCH_WEEK`, on), daily at 10:20 or the first hour after it that GA4 answers | GA4's daily report: the same two over the last seven whole days, without the days `checkout_chekly_watch` told of | 10 people who are at least 4 % (`KS_CHECKOUT_WEEK_PEOPLE`, `KS_CHECKOUT_WEEK_SHARE`), until either is under 70 % of its bound; told again when the share doubles |
| `checkout_zero_lines_watch` (`KS_CHECKOUT_WATCH_ZERO_LINES`, on) | the cart page `checkout_script_watch` has just read: the theme's `ks-zero-lines` snippet | not there, 2 pages in a row (`KS_CHECKOUT_SCRIPT_FAILURES`) |

- **Who is told**: `KS_CHECKOUT_ALERT_RECIPIENTS` alone, Telegram ids typed
  into `.env`, empty by default; while it is empty nothing is sent and the
  checks log what they would have said. Never `ADMIN_USER_IDS`: an admin on
  that list must not receive technical alerts (the owner's rule). So these
  messages go through `send_admin_message_http` with the list, never through
  `raise_alert`, whose Gate, escalator, journal and digest all speak to every
  admin. `tests/unit/test_alert_recipients.py` counts the one send.
- **In Russian** (2026-12-24): the language of who is on the list, so the
  admins' default, English, does not apply. What happened, since when and what
  to do in plain words; the technical part short and in brackets. The same
  words are the verdicts in `/api/jobs`.
- **One incident, one message**: the first confirmed failure is announced once
  and its end once. A check that cannot look for `KS_CHECKOUT_BLIND_MINUTES`
  (180) says so once, also inside an incident. While GA4 does not answer, one
  check says it for all four that read it.
- **An empty answer is not a healthy one**: GA4 answers 200 also when nothing
  reaches it any more. The cart check needs a product view, the live Chekly
  check a visit in 14 hours, the seven-day one a visit in its week; without
  them they cannot look, and say so.
- **Nothing told is lost**: a message that reached nobody is sent again on
  every run for two days, with its time once it is late. The state is
  `data/checkout-watch.json` (eight entries), so a deploy inside an incident
  neither repeats nor loses it.
- **Why a streak and not one window** (GA4, 2026-10-10..12-09, minute by
  minute): a 30-minute window with no add happened in 2-8 % of daytime
  windows, because adds come from 3-4 people a half hour, in bursts; abroad
  bots reached 6 813 product views without an add. From Ukraine the most
  views between two adds in those 61 days was 305. Detection takes 80-125
  daytime minutes, faster under heavier traffic.
- **Why 240 minutes inside 09-24** (`bronze.orders`, 90 days to 2026-12-10,
  2 517 site orders, the check simulated every ten minutes as the job runs):
  240 minutes gave 7 incidents in 89 days, 210 gave 20, 300 one, 360 none.
  KeyCRM lists a site order about 15 minutes after it is placed (31 at p99),
  and the simulation waited for that. Orders come at 1.4-2.0 an hour from 09
  to midnight, 23-24 as many as 09-10, so the last hour counts. An outage
  that starts before 20:00 is told after 220-240 minutes; one that starts
  later, the next morning. On 31 December the hours end at 18: last
  winter nobody ordered from then until the next morning.
- **What the probe calls broken**: what a customer would meet. A shop that
  turns the probe itself away (401, 403, 429, 430, a check of the browser) or
  a search that fails is blindness; a 429 from Chekly is a failure, since one
  request in ten minutes is no flood of ours.
- **The probe's footprint**: one Shopify cart and one Chekly checkout a day,
  six at most (Chekly keeps one checkout per cart token), no contact details, never
  Chekly's `begin-checkout` (its server-side Meta and Google events), no
  JavaScript, so no analytics visit. The shop's `products.json` answers this
  server 429, so the probe finds an item through predictive search. Whether
  Chekly's statistics count the daily checkout is not known.
- **Why Chekly's script, once** (2026-12-11):
  - The theme (`koreanstory-shopify`, published 2026-12-09) loaded the script
    from a snippet of its own.
  - Chekly's check looks for its block in `layout/theme.liquid`. It told the
    owner the script was "not installed", and their app added the block.
  - For an hour and a half every page started the script twice; it has no
    guard against that.
  - With none, Chekly's redirect to its checkout is gone, in Chekly's words.
    Whatever then reaches Shopify's own checkout still makes orders, so the
    orders check stays quiet.
  - The check is one GET of `/cart`, about 140 KB on the wire: no cart, no
    JavaScript. A 429, a challenge or a page that is not the storefront is no
    verdict. A redirect to another page of the shop, `/password` when it is
    closed, is judged and named.
- **Why adds with nobody at the checkout** (2026-12-12):
  - From 01:59 to 12:05 «Оформити замовлення» in the cart drawer did
    nothing: the theme's guard for the expired fortune wheel took the click.
  - Views and adds went on, so the cart check stayed quiet. The orders
    check would have spoken at about 13:00.
  - What fell was `begin_checkout`: from Ukraine there was none after 00:57.
    In 90 days every one from Ukraine came from a checkout: Chekly's page,
    Chekly's server, or Shopify's own `/checkouts/` pages.
  - Bots abroad open Shopify's checkout all night, so the count reads
    Ukraine and "(not set)" only.
  - It counts minutes with an add, not adds: each add arrives as three
    events, and one person adding a dozen products is a burst.
- **Why 30 minutes with an add and 90 daytime minutes** (GA4 minute by
  minute, 2026-09-13..12-15, simulated as the job runs):
  - Five incidents in those 94 days besides 12.12. In none of them did an
    order arrive without a checkout before it, so GA4 missed no checkout
    there.
  - On 12.12 it fires at 11:00. A checkout broken at 10, 13, 16 or 19
    o'clock on any of those days is told after a median 130-180 minutes;
    the orders check needs about 240.
  - With 25 minutes it is told half an hour sooner and fires 9 times, three
    of them in the three days after 12.12. With 35 it fires 3 times, and an
    outage at 16:00 is told after a median 210 minutes.
  - Nothing is raised at night: the first run after 09:00 says it. An
    incident raised before midnight stays open until a checkout.
  - One checkout ends an incident. On 12.12 somebody reached the checkout
    another way at 11:21, with the drawer still broken, so a "works again"
    then would have come too early.
- **Why buyers on Shopify's checkout** (2026-12-24):
  - When Chekly's server refuses a cart, its page opens Shopify's own
    checkout instead, and that one takes PayPal only. The other buyers still
    order, so the five checks above stay quiet.
  - GA4 realtime has no page address, only the title. Shopify's reads
    «Оформлення замовлення - Korean Story» or "Checkout - …", Chekly's
    "Checkout" alone. Checked on every title of 2026-06-01..12-23.
  - It counts people (`activeUsers`), not events: one person reloads the page
    several times. A window is half an hour, and the two hours are four that
    do not overlap. Who comes back in another window counts again, so the
    alert says how many times a page opened.
- **Why 3 people and 25 %** (GA4, 2026-06-01..12-23, the check itself run
  every ten minutes over it): 45 incidents. Without the carts with a sold-out
  product, which the theme clears since 2026-12-24, 10 in 184 days, five of
  them on days when carts of every kind were refused. A checkout that sends
  everybody away in the daytime is told after a median 70-90 minutes; the
  probe needs 10-20. Until 2026-12-24 GA4 saw about four buyers of five; with
  all of them the same bound gives about three incidents a month, and
  `KS_CHECKOUT_CHEKLY_PEOPLE=4` about one.
- **Why a seven-day one beside it**: a few buyers a day, one at a time, never
  make three in two hours. Its days start at 2026-12-25 (`WEEK_SINCE`), the
  first whole one with the theme's fix. The days the live check told of are
  left out: with them a four-hour outage was told again the next morning on 46
  of 60 days, after it was over.
- **Why the theme's own fix is watched**: a product that sells out in a cart
  stays there with quantity 0, and Chekly answers such a cart 400. The theme's
  `snippets/ks-zero-lines.liquid` takes these lines out. A theme update or an
  unticked box («Korean Story: оплата») removes it without a sign. Once Chekly
  skips such lines itself, turn off the snippet and
  `KS_CHECKOUT_WATCH_ZERO_LINES` together.
- **To turn it on**: add `KS_CHECKOUT_ALERT_RECIPIENTS` to `/opt/key-api-bot/.env`
  after a backup of `.env`, then `docker compose up -d web`. Check
  `/api/jobs` for the eight jobs' results; `POST
  /api/jobs/checkout_probe/trigger` runs the probe at once.

## Testing

`pytest.ini` sets `testpaths`, `asyncio_mode = strict`, and deselects the
`external` and `slow` markers by default, so a bare `pytest` is the safe run —
no paths to remember, nothing reaching the network.

**Baseline as of 2026-11-28, after the test rewrite (the review of
2026-11-18: its five batches and the brittle tests left outside its lists),
with the store up: 9 370 passed, 62 skipped** — measured in Docker as CI runs it (Python 3.14 with `requirements-dev.lock`, a throwaway
Postgres 17.2, `TZ=UTC`); the skips are ClickHouse (25), the Rust pilot's
service (18, which `.github/workflows/rust-pilot.yml` runs), the Rust
worker's K1 harness (11, which `rust/harness/k1-ch-sync.sh` runs), "root lists
a directory" (5), no real gpg (2) and one TIMESTAMPTZ case. Any change that
lowers the passing count is a regression until explained; a batch of the
rewrite explains its own drop, since it replaces brittle tests with fewer
behavioural ones. Deleting web's copy of the revenue trend (December 2026)
took 149 tests, and the service's skips are 61 since: what they held is in
`rust/README.md`, "What holds the answer". (It was 9 400 passed after batch 5
and #416; 9 406 passed
and 60 skipped that morning, after batch 3, and 9 404 once batch 4 deleted two tests that read the frontend's
source; 9 407 passed and 55 skipped on 2026-11-27, before batch 3; 9 341 then,
after batch 2, and 9 470 just before that; 9 221 on
2026-11-23, after batches 0 and 1; 9 378 on 2026-11-19, with revision 0039;
9 045 on 2026-11-18, after the cleanup that deleted 1 300 tombstone cases —
tests guarding the finished DuckDB exit — 10 344 just before it, 9 288 on
2026-11-05, 1 297 on 2026-08-14 without a store, and 3 771 with one on
2026-09-08.)

**CI runs the suite against a real PostgreSQL** since 2026-09-08. Without one,
every differential test — the ones proving DuckDB and Postgres answer the same
question the same way, and since step 14 Postgres the same as DuckDB's answers
recorded on their fixtures (`tests/integration/golden/`) — skipped itself on
`KS_PG_DSN`, so **60 checks never
ran on a pull request**, including all 20 guarding the /traffic port. That tab
reads Postgres in production behind a silent fallback to DuckDB, so a query
broken in one engine only would have kept the page working and left an ERROR
in a log nobody reads. `.github/workflows/ci.yml` now starts
`postgres:17.2-alpine` after checkout with `postgres/initdb` mounted (a
`services:` block starts *before* the checkout that would supply those
scripts), applies `alembic upgrade head`, and **fails the job if any test
still skips for want of PostgreSQL** — the arrangement breaking silently is
the state it replaced. ClickHouse still has no container in CI, so its
differential tests skip there. `tests/unit/test_ci_workflow.py`
pins all of it, including that the image matches `docker-compose.yml` and
`deploy/gate_with_stores.sh`.

```bash
# The suite. No network, no production data.
pytest -q

# What CI runs. The store tests need a database; `deploy/gate_with_stores.sh`
# builds one on the VPS, and locally any throwaway will do:
#   docker run -d --name pg -p 5432:5432 -e POSTGRES_USER=postgres \
#     -e POSTGRES_PASSWORD=x -e POSTGRES_DB=ks \
#     -v "$PWD/postgres/initdb:/docker-entrypoint-initdb.d:ro" postgres:17.2-alpine
#   docker exec pg psql -U postgres -tAc "ALTER ROLE ks_app WITH PASSWORD 'x'"
#   KS_PG_DSN=postgresql://ks_app:x@127.0.0.1:5432/ks alembic upgrade head
KS_PG_DSN=... pytest -q

# On a machine that is not UTC, `test_expenses_two_engines.py` fails three
# ways: it compares *rendered* timestamps, so it only passes where the
# renderer agrees with Postgres. CI and the production image are UTC.
TZ=UTC KS_PG_DSN=... pytest -q
```

`pytest -m external` runs nothing today: its one test, KeyCRM against the
production DuckDB file, went in step 14's S14-03 with `scripts/check_date.py`
and `scripts/force_resync.py`. `reconciliation_pg` makes that comparison every
morning, and a resync is `POST /api/sync/resync` (`/api/duckdb/resync`
until step 14's S14-17, then an alias until the final stage removed it on
2026-11-12; a POST there answers 405 now and a GET the JSON 404, as for any
path no route serves).

### Type checking

`basedpyright` is CI's second job (`typecheck`), beside the suite. It covers
`core web bot scripts deploy migrations`, everything the pyflakes guard walks
except `tests/`. It runs in `standard` mode and models Python 3.14 on Linux
(`pyrightconfig.json`). It fails on any error or warning that is not in
`.basedpyright/baseline.json`, and on a baseline that still lists a finding the
code no longer has. **The baseline only shrinks.**

pyflakes sees a name nobody defined; this sees a call that cannot succeed, on
lines no test runs. Its first run (2026-10-21) found 1 122 findings, and five
of them were three live defects:

- the web memory watchdog had raised AttributeError on every alert since
  2026-09-14;
- a language chosen in the bot's settings had been stored and never confirmed
  since #76;
- `/api/health` had published `sync: null` since 2026-02-12.

The other 1 117 are the baseline. Most of them are:

- python-telegram-bot's Optional attributes;
- DuckDB rows typed `tuple | None`;
- values the code knows are set and the checker cannot see;
- third-party stubs.

Two of those were a latent defect in code nothing called:
`MeiliClient.get_stats` called `.get` on a pydantic model. The method was
deleted on 2026-12-02.

Run it the way CI does. The findings depend on the installed packages' own
annotations, and the laptop's fastapi and pandas are not production's:

```bash
docker run --rm -v "$PWD:/w" -w /w python:3.14-slim sh -c \
  'pip install -q -r requirements-dev.lock && basedpyright'
```

The baseline matches a finding by file, rule and column span, not by line.
Moving code leaves it alone, but editing the expression a baselined finding
sits on changes its span, and the finding then reads as new. When that
happens, fix it, or rewrite the baseline with `basedpyright --writebaseline`
in the same container, so that the moved entry shows in the diff. Rewrite the
baseline in the same commit as any fix that removes a finding, or the job
fails on the leftover. A basedpyright bump is a commit of its own, with the
baseline rewritten beside it.

### The frontend

`frontend` is CI's third job: in `web/frontend` it runs `npm ci`, the Vitest
suite (`npm test`) and the production build (`npm run build`, which is
`tsc -b && vite build`), on Node 20 — the major `Dockerfile.web`'s
`node:20-alpine` builds with, and `tests/unit/test_ci_workflow.py` holds the
job to it. Until it existed nothing ran npm on a pull request, so a frontend
change was first built by the image, after the merge. `tsc --noEmit` is no
stand-in for the build: `tsconfig.json` lists no files of its own, so it
checks none.

## Caching

**There is no server-side response cache, and there never has been in
production.** There was a Redis client (`core/cache.py`) for months, but no
Redis container ever existed in `docker-compose.yml` (`git log -S redis --
docker-compose.yml` is empty), so it was a no-op in every environment it ever
ran in. It was deleted 2026-08-10 along with the `redis` dependency, the
startup connection attempt, and the TTL/warming config knobs for a job that
never existed.

This section used to describe a 5-minute TTL and warming every 4 minutes. It
was describing a system that has never run, and that fiction is the reason a
later audit rated the "missing" cache as the standing cause of dashboard
latency. Measured on prod 2026-08-10 instead: at the TTL the code actually
used, a cache would hit **0.1%** of requests, and it would hit **none** of the
slow ones — the slow requests come from a user stepping through dates, where
every URL is distinct. The real costs are elsewhere; see
`.planning/redis-cache-investigation/`.

**If caching is ever warranted again** — a wall-mounted dashboard, several
people on one shared link — the shape is a bounded in-process TTL cache with a
TTL checked against the frontend's refetch cadence, not a datastore. Do not
reintroduce one without a hit-rate measurement on real traffic first.

What does exist:
- **Small in-process caches where evidence demanded them** — `/api/health`
  stats (60s), product categories, product brands
- **Client-side caching** — TanStack Query, 2 min for realtime data
  (`web/frontend/src/hooks/useApi.ts`), which absorbs most repeats before the
  server sees them
- **Nothing in the browser's own cache under `/api/`** (2026-11-20). nginx
  answers both API locations with `expires -1` (`Cache-Control: no-cache`),
  and the client's GETs ask with `cache: 'no-store'`. Under `expires 60s` the
  browser answered the refetch after a save from its own copy for a minute:
  a promotion just saved was missing from the list, and saving it again made
  two. What to reuse is TanStack Query's call, which knows a save has made an
  answer stale. `tests/unit/test_api_not_cached.py` holds both halves.
- **A GET in flight is shared only while no write comes between**:
  `fetchApi` hands a second caller the pending request only if no write was
  sent or answered since it left (`writeEpoch`,
  `web/frontend/src/api/client.ts`), so the refetch after a save never gets
  an answer read before it
- **Gzip compression** - ~70% smaller responses
- **orjson** - Fast JSON serialization

## Key Features

### Web Dashboard
- Revenue trend with daily breakdown
- Sales by source (bar + doughnut)
- Top products by quantity and revenue
- Category drill-down
- Brand analytics
- Customer insights (new vs returning, AOV trend)
- MilestoneProgress with goal tracking and celebrations
- ML revenue prediction (forecast bars for remaining month days)
- The revenue trend's toggle «Постоянные и новые»: each sold bar split into returning and new customers
- «Дозаказ» on /inventory: how long each good's stock lasts, what to order, the money at stake
- The assortment matrices: the goods the shop earns on and the goods that bring it customers, by rule
- Responsive design with mobile optimizations

### The trend split into returning and new customers

A toggle in the revenue chart's header, «Постоянные и новые» (requested by
the owner, who chose variant A of the mockup, 2026-12-01). Off by
default, and off the chart is exactly what it was: the split is not asked
for. On, each sold day's
bar (a month's, by month) is drawn in two parts, returning customers at the
bottom (`#2563EB`) and new ones on top (`#eb6834`), with a 1.5 px gap of the
card's colour between them; the legend's «Постоянные» and «Новые» replace the
period's own entry, the tooltip says «Постоянные ₴X (Y %) · Новые ₴Z», and the
header says «постоянные 71 % (год назад 69 %)». The forecast bars and last
year's line are never split: a forecast split by returning share was tried on
history and was not more accurate. The choice is remembered per viewer in
`localStorage` (`ks_trend_customer_split`). While the split loads, or after
it failed (a line says so), the bars stay whole. A sold day the split does not
hold yet, because the trend was read after it, is drawn whole and the split is
asked again once.

**Who is returning** is Silver's rule (`silver_recompute_ctes`): a buyer whose
earliest non-return order, on any source and of any sales type, is before the
day. So returning is `buyer_id IS NOT NULL AND NOT is_new_customer`, Gold's
`returning_customers` in money, and new is every other earning row: a first
day's orders and an order with no buyer. A buyer whose first order was on
Opencart, an internal shipment or a b2b order is returning on a retail order.
One predicate and its complement, so the two parts add up to the slice.

**It adds up to the trend's bar** under every filter, because the slice is
`insights_filter_scope`, which picks the trend's measure by the trend's rule:
the order lines and their value under a brand or a category, whole orders'
`grand_total` otherwise, Gold's revenue over the same rows.
`tests/integration/test_revenue_customer_split.py` holds `returning + new` to
what the cards say was sold on every date, by day and by month, for every
filter the header sets, and `tests/integration/test_rust_pilot_trend.py` holds
the chart's bars to both. The split reads Silver while the unfiltered trend
reads Gold, so in the moment between their two rebuilds (separate
transactions) a new order can be in one and not yet the other. The page's next
read agrees. Colours are a pair of their own, `CUSTOMER_SPLIT_COLORS`
(`utils/colors.ts`):
`CUSTOMER_COLORS`' blue and purple are 0.4 ΔE apart to a deuteranope.

### The cohort block: which months count (/, «Когортный анализ»)

A cohort is the customers whose first order fell in one month, M0; Mn is the
n-th month after it. Since 2026-12-25 `core/cohorts.py`, pure, holds the rules,
`CustomersMixin` asks ClickHouse, and the page draws the answer.

- **A month that has not begun is null, and a finished one nobody bought in is
  0.** The one still running carries its figure so far and is named,
  `partialMonth`: the matrix draws it with a dashed outline.
- **The averages, the M1 badge, the trend and the best cohort read finished
  months only.** The running month stood in all of them, so the newest cohort
  looked the worst until its month was over. The badge names its cohort.
- **Cohorts are scored on the same months**: M1 and M3, those with both over;
  on M1 alone when fewer than two have both.
- **The best of one cohort is no best**, there or in the lifetime value: the
  card shows a dash.
- **A fall is called gentle only where it is one**: the last month stands lower
  than the month its steps turn small at.
- **Lifetime value is compared through one month** (`throughMonth`, over
  `cohortsCompared` cohorts). A younger cohort's line ends at its last finished
  month, and the cohort is in neither the average nor the best. Its months to
  come used to be drawn as if they had been lived.
- **«Группа риска» is two groups that never overlap**: at risk, silent for
  longer than the chosen days, and lost, for longer than twice as many. Each
  has its own count, share and money. The share and the money beside the first
  one's count used to be both groups'.

Held by `tests/unit/test_cohorts.py` (the rules),
`tests/integration/test_cohorts_two_engines.py` (the queries) and
`components/__tests__/CohortTab.test.tsx` (the page).

### Restock: what to order (/inventory, «Дозаказ»)

The owner's decision of 2026-12-07, after a mockup on real data: /inventory is
two sections, each a path (`utils/inventoryTabs`) — «Дозаказ» at `/inventory`,
where the tab opens, and «Обзор» at `/inventory/overview`, everything the tab
held before, unchanged. `GET /api/stocks/alerts` (`gold.v_restock_alerts`)
stays and the page does not read it: it divided by calendar days, so a good out
of stock for most of the window read as slow, and it said nothing of money.

- **The pace is over days in stock.** Availability (quantity − reserve, never
  under 0) is rebuilt for every past day by walking back from
  `app.sku_inventory_status` through `app.stock_movements`
  (`RESTOCK_SQL`, `core/repositories/inventory.py`). A day with no stock and no
  sale is left out, and so are the days of a planned promotion (the current
  version in `app.promotion_versions`, not cancelled), units and days alike.
  The window is the last 90 complete Kyiv days, or 180 when the 90 hold under
  30 days in stock (sunscreen stays on 90); the denominator is never under 30
  days. A history that does not add up (availability rebuilt under 0) falls
  back on the calendar pace.
- **Two paces.** Cover and the order use everything that leaves the warehouse
  (every line that is not a return: wholesale, gifts, shipments to bloggers);
  the money uses paid lines only (not a return, a revenue source, not
  `internal`, price over ₴1).
- **Statuses** (`core/restock.py`): `out` (no stock, a paid sale in the last 60
  days), `urgent` (cover under the lead time), `soon` (under the lead time + 7
  days' safety + 7 days to the next review), `ok`, and `long_out` (no stock and
  no paid sale for 60 days or more; after a year without one it is not listed
  at all). A good nobody paid for in the window is `ok` whatever its cover.
  Among all goods a `long_out` one shows only when it sold in 3 of the last 12
  months or more, earned ₴5 000 of profit a month or more, and is not a set
  (`longOutShown`). The order is ceil(pace × (lead time + 30) − available); a
  long-gone good has no pace, so its figures and its order are the average
  month of the months it sold in, over the last twelve.
- **Profit for the admin role only**, as in /margin's stock section: `gpMonth`
  and `noCost` are null for anybody else, and a ticked `margin` tab does not
  hand them over (`tests/integration/test_restock_permissions.py`).
- **The page** (`RestockSection`, `RestockList`): five tiles, one a status,
  each a filter; «Все | Дозаказать»; a table whose headers sort, money first,
  the product pinned; on a phone two lines a product and a sort select; a row
  opens its details in place. Among all goods the sunscreen waits in a fold of
  its own. The CSV is the rows on screen.
- **The assortment matrix** (the profit core, the traffic products) is a layer
  the list draws over itself, joined by product id: `RestockSection` asks
  `GET /api/assortment/matrix` (`useAssortmentMatrix`, kept an hour) and maps
  the answer with `utils/restock.toRestockMatrix`. Chips above the tiles, each
  counted by the products the list holds; every member listed; the rule's own
  figures in a row's details, ending «по правилу матрицы» — its retail profit
  (the admin role only), its months, its new customers and their share of all
  new ones. While the matrix does not answer — a 404 before its endpoint is
  served, a failure — the page lists all goods, as before it existed.
  The rule and the answer: "The assortment matrices", below.
- **Goods no longer bought** (the owner's «Кнопкой на странице», 2026-12-07;
  the marks are "The goods no longer bought", below).
  - `get_restock` reads the standing marks (`purchase_stops.STANDING_SQL`)
    in the list's own `_inventory_batch`, on one connection. Marks that
    cannot be read refuse the list with the tab's 503: without them a stopped
    good would read as one to order.
  - Each item carries `stop`, built by `restock.stop_reader`: the mark's id
    (a product's own mark before its brand's), the brand when the mark is the
    whole brand's, and the mark's Kyiv day. A stopped good keeps its status,
    a fact of the shelf, and its `orderQty` is null.
  - The page keeps stopped goods out of the tiles, «Дозаказать», the chips'
    counts and the CSV. They wait in a fold «Сняты с закупки» at the bottom,
    whatever the scope, their cover in grey.
  - A row's details offer «Больше не закупаем» — «Только этот товар» or
    «Весь бренд X» — to `inventory` edit, and «Вернуть» on a stopped one.
    After either write the list and the matrix are asked again
    (`useStopPurchase`, `useRestorePurchase`).
- **Not watched**: nothing pages on it. A wrong pace is a wrong number on the
  page.

### The assortment matrices (/inventory, «Дозаказ»)

The owner's request of 2026-12-07: watch stock and purchasing by what a good
does for the shop — the goods it earns on and the goods that bring it
customers are different lists. `GET /api/assortment/matrix`
(`core/assortment_matrix.py`, tab `inventory`) says who is in which, and
«Дозаказ» joins the answer to its rows by product id.

- **The window** is the last six full Kyiv months, and retail is the sales
  types `retail` and `offline`: wholesale arrives in large one-off orders and
  would decide the shop's core.
- **The profit core** (`profit_core`): the goods that together make 80% of
  retail gross profit, from the top (the one that takes the share past 80% is
  out); that sold at retail in every month they were in the catalogue but
  two, and in three at least; in the catalogue three months or more, by
  `first_seen_at`; and not sunscreen, which is seasonal and planned apart.
  Profit is a line's amount less its quantity at today's average purchase
  price of the product's offers, an offer at 0 left out. A good left out by
  the other conditions still counts in the total: the share is of all the
  shop earned on goods.
- **The traffic matrix** (`traffic`): a new customer is one whose first
  non-return retail or offline order falls in the window, a first order of
  gifts only included. The goods of those first orders are ranked by how many
  new customers each was in; a good is in when the ones ranked above it
  reached under half of the new customers, and it brought new customers in
  four of the six months, so a promotion's month is not traffic. A customer
  whose first order held two goods is reached once. Sunscreen stays in this
  one: it is traffic in season.
- **In neither**: testers, gift certificates, ₴1 gifts, items marked not for
  sale (`core.stock_margin.kind_of`, «не для продажу», «пробник»), a product
  the catalogue no longer holds, and a good marked as no longer bought ("The
  goods no longer bought", below). A marked good's profit is out of the
  core's total too, and the new customers who came with it still count. **Names are judged in Python**: the
  production database's ctype is C, where `~*`, `ILIKE` and `lower()` leave
  Cyrillic as it is, and a pattern for «сонцезах» missed «Сонцезахисний» in a
  hand-made list of the core. A test holds both queries free of name patterns.
- **Computed on request, not stored**: two queries over months that are
  over, nothing cached. With no table there are no manual pins, no history
  and no exit rule (a member leaving only after two failing months in stock);
  that is the second stage, a revision of its own, on the owner's yes. Until
  then a good out of stock long enough to lose its profit leaves the core by
  the rule.
- **The answer** is the contract the page's `AssortmentMatrixResponse`
  reads: `asOf`, `monthsOf` (6), `window` (`to` inclusive), `sizes`, and a
  member per product with the figures its roles give, null for the rest,
  never a missing key. The core gives `retailGpMonth` and `coreMonths` of
  `coreMonthsOf`, the months it was in the catalogue, which the rule judges
  it by; the traffic matrix gives `newCustomers`, `newShare` (of all the
  window's new customers, 0..1) and `newMonths` of `monthsOf`.
- **`retailGpMonth` is the admin role's only**, by the rule `gpMonth` on
  `/api/stocks/restock` follows (`inventory._is_admin`): null for anybody
  else.
- Held by `tests/unit/test_assortment_matrix.py` (the rule and the route, on
  invented rows) and `tests/integration/test_assortment_matrix_read.py` (the
  two queries, on a live Postgres).

### The goods no longer bought (/inventory, «Дозаказ»)

On 2026-12-07 the owner, going through «Дозаказ», said which goods will not be
bought again. Nothing could hold that: KeyCRM's `is_archived` is not landed,
and archiving there is a decision for the whole CRM. He chose a mark on the
page («Кнопкой на странице»): `app.purchase_stops` (revision 0045), written
by `core/purchase_stops.py` alone.

- **A mark is a product or a whole brand.** A brand mark covers every
  product whose brand is the same casefolded and stripped (`brand_key`,
  judged in Python for the C ctype's sake). A product's own mark comes before
  its brand's (`Stops.of`). At most one standing mark per product and per
  brand, held by two partial unique indexes; marking again answers the mark
  that stands.
- **Bringing a good back sets `restored_at`.** A row is never deleted, so the
  table is the history of the decisions. Bound: a row per human decision,
  dozens a year.
- **A standing mark** takes the good out of both assortment matrices and, on
  the page's side, out of «Дозаказ»'s order and tiles into a fold «Сняты с
  закупки», from which it can be brought back.
- **Who** marked a good is stored, never served: `stoppedByMe` only, as
  /marketing's promotions answer. A product's mark carries the product's
  name from `bronze.products`, so the page names a good long gone from its
  list; a brand's mark has none. `view` on `inventory` lists the marks;
  `edit` (editor and admin) makes and restores them.
- **Its first rows are the owner's decisions** of that day, inserted by the
  revision into an empty table only: the LALARECIPE Hemp Seed line (four
  products and five testers), the Bakuchinol Eye Cream 20 + 20 ml, and the
  brand Orgahue. The EMS Lift Pro eye cream is another product and stays.
- **The downgrade keeps the table** (decision D2's reason: decisions nothing
  can give back); `alembic downgrade 0044_k2_catalogue_live` moves the stamp.
- Held by `tests/unit/test_purchase_stops.py` (the revision, the body, the
  routes and the one writer) and `tests/integration/test_purchase_stops_pg.py`
  (the indexes, two presses at once, the history, the first rows).

### The warehouse and the store apart (/inventory, «Дозаказ»)

The offline store opened with a warehouse of its own in KeyCRM (id 2,
`OFFLINE_WAREHOUSE_ID`), and `offers/stocks` answers the **sum** over the
warehouses unless asked for `filter[details]=true`. So a good that stood only
in the store read as in stock for the website, which ships from the main
warehouse (the owner, 2026-12-23).

- **One request, two writes.** The hourly stock step asks with the breakdown,
  hands `upsert_stocks` the answer without the `warehouse` key, exactly what it
  got before (the Rust worker included), then writes the breakdown
  (`core/warehouse_stocks.py`, revision 0050). The total, `app.stock_movements`
  and their history did not change and stay the sum.
- **A failed breakdown never holds the step.** It is stamped on
  `bronze.offer_warehouse_stocks` in `meta.mirror_state`; `/api/health`
  publishes the table once it has a stamp, and the canary pages it on a failure
  or past 3 h. An answer that names no warehouse is a failure, not an empty shop.
- **«Нет для сайта, есть в магазине»**: nothing available in the warehouse,
  something in the store, and `retail` sales in the last 30 complete days.
- **«Перевезти в магазин»**: the store has under 7 days at its own 30-day pace
  (`offline` sales) and the warehouse has some; up to 14 days, never more than
  the warehouse holds (the owner's fourteen).
- Testers, certificates and ₴1 gifts are in the totals and in neither list. A
  good marked «больше не закупаем» stays in both: moving is not buying.
- **What to order from a supplier is still decided on the sum**, as is
  everything on «Обзор».
- The history begins on the day 0050 was deployed; nothing before it can be
  told apart.

### The goods, without the gift certificates (/inventory, «Обзор»)

KeyCRM keeps gift certificates as goods in stock at their face value, and a
certificate is money paid ahead (`core/stock_margin.py`). Since 2026-12-25
everything «Обзор» computes is over the goods alone (`GOODS`,
`core/repositories/inventory.py`): turnover, ABC, health, ageing, GMROI, the
liquidation, the brands and the products' table. «Уровни запасов» keeps
KeyCRM's total and names the certificates' part of it (`certificatesValue`).

- **ABC is ranked again over the goods** (`ABC_OF_GOODS`), by the view's own
  rule. The electronic certificate is one product with an offer per nominal,
  and the view joins a product's sales to each of its offers, so its sales
  counted once per offer.
- **The views did not change**, which spares a revision. `v_inventory_summary`,
  `v_aging_buckets` and `v_abc_summary` are read by nobody now; the thresholds
  of `v_category_velocity` and the estimated cost in `v_sku_dead_stock_v2`
  still see the certificates.
- **«Замороженный капитал» is what was paid**: the stock above the optimal days
  and its storage for a year (`CARRYING_RATE`), at the purchase price, for the
  admin alone. Anybody else sees the excess at sale price, labelled so.
- **«Средний запас» is the mean of every day recorded**, not of the first and
  the last.
- **GMROI under 100 %** says the goods earn less in a year than their stock
  cost. That is not a loss, and the page no longer calls it one.
- Left as they are: GMROI takes the margin of the list price; the days of
  supply (DSI) are at sale price, so a discount reads as slower sales; their
  pace is the shop's whole revenue, certificate sales included, because a
  certificate redeemed comes off a later order of goods as a discount; goods
  without a category use the default 180 days.

### What the stock cost: the admin's only (/inventory, «Обзор»)

The owner's decision of 2026-12-08 («Да, скрой»). «Дозаказ» already showed
its profit to the admin role alone, while «Обзор», on the same tab, gave every
account the tab is open to the purchase price, the margin and the profit of
each product. By default that is every approved account
(`ACCESS_PRESETS["standard"]`). Now every figure computed from
`purchased_price` is the admin role's only, by the rule `gpMonth` follows:
the admin role or an admin by id; a ticked `margin` tab hands nothing over.

- **The server decides** (`core/stock_cost.py`). Four readers take a required
  `shows_cost`, and the routes pass `_is_admin`:
  - `/api/stocks/skus` and the items of `/api/stocks/analysis`: the purchase
    price, the unit cost, the cost quality, the stock and the excess at cost,
    the annual gross profit, GMROI and the two NPVs;
  - `/api/stocks/analysis`: also each matrix cell's `costBasis`, the
    concentration, the cost quality and the GMROI distribution whole, and the
    liquidation's `costBasis` and `carryingCostSavedPerYear`;
  - `/api/stocks/brand-rotation`: `costBasis`, `annualGrossProfit` and `gmroi`;
  - `/api/stocks/turnover`: `currentStock.valueCost`, and the excess at cost
    with its storage, `excess.excessCost` and `excess.carryingCostAnnual`.

  For anybody else they are null, never a missing key.
- **An order that follows cost is not kept either.** For anybody else the
  products are ranked by `excessSaleValue` (the stock above 60 days of supply
  at its price, a field every answer now carries), then by offer id. The
  analysis keeps its 100 items after that ranking. The brands are ranked by
  their stock at sale price, and their days to rotate are that stock over the
  90-day pace: the admin's figure with the cost cancelled out.
- **What stays for everybody**: stock, sales, the stock and its excess at sale
  price, and the decision (hold, promote, liquidate), with the liquidation
  queue's size and money at sale price. A decision is computed from cost too.
  It is a recommendation, which the owner kept.
- **The two rates a decision is computed with are the admin's to choose**
  (`carrying_rate`, `liquidation_discount`; since 2026-12-25). Anybody else is
  answered at the standing 25 % and 50 %, whatever the request says: a decision
  turns where the price less the discount meets the cost, so free rates gave
  the cost away to whoever asked again and again.
- **The page draws what the answer carries, never the role**
  (`utils/stockCost.ts`), so a label cannot sit over figures of the other kind.
  Without the cost:
  - no capital-at-risk panel;
  - no cost or GMROI column;
  - the frozen capital at sale price, and no storage;
  - no margin or NPV in a row's details;
  - no suggested discount or carrying saved, since the largest discount that
    keeps a margin gives the margin away;
  - the matrix and the dead-stock list measured at sale price;
  - the CSV without those columns.
- Held by `tests/unit/test_stock_cost.py` (the rule, and the four routes for
  every role), `tests/integration/test_stock_cost_hidden_pg.py` and
  `components/__tests__/StockOverviewCost.test.tsx` (the page on both answers).
  The integration test asks each reader on a live Postgres, then changes every
  purchase price by a different factor. Nothing anybody else is shown may
  move, the decisions aside. A field added later is held the same way.

### Revenue Prediction (LightGBM)
- Trains on ~780 days of historical daily revenue data from `gold_daily_revenue`
- **25 features, revenue only**:
  - Calendar (4): day_of_week, month, day_of_month, week_of_year
  - Cyclical (4): month_sin/cos, dow_sin/cos
  - Lags (5): 1d, 7d, 14d, 28d, 365d
  - Rolling (4): mean_7d, mean_14d, mean_28d, std_7d
  - Trend + Momentum (4): yoy_ratio, trend_index, momentum_7d_28d, revenue_growth_7d
  - Events (1): days_to_nearest_event (holidays, promos, Black Friday)
  - Payday (1): days_to_payday (distance to nearest 1st/15th, capped at 7)
  - DOW-specific (2): rolling_mean_4w_same_dow, rolling_std_4w_same_dow
- **The training procedure since 2026-11-18** (owner's choice after a team analysis of month-total accuracy; the analysis' report is the artifact "Разбор прогноза выручки"): Huber loss with δ ₴60K (`HUBER_DELTA`), 300 trees on every row (`NUM_BOOST_ROUND`), no early stopping, no winsorising, no weekday correction. The validation metrics stored beside the forecast and judged by the WAPE gate come from a twin fitted without the last 60 days (`VALIDATION_DAYS`) and scored one day ahead
- Hyperparameters are pinned in `PRODUCTION_LGB_PARAMS` (num_leaves=31, learning_rate=0.01, min_child_samples=5, reg_alpha=0.1, subsample=0.8 — the values the check measured). `data/lgbm_best_params.json` is not read any more, and `POST /api/revenue/forecast/tune` reports a grid's best set without applying it: it scores one-step-ahead daily WAPE, the badge is a month total
- **What the procedure replaced, and why**: early stopping on the last 60 days with no refit (the model never saw those days, its level was pulled toward the two-year mean, and in Aug–Sep 2026 and on 2026-11-12 it stopped at one tree — a constant forecast); a weekday "correction" fitted on the same rows (a +5–8% level patch); winsorising at P95 and multiplying back (it erased Black Friday); six order and customer features (NaN → 0 for future days inside the recursion). `data/dow_corrections.json` and `data/clip_ratio.json` may remain on disk and are not read
- **Performance**, mean absolute error of the month total over 2026 held out, on the Mon/Thu/1st/15th origins: 6.7%, against 8.4% for the replaced procedure and 7.0% for an 8-week weekday mean (2025: 8.0 / 8.5 / 8.6). Against the weekday mean the difference is within noise; from the 1st of the month the error is 10–15% for every method tried. Prophet, five variants on the same harness, scored 7.8% at best over every 2026 origin, against 6.6% for the weekday mean, and its 80% interval held the actual 42–56% of the time
- Retrains twice weekly, Mon and Thu 03:30 Kyiv (`REVENUE_TRAIN_SCHEDULE` in `core/scheduler.py`), and at a start with no usable model on disk
- Predictions stored in Postgres `app.revenue_predictions`, written by chain 7b-3 (DuckDB's `revenue_predictions` until it latched). The rows each training replaces are kept in `app.revenue_prediction_vintages` (revision 0036), inside the training's transaction under a savepoint that never fails it; the forecast a past day was shown last is never replaced and stays in `app.revenue_predictions`, so the history of forecasts shown is both (see "The analysts' captures")
- Frontend shows forecast bars (lighter opacity) on Revenue Trend chart for the month, the week and a custom range with future days
- **Every forecast a page shows is read from `revenue_predictions`; no request runs the model** (owner's decision, 2026-11-04 — the Rust council's decision 6). It is as of the last training (Mon/Thu), retail only — b2b and the other sales types show none — and `last_trained` (the Kyiv day of the rows' `created_at`) and `model_metrics` come from the same rows, so any process, the Rust read API included, can answer it. Until then the week and a custom range ran the model on the request over 780 days of Gold, and `last_trained` came from web's memory — null after every restart, until the next training
- "Predicted: ₴X" badge in chart header — what the bars add up to (`rust/crates/ks-api/src/trend.rs`): the period's actual so far, plus on each forecast day what its forecast adds above that day's actual. Until 2026-11-05 the month added today's revenue so far to today's whole forecast (₴116 546 twice on 2026-11-04) and the week held only the days from today on
- **The month's badge says its 80% range, and Black Friday on a line of its own** (owner's choice, 2026-11-18, after the team's analysis — the artifact "Разбор прогноза выручки"): «Прогноз: ₴3.2M · найімовірніше ₴2.9–3.6M» and, under it, «Якщо Чорна п'ятниця як торік: +₴1.3M (≈ ₴4.5M)». `core/forecast_range.py` is the uncertainty engineer's method ported as validated, and reproduces the study's `sim_at(T, lvl_scale=1.0)` and `allowance_bf` to the bit at every origin of 2025-03..2026-10 and at 2026-11-18, but for the line on the three mornings inside 2024's event (below) (on production's series, outside the repo; `tests/unit/test_forecast_range.py` holds it to a transcription of the study's code on a synthetic one):
  - **Range**: the days left are simulated from the 365 days before today — each day's one-step ratio (revenue over its weekday's mean of the 8 most recent open days) drawn in weekly blocks aligned on today's weekday, centred — times one lognormal level shift whose σ is matched to every n-day window of the 730 days before today (n = days left, scale 1.0); 4 000 draws, seed 0. lo/hi = K + F × [q10, q90]: K the month's actual through yesterday, F the stored LightGBM forecast from today to the month's end — null unless every one of those days is stored. On 2026 held out, with the LightGBM as it trains since 2026-11-18, it held the actual on 88% of mornings (±12.5%, interval score 0.273 against 0.320 for the model's own empirical band; 2025: 87%, 0.404 against 0.436). It does not hold Black Friday: November–December 2025 51%
  - **Black Friday**: events are runs of days at ≥ 1.8× their weekday norm (the median of the same weekday over the 8 weeks before, open days only, ≥ 4 of them; one ordinary day between joins a run), sized in normal days of their month; last year's events of this month with a peak ≥ 4× land a year on by `forecast_range.year_shift` and add their size × today's normal day (the median-of-8-weeks weekday table, averaged over the days left). November's events move by Black Friday's own move, this year's last Friday of November less last year's (`core/black_friday.py`, shared with the model's calendar features): 364 days, and 371 in 2024 and next in 2029, 2035 and 2040, where a fixed 364 landed the run a week before Black Friday and the line was gone through the week of it (review of 2026-11-20). Any other month's events move 364 days, to the same weekday. Only the days that land from today to the month's end count, because the days before are in the month's actual already and a run into the next month is not this one's: the study counted the whole event while any of it was ahead, and on the morning of 2025-11-28 would have added ₴1.0M where two of 2024's four days had passed (₴0.44M). In the 900 days production reads (since June 2024, read on 2026-11-18) only Black Friday reached 4×; early 2024 reached 9.5×, but those runs are artefacts — Sundays reopened in February 2024 against the tiny norms of the weeks the shop was closed on them — and lie outside the read. The threshold was set on one November, so the line never moves the point or the range. `kind` is `black_friday` in November and `big_promotion` («велика акція») in any other month
  - **Where it runs**: `PredictionService.get_forecast` (`/api/revenue/forecast`, never the trend, which the Rust service answers) reads 900 days of Gold through yesterday with `pg_forecast_read.fetch_frame` (a date with no row is a closed day, 0), computes on the ML thread pool the range, the line and the typical promotion from that one read and one set of weekday tables and norms (`forecast_range.outlook`), and keeps them per (Kyiv day, sales type, the forecast's `created_at`) for at most an hour (`OUTLOOK_TTL_S`). `planned_promotions` is read on every request, one small query, so a save shows on the next one and costs the range nothing; until 2026-11-20 the key held the promotions' latest `recorded_at` too, and every save, or a list read that failed, re-read Gold and simulated again on the one ML thread. Retail only. Any failure of the range — the read, a computation stuck behind a training past `OUTLOOK_TIMEOUT_S` — is logged and answered with nulls, not kept, and the forecast is answered all the same; the planned list is still shown then, each `extra` null. A failure of the list's read nulls `planned_promotions` alone
  - **Planned promotions** (revision 0039): `planned_promotions` lists the calendar's promotions planned now whose days overlap today..the month's end. Each carries `extra`: for `kind = other`, `forecast_range.typical_promotion` — the runs above of 2 days and more that started in the 730 days before today, Black Friday's left out (a November run that peaked at ≥ 4×), each sized by its net effect over the run and 3 days either side in normal days of its month; their median × today's normal day, nothing from fewer than 5 runs; for `black_friday`, null — its line covers it; and null for all when the range could not be made, the stored forecast not covering the month (no history is read then) or a failure, the list itself shown all the same. It is inflated by construction: a run is found only because it raised revenue, so a promotion that moved nothing never enters it, and the page says so in its tooltip. The point and the range never move with it. On production's series to 2026-11-17 the 13 multi-day runs since March 2024 have a median of 4.40 normal days (≈ ₴0.46M at ₴105 148 a day); the 730 days before 2026-11-18 hold 10 of them, median 4.58. A promotion already under way counts whole, as the method has no days-ahead rule
  - **On the page** (`useMonthForecastOutlook`, one query with the date picker's `useMaxForecastDate`): the month only. The range is the morning's and the point counts today's sales as they come, so once a big day carries the point past an end the range is not shown beside it. The line's total is the server's, the morning's month (K + F + `extra`), not the point plus `extra`: on a day of the event the point counts its sales as they come while `extra` holds last year's same day, and the sum would count them twice. Once the point reaches that total the line is not shown either. The range's hint says it holds «без великої акції»: November–December 2025 it held 51%. `orders_synced` invalidates the badge's query (`['revenueForecast']`) as it does the trend's (`hooks/useWebSocket.ts`, 2026-11-20), so across midnight or a month's end the range, the line and the planned promotions move with the trend's live point instead of standing beside it from the day before
- **The comparison under the chart is the whole period's** (owner's decision, 2026-11-12). The month and the week end today (`parse_period`) and are drawn to their last day. Their comparison is the window before the whole period, day by day: `previous_period` sets November beside 2–31 October, and a week beside the week before, Monday beside Monday. The dashed line therefore runs under the forecast days too. The growth badge adds up the days through today on both sides, so 1–12 November is set beside 2–13 October. A range reaching into the future counts only its days behind it, where it used to set its days so far beside the whole window. `fit_trend` in `rust/crates/ks-api/src/trend.rs` lays the window under the days drawn, by date. Until then the month compared its days so far with as many days before them, and set each forecast day beside the day as many days back as there were forecast days, read from Silver: under 19–30 November the line drew 1–12 November. `year_ago`, the chart's default, already went day by day
- Graceful degradation: chart works normally if model unavailable
- Model saved to `data/revenue_model.joblib`, auto-rejected on load if feature count mismatches; the 31-feature model of the replaced procedure is rejected that way, and web's startup then trains the current one in the background (`web/main.py`)
- **Known limitations**: a shift of the month's level (July 2026, ₴4.33M → ₴3.25M, was an acquisition drop) is not visible on the 1st in any data the shop records; promotions are not known in advance, and Black Friday has one past instance to learn from

### Revenue goals: the month's goal is frozen on the 1st

The dashboard's monthly goal (`MilestoneProgress`, `GET /api/goals/smart`) is
the smart goal, `GoalsMixin.generate_smart_goals`: a blend of last year's
month times growth, the last three complete months times seasonality, and the
ML term — the month's actual revenue so far plus the stored forecast of the
rest. It was computed on every request, and the ML term (30–40 % of the
blend) drifts toward the actual as the month goes: the goal moved within a
month by a median 4–6 %, ₴0.5M in July 2026. A past month's goal moved after
the fact as well, because "the last three complete months" are counted from
today and the ML term is 0 for a month that has ended. **The owner's decision
of 2026-11-18: the month's automatic goal is frozen on the 1st** (revision
0037).

- **What is kept**: `app.frozen_month_goals`, a row per (year, month,
  sales_type) — `generate_smart_goals`' answer whole, as JSONB, and
  `frozen_at`. Every sales type the routes accept (`core.goal_freeze.SALES_TYPES`:
  `KNOWN_SALES_TYPES` and `all`, six today), so ~72 rows a year of ~1.5 KB.
  Append-only, and the bound is that arithmetic: no code deletes a row.
- **One writer**, `core/goal_freeze.py`, reached from the job
  `month_goal_freeze` alone (at half past the hours of `goal_freeze.RUN_HOURS`,
  00:30 Kyiv the first, clear of the windows the schedule keeps, and 4 min
  after a start; a frozen month costs a run one SELECT).
  `ON CONFLICT DO NOTHING`: the first freeze of a month wins, so a second run,
  a manual trigger or two at once cannot move a frozen goal. Every sales
  type's answer is computed before any row is written, and the month's rows
  are written in one transaction; a refused read defers the whole month (DN-20c:
  `skipped`, `read_unavailable` in `/api/jobs`), and the next run asks again.
  Never before 00:30 on the 1st: the month that has just ended is one of "the
  last three complete months", and its last orders reach Silver minutes after
  midnight. Nor before `meta.derivation_runs` holds a validated derivation
  that started at 00:05 on the 1st (Kyiv) or later (`goal_freeze.DERIVED_AFTER`,
  review of 2026-11-20): until then every sales type the month lacks is
  `waiting`, with the reason, and nothing is computed.
- **The reader** is `GoalsMixin.smart_goals_of_month`, one door for
  `/api/goals/smart` and `/api/goals/forecast`, so a month cannot have two
  goals: the frozen answer for a frozen month, `generate_smart_goals` computed
  now for any other — a month before the deploy, a future month, one whose
  freeze has not run. `monthly.frozenAt` says which (ISO in Kyiv, null when
  live); daily and weekly come from the same answer. A goal typed on /goals
  (`app.revenue_goals.is_custom`) overrides either, as before. **A GET never
  freezes** (OD-14 (i)): a month nobody froze is read live and stays
  unfrozen. The GET sweep (`tests/unit/test_goals_read_paths_do_not_write.py`)
  replaces the writer with a recorder that raises, and
  `tests/unit/test_goal_freeze.py` walks the repository for the one writer.
- **A goal resting on part of a forecast waits.** The ML signal sums whatever
  rows of the stored forecast there are, and each training stores 60 days
  ahead, so on a 1st with no training for 30 days and more the signal, and
  the goal, come out too low — 4.0M where it was 4.2M with 24 days of 31 on
  the review's fixture. Live, the next training corrected it; frozen, it
  would stand all month. An answer whose signal rests on fewer days than are
  left (`GoalsMixin.forecast_days_stored`, the signal's own table, filter and
  window) is not kept: that sales type is read live, the job's result names
  it under `waiting`, and the first run after a training that reaches the
  month's end freezes it. A forecast with no row at all is absent, not short
  — the blend gives its weight to the other signals — and is kept.
- **A sales type with no history of its own has no goal** (owner's decision,
  2026-11-19). The three signals are the sales type's own: the month a year
  earlier, the last three complete months with 25 days of sales, the stored
  forecast. With none of them `generate_smart_goals` used to fall back on the
  month's average in the shared seasonality tables, which hold retail's
  history (`GOAL_TABLES_SALES_TYPE`), times growth — whatever sales type was
  asked — and on a ₴3M default under an empty table. Production froze
  November 2026 so: the offline store (open since the 12th, ₴21 140 on three
  days of sales by the 18th) and the exhibition (six days in September 2025)
  at ₴5.7M each, retail's November average ₴4 399 005.46 × 1.2911, beside
  retail's own ₴4.7M. Now such an answer carries `goal` null in every period,
  no weekly breakdown and `calculationMethod` `no_history` (`NO_HISTORY`), is
  frozen so, and the dashboard's goal card says in a line that there is no
  goal (`MilestoneProgress`). Retail keeps its month-average fallback: the
  shared tables are its own history. The store gets a goal from its first
  complete month with 25 days of sales, or in its second year from the month
  a year earlier; the exhibition only in a month that had a fair a year
  before. A goal typed on /goals still fills its period — but
  `app.revenue_goals` is one row per period for every sales type, so a goal
  typed for the store is typed for retail too. The card no longer draws its
  hardcoded ₴200K / ₴1M / ₴4M targets for a period the server answered with
  no goal, or with one rounded to 0 (a day under ₴5 000, a week under
  ₴25 000, a month under ₴50 000); a request that failed still gets them.
- **November 2026 is the deploy day's**, not the 1st's: the start after the
  deploy froze the month in progress; months before it stay live. A month
  whose 1st the process was down for is frozen on the day it runs again, its
  ML term that day's. Its offline and exhibition rows were frozen before the
  no-history rule, at ₴5.7M; they move only by the re-freeze under **Not
  watched**.
- **A row keeps the shape of the code that froze it.** A reader that needs a
  key added to `generate_smart_goals` later must default it for older rows:
  `tests/unit/test_goal_freeze.py` reads a row frozen by revision 0037's code,
  a literal that is never edited. JSON has no integer keys, so the week maps
  come back keyed by integers (`goal_freeze.decode`).
- **Not watched**: a month never frozen — the job failing every day — is read
  live, which is the behaviour before 0037, and nothing files it; the job's
  failures are in `/api/jobs` and the web log. No code deletes a row:
  re-freezing a month after a data incident on its 1st is a person's
  `DELETE` of that month's rows (as `ks_app`) and a trigger of the job
  (`POST /api/jobs/month_goal_freeze/trigger`), which freezes that day's
  answer.
- **Rolling back below 0037** moves the stamp first (`alembic downgrade
  0036_analytics_captures` with the migrate image at the database's
  revision, 0037's or a later one, "Rolling back below a revision"). The
  table and its rows stay; an image at 0036 computes every goal live while
  it runs, and the roll forward serves the frozen months again.

### Календарь акций

**Зачем.** Прогноз не знает акций заранее: всплески от 1,8× обычного дня с
декабря 2023 — около 9 % выручки розницы, Чёрная пятница — 27–33 % своего
ноября, а календарь модели — список дат в коде (`core/prediction_service.py`).
Силу акции заранее не знает никто, поэтому записываем то, что известно *до*
акции: дни (и время старта, если не с утра), тип (Чёрная пятница или другая),
скидку, на что она (весь магазин, бренды, категории) и где объявляем (SMS,
Instagram, Telegram, сайт). Каждая правка — отдельная версия, так что проверка
через 3–4 месяца записей увидит календарь таким, каким он был в любое утро.
Владелец одобрил макет «Календарь акций и рекламы» (версия 2) 19.11.2026; это
фаза 1.

**Версии** (ревизия 0039). `app.promotion_versions` — строка на каждое
сохранённое состояние: `promotion_id` из последовательности
`app.promotion_ids`, `version` 1, 2, … Текущее состояние — старшая версия
(`promotions.current`), «на момент T» — старшая с `recorded_at <= T`
(`promotions.as_of`). Отмена — версия со `status = 'cancelled'` и тем же
содержанием, восстановление — с `'planned'`; сохранение без изменений не
пишет ничего (версия — это изменение, правило `app.order_versions`). Один
писатель, `core/promotions.py`, только INSERT, под
`pg_advisory_xact_lock(PROMOTIONS_LOCK_KEY)`: последняя версия читается под
локом, поэтому два одновременных сохранения получают N+1 и N+2, а не одну
N+1 на двоих; `recorded_at` — часы после лока, не раньше предыдущей версии.
`tests/unit/test_promotions.py` обходит репозиторий за писателем.
`recorded_by` — Telegram-id автора, наружу не отдаётся: история говорит
только `recorded_by_me`. `scope_items` сравниваются как множество
(`same_content`, как и дифф страницы): сохранение, которое их только
переставляет, версии не пишет, и хранимый порядок остаётся.

**Как акции попадают в систему** — три пути:

- раздел `PromotionCalendar` на /marketing (`/marketing#promotions`): список,
  история правок, форма. API `/api/promotions*`, вкладка `marketing`: view —
  читать, edit — сохранять (30 в минуту, как `/api/expenses`). Неверное
  поле — 400 `{"detail": "<поле>: <причина>"}`, неизвестный id — 404,
  правка или отмена отменённой и восстановление запланированной — 409,
  упавшее чтение — 503 с `surface: promotions`. Первый день — не позже
  сегодня + 365 (Киев), где кончается окно списка: акция дальше сохранялась
  и не показывалась нигде, её нельзя было ни править, ни отменить (400
  `starts_on: …`). С 20.11.2026 текст, который не
  кодирует UTF-8 (одиночный суррогат `\ud800`), — 400 с именем поля, а тело
  глубже, чем рекурсирует JSON-декодер, — 400 `body: Must be a JSON object`
  (оба были 500); список длиннее 50 отклоняется до разбора элементов
  (200 000 элементов держали цикл событий web две минуты: каждый
  сравнивался с каждым);
- бот спрашивает раз в неделю (`promo_weekly_ask`, тик ежедневно в 10:05,
  журнал `app.promotion_asks`): «Акції на 23.11 – 06.12.2026?» — две недели
  с понедельника текущей ISO-недели, что в них уже запланировано и какие
  SMS-кампании за последние 7 дней не названы ни одной акцией (`sms_campaign`
  любой версии). [Немає] — тоже ответ, а если вопрос перечислил уже
  запланированные акции, кнопка — [Інших немає] (`pask:nomore:`), и
  подтверждение — «інших акцій немає». Обе пишут `none` в
  `app.promotion_checkins` через порт стора бота (`core.bot_store.PromoAsks`,
  оператор — `core.promo_asks.RECORD_NONE_SQL`; на SQLite `available()` ложь,
  и бот так и отвечает); после [Інших немає] `none` значит «ничего, кроме
  перечисленных на момент `answered_at`», и их список даёт
  `promotions.as_of(answered_at)`. Ответ пишется один раз на
  (`period_from`, `answered_by`) — `INSERT … SELECT … WHERE NOT EXISTS`, без
  UNIQUE и без ревизии: PTB обрабатывает обновления по одному; повторное
  нажатие (вопрос пришёл дважды, двойной тап) отвечает «Вже записано» и
  ничего не пишет. Принимается только от одобренного адресата, и одобрение
  хендлер спрашивает сам, без `@authorized`: тот незнакомому или
  отклонённому переписывал сам вопрос в приглашение запросить доступ, каждую
  неделю. Неодобренному — алерт, вопрос остаётся как был. После ответа
  клавиатура убирается. [Додати] открывает дашборд как Web App (как кнопка
  меню бота) на `/marketing#promotions`; по http — обычной ссылкой. Даты
  числами, как везде в боте (`fmt_window`): в макете стояло «24 листопада –
  7 грудня», но месяц после числа склоняется;
- ссылка «+ акція» у плашки прогноза месяца, для `marketing` edit.

**Запись видна странице, которая её сделала** (20.11.2026, ревью #397).
Список после сохранения перечитывается с сервера, а не из кэша браузера
(см. «Caching»: `/api/` браузер не хранит, GET в полёте не переиспользуется
через запись). Тосты записи, закрытие формы и «занятая» строка — колбэки
самого `useMutation` (`PromotionWriteEffects` в `hooks/useApi.ts`):
колбэки, переданные в `mutate`, TanStack вызывает только для последнего
вызова, и вторая отмена, отправленная до ответа на первую, уносила тост
ошибки и закрытие формы первой. Скидка — текстовое поле, запятая читается
как точка: `type="number"` отдавал на «7,5» пустую строку, и акция молча
сохранялась без скидки. Первый день форма ограничивает, как и API: не
позже сегодня + 365 (Киев).

**Связь с SMS — данные вкладки `sms`** (`core.promotions.sms_link`,
20.11.2026). Какую SMS-кампанию называет акция (`sms_campaign`) и набрана ли
версия из неё (`source = form_from_sms`), видит и меняет только тот, у кого
есть view вкладки `sms` (правило `require_permission`, через `has_permission`).
Остальным каждый ответ `/api/promotions*` отдаёт `sms_campaign: null`, а их
сохранение, которое называет другую кампанию или впервые говорит
`form_from_sms`, — 403 «No view access to sms», и ничего не пишется. Их
`sms_campaign: null` — тот null, который им показали (страница отправляет
акцию целиком): кампания переносится в новую версию, а не стирается. Решается
под локом, по прочитанной там версии. До этого правило держала только
страница — пикер кампаний она показывала лишь с `sms` view.

**Кому бот пишет**: админы плюс те из `KS_PROMO_ASK_RECIPIENTS`, кого бот
сейчас одобряет (`promo_asks.audience`, через порт стора бота). Список —
Telegram-id через запятую, пустой по умолчанию, кривая запись выбрасывается с
предупреждением (форма и причина `core.traffic_report.audience`: список пишет
человек, а не выводит код из прав на вкладку); id из списка без одобрения в
боте (не просил, отклонён, снят за неактивность) пропускается с WARNING — его
ответ бот всё равно отклонил бы; стор не читается — пишут одним админам.
Одобренные, которых нет в списке, не добавляются никогда:
`tests/unit/test_alert_recipients.py` проверяет поток данных — `readers`
связан один раз из `audience(...)`, каждый `chat_ids=` — переменная цикла по
`group_by_language(readers, …)`. Язык — по системному правилу, один рендер на
язык. `KS_ALERTS_DISABLED` глушит и его; прогон, никого не достигший, ничего
не пишет в журнал, и назавтра вопрос уйдёт снова. Запись в журнал после
доставки повторяется (0, 2 и 10 с, `MARK_RETRY_DELAYS`, как
`core/report_ledger.py`); не удалась и третья — ERROR в логе и
`recorded: false` в результате джоба, и назавтра вопрос уйдёт снова.

**На плашке прогноза** — строка на каждую запланированную акцию месяца
(`planned_promotions`, см. «Revenue Prediction»): «если как прошлые заметные
акции: +₴X» — медиана чистого эффекта прошлых всплесков от 2 дней за 730 дней,
по сегодняшнему обычному дню. Она завышена по построению — неудачная акция
всплеском не становится и в медиану не попадает, — и подсказка это говорит.
Точку и диапазон она не двигает. Календарь — вкладка `marketing`, поэтому
`/api/revenue/forecast` отдаёт `planned_promotions` только тому, у кого есть
её view, остальным — null (`web/routes/api/analytics.py`).

**Фаза 2 — реклама**: расход из Meta по дням импортируется с ревизии 0043
(«Ad spend from Meta» ниже), без экрана; план бюджета на месяц не построен.

**Откат ниже 0039** — сдвиг штампа (`alembic downgrade 0038_order_discounts`
образом migrate на 0039, см. «Rolling back below a revision»); таблицы и их
строки остаются.

### Ad spend from Meta (revision 0043)

The owner wants to know what a new customer costs: new retail customers fell
about 40 % since summer 2026, and nothing in this system knew the ad spend
(`app.manual_expenses`, the ROAS card's hand-typed input, held zero rows). The
owner chose «Импорт из Meta» on 2026-12-02. This is the backend: no screen
yet. The chart of the cost per new customer comes after a mockup on real
data.

**What is stored.** Three tables (revision 0043). `app.ad_spend_daily` holds
one row per (platform, ad account, campaign, day): the spend in the account's
own currency, the currency code, impressions, clicks, the campaign's name, and
`fetched_at`. `campaign_id IS NULL` is the account's own total for the day,
asked of Meta at `level=account`. It counts archived and deleted campaigns,
which the `level=campaign` breakdown leaves out (Meta's "Manage your ad
object's status"), so it is never the sum of the campaign rows.
`app.ad_accounts` holds Meta's facts about each account (name, currency,
time zone, status) and the import's progress. `bronze.nbu_rates` holds the
NBU's official rate per (currency, day). Nothing converted is stored: the
reader multiplies each day by its rate, and the original currency and amount
are never rewritten. `platform` is `meta` today, so TikTok or Google can join
the same table later. The spend is in `app` because Meta keeps insights 37
months (error 3018), after which these rows are the only copy; the rates are
in `bronze` because the NBU answers any past date.

**How it runs** (`core/ad_spend.py`, job `meta_ads_sync`, daily 06:10 Kyiv).
Days are the ad account's own, in the time zone Meta dates its spend in, and
today is never pulled. A first run for an account backfills from 2023-12-01,
or from 37 months back if that is later, a calendar month at a time, oldest
first, each month in one transaction with the account's progress. Every later
run pulls again from the day after `synced_through`, or from 7 days back if
that is earlier, because Meta revises recent spend. Inside those 7 days a row
Meta no longer lists is deleted, unless Meta answered the range with no row
at all, which deletes nothing: a glitch would otherwise lose the window's
oldest day for good. Older rows are never touched. A range Meta
finds too much (100/1487534, or a timeout) is halved and asked again, down to
one day, which is the advice of Meta's "Limits and Best Practices" for
synchronous calls; asynchronous report runs are not needed for one account's
month. Then the NBU's rate is asked for each new day of a non-UAH account
(`core/nbu_rates.py`). A day the NBU published nothing for gets the last rate
published within 7 days before it, and the row names that day (`rate_date`).
The answer says so too (`rates.carried_forward`), and the day is asked again
for 30 days.

**The client** (`core/meta_ads.py`) asks `GET /v27.0/act_<id>/insights`
(`KS_META_API_VERSION` overrides the version) with `time_increment=1`,
`limit=500`, following `paging.next`. The token goes only in the
`Authorization: Bearer` header. A `paging.next` link is followed only on
graph.facebook.com, with any `access_token` taken out of it. Every message
Meta sends back is redacted before it becomes an exception, a log line or a
stamp. With `KS_META_APP_SECRET` set, each request carries `appsecret_proof`.
Throttling (4, 17, 32, 341, 613 and 80000 to 80014) backs off exponentially,
5 s doubling to 120 s, at most 5 tries and 600 s of waiting a run. The wait is
Meta's own estimate from `X-Business-Use-Case-Usage` when it sends one, and a
wait over 5 minutes is given up until the next day. Usage past 75 % in any
usage header slows the next request. An invalid or expired token, a missing
`ads_read`, an unknown account, a retired version and a range past 37 months
are each their own exception class, and none is retried.

**What it costs.** For one account, a daily run makes 3 Meta requests: the
account's facts, and the 7-day window at the two levels, one page each below
70 campaigns a day. A USD account adds 1 NBU request per new day. The
backfill makes about 75 Meta requests (37 months × 2, plus a page per 500
rows), plus up to about 1 100 NBU requests for a USD account, within one run.
Meta counts its ads_insights quota per ad account per hour.

**What a failure looks like.** The run never raises. Its verdict is the row
`app.ad_spend_daily` of `meta.mirror_state`: `failures_since_ok` counts the
runs failed in a row, and `last_error` holds the class and a redacted message.
One account failing does not stop the others, and the NBU failing keeps the
spend and fails the run. `/api/health` publishes `meta_ads`: `configured`,
`accounts`, `last_ok_age_s`, `last_attempt_age_s`, `failures_since_ok`,
`last_error_class` (never the text) and `synced_through`. The block is
`{"configured": false}` without a token or an account id, and null when
Postgres cannot be read. The canary pages `meta_ads_sync_failing` (WARN) when
two runs in a row have failed and the last success is more than a day old (or
there has never been one), or when nothing has succeeded for three days. One
day missed by a deploy costs nothing: the next run starts where the last one
stopped.

**The endpoint**, `GET /api/marketing/ad-spend` (tab `marketing`,
`core/ad_spend_read.py`), takes `period` or `start_date`+`end_date` (the
dashboard's `parse_period`, its validators and its range cap),
`granularity=daily|monthly` and `by_campaign`. It answers only the days the
import covers (`spend_from`..`spend_through`, cut to what every configured
account covers), so the current month ends yesterday. A day without a row
inside that span spent nothing. For each point it gives `spend_uah`, and per
account `spend` in its currency and `spend_uah`. `new_customers` counts
people by Silver's `is_new_customer`, the first of the four definitions of a
first purchase above (retail, active sources, returns left out): the
dashboard's own statement grouped by day, and a test holds each month to
`/api/customers/insights`. `cost_per_new_customer` is spend in UAH over those
people, null when there were none or a rate is missing. With `by_campaign`,
each point also lists its campaigns and `unlisted`, the part of the account's
total no listed campaign accounts for. The answer also carries `rates`
(carried-forward and missing days) and `accounts` (time zone, status,
coverage). Spend days are the account's own and order days Kyiv's, which are
the same days when the account's time zone is Kyiv. It answers 503 "not
configured" without a token while nothing is imported, and 503 "not imported
yet" with one. Stored spend is served without a token, with `configured:
false`. A failed read is a 503 naming `ad_spend`.

**The ROAS card is unchanged.** `/api/traffic/roas` still divides by the
hand-typed `app.manual_expenses` (category `marketing`, by platform). To read
this source later, it should take Meta's spend from the account totals
(`campaign_id IS NULL`), converted through `core.ad_spend_read`. It should
ignore the hand-typed facebook and instagram rows for the days the import
covers, or they would count twice. Keep the hand-typed rows for platforms
nothing imports, and say which source each figure came from. That is the
owner's decision, together with the chart's mockup.

**To turn it on** (the owner, in Meta Business Settings; no value of it goes
into the repository):

1. Users → System users → Add: a system user with the *employee* role
   (Meta advises against working through the admin one).
2. Accounts → Ad accounts → the shop's account → Assign people → that system
   user, with **View performance** (the `ANALYZE` task, "run reports").
3. The system user → Generate new token → the business's app → the
   permission `ads_read` → expiry **Never**. (Meta calls 60-day tokens the
   safer practice. This import has no refresh, so a 60-day token would stop
   it on day 61.)
4. On the host, back up `.env` first, as "Copies of `.env`" above says, and
   keep it mode 600. Then add to `/opt/key-api-bot/.env`:
   `KS_META_ACCESS_TOKEN=<token>` and `KS_META_AD_ACCOUNT_IDS=<ad account id>`
   (comma-separated for several; `act_` is optional). Optionally add
   `KS_META_APP_SECRET=<app secret>`, after which Meta can be told to require
   the proof (the app's Advanced settings, "Require app secret").
5. `docker compose up -d web`. A changed `.env` needs the container
   recreated, which `up -d` does. Then either wait for 06:10 or have an admin
   call `POST /api/jobs/meta_ads_sync/trigger`. The backfill runs in that
   first run. Check `/api/health` → `meta_ads`, then
   `/api/marketing/ad-spend?period=last_month&granularity=monthly`.

**Not verified until a real token exists**: whether the account's time zone
is Kyiv, and how far back the account actually has spend. Also unverified
against this account, though each is documented by Meta: how many campaign
pages a month makes, the exact codes Meta answers for a system user missing
from the account, and whether `level=campaign` omits the shop's archived
campaigns (the `unlisted` remainder will show it).

### Telegram Bot
- Sales summary reports by source
- Excel reports
- TOP-10 products
- Date filtering (today, yesterday, week, month, custom)
- Dashboard link

## Important Notes

### UI component architecture (frontend)
Every visual style lives inside its component; nothing cosmetic crosses a
component boundary. Concretely:

- **No `style`/`className` props on components.** Consumers express intent via
  semantic props only (`variant`, `tone`, `surface`, `size`, `hideBelow`, ...).
  Internal `className`/inline styles for data-driven values (a bar width, a
  virtual-list offset) are implementation, not API.
- **Layout between siblings is the parent's job, via `Wrapper`** — the one
  component allowed to carry `gap`/`padding`/`margin`/`flex` props. Page-level
  chrome comes from `PageShell` (feature | dashboard | admin), chart pages
  compose `ChartSection`/`ChartGrid`.
- **Icons pass as components, never as styled elements**: `icon={Users}`, typed
  `IconComponent` (`components/icons.tsx`); the owning component sets size and
  colour. Lucide icons satisfy the contract as-is.
- **All components live flat in `src/components/`** — pages included; no local
  UI components inside page files. Check for an existing component before
  writing a new one.
- **Storybook is the component library** (`npm run storybook`): stories are
  co-located `X.stories.tsx`. A new or reshaped component gets a story in the
  same change.
- **Spacing has two levels, one token each, same on every tab.** The page
  rhythm — between top-level blocks (a chart panel, a summary row, a table) —
  is 16px → 24px on sm+, owned only by `PageShell` (vertical) and `ChartGrid`
  (side-by-side panels). Tile grids — metric cards in a row, inside or outside
  a panel — are 12px → 16px on sm+, owned by `TileGrid`. Pages and chart
  components never write their own `space-y`/`gap` for these; if two tabs
  disagree about a gap, something is bypassing one of the three owners.
  Spacing *inside* a card (padding, header margins) stays the component's own.

### Timezone Handling
KeyCRM API stores timestamps in +04:00 (server timezone), but UI displays in Europe/Kyiv. Every date is taken in Kyiv before it is extracted: Silver carries `order_date` as the Kyiv date (`AT TIME ZONE 'Europe/Kyiv'`, rendered by `core.duckdb_constants._date_in_kyiv` through the dialect), which is what DuckDB's queries did too.

### Retail / B2B / Internal
`sales_type` is materialised into `silver.orders` by one CASE in the Silver
projection (`core.warehouse_sql.silver_select_sql`, derived by
`pg_warehouse_derive`; it was DuckDB's `refresh_warehouse_layers` until step
13), and every dashboard endpoint defaults to `Query("retail")`:

```
source_id = EXHIBITION_SOURCE_ID (5)      → exhibition (the fair, whoever staffed it)
source_id = OFFLINE_STORE_SOURCE_ID (7)   → offline   (the offline store, whoever sells there)
manager_id IS NULL                        → retail    (Shopify, no manager)
manager_id = B2B_MANAGER_ID               → b2b       (the wholesale manager)
manager_id in managers.is_retail = TRUE   → retail
otherwise                                 → internal
```

The exhibition branch is first on purpose: the fair was staffed by a retail
manager, so a manager-based rule would pull a one-off channel into the retail
trend it would distort. It counts as revenue (source 5 is in
`REVENUE_SOURCE_IDS`) and is not gated like `internal`.

**The offline store is a category of its own** (owner's decision,
2026-11-15: «да это розница но офлайн она должна идти отдельной
категорией»). KeyCRM's source 7, «Офлайн Магазин», created 2026-11-02, is the
shop's physical store: retail goods at retail prices over a counter. Its
branch is second, before every manager branch, for the exhibition's reason
turned round: its seller is a manager on no retail list, so the manager rule
filed the store as `internal` (admin-only); putting the seller on the list
would mix counter sales into the online retail trend, the forecast and the
weekly report. Source 7 is in `REVENUE_SOURCE_IDS` and `SYNCED_SOURCE_IDS`,
`offline` in `KNOWN_SALES_TYPES` (so the validators, the derivation's
partition check and the frontend union follow), and every viewer may select
it — `api_gate` gates only `internal`. Silver names it `Офлайн-магазин`.

Every route that filters by `source_id` answers 7 with real numbers:
`VALID_SOURCE_IDS` holds it, `/api/summary` and the trend read Gold's fine
rows for it (`RevenueMixin._GOLD_SOURCE_IDS`, and `GOLD_SOURCES` in the Rust
service), `/reports` lists it
(`_REPORT_SOURCE_NAMES`) and the subcategory drill-down's source list carries
it. Two routes take the parameter and are not that: `/api/sales/by-source`
validates it and ignores it (a breakdown by source), and the SMS audience
routes build retail audiences only (below). The exhibition (5) is still a 400
there and Opencart (3) still zeros on the summary — decision 5, which this did
not move. The header's source filter offers the store beside the sales-type
pill, and the two are independent, as every pair of filters here is: source 7
under any sales type but `offline` or `all` answers zeros. On /traffic a store
order carries no tag, so the readers' fallback (`TrafficMixin._PLATFORM_EXPR` and
`_TRAFFIC_TYPE_EXPR`, the one spelling every query reads since) places an
untagged source-7 order on platform `offline_store`, traffic type `organic`,
and `organic_channel` gives it the channel `offline_store` (under GA4's
groups the page says "off-site", as for Direct: GA4 never sees it) — never
the website's "source not identified". The bot's live
reports name it from `SOURCE_MAPPING`, and the assistant's revenue tools take
`sales_type='offline'`.

**The doughnut by source draws the store a slice**: the dashboard's three
charts by source (`/api/sales/by-source`) read
`core.sql_dialect.DOUGHNUT_SOURCE_IDS` — the three channels, then 7 — through
`channel_measures` on the Gold branch
and by name on the line branch, coloured `#B45309` as `utils/colors` does.
Without it `sales_type=offline` drew nothing beside a non-zero summary, and
under `all` the store's money was in the card and in no slice, so every
channel's share of the slices read high. The answer names its sources and
carries no ids (its shape is pinned by `tests/integration/golden/dashboard.json`),
so the page translates the store by the server's name
(`utils/sources.sourceLabel`, held to `_REPORT_SOURCE_NAMES` by a test). The
exhibition still has no slice, as it never had.

**Retail-only, and kept so**: the Monday sales report, the traffic report
and the forecast are about the online shop; the store is not retail and is
in none of them.

**Not widened, each its own decision**: the marketing report's channels
(`core.sql_dialect._CHANNELS`, which `DOUGHNUT_SOURCE_IDS` extends rather than
changes) and the bot's TOP-10 (`TOP10_SOURCES`) know only Instagram, Telegram
and Shopify, as they never knew the exhibition. So /marketing and its CSV,
which go to suppliers, list Сайт, Telegram and Instagram at 0 under
`sales_type=offline`, beside a general-sales block carrying the store's
revenue, and under `all` the three rows' shares fall short of 100 % with
nothing naming the rest. The SMS wizard builds retail audiences only
(`salesType: 'retail'`; the content filter asks the campaign's sales type of
the same order line), so its source condition «Офлайн-магазин» matches nobody,
as «Виставка» never has: a store buyer is reachable by no audience the page
can build. The store has no automatic goal until it has a history of its
own, and the exhibition has none either (owner's decision 2026-11-19; "A
sales type with no history of its own has no goal", under "Revenue goals").
An offline-store order billed at zero with goods in it reads
in `pg_headline_vs_line_items` (INFO) as "a sales type no decision covers":
`ZERO_TOTAL_KINDS` waits for the owner to say whether the store redeems
certificates as retail does.

**What 7 joining `is_active_source` moves besides revenue**, as the
exhibition's orders always have: the inventory velocity and stock-out views
(revisions 0014 and 0015, `NOT is_return AND is_active_source`, no sales
type) count counter sales as goods leaving, and an SMS campaign's conversion
(`customers.py`'s `window_orders`, no sales type) counts a messaged buyer's
purchase in the store.

Measured on production on 2026-11-15: five store orders since 2026-11-12,
single cosmetics at retail prices, all five cancelled (status 19, the lost
group), so no revenue figure moves yet. After a deploy the derivation's first
tick past the 600 s floor rebuilds Silver and Gold whole (`first_tick`);
`POST /api/warehouse/refresh` skips the floor, ClickHouse follows at the next
`ch_sync`. Until then `pg_silver_row_values` holds the store's rows as a rule
change (INFO). The standing `pg_value_domain_orders_source_id` WARN clears at
the next integrity run (01, 07, 13 or 19 Kyiv).

**Retail is a fixed list of retail managers and b2b is the wholesale manager;
nobody else is mixed into either.** `internal` is everyone else — staff whose
work is neither: their own sales, and shipments to bloggers that carry line
items and no money at all. It is admin-only, enforced in `api_gate`.
`sales_type=all` spans every category and is not gated.

`api_gate` reads `sales_type` from the **query string**. That was sufficient
once `/api/dashboard/batch` was deleted — it was the only route that took
`sales_type` in a request body, and it needed its own check for exactly that
reason. Any new POST accepting `sales_type` in a body reopens the hole and
needs the same treatment.

**A sale to ourselves is revenue nowhere** (owner's decision, 2026-11-14). The
company's second legal entity buys under its own KeyCRM buyer card: goods moved
between our two entities, not a sale. Its orders stay in Silver, under
whatever `sales_type` the CASE above gives them (on production b2b, by the
wholesale manager, and internal), and Silver's `is_active_source` is FALSE for
them:
`o.source_id IN (1, 2, 4, 5) AND (o.buyer_id IS NULL OR o.buyer_id NOT IN
(17358))` (`core.warehouse_sql.silver_select_sql`; the buyer half is
`core.duckdb_constants.not_own_entity`, NULL-safe, so an order with no buyer
stays revenue and the NOT NULL column never meets a NULL). Every Gold measure
in Postgres and ClickHouse, the line level, the inventory views and every
dashboard, report, SMS, traffic and forecast reader read the column, not the
rule — no revision. The readers that read around it leave the entity out
too: the goals' growth history and the /expenses profit (both keep Opencart),
the cohorts' membership (any source, O5) and the assistant's top products
through `not_own_entity`; the subcategory drill-down by reading
`is_active_source` beside its own source list. The bot's live KeyCRM reports
ask for `include=buyer` and skip such an order, sale or return. The expense
summary keeps its costs: costs, not revenue.

Measured on production on 2026-11-14: one card, 35 orders, all in 2026. Out of
revenue: b2b −179 065.00 of 12 786 199 (−1.4 %), internal −579 690.00, all
sales types −758 755.00; retail unchanged. With it move the wholesale
manager's 365-day figure on `/api/managers`, the b2b, internal and "all" brand
tables, smart goals and cohorts; the three zero-total b2b test shipments leave
`pg_headline_vs_line_items`, and the entity's shipments leave the inventory
velocity, sell-through, ABC, restock quantities and days of supply (frozen
views over the column; counting them there would take a revision) while
`last_sale_date`, a stock fact read from bronze, keeps them. So a SKU moved
mostly to the other entity reads recently sold with little velocity and a
long days of supply. The decision named revenue only; whether goods sent to
the other entity should drive restocking is the owner's open question. The
integrity layer files `pg_own_entity_orders`
(INFO: what is kept out, billed and in goods, by sales type) and
`pg_own_entity_unlisted` (WARN: a card whose name reads like the entity's and
whose id is in neither `OWN_ENTITY_BUYER_IDS` nor `NOT_OWN_ENTITY_BUYER_IDS` —
a second card would silently be revenue; list it and deploy). The name is
folded by `translate()` over an explicit table, because production's `LOWER`
and `~*` do not fold Cyrillic, and never leaves Postgres: the finding carries
card ids.

After a deploy nothing is done by hand. Web restarts, and the first
`pg_warehouse_derive` tick past the 600 s floor (measured from the last attempt
journalled in Postgres) rebuilds Silver and Gold whole as `first_tick` —
within about eleven minutes; `POST /api/warehouse/refresh` skips the floor.
Until then `pg_silver_row_values` holds the entity's rows as a rule change
(INFO), not a page. ClickHouse's Silver, its Gold and the cohorts follow at
the next hourly `ch_sync`; the bot's five-minute cache expires on its own. A
rollback to any image before this change — `rollback-step14`, an `:s14-NN`
tag or an earlier 3.0.3xx — derives the old rule again: the entity's orders
are revenue there from its first derivation tick, which rebuilds Silver and
Gold whole.

`managers.is_retail` is seeded from `RETAIL_MANAGER_IDS` for managers the
warehouse has never seen and **never overwritten afterwards** — it used to be
recomputed on every sync, which made a human's classification impossible to
keep. Set it via `POST /api/managers/{id}/retail-status`, which raises the
derivation signal in the same transaction, because `sales_type` only changes
on a rebuild.

**"First purchase" has four definitions, kept on purpose** (owner's decision
O7, 2026-11-11). Silver's (`silver_recompute_ctes`, which Gold's
`new_customers` counts): the earliest non-return order on any source and of any
sales type, and `is_new_customer` only on an active-source order of that day
(so never on the own entity's, since 2026-11-14; and on an offline-store
order since 2026-11-15, as on the exhibition's). The first order was read on
every source before the store was revenue too, so a buyer whose first purchase
was over the counter was never new on a later online order, and still is not.
`app.customer_profile`'s: retail orders on active sources (frozen since O6).
The SMS audience's: retail order lines on active sources, so an order without
lines does not count. The cohorts' (`core/sql_dialect.py`): the earliest
non-return order of the requested sales type on any source, so a retail
cohort takes in a buyer whose first order was internal, b2b or at the
exhibition, whom Silver counts as not new. Measured on production for the 365
days to 2026-11-11:
8 168 buyers made a first retail order, and Silver's rule counts 63 of them as
not new, exactly the gap to Gold's 8 105 — 40 because their first order was on
Opencart (intended: a purchase on a retired channel is still a purchase), 21
because it was an internal shipment (9 of them with no money), one b2b and one
at the exhibition. The SMS audience disagrees with the order-based rule for 2
of 19 413 retail buyers, both for want of line items.

### The audience of an SMS campaign
Until 2026-08-26 the page had exactly one cohort: three value tiers over a
270-day window, from six thresholds hardcoded in the API. Two knobs were on
screen (LTV basis, holdout), the rest were invisible, and creating a campaign
meant downloading a CSV — `freeze_sms_campaign` was only reachable from the
export route.

An audience is now **grouping + filters**, and both travel as flat query
parameters — not a JSON body — because the CSV download is a link the browser
follows and `api_gate` reads `sales_type` from the query string.

**Grouping** (`grouping=rfm|single`) decides the arms, and `single` is the
default. `rfm` is the three value levels, and anyone in none of them is
dropped — which removes most one-order buyers, so it must never be a default.
`single` puts everyone the filters kept into one arm named `ALL`.

**The value level is a filter, not the split.** It is computed for everyone and
`tier=VIP` narrows the audience under either grouping — "send to VIP only,
measured as one group" is the commonest campaign there is. Tying the two
together is what made three tier cards read as three audiences. Splitting also
costs sensitivity that these audiences do not have to spare: the whole retail
base measured as one arm sees a lift from 1.07 pp, and as three arms from 1.83,
2.41 and 2.59 — 2.24 to 3.20 with Holm. The only campaign there has been moved
conversion by about 2 pp.

**Filters** are two families and they read the customer differently:

- *aggregate* — recency window, order count, LTV, average order, first-order
  date, city. Predicates over the customer's own history.
- *content* — brand, category, source, promocode, optionally within
  `bought_within_days`. An `EXISTS` over the customer's order lines, **never a
  join**: filtering the line items would recompute LTV from the matching lines
  alone, and a customer's value is not "what they spent on this brand".

A category filter matches the branch (`category_id` *or* `parent_category_id`);
picking a parent and getting nothing because every product hangs off a child is
the kind of empty result nobody debugs.

The filters live in one `ok_filters` column in the same pass that flags every
other eligibility rule, so the funnel gains a `filtered` stage and an empty
audience can say which rule emptied it. An empty filter set is not a predicate:
it selects exactly what the tier rules alone selected, so campaigns built the
old way stay reproducible.

**Presets** (`sms_audience_presets`) are the wizard's form state under a name,
and are **never executed** — the page reads one, fills its controls, and sends
the values back through the same validated parameters. The built-ins live in
code (`BUILTIN_AUDIENCE_PRESETS`), so "RFM tiers" cannot be edited into
something that no longer means what past campaigns meant.

`POST /api/customers/sms-campaigns` freezes the roster without a CSV. It
refuses the placeholder name `default`, an empty audience, and a truncated one.
The wizard builds the preview and the freeze from the same query string, so
what is recorded is what was on screen.

**An audience is groups, ORed** (owner's decision, 2026-10-17). "Two purchases
in 2026, or anybody who bought in the last three months" could not be said:
filters were ANDed, `orders_min` counts the whole history, and the window was
one number for the whole audience. Now each group is a window plus a filter
set, ANDed inside the group, and a customer is in the audience if they match
any group (`SmsAudienceGroup`, at most `MAX_AUDIENCE_GROUPS` = 5).

- **Group 1 is the flat parameters, exactly as before**; groups 2..N travel in
  one query parameter, `or_groups`, a JSON array keyed by the flat names,
  refused strictly (`extra="forbid"`, strict types, a 400 that names the
  group). A test holds the JSON form to the flat one: same keys, same bounds.
- **One group selects what the audience selected before groups.**
  The query as it was on main at 5b4d1c61 was run once on the fixture of
  `test_sms_audience_groups_two_engines.py`, and its rows are the literal in
  `tests/integration/golden/sms_audience_before_groups.json`; that test holds
  the current query to them for every filter: the same rows, on PostgreSQL —
  and beside the old query on DuckDB too until step 14's S14-08 left Postgres
  the audience's only engine. On
  production on 2026-10-17, group B alone through both: zero rows different.
- **A group's window is its own.** `scored` reads everyone inside the widest
  window and a narrower group carries `recency <= ?` in its own flag, so a
  92-day group never cuts a 365-day one. The frozen `maxRecencyDays` is the
  widest window.
- **Orders in a period** (`period_orders_min` with `period_from` or
  `period_days`) is counted by Kyiv `order_date` in the same `cust` pass as
  `orders`, so returns, retired sources and other sales types never count.
  "Within N days" is spelled as `recency` is (`today - order_date <= N`), so it
  equals an N-day window, edge included. A period reaching past its group's
  window is cut by it, and the page says so.
- **Common to the campaign, applied to the union**: the sales type, the level
  and its cut-offs, phone validity, opt-outs, one SMS per phone, the grouping
  and one control drawn over the union (`core/sms_holdout.py`, unchanged).
- **What each group brings**: the response's `groups[]` — `matched` (its own
  conditions before the common rules, so a group that empties the audience
  says so), `recipients` (the audience's phones it reaches, which is what it
  would send to alone) and `onlyHere`. Counted per phone: `group_mask` is the
  number's, so a number shared by buyers in two groups counts for both. The
  funnel's `filtered` stage is "in any group".
- The frozen `criteria` keep `filters` (group 1, for readers from before
  groups) and add `groups`. A preset stores `groups` and mirrors group 1 at
  the top level, where an older page reads it. A follow-up refuses
  `or_groups` and the period parameters like every other audience parameter.

Measured on production on 2026-10-17 (retail, valid 380 numbers, no opt-outs):
A, two or more orders since 2026-01-01, 2 626 phones; B, last order within 92
days, 3 103; A ∪ B 4 138, of which 1 035 only through A. The store's query and
plain SQL agree on all three. Inside the default 270-day window A would be
2 610.

**The screen holds conditions, not parameters** (2026-10-17, after the owner's
first real campaign through the form typed 92 days into an order count, put a
period's end into its only date field, and lost January to a 270-day window
nobody had set). `utils/smsConditions.ts` is the model: a group is sentences —
«Сделал(а) [2+ заказа] [с 1 янв по 14 окт 2026]» — and `definitionToCriteria`
turns it into the window-and-filters shape above only to ask, so the
transport, `or_groups` and the freeze are unchanged.

- **Lifetime and in-period orders are one condition with a period** («за всё
  время | последние N дней | с … по …»). The server took two parameters for
  that: `period_to` (inclusive end; alone it is "up to a date", never beside
  `period_days`) and `period_orders_max` (≥ 0; alone it has no floor, so `0` is
  "bought, but not in the period"). "Since a date" and "within N days" render
  the SQL they rendered before, byte for byte.
- **The window is derived, never shown**: a group's "last order" upper bound,
  else 3650 days, which is all time — the server cap went 730 → 3650 for
  exactly this. Under 30 days it is the floor plus `recency_max`. "Last order
  in the last 270 days" sends exactly `max_recency_days=270`, which is how the
  built-in presets still reproduce.
- **Relative stays relative, dates stay dates**: presets and the draft
  (`sms.campaignDraft.v2`, reading v1 once) store `groups[].conditions` beside
  the old shape, which an older page still reads. Old presets, v1 drafts and
  past campaigns' frozen `criteria` (store field names) map onto conditions.
- **An unfinished condition is left out of the preview and holds the step** —
  never frozen with a condition the person believes is applied.
- **The preview carries the campaign name** once it is valid, because the
  holdout is drawn per (buyer, name): it previewed under "default" and showed
  375 for a campaign frozen with 429.
- Grouping rfm/single, the level thresholds and the ranking basis are step 2's;
  the value level as a filter stays in step 1, for the whole campaign.

On production on 2026-10-17, the new code's own SQL beside plain SQL: «2+ с
01.01 по 14.10» OR «1+ с 16.07 по 14.10» is 4 101 (2 612 / 3 076) both ways.

**What the step says about itself** (2026-10-18, the redesign's follow-ups):

- **"The last N days" is N + 1 calendar days**, and the line under the number
  says so: every relative time here is `today − date <= N` in Kyiv dates, so
  on 18 Oct the last 91 days are «= с 19 июля по 18 октября 2026,
  включительно». The label follows the query, never the other way round — the
  built-in presets were written against it. `utils/smsDates.lastDays` is the
  one place the page does that arithmetic; `tests/unit/test_sms_last_n_days_edge.py`
  runs the server's own fragment for the same literals the vitest states.
- **Each template chip carries its count**, and **an empty group names the
  condition that emptied it** («Никого: условие «Сделал(а) 92+ заказа за всё
  время» не подходит ни одному клиенту»). Both are previews of other
  audiences, asked by `useSmsAudienceCounts`: one query per distinct question,
  one at a time, cached 30 minutes under their own key (a send does not refetch
  nine chips at once), templates only once their row is on screen, a group's
  only once its count has settled and is zero — at most one preview per
  condition. Named on the page, not counted by the server: a per-condition
  count would split the predicate every campaign is frozen from.
- **Inside the Telegram Mini App** «Далее · N получателей» is Telegram's
  MainButton and the bar draws none; the BackButton closes the sheet or
  dialog on top (`utils/layerStack`), else steps back. Telegram's SDK is
  loaded only inside Telegram, and only drives buttons in a real client of
  Bot API 6.1+; outside it nothing changes.
- **A number the gateway rejected in two campaigns is left out** of every
  audience and of a follow-up (`ok_reachable`, funnel stage `reachable`).
  Measured before it was built: of 38 numbers ever rejected (REJECTD/Rejected),
  15 were messaged again later and all 15 were rejected again; none was ever
  delivered after a rejection. Read from the delivery reports at each preview,
  **never written as an opt-out** — `app.marketing_optouts` stays a list of
  people's own requests, one rejection can be a temporary block, and the rule
  can change without a clean-up. On production on 2026-10-18 it removed 17 of
  18 104 people from "all buyers".

**«Кроме тех, кто…»: exclusions** (owner's request, 2026-11-30: «исключить
купивших за период и другие фильтры»). Groups only OR, so until then the one
exclusion was the follow-up's "bought since the first campaign".

- **The block.** It sits under the groups: up to three rules
  (`MAX_EXCLUSION_RULES`), each one sentence. A number any rule names gets no
  SMS and is in neither arm.
- **Two kinds of rule.**
  - **bought** — «Купил(а) [бренд / категорию / промокод] [в канале] [за
    период]». Content and period are one order line's. It counts every sales
    type on revenue sources, never a return or cancellation: the follow-up's
    rule.
  - **sms** — «Получил(а) SMS за последние N дней | в кампании X». It counts
    a sent campaign's target members whose message the gateway took; a
    control never counts.
- **By number, after the dedupe.** A number is named when any buyer record
  with the same last nine digits matches. The rule is applied in `screened`,
  after the one-SMS-per-phone dedupe (`core/sql_dialect.py`). So every
  remaining number keeps the record that won it and its arm
  (`assign_arm` hashes the buyer). A per-buyer flag before the dedupe would
  promote a sibling with another arm. That is what the shared-number tests in
  `tests/integration/test_sms_exclusions.py` refuse.
- **Why every sales type.** Groups still count only the campaign's sales
  type. Measured on 2026-11-30 on the Black Friday audience (9 305 numbers):
  "bought since 26.11" removed 449 numbers, 405 of them targets. Seven of those
  bought only in the offline store, which a retail-only rule would have
  missed.
- **Transport.** `exclude` is a JSON array, refused strictly like `or_groups`
  (`exclude[i]: …`). It is accepted by the preview, the CSV and the freeze,
  and refused beside `follow_up_of`. Without it the SQL, the response and the
  frozen criteria are byte-identical to before.
- **What comes back.** With rules, the response adds a funnel stage
  `notExcluded` and `exclusions[]` (`matched`, `removed`, `removedTarget`,
  `onlyHere`). The frozen `criteria.exclude` records each rule with
  `resolved` dates, so a campaign says which days it excluded.
- **When it is decided.** Exclusions are evaluated at freeze, not at send.

### Where a sign-in returns (`next`)

A page that sends an anonymous visitor to /login names itself in `?next=`
(`require_auth`; the root needs none), and the sign-in returns there instead
of to `/` (2026-11-19, so that the bot's «Додати» lands on the calendar after
a session expired). The Telegram Mini App's sign-in reads it from the page
(`data-next`, `login-webapp.js`) and keeps the `#fragment`. The Login
Widget's reads the cookie `ks_login_next` (path `/auth/telegram`, ten
minutes, HttpOnly), because the widget signs every query parameter of its
callback, and on that path the `#fragment` is lost.

`safe_next` is the one gate: one leading slash, no host, scheme, backslash or
control character, at most 512 characters, never `/` or the sign-in's own
pages, since an open redirect here would hand a signed-in visitor to any site
a link names. Since 2026-11-20 also nothing but ASCII — the cookie is
latin-1, and `/login?next=/тест` or an anonymous `/привіт` answered 500 — and
never an asset (`auth.ASSET_EXTENSIONS`).

- **An anonymous request for an asset is a 404**, answered before the
  sign-in (`pages._serve_spa_route`). A browser on /login probes
  `/favicon.ico` and the like by itself; redirected, the probe went through
  /login, rewrote the cookie, and the widget's sign-in landed on the icon.
- **A /login without a valid `next` clears the cookie**, every time: the
  cookie's path keeps the browser from sending it to /login, so the page
  cannot tell whether one is set. Without that, an abandoned
  `/login?next=/sms` won a later plain sign-in for ten minutes. A refused
  widget callback goes back to /login with the `next` it read, so one failed
  try does not lose the way back.

`tests/integration/test_unauthenticated_surface.py`
(`TestTheSignInGoesBackToThePage`) holds all of it.

### Two axes: a level and an area

Access is a **pair**, and conflating the two halves is the mistake this section
exists to record. `marketer` was a *role* — and it was an **area wearing a
level's clothes**: a viewer's depth plus `sms` edit. So "a marketer who may
only read campaign results" could not be said at all; the only marketer there
could be was one who may send. The owner put it plainly: viewer and editor are
one category, marketer is another, and a person may be marketer-viewer or
marketer-editor.

* **level** — `viewer`, `editor`, `admin` (`Role`). How deep, nothing else.
  The stored matrix carries this and is now **uniform across features**: every
  level may view what it is asked about, `edit` starts at editor, `delete` at
  admin, and `user_management` — the access system itself, not a tab — stays
  with admin alone.
* **area** — `dashboard_users.allowed_features`. Which tabs, nothing else.

`view` is "the tab is in my set"; `edit` is that **and** a level of editor or
above. So "viewer over the marketing tabs" and "editor over the same tabs" are
one pair each, and `ACCESS_PRESETS["marketer"]` is that area by name.

**`DEFAULT_TABS` is load-bearing and arrived with this.** While the matrix
carried areas, an account with no override saw whatever its role granted, and
a viewer's row simply did not grant `margin`, `expenses` or `sms`. With depth
uniform, "no override" without a default would have handed all sixteen viewers
the margin tab, the expenses block and the SMS roster the moment it shipped.
The default is written down instead: viewer gets `standard`, editor adds
`expenses` (what the editor row granted before), admin is not narrowed at all —
which is what `None` means there.

**Revision 0023 carries the data**, because `seed_default_permissions` fills
pairs the table lacks and never rewrites one it has: the stored rows still
described the old world, where `viewer/sms = false` would make "marketer
viewer" somebody holding the SMS tab and seeing nothing on it. Safe to rewrite
because it was measured first — every stored pair equalled the code defaults,
so nobody had ever customised the matrix. The one `marketer` account became
`editor` with that preset's tabs, keeping every ability it had. Executed
against a production-shaped copy before shipping, not only read.

It does not downgrade: going back would have to invent which editor used to be
the marketer, and guessing that is guessing who may spend money on SMS.

### Which tabs one person may open

Access used to be a **role** and nothing else: four roles, a stored
`role × feature` matrix, and — because only `expenses` and `sms` were ever
gated on the server — an approved account could read every other page's API
whatever the sidebar showed it. "Open only /traffic to this person" could not
be said at all: `traffic`, `products`, `marketing` and `margin` were not
features, and `/margin` was behind the admin role, which meant granting the
profit numbers also granted user management and the warehouse controls.

It is now **role + tab set**, and the sentence that decides everything is:
**the tab set decides what is visible, the role decides what may be done
inside it.**

- `TAB_FEATURES` (`core/permissions.py`) is the grantable list, in the
  sidebar's order: dashboard, products, traffic, inventory, reports,
  marketing, margin, expenses, sms, tgbot. The admin checklist, the bot's keyboard
  and the route table are all built from it, so a new tab is added once.
- `tgbot` (/tg-bot, the customer Telegram bot's activity) was admin-only on
  the day it shipped, 2026-10-25, and the owner opened it to the marketers the
  same day. It sits in the `marketer` and `marketing` presets and in no role's
  `DEFAULT_TABS`: a viewer with no override does not see it. Accounts that
  already held a preset kept their stored list, so the one marketer then
  approved (the `marketer` preset, editor) was given the tab by hand.
- `user_management` is deliberately **not** in it. The admin pages stay on the
  admin role: a checkbox that hands somebody the access system itself would
  make every other rule here advisory. `analytics` and `customers` are absent
  too — they are stored matrix rows that gate nothing.
- `apply_feature_override` is the rule, and it is pure. A ticked tab is
  viewable even where the role would not show it — that is how "traffic only"
  works without inventing a role — while `edit` and `delete` still come from
  the role. **No override ever grants an action**: ticking `sms` for a viewer
  gives roster sizes, never the CSV of names and phone numbers nor the send.

**Three states, and the middle one is the one that gets lost.**
`dashboard_users.allowed_features` (revision 0021, and the DuckDB twin in
migration 0029) is NULL for "as the role" — what all 24 existing rows meant on
the day it shipped, so nobody's access moved — a comma-separated list for
"exactly these", and an **empty string** for "none of them", which is a real
choice an admin can make from the page. Folding the empty set into NULL turns
"see nothing" into "see everything the role shows".

**A column, not a table.** `_resolve_session` reads this row on every request
to every tab, and that read *is* revocation here — the session cookie is a
stateless signed token that cannot be withdrawn. A second table would mean a
second read on that path, or a cache, and a cache is a revocation that takes
effect later than the admin thinks it did.

**The server enforces it, or it is decoration.** Routers that serve exactly one
tab carry the gate at their include (`traffic`, `products`, `inventory`,
`margin`); modules that mix tabs carry it per endpoint (`reports` also serves
/marketing; `analytics` serves the dashboard and the two charts /marketing
shares with it). Three things stay open to any approved session and each is a
decision: `/api/health`, `/api/me`, and the filter lookups `/categories`,
`/brands`, `/promocodes`, which are the header's dropdowns on every page.
`/api/summary` is `require_any_permission(["dashboard", "marketing",
"traffic"])` — the revenue totals are the dashboard's cards *and* what the ROAS
block on /traffic and the ROI calculator on /marketing divide by, so gating it
on `dashboard` would leave a traffic-only account looking at empty tiles.
`tests/integration/test_tab_permissions.py` fails if a tab has no gate at all.

**`/margin` is a permission now, held by the admin role alone.** Nothing
changed about who can open it; what changed is that it can be ticked for one
person without making them an admin.

**Presets live in code** (`ACCESS_PRESETS`), like `BUILTIN_AUDIENCE_PRESETS`
and for the same reason: a stored preset can be edited into something that no
longer means what it meant when somebody was granted it, and the bot would
need a second store to read before it could draw a keyboard. `standard` is the
default an approval grants and equals what a viewer's role opened the day
before this existed — computed from `ROLE_PERMISSIONS` in the test, so
changing the role and forgetting the preset fails rather than quietly widening
every future approval.

**The bot chooses the tabs at the moment of approval.** ✅ Approve now grants
the dashboard row explicitly (`GRANT_ACCESS`, one statement — an insert
followed by an update would leave the person approved with somebody else's
tabs in the second the bot tells them they have access) and redraws the same
message as a checklist: a chip per tab, the presets, and Готово. Every tap is
written through immediately rather than accumulated and saved at the end — an
admin who taps three tabs and walks away has made three decisions. The first
tap on an account with no override starts from `standard`, not from an empty
set, or the first tick would silently revoke everything else.

Callback data is `atab:<id>:<key>` — a colon, because the neighbouring auth
handlers read ids with `split('_')[-1]` and a key containing an underscore
would be read as the id.

**The bot writes it through the store port**, not through a second connection:
`DashboardTabs` in `core/bot_store.py`, implemented against `app.dashboard_users`
in `bot/store_postgres.py`. The statements themselves are in
`core/dashboard_access.py`, one text with the `{users}`/`{self}` holes, run by
the web container through `core/repositories/users.py` and by the bot through
its own pool — a grant written two ways would drift the first time one of them
learned something the other did not.

`available()` is the honest half: it needed `KS_BOT_STORE=postgres` **and**
`KS_USER_STORE=postgres`. Under `KS_USER_STORE=duckdb` the dashboard's list was
in a file the web container holds the single writer for, so no bot process
could reach it — the approval still granted bot access and the message said the
tabs are set from Admin → Users, rather than showing a checklist that would do
nothing. **Since step 14's S14-08 it asks only `KS_BOT_STORE`**, by the adapter
that variable chose: the Postgres one answers True, SQLite's False. The
dashboard's list has no store but Postgres (a constant since S14-00), so the
disagreement this guarded against cannot happen, and the bot's startup ERROR
about it went with it.

One portability trap, found by running the statement rather than reading about
it: DuckDB cannot resolve a bare `CURRENT_TIMESTAMP` on the right of
`ON CONFLICT DO UPDATE SET` — it binds the name as a column. The value comes
out of `excluded` instead, which is what `create_user` and `set_permission`
already do here.

**The bot hands out the same numbers, so it asks the same question.** A
summary report *is* the dashboard's revenue in a Telegram message, and until
2026-09-08 approval alone decided who got one — granting somebody the traffic
tab and nothing else still sent them last week's revenue every Monday and let
`/report` answer in full. `core.permissions.BOT_SURFACES` now maps each thing
the bot produces to the tab it belongs to (summary and TOP-10 → `dashboard`,
Excel → `reports`, search → `dashboard`, the weekly push → `dashboard`), and
`@authorized(surface=...)` refuses the rest. **One table, not an argument per
handler**: spelled at fifteen call sites, "marketing sees marketing" and
"traffic sees traffic" would drift apart the first time somebody added a
report, and a test walks the handlers to catch a surface that is not in it.

Gated at the three *generators* rather than at `/report` — the menu offers
three branches and only the branch that produces data knows which tab it is.

**Permissive where it cannot know, and that is the opposite of the web's
answer on purpose.** `DashboardTabs.permissions()` returns None when the
dashboard's list is unreachable, when the person has no row there, or when
their row carries no override; all three mean nothing has been narrowed, and
the bot behaves as it did before tabs existed. The web fails *closed* on an
unreadable store because a narrowing exists there to be undone; a reporting
bot that answers "no" because a read threw would take the bot away from
everybody to protect a restriction nobody has.

`search` is the one conservative entry: the web's `/api/search*` is admin-only
while the bot has offered search to every approved person since long before
tabs. It is gated on `dashboard`, which keeps that promise for anyone who is
not narrowed; whether the two doors should agree on *admin* is a separate
decision and is deliberately not taken.

**The request itself is visible in the UI, and actionable there.** It was not
at first, and the gap was exactly the shape of the two lists: a person asking
for access lands in the **bot's** list as `pending`, and the dashboard's list
gains a row only when somebody approves — so `/admin/users`, which reads the
second list, had nothing to show until the decision had already been taken on
a phone. `GET /api/admin/access-requests` reads the bot's queue and the two
`POST .../approve|deny` endpoints write exactly the rows the bot's own buttons
write: the conditional `expected_status="pending"` (two admins must not both
win), then `grant_access` — the shared statement — and a message to the person
in their own language over the same HTTP transport the weekly report uses, so
the kill switch and the admin-only signature both still apply. The lists are
still not merged; this gives one decision a second door.

The tabs are picked **before** the grant on that card, not after it, which is
also the order the bot's keyboard uses. A denial writes no dashboard row at
all: a refusal is not a decision about somebody who is not there.

**The redirect could not stay a constant.** `RouteGuard` used to send a denied
visitor to `/`; an account granted /traffic alone is *denied* at `/`, so that
is now a redirect loop. It computes the first page the account can actually
open (`utils/access.firstAllowedPath`) and, when there is none, says so on the
screen instead of navigating.

**Access no longer touches DuckDB at all.** Revision 0016 moved the user list;
the matrix saying what each role may do stayed behind, cached per role and read
out of DuckDB — defensible while ~20 endpoints were gated. With a permission
dependency on ~120 of 140, every cache miss took DuckDB's **process-wide store
lock** on an authorisation path, and that lock is held by a warehouse rebuild
every two minutes (the measured cause of the SMS tab going 124 → 38 req/s).
Revision 0022 puts `role_permissions` in `app`, routed by `_perms_run` through
the same `KS_USER_STORE` switch, so one variable still answers "where does
access live" — splitting them would let an approval and the permissions behind
it disagree about which database is authoritative. **Since step 14's S14-08
neither `_users_run` nor `_perms_run` has a DuckDB tail**: both render into
`app.*` and ask nothing, and `KS_USER_STORE` routes nothing — `_ENV` left
`core/pg_dashboard_users.py`; the `.env` line stays while an image from before
step 14 can be a rollback target, which reads an absent value as `duckdb`.

**Not ClickHouse**, asked and answered: these rows are read on every request,
written by a human, and authoritative. ClickHouse has no transactional update
and holds what can be rebuilt from source; access can be rebuilt from nothing.

**No copy step, because there was nothing to copy.** Measured on the 2026-09-07
snapshot before writing any: all 32 stored pairs equal the code defaults
exactly — nobody had ever edited the matrix — so `seed_default_permissions`
reproduces it. Verify after deploying rather than assuming; a permission
someone turns off in the window between the two stores stays in DuckDB.

**Three things the audit of this change moved**, each because putting a gate on
~120 endpoints instead of ~20 changed what a detail costs:

- **The session is resolved once per request**, cached on `request.state`.
  Two dependencies ask — `api_gate` at the include, then the permission gate on
  the route — and each ask was a signature check plus a read of the user list;
  under `KS_USER_STORE=postgres` that read carries `require_revision()`, so a
  doubled resolution was four pool acquisitions per request against a pool of
  five. Within one request the answer cannot change, so revocation is unmoved:
  it is still the *next* request that finds an account no longer approved.
- **An unreadable user list refuses the request** instead of falling back to a
  viewer with no override. An error and an absence used to share one exit, and
  that exit handed back every tab a viewer's role opens — silently undoing an
  admin's narrowing at the one moment nothing can be verified. The realistic
  trigger is `SchemaVersionError`: `web` deployed ahead of `migrate`, where
  this read raises while the bot's store, which checks the revision only in
  `initialise()`, keeps answering. A genuine absence still falls back, because
  an account with no row has no tab set to contradict.
- **A broadcast that carries money names its tab.** `ConnectionManager.broadcast`
  takes an optional `feature` and connections remember their viewer's tabs from
  the handshake. Most events name none on purpose — the room is how the whole
  UI learns a sync happened, and scoping `orders_synced {count}` would stop a
  traffic-only page refreshing itself for no gain. `goal_progress` is scoped,
  though **nothing emits it today**: it is the one payload that would be
  revenue, so whoever wires the emitter up inherits the answer.

### Who may run an SMS campaign
Sending is the one thing on this dashboard that spends money and reaches
customers on their phones, and the roster behind it is 6 000 names and phone
numbers. It used to be `require_admin` on all nine endpoints, so the only way
to let somebody run a campaign was to hand over user management, expenses,
margin and the internal sales_type with it.

It is a permission now — `sms` in `core/permissions.py` — with the split that
matters:

- **view** — roster sizes, past results, which channels are configured;
- **edit** — the CSV of names and phone numbers, `include_customers=true`, the
  test send, the send itself, marking a campaign sent, opt-outs.

`marketer` is the role that carries it: a viewer everywhere else, `sms` view
and edit. Admins keep it through the same matrix, and hardcoded admins
short-circuit it entirely. `/sms` in the frontend is gated on the permission,
not on the role — the sidebar link, the route guard and the API all read the
same answer.

`seed_default_permissions` fills **missing** (role, feature) rows on every
call, from `ROLE_PERMISSIONS`. It used to return the moment the table held a
row, which meant any feature added after the first deploy was denied to every
DB-backed role. Turning a permission off writes `false` rather than deleting
the row, so re-seeding cannot resurrect a decision.

### What stops an SMS send, and the one deliberate second message

In August 2026 a roster of 5 550 was partly sent twice: the stamp came after
the gateway call and a 10 s client timeout invited a second press. The claim
(`get_sms_campaign_targets`, one conditional UPDATE taken before anything
leaves) closed that. Four more things now stand between a press and the
gateway, and each refusal hands the claim back with nothing sent:

- **The name typed back is checked by the server** — `confirm_campaign` on
  `POST …/{campaign}/send`, compared after strip, a 409 before the claim. The
  dialog's disabled button was the only check and a replay skipped it.
- **Another campaign sent in the last day** (`SMS_RECENT_CAMPAIGN_HOURS`, a
  constant, not an env var) is asked after the claim, so two operators sending
  overlapping rosters at once each see the other's `sent_at` and both are
  refused. Matched on the phone. Another campaign's **control** is never
  messaged — the holdout is drawn per (buyer, campaign name), so a second
  campaign over the same audience reached ~10% of the first one's control and
  destroyed its measurement. Its **targets** only by a declared follow-up of it
  (or of the root they share).
- **The balance** (`TurboSmsClient.balance()`) must cover recipients × parts ×
  tariff × `SMS_BALANCE_MARGIN` (1.02): config says 1.28 ₴ and a top-up under
  10 000 ₴ bills 1.29, and the gateway bills batches it then fails to dispatch
  (−675 ₴ once). Viber is priced as SMS for everyone. An unreadable balance is
  a refusal, not a pass. Every refusal is a 409 whose JSON carries `reason`
  (`recent_campaign`, `balance_short`, `balance_unreadable`) and the figures.
- **A guard that raises** releases the claim before the error goes out.

**The send goes in batches of 1 000, each on record as it lands** (2026-11-26).
The gateway takes up to 5 000 recipients a call, but it answers about 4.5 s per
1 000. On 2026-11-26 the first 5 000 of an 8 403 roster outlived the client's
20 s read timeout. The gateway sent them anyway. The route wrote its whole
answer once, at the end, so nothing was recorded and the other 3 403 never
left. They went out by hand, and the first half's message ids were mapped back
through `/message/status.json`. What replaced that:

- **Batches and timeouts.** `RECIPIENTS_PER_REQUEST` is 1 000. A send request
  waits `send_timeout` (120 s), and every other gateway call waits 20 s.
  The send and its "send the rest" get 300 s in nginx and in the app's own
  request timeout (`web.middleware.SLOW_ENDPOINT_PATTERNS`). Until 2026-11-29
  the app cut both at 30 s, because their paths carry the campaign's name and
  `SLOW_ENDPOINTS` holds exact paths. So a roster above ~6 500 was answered 504
  mid-send while every batch still went out (the Black Friday follow-up of
  8 178 took 42 s).
- **Each batch on record at once.** It is written as soon as it lands
  (`record_sms_send(final=False)`). The final write fills only what is still
  empty, so a delivery report that landed in between keeps its status.
- **A batch with no answer is `OutcomeUnknown`.** That means a read timeout or a
  5xx. Those members count as sent and in the cost, and are never swept to
  `NotSent`. The batches after it are `NotSent`. The send answers 502
  `gateway_outcome_unknown` with `accepted`, `uncertain` and `notSent`, and
  the claim stays.
- **Progress on screen.** The dialog polls `GET …/send-progress` (counts read
  off the roster) and draws a bar. It says a failure in place, not only in a
  toast, and then offers only "Close".

**Sending the rest** (`POST …/send-rest`, 2026-11-26). It sends the campaign's
recorded message to its `NotSent` targets, and never to `OutcomeUnknown`. The
dialog offers it right after a send that broke off. `SmsSendShortfall` offers
it under the campaign in the list after a reload, and opens the dialog with
`mode="rest"`.

- **Guards.** The name typed back is checked. It refuses `send_in_progress`
  while any target is still unanswered, and `nothing_to_resend` when nobody is
  `NotSent` or the campaign left as a file. The send's own checks apply too:
  another campaign in the last day, and the balance for the rest.
- **The take is one statement.** `claim_sms_resend` moves `NotSent` back to
  unanswered, so a second press finds nobody. Its final write
  (`record_sms_send(resend=True)`) puts whoever got no answer back to
  `NotSent`.
- **Cost and time.** Recipients and cost add to the campaign's; `sent_at`, the
  text and the tariff stay the first send's.
- **Channel.** SMS only: the first send's channel is not recorded.
- **The bar (`SmsSendBreakdown`)** keeps received, refused, no answer, not sent
  and still sending apart, and says which batch is going and about how long is
  left (`batchSize` comes with the progress).

**Since step 14's S14-08 `/sms` has one store, Postgres**, and the guards are
proved on it. `_sms_tx`, `_sms_run` and the audience lost their DuckDB
branches (`_DuckTx`, `sms_segments_select(DUCKDB)`), and the half-switch
guard `refuse_while_unported`/`UNPORTED` — empty since every path ran on both
engines — went with them; `sms_store_is_postgres()` stays a constant for its
last readers (the copy and its comparison, S14-12/13; the manifest, S14-18).
The tests that ran on a DuckDB fixture seed the tables the production reads
name (`tests/integration/pg_sms_seed.py`), and every guard above has a test
end to end over a real Postgres store — the typed name, the claim (two sends
at once, one goes), an overlap, a short or unreadable balance, a guard that
raises — that reads the claim back out of `app.sms_campaigns`
(`TestTheGuardsOverAPostgresStore`). The two-engine files compare with
DuckDB's answers recorded on their fixtures (`tests/integration/golden/`),
dates written back from today so a literal holds on any day.

**Every refusal on the campaign routes is named**, not only the three above:
the name typed back, the claim (`not_frozen`, `already_sent`), the gateway's
own answers, the freeze and every follow-up refusal. `detail` stays the English
sentence API callers read; beside it `reason` (one of
`core/sms_refusals.REFUSAL_REASONS`) and its figures, which the page says in
the reader's language from `sms.refusal.<reason>` (`utils/smsRefusal.ts`) — a
reason with no sentence falls back to `detail`, never to a key. Raised as
`SmsRefusal` (answered by a handler in `web/main.py`) or, from the store, as
`SmsCampaignRefused`, still a `ValueError`. `tests/unit/test_sms_refusal_reasons.py`
walks both modules: every reason raised is in the list and every name in the
list is raised; the locale test requires a sentence for each in three
languages.

**A follow-up** (owner's decision 2026-10-17) is the same people a second time
the same day — a "last day" push. As an ordinary campaign it would re-draw a
control and message part of the first one's. So `follow_up_of=X` on the
preview and the freeze makes the roster exactly X's target members whose
message was accepted, less current opt-outs and anyone who has bought since X
went out, `holdout_pct` forced to 0. "Bought" is X's results' own rule for a
purchase (either the member's record or one on the same last nine digits of
the phone, not a return, an active source, at or after the send), so whom the
follow-up leaves out is whom X's results count as converted (owner's decision
2026-11-29; `excludesBoughtSinceRoot` in the frozen criteria, and the funnel's
last stage is `notBought`). "Accepted" is a message id, or `delivery_status =
'Accepted'` without one, which only a repair writes: 782 members of
black-friday-2026-11-26, whose ids were never matched back. X must
be sent and not itself a follow-up (followers point at the root). Any audience
parameter beside it is a 400, not ignored. The link is `"followUpOf"` inside
the stored `criteria` JSON — no column, so no revision — read in Python, not
with a JSON operator, because the two engines spell those differently. Its
results say it has no control and point at X; X's results list its follow-ups,
because X's lift then includes the second message.

### Order statuses
Revenue excludes KeyCRM's lost/cancel group (`status_group_id = 6`), verified
against the API one live order per status. `orders.status_group_id` is stored
and preferred wherever known; `OrderStatus.return_statuses()` is the fallback
for rows synced before the column existed and gives an identical answer on
current data. Enum members carry KeyCRM's labels; the names this codebase used
before 2026-08-09 are preserved in `LEGACY_STATUS_NAMES`.

Status 20 is «Прибув у відділення» (group 4) — a parcel at the branch, and
revenue. It appeared 2026-07-09 and went unnoticed for a month, which is the
whole reason the group is read from the source now.

### Expense API Limitation
- Order expenses available via `include=expenses`
- Global expenses (Facebook, taxes), the payment journal, supplier receipts and
  write-offs are NOT available via KeyCRM API (its whole OpenAPI document,
  `docs.keycrm.app/api.yaml`, read 2026-12-08)
- **The bank statement is**: `GET /payments/external-transactions` serves every
  operation of the bank accounts connected to KeyCRM, both ways, from
  2023-12-01, with the payment's purpose as text and no expense article. The
  hourly `bank_statement_sync` keeps it in `bronze.bank_transactions`
  (revision 0046, `core/bank_statement.py`). `filter[created_between]` (UTC)
  is its one date filter; any other filter is a 400. KeyCRM allows 20
  requests a minute per key, shared with the order sync and the shop's bot,
  so the job waits 6 s between requests and asks at most 60 a run: the
  history lands over about a dozen runs, read a UTC
  month of `created_at` at a time, with no cursor — the counts per month are
  the progress
- **The general expenses, through the robot** (the owner's «делаем робота»,
  2026-12-08). KeyCRM's support confirmed that day that the public API has no
  general expenses (FR-2169), no «Рух товарів» (FR-2955) and no receipts with
  a purchase price (FR-3089), with no dates. The web cabinet reads all of them
  from its own API, `https://koreanstory.api.keycrm.app`, with an employee's
  session, so the robot logs in there as a KeyCRM user whose login the server
  keeps: `core/keycrm_cabinet.py` (`POST /auth/login`, a refresh on a 401, a
  logout on close, 3 s between requests, at most 50 rows a page whatever is
  asked). It only reads, whatever the user's rights in KeyCRM: GET requests
  and the login's three calls, nothing else, and a test walks it for that.
  Its login is `KEYCRM_ROBOT_USERNAME` and `KEYCRM_ROBOT_PASSWORD` in `.env`,
  typed there by the owner, never in a log or a stamp. It is undocumented:
  what it cannot read fails loudly, by class.
- The nightly `finance_journal_sync` keeps the payment journal's entries no
  order carries in `bronze.finance_payments` (revision 0047,
  `core/finance_journal.py`): `global` (general expenses and incomes, each
  under an expense type), `source`, `balance_adjustment` and `transfer`, as
  the cabinet's `filters[payment_type][]` names them. Not the order payments
  (each embeds the order and the client's phone). It reads every kind whole
  every night, about six minutes, because an entry can be edited, cancelled
  or back-dated at any time and nothing filters by change; a kind read whole
  whose ids add up to KeyCRM's total also loses what KeyCRM no longer lists,
  at most 5 % of it a night (`JournalShrank`: narrowed rights would add up
  too)
- The nightly `goods_movements_sync` keeps KeyCRM's stock movements other
  than sales in `bronze.goods_movements`, each one's positions in
  `bronze.goods_movement_lines` (revision 0048, `core/goods_movements.py`):
  manual edits, receipts, transfers, stocktakings and their cancellations,
  as the cabinet's scalar `filters[event]` names them (its list form is
  ignored and lists everything; an unknown kind answers nothing, so the run
  counts all movements, the sales and the cancelled sales, and fails on a
  kind it does not know). The list has no order a request can choose (every
  `sort` ignored, `orderBy` a 500): it is by id, oldest first. Measured
  2026-12-11: the cabinet's times carry no zone and are UTC; a position's
  `quantity` is the signed change, and `in_fact = quantity_before +
  quantity` always; its `price` is the document's purchase price in a
  receipt and a stocktaking, the current retail price in a transfer, 0 in
  this year's edits; its `purchased_price` is the offer's purchase price
  when it was read, never the movement day's. A movement re-read with a
  changed row owes its positions again; one KeyCRM stops listing keeps its
  row (`last_seen_at` behind). The positions cost a request per movement,
  newest first, at most 2 400 requests a night: the history since December
  2023 (about 5 000) lands over the first three nights

### The /financial page: where the money goes

The admin role only (`require_admin` at its include, as `/stock-margin`): it
carries salary totals, so no checkbox may hand it out, and it has no feature
key. `GET /api/financial/overview?months=13` answers that many Kyiv calendar
months in one response, the current one partial; the page switches months
without asking again. The owner approved its mockup, built on production
figures, on 2026-12-21.

What each figure is, and why it is not the obvious one:
- **Revenue** is the dashboard's: Gold's roll-up rows, every sales type.
- **Cost of goods** is /margin's own statement (`_SKU_COST`,
  `line_window_where`), at today's purchase price, split in two: the
  internal sales type's goods are an expense row of their own, «Внутренние
  отгрузки», and the rest is «Себестоимость».
- **Expenses are fixed groups in a fixed order**, so two months compare: the
  journal's expense types are mapped by KeyCRM's `expense_type_id` in
  `core/financial.py` (numbers only; the names come from
  `bronze.expense_types`, and a type the map does not know is «Прочее»), plus
  order delivery and write-offs. Taxes and the store's fit-out sit below the
  remainder. Supplier purchases are never an expense, since the goods reach
  cost of goods when they sell; they show under «Склад» only.
- **Write-offs** are negative stock edits valued at the line's purchase
  price, less every edit undone by its exact opposite within 24 hours (same
  offer, any warehouse): staff correct mistakes and move stock with edits.
- **The remainder is shown only for a complete month.** KeyCRM's journal is
  not complete: entries arrive late or never, salaries above all. A month is
  complete when it is over and its salaries (type 9) reach half the median of
  their non-zero months among the six before it; otherwise the page says
  which, and prints no remainder anywhere.
- **The bank is a block of its own, never set beside revenue.** What reaches
  the accounts connected to KeyCRM is not revenue (cash, cash on delivery,
  other accounts), and outflow holds supplier payments that cost of goods
  already stands for. Linked means an outflow that a journal entry, not
  cancelled, points at.
- **Privacy**: inside «Команда» a type's monthly sum made of one or two
  entries is never sent, and one more is withheld beside a lone hidden one,
  so the group total cannot give it away.

### Scheduled checks and when they run (Europe/Kyiv)

| Job | Trigger | What it does |
|---|---|---|
| `pg_warehouse_derive` | every 1 min | Postgres derives Silver and Gold when its signal says one is owed (or the hourly heartbeat), validates, journals, then parses the UTM verdicts. DuckDB's `warehouse_refresh`, not registered since step 13, went in step 14's S14-15 |
| `halfwritten_repair` | every 2 h | re-fetch orders with revenue and no line items |
| `dq_integrity_check` | 01, 07, 13, 19 | Postgres-only since step 14's S14-14: sync freshness, snapshot continuity, the `pg_` twins (Silver, Gold, UTM, order tables), the chain invariants, the analysts' capture stamps (WARN at most) |
| `dq_reconciliation` | 05:30 | compare 90 days against KeyCRM, per order — Postgres and ClickHouse, one fetch; слои `reconciliation_pg`, `reconciliation_ch`; re-fetches by id what Postgres lacks or holds wrong, an order's expenses (O3 (a)) and its discount (revision 0038) included (Postgres only) (DuckDB's arm and its layer `reconciliation` went in step 14's S14-12) |
| `dq_mirror_landing` | 07:30 | Postgres alone, tolerance zero: the UTM verdicts' completeness, Gold's two grains, the order-version archive's liveness, the buyers' completeness; and ClickHouse's copy of that archive against it. ClickHouse's Silver and Gold are judged at night since К1's last step (`rust_shadow_check`); Reconciliation A against DuckDB went in step 14's S14-12 |
| `replicate_operational` | every 1 h | `derive_gender_pg` (the one writer of new buyers' gender verdicts); the id is kept, the operational copy out of DuckDB went in step 14's S14-13, and the copy of `data/bot.db`, standing down under `KS_BOT_STORE=postgres`, on 2026-11-19 |
| `ch_sync` | every 1 h, by `ks-rust-worker` | Ship silver → ClickHouse, derive gold there, append the archive (шаги 5–6). No job of web's scheduler: its Python body went with К1's last step (see "Who executes a job" below) |
| `bank_statement_sync` | every 1 h at :23, not 05:23 | The bank statement KeyCRM holds into `bronze.bank_transactions`: the last 7 days again, the totals compared, months that differ re-read (≤ 60 requests, 6 s apart); canary `bank_statement_sync_failing` (WARN) |
| `finance_journal_sync` | daily 02:20 | KeyCRM's payment journal, the entries no order carries (general expenses first), into `bronze.finance_payments` through the robot's cabinet session: every kind read whole (about 110 pages, 3 s apart), a kind that adds up pruned of what KeyCRM no longer lists, at most 5 % of it (20 at least) a night (`JournalShrank` otherwise: the robot's rights narrowed list fewer entries that add up just as well), one that does not add up deletes nothing and fails the run (`JournalIncomplete`); canary `finance_journal_sync_failing` (WARN, two nights) |
| `goods_movements_sync` | daily 02:50 | KeyCRM's stock movements other than sales into `bronze.goods_movements` and their positions into `bronze.goods_movement_lines`, through the same robot half an hour after the journal: all movements, the sales and the cancelled sales counted (a kind it does not know fails the run), every kept kind read whole (about 100 pages), then the positions owed, newest first, within 2 400 requests 3 s apart (three nights for the history); nothing deleted but a re-read movement's own positions; a kind that does not add up or positions refused (`lines_error`) fail the run (`MovementsIncomplete`); canary `goods_movements_sync_failing` (WARN, two nights) |
| `rust_shadow_check` | 01:05–04:55 every 10 min, until one attempt settles the night | The one verdict on ClickHouse's Silver and Gold (OD-08 (a)): the copy the Rust worker ships against Postgres, tolerance zero. A difference pages at once (`ch_silver_roundtrip`, `ch_engines_gold_*`), and so does a night whose last attempt still could not compare the two Golds (`gold_values_unwatched`). Layer `rust_shadow`, watched by the canary at 30 h (`core/ch_rust_shadow.py`, шаги 5–6) |
| `landing_values_check` | daily 03:40 | What the Rust worker wrote to seven landings (buyers, products, offers, stocks, categories, managers, expense types) against KeyCRM's raw answers in `meta.k2_payloads`, before the trim below deletes them (`core/landing_values.py`). Layer `landing_values`: a WARN a landing, `landing_differs_<table>`, for the 09:00 digest, and the night's count as INFO; a difference never pages, a layer silent for 30 h does (the canary) |
| `load_completeness_check` | 06:40, 08:40 | Is what we load from KeyCRM all there is (`core/load_completeness.py`): of the products, categories, offers, stocks, managers and expense types KeyCRM's `total` and one random page, against the newest list in `meta.k2_journal`; and in Postgres, the order lines that name no product and each stock against the sum of its warehouses. Twelve requests a look, by its own client. Layer `load_completeness`, WARN only, for the 09:00 digest |
| `load_orders_check` | hourly at :47 | Every order KeyCRM says was touched between 3 h and 15 min ago is in `bronze.orders` with its status and total (`core/load_orders.py`). Wrong at one look it is remembered in the run's own findings, at the next it pages (`load_orders_wrong`). Layer `load_orders`; a look with nothing to say writes a row only every 6 h |
| `k2_journal_trim` | daily 04:10 | The bound of `meta.k2_journal`, through which every batch goes to the Rust worker: batches answered over a day ago go, and payloads no batch names; one the worker still owes, a late answer not yet collected and the newest 50 refusals of each landing stay (`core/k2_journal.py`). Two nights missed are a WARN, `k2_journal_untrimmed`, in the digest |
| `rust_k3_shadow_check` | 02:50–04:50 hourly | К3's derivation: the `*_rust` tables the Rust worker derives beside Silver, Gold, the UTM verdicts and the verdict log, against the live ones, tolerance zero, once both sides have derived from the rows as they stand; while `KS_WORKER_SHADOW` lists `derive`. While `executor:pg_warehouse_derive` says `rust` both sides are the worker's and that comparison stands down: Python's parser decides again every UTM verdict stored since the switch, and the log's labels are held to this code's rules (`rust_k3_live_differs`). Layer `rust_k3_shadow`, WARN only, read in the 09:00 digest (`core/rust_k3_shadow.py`) |
| `ga4_capture` | daily 02:40 | keep each closed GA4 day, ISO week and month in `app.ga4_funnel` before the 14-month horizon drops it, oldest first, at most 24 periods a run and an hour; stands down without a GA4 key or under `KS_ANALYTICS_CAPTURES=off` (revision 0036) |
| `month_goal_freeze` | hourly at :30 outside the windows kept clear (`goal_freeze.RUN_HOURS`, 00:30 first), and 4 min after a start | freeze the Kyiv month's automatic goal for every sales type, once, in `app.frozen_month_goals` (revision 0037): never before 00:30 on the 1st nor before a validated derivation started at 00:05 on it or later (`waiting` until then), one SELECT once the month is frozen, a refused read defers the whole month to the next run, an answer whose ML signal rests on part of a forecast waits (`waiting`) and is read live; stands down without `KS_PG_DSN` |
| `promo_weekly_ask` | daily 10:05 | ask the admins and `KS_PROMO_ASK_RECIPIENTS` which promotions the two weeks from this ISO week's Monday hold, once a week (`app.promotion_asks`, revision 0039); a run that reached nobody records nothing and the next day asks again; stands down without `KS_PG_DSN` |
| `meta_ads_sync` | daily 06:10 | Meta's daily ad spend for each account in `KS_META_AD_ACCOUNT_IDS` into `app.ad_spend_daily`: the last 7 days pulled again (Meta revises them), a first run backfilling from 2023-12 a month at a time, a run after an outage starting where the last completed pull stopped; then the NBU rates the new days need (revision 0043). Stamps `meta.mirror_state` `app.ad_spend_daily`, never raises; stands down without `KS_META_ACCESS_TOKEN` or `KS_META_AD_ACCOUNT_IDS` |
| `checkout_cart_watch`, `checkout_orders_watch`, `checkout_script_watch`, `checkout_begin_watch` | every 10 min at :00 | is buying on the site broken: product views with no add to cart (GA4 realtime), the daytime gap since the last site order, Chekly's script loaded exactly once by the cart page, adds to cart with nobody reaching a checkout (GA4 realtime); to `KS_CHECKOUT_ALERT_RECIPIENTS` alone (see "Checkout monitoring") |
| `checkout_chekly_watch`, `checkout_zero_lines_watch` | every 10 min, at :00 and :02 | does Chekly send buyers to Shopify's checkout (GA4 realtime), and is the theme's fix for sold-out lines on the cart page; to `KS_CHECKOUT_ALERT_RECIPIENTS` alone |
| `checkout_week_watch` | hourly 10:20-20:20, until it has counted the day | the same buyers over the last seven whole days (GA4's daily report) |
| `checkout_probe` | every 10 min at :05 | a cart, the storefront and Chekly's checkout as a customer meets them |
| `dq_digest` | 09:00 | one message with WARN+ findings and a delta |
| `weekly_report` | daily 09:30 | last complete week's numbers to every approved user — sends once, then quiet |
| `traffic_report` | daily 09:45 | last complete week's attribution to the admins — sends once, then quiet |
| `store_report` | daily 10:00 | the offline store's last complete week to the admins and `KS_STORE_REPORT_RECIPIENTS` — sends once, then quiet; its row in `weekly_report_sends` is sales type `offline` |
| `bot_memory_watch` | every 30 min (bot) | бот сторожит свои 512 МБ тем же evaluator'ом; предыдущий сэмпл — в `data/memory-bot-last.json` (OOM-счётчик ядра сбрасывается при recreate) |

**Who executes a job: Python, or a Rust process — and one run at a time**
(K0 of the Rust plan, `core/job_lease.py`). Every job above can be handed
to a Rust worker on its own, and no job runs in two processes at once.

- **The switch** is a row of `meta.chain_watermarks`, key
  `executor:<job_id>`: exactly `rust` (byte for byte, no trimming or case)
  and the job is Rust's; anything else, no row included, and it is
  Python's. No row exists until somebody switches a job, so until then
  every job runs here as before. Read by both sides before every run,
  written only by `scripts/job_executor.py`:
  `docker exec keycrm-web python /app/scripts/job_executor.py set <job> rust`,
  and back with `… set <job> python` — no deploy, no restart, the next
  tick reads it; `… show` lists every job, its switch and who holds its
  lease. The CLI refuses a job the scheduler does not register, but for
  `ch_sync`, which only the worker runs (below).
- **The lease** is `pg_try_advisory_lock(key)`, session-level, taken by
  whoever the switch names just before a run and released after it. Not
  granted is `skipped`, not an error, and the next tick asks again. The key
  is the bigint whose hex is `6b734a4c` and then the first eight hex digits
  of sha256(job id) (`lease_key`; `ch_sync` is 7742613876423907721), a
  prefix no other advisory key here uses. Python holds its leases on one
  session of its own (`application_name` `ks-web-jobs`), never a pooled
  connection; a session's locks are re-entrant, so two runs of one job
  inside web — a catch-up beside its scheduled twin, a lever beside the
  minute tick — both hold it, as both ran before. `_heavy_job_lock` and the
  order it keeps are untouched: the lease is taken before the job's body.
- **Every way into a job's body goes through it**: its schedule, a
  catch-up, a first-run delay, `POST /api/jobs/{id}/trigger` (one wrapper,
  `_add_job`'s), and the two admin doors that call a job's method
  themselves — `/api/warehouse/refresh` and `/rebuild-silver`
  (`pg_warehouse_derive`) and `/api/reconcile` (`dq_reconciliation`) —
  which answer 409 rather than run beside another process or a Rust-owned
  job. Not fenced, and K2's to fence with the order tables: the sync doors
  that run the same work through `sync_service` (`/api/sync/resync`,
  `/refresh-statuses`, the buyer syncs). Names with a `:` are left to the
  Rust worker's own leases (`derive:shadow`); no scheduler job carries one.
- **When Postgres cannot be asked** a job runs in Python without a lease,
  as before, except one this process last saw switched to Rust, which stays
  skipped; one WARNING says so, and one INFO when it answers again. A lease
  whose session ended during the run is an ERROR at its release.
- **Each skip is one line in the log**: INFO for Rust's turn, WARNING for a
  lease held elsewhere, naming the holder.
- **`KS_JOB_LEASES=off`** (in `.env`, then `up -d web`) turns all of it
  off — no switch read, no lease — and must never be used while a job is
  switched to Rust. So must a rollback of web to an image from before K0:
  switch every job back to `python` first.
- **`pg_warehouse_derive` can be the Rust worker's** (К3 step 4;
  `core/rust_derive_live.py`, `ks_worker::derive`'s live target). Python runs
  it until a person says otherwise:
  `docker exec keycrm-web python /app/scripts/job_executor.py set
  pg_warehouse_derive rust`, and back with `… python`. Both write the same
  tables, signal, journal and state rows, by the same statements
  (`rust/contract/derive.json`), so there is nothing to move either way.
  - The command also grants the worker's login its writes on those tables, in
    the switch's transaction: no revision, no step on the host, and until then
    the worker may not write one. It refuses while `KS_JOB_LEASES` or
    `KS_HEAVY_LOCK_IN_POSTGRES` is off. Run again it grants again and leaves
    the row's `updated_at` alone, which is when the job changed hands: web's
    watch and the night count the worker's runs and verdicts from it.
  - The worker asks every minute, under the job's lease. Once a run is due it
    takes web's heavy-job lock (`core/heavy_lock.py`) on the lease's session,
    **tried and never waited for**: web holds it while it waits for this same
    worker to write a К2 batch. Refused, it asks again in five seconds, not at
    the next minute, or a worker started in the same second as web's order
    sync would be refused every time. A run costs the login one session
    beside the pool's two.
  - Web waits for that lock without a limit, so a worker that hangs holds up
    the order sync, not the site: Postgres ends the lease's session once it
    has been silent for ten minutes (`ks_core::lease::IDLE_S`), which frees
    both keys. `docker restart ks-rust-worker` frees them at once; `… set
    pg_warehouse_derive python` does not, Python's tick needs the same lease.
    Web's boot sync, which writes orders before the scheduler runs, waits half
    a minute (`sync_service.BOOT_LOCK_WAIT_S`): nothing is served until it
    returns. Then the start goes on without it and the scheduler syncs.
  - The `warehouse_pg:*` pages stay web's: its own tick, which skips the job,
    reads the worker's journal rows and raises them under the same keys, and
    `warehouse_pg:worker_silent` when a run has been due for 15 minutes and
    the worker has not made it. That one stands until a run is made: a new
    web, which says the last good run again, does not resolve it.
  - `POST /api/warehouse/refresh` and `/rebuild-silver` answer 409 and name
    the forced run: `docker exec ks-rust-worker ks-worker derive --target live
    --force`. That one exits 3 and says to ask again when it was not made: the
    lease or the lock held, or no session left beside the worker's own run.
    `/api/jobs/pg_warehouse_derive/trigger` is recorded `skipped`.
    The retail-status door raises the signal and the worker's next run
    rebuilds. `/api/traffic/refresh`, `/backfill-utm` and `/reclassify` stay
    Python's: the parse's advisory key keeps every parse apart, and a full
    parse holds it for its whole session, or the worker's capture would log
    what a reclassify moved as `change`.
  - What is not the worker's judging itself: `pg_silver_row_values` four times
    a day, ClickHouse's Gold at night, KeyCRM at 05:30, and for the UTM
    verdicts the night's `rust_k3_live_differs` (`rust_k3_shadow_check`).
  - Set it back to `python` before rolling web or the worker back to an image
    from before this step: an older worker never runs the job, and an older
    web skips it and pages nothing.
- **`ch_sync` is the Rust worker's alone**: it has executed the job since
  2026-12-02 21:34 UTC, and К1's last step (2026-12) deleted Python's ship.
  Every hour it ships `silver.orders`, derives `gold.daily_revenue` inside
  ClickHouse and appends `history.order_versions`. After a start its first
  ship is due an hour after the last good one (`clickhouse.silver_orders` in
  `meta.mirror_state`), and at once when that has passed or cannot be read:
  counted from the start, as it was, every deploy that replaced the worker
  put the copy off by an hour. A ship that failed waits the hour like any
  other. No start ships within ten minutes of the last try, which is stamped
  (`last_attempted_at`) as it begins: Docker starts a dead worker again at
  once, and a ship that killed it would otherwise come first every time, while
  the load from KeyCRM and the derivation, the same worker's, stood.
  By hand: `docker exec ks-rust-worker /usr/local/bin/ks-worker ch-sync`.
  - The row `executor:ch_sync` stays, because the worker ships only while it
    says `rust`; `… show` lists it, and `… set ch_sync python` is refused,
    since nobody would ship then. The way back is a web image from before that
    step, 3.0.426 the last that is certain to have it, with the bot's of the
    same version, and that image's own `job_executor.py`.
  - The shadow it was proven on is gone: a `ch_sync` left in
    `KS_WORKER_SHADOW` is logged once and does nothing. The copy is judged at
    night, by `rust_shadow_check` (шаги 5–6 below).
- **К2's landings are written by the Rust worker alone** (revision 0042, К2
  step 4; with no Python write behind it since step 5c, 2026-12). Fetching
  from KeyCRM and the sync's schedule stay Python's until К5; what the worker
  has is the write of all eight landings (`core.k2_journal.LANDINGS`):
  `expense-types`, `managers`, `categories`, `products`, `offers`, `stocks`,
  `orders` with their lines and expenses, and `buyers`. A step hands its
  batch over (`core.k2_executor.hand_over`): it journals the batch `live` in
  `meta.k2_journal` and waits. The worker's live loop (`k2_live.rs`, in
  `run`) looks every second and claims the oldest live batch it may
  (`claimed_at`), re-reads the landing's row and the revision, checks the
  chain's owner rows, writes the batch with every side effect the landing
  has, and stamps its answer, which the step returns as its own write's.
  Every other writer of these tables is a repair or a fact KeyCRM does not
  serve, and stays Python's: a manager's classification and statistics
  (`pg_managers_write`), the stock photographs (`pg_inventory_write`), the
  comment and discount restores and the misses' ledger (`pg_orders_write`),
  the hourly gender verdicts (`pg_buyers_write`).
  Python's landing writers were deleted by step 5c. What a landing must do is
  in two places since: `rust/contract/<landing>.json`, frozen from those
  writers (the statements in their order, and what every payload parses to and
  is refused for; `cargo test -p ks-worker`), and the К2 harness
  (`rust/harness/k2.sh`, CI's `k2` job), which hands every batch of
  `tests/k2_batches/` to the worker and compares what it leaves in a real
  Postgres with what Python's writers left, recorded before they went
  (`tests/helpers/k2_golden.py`). Neither file is regenerated: a change to a
  landing changes the contract, and the harness's expectation, by hand in the
  same commit. Python keeps the orders' reading for the 05:30 reconciliation
  and the discount backfill, held to the same contract
  (`tests/unit/test_orders_rules_hold_the_contract.py`). The chains keep their
  names in the latch, `/api/health` and the findings; the two with no module
  left are `core.write_chains.CATALOGUE` and `EXPENSE_TYPES`.
  A catalogue write (revision 0044) keeps chain 6's record of its write
  instants, the row `writes:<table>`, through two SECURITY DEFINER functions
  that run the record's statements on that row alone and only the worker's
  login may call (`meta.k2_catalogue_record_open`/`_close`,
  `k2_catalogue.rs`); after a products write commits, the worker keeps the
  catalogue's history, `app.catalogue_versions`, by `KS_ANALYTICS_CAPTURES`
  (`catalogue_versions.rs`), and a history that fails is stamped on its row
  and said at ERROR, never refusing the batch.
  The inventory chain's two (`landing/offers.rs`, `landing/stocks.rs`)
  check all six of its owner rows, and a stocks write names its movements
  from the live allocator, `app.stock_movements_id_seq`, after a floor puts
  it above every stored id: one writer of `app.stock_movements`.
  The orders (chain 3, `landing/orders/live.rs`) are handed over at the one
  call every order step makes, `core.sync_service.land_orders`: the minute's
  window, the full sync's chunks, the 05:15 refresh and the repairs by id,
  under the locks they already hold. The worker reads before the latch (an
  idle batch answers from it, no owner row looked at), then in one
  transaction checks chain 3's four owner rows, decides under lock, deletes
  the stale expenses and keeps them in `app.expense_deletions` with their
  stamp (by `KS_ANALYTICS_CAPTURES`), writes the expenses and the headers,
  archives a version of every header that moved in `app.order_versions`,
  writes the lines, the watermarks and the derivation's mark in a savepoint
  inside a savepoint. Its answer is `UpsertResult` and the expenses in their
  state (`pg_orders_write.result_of_live_answer`); its refused orders are
  under `refused_orders`, never `refused`, the protocol's word. An order
  refused costs that order alone, answered `[id, why]` and the rest written;
  nothing parses the words, and the repairs ledger them in
  `app.order_backfill_misses` behind `Postgres refused: `. An order holding
  a value the port does not read (`discount_data` with two keys that are one
  without NUL or a whole number of 2^63 or more) is refused alone,
  `unparseable by this port: …`, and counted unparseable. A capture of the
  deleted expenses that fails is rolled back alone, stamped on
  `capture.app.expense_deletions` in sqlx's words, and the write goes on. It
  refuses a batch whose JSON serde_json does not read, and an expense listing
  under an order id past int4.
  The buyers (chain 4, `landing/buyers/live.rs`) are handed over at the one
  call that writes them, `core.sync_service.land_buyers`: the buyers step's,
  and the admin's sync of every buyer's (`POST /api/sync/sync-all-buyers`), a
  portion of 1 000 at a time under the heavy-job lock. A portion the worker
  does not answer in time is left with it and stops that run, one it refuses
  fails it, and `Full buyer sync:` in web's log says which. Each transaction
  of 500 carries the 30 s statement timeout, chain 4's three owner rows
  checked, the buyers upserted in id order and each one's contacts deleted
  and written again, the derivation's mark in a savepoint inside a savepoint,
  then the verdicts in a savepoint of their own. Each verdict is decided by
  the gender classifier's Rust copy: beside the name it was decided from,
  never over a human's decision, never a rewrite of an equal verdict, stamped
  once for the batch by the worker's UTC clock. A Postgres error there marks
  the portion's verdicts stale (`rules_version = 0`) for the hourly
  `derive_gender_pg`, which stays Python's. A portion Postgres refuses with a
  data error is written again buyer by buyer. The write waits 10 s for its
  connection and has 120 s from it. Its answer is the count and the ids it
  skipped (`pg_buyers_write.result_of_live_answer`), so `BuyersRefused` and
  the watermark read them. It refuses a batch it cannot read, one holding a
  `-0.0`, and a classifier whose tables the build cannot use.
  **The worker's write is the only one** (the owner's decision of
  2026-12-08), for every landing:
  - A batch carries `waits` in its answer, and the worker claims it at any
    age. One unclaimed after 30 s, or claimed and unanswered 120 s later, is
    left with the worker (`left`) and the step skips the tick: no failure,
    no retry window, its watermark where it was, its data fetched again once
    the batch is written. While a landing has such a batch, its step asks
    before it fetches (`k2_executor.waiting`) and journals nothing, so
    batches land in the order they were fetched. The next hand-over collects
    a late answer: said, the state row stamped, the orders' `changed_ids`
    counted with its own batch (the adaptive backoff reads them).
  - A claim the worker left unanswered — a deploy or a crash between its
    claim and its stamp — is the next worker's: a batch left with it,
    unanswered and claimed before the worker started, is claimed again,
    oldest first, and written (every К2 write takes a batch already written
    as written). A stop (SIGTERM) claims nothing more and gives the batch in
    flight 8 s to finish, under Docker's ten (`k2_live::STOP_GRACE`).
  - A refusal is nobody's write: `BatchRefused`, the step failing as a
    failed write fails it, the data fetched again by the next sync.
  - A batch waiting over 10 minutes raises `rust_k2_live_waits`, a refusal
    `rust_k2_live_refused`, both through the alert gate, one bucket and
    group per landing, resolved by that landing's next written batch. The
    landing's step says it when it next runs, which for `managers`,
    `categories` and `expense-types` is a day later, so the integrity job
    (01, 07, 13, 19) asks the journal itself and the 09:00 digest carries what it finds
    (`core/k2_watch.py`, WARN, never a page).
  - The journal is trimmed nightly by `k2_journal_trim`, which never deletes
    a batch the worker still owes an answer to. A hand-over and the trim take
    one advisory lock, shared and alone, so a payload is never deleted while a
    batch that names it is being written.
  - **The shadow the worker was proven on is gone** (revision 0051): the
    thirteen `*_rust` tables beside the landings, their nightly judge and
    `ks-worker k2-replay`. A `k2` left in `KS_WORKER_SHADOW` is nothing to
    do, for web and for the worker. К3's shadow (`derive`) is its own.
  - **What it wrote is held to KeyCRM's answers every night**
    (`landing_values_check`, `core/landing_values.py`): the rows of every
    landing but the orders, which 05:30 has, value by value against the
    answers the journal still holds. The reading is its own, short on
    purpose: it imports no parser of the writers' and opens no contract, or a
    value both misread alike would compare equal. A value of a kind it does
    not know, a batch without an answer, a refused batch's rows and a buyer
    the worker skipped are counted, never accused; a night that compared
    nothing is a failed run. It names ids and columns, never a value. A
    column added to one of the seven tables is compared or left out by name
    (`Landing.left_out`), and a contract changed under this reading fails
    `tests/unit/test_landing_values.py`. What the load never asked KeyCRM for
    it cannot see.
  - **What the load asked for is held to all KeyCRM has** by two checks with a
    client and questions of their own: `load_completeness_check` for the
    lists, `load_orders_check` for the orders. A record created between the
    load and the question is not a loss, so the first look only notices
    (INFO) and the next one, against a later list, tells. The questions are
    written in the checks, never imported from the loader;
    `tests/unit/test_load_completeness.py` holds them to
    `rust/contract/load.json`, so a changed `include` or filter fails there
    until somebody has looked at the check. Categories and expense types are
    loaded daily beside the managers (`SyncService._dictionaries_step`), or
    six days a week there would be no list of them to judge. Not seen: a wrong
    value (the check above and the 05:30 reconciliation), a buyer never
    fetched, an order's lines or costs within the hour (05:30 has them).
    Neither layer is in the canary yet: there "never succeeded" pages.
  - **The row `executor:k2:<landing>` chooses nothing any more.** Web hands
    a batch over whatever it says; the worker reads it and refuses a batch
    `switch` while it says anything but `rust`, because a web from before
    step 5c writes the landing itself once it says `python`. That image is
    the way back to Python's write: roll web back to it, over the revision it
    requires ("Before any rollback" above), then `docker exec
    keycrm-web python /app/scripts/job_executor.py set k2:<landing> python`,
    that image's own script. This build's script refuses `python`.
  - **A database nobody has loaded** has no such rows and no owner rows, and
    the worker refuses every batch, `switch` then `owner`. `job_executor.py
    set k2:<landing> rust`, once for each of the eight, claims the chain's
    owner rows and sets the row.

  The worker may write no `meta.chain_watermarks` row (no `executor:` switch
  is its to write). The loop takes the worker's own pool and opens no
  connection of its own: the login `ks_rust_worker` has four, the pool's two
  (`KS_PG_POOL_MAX`) and the run's lease's one. #444 gave it a pool of two
  beside them, and from its deploy on 2026-12-05 the shadow's replay could
  not connect (`too many connections for role`) until the fix;
  `tests/unit/test_rust_worker_connections.py` adds them up.
- **The gender classifier's Rust copy** (`rust/crates/ks-worker/src/gender.rs`,
  the owner's decision of 2026-12-05). Chain 4's write decides each buyer's
  verdict with it in its own transaction, so `core.gender.classify` has a
  second copy; the hourly `derive_gender_pg` keeps Python's. Beside the live
  write, two commands call it:
  `ks-worker gender --names FILE` (a JSON list of names in, the four stored
  values of each out) and `ks-worker gender-check`, which decides again,
  read-only, on one connection, as the worker's login, every stored verdict of
  the current `RULES_VERSION` that a human did not set, and prints the
  differences by kind and the buyers' ids, never a name (exit 0 all alike, 1 a
  difference, 2 it could not run). Built and tested; not yet run on
  production. The copy's tables are Python's: `tests/rust_gender_contract.py`
  exports the sets `core.gender` folds, its endings and character classes,
  and what CPython 3.14 does to the text — NFC, `lower()` with its final
  sigma, `\d`, measured from the interpreter, because the
  `unicode-normalization` crate is Unicode 18, the toolchain's `to_lowercase`
  17 and Python 3.14's database 16.0.0 — into
  `rust/contract/gender_tables.json`, which the worker embeds, and writes the
  contract `rust/contract/gender.json` (every line of the classifier reached,
  every dictionary entry, Python's verdict for each) that `cargo test` holds
  the copy to. **A change to `core/gender.py`, `core/gender_data.py` or
  `RULES_VERSION` regenerates both files in the same change** (`python
  tests/rust_gender_contract.py`, on Python 3.14), or
  `tests/unit/test_rust_gender_contract.py` fails. A change to
  `core/gender.py`'s code also moves the digest the Rust copy pins
  (`PORTED_FROM`), and a bump of `RULES_VERSION` the constant beside it, so
  `cargo test` fails until the Rust copy is ported to match. The K2 job sends
  200 000 names drawn from a fixed seed through both copies on every pull
  request, tolerance zero, and runs the check against seeded verdicts. The
  3.14 patch moves under CI (`setup-python`) and production
  (`python:3.14-slim`) alike, so the drift test measures the tables again on
  every run. The Hangul syllables stay out of them, left to the arithmetic
  CPython and `text.rs` both apply: 3.14.2 reports no decomposition for a
  syllable and 3.14.10 its jamo, while NFC answers alike.

**`freshness_orders` judges when the order step last wrote, not the
watermark's value** (2026-10-29). `last_sync_orders` holds KeyCRM's newest
`updated_at` — where the next window starts — and stands still whenever
nobody touches an order. Judged at 6 h it paged CRITICAL on five quiet
nights from 2026-09-21 to 10-29, each age the length of that night's gap in
order activity, while the sync landed a batch every minute.
The integrity job reads `meta.chain_watermarks.updated_at` beside the value
(`read_values_and_stamps`, one statement) and judges that stamp for
`data_quality.JUDGED_BY_LAST_WRITE`; every other entity's value is the
sync's own `now()` and is judged as before. What it no longer sees is a
KeyCRM that answers while nobody orders: the longest such gap in the year
to 2026-10-29 was 12.2 h, overnight.

The legacy 06:00 `reconciliation_check` is gone (OD-10, 2026-09-30):
`dq_reconciliation` is the reconciliation. It re-fetches by id, from the
Postgres arm's verdict, the orders we do not hold (MISSING_IN_DK) and then
those we hold wrong (STATUS_DRIFT, VALUE_MISMATCH: a status moved on an order
created and ordered more than 30 days ago reaches no sync), at most
`REPAIR_BATCH_LIMIT` a run; never one KeyCRM no longer returns. The one
repair only the legacy job made now belongs to
`order_status_refresh` (05:15): an order dated into the last 30 days but
created before them, whose status or total moved without `updated_at`
changing. That job re-fetches these orders by id, before 05:30 looks at them.

**What nothing sees, accepted** (the owner's decision O4 (a), 2026-11-11):
an order older than the 90-day reconciliation window whose status changes
without KeyCRM moving its `updated_at`. No sync, no refresh and no comparison
reaches it. Accepted on a measurement of production that day: of the 14 070
status transitions `app.order_versions` captured as `change` from 2026-08-27
to 2026-11-11, every one came with `updated_at` moved, so the delta sync saw
it; 8 were on orders older than 90 days (6 at 91–365 days, 2 older), all with
`updated_at` moved; and `reconciliation_pg` compared 79 runs since 2026-08-25
with zero discrepancies of any class. The case stays unwatched by design;
the 05:15 refresh is unchanged.

**A job must not fire at the instant something restarts web.** The host cron
`0 2 * * 0 weekly_compact.sh`, 02:00 UTC — 05:00 Kyiv in summer, 04:00 in
winter — stopped both containers every Sunday until the week of silence
retired it (2026-10-16; step 14's S14-18 deleted the script). A `CronTrigger`
computes its next fire from registration, so a scheduler that comes back at
02:00:51 sets the next run a day out: the job is not late, it does not exist
when it is due, and `misfire_grace_time` has nothing to forgive. That cost
`dq_reconciliation` every Sunday, and a deploy on a cron instant does the
same today.

`BackgroundScheduler.start()` queues a one-off catch-up for any check whose
last *successful* verdict is older than its cadence (`CATCHUP_CHECKS`), which
also covers deploys landing on a cron instant. For `dq_reconciliation`, which
has no layer of its own since step 14's S14-12 deleted DuckDB's, that is the
oldest of the layers it writes in this process (`CATCHUP_SIBLING_LAYERS`:
`reconciliation_pg` with `KS_PG_DSN`, `reconciliation_ch` with `KS_CH_URL` as
well — a host without one never writes the layer, and would otherwise re-fetch
KeyCRM on every start). Every layer the canary pages on is read by a catch-up
whose limit (26 h) is under the page's (30 h), so the first probe after a
restart pages only a layer already past 30 h; a test holds both halves. A
catch-up cannot hold back a page that is owed: a run that compared nothing —
the ClickHouse arm against a copy over 3 h old included — is a failed run and
moves no age, so while ClickHouse stays down each restart past 26 h costs one
KeyCRM fetch and the page still fires at 30 h.

`weekly_report` solves the same problem a different way: it ticks **daily** and
reports the last *complete* Monday–Sunday week, recording each delivery in
`weekly_report_sends`. Six firings out of seven find the week already sent and
return quiet, and a Monday spent down becomes a Tuesday delivery instead of a
week nobody ever sees. It defers while `MAX(date)` in Gold is still behind the
week end, so no report is ever rendered mid-rebuild.

**Audience**: every approved bot user plus the admins, minus anyone who
switched `notifications_enabled` off — a toggle some messages ignore is worse
than no toggle. The report is `retail` only, which is exactly what an approved
user already sees on the dashboard, so the wider audience does not widen what
is disclosed. The offline store is not in it: it is its own sales type
(owner's decision 2026-11-15), and the report is about the online shop. An
unreadable `bot.db` falls back to the admins alone.

**It sends the rich form** (Bot API 10.1, June 2026), which is a document
rather than a run of text: `<h1>`, real `<table>`s, `<ul>`, `<details>`, a
`<figure>` between paragraphs, `<tg-button>`, `<tg-math>`, and a 32 768-char
budget instead of a caption's 1 024. `format_report_rich` renders it and
`send_rich_message_http` carries it, uploading every picture in the same
multipart request (`attach://<id>`, named in the HTML as
`tg://photo?id=<id>`).

**Three rungs, each a fallback for the one above**: the rich form, then the
card with the report as its caption, then plain text. A 400 from the API — a
tag Telegram does not know, a reader on a client too old — returns 0 from the
transport, and the next rung sends. That ladder is the whole safety story of
the rich form: it can cost the shape of the report, never the report.
`KS_WEEKLY_REPORT_RICH=0` on the web container is the rollback and needs no
deploy. Unlike `KS_BOT_STORE` an unrecognised value does **not** raise: that
variable decides where the approval list lives, this one decides what a
message looks like, and taking the weekly report down over a misspelling is
the worse failure. The ladder is three `chat_ids=` overrides in one job,
which is why `tests/unit/test_alert_recipients.py` expects three and names
them.

**Written for a reader who is not an analyst** (owner's brief, 2026-09-07):
a `<blockquote>` summary in three sentences — the verdict in words ("an
ordinary week", linking to a `<tg-reference>` footnote that holds z and σ, so
the jargon is one tap away and nowhere else), revenue against last week / the
12-week average / last year, then the one sentence that says why with the
lever in bold ("there were fewer orders, and the average check barely
moved"). Bold, never `<mark>`, whose highlight is invisible in the dark
theme. Every headline number sits **beside last week's** — "336 against 433"
is understood by everyone, "▼ 22.4%" by fewer. A collapsed "how to read this
report" is two `<tg-math>` formulas and four lines; the LaTeX is composed in
code from translated words, because braces in the i18n table read as
placeholders.

**Four pictures, drawn with Pillow** (`core/weekly_report_image.py`): the
card, seven grouped bars by day (this week against the *same weekday* a week
earlier, orders under each day), a waterfall (last week → order effect →
basket effect → this week, which closes exactly because the decomposition is
an identity) and one bar per channel (this week filled, last week outlined,
share and change beside). They come from `gold_daily_revenue` via
`fetch_daily`/`fetch_channels` on `WeeklyReport.days/previous_days/channels`;
empty lists render nothing. A chart replaces the table it stands for, or
folds it into a `<details>`. Shares were block-glyph bars in a table once —
Telegram sets table text in the reader's theme colour, so they were
monochrome by construction, and colour now lives only in pictures. Pictures
are rendered **once per language**, not per reader: their labels are
translated, their numbers are not.

**Everything drawn is in the brand's colours.** `core/brand.py` holds the
palette from the brand book (p. 13: bordeaux `#821532`, lime `#dcdf5d`,
off-white `#f5f4eb`, pink `#f7c9df`, plus beige `#e3d4d2` and plum
`#922146`), its contrast rules (p. 14: lime is never text on the light
canvas) and its type (p. 15/46: Libre Franklin for headings in upper case and
body, Instrument Serif for accent headings; left or centre aligned, never
right). The card is the brand's hero surface — bordeaux with a lime chip and
pink labels — and the charts sit on the off-white canvas. There is no red and
no green in the palette, so the arrow carries the sign and the colour carries
the brand. The flower and wordmark are greyscale masks in `assets/brand/`,
tinted at draw time. **Both images carry the fonts and the marks** — `core/`
travels into each, renderers included, so both COPY `assets/` and both apt
`fonts-dejavu-core`; the bot had neither until 2026-09-08 and nothing said
so. DejaVu is a dependency there, not decoration: it is the fallback face
for the arrows, and with the brand faces present but DejaVu absent the
arrows become empty boxes. That case now logs a warning once and still
draws, and `tests/unit/test_brand_fonts.py` parses both Dockerfiles so the
two cannot drift. `brand_font(role)`
finds the brand faces in `assets/fonts/`, where both now ship with their OFL
licences: Libre Franklin as Google Fonts' single **variable** file, so a
weight is an axis and not a second path — `_face()` sets Medium for body and
Bold for headings, and both loaders go through it, because calling
`truetype` directly gave every "bold" chart label the default Regular
instance. The renderers still fall back to DejaVu when the files are absent.

**Neither brand face covers everything, so the drawing is run-based.** Libre
Franklin has Latin, Cyrillic, digits and ₴ but not the arrows `▼▲`;
Instrument Serif is Latin and digits alone, which is why the headline number
is set in it and the ₴ beside it is not. Pillow has no font fallback and
draws a missing glyph as `.notdef` in silence, so `_text`/`_len` split a
string on `brand.FALLBACK_CHARS` and draw those characters from DejaVu at
the same size; where DejaVu *is* the primary face the run is the same file
and the output is identical, which is why it is unconditional rather than a
branch. `tests/unit/test_brand_fonts.py` reads the shipped files and fails
if any character a picture draws lands in a face without its glyph. The brand book itself
is outside the repo; see the memory note `reference_brand_book`.

**The shop bot's voice rules apply to what the report says**, where they
translate: one emoji per screen and it is a pointer (the verdict's ✅/🚀/⚠️,
never the heading), no long dash inside a sentence, headings in upper case.
Pinned in `tests/unit/test_rich_report.py`, which also pins every tag the
report may use — anything new goes through the "Rich HTML style" section of
the Bot API docs first.

The card (`core/weekly_report_image.py`) carries revenue against the week
before, then orders, basket and the new/repeat split. Nothing else — what the
message already carries stays in the message. Pillow only, no matplotlib,
drawn at ~2× display size because Telegram re-encodes photos as JPEG. It needs
`fonts-dejavu-core` in the image (`Dockerfile.web`): `python:3.14-slim` ships
no fonts, and DejaVu is the one carrying both Cyrillic and ₴. No font, a
caption over Telegram's 1 024, or any render failure costs the picture and
nothing else — the text still goes out.

Preview any of it on a real phone with `scripts/weekly_report_preview.py`,
which honours the kill switch and writes nothing to the send ledger. It reads
Postgres through the job's own readers (`build_report` and its `fetch_*`, or
the traffic report's), refuses without `KS_PG_DSN` (the switches
`KS_READ_WEEKLY` and `KS_READ_TRAFFIC` are not read since S14-07 and S14-05),
and hands them a store that refuses to connect, so it opens no DuckDB file (it
read a DuckDB backup until S14-03).
`--fixture` renders the 31.08–06.09.2026 week from Gold rows copied out of
Postgres, and reads nothing.

**The instance signature is admins-only** (owner's decision, 2026-09-07).
`· prod-vps` answers an operator's question and only an admin can act on the
answer; the weekly report and the milestone broadcast reach every approved
user through the same transports, and to them it is a stray line under a
sales figure. `sign_for(text, chat_id)` and `sign_html_for` decide per
recipient inside the transports, so a business message and an alert share one
call and the sender chooses nothing. The caption budget is still measured
against the signed form: one verdict per send, never a picture for the admins
and text for everyone else.

### The other weekly message: where the orders came from

`core/traffic_report.py`, job `traffic_report`, daily 09:45 Kyiv. The sales
report answers "how much"; this answers "from where", and they are two
messages on purpose — burying attribution under a revenue headline is
attribution not being read.

**It reads through the repository the tab reads**, `get_traffic_analytics`
and `get_traffic_utm_campaigns`, with the tab's own `sales_type="retail"`.
Same question, same answer: a message that disagreed with the screen would
cost more trust than it delivers. Retail leaves the offline store out (its
own sales type since 2026-11-15), so the message never carries its
`offline_store` platform.

**No spend, no ROAS** (owner's call, 2026-09-08). The tab has a ROAS block,
but ad spend is not in KeyCRM and is typed in by hand, so a weekly figure
built on it would be as fresh as somebody remembered to be.

**Attribution quality is a headline, not a footnote.** Every share in the
message is a share of what could be attributed, so the orders that could not
be are what says whether the rest is worth reading. The summary's second
sentence is that share — `named_pct`, the orders whose **campaign** this
system can name, which is the `paid` bucket and only it, because a campaign
comes from `utm_campaign` and everything else is placed by inference. It is
stated **every week rather than above a threshold**, always beside what it was
the week before: a share that doubled matters more than the share itself, and
a threshold would have said nothing on the week it moved from 13% to 21%.
There is no `UNATTRIBUTED_WARN_PCT`; an earlier draft of this section named
one and it was never built.

**Orders with no attribution at all is a deferral, not a finding.** The UTM
rows land behind the orders, so a week whose attribution has not arrived
looks exactly like a week where nothing came from anywhere. It reports
`no_attribution` and tries again tomorrow.

**Admins, plus a named list.** "Everyone who can see the traffic tab" was the
obvious audience and the wrong one: measured 2026-09-08, seventeen of the
eighteen approved dashboard accounts hold that tab, because it is in the
default set for both `viewer` and `editor`. Narrowing later is a change of one
list; widening after a wrong number went out is not. Dashboard accounts are
reachable in any case — `app.dashboard_users.user_id` **is** the Telegram id,
since the dashboard signs in through Telegram.

So the widening is **written down rather than derived**:
`KS_TRAFFIC_REPORT_RECIPIENTS` is a comma-separated list of Telegram ids,
added to the admins by `audience()`, **empty by default** — nobody is put on a
weekly message to their phone by a code path that guessed. A curator can be
added without a deploy, and the choice stays a sentence somebody typed. A
malformed entry is dropped with a warning rather than raising: one bad
character must not cost everybody else their report. Language follows the
system rule with nothing to configure — Ukrainian unless the reader is an
admin or has chosen otherwise in the bot — so the send splits per language,
not per reader.

**`KS_TRAFFIC_REPORT_FIRST_WEEK`** names the earliest week the report may
deliver, as the Monday that week starts on, inclusive. A report that ships
mid-week finds last week complete and unsent and delivers it the next
morning — a week that ended before the report existed, arriving on a day
nobody expects a weekly message. The ledger cannot express "skip this one":
it records deliveries, marking that week delivered would be a lie in the one
table that answers whether a week went out, and backdating it was not
available anyway while DuckDB was held open by the running process (the
ledger is Postgres's since chain 11b). Checked
**before** the ledger, because nothing about that week changes by tomorrow,
and skipping a week does **not** record it as sent — the guard defers, it
does not consume. Unset means no floor, which is right for a report already
running; this exists for the first week of a new one. Set to `2026-09-07` in
production, so the first delivery is Monday 2026-09-14.

This was the **only** `chat_ids` override in the repository that can widen an
audience rather than narrow one until the Monday question about promotions
(revision 0039) joined it on the same terms — `KS_PROMO_ASK_RECIPIENTS`, a
list a human typed, empty by default — and then the store report
(`KS_STORE_REPORT_RECIPIENTS`, below); `tests/unit/test_alert_recipients.py`
names all three at the site of the guard.

Same shape as the sales report otherwise: last complete Monday–Sunday week, a
daily tick against its own ledger (`traffic_report_sends` — its own table,
because `weekly_report_sends.sales_type` means a sales type and "traffic" is
not one), the rich form with plain text under it, campaigns ranked by hryvnia
moved rather than by percent, and one picture — the sales report's channel
chart fed platform totals, so the two reports do not grow two visual
languages for one idea.

### The third weekly message: the offline store

`core/store_report.py`, job `store_report`, daily 10:00 Kyiv. The sales
report is the online shop's (`retail`); the store (KeyCRM source 7, sales
type `offline`) was in no weekly message. Its first weeks showed which
numbers move it, and the report carries those rather than the online
report's (owner's decision, 2026-12-07):

- **The receipt**: revenue, receipts, the average receipt, **items per
  receipt** and the **share of one-item receipts**, beside the week before.
  The products most often bought alone (two receipts or more) are listed
  open, the week's best sellers under a fold.
- **A phone on the receipt** (`buyer_id` present): a receipt without a buyer
  cannot be written to again, so the share is a habit at the till.
- **New and returning are people**: Silver's `is_new_customer`, and a buyer
  whose first paid day in the store came before the receipt's day.
- **Margin at today's purchase price**, as /margin takes it (one price per
  SKU, `MAX(purchased_price)`), on what was paid: each order's costed lines
  carry their share of its paid total, so a receipt's discount lowers the
  margin. Lines without a purchase price are left out of it.
- **By day and by time of day** (`HOUR_BLOCKS`: before 12, 12–16, 16–19,
  19 and later, in Kyiv), because that is how shifts are set.

**A free order is not a receipt.** Goods out and nothing paid would be a ₴0
receipt with several items and move every average. It is a certificate
redeemed (its money counted when it was sold, the owner's 2026-11-14 rule
for retail) or goods given away, and nothing in the data tells the two
apart, so the line of its own says both (how many, the goods' value) and
nothing else counts them. A gift certificate's own line is left out of the
two product lists — it is money, sold alone by nature — and its receipt
counts everywhere else.

**It looks like the sales report, because the owner said the first one did
not** (2026-12-07). Same order, same tags, same pictures:
- the card;
- three sentences in a blockquote: the verdict and revenue, then why it
  moved, with the lever in bold;
- the numbers beside last week's;
- why revenue moved;
- by day;
- then the store's own: by time of day and the two product lists;
- how to read it, and the dashboard button.

The card is the sales report's card (`_draw_header`, `_draw_headline`,
`_stat_cell`, `_draw_marks`), with receipts, the average receipt and items
per receipt in its three cells. The waterfall and the days chart are the
sales report's renderers, handed the store's week through
`core.store_report.weekly_view` (receipts for orders); the waterfall takes
`words` so it says "receipts". The hours chart is the days chart's
`render_grouped_bars`. All of it lives in `core/store_report_image.py`, and
none of it draws on its own.

The verdict (z against the store's own weeks, `fetch_weekly_series`) appears
once there are six of them, as in the sales report.

The job is the sales report's: the last complete Monday–Sunday week, a daily
tick, the readiness gate on Gold, a refused read deferring to tomorrow, and
the same ladder — the rich form, then the card with the plain report as its
caption, then plain text. It obeys the same rollback switch,
`KS_WEEKLY_REPORT_RICH=0`. **Its ledger is the sales report's**,
`weekly_report_sends` under sales type `offline` — the table is keyed by
sales type and the store is one, so no revision and no shared row with
`retail`. A week with no receipts is neither sent nor recorded.

**The audience is the traffic report's rule**: the admins and
`KS_STORE_REPORT_RECIPIENTS`, a comma-separated list of Telegram ids a human
typed, empty by default. The store's director is the obvious reader, and
adding them is a line in `.env`, never derived from dashboard permissions.
Language as everywhere: Ukrainian unless the reader is an admin or chose
otherwise.

### The conversation must always be re-enterable
`/report`, `/search` and `/settings` — and the reply-keyboard buttons standing
in for them — are ConversationHandler **entry points**, and entry points are
only checked for users who are *not* already in a conversation. With
`allow_reentry=False` (the default), picking a report type and walking away
parked the user in `SELECTING_DATE_RANGE`, whose handlers are all
`CallbackQueryHandler`s: a text button matched nothing, no entry point could
fire, and "⚙️ Settings" reached nothing at all until `/cancel`. "ℹ️ Help" and
"📈 Dashboard" kept working the whole time because they are registered outside
the conversation — which is why it presented as one broken button.

`allow_reentry=True` and `conversation_timeout` are both set now. Do not remove
either; `tests/unit/test_conversation_reentry.py` pins them.

### Languages
`core/i18n.py` holds every translated string for three languages (en/uk/ru) in
one dict — no gettext, no extraction step, no .po files to drift. A missing key
or language falls back to English rather than raising: one odd line in a
delivered report beats no report. A test asserts every key carries every
language *and* the same `{placeholders}`, which is the failure a hand-written
table actually invites.

Dates are rendered numerically (`18.05 – 24.05.2026`) on purpose. Ukrainian and
Russian month names inflect — a date takes the genitive — so a table of
nominative month names is a table of wrong ones.

**Default: Ukrainian for everyone, English for admins** — one function,
`core/bot_prefs.default_language_for`. A stored choice overrides it for good,
in the interface and in the report alike. Telegram's `language_code` is
deliberately not consulted: the default is a decision about this company, not
about a phone's locale.

The choice lives in `user_preferences.language` in the bot's store, set from
the bot's settings screen. The weekly report runs in the **web** container and
reads it through `core/bot_prefs.py`, which asks the bot store port
(`get_bot_store()`, the same `KS_BOT_STORE` engine the bot writes) — never the
SQLite file directly. It did open `data/bot.db` until 2026-09-06, which was a
frozen copy from the day the bot moved to Postgres: revoked users kept
receiving the report and newly approved ones never did. An unreachable store
means one thing there: fall back to the admins and the default language, and
the report still goes. The job renders once per distinct language, not once
per reader.

**Everything user-facing is translated**: the weekly report and its card, and
the whole bot — `/start`, `/help`, the report builder and its date picker,
search, settings, the access-request flow and the admin panel. Handlers resolve
the reader's language at the point of use with `_lang(update)` rather than
threading a parameter through forty signatures.

**Reply-keyboard labels and their matchers come from the same table.** Telegram
sends a tap back as plain text, so `bot/main.py` builds each `MessageHandler`
filter with `button_filter(key)` over `all_translations(key)`. Never write one
of those labels into a regex by hand — a mismatch is a button that dies in
silence, which happened once over a single U+FE0F. A test draws the keyboard in
every language and feeds each label back through the handlers.

Month names exist in the table (`month.1`…`month.12`) for **standalone labels
only** — picker buttons, which are nominative. Dates stay numeric, because a
month after a day number takes the genitive in both Slavic languages.

**No flags in the language picker.** This is a Ukrainian company; a Russian
flag in its internal tooling is not a neutral act. Languages have names.

### Anything that accumulates declares its bound in the same change

Six separate things on this host grew without a limit and were each found by a
watchdog rather than declared at creation: the WAL archive (nine days of
segments with no base backup to replay them onto), anonymous Docker volumes
(173, from `docker rm` without `-v`), journald (3.9 GB, no `SystemMaxUse`),
pulled images (189 of one repo, one in use), the build cache, and `/var/log/btmp`
(397 MB of failed logins, still unbounded).

None was a bug in logic. The bound is simply never the job of the change that
creates the thing — you add `pg-receivewal` thinking about RPO, you tag images
`sha-<commit>` thinking about traceability — so it becomes somebody's later
problem, and "later" is a page at 03:00.

**Bind the bound where the thing is created.** `docker rm -v` in the gate that
starts the container; `--max-used-space` in the gate that fills the cache;
retention inside `pg_basebackup.sh`, which is also the only moment a WAL
deletion is provably safe. A cron that sweeps somebody else's mess is the
version of this that rots, because the sweeper does not know what the creator
meant to keep.

**Age is never the retention key here.** It is always tempting and it has been
wrong every time: deleting WAL older than N days removes segments a retained
base backup still needs; `docker volume prune` takes named volumes; old
`rollback-step03` is the tag you want most. Anchor retention to something that
means something — the oldest base backup's START WAL, what is running, a count
per repository — never to a date. The diagnostic agent recommended the age
form twice in one week and both would have destroyed a recovery point.

**A bound written into one script is not written into its siblings.**
`gate_with_stores.sh` got `docker rm -v` on 2026-09-09 and the test pinning it
named that file. `quick_gate.sh` runs the same `postgres:17.2-alpine`, removes
it the same way, and runs far more often — it kept leaking one 49 MB volume per
invocation for five days behind a green suite, and the diagnostic agent found
it on 2026-09-14 (65 dangling volumes, 3.52 GB) before the test did. The guard
now walks `deploy/`, `scripts/` and `.github/workflows/` instead of naming a
file, which is the same lesson as the mirror-spec guard: **a guard that names
its subjects only ever guards the ones you were already thinking about.**

The rule it enforces is flat because `-v` is safe everywhere: it removes
**only** anonymous volumes, so a named volume and a bind mount are untouched.
A script that mounts its own directory over the image's `VOLUME` — the PITR
drill, the weekly compact — loses nothing by carrying the flag and gains the
bound the day somebody drops the mount. An exception list here would be a list
of the places the next leak is allowed to appear.

**A one-off cleanup of something that rebounds manufactures the next alert.**
The disk watchdog differences at a fixed 168h lag, so emptying a cache that
returns to its natural size reads as growth a week later. The WARN standing on
2026-09-13 was made by a `docker builder prune` on 09-09, not by anything new.
Cap what rebounds; only delete what stays deleted.

### How a failure reaches a human
- **`KS_ALERTS_DISABLED=1` глушит весь исходящий Telegram** (алерты, дайджест,
  watchdog'и, недельный отчёт, хендлерные уведомления, host-cron скрипты) —
  рубильник dev-инстансов: ноутбук на копии прод-бэкапа дважды слал админам
  «прод»-тревоги о самом себе. Прод не ставит переменную; локальный .env —
  ставит. Подавление тотально и громко. До 29.08 у заявления «весь» было
  пять дыр (memory monitor, два хендлера, четыре shell-скрипта) — закрыты
  шагами 00 и 07 переработки алертов; shell читает рубильник из .env через
  `deploy/notify.sh`.
- **Третья рука сверки** — `reconciliation_ch` (внутри `dq_reconciliation`):
  клик против того же снапшота KeyCRM, ноль лишних вызовов API. Шапочное
  зерно (silver без позиций), вотермарочное исключение считается в PG bronze
  (у клика нет `updated_at` — без этого ~1 400 force-переписанных в 05:15
  заказов были бы фантомами), копия старше 3 ч гейтится
  (`ch_reconcile_pending`), а не обвиняется — и пишется прогоном без
  вердикта (`error_message`), не успехом: до ревью OD-08 такой прогон
  сбрасывал возраст слоя, и лежащий ClickHouse пейджился не больше одного
  раза.
- **Агент-диагност** (трек Б): доставленный свежий инцидент кладёт задачу в
  `data/alert-tasks/pending/` (sticky 1777 — пишут контейнеры, дренит root);
  systemd path-unit на хосте запускает headless `claude -p` с ранбуком
  семейства (`deploy/agent/runbooks/`), инструменты — только чтение (docker
  logs, psql под SELECT-only ролью `ks_readonly` через local trust, curl,
  df/du/stats/free); бюджет 10/день, таймаут 5 мин. Диагноз — вторым
  сообщением через `deploy/notify.sh` и целиком в журнал
  (`event_type='diagnosed'`). Логи для агента — недоверенные данные; граница
  — allowlist, не промпт. bucket-less эмиттеры зовут его через
  `raise_alert(spool_as=...)`.
- **Память — по контейнерам**: ключи `memory:web:*` и `memory:bot:*` (лимиты
  7g и 512m — один ключ врал бы, чей cgroup голодает); кулдауны WARN 24ч /
  CRITICAL 6ч — задокументированное pre-OOM исключение из суточного
  затухания Gate; OOM не троттлится никогда и спулится агенту с
  `conditions=[]`.
- **Формат сообщения — три строки, английский**: человеческие слова +
  главное число (`Mirror check: rows differ between copies
  (mirror_row_values) — 891`), ≤3 деталей, одно «→» с однострочным
  императивом (REMEDIATION). Обоснования — здесь, описания — в журнале,
  возрасты — в /api/health, деталь приносит агент вторым сообщением.
  Правка владельца 30.08; «коротко» ≠ «по-русски» — язык шаблонов не
  менять без явной просьбы.
- **Получатели алертов — только админы**, запинено
  `tests/unit/test_alert_recipients.py`: chat_ids-override есть у двух
  отчётов и у вопроса об акциях; алерт-модулям запрещён импорт списка
  пользователей. Бизнес-исключения: недельный отчёт продаж и веха-рассылка.
  С 08.09 к ним добавился **отчёт по трафику**, чей override *расширяет*
  аудиторию: `KS_TRAFFIC_REPORT_RECIPIENTS` — явный список Telegram-id
  поверх админов, пустой по умолчанию, применяется одной функцией
  `core.traffic_report.audience`. С 19.11 так же расширяет **вопрос об
  акциях по понедельникам** (`KS_PROMO_ASK_RECIPIENTS`,
  `core.promo_asks.audience`, ревизия 0039). Правило не «нельзя расширять»,
  а «нельзя расширять молча»: список пишет человек, а не выводит код из прав
  на вкладку. С 10.12.2026 одно исключение *сужает*: проверки покупки на
  сайте (`core/checkout_watch.py`) пишут только `KS_CHECKOUT_ALERT_RECIPIENTS`,
  мимо Gate, эскалатора и журнала: одному из админов технические алерты
  приходить не должны (правило владельца).
- **Антишум**: health_*-блип канарейки ждёт второго зонда (`defer_flaky` —
  ежедневная 4.5-мин UTM-заморозка 05:15 и пересоздания при деплоях);
  «🫀» офсайта — еженедельно по пн; test:/deploy-test: бакеты не вызывают
  агента.
- **Агент-диагност**: см. блок выше; ранбуки знают, что «→»-строка — наш
  шаблон, не инъекция.
- **Условия и жизненный цикл**: словарь — `core/alerting.py` (REGISTRY,
  ~105 ключей, condition/event, exact-match; тест полноты вычисляет
  эмиттируемое множество из AST). Политика — AlertGate: громкий час (30 мин),
  затем суточное напоминание со стажем; кулдаун платится только доставкой;
  час тишины = новый инцидент. Журнал — `app.alert_series`/`alert_events`
  (ревизия 0012, доступ МИМО require_revision, fire-and-forget ≤1с, повторы
  счётчиком). Resolved — `resolve_group` на здоровом проходе эмиттера,
  только после доставленного fired. Эскалатор — в боте на тике канарейки:
  горящее+неузаконенное 6ч → один повтор за цикл, стоит при мёртвом web.
  Хвост дайджеста — из журнала; дельта находок осталась на
  data_quality_issues. Канарейка с шага 07 тоже на Gate (CanaryState умер).
- **Alert throttle** keys on the *condition* (`warehouse:validation_retrying`,
  `dq:{layer}:{severity}:{checks}`, `canary:{failing keys}`), never on message
  text — the validator embeds live checksums, so 3 119 failures once produced
  404 "identical" messages.
- **Daily digest** (`dq_digest`) is the only route by which WARN findings reach
  anyone. INFO findings ride along but never summon a digest on their own.
  **A finding that changes severity changes its name.** "News" is decided per
  non-INFO finding by its count against the same name's in the last delivered
  digest's run (`_delta_note`); severity is not compared, so a finding that
  moved from INFO to WARN under one name with one count reads "=" and arrives
  silently. Since 2026-11-14 three findings are INFO while they say nothing to
  act on, each with its WARN under a name of its own:
  `capture_unstarted:<table>` → `capture_stalled:<table>`,
  `ga4_backfill_incomplete` → `ga4_backlog_at_risk` (see "The analysts'
  captures"); and `pg_headline_vs_line_items`, INFO with no WARN, explained by
  the owner's decision (see "What the warehouse validation can and cannot
  see"). `tests/unit/test_dq_digest_owner_noise.py` replays that morning.
- **Run-age watchdog**: `/api/health` publishes the age of the last successful
  run per layer, keyed on `error_message IS NULL` — a failed run writes a row
  too, so row-existence alone reads green. `bot/canary.py` judges it from the
  *other* container every 15 min: 12 h for integrity,
  30 h for mirror_landing (30 h for reconciliation, DuckDB's arm, until step
  14's S14-12 deleted it with its layer), and since DN-21 30 h for
  reconciliation_pg — the Postgres half of the 05:30 job, and the comparison
  against KeyCRM meant to outlive DuckDB, which it does: the DuckDB extraction
  it once waited on went with DuckDB's arm in S14-12, and its runs are
  journalled in Postgres (chain 9). A missing block or a layer that never
  succeeded both count as failures. `reconciliation_ch` joins them at 30 h
  since OD-08 (a) (2026-09-30), which made ClickHouse required: same job, and
  a web without `KS_CH_URL` never writes it and pages
  `dq_never:reconciliation_ch`. A copy too old to reconcile (over 3 h)
  is gated, and written with `error_message` beside its `ch_reconcile_pending`:
  it compared nothing, so it moves no age. Written as a success, as it was
  until the OD-08 review, it reset the age every morning ClickHouse stayed
  down, and the page was announced resolved with ClickHouse still down. The
  history that watch rests on is `deploy/daily_soak/22_reconciliation_ch_history.sql`,
  DN-21's bar for `reconciliation_pg` (20) applied to this arm, read the way
  the canary now reads it. `rust_shadow`, the night's verdict on ClickHouse's
  copy, joined them at 30 h with К1's last step (2026-12), when the 07:30 job
  stopped comparing that copy: a night that compared nothing carries
  `error_message` too, so it moves no age. `landing_values` followed at 30 h
  after its first clean nights. The same for `integrity` since O10 (a)+(c)
  (2026-11-11): a run in which every Postgres twin and the chain invariants
  filed only their `*_unwatched` findings is journalled with `error_message`
  and moves no age (`scheduler.blind_integrity_run`), while the scan's own
  CRITICALs still page, and a blindness finding is news in every 09:00 digest
  it stands in (`data_quality.blindness_names`), not only on the weekly beat.
- **The revenue chart's own service is asked directly.** `ks-rust-api` answers
  `/api/revenue/trend` and nobody stands behind it, so web's `/api/health` says
  healthy while the chart is down. On every tick the canary asks the service's
  `/readyz` and `/stats` at `KS_RUST_API_URL` (`bot/canary.py`, "The revenue
  chart's own service"): `trend_service_down` is CRITICAL, asked twice 20 s
  apart and then waiting for a second tick (`defer_flaky`), so a deploy's
  restart is no page; `trend_requests_refused` (one refused request in the last
  half hour is enough, as for `read_refused`), `trend_service_older_than_schema`
  (over an hour) and `trend_service_unwatched` are WARN. Each resolves by
  itself, and a tick that could not ask resolves nothing. While Python answered
  for a dead service the integrity job filed `rust_pilot_*` into the digest;
  those names are retired and not reused.
- **Every message is signed with `KS_INSTANCE`** (default `gethostname()`,
  `prod-vps` in compose on both services). Applied by the two HTTP transports
  and by the bot's Application path — three call sites, so nothing that merely
  *builds* a message has to remember — and idempotent, so the bot's fallback
  to HTTP cannot sign twice. Plain text, no markup: HTML and Markdown both
  ride this channel and a transport cannot know which. The photo caption is
  signed **before** the 1 024-char check, or the signature would silently cost
  the weekly card its picture.
- **A CRITICAL names its lever.** `REMEDIATION` in `core/data_quality.py` maps
  check name → what to do, matched by **longest prefix** because half the
  names are generated (`fk_orphan_*`, `freshness_*`). The canary, the disk
  watchdog and the three warehouse-validation alerts carry theirs inline.
  Anything unlisted gets an anchor to this section — which is the signal to
  add one.
- **The alert says what the machine already tried**, and still never triggers
  a repair. `machine_attempts_note()` reads the ClickHouse archive's heal
  ledger (24 h window; the buyers' ids-diff was the other until step 14's
  S14-13 deleted it) and is *passed into* `format_alert_message`, which is
  pure: the `pg_order_utm_*` findings carry the Postgres parser's lever line,
  the one `KS_UTM_PARSE=postgres` picked (`REMEDIATION_UTM_PARSED_IN_POSTGRES`)
  until step 14's S14-15 removed the mode and the swap.
- **Mirror freshness**: `/api/health` publishes `mirrors` — `last_ok_at` age,
  `failures_since_ok` and a boolean `failing` for `bronze.orders`. The error
  *text* is deliberately not published; this endpoint is public and the text
  is a driver exception. Both numbers are needed: `mirror_orders` refuses to
  move the watermark when there was nothing to ship, so age alone cannot tell
  a quiet night from a dead mirror — measured, the orders watermark stands
  still from ~01:00 Kyiv to the 05:15 status refresh and again to ~07:00, so
  the canary's limit is **8 h**, not the hour first sketched. What makes 8 h
  affordable is `failures_since_ok`, which catches an actively failing mirror
  on the next sync tick. ClickHouse rows are **not** watched — that store's
  daily window of silence was accepted when step 4 shipped.
- **The suite is hermetic against the kill switch**: `tests/conftest.py`
  assigns `KS_ALERTS_DISABLED=0` (assigns, never pops — `load_dotenv` only
  declines to overwrite a name that is *present*). What stops tests reaching
  Telegram is the autouse fixture, never that variable.

### Postgres against KeyCRM — the other half of the criterion
**Since step 14's S14-12 the job compares Postgres and ClickHouse only**:
DuckDB's arm (`reconciliation_io.duckdb_orders_in_window`, layer
`reconciliation`), standing down since chain 3's flip, is deleted, and
`MISSING_IN_DK`, `STATUS_DRIFT` and `VALUE_MISMATCH` in the Postgres arm's
verdict are what the job re-fetches by id. Since the owner's decision O3 (a)
(2026-11-11) the snapshot carries each order's expenses, and the Postgres arm
compares their count and sum with `bronze.expenses`, to the kopeck, as
`VALUE_MISMATCH` (WARN — a cost moves no revenue) on `n_expenses` and
`expense_amount`; an order fetched without the key is not compared. Both sides
count only what chain 3 stores, through the writer's own
`pg_orders_write.stored_expenses`: an entry it drops (no id) or refuses
(`expense_refusal`) is not counted from KeyCRM, and a stored row whose id
KeyCRM lists but the chain refuses is not counted from Postgres, because a
re-fetch keeps that row as it is. An order the chain refuses whole
(`pg_orders_write.payload_refusal`: the parse, its header or a line item) is
not compared for its expenses at all, since its listing deletes nothing. An
amount is the number asyncpg sends, rounded as `NUMERIC(12,2)` rounds it: a
float by its binary value, so 2.675 is stored as 2.67, and text as written,
so "2.675" is 2.68. An order whose expenses differ is re-fetched
last in the same batch, and its write deletes what KeyCRM no longer lists
(O2 (a)); since revision 0036 what that delete removes is kept in
`app.expense_deletions` (see "The analysts' captures").

**The discount, since revision 0038** (compared from 2026-11-19, once the
backfill had landed every stored order's figures, none NULL). Nothing else
watches it: `app.order_versions` compares none of its eleven columns. The
Postgres arm compares three figures per order with KeyCRM's own fields,
exactly, as `VALUE_MISMATCH` (WARN — a discount moves no revenue):
`products_total` and `total_discount` from the header, and `line_discount`,
the lines' discount in money — each line's `total_discount` (per unit) times
its `quantity`, summed, NULL when any line's is NULL
(`reconciliation_io.postgres_discounts_of` and `keycrm_discount_facts`). The
line figure is there because the header's cannot stand in for it: the 05:15
refresh rewrites headers only, and an image below 0038 rewrites an order's
lines without the discount columns (NULL) while its header upsert keeps the
header's. KeyCRM's side goes through chain 3's own parse, so `_discount`'s
rounding (to the column's scale, half away from zero) and its NULL for a
figure the column cannot hold are on both sides. A figure the payload does not
carry is not compared, nor an order the chain refuses whole. Not compared: how
a discount was entered — the order's `discount_amount`, `discount_percent` and
`discount_data`, a line's `price`, percent, typed amount, loyalty and
individual figures. Every writer lands them with the money, from the same
payload, so a store that lost them lost the money too, and five of them are
not in KeyCRM's published API spec. Nor `products_total - total_discount =
grand_total`: KeyCRM breaks it on 81 of 50 723 orders, and a gift certificate's
redemption is an order discount there. `GET /order` and `GET /order/{id}`
return the same `OrderWithIncludes` in that spec, so the re-fetch brings what
the snapshot compared. An order whose discount differs is re-fetched with the
expenses, after every missing order and drift (`reconciliation_io.REPAIRED_LAST`);
its write puts KeyCRM's figures on the header and on every line, and archives
no version. History below.

Reconciliation A proves the two stores agree with each other. That is not the
same as being right: two copies can agree perfectly and both disagree with the
source. So step 05 closes on **two** things — zero differences between the
stores *and* a reconciliation against KeyCRM.

`dq_reconciliation` now compares the KeyCRM snapshot it already fetched against
**both** stores and writes two runs: layer `reconciliation` (DuckDB) and layer
`reconciliation_pg` (Postgres). **No extra API calls** — the fetch is the
expensive part and it has already happened, and comparing both stores to the
identical snapshot is what makes the two verdicts comparable at all.

Separate layers, not extra findings on one: a single layer would give the two
comparisons one age between them, and a Postgres half that stopped running
would hide behind a fresh DuckDB one.

**No repair path on the Postgres side.** The DuckDB layer re-fetches orders it
is missing, because a delta sync keyed on `updated_at` can never reach an order
it does not hold. Postgres has a different answer to the same problem — the
backfill — and re-fetching from KeyCRM there would repair the wrong store.

Gated on `backfilled_at`, like Reconciliation A and for the same reason.

`core.reconciliation_io.postgres_orders_in_window` is a deliberate
transliteration of the DuckDB extractor, not a rewrite — same columns, window,
source filter, watermark and exclusions. Verified over the production
catalogue: **44 352 orders across a 900-day window, 0 only on either side, 0
differing**, and the per-order facts compare `==` outright. `AT TIME ZONE
'Europe/Kyiv'` means the same thing in both engines, which matters because
1 007 orders have a Kyiv date different from their UTC one.

**The rollups still do not compare equal, and must not be made to.** With
identical per-order facts, the two databases return rows in different orders
and float addition is not associative: the largest observed gap is **2.1e-09**
on a ₴1 834 807.24 cell. The tolerance in `classify_discrepancies` is
load-bearing here — exact equality would buy a daily discrepancy of two
nanohryvnia.

### Gold in Postgres, and why it is not the same table

`gold.daily_revenue` (revision 0007) is the second thing Postgres *derives*
rather than receives. `core/pg_gold.py` writes it from `silver.orders`, in the
same call that rebuilds Silver and immediately after it — one floor, one tick,
so Gold can never aggregate a Silver the next statement is about to replace.
`DELETE` then one `INSERT`, in one transaction, under `SET LOCAL lock_timeout
= '5s'`, for `pg_silver`'s reasons — and Silver is the same shape: one `INSERT`
of `silver_recompute_ctes`, where it was an INSERT and a full-table pass-2
UPDATE. Both tables were cleared with `TRUNCATE` until the review's A23
(2026-11), and every read of them waited for the rebuild; a `DELETE` blocks
no reader, and a conflicting lock costs one failed, journalled run that the
next tick retries. The price, a dead version of every row for autovacuum, was
measured first: at production's pace (the 600-second floor) both tables
settle under twice a fresh build; back to back, which only forced refreshes
can do, they grow until vacuum catches up.

**The measures are shared; the shape is not.** The eight aggregates live in
`GOLD_MEASURES` (`core/warehouse_sql.py`) and are rendered verbatim into the
Postgres projection, ClickHouse's derivation and DuckDB's
`GOLD_REVENUE_SELECT_SQL` — rule 1, with a test per expression. They lived in
`core/duckdb_store.py`, beside Silver's projection, until step 14's S14-01:
every Postgres derivation tick imported the DuckDB store, and with it the
`duckdb` driver and pandas, to render a string. Both moved, unchanged
(`core/warehouse_sql.py`; the old names are re-exported for one release), and
`tests/unit/test_warehouse_sql.py` holds every Postgres and ClickHouse
rendering to the bytes 57fd7c22 produced. What does not transfer is DuckDB's
channel columns:
`instagram_revenue` and its five siblings can only name a channel somebody
wrote a column for. Source 5 (Виставка) arrived with #101 and is
**₴266,059.00 across 177 orders** that sits in `revenue` and in none of the
three columns; all of it in the `exhibition` rows, whose channel columns are
empty while their revenue is not. Postgres carries `source_id` as a dimension
instead — the grain `gold_daily_products` has had all along.

**The table holds both grains, and the roll-up is not redundancy.** Three
measures are `COUNT(DISTINCT buyer_id)` and distinct counts do not add up:
folding the per-source rows overstates `unique_customers` in 29 of 2,107
production cells, `new_customers` in 12, `returning_customers` in 17 — each by
one buyer who used two channels in a day. The criterion is zero, so an
approximation is not available, and the read switch cannot serve those columns
from the fine rows either. `GROUP BY GROUPING SETS` computes both grains in one
pass over one snapshot; `source_id IS NULL` is the roll-up. ClickHouse will
answer this with `AggregateFunction(uniqExact)` at step 06 — PostgreSQL has no
equivalent, and this is its answer.

An inactive source still gets a row, and it is all zeroes: every measure
filters `is_active_source`, so Opencart's 2,470 orders and ₴5.8M gross produce
zeros. That is `is_active_source` written out, and DuckDB already does the same
one grain up.

**`reconcile_gold` compares through a mapping, never by folding.** DuckDB's
fourteen measures each have an exact counterpart: the eight against the roll-up
row, the six channel columns against the fine rows for sources 1, 2 and 4 —
sound only while those are in `REVENUE_SOURCE_IDS`, which a test pins. An
absent fine row reads as zero, not as a missing row. Tolerance is zero
everywhere except `avg_order_value`, which may differ by one cent because
DuckDB's DECIMAL division promotes to DOUBLE — measured, not assumed: **5 cells
of 2,106 actually do**. `gold_rollup_mismatch` additionally checks the fine
rows add up to the roll-up for the four additive measures, which is the only
thing that sees sources 3 and 5 at all.

It runs inside `dq_mirror_landing`, on layer `mirror_landing`, after
`reconcile_silver`. **Not its own layer** — all three comparisons run in one
call, so they cannot have different ages and a fourth layer would invent one.
That is the opposite of `reconciliation_pg`, which is separate precisely
because it *can* stop running on its own.

Verified end to end 2026-08-27 on a throwaway Postgres 17.2 against the
production backup: 46,620 Silver rows → **5,681 Gold rows in 235 ms**, 2,106
roll-ups matching DuckDB's 2,106 cells exactly, and **29,484 values compared
with 0 discrepancies**.

**Deploying 0007 needs both images, migrate first.** `Dockerfile.migrate`
COPYs `migrations/`, so `keycrm-migrate` must be rebuilt and pushed alongside
`keycrm-web`.

Getting the order wrong does **not** crash the container — there is no startup
revision gate, and `web/main.py` never imports `core/pg.py`. What happens
instead: the mirror of landing keeps working, and `rebuild_silver`,
`rebuild_gold`, the backfill and all three reconciliations raise
`SchemaVersionError`. The rebuilds are swallowed and logged; the checks persist
failed runs, so the layer ages go stale and the 09:00 digest says so. Fails
closed, not silently — but you find out the next morning, not at deploy.

### The five tables with no source to be rebuilt from

**Since step 14's S14-13 nothing copies them**: each is a write chain's, and
`core/pg_operational.py` is deleted with `replicate_after_manual_expense`, the
SMS state's copy (`replicate_sms`) and the dashboard users' copy
(`replicate_dashboard_users`). The hourly job keeps its id,
`replicate_operational` — `/api/jobs`' history and the catch-up read it — and
runs `derive_gender_pg` (and `replicate_bot_state`, the copy of `data/bot.db`,
until 2026-11-19). `app.sync_metadata`,
`app.warehouse_refreshes` and `app.reconciliation_log` are history (OD-S5-4).
History below.

`bronze.*` can be re-fetched from KeyCRM; Silver and Gold can be recomputed.
These cannot, which is why the plan's 2026-08-22 amendment routes them to
Postgres and **not** to ClickHouse — a store you would rebuild from source is a
cache, and none of these has a source.

| `app.*` (revision 0008) | rows | what it knows that KeyCRM does not |
|---|---|---|
| `stock_movements` | 50,386 | the only record that a quantity ever changed — a delta against the *previous* `offer_stocks`, so a movement not written when it happened is gone |
| `inventory_sku_history` | 143,274 | per-SKU daily snapshot since 2026-01-27 |
| `sku_inventory_status` | 887 | `first_seen_at`, carried forward out of the table's own previous contents |
| `inventory_history` | 188 | the same snapshot rolled up |
| `order_backfill_misses` | 43 | ids KeyCRM **could not supply** — the one fact an API can never be asked for |

**Replicated, not mirrored**, for `app.manager_classifications`' reason: all
five are derived from state only DuckDB holds, so a second computation here
would diverge the first time either side missed a sync. `core/pg_operational.py`
copies them as they stand.

**Two shipping shapes, chosen by how DuckDB writes each one.** The three small
tables are replaced whole — and `sku_inventory_status` is a `DELETE`+`INSERT`
on the DuckDB side too, so that is the same operation rather than a decision.
`inventory_sku_history` and `stock_movements` are **append-only** — verified by
parsing the repository for an `UPDATE` or `DELETE` against either, and pinned
by a test — so they ship what is above `MAX(date)` / `MAX(id)` read back out of
Postgres. **No stored cursor**, `core/pg_backfill.py`'s reason: nothing to be
wrong, and an interrupted run resumes by recomputing.

`stock_movements.id` is **carried from DuckDB, never generated here.** A
Postgres sequence would give the same movement two names and the comparison
would be meaningless before it began.

**One scheduled job, hourly, and exactly one call site.** Five code paths write
these tables and hooking each is how the sixth gets forgotten — which is
precisely what `update_manager_stats` did until `cf34e8b`. The cost is lag, so
`OPERATIONAL_GRACE_MINUTES` (90) is sized against the interval the way
`SILVER_GRACE_MINUTES` is against `KS_PG_SILVER_INTERVAL_S`; raise one and the
other moves with it.

**The hole a watermark cannot see.** A row lost from Postgres *below* the
watermark is invisible to `id > MAX(id)` and to `date >= MAX(date)` forever.
The daily comparison finds it; `replicate_operational(store, full=True)` puts
it back, upserting so a row that is present and *wrong* is corrected too. Never
on a schedule — Reconciliation A reports and does not repair, and that matters
most here, where a "repair" would be writing the only record of a stock change
from the only other record of it.

`reconcile_operational` runs last inside `dq_mirror_landing`: the three small
tables read whole with `full_replace=True`, the two large ones fingerprinted.
`inventory_sku_history` buckets by the **day**, not by an id — there are only
~900 offers, so dividing an id would put all 143,274 rows in one bucket and the
drill-down would scan the table to find one row.

Verified 2026-08-27 on a throwaway PostgreSQL 17.2 loaded from the production
backup. First replication **9.3 s**, incremental **116 ms**, whole comparison
**177–221 ms**. Then broken on purpose, seven ways: four deletions and three
value changes were each reported CRITICAL with the id; the incremental run
repaired the full-replace table and left the two append-only ones broken, as
documented; `full=True` cleared all of it.

### The archive of order versions, and why it was built first

`app.order_versions` (revision 0010) is the sixth thing here that nothing can
rebuild, and the only one that is *still being lost*. The five tables above at
least exist; yesterday's order status does not. KeyCRM serves current state and
has no history endpoint, so a transition nobody wrote down when it happened is
gone — the same sentence as `stock_movements`, which is why the order of work
was inverted to put this first.

**It is a side branch, not a layer.** Silver keeps feeding from the latest state
in bronze; nothing downstream reads the archive, and dropping it would not move
a number on any dashboard. That is what makes it safe to build first.

**Fed from `updated_ids`, never from a poll.** `upsert_orders` already computes
the exact set of orders it wrote — rows already in the desired state go to
`skipped_unchanged` instead — and until now discarded it. A scan keyed on
`updated_at` cannot work here and would fail on precisely the transitions this
exists for: KeyCRM does not bump `updated_at` on a status change, which is the
whole reason `force_update` exists.

**A version is a change, not an observation.** `force_update` bypasses the state
check by design, so `updated_ids` carries orders whose content did not move.
Measured on production before anything was written: `order_status_refresh` runs
daily at 05:15 over a 30-day `created_between` window and force-wrote **1,388**
orders in one hour on 26.08, while the reconciliation against KeyCRM reported
**0 discrepancies on 13 of the last 14 days** — the store already agreed with
the source, so those writes rewrote identical content. Without the comparison
the table gains ~500 K rows a year recording nothing; with it, ~100 a day
against ~48 orders created. `bronze_order_events` is the standing proof of the
alternative: it keyed on the observation, wrote ~150 K rows a day and took the
database to 43 GB.

Three decisions that read as details and are not:

- **The capture runs inside the header's transaction**, in the Rust worker's
  write and in the two backfills' (`pg_landing._write_order_rows`). **It has no
  backfill and cannot have one.** The version and the row it describes land
  together or neither does.
- **It reads the stored row, never the payload.** `manager_comment` is upserted
  as `COALESCE(EXCLUDED, stored)` because it carries UTM attribution, and 32 437
  of 46 685 orders have a value in it. Comparing an incoming payload that omits
  the field would report "comment removed" on two orders in three, every tick,
  forever.
- **Header only.** The 05:15 refresh runs `skip_products=True` and carries no
  line items at all, so an archive that recorded them would minute the deletion
  of ~1 400 baskets every morning.

`updated_at` is stored and deliberately **not** compared: if it moves while every
stored column is identical, nothing this store holds has changed.

**A restored `manager_comment` is a fourth kind** (owner's decision OD-20 (b),
2026-09-17). The two `manager_comment` backfills — `POST /api/traffic/backfill-utm`
and `scripts/backfill_utm.py` — re-fetch a comment KeyCRM has always held and
fill it in where the column is NULL. The stored row genuinely changes, so it is
archived like any other; what would be false is calling it a `'change'`, which
dates a transition on the day an operator ran a script. It is written as
`kind = 'backfill'` instead — no migration, because `kind` has never carried a
CHECK — and the two liveness checks exclude it exactly as they exclude the
migration's `'baseline'`.

**The volume was measured before the exclusion was taken** (OD-20 asked for
that, production, 2026-09-17): **0** orders where Postgres holds a NULL comment
and DuckDB holds one, so nothing diverges today; 10 192 orders carry a NULL
comment in DuckDB inside the backfills' 730-day window, of which **26** are
website orders (`source_id = 4`) — the upper bound on what a KeyCRM re-fetch
could fill, since an order taken by hand in the Instagram inbox never carried a
tag. One run today is therefore ~26 rows against a threshold of 1 000, and the
flood is **not** at risk. The exclusion stands on what the count *means*: a
repair an operator deliberately started is not the content comparison having
stopped discriminating, which is the only thing `order_versions_flooding` can
honestly name — and the volume can move (the window is a `--days` argument, and
the July 2026 template break is what put 10 192 NULLs there) while the meaning
cannot. The **stall** check excludes it too, and that is the opposite of what it
does with `'baseline'` — a baseline exists only in the hours after a migration
and buys a fresh archive its first quiet day, while a backfill runs on a system
that has been writing for months, where counting it would certify the sync as
alive for a day after the one event that distracts everybody from watching it.

Both backfills reach Postgres through **`core.pg_backfill.ship_orders_by_id`**,
headers only. Until 2026-09-18 they wrote DuckDB and stopped, so a restored
comment never reached `bronze.orders` or `app.order_versions`. **That was never
a /traffic problem**, and an earlier draft of this paragraph said it was: the
tab reads `silver.orders LEFT JOIN silver.order_utm` (`core/pg_traffic_read.py`
mentions neither `bronze` nor `manager_comment`) and both backfills have shipped
the *parsed* UTM rows through `ship_after_reparse` since DN-04, so the screen
always saw the result. What the missing header actually costs is the daily
`mirror_landing` orders fingerprint, which compares `manager_comment` and
therefore reported every restored comment as a disagreeing bucket, and step 9's
Postgres UTM parser, which reads `bronze.orders.manager_comment` — which is why
this lands before that parser is wired up. The
hourly ids-diff cannot carry this and never could: it ships the orders Postgres
is *missing*, and these exist on both sides and merely differ. The route holds
`get_scheduler()._heavy_job_lock` across the UPDATE and the ship (the KeyCRM
fetch stays outside it); the CLI cannot — that lock lives in the web process —
so it logs `WEB_MUST_BE_STOPPED` and says so in its own `--help`.
`tests/unit/test_heavy_lock_coverage.py` walks `web/` and `scripts/` for any
function executing an `UPDATE orders`, and requires one of those two answers as
a *name the code evaluates*: the first draft read the source text and a comment
mentioning the constant satisfied it, and the second accepted the bare `import`
the deleted warning left behind, so `WEB_MUST_BE_STOPPED` now has to be an
argument to a call the function makes.

**The ship raises and both callers catch it, per chunk.**
`ship_orders_by_id` inherits `backfill_orders`' "stop loudly" contract, which
was written for a helper with no second job. These two have one: the DuckDB UTM
re-parse at the end of each run, which was Postgres-independent before this and
must stay so. So an unreachable Postgres — or `web` deployed ahead of `migrate`,
where `require_revision()` raises — costs the ship and nothing else. The ids are
recorded (`pg_failed_ids` in the endpoint's status, an ERROR naming them in the
CLI) and the endpoint's final status becomes `partial`, because a re-run cannot
find those rows again: the SELECT that chooses them only offers comments that
are still NULL.

**The check is liveness, because a healthy archive is quiet.** Comparing version
count against `updated_ids` — the obvious check — fails by construction, since
writing fewer rows than ids offered is the design. What breaks the tie is that a
brand-new order has no previous version and so always writes one, and production
creates ~48 a day: a whole day with no version is a broken writer, not a quiet
day. `reconcile_order_versions` runs inside `dq_mirror_landing` on the same
layer as the rest — one call, one age — and reports `order_versions_stalled`,
`order_versions_flooding`, `order_versions_missing` and `order_versions_empty`.
Report-only, and more absolutely than anything else in that module: a "repair"
would mean inventing the history this table is the only record of.

Append-only is enforced by there being no statement that is not an `INSERT`,
pinned by a test that **parses** the repository — not by a `REVOKE`. Migrations
run as `ks_app` (the `migrate` service chose that over `postgres` deliberately),
so `ks_app` owns the table and an owner can grant itself back anything it
revoked; a `REVOKE` here would look like a guarantee and be a speed bump.

Verified 2026-08-27 by execution on a throwaway PostgreSQL 17.11, because local
tests do not run SQL and revision 0009 died at `COMMENT ON` on a real server
after four tables had already been created. The migration applies and seeds a
baseline for every order already held; the real `write_orders` was driven
through six cases including the `manager_comment` one; the archive was broken
six ways and each was reported with the right severity and id. Cost at
production scale (130 K-row archive, 24 MB): **0.6 ms** for an ordinary tick,
**2.4 ms** for the 1 400-id 05:15 batch, **7.4 ms** for a 5 000-id backfill
chunk — ~190 bytes a row, so **~7 MB a year**.

**`bot` and `web` wait for `migrate` to finish** (`service_completed_successfully`,
added 2026-09-08). They did not until then, and `up -d` started all three at
once: the bot lost the race on every migration, refused to start on the
revision mismatch and came back on its restart policy — one crash per deploy,
seen in the log as a RuntimeError naming both revisions. `web` had no startup
gate at all, so it lost the same race silently and served 401 to everybody
while looking healthy, because the session read is a Postgres read. A failed
migration now stops both in one place instead.

**Deploying it needs all three images, migrate first.** `REQUIRED_REVISION`
moved to `0010_order_versions` at the time and `require_revision` raises on any
mismatch, ahead or behind. It is `0043_ad_spend` today, and every
revision since has inherited the same rule: rebuild and push `keycrm-migrate`
alongside `keycrm-web`, and let `docker wait ks-migrate` finish first. The bot
checks it too, but only in `initialise()`, so a running bot survives the
migration; only a restart before its image is replaced would fail.

### The analysts' captures: what Postgres overwrites, kept (revision 0036)

Seven things this system writes are overwritten in place, and until revision
0036 nothing recorded what they had been: what an offer cost, which brand a
product was under, the forecast the page showed, the goal, the channel an
order was credited to, an expense KeyCRM stopped listing, and the GA4 funnel
once Google's fourteen months ran out. Each is a question an analyst will ask
about the past, and each day not kept is a day nobody can ask about again.
Revision 0036 gives each a table in `app`. It is phase 1 of the analysts'
warehouse (design revision 3.1, every recommendation approved by the owner on
2026-11-13), landed before Z3 by decision D2, and it touches no ClickHouse.

| Table | A row is | Written by | When | Bound, a year |
|---|---|---|---|---|
| `app.offer_cost_daily` | an offer's `purchased_price` and `price` as the day's per-SKU photograph found them, NULL kept | chain 1, `pg_inventory_write.record_sku_inventory_snapshot` | in the photograph's transaction, once a Kyiv day, `ON CONFLICT DO NOTHING`: a cost changed during day D is D+1's row | ~920 offers × 365 = 336 k rows, 29 MB (measured) |
| `app.catalogue_versions` | a version of a product's name, brand and category (SCD2), or a tombstone | the Rust worker (`catalogue_versions.rs`), after chain 6's products | a content diff after each products write, in its own transaction | 1–2 k rows |
| `app.revenue_prediction_vintages` | a stored forecast row a training replaced, with its `made_at` (NULL kept) | chain 7b-3, `pg_forecast_write.store_predictions` | in the training's transaction, after its lock, before its DELETE | ≤ 61 a training, ~6.3 k rows, < 1 MB |
| `app.revenue_goal_history` | every goal written: `set`, `reset_to_auto`, `recalculated`; and the goal in force before a write overwrites it, when the history does not end with it | chain 7a, `pg_goals_write.set_goal` | in the goal's transaction, read back from the stored row | tens of rows |
| `app.order_channel_verdicts` | an order's verdict when it first appeared and each time it moved, with `rule_version` | `pg_utm_parse` | a content diff after each parse commits, in its own transaction | 15–50 k rows, < 10 MB, after a seed of one row per verdict held |
| `app.expense_deletions` | an expense chain 3 deleted because KeyCRM stopped listing it (O2 (a)) | the Rust worker, with chain 3's orders | in the batch's transaction, from the DELETE's own `RETURNING` | tens of rows |
| `app.ga4_funnel` | a closed day's, ISO week's or month's funnel, by channel group and device, in both scopes | `core/ga4_capture.py`, job `ga4_capture` | daily 02:40, oldest first, 24 periods a run | ~73 k rows, 12 MB (measured), after a backfill of what GA4 still holds |

**Anything that accumulates declares its bound, and these are histories kept
on purpose**: append-only, nothing deletes from them, and the bound is the
arithmetic in the last column — about 50 MB a year together, most of it
`offer_cost_daily` (the design's "under 30 MB" was that table alone). Each
writer states its own beside its statement. If a rate ever changes, the
retention is decided there.

Four more tables come with the revision and are written by nothing:
`app.analytics_buyer_key`, and the person key's `app.analytics_person_key`,
`app.analytics_phone_excluded` and `app.analytics_person_merges` (D3 is yes,
but their writer, `core.ch_mart`, comes in phase 2 with the person key's
guards).

**One writer each, and not a chain.** `core.analytics_captures.CAPTURES` names
each capture's module, `core.write_chains.CAPTURE_TABLES` is read off it, and
the repository walk (`tests/unit/test_write_chains.py`,
`TestTheCaptureTables`, over `core`, `web`, `scripts`, `bot` and `deploy`)
requires that module and nothing else to write the table, and nothing to write
the four key tables. None is in a chain's `CHAIN_TABLES`: a chain's table must
succeed a DuckDB table in the frozen `FATES`, and `chain_latch.claim` would
stamp `owner:` rows an image from before step 14 reads. Each capture's
statement is its writer module's own constant, so the walk finds the writer
and not the helper that runs it.

**A capture never fails the writer it rides on.** The four in-transaction
captures (cost, vintages, goals, expense deletions) go through
`capture_in_transaction`, which runs the statement under a SAVEPOINT of its
own: if it raises, only the savepoint rolls back, the failure is stamped in a
savepoint of its own and logged at ERROR (`capture failed`), and the writer's
write commits as if the capture had not been there. The design's revision 2
had no savepoint, and a NULL `created_at` in `app.revenue_predictions` aborted
the whole forecast write (its test T8). Each of its statements, the stamps
included, carries asyncpg's per-call timeout, `CAPTURE_TIMEOUT_S` (5 s): a
capture blocked on a lock — a non-concurrent CREATE INDEX, REINDEX or VACUUM
FULL on its table, its stamp row held — holds the writer, and every lock the
writer took (the order sync's and the 01:00 photograph's heavy-job lock
among them), 5 s, or 10 s when the stamp row is what is held, rather than
`KS_PG_TIMEOUT`'s 30 s or 60 s. Not `SET LOCAL`: under a savepoint it
survives RELEASE and would bound the rest of the writer's transaction. The two content diffs (catalogue,
verdicts) and the GA4 job go through `run_own_transaction`, after their
writer's transaction has committed: a missed run only coarsens when a change
became known, because the next run diffs against the last version kept. Their
self-checks and the catalogue's mass-delete guard refuse with
`CaptureRefused`, and a refusal writes nothing. Neither helper raises
anything but a cancellation.

**The switch is `KS_ANALYTICS_CAPTURES`.** `off`, `0` or `false` stops every
capture, the in-transaction ones included — the statement is skipped and
nothing is stamped — and the GA4 job asks Google nothing. Unset is on, which
is production: neither `docker-compose.yml` nor `.env` needs a line for it,
and since web reads `.env` through `env_file`, switching off is a line there
and `up -d web`. An unrecognised value stays on and logs one WARNING per
value: it is not a store selector, and a typo must not take a writer down.
Every day it is off is a gap in every history.

**A failure is a WARN in the 09:00 digest, never a page** (owner decision
D8 (b)). Not `raise_alert`: that is a Telegram page, and the bot escalates a
condition archived as firing after six hours, while a capture that failed
costs a stretch of a history and no number on any screen. Each capture stamps
its row in `meta.mirror_state`, `capture.<table>`, with the mirror's own
statements — `WATERMARK_OK_SQL` in the same savepoint or transaction as its
rows, `pg_landing.RECORD_FAILURE_SQL` on the connection it already holds (a
second one could wait on a full pool inside a writer's transaction). The
integrity job (01, 07, 13, 19) reads them (`analytics_captures.read_facts`)
and files, on layer `integrity`:

| Condition | Severity | Filed when |
|---|---|---|
| `capture_failed:<table>` | WARN | a run failed since the capture's last success; all seven |
| `capture_self_check_failed:<table>` | WARN | the catalogue's or the verdicts' self-check or guard refused; nothing was written |
| `capture_stalled:<table>` | WARN | no success inside the writer's cadence plus grace: cost 26 h, catalogue and verdicts 3 h, vintages 4 d 3 h, GA4 30 h; or none yet, the same time after the first integrity run that found it so. Goals and expense deletions run only when something moves them and are judged on failures alone |
| `capture_unstarted:<table>` | INFO | never stamped, and found so for less than that time (2026-11-14). Measured from the journal — the newest unbroken streak of successful integrity runs that filed this name or `capture_stalled` for the table (`analytics_captures.missing_since`), so a restart or a deploy moves nothing; a run that could not read the stamps is passed over, one with the switch off ends the streak. A journal that cannot be read gives no grace: `capture_stalled` at once, as before |
| `ga4_backfill_incomplete` | INFO | closed periods inside GA4's horizon, due since yesterday, not kept yet (`ga4_capture.backlog`), with `GA4_MARGIN_NIGHTS` (7) or more nights to spare: the runs the capture could fail, wherever they fall, at 24 periods a night oldest first, and still keep every period before it leaves the window (`ga4_capture.nights_to_spare`). Only where GA4 is configured |
| `ga4_backlog_at_risk` | WARN | the same backlog with fewer than 7 nights to spare (2026-11-14). Seven is a week before the first loss — the digest's restatement beat, a weekend and a deploy inside it; a night that fails or does not run is already `capture_failed` or `capture_stalled` that morning |
| `captures_unwatched` | WARN | the stamps could not be read; holds every condition above, and is news in every digest (`blindness_names`) |
| `captures_switched_off` | WARN | the switch is off: no stamp is judged and every stamp finding standing is held, not cleared; news in every digest (`blindness_names`), since every day it stands is a day missing from each history. The GA4 backlog is still read and judged |

The design's §9 had the self-check CRITICAL; D8 (b) made every one of them
WARN. The names are new (rule 15), registered as a family over `CAPTURES`
(`analytics_captures.conditions()`), and each has a REMEDIATION line and
words in the digest (`analytics_captures.human_names`, "cost history: capture
stalled"). They never ride a page either: when an integrity CRITICAL pages,
the job builds the message, the Gate's bucket and the agent's evidence
without them (`is_capture_finding`), so a capture that stamps between two
runs cannot make a standing CRITICAL a new incident. What the watch cannot
keep: a failure the capture's next run clears before the integrity job reads
the row is in the web log only.

**After the deploy, expect** `capture_unstarted` (INFO) for each capture until
its writer has run once — the cost at the first photograph after Kyiv
midnight, the vintages at the next Monday or Thursday training, GA4 at 02:40 —
and `ga4_backfill_incomplete` (INFO) for about three weeks while the backfill
works through some 500 periods, 24 a night: on 2026-11-14, 471 left and 19
nights to spare, the slack growing about 20 nights a night. Until 2026-11-14
both were WARNs, and the second's count moved every night, so the digest was
news every morning for nothing (owner: "why does this come regularly"). A
host with Postgres and no GA4 key (a dev copy) turns
`capture_stalled:app.ga4_funnel` 30 h after its first integrity run: the job
stands down there and stamps nothing, so that a production key gone missing
says so too.

**The decisions worth knowing, per capture:**

- *Cost.* With the day's first per-SKU photograph only, from its own `day`; a
  failed night stays a gap, never filled from a later hour, which would date a
  later observation as the photograph's.
- *Catalogue.* Brand `''` and NULL are stored as bronze holds them and folded
  by readers (`NULLIF(brand, '')`). A tombstone needs a product left out of
  both of the last two full writes (one short write never retires anything)
  or its bronze row gone. More than max(50, 1 %) of the products held live
  tombstoned in one run is refused whole; a genuine mass retirement in KeyCRM
  holds the refusal until a person who has seen it there runs, once, `docker
  exec ks-rust-worker ks-worker catalogue-versions --accept-mass-retirement`:
  the worker's own binary and login, the guard lifted for that run alone and
  the self-check kept. Nothing is lost while it holds: the accepted run
  versions what moved since the last kept one. Repeatable read,
  behind a lock on the history table, so two captures queue. The diff
  compares columns, never `row_hash`: the canonical row is not injective
  (NULL and the text `\N` render alike), and deciding by the hash would
  write no version for such a change while the column-wise self-check
  refused every run after. A latest version whose hash is not its own row's
  (edited by hand) is refused before the diff.
- *Vintages.* Copied after the training's advisory lock, so two trainings at
  once keep both forecasts. A training that stores nothing stamps nothing and
  reads as stalled after 4 d 3 h, as it should. **They are the replaced
  forecasts, not every forecast shown**: a training replaces today onwards,
  so the forecast a past day was shown last (horizons 0 to 3 under Mon/Thu
  trainings) is never replaced and stays in `app.revenue_predictions`. The
  forecast history is the vintages together with that table's rows dated
  before today (`made_at` their `created_at`); accuracy by horizon read from
  the vintages alone has no forecast made a day or two ahead.
- *Goals.* Every write is a version, the same number typed twice included,
  and `set_at` is the row's own `updated_at`. Before a write overwrites the
  goal in force, that goal is appended too when the history does not end
  with it — the goal stored before 0036, one written while the switch was
  off or by an image at 0035, one whose version failed — as `set` if custom,
  else `reset_to_auto`, with its own `updated_at`; when it cannot be kept the
  new goal's version is not attempted (its ok stamp would clear the failure)
  and the next write keeps it. So the goals in force over time are the
  history, then the live row where the history does not end with it (a goal
  stored before 0036 that nobody has written over since). The suggestion
  `get_goals` shows for a period with no stored row is never stored.
- *Verdicts.* The whole `silver.order_utm` is diffed against each order's
  latest log row under the parse's advisory key; `rule_version` moves with
  the rule (the /traffic section, "The verdicts now have a history"). A
  `first` verdict today's rules do not make of the order's comment says
  `pre-r1` (`pg_utm_parse.earlier_rules`): on the seed, the verdicts not
  re-parsed since an earlier rule decided them (3 769 in the 2026-08-31 dry
  run), which under `r1` would read as the next version's drift. A full
  parse captures before it replaces the table, and is refused when that
  capture was not kept (D12).
- *Expense deletions.* Run and stamped only when the DELETE removed rows:
  stamping a success every minute would clear a failure before the integrity
  job could read it.
- *GA4.* A day is closed from D-3 back, a week or month when its last day is,
  and a period is asked only while its first day lies more than a day inside
  the horizon. `traffic_kind` and `traffic_rule` (`core.ga4.TRAFFIC_RULE`,
  bumped with `COLD` or `WARM`) are stored as decided at capture. A period is
  kept once (`ON CONFLICT DO NOTHING`); a GA4 error stops the run and keeps
  what was kept. 24 periods a run and in any hour, counted from
  `captured_at`, is 96 requests: under 7 % of the Cloud project's hourly
  quota at Google's typical 10 tokens a request (not measured on this
  property).

Rolling back below 0036 moves the stamp first, before the retag: "Rolling
back below a revision", under Deployment.

### The port in front of the bot's state

`bot/database.py` was 717 lines of `sqlite3` with 46 call sites and no tests.
Step 03 needs the engine underneath it to change, so it now has a seam:

```
core/bot_store.py     the port — five Protocols, a registry, no SQL
bot/store_sqlite.py   the adapter — every statement, moved verbatim
bot/database.py       the facade — same names, same signatures, delegating
```

**Synchronous, and that is the one decision worth arguing.** Measured before
choosing: 38 of the 46 call sites are already inside `async def` and would take
an `await`. The 8 that would not include `bot/handlers_legacy._lang()`, which
resolves the reader's language and is called from about forty places precisely
so a parameter is not threaded through forty signatures. Against that, sync
SQLite from async code is already how `core/bot_prefs.py` and
`core/pg_bot_state.py` read these same 51 rows. **The cost is named rather than
discovered later:** a sync port cannot be backed by asyncpg directly, so a
Postgres adapter needs `psycopg` — a second driver — or asyncpg on a background
loop. That belongs with the adapter, on a measurement.

**A facade, not a caller migration.** Rewriting 46 sites to
`get_bot_store().access.approve(...)` buys nothing the engine switch needs, and
38 of them are in `handlers_legacy.py`. The layering cost is that callers see
the module rather than the port and nothing but a test forbids going round it —
`tests/unit/test_bot_store.py` is that test: it installs a store that records,
calls every public function, and fails on any that never reached the port.

**Storage only in the port.** `get_user_language` reads a preference and then
applies a rule about this company (Ukrainian for everyone, English for admins),
so the rule stays in the facade and an adapter never learns who the admins are.
`generate_cache_key` touches nothing and is not in the port at all.

**`revoke_user` is deliberately not a port method.** It is implemented as
`deny`, so revoking somebody's access increments their denial count and five
revocations freeze them for thirty days. Surprising enough to be pinned by
name; kept out of the port so that changing the decision adds a method rather
than redefining `deny`.

**Two clocks, and they must not be unified.** `authorized_users`,
`user_preferences` and `celebrated_milestones` carry timestamps written by
SQLite's `CURRENT_TIMESTAMP` — UTC, `'YYYY-MM-DD HH:MM:SS'`. The cache writes
`expires_at` itself with Python's *local* `datetime.now().isoformat()` and
reads it back the same way: self-consistent, different convention, and merging
them expires the cache by the wrong clock.

Two defects were found putting the first set under test, both on the same
comparison and both now fixed with `_utc_now()` / `_sqlite_stamp()`: the
container runs `TZ=Europe/Kyiv` so `datetime.now()` sat three hours ahead of
every stored value, and `cutoff.isoformat()` writes a `'T'` where SQLite writes
a space — `' '` is 0x20, `'T'` is 0x54, so every row whose activity fell on the
cutoff *date* sorted as older than the cutoff. Together the daily inactivity
sweep was up to twenty-seven hours too eager, on a job that takes access away.

Verified 2026-08-27 in both production images against a copy of the real
`bot.db`: the adapter satisfies every Protocol, all read paths answer, the
engine swaps and restores, and `web/services/auth_service.py` answers through
it. 86 tests — 44 characterising the behaviour, 42 on the seam.

**Seven functions here have no caller anywhere**: `has_pending_request`,
`is_user_frozen` (live only through `reset_to_pending`), `get_pending_requests`,
`cache_delete`, `generate_cache_key`, `get_database_stats`,
`get_celebrated_milestones`. They are ported rather than deleted — leaving them
un-ported would be code that silently reads SQLite after the engine moves —
but deleting them would make the port smaller and is the owner's call.

**`web/main.py._migrate_sqlite_users_to_duckdb` went round the seam**: a
startup one-shot copying `authorized_users` into DuckDB's own `users` table,
unrelated to what the port is for. It was deleted on 2026-09-07, when the
dashboard's user list moved to Postgres.

### The Postgres adapter behind that port, and the switch

`bot/store_postgres.py` implements the same port against `app.*`, chosen by
`KS_BOT_STORE=postgres` (default `sqlite`; **an unknown value raises** — a typo
in the one variable deciding where the approval list lives should stop the bot,
not quietly point it at the old copy).

**One driver, on a loop of its own — decided by measurement.** `psycopg` was
already rejected once in writing (`requirements-dev.txt`: "two drivers'
behaviour to know, for one database"), so the bar was a number. On production
hardware, from inside a running event loop, 300 calls each:

| | read | write |
|---|---|---|
| SQLite, what the bot pays today | 0.252 ms | 0.259 ms |
| asyncpg through the bridge | 0.674 ms | 1.649 ms |
| asyncpg native `await` | 0.515 ms | — |

The bridge costs **0.16 ms**; Postgres costs about half a millisecond more per
call, against a Telegram round trip of ~100 ms. **It blocks the bot's event
loop** — 50 calls took 42 ms and a 1 ms ticker beside them ticked *zero* times
— and so does SQLite today; the change is duration, not nature. If traffic ever
makes that matter, the answer is an async port and forty `await`s, not a second
driver.

**The adapter returns SQLite's shapes on purpose.** Postgres disagrees on
exactly two things and both would have shipped silently: `notifications_enabled`
(handlers write `1 if enabled else 0`, asyncpg refuses an int for `BOOLEAN`) and
timestamps (aware `datetime` where the admin screens interpolate SQLite's text
straight into a message). Coerced on write, rendered on read.

**The proof is the same tests against both engines.** `test_bot_database.py`
is parametrised over sqlite and postgres, the latter skipped without
`KS_PG_DSN`. On the runtime: **87 passed, 1 skipped** — the skip being the
unparseable-timestamp case, which `TIMESTAMPTZ` makes impossible. A caller
cannot tell the two apart.

**Two guards, and they are the most dangerous code in the change.**
`replicate_bot_state` is an hourly *full replace* from `data/bot.db`; run after
the switch it would roll back every approval, once an hour, looking fine in
between. It refuses under `KS_BOT_STORE=postgres`, and `reconcile_bot_state`
stands down with it — `bot.db` becomes a frozen artefact, so every change since
the switch would read as a discrepancy the check itself created. Both were
deleted on 2026-11-19 with the copy (see the next section).

**The cache stays local under both engines** (revision 0009 left it out of
Postgres). `initialise()` therefore still creates the SQLite cache table — found
on a real database, where a missing `data/bot.db` made `cache_set` raise
`no such table: cache` and take a sales report with it.

**To switch**: `KS_BOT_STORE=postgres` on the bot **and** the web container —
`web/services/auth_service.py` reads the same store. Both need `KS_PG_DSN`; the
bot has none today. Roll back by removing the variable, but note that anything
written to Postgres in between does not come back to SQLite: the copy was
one-way and it was standing down the whole time. Since 2026-11-19 there is no
copy at all, so after such a rollback `bot.db` would again be in no backup.

### The bot's own state, and the only store with no backup

**Deleted on 2026-11-19, dead in production**: the copy (`core/pg_bot_state.py`,
`replicate_bot_state`) and its comparison (`reconcile_bot_state`, with
`compare_table` and `MirroredTable`, whose last caller it was). Both stood down
under `KS_BOT_STORE=postgres`, which web and the bot have run since
2026-08-27. The bot writes the four `app.*` tables itself through
`bot/store_postgres.py`, and they ride the nightly Postgres dump; revision
0009 and the tables stay. `compare_table`'s seven conditions
(`mirror_missing_rows`, `mirror_orphan_rows`, `mirror_row_values`,
`mirror_retired_rows`, `mirror_pruned_rows`, `mirror_never_shipped` and the
bare `mirror_failing`) left REGISTRY, REMEDIATION and the human names with it
and are never reused; the canary's `mirror_failing:<table>` is untouched.
`dq_mirror_landing` runs six checks, and `replicate_operational` the gender
derivation alone. The rule that no module under `bot/` but the adapter
imports `core.pg*` stays, now in `tests/unit/test_store_postgres.py`. History
below.

`data/bot.db` is the third store in this system. Measured 2026-08-27: it is in
**no backup at all** — `data/backups/` held `analytics-*.duckdb`,
`deploy/daily_offsite.sh` globbed the same pattern (both gone since step 14),
and the Ark froze the warehouse. One file, one disk, no copy, holding 24 approved users, 25
celebrated milestones and everyone's language choice. Nothing re-derives any of
it: an approval is a human's decision, a celebrated milestone is a message
already sent, a language is a preference nobody will re-enter.

Revision 0009 lands four of its five tables in `app` — `authorized_users`,
`user_preferences`, `celebrated_milestones`, `report_history` — which puts them
inside step 01's WAL archiving and nightly dump. That is worth having on its
own, before any question of switching the writer.

**`app`, not a schema of its own**, because `postgres/initdb/30-app.sql` already
decided it in writing, naming these exact rows. A `bot` schema would draw the
boundary along the writing container rather than the meaning, and this
repository's bot and web are one codebase, one image and one deploy — unlike
the shop, whose `tgbot` schema separates a genuinely different application.

**`cache` stays behind.** A ten-minute TTL cache holds no fact that can be
lost, and copying it would report a discrepancy every time an entry expired
between the copy and the comparison.

**It runs in the web container and does not touch the bot.** `core/bot_prefs.py`
opened this file read-only from there for the weekly report at the time (it
reads through the store port since 2026-09-06); the copy still does. So step 03's first half needs no environment variable on the
bot, no asyncpg on its path and no new way for it to fail — pinned by a test
that no module under `bot/` imports `core.pg`.

**Two conversions, both traps, both pinned.** SQLite has no boolean and no
timezone. `notifications_enabled` 1/0 becomes a real boolean — and NULL stays
NULL, because `core/bot_prefs.py` reads NULL as *on* and turning it into False
would mute everybody who has never opened settings. Timestamps are naive
strings from `CURRENT_TIMESTAMP`, **which is UTC by definition**; read as
anything else, all 24 approvals move by the container's offset, silently.
`core.pg_bot_state._convert` is the one home for both, and the comparison
imports it rather than converting a second time.

Full replace, all four in one transaction — the weekly report joins approvals
to mute settings to decide who is written to, so a half-applied pair computes
the audience from one snapshot's approvals and another's settings. `deny_user`
and `revoke_user` genuinely delete, so `full_replace=True` is right: a ghost in
`authorized_users` reads as an approved person who is not.

`reconcile_bot_state` reuses `compare_table` unchanged — it is pure and takes
two already-read dictionaries, so it does not care that one came out of SQLite.
Only the reader is new.

Verified 2026-08-27 against the production `bot.db` on a throwaway PostgreSQL
17.2: 51 rows copied in **35 ms**, comparison **6–9 ms**, zero findings. Then
broken seven ways — a deleted user, an invented milestone, and four changed
values including a timestamp shifted by three hours — each reported with the
column and the id; a second copy cleared all of it.

**A finding now says what its own table is.** `MirroredTable.origin_note`
carries the sentence explaining why a disagreement matters, because the shared
default was landing's story — "the same parsed tuple in the same call" — and
that is false for every replicated table. It was found by reading a real
finding, not by reading the code.

### Шаги 1–2 «Одной бронзы»: переключение чтения и строка на клиента

**С S14-06 шага 14 дашборд читает только Postgres**: `KS_READ_GOLD`,
`KS_READ_SILVER` и `KS_READ_DASHBOARD` движок больше не выбирают (до S14-15
их читала только готовность шага 13 на `/api/warehouse/status`), сбой —
отказ 503 `surface=dashboard` (у экрана менеджеров — `managers`).
`/api/summary` по источнику без колонки в DuckDB-Gold (3, 5) по-прежнему
отвечает нулями — константа по решению владельца 5 для шага 14; маршрут
`/api/summary` источник 5 и вовсе отвергает 400 до чтения. Ниже — история.

**Шаг 1 — `KS_READ_GOLD`** (`duckdb` по умолчанию | `postgres`; опечатка
роняет запрос, правило `KS_BOT_STORE`). **В проде `postgres` с 28.08** —
включён после разбора WARN-гейта (§32 хендоффа): summary и trend читают
Postgres, откат — переменная в .env и `up -d web`. Подменяет ровно два голдовых
примитива — итоги `/api/summary` и дневной ряд `/api/revenue/trend`
(`core/pg_gold_read.py`); сравнения, гранулярность, прогноз и вся логика выше
остаются в одном экземпляре. Перехват повторяет собственную маршрутизацию
DuckDB: источник без колонки канала (5) и линейные фильтры до Postgres не
доходят — флаг меняет движок и ничего больше. Ошибка чтения PG — fallback в
DuckDB с ERROR в логе; откат — вернуть переменную, без пересоздания.

**Шаг 2 — ревизия 0011**: `bronze.buyers`/`bronze.buyer_contacts` (ландинг —
`mirror_buyers` получает тот же разобранный батч, что `upsert_buyers`; синк
дельтовый, история — `backfill_buyers(store)`, ids-diff без курсора, сверка
гейтится на `backfilled_at`); `silver.order_lines` — VIEW, одно тело на два
движка в `core.sql_dialect.order_lines_select`, миграция заморозила
PG-рендер и тест сверяет их; `app.customer_profile` — витрина: строка на
retail-клиента, **факты без уровней** (пороги — политика кампаний и живут в
коде), пересобирается целиком тем же тиком, что Gold. Её сверка
(`reconcile_customer_profile`) пересобирает и проверяет материализацию об
тот же снимок Silver в одной REPEATABLE READ транзакции — допуск ноль
законен, потому что обе стороны видят один Silver. Ключ контактов —
натуральная тройка, sequence-id DuckDB намеренно не переносится. Куда витрине
переезжать (этот Postgres или магазина) — открытый вопрос владельца; она
derived, переезд стоит одну пересборку. **С решения владельца O6
(2026-11-11) витрину не пересобирают и не сверяют** — её никто не читал: таблица
держит последнее содержимое, `meta.derivation_runs.profile_rows` пишется NULL,
а `customer_profile_mismatch` не переиспользуется.

Проверено на одноразовом PostgreSQL 17.2 (миграции 0001→0011 + initdb):
читатели шага 1 сходятся с независимо посчитанной правдой по каждой ячейке;
витрина 38 клиентов, SUM(ltv) == Silver, сверка ноль; зеркало покупателей —
ноль находок на честной копии, три подложенных дефекта пойманы, лечится
зеркалом и бэкфиллом.

### Gold в ClickHouse — шаг 4 «Одной бронзы», копия на обкатку

**Режима копии больше нет** (решение владельца O11 (a), 11.11.2026). Шаг 4
копировал `gold.daily_revenue` из Postgres в ClickHouse как есть, ежечасно, и
сверял копию; шаг 5 его превзошёл (Gold считает сам ClickHouse, см. ниже), и
с тех пор копию не запускало ничего. Шиппер, сверка обратным чтением и пять
условий `ch_gold_unreachable`, `ch_gold_ship_failed`, `ch_gold_row_missing`,
`ch_gold_row_extra`, `ch_gold_value_mismatch` удалены; имена не
переиспользуются. В `core/ch_gold.py` осталось то, чем питон читает таблицу
обратно: её колонки (`COLUMNS` — тот же объект, что
`core.pg_gold.GOLD_COLUMNS`) и разбор TSV; DDL держит воркер, который её и
создаёт. Что шаг 4 обкатал, живёт дальше в шаге 5:

- **Связность**: web и `ks-rust-worker` в сети `ks-data`, где живёт
  `ks-clickhouse` без опубликованных портов. **Выкладка, меняющая членство,
  требует `--force-recreate web`** — restart его не даёт (урок D3).
- **Включается `KS_CH_URL`** (`http://ks-clickhouse:8123`): воркеру он
  открывает отгрузку, web — когорты и ночную сверку. Без него ночь с
  OD-08 (a) не молчит: слой `rust_shadow` получает `gold_values_unwatched`
  (см. шаги 5–6). Пароль `ks_app` (пользователь заведён платформой с правами
  на `bronze/silver/gold.*`) — `KS_CH_PASSWORD` из `.env`, у воркера свой
  логин `ks_rust_worker`; кредензии едут заголовками, не в URL.
- **Форма доставки**: staging + атомарный `EXCHANGE TABLES` — транзакций нет,
  и TRUNCATE+INSERT по живой таблице дал бы читателю пустую.
- **Свежесть — дело вотермарки** (`meta.mirror_state`, строка
  `clickhouse.gold_daily_revenue`, её пишет воркер), а не сверки.

### Шаги 5–6: ClickHouse считает Gold сам, и архив наследуется

Шаг 4 (копия голда) превзойдён; его режим копии удалён (O11 (a)). Часовой
`ch_sync` исполняет один Rust-воркер (`ks-rust-worker`,
`rust/crates/ks-worker/src/ch_sync.rs`): с 02.12.2026, а питоновская отгрузка
удалена последним шагом К1 в декабре 2026. Он отгружает **silver целиком**
(staging + EXCHANGE, копия — допуск ноль) и **деривит gold внутри ClickHouse**
из этого silver; в `history.order_versions` дописывает разность множеств
id — всё, что есть в `app.order_versions` и чего нет в копии
(append-only, курсора нет, а не «поверх собственного `MAX(id)`»: BIGSERIAL
коммитится не по порядку, и отгрузка выше `MAX(id)` навсегда пропустила бы
версию, закоммиченную после большей). Строка, потерянная копией ниже её
`MAX(id)`, поэтому доезжает следующей же отгрузкой, с WARNING в логе воркера и
INFO `ch_history_selfhealed` в суточной сверке следующих 24 ч (след — строка
`clickhouse.order_versions.heal` в `meta.mirror_state`, перезапуск её не
теряет). Воркера держат ответы, записанные с питоновской отгрузки до удаления
(`tests/integration/golden/k1_ch_sync.json`, джоб `k1` в `rust-pilot.yml`).

**Третьего диалекта мер нет** — и это снимает возражение И1: `GOLD_MEASURES`
написаны как `COUNT(DISTINCT CASE WHEN …)` / `COALESCE(SUM(CASE …), 0)`, и
ClickHouse 24.8 понимает этот же текст с той же семантикой (проверено, не
предположено). Воркер берёт выражения из `rust/contract/ch_sync.json`, а
`tests/unit/test_rust_k1_contract.py` держит их дословно к тому же словарю, что
рендерит PG: тест провалится, если кто-то перепишет меру «под ClickHouse».

**Вердикт о копии выносит ночь** (`rust_shadow_check`,
`core/ch_rust_shadow.py`, слой `rust_shadow`), и он один. До последнего шага К1
его выносил `dq_mirror_landing` в 07:30, но перед сравнением отгружал
собственную копию питоном и судил её, а не ту, что читают когорты; ночь же
судила копию воркера, но только строкой в дайджест. Теперь судья один и только
читает:
silver против Postgres (ноль) и **gold двух движков друг против друга** —
независимые агрегации одного silver, ноль всюду, кроме документированного цента
на `avg_order_value` (движки по-разному делят DECIMAL).

- **Попытки каждые десять минут с 01:05 до 04:55**, до первой, решившей ночь.
  Копия сравнима, если равна silver или отгружена позже его последней
  пересборки больше чем на пять минут (`MARGIN`); иначе она может быть прежним
  silver, и попытка уступает следующей. Раз в час, как было, не годилось:
  воркер тоже отгружает раз в час, все четыре попытки стояли на одном
  расстоянии от его отгрузок, и при одном изменении silver в час примерно
  каждая шестая ночь проходила бы мимо всех четырёх. Пока это была строка в
  дайджесте, промах ничего не стоил; теперь это ложная страница.
- **Расхождение** — CRITICAL под прежними именами, `ch_silver_roundtrip` и
  `ch_engines_gold_*`, страница сразу. Gold сравнивают и тогда, когда silver
  разошёлся: это другая находка.
- **Чистая ночь** журналится и объявляет решённым то, чем этот слой будил.
- **До 04:55 не сравнили** — воркер не отгрузил, нет `KS_CH_URL`, ClickHouse не
  отвечает, оба Gold пусты, сравнение упало: последняя попытка файлит
  `gold_values_unwatched`, CRITICAL, и будит. Прогон несёт `error_message`:
  возраста не двигает и ничего не решает.
- **Судья не запускался** — канарейка, 30 ч; web, проспавший ночь, судит вскоре
  после старта, если последнему вердикту больше 26 ч (`CATCHUP_CHECKS`).
- **По просьбе человека** (кнопка алерта, `/api/jobs/rust_shadow_check/trigger`)
  судит в любой час. Днём заказы идут, и копия часто ещё не сравнима: это WARN
  `ch_reconcile_pending`, не страница.
- `rust_live_stale` (копии больше 3 ч) и `rust_live_failing` — WARN по строкам
  состояния воркера: они говорят почему, а не что.

Архив судит по-прежнему `dq_mirror_landing` в 07:30 (`reconcile_ch_history`,
только чтение): бакеты ниже вотермарки копии, ноль. Сам он ничего не чинит:
потерянную ниже вотермарки строку довозит следующая часовая отгрузка по
разнице id, и тогда сверка пишет INFO `ch_history_selfhealed` вместо CRITICAL;
человек нужен, только если бакет длиннее, чем в Postgres, или версию потерял и
сам Postgres. Проверено на живой паре PG 17.2 + CH 24.8.14.39 (август 2026, ещё
питоном): 730 дней, 5 225 ячеек в обоих движках, **0 расхождений**, включая
374 дня, где uniqExact-свёртка законно не равна сумме мелких строк; архив —
12 000 унаследовано + 40 инкрементом, удалённая строка поймана и находка не
исчезает при повторной сверке.

**ClickHouse обязателен на параллельный период** (OD-08 (a), 30.09.2026).
После шага 13 это единственная независимая переагрегация Gold: `reconcile_gold`
удалён в S14-12, а `pg_gold_internal_check` спрашивает Postgres о нём самом.
Поэтому ночь, в которую двух Gold не сравнили, говорит это одним именем —
`gold_values_unwatched`, CRITICAL, — и держит `ch_silver_roundtrip` и
`ch_engines_gold_*` как были, а не объявляет их решёнными
(`gold_unverified_conditions`); и архив так же: прогон, не посчитавший бакеты
(`ch_history_unreachable`, `[]` без `KS_CH_URL`, исключение), держит
`ch_history_buckets`, который закрывает только человек
(`history_unverified_conditions`). Утро, на котором ClickHouse не сверили с
KeyCRM, — другой слой, `reconciliation_ch`, и другая строка в канарейке (см.
«How a failure reaches a human»); что такого утра не было, говорит не снимок
`/api/health`, а `deploy/daily_soak/22_reconciliation_ch_history.sql`. Соак D8
читает и утренний прогон, и ночной вердикт, а прогон, в котором ClickHouse
только не сравнивали, — как UNKNOWN, не как расхождение хранилищ.

**База `history` в прод-CH заведена и работает** (проверено 17.09.2026;
до этого здесь стояло «не существует», и запись читалась как «шаг 6 ещё не
включён»). Платформа выполнила те две строки — `CREATE DATABASE history` и тот
же GRANT, что у bronze/silver/gold. Замер: 52 448 строк, id 1…52 448 без
пропусков, 6.75 МиБ; вотермарка `clickhouse.order_versions` свежая,
`failures_since_ok = 0`, суточная `reconciliation_ch` — PASS.

**Где проходит граница с платформой.** `ks-clickhouse` — контейнер проекта
`ks-data-platform`, и на этом хосте живут ещё два чужих проекта. Но базы
`bronze`/`silver`/`gold`/`history` внутри — **наши**: грант `ks_app` несёт
полный набор (`SELECT, INSERT, ALTER, CREATE/DROP TABLE, TRUNCATE, OPTIMIZE`),
и владелец подтвердил 17.09, что право писать и удалять там за нами, как и
перезапуск самого контейнера. Что остаётся платформе — конфигурация сервера и
его тома. То есть граница между **сервером** и **нашими данными в нём**, а не
по контейнеру целиком.

`history.order_versions` — append-only и без верхней границы по замыслу. Это
не нарушение правила «всё, что копится, объявляет свой предел»: при ~100
строках в день и ~190 байтах на строку это ~7 МБ в год, и предел здесь —
арифметика, а не политика. Если темп когда-нибудь изменится, ретеншен тут наш
и делается на месте.

### Вкладка /traffic: слой, который убрали, а не скопировали

**С S14-05 шага 14 вкладка читает только Postgres** — каждый её метод,
разбивка органики и «Тільки піксель» тоже, одним роутером `_traffic_run`:
`KS_READ_TRAFFIC` движок больше не выбирает (до S14-15 его читала только
готовность шага 13 на `/api/warehouse/status`), сбой — отказ 503
`surface=traffic` (см. «A read whose engine fails is refused»).
Ниже — история переноса и блоки вкладки.

`KS_READ_TRAFFIC=postgres` переводит все пять методов вкладки. Две из них
читали `gold_daily_traffic`, которой в Postgres нет — **и не будет**.

Обе читающие функции этот Gold **сворачивают**: `SUM(orders_count)` и
`SUM(revenue)` по подмножеству его же первичного ключа. А `silver_order_utm`
ключевана `order_id`, то есть строго 1:1 с заказом, — значит заказ лежит ровно
в одной ячейке, и свёртка ячеек есть та же арифметика, что агрегат по строкам
под ними. Это совпадение **по построению**, а не «до копейки по замеру», как у
бренд-таблицы `/marketing`. Поэтому оба движка читают `silver_orders LEFT JOIN
silver_order_utm` (одно тело, правило 1), и хранилище не получило ни
производного слоя, ни деривера внутри голдового тика, ни сверки, которая бы его
стерегла. Слой, которого нет, не может протухнуть в одном движке и не протухнуть
в другом.

Видимое следствие: **у `gold_daily_traffic` не осталось ни одного читателя**,
а перестраивается она каждый складской тик. Это не безобидно — именно она была
крупнейшим источником роста файла DuckDB: 3.86 M хранимых строк за 5 781 живой,
667× амплификация, ~90 МБ в день до починки инкрементальной перестройки.
Выбросить её — решение владельца, здесь оно намеренно не принято.

**Пиксель не называет площадку.** `_fbp` и `ttp` — наши собственные
first-party куки: пиксели Meta и TikTok ставят их любому посетителю, кто бы
его ни привёл. До 08.09.2026 классификатор возвращал по ним `facebook` и
`tiktok` соответственно, то есть канал выбирался порядком двух `if`, а не
поведением посетителя. Замер на проде: **1 969 из 2 210** розничных
pixel-only заказов за 180 дней (**₴4.55 млн**) несут **обе** куки — вся эта
сумма лежала в слайсе «Facebook» на графике платформ и лежала бы в «TikTok»,
будь строки написаны в другом порядке. Теперь `pixel_only` отдаёт платформу
`other`; какой пиксель сработал, по-прежнему видно в колонке улик
(`_build_evidence`), где утверждению такой силы и место. Тип трафика не
тронут: прогон обеих версий по всем комментариям за 180 дней даёт 2 210
переносов платформы и **ноль** смен `traffic_type`.

**`unattributed` — не `other`, и это две разные незнания.** `other` —
источник, о котором нам *сказали*, но который мы не научились называть (`qr`,
`novaposhta`, `rivo`: ~26 заказов за 180 дней). `unattributed` — когда не
сказали ничего: сработали наши пиксели и ни один параметр не говорит,
откуда покупатель. Пока они делили один ключ, ₴1.36 млн «не знаем» лежали
под словом, читающимся как «прочие мелкие каналы». Ключ живёт в семи местах:
две ступени классификатора, `_PLATFORM_EXPR`, валидация платформ в API, два
списка фильтра на фронте и `traffic.platform.unattributed` для отчёта.

Подпись сектора и ось графика держат короткое «Источник не определён», а
скобку про пиксели несут легенда и подсказка — там есть место, а на секторе
круговой диаграммы его нет.

`platform` материализована в `silver_order_utm`, а перепарсинг трогает только
заказы с изменившимся `updated_at` — поэтому правка правил классификации
доезжает до экрана лишь после `POST /api/traffic/reclassify` (он же доносит
результат до Postgres через `reparse_router`). Без этого вызова старые
строки продолжают называть Facebook то, что классификатор уже так не считает.
Проверено на проде 09.09: со сменённым классификатором, но без перепарсинга,
`unattributed` показывает 25 заказов — ровно те, у кого строки атрибуции нет
вовсе и кого размечает SQL-подстановка, — а 600 Facebook и 45 TikTok стоят на
месте.

**Прежде чем переклассифицировать — прогон вхолостую и снимок** (DN-15, к
решению OD-06). Реклассификация и будущий полный разбор в Postgres (шаг 9)
перезаписывают единственную запись того, что вкладка и понедельничный отчёт
говорили о старых заказах, а истории вердиктов нет нигде. Парсер и
классификатор вынесены дословно в `core/utm_classify.py` — миксин держит те же
имена на те же функции, а `tests/unit/test_utm_classify_golden.py` хранит
выходы до переноса литералами: правка правила — это решение о
реклассификации, а не рефакторинг, и кортеж в голдене меняется в том же
коммите. `scripts/utm_reclassify_dryrun.py` читает `bronze.orders`,
`silver.order_utm` и `silver.orders` одной READ ONLY REPEATABLE READ
транзакцией, пересчитывает каждый вердикт в памяти и раскладывает изменения
по причинам: `rule_change` (достаёт только реклассификация — это и есть вопрос
OD-06), `orphaned` (комментарий опустел, DELETE уберёт строку навсегда),
`pending` и `unparsed` (их и так разберёт следующий тик) — с заказами и
гривнами за 12 полных недель, для `retail` и для всех. `--snapshot` сохраняет
таблицу целиком в gzip-CSV и печатает sha256. **Он не пишет ничего, кроме
этого файла**, и это держится не словами: `KS_PG_DSN` он не читает вовсе
(только `KS_PG_READONLY_DSN` или `KS_READONLY_PASSWORD` для `ks_readonly`),
логин с любым правом записи — своим или роли, в которую он может `SET ROLE`,
включая последовательности, `CREATEROLE` и `CREATEDB` — отвергается до первой
строки (что у `ks_readonly` после всех ревизий таких прав нет, CI спрашивает
каждым прогоном), а перед концом транзакции сервер спрашивают, выдал ли он ей
номер — номер выдаётся на первой записи, и выданный откатывает прогон. Тесты
гоняют весь `main()` в свежем интерпретаторе под audit-хуком
(`tests/write_audit.py`) с `KS_PG_DSN`, направленным в пустой порт, и требуют,
чтобы DuckDB — его записи хук не видит, они идут из C++ — не был даже
загружен; и заставляют скрипт писать в настоящий Postgres — сервер отказывает,
а без READ ONLY запись откатывает проверка номера.

**Первый оператор транзакции — `LOCK ... IN ACCESS SHARE MODE`** на все три
таблицы. Снимок REPEATABLE READ фиксирует первый *читающий* оператор, а
TRUNCATE не MVCC-безопасен: снимок, взятый до коммита тика Silver и
дождавшийся его, читает `silver.orders` или `silver.order_utm` пустыми.
Воспроизведено с настоящим `rebuild_silver`: exit 0, «no orders» за все
12 недель, а с `--snapshot` — файл на 0 строк, «сверенный» с таблицей.
LOCK снимка не фиксирует и пережидает тик; пустой Silver рядом с непустой
бронзой всё равно роняет прогон (exit 1). С A23 (11.11.2026) Silver и Gold
чистятся `DELETE`, а не `TRUNCATE`: LOCK тика больше не ждёт, снимок читает
предыдущий Silver целиком, а проверка пустого Silver остаётся страховкой. Платформы в отчёте — в именах
вкладки: Google делится на `google_ads`/`google_organic` одной функцией
`core.utm_classify.tab_platform`, которую зовёт и `get_traffic_analytics`.

**Проверен на той самой копии 31.08** (46 979 заказов, 32 656 вердиктов,
загружена в одноразовый PostgreSQL 17.2 и прочитана как `ks_readonly`): 3 769
вердиктов, ровно число из дизайна, все `rule_change` и все только по
платформе — 2 961 `pixel_only/facebook`, 318 `pixel_only/tiktok` и 490
`unknown/other` уходят в `unattributed`. За 12 недель это 1 392 розничных
заказа и ₴3.13 млн, переезжающие в «источник не определён». Снимок
удерживается 0.45–0.68 с, весь прогон ~1.8 с; файл побайтно одинаков между
прогонами и возвращается `COPY FROM` без единого расхождения. Цифры на сегодня
даёт только прогон на проде — это и есть вход для OD-06.

**The verdicts now have a history: `app.order_channel_verdicts`** (revision
0036; owner decision D12: it lands before any reclassify). After each parse
commits, `pg_utm_parse` appends a row for every order whose verdict first
appeared (`first`) or moved (`change`, or `reclassify` when a full parse moved
it), with `rule_version` — `core.utm_classify.RULE_VERSION`, held to the
goldens by `tests/unit/test_capture_verdicts.py` (`GOLDEN_SHA256`,
append-only), or `pre-r1` on a `first` verdict today's rules do not make. A
rule change therefore bumps the version in the same commit as the golden;
`r2` (PR #380, the Meta cookies' labels below) was the first. **D12 is in the code**: a full parse first
logs what the table holds (an incremental capture, so the seed if the log is
empty), and is refused — the reclassify door's 409, `UNLOGGED_REFUSAL` —
when that was not kept: the switch off, or the capture failing. Only the
CLI's `--force-ship` passes it. The full parse's log line carries
`verdicts_logged`, for what it moved. Before a reclassify on production:
`capture.app.order_channel_verdicts` in `meta.mirror_state` at
`failures_since_ok = 0`, and the log's distinct orders at least
`silver.order_utm`'s rows. See "The analysts' captures".

**Куки Meta без подчёркивания** (12.11.2026, правила `r2`). С конца сентября
2026 шаблон комментария пишет поле на строку и подписывает куки пикселя Meta
`fbp:` и `fbc:`, а разбор искал только `_fbp`/`_fbc`: в `silver.order_utm` за
сентябрь 594 `fbp` и 295 `fbc`, за октябрь и ноябрь ни одной. Ничего не упало,
просто замолчали два правила: «`_fbc` без источника и канала → `paid_likely`,
facebook» и «один `_fbp` → `pixel_only`». Теперь `fbp`/`fbc` читаются как
`_fbp`/`_fbc` везде, где читалась сама кука (`_KEY_ALIASES` в
`core/utm_classify.py`): в блоке `UTM:`, парой запроса и голой парой; при двух
написаниях в одном комментарии выигрывает первое. Порядок разбора прежний:
если метки есть в URL посадочной, остальные строки не читаются, как не
читались и `_fbp:`. Это правка правила, а не рефакторинг: `RULE_VERSION`
стал `r2`, а `PARSE_GOLDEN_FB_LABELS` держит новые ответы на выдуманных
комментариях. Отдельный список, потому что `PARSE_GOLDEN` по позициям
сверяется с записанными ответами DuckDB; хеш `GOLDEN_SHA256` поэтому обходит
все списки голдена, а не два названных. Заказы, разобранные раньше, хранят
вердикт `r1` до реклассификации. Её запуск — решение владельца, как и судьба
самого правила: `fbc` ставит любой переход по ссылке с `fbclid`,
органический тоже, так что «вероятно реклама» — утверждение правила, а не
замер. Прогон вхолостую на проде 13.11.2026: с правилами `r1` расходится
ноль строк; с `r2` реклассификация перепишет 1 150 из 35 054, вердикт
сдвинется у 170, остальные только получат `fbp`/`fbc`. С сентября парсер
читает каждую строку `fbp:` (1 149) и `fbc:` (587). За 12 недель
17.08–08.11 62 розничных заказа на ₴131 029 уходят из «источник не
определён» в facebook/`paid_likely` (55 из `pixel_only`, 7 из `unknown`), и
ещё 41 на ₴94 814 — из `unknown` в `pixel_only`. Снимок до реклассификации —
`/root/utm-snapshots/order_utm-20261113-175758.csv.gz`.

**Клик Google и клик Meta без меток** (16.12.2026, правила `r3`, решение
владельца). Две правки правила, которые раньше откладывались как «судьба
правила — решение владельца» (абзац выше):

- **`gclid`, `gbraid`, `wbraid` без UTM → `paid_confirmed`, google.** Google
  ставит их только на клик по объявлению. Чекаут пишет их отдельной строкой
  `gclid: …` рядом с `utm_lang:` и куками, а разбор их не читал: такие заказы
  падали в куки — с 19.10 по 16.12 90 заказов сайта, из них 76 в
  `pixel_only`. Заказы брендового поиска приходят именно так, без UTM. Ключи
  читаются голой парой и в блоке `UTM:`, но не из строки запроса: найденная
  там пара отменила бы чтение голых строк, а чекаут и так вырезает метки из
  `landing_page` (`_GOOGLE_CLICK_IDS` в `core/utm_classify.py`).
- **`_fbc`/`fbclid` без UTM → `pixel_only`, unattributed** (было
  `paid_likely`, facebook). `fbclid` Meta ставит на любой переход из
  Facebook и Instagram — ссылка в профиле, сторис, ссылка менеджера, — а
  реклама магазина размечена UTM. Проверено 16.12 по GA4: `checkout_id` в
  комментарии — это `transaction_id` UUID-покупки, которую чекаут шлёт в GA4
  (см. дубли покупок Chekly), так что заказ находится в GA4 вместе с сессией.
  Из 77 найденных «вероятно платных» заказов 19.10–16.12 (кроме дней колеса
  фортуны, ниже) рекламой Meta GA4 назвал 3; органика Instagram/Facebook —
  26, прямые — 25, Google Ads — 11. Недельный отчёт подрядчика читал этот
  тип как рекламу Meta: за 08–14.12 «ймовірно платний трафік» — 42 заказа на
  ₴105K, из них реклама Meta — 10 на ₴31K.

Порядок правил: явные UTM → клик Google → куки и клик Meta. `paid_likely`
остался только за generic-фоллбеком (`medium` cpc/paid/ppc от источника без
правила). Подсказки вкладки (`traffic.paidLikelyDesc`, `traffic.pixelOnlyNote`
и соседние) переписаны под это, а `_build_evidence` подписывает `_fbc` как
куку клика Facebook/Instagram, а не как клик по рекламе. В Rust-копии
(`rust/crates/ks-worker/src/utm.rs`) то же; контракт перегенерирован.
`tests/integration/test_pg_utm_parse.py` сверяет разбор с записанными ответами
DuckDB, а записать их заново нельзя: четыре сдвинутых вердикта названы там в
`_MOVED_SINCE_DUCKDB` с проверкой, что DuckDB хранил именно старый.

Оценка по проду 16.12 (запросом только на чтение, не прогоном вхолостую):
реклассификация сдвинет около 1 215 из 36 246 вердиктов — 1 086
`paid_likely`/facebook → `pixel_only` (за 12 недель 21.09–13.12 это 203
розничных заказа на ₴489K) и 129 → `paid_confirmed`/google (124 на ₴346K;
из них 110 из `pixel_only`, 10 из `unknown`, 9 из `paid_likely`). Запуск — как
всегда: прогон вхолостую и снимок, потом `POST /api/traffic/reclassify`.

**Почему «вероятно платных» было так много в отдельные недели: колесо
фортуны.** Пока в теме сайта включено колесо фортуны, переход к оплате идёт
через кнопку колеса прямой ссылкой на чекаут, мимо скрипта Chekly, который
добавляет к ссылке метки (`utm_*`, `gclid`, `fbclid`, `landing_page`,
`referrer`, `_gl`). Такой заказ приходит с `utm_lang: en` из ссылки и без
`landing_page`, а куки `_fbp`/`_fbc` чекаут читает сам с общего домена. Так
было каждый день колеса: 9–22.11 (7–22 заказа в день, большая часть заказов
сайта) и 11–13.12 (44 из 68), а в остальные дни с 01.10 — один заказ. Правится в теме магазина
(`koreanstory-shopify`), не здесь.

**Три решения на карточке ROAS, каждое — утверждение, которого не считали.**

- Выручку карточка берёт из **своего же** ответа (`blended.revenue`), а не из
  `/api/summary`. Тот применяет фильтры шапки, а `/api/traffic/roas` не
  принимает ни одного — при выбранном Instagram сверху стояло ₴1 356 330, а
  ROAS под ним считался от ₴3 602 560, вдвое с лишним. Сам ROAS остаётся
  общим по аккаунту (расходы вносятся по платформе, а не по источнику), и при
  активном фильтре источника карточка это говорит вслух.
- `bonus_tier` — **ключ** (`plus_30`…`none`) и `None`, когда делить было
  нечего. Была английская фраза, которую фронт печатал как есть и сравнивал с
  собственным *переведённым* ярлыком, так что подсветка строки работала только
  в английском; а дефолт «No bonus» при нулевых расходах — а они нулевые
  всегда — выводил на экран вердикт из пустоты.
- Ввод расходов ходит в `/api/expenses`, то есть во вкладку **expenses**, а
  страница гейтится на `traffic`. Форма, кнопка и корзина обёрнуты в
  `ProtectedSection` (`edit` и `delete` соответственно), а отказ записи теперь
  виден тостом: раньше единственная запись на вкладке падала молча.

**Фильтры шапки, которых вкладка не применяет, на ней не показываются.**
`utils/pageFilters.filtersForPath` — одна карта на два читателя: `FilterBar` не
рисует контрол, `useQueryParams` не кладёт параметр в запрос. Категория, бренд
и промокод не доезжали до эндпоинтов `/traffic` никогда (FastAPI молча роняет
лишние query-параметры), и выбор их не менял на странице ровно ничего.
Остальные вкладки намеренно не тронуты — сузить любую из них значит сперва
проверить её эндпоинты.

**С 4.11.2026 вкладка — три раздела, у каждого свой путь** (`utils/trafficTabs`,
`SectionNav`; владелец оценил ленту из девяти блоков на 2 из 10): «Воронка»
(`/traffic`, Google Analytics), «Продажи по каналам» (`/traffic/sales`: итоги по
типам трафика, динамика, платформы, органика, «только пиксель») и «Кампании и
реклама» (`/traffic/campaigns`: кампании по меткам, заказы с метками,
окупаемость). Путь, а не состояние: раздел открывается ссылкой, и по пути
карта решает фильтры. Воронке — только `period`: GA4 не видит ни типа продаж,
ни источника заказа CRM, поэтому их нет ни в шапке, ни в запросе (`sales_type`
`useQueryParams` теперь тоже кладёт только там, где он есть в карте). Двум
другим — `period`, `sales_type`, `source_id`. Под ссылками раздела — период
словами («Период: 1–31 октября 2026») и одна фраза о том, какие фильтры
действуют — на воронке только когда в шапке выбран не розничный тип продаж
или источник, иначе её нечем удивить; даты считает `utils/periodDates` тем же
правилом, что `core/filters.parse_period`.

**Ревизия 0018** привозит две таблицы, которых действительно не хватало:

- `silver.order_utm` — **отгружается, а не выводится**: её тело не SQL, а
  питоновский парсер (`refresh_utm_silver_layer` разбирает `manager_comment`
  регулярками, `_classify_traffic` выносит вердикт). Вывод в SQL был бы второй
  реализацией классификатора, расходящейся с первой в день правки любой из них
  — аргумент `app.manager_classifications` этажом ниже. Едет **тиком Silver**
  (`core/pg_order_utm.py`), а не часовой семьёй: отсутствующая строка UTM не
  читается как «нет данных», она проваливается через `COALESCE` в `organic` и
  двигает paid/organic-разрез на графике. Отгрузка **последняя в тике**, после
  всех деривации — из неё в Postgres ничего не выводится, и её отказ не должен
  стоить выручковый Gold, который `/summary` и `/marketing` читают с 28.08.
- `app.manual_expenses` — **ноль строк в проде** (замер 07.09.2026), то есть
  расходная половина ROAS никогда не имела входа: `has_spend_data` всегда false,
  `blended_roas` всегда null. Таблица заведена всё равно, потому что запрос не
  может присоединить несуществующую таблицу, и оба движка обязаны отвечать
  одинаковым «нет данных», а не ошибкой из одного из них. Едет часовой
  `replicate_operational`; час отставания на цифре, которую сейчас никто не
  вводит, — не проблема, а если владелец начнёт вводить, починка в одну строку:
  отгружать тиком Silver рядом с UTM.

**Сверка UTM читает обе стороны целиком, а не отпечатками.** Отпечаток
суммирует числа и *длины* текста — верный инструмент для 46 487 заказов, и
неверный здесь: таблица почти целиком текстовая, и переименование кампании
`spring` в `autumn` не меняет ни числа, ни длины. 32 905 строк, допуск ноль,
раз в сутки, слой `mirror_landing`.

**Четыре дефекта, найденных при переносе** — каждый настоящий и на DuckDB:
`any_value(u.utm_source)` по колонке, по которой не группируют; `SELECT
COUNT(*) FROM ( ... )` без имени производной таблицы; `ORDER BY` без добивки
под `LIMIT`/`OFFSET`, из-за чего две кампании с равной выручкой попадают на обе
страницы или ни на одну; и `SUM(revenue)` по выручковому Gold без предиката
свёртки — в Postgres это считает каждый заказ дважды и **делит ROAS пополам**.

**С S14-15 шага 14 `silver.order_utm` пишет только разбор в Postgres.**
Копия из DuckDB (`core/pg_order_utm.py`, `ship_order_utm`,
`ship_after_reparse`), разбор DuckDB (`refresh_utm_silver_layer`) и режим
`KS_UTM_PARSE` удалены: деривация кончается `parse_incremental_locked`, четыре
двери зовут `reparse_router` без стора — `parse_full` для reclassify и CLI,
`parse_incremental_locked` для остальных, — блок `utm_parse` и канарейка
`utm_parse_mode_invalid` ушли, строка «→» находок `pg_order_utm_*` — та, что
была при `postgres`. Двери проверены по поведению в
`tests/unit/test_utm_parse_doors.py`: `/refresh`, `/reclassify` и CLI над
Postgres, с отказом на усечённой бронзе; разбор держится литерала того, что DuckDB писал на золотых фикстурах
(`tests/integration/golden/utm_parse.json`). Ниже — история.

**Перепарсинг UTM обязан отгружаться сам.** Три админских эндпоинта и
`scripts/backfill_utm.py` переписывают `silver_order_utm` в DuckDB, **не помечая
склад грязным**. Пока вкладка читала DuckDB, это было безобидно — она читала ту
самую таблицу; теперь она читает Postgres, и без отгрузки админ, только что
сменивший правила классификации, увидел бы на странице предыдущие. Все четыре
зовут `reparse_router` (DN-19), который при `KS_UTM_PARSE=duckdb` — по
умолчанию — и есть `ship_after_reparse`: под `PG_LAYER_LOCK` (планировщик
отгружает ту же таблицу, и две переплётшиеся TRUNCATE+INSERT оставят ту копию,
что закоммитилась позже, под свежей OK-вотермаркой — включая копию, прочитанную
*до* перепарсинга), с ограниченным ожиданием лока (под ним ходит сетевой
ClickHouse-шиппер, а три из четырёх вызывающих — HTTP-хендлеры) и никогда не
бросая, потому что работа в DuckDB уже удалась. Тест обходит AST: функция,
зовущая `refresh_utm_silver_layer`, обязана звать роутер.

**Отказ шиппера пишется в вотермарку** (`_record_failure` из `core/pg_landing.py`),
и внутрь гарда занесены `get_pool` с `require_revision`: `SchemaVersionError` от
деплоя web раньше migrate — именно та узнаваемая поломка, которую сверка иначе
доложила бы как тысячи расхождений строк, то есть симптомом вместо причины.
Соседние *деривированные* слои (`rebuild_silver`, `rebuild_gold`) так намеренно
не делают и правы: их можно пересчитать, а это копия состояния, которое есть
только у DuckDB.

**`KS_UTM_PARSE=postgres` переносит разбор в Postgres** (шаг 9, DN-19; по
умолчанию `duckdb`, и тогда не меняется ничего). Нужен `KS_PG_DERIVE=own`:
последний шаг деривации — `parse_incremental_locked` из `bronze.orders`, в
своём `try` после строки журнала, так что сбой Gold его не останавливает, а
его сбой пишется в вотермарку `silver.order_utm`, а не в вердикт деривации.
`PG_LAYER_LOCK` он берёт сам, уже после того как деривация его отпустила:
лок не реентерабелен, и внутри `async with` деривации разбор ждал бы сам себя
`LOCK_WAIT_S` и записывал отказ каждый прогон. Тик DuckDB перестаёт
отгружать, двери зовут `parse_full` (reclassify и CLI — те, что делают
DELETE) или `parse_incremental_locked`, а `/api/health` публикует
`silver.order_utm` среди наблюдаемых таблиц со своим `max_age_s`. Разбор
DuckDB не останавливается нигде, поэтому откат — снять переменную: следующий
тик отгрузит копию, которая всё это время была актуальной. Неизвестное
значение или `postgres` без `own` работает как `duckdb`, публикует ошибку в
`utm_parse` и будит канарейку `utm_parse_mode_invalid` — web не падает, он
единственный синкер. Рычаги находок `pg_order_utm_*` следуют режиму: при
`postgres` строка «→» — вотермарка `silver.order_utm`, затем
`POST /api/traffic/refresh` или `/api/warehouse/refresh` (деривация кончается
тем же разбором), а копию комментария в DuckDB она не предлагает — этот
разбор DuckDB не читает. При `duckdb` и строка, и описания прежние байт в
байт. Тест обходит `core/`, `web/`, `scripts/`, `bot/` и
`deploy/` до неподвижной точки и читает каждое имя через `import … as`,
которым его связали: ни одна функция вне `core/pg_order_utm.py` не доходит до
отгрузки иначе как из ветки `duckdb` проверки `parses_in_postgres()`. Чего
обход вызовов не видит — отгрузку, переданную значением без вызова, и имя
отгрузки строкой (`getattr`, импорт по пути), — запрещено отдельными тестами.
Имя, вычисленное во время работы, не увидит никакой обход.

**Индексов по `platform` и `traffic_type` на этой таблице нет** (ревизия 0019
сняла их). Каждый предикат вкладки оборачивает колонку в `COALESCE` с запасным
значением из `silver.orders.source_id` — такое выражение не есть `u.platform`, и
индекс по одной этой таблице его не обслужит. Проверено планом на проде
(`Seq Scan on order_utm`, фильтр после джойна) и грепом: сырых предикатов нет
нигде. `pg_stat_user_indexes` показывал 3 скана — это `count(*)` брал самый
маленький индекс для index-only scan, а не предикат.

**Новые клиенты по видам трафика — люди, а не заказы.** `/api/traffic/analytics`
отдаёт блок `new_customers` (`total`, `summary` по пяти карточкам,
`by_platform`, `by_traffic_type`): покупатели, чей первый заказ вообще попал в
период, на карточке того трафика, откуда пришёл этот заказ. «Новый» — это
`silver_orders.is_new_customer`, тот же флаг, что считает `new_customers` в
Gold, так что вкладка и карточки дашборда не спорят о том, кто новый. **Отдельный
блок, а не третье поле в бакетах**, потому что люди не складываются:
`is_new_customer` стоит на каждом заказе первого дня, и покупатель с двумя
заказами первого дня через два канала новый на обеих карточках и один в
`total`. Поэтому второй запрос отдаёт `DISTINCT (platform, traffic_type,
buyer_id)` и считается множествами в Python — свёртка счётчиков по группам, как
у заказов, посчитала бы такого человека дважды (та же причина, по которой Gold
держит строку-свёртку). Бакеты `{orders, revenue}` не тронуты: их целиком
сравнивают недельный отчёт по трафику и dry run реклассификации.

**Органика разложена по каналам** (`GET /api/traffic/organic`, блок «Органічний
трафік за каналами»). `organic` — один вердикт над очень разными вещами: замер на
проде 19.10.2026, 180 дней розницы, ₴14.1M органики — из них ₴9.0M заказы,
принятые менеджером в Instagram Direct без единой метки, ₴3.1M переходы по
ссылке в профиле, ₴0.9M email, ₴0.7M Telegram, ₴0.3M бесплатные объявления
Google. Канал — `core.utm_classify.organic_channel`, двенадцать ключей
`ORGANIC_CHANNELS`; **вычисляется при чтении из хранимых меток и нигде не
хранится**, поэтому правка правила не требует реклассификации (в отличие от
`classify_traffic`). Без вердикта (`traffic_type IS NULL`) органика возможна
только через COALESCE на источниках 1 и 2 — это и есть Direct и Telegram.
(And on source 7 since 2026-11-15: the offline store's counter sales, channel
`offline_store`, platform `offline_store`, shown "off-site" like Direct.) Email
делится на рассылки (Klaviyo: `utm_medium=klaviyo`/`campaign` или имя
«Campaign #N») и автоматические письма (всё прочее, включая Rivo и Shopify Email
— у последнего рассылку от цепочки по метке не отличить). Сторис —
`utm_medium`, начинающийся со `stories`.

У каждого канала: заказы, выручка, новые клиенты (множествами, по причине
абзаца выше), те же цифры за предыдущий период равной длины
(`_comparison_window`) и до 20 строк внутри **в форме отчёта GA4 «Привлечение
трафика»** — `source / medium`, под ним кампания и `utm_content`
(`organic_detail`; source и medium в нижнем регистре, кампания как написана);
`details_total` говорит, сколько их было всего. Заказ совсем без меток — своя
строка «без UTM-міток», а не пропуск: для Direct эта строка и есть ответ на
«что входит». Под названием канала — его группа в словаре GA4 (Organic Social,
Email, Organic Shopping, Referral; «поза сайтом» для заказов менеджера, которых
GA4 не видит), и подсказка «?» — таблица «канал → какие source / medium → группа».
Это **название, а не обещание**: сам GA4 раскладывает сырые метки по своим
правилам (`klaviyo / klaviyo` у него Unassigned), и подсказка это говорит.
Канал, продававший только в
прошлом периоде, остаётся в списке с нулями: это строка, которая нужна больше
всех. Итог блока равен карточке «Органічний» (тест держит). Метки сравниваются в
нижнем регистре **в Python, не в SQL**: `LOWER` в PostgreSQL зависит от
collation базы, в DuckDB — нет, и два движка сгруппировали бы кириллицу
по-разному. Имена каналов на фронте — интерполированные ключи
`traffic.organicChannel.*`/`…Desc.*`, и `test_frontend_locales.py` требует их
во всех трёх языках.

**«Тільки піксель» разложен по покупателю** (`GET /api/traffic/pixel-only`, блок
«Тільки піксель: хто ці покупці»). `pixel_only` — заказ сайта, до которого не
дошли UTM-метки, только кука пикселя Meta/TikTok; пиксель срабатывает и на 74%
органических заказов с метками, так что корзина значит «метка не дошла», а не
«привёл пиксель». Замер на проде 28.10.2026: в августе, когда шаблон
комментария потерял UTM, она выросла с ~30% заказов сайта до 70%, а органика
упала с 35% до 10%. Блок делит её на новых и повторных и для каждого покупателя
называет канал его **самого первого** заказа (`first_order_channel`: органика —
каналом органики, реклама — платформой вкладки, иначе `pixel_only`, `manager`,
`opencart`, `exhibition`, `unknown`). «Первый» — правило Silver для нового
клиента: любой источник и тип продаж, без отменённых, ничья — по id, поэтому
«новый» здесь совпадает с `is_new_customer`. Люди не складываются: покупатель с
пиксельным заказом в первый день и ещё одним позже есть и в новых, и в повторных.
За 30.04–27.10 розницы: 2 125 заказов, ₴4.94M; 689 новых (₴1.26M) и 1 006
повторных (₴3.68M), из них первыми пришли через Instagram Direct 193, ссылку в
профиле 99, рекламу Facebook 82.

**Воронка сайта из GA4** (`GET /api/traffic/funnel`, раздел «Воронка», `/traffic`).
Шаги — события GA4: начало сеанса → просмотр товара → корзина → оформление →
покупка; воронка закрытая и считает людей, поэтому дубли просмотров от
песочницы пикселя Shopify её не завышают. Только сайт: фильтры источника и
типа продаж сюда не доходят.

**Блок переделан 4.11.2026 по утверждённому владельцем макету** — первая
версия получила 2 из 10: «основной воронки как таковой нет (Вошли → товар →
корзина → оформление → покупка, Итог)». Арифметика — `utils/funnel`, фразы —
`utils/funnelText`, сам блок — `SiteFunnel`.

- **Сверху — конверсия и что она значит**, потом пять шагов полосами от общего
  левого края (синее — дошли, бледный хвост — были на прошлом шаге и не
  дошли), между полосами словами: «дошли 12,9 % · ушли 16 280 · больше
  всего», а под ними «▼ хуже обычного: было 48 %», только если шаг ушёл за
  колебания. «Было N» людей — только у первого и последнего шага, в конце
  строка «Итог». Изменение доли пишется «было X %», никогда относительными
  процентами.
- **«Хуже обычного» — z двух долей с поправкой на разброс GA4**:
  `OVERDISPERSION = 1.96` — дневные воронки сентября–октября 2026 разбросаны в
  1,96 раза шире биномиального (χ²/df). Без поправки тест назвал бы
  «заметными» 10 из 12 помесячных изменений конверсии. Ничего не утверждается
  при меньше чем 2 000 зашедших или 50 купивших (один день — ~1 100 и ~23,
  ±0,8 п.п. сам по себе), про группу меньше 200 человек и про долю из меньше
  чем 50 человек. Красный значит только «хуже», всегда со значком ▼.
- **Вывод — сначала факт, потом место, без «из-за»**: при конверсии в пределах
  колебаний — счётчики («Покупателей почти столько же, а зашедших на 13 %
  больше»), затем шаг, ушедший за колебания, и его цена в покупателях
  («корзина → оформление — минус около 100 покупателей»: доля тогда и сейчас
  × люди перед шагом × сколько прошедших его купило). При заметном изменении
  конверсии — шаг, сдвинувший больше всего покупателей (не самый «уверенный»:
  z растёт с числом людей), и состав трафика, если он дал не меньше пятой
  части изменения в ту же сторону (симметричное разложение по
  холодным/тёплым/другим). Состав говорится **долей сайта** («доля тёплых
  выросла с 33 % до 57 %»): до 11.11.2026 было «тёплых стало больше», а в
  октябре 2026 против 2025 тёплых стало меньше (21 940 → 19 592) при доле
  34 % → 56 %. Месяц в пределах колебаний и без сдвинувшихся шагов не
  получает ни строки: вердикт стоит рядом с числом.
- **«Купили» — люди, а не заказы**, и блок говорит это рядом с числом заказов
  сайта в CRM за те же дни (`useSiteOrders`: `/api/summary`, `source_id=4`,
  `sales_type=all`).
- **«Кто как проходит воронку»** — холодные и тёплые, каналы GA4 или
  устройства. ▼ в ячейке — доля шага заметно ниже, чем у остального сайта
  (сайт минус группа); «хуже обычного» в последней колонке — итог группы
  против её же итога тогда. Устройства меньше 1 % зашедших складываются в
  «Другие устройства» (смарт-ТВ — 0 корзин, похоже на ботов), строка не
  судится. Строки не складываются в «Весь сайт» (люди без канала, люди с
  заходами из двух каналов), и блок говорит, на сколько.
- **Состояния словами**: GA4 не подключён или не отвечает, данные устарели
  («показаны данные на 10:42»), последние два дня ещё досчитываются, год назад
  старше 14 месяцев, мало людей, период задом наперёд, нет визитов. В
  Storybook — по истории на каждое (`Traffic/SiteFunnel`), на условных
  числах (`test/funnelFixtures`), не на продовых.

**Меньше текста, 11.11.2026** (владелец: «слишком много текста на вкладке
воронка и ты теряешься, особенно если смотреть с телефона»). Каждый факт
говорится один раз. Вердикт конверсии — рядом с числом («было 2,33 % · в
пределах колебаний»), без заголовка-фразы, которая его повторяла. Фразы «где
уходит больше всего» нет: это слово «больше всего» у полосы. Что меняет
прочтение цифр (GA4 не отвечает, дни досчитываются, история короче периода,
мало людей) — строкой с иконкой в одном жёлтом блоке. Что читают один раз —
как считается воронка, кто холодный и тёплый, почему CRM не совпадает, — под
«?» или ссылкой (`HelpSheet`: снизу лист на телефоне, панель под кнопкой на
широком экране, цель 44 px). На телефоне разбивка — строки «конверсия · было»
с подписью группы, а ▼ в ячейке сказан словами («в корзину 9,5 % — ниже
остального сайта»); каналы GA4 остаются английскими, под ними наше слово
(`traffic.funnelChannelDesc.*`, `test_frontend_locales.py` требует его у
каждого канала, который сервис делит на холодные и тёплые). На макете при
375 px октябрь стал 206 слов вместо 368 и 1 277 px вместо 2 179.

**«Итог» на первом экране телефона, 11.11.2026.** Владелец выбрал вариант 4
макета. На проде «Итог» стоял на 954 px при экране 812 px.

На телефоне:
- сравнение — чип в строке заголовка (`CompareChip`, «⇄ 21–31 окт. ⌄»,
  подпись — `compareChip` в `utils/funnelText`); выбор — в листе с ролями
  radio;
- рамку теряет только ежедневное «ещё досчитывается» (`Notice.routine`);
  настоящие предупреждения остаются в рамке;
- цвета подписаны в первой строке «дошли · ушли», отдельной легенды нет;
- строка «Итог» говорит «из 1 000 зашедших купили N», в карточке числа — одно
  число;
- вывод уходит под «Итог» с заголовком «Что изменилось». Исключение — состав
  трафика: он одной строкой стоит под числом (`sayMixShort`). Без него октябрь
  против 2025 показывал на первом экране одни зелёные «лучше обычного», хотя
  покупателей стало меньше.

Широкий экран не менялся.

Замер на данных прода при 375 px, по низу букв «Итога»: вид по умолчанию —
975 → 690 px, октябрь против 2025 — 919 → 726. Видимая высота внутри Telegram
на телефоне 375×812 — оценка ~700–725 px, не замер.

/traffic теперь ведёт кнопку «Назад» Telegram, пока открыт лист
(`useTelegramBackClosesLayers`). Раньше «Закрыть» в шапке закрывало весь
дашборд вместо листа.

- **Читается вживую из GA4 Data API** (`core/ga4.py`, `runFunnelReport`
  v1alpha), без таблицы в базе. Доступ — сервисный аккаунт `ga4-reader` с
  ролью «Читатель» на ресурсе и без ролей в проекте Google Cloud; JSON-ключ
  лежит на хосте в `/root/secrets/key-api-bot/` (вне дерева — репозиторий
  публичный), права 640 с группой `appuser` контейнера, и монтируется в web
  папкой на `/run/secrets/ks` только на чтение. `KS_GA4_PROPERTY_ID` и
  `KS_GA4_KEY_FILE` — в compose. Без файла маршрут отвечает 503 «GA4 is not
  configured», и блок так и пишет; в Google ничего не уходит. Подпись токена —
  `cryptography`, единственная новая зависимость.
- **Три окна за раз**: период, такой же перед ним и те же даты год назад; на
  окно две воронки (по группе каналов сеанса, чья итоговая строка — весь сайт,
  и по устройству) — шесть запросов параллельно
  (`web/services/ga4_funnel_service.py`). Ответ держится час в процессе, не
  больше 64 ответов (по 32 периода на каждый охват страны), и при
  недоступном GA4 отдаётся последний с `stale: true` — ради квоты GA4 на
  ресурс в час, не ради скорости.
- **Тип трафика решается при чтении** (холодный: Paid Social, Cross-network,
  Paid Shopping/Other/Video, Display; тёплый: Direct, Email, Organic Social,
  Organic Search, Paid Search, Organic Shopping; остальное — «другой»), так
  что деление меняется без перезаписи.
- **Чьи заходы считать — фильтр самой воронки, по умолчанию Украина**
  (12.11.2026, владелец: «мы можем добавить фильтр»). Из-за границы заходят
  в основном боты. Замер в тот день: всё, кроме Украины и «(not set)», —
  17 % зашедших в сентябре, 24 % в октябре, 30 % за 1–10 ноября, покупки в
  0,4 % случаев. Это краулеры из США (открывают товары, не покупают), поток
  из Китая (открывает сайт и только) и с начала ноября заходы на 1–3
  секунды из Бразилии, Вьетнама, Мексики и ещё десятка стран. С ними
  «зашли» в октябре выросли на 13 % против 5 % по Украине, а конверсия за
  1–10 ноября была 1,85 % вместо 2,47 %.
  `country=ua` (по умолчанию) оставляет Украину и «(not set)» — тех, кого GA4
  не определил: они покупают (117 покупок в октябре против 938 по Украине).
  Настоящие покупатели из-за границы, около 5 %, уходят вместе с ботами.
  `country=all` — как в самом GA4. Фильтр — `dimensionFilter` на весь отчёт,
  а не условие первого шага: так каждый шаг равен разбивке по странам
  (1–10 ноября: 8 559 зашли и 212 купили против 8 567 и 212 в сумме
  разбивки; восемь — люди с обоими значениями).
  Переключатель стоит в строке «Период: …» под ссылками разделов
  (`FunnelCountryFilter`): чип с листом на телефоне (`ChoiceChip`, тот же,
  что у сравнения), два сегмента на широком экране. Отдельный ряд в шапке
  опустил бы «Итог» с первого экрана. Строка стала выше на 11 px (21 → 32);
  период через границу месяца в одну строку с чипом не помещается, и чип
  переносится (+40 px). Выбор живёт в сторе фильтров (`funnelCountry`) и
  входит в ключ кэша сервиса.
- **Воронки GA4 видят только 14 месяцев** — максимум для обычного ресурса.
  4.11.2026 они начинались с 2025-09-04 — ровно 14 месяцев назад, по дням, а
  не с начала месяца, — а январь–август 2025 приходили пустыми; агрегатные
  отчёты при этом хранят всю историю. Сравнение с
  прошлым годом блок прячет, если те даты старше `earliest`. О днях вне
  `earliest`…сегодня (по Киеву) GA4 не спрашивают вовсе (`asked_window`):
  ответ от этого не меняется, а окно без таких дней — нули без запроса.
  Дашборд пропускает диапазон задом наперёд и дни раньше 2015-08-14, первого
  дня GA4. На них GA4 отвечал 400 (замер 4.11.2026), и блок писал «не
  отвечает».
- **Трендовая воронка GA4 — не дневная**: на отрезке она считает человека
  один раз, в первый его день (за 01–02.10.2026 «вошли 2-го» 1 428 против
  1 552 у воронки одного дня). Ряд по дням — только воронкой на каждый день.
- **History is kept in the database since revision 0036**: each closed day,
  ISO week and month, both scopes, by channel group and by device, in
  `app.ga4_funnel` (job `ga4_capture`, see "The analysts' captures"). Its
  first runs backfill what GA4 still holds, oldest first; anything older was
  lost before then except the owner's safety export (monthly and weekly from
  September 2025 by channel and device, daily by channel) in the files of the
  artefact «Воронка сайта KoreanStory», in another shape and not loaded.

### Вкладка /expenses: половина уже стояла, и один веер ценой ₴314K

**С S14-07 шага 14 вкладка читает только Postgres**: `KS_READ_EXPENSES`
движок больше не выбирает, сбой — отказ 503 `surface=expenses`, и пустой
`backfilled_at` у `bronze.expenses` — тоже явный отказ, а не нули. Ниже —
история переноса.

**С 27.11.2026 у вкладки один итог расходов и выручка дашборда** (решение
владельца после сверки всего дашборда с KeyCRM). Итог расходов
(`get_expense_summary`) и график прибыли (`get_profit_analysis`) читают одни
заказы — те, что считаются выручкой (`is_active_source`: источник выручки и
не продажа своей юрлице). Выручка графика — их без возвратов, мера Gold, то
есть карточки дашборда; расходы — все расходы этих заказов, возвраты
включительно: доставка вернувшейся посылки оплачена так же. До этого график
считал выручкой продажи Opencart 2024 года, которых не считает ни одна другая
цифра дашборда, и не вычитал расходы возвратов, поэтому за один период
вкладка показывала два разных итога расходов. Тесты:
`test_expenses_two_engines.py` (`PROFIT_SINCE_2026_11_27`, итог графика =
итогу карточки) и `test_own_entity_not_revenue.py`.

`KS_READ_EXPENSES=postgres` переводит шесть читающих методов, и они делятся
надвое. **Три** (`list_expenses`, `get_ad_spend_by_platform`,
`get_expenses_summary`) читают только `manual_expenses`, которую привезла
ревизия 0018 ради ROAS на `/traffic`, — им миграция не понадобилась вовсе.
**Ревизия 0020** добирает две настоящие: `bronze.expenses` (~15 тыс. строк) и
`bronze.expense_types` (27). Обе из KeyCRM, поэтому **зеркалируются**, а не
реплицируются — противоположность `manual_expenses`, которая лежит схемой выше
именно потому, что число, введённое человеком, никем не выводится.

**Дефект, найденный переносом и живший на проде.** `get_profit_analysis` читал
`FROM orders o LEFT JOIN expenses e` и суммировал `o.grand_total` по строкам
джойна: заказ с двумя расходами давал выручку дважды. Таких 157. Замер на
прод-каталоге — **₴16 433 644.56 за 90 дней против истинных ₴16 119 279.06,
завышение ₴314 365.50, а 28.07 — ₴62 000 за один день**. Свёртка расходов до
джойна воспроизводит и выручку, и сумму расходов по каждому из 90 дней.
Починено в общем теле: переносить веер «как есть», чтобы два движка сошлись на
неверном числе, — худший из доступных исходов.

**Разбор пришлось перенести раньше зеркала.** `expense_types` — первая
ландинг-таблица, где разбор есть настоящее преобразование: KeyCRM отдаёт часть
имён ключами локализации (`dictionaries.expense_types.delivery`), и
отображаемое имя строится из алиаса. Зеркало, читающее payload заново, дало бы
двум хранилищам разные *названия* расходов — расхождение, которое суточная
сверка доложит, не умея сказать, кто прав. Перенесено в `core/landing_rows.py`
и сверено построчно со старым кодом; попутно закрыт отказ на `"expenses": null`.

**Оба тяжёлых метода читают Silver.** Они джойнились к сырым `orders` и
сужались `EXISTS`-ом к `silver_orders`, беря оттуда только киевскую дату и
источник — а Silver несёт и то, и другое колонками, плюс сам `sales_type`.
Замена `status_id NOT IN (15,18,19,21,22,23)` на `NOT is_return` проверена на
всём каталоге: **47 338 заказов, ноль расхождений**.

**Записи доезжают сразу, а не за час.** Форма пишет DuckDB, страница после неё
читает Postgres, поэтому отставание, которое ревизия 0018 сознательно приняла,
здесь перестаёт быть приемлемым. `add/update/delete_expense` зовут
`replicate_after_manual_expense` — 116 мс по замеру, **вне лока стора** и без
права упасть, потому что запись в DuckDB уже состоялась. (С S14-11 пишет
цепочка 8, а с S14-13 копии нет вовсе.)

**Сверка**: `expense_types` идёт с каталогом (27 строк, отгружается целиком
каждый синк, так что первая успешная отгрузка и есть его история).
`bronze.expenses` едет дельтой, поэтому гейтится на `backfilled_at` как заказы,
имела `core/pg_expense_backfill.py` и `POST /api/mirror/backfill/expenses`
(оба удалены в S14-13), и
**читается целиком, а не отпечатками**: 15 тыс. строк дёшево сравнить точно, а
`description` — текст, переписывание которого в ту же длину отпечаток не видит.
Часы сверки — `synced_at` (бухгалтерия DuckDB), не `created_at`: штамп KeyCRM
прочитал бы только что синканный старый расход как потерянный.

### A read whose engine fails is refused

Every tab reads Postgres, the cohorts ClickHouse, and nothing else. When the
engine fails, the router's handler raises `core.read_fallback.refuse(surface,
exc)`: one `ReadUnavailable`, counted per surface, logged as "read refused:
<surface> — its engine failed…" with the cause, and answered by one handler
in `web/main.py` with a 503 carrying `surface` — the cause stays in the log,
because the endpoint is public. `/api/health` publishes the counts as
`read_fallback_mode.refused {surface: {count, last_at}}`, and the canary
pages `read_refused` (WARN) while a refusal is under 30 minutes old: a
refusal leaves no wrong number behind, only a 503 somebody saw.

Nothing that is not an HTTP request answers a refusal with a number either
(DN-20c): the two weekly reports defer to the next tick, the Monday goals
job and training are skipped with nothing written, the search index and the
buyers step skip the tick with the watermark held, the assistant's tools
return `data_unavailable`, and a job's result names
`{"reason": "read_unavailable", "surface"}`.
`tests/unit/test_read_fallback_consumers.py` derives where every refusal
stops, and the route sweep in `tests/unit/test_read_fallback_http.py`
(`TestEveryRoute`) holds every GET route of a tab that reads a store, and the
goal page's writes, to that 503 when the engine fails, never a 500.

Until step 14 a failure was answered from DuckDB and counted
(`read_fallbacks`), and `KS_READ_FALLBACK=off` (production from 2026-10-09)
made it this refusal; since S14-16 the refusal is all there is and the
variable is not read. The tabs' numbers are held to literals DuckDB answered
on their fixtures before its side went (`tests/integration/golden/`).

### What the warehouse validation can and cannot see
`validation_passed` covers: Bronze→Silver row counts, Silver→Gold revenue
checksum, product revenue checksum, and the **cell guard** — the set of
`(date, sales_type)` cells must match between Silver and Gold. The guard is
what catches the August incident's shape: 100 → 90 → 84 missing cells with
*zero* value mismatches, invisible to every scalar.

It cannot see a lie that arrives from Bronze. Gold is built from Silver in the
same tick, so a consistent wrong value is reproduced on both sides — proven by
injection: ±1000 on two orders, `status 12→19`, `source 1→2` all pass. Only
reconciliation against KeyCRM sees those.

**And reconciliation cannot see data that stops meaning anything**, which is
the wider blind spot the July 2026 outage exposed. On 20–21 July the shop's
order-comment template changed and stopped carrying `utm_source`,
`utm_medium` and `utm_campaign`; website campaign coverage fell from 34% to
5.5% and stayed there **five weeks**, and nobody was told. Nothing here could
have told them: the reconciliations compare DuckDB against Postgres against
ClickHouse against KeyCRM, and all four faithfully recorded the absence, so
they agreed perfectly. `validation_passed` checksums revenue, which never
moved — the orders kept coming, only their labels stopped. The platform chart
hid it outright, because pixel-only orders were counted as Facebook until
2026-09-09, so ~600 Facebook orders a month stayed on screen while the real
number was 58. Every guard in this system watched whether data was
transported faithfully; not one asked whether it still said anything.

`_attribution_coverage_check` was the first that does. Since step 14's
S14-14 deleted it with the DuckDB scan, its Postgres twin
`pg_attribution_coverage_website` is the check, at the same thresholds
(moved byte for byte to `core/pg_warehouse_dq.py`). It rides
`dq_integrity_check` (01, 07, 13, 19) so it reaches people through the 09:00
digest. It measures the share of **website** orders (`source_id = 4`) that
carry a `utm_campaign` — an order taken by hand in the Instagram inbox cannot
carry a tag and never will, so including those would measure the channel mix
instead. WARN below **15%** over 7 days, or when that share has **halved**
against the trailing 28 days; the floor alone would sleep through 34% → 16%,
which is the same failure caught early. Numbers from the twelve complete
weeks to 2026-09-06: healthy ran 20.5–34.3%, the outage 5.5–9.1%.
Back-tested day by day over that history: **it would have fired first on
2026-07-28**, one week after the break, and it is quiet today at 27.8%.

Its `REMEDIATION` deliberately names no lever in this repository. The tags
stop arriving at the website, so a warehouse rebuild would only recopy the
absence; the entry sends the reader to the shop's order-comment template.

The `sales_type` partition assertion (Gold known types == Silver total) is
deliberately **not** part of `validation_passed`: no rebuild can invent a
sales_type the code does not know, so it reports and stops rather than driving
a rebuild every two minutes.

**Orders billed at zero with goods in them are explained, not watched**
(`pg_headline_vs_line_items`, INFO since the owner's decision of 2026-11-14).
Revenue reads `grand_total` and the product, brand and category figures read
line items, so these orders separate the two. A retail one — and the
exhibition's, a fair staffed by retail managers — is a certificate redeemed:
the certificate was sold first, as a sale of its own, and its money counted
then. A b2b one is a test shipment to a partner, so a client can try the goods
before deciding to buy. On 2026-11-14: 461 orders and 1 023 472.67 of goods,
350 of them (809 553) b2b, 106 retail and 5 exhibition — 458 and 347 b2b once
the own legal entity's three test shipments left revenue, and with it this
check, which reads `is_active_source` (see "Retail / B2B / Internal"); the finding says the
split every run (`pg_warehouse_dq.ZERO_TOTAL_KINDS`), and names a sales type
no decision covers if one ever appears. It was a WARN until then — for a
month the digest's only standing one, sent whenever a certificate or a test
moved its count. What would make such an order a defect, a `grand_total`
stored differently from KeyCRM's, is not this check's: `dq_reconciliation`
compares the total of every order of the last 90 days with KeyCRM's each
morning (VALUE_MISMATCH, `reconciliation_pg`) and re-fetches what differs. Internal orders with goods
and no sale are `pg_goods_shipped_without_sale`, INFO, as before.

### The standing watch on a moved chain's tables

**It judges the latch's two copies too, since step 14's S14-12** (decision
12): `chain_latch_disagrees`, CRITICAL, for every registered chain whose
`owner:` rows stand in `meta.chain_watermarks` with no marker under
`data/write-chain-owners/` — read afresh from disk on every run, never the
process's cache. A step-14 image routes by neither copy; an image from before
step 14 (the rollback target) routes by the marker and, without it, by its
flag and preconditions again. So the lever is: do not roll back until the
marker is restored (its content: `latched_at` = the earliest owner row), and
"Before any rollback to an image from before step 14". The other direction —
a marker with no owner row, a first write that failed — is safe and is not
filed. An unreadable marker directory is `chain_invariants_unwatched` on
`data/write-chain-owners`, which holds every condition. The daily
`reconcile_operational` judged both directions on `mirror_landing` until
S14-12 deleted it.

Once a chain is latched or flagged, `replicate_operational` and
`reconcile_operational` both stand down for its tables — the comparison without
a finding — so `core/pg_chain_invariants.py` watches them on the integrity layer
instead (01, 07, 13, 19). It judges what is true of the Postgres copy alone: the
allocator above `MAX(id)`; no NULL where Postgres has no default
(`manual_expenses.created_at`, `stock_movements.recorded_at` and `.source`,
`revenue_goals.updated_at` and `.is_custom`);
chain 1's `last_sync_*` under 90 minutes; and from chain 1's handover on, no
burst of `initial` movements, no offer first seen after a day it was already
photographed, and both snapshots every day; for chain 7b-3, the four goal and
forecast tables complete and stored by their last scheduled slot (WARN).
Every registered chain is watched (the registry's `chain_modes()` chose
which until step 14's S14-11), a watched chain with no invariants written for
it is reported unwatched rather than clean, and nothing is repaired. **It is judged in the
integrity job beside the Postgres twins, not inside `check_internal_integrity`**
(the DuckDB scan until step 14's S14-14): these are Postgres facts about
tables DuckDB no longer writes, so a scan that raises neither loses a chain
finding nor holds back its page, and the `chain_*` conditions resolve on such
a run the way the twins' `pg_*` ones do.
**Chain 8 is read on every run**, though nothing typed has latched it: each
run reads `app.manual_expenses`' allocator and NULL count, and a Postgres it
cannot read is `chain_invariants_unwatched` (WARN). Measured 2026-09-18, before chain 1's flip: 0 of 56 277
`stock_movements` rows carry a NULL `recorded_at` or `source`.

## History of the DuckDB exit

DuckDB was this system's only store from the first dashboard until August
2026, and it is not in the code any more. This section is what is left of the
long account that stood in this file through the exit: what was done and in
what order, where each decision is written, what is still on disk, and how an
archive is brought back. The long form of every section it replaced is in git
— `git log -p -- .claude/CLAUDE.md`, the revisions before step 14's S14-20 —
and each PR's own description.

### What was done, in order

- **Stages 1–3, «Одна бронза» (2026-08-20 to 2026-09-14).** Postgres got a
  mirror of landing (`bronze.*`, one parse feeding both stores), a
  replication of the tables nothing can rebuild (`app.*`: stock movements,
  SKU history, the manager classification, the bot's state), its own Silver
  and Gold derivation, and the archive of order versions, which had no
  DuckDB copy at all. Each copy was compared daily at a tolerance of zero
  (Reconciliation A) and against KeyCRM (`reconciliation_pg`); ClickHouse
  derived a second Gold from a round-tripped Silver. Every tab then moved
  its reads to Postgres behind a `KS_READ_*` switch with a counted fallback
  to DuckDB (the dashboard first, on 2026-08-28; the other tabs through
  September).
- **Stage 4, the write chains (2026-09-17 to 2026-10-15).** Thirteen chains
  (1, 3, 4, 5, 6, 6a, 7a, 7b-3, 8, 9, 10, 11a, 11b), each a `KS_WRITE_*`
  flag moving a set of tables' writer to Postgres. A chain's first Postgres
  write *latched* it (owner decision OD-19 (a)): a marker under
  `data/write-chain-owners/` and `owner:<table>` rows in
  `meta.chain_watermarks`, after which the flag was no longer a rollback.
  The shadow chains (9, 10, 11a, 11b; OD-02 (c)) also kept handing DuckDB
  every row. Revisions 0034 and 0035 locked out images that did not know
  the chains. Eleven chains latched; 8 (`app.manual_expenses`) and 7a
  (`app.revenue_goals`) write Postgres with no first write yet.
- **The DuckDB-only doors, retired (OD-10, 2026-09-30).** The buyer, order
  and product cards, two debug routes, `/api/buyers/stats`,
  `POST /api/duckdb/purge-orders` and the legacy `reconciliation_check` with
  its routes: none had a caller, and most had stopped working long before.
  A retired GET answers a JSON 404 (`tests/unit/test_od10_retired_doors.py`).
  The one repair the legacy job made that nothing else did — an order
  ordered inside the last 30 days and created before them — belongs to
  `order_status_refresh` (05:15) since.
- **`KS_READ_FALLBACK=off` (2026-10-09 08:01 UTC)** made a failed read a
  503 naming the tab instead of a frozen DuckDB number; the soak that
  licensed it was shortened by the owner to a clean rehearsal.
- **Step 13 (2026-10-09 08:18 UTC).** `KS_WRITE_WAREHOUSE=postgres`:
  Postgres alone derives Silver, Gold and the UTM verdicts, after a
  rehearsal on copies of production passed eleven checks of eleven. DuckDB's
  warehouse checks stood down and their Postgres twins stood in.
- **Stage 5, the week of silence (2026-10-16 to 2026-10-20).** Web ran
  `KS_DUCKDB=off`: nothing opened `data/analytics.duckdb`, a tripwire
  counted any open, and an hourly hash on the host watched the file. The
  second Ark was frozen and shipped before it began. The owner closed the
  week at 105 hours of 168 and started step 14 on 2026-10-21.
- **Step 14 (2026-10-28 to 2026-11).** S14-00 made every mode, verdict and
  routing predicate the constant production published — every chain writes
  Postgres, web runs `off` whatever `KS_DUCKDB` says — so no later PR could
  change where anything reads or writes, only delete dead branches. S14-02
  pinned the archive tools to an image, and S14-01 to S14-18 deleted
  DuckDB's code: the unplanned tools, the way back (the copy-back), the read routers'
  fallbacks, /sms and access, the chains' routing and shadow copies, the
  comparisons, mirrors and copies, the DuckDB integrity scan, step 13's
  switch, the read fallback, DuckDB's `/api/health` blocks and the store's
  DuckDB half with the compaction. S14-19 took `duckdb` out of the images;
  S14-20 is this section. Deleting the file itself was the final stage, on
  the owner's separate yes, after a rehearsed restore from the second Ark.
- **The final stage (2026-11-11 to 2026-11-12).** The rehearsal (Z1,
  2026-11-11) fetched the second Ark's off-site copy, decrypted it with the
  escrowed passphrase, verified it (L0–L2 clean), found a declared fate for
  every table, and compared its history with Postgres: nothing in DuckDB was
  missing from Postgres. On the owner's yes the deletion (Z2, 2026-11-12)
  removed, on the host, `data/analytics.duckdb` (with any `.wal` beside
  it), its `.old`, the nightly backups `data/backups/analytics-*.duckdb`,
  `data/export_parquet/`, `data/duckdb_tmp/` and
  `data/.duckdb_index_short.json`, and the silence check's line from root's
  crontab. The pull request that followed deleted what only looked at the
  file or kept its old names: `deploy/duckdb_silence_check.sh` and the daily soak's
  P1, the `/api/duckdb/*` aliases of the sync levers (with their
  `SLOW_ENDPOINTS` entries and their part of nginx's long-timeout regex),
  the shim `core/duckdb_store.py` with the store's refusing `connection()`
  (owner decision O9 (b)), and `deploy/offsite_check.sh`'s judgement of the
  DuckDB off-site copy. Z3, retiring `rollback-step14` as a rollback target,
  is a later yes.

### Where the decisions are

The owner's decisions are numbered — OD-NN through stage 5, DN-NN for the
design notes, "decision N" in the step-14 plan — and each is cited where it
binds. The plans and handoffs live under `.planning/`, which is not in git
(the repository is public); the step-14 plan is
`.planning/DUCKDB_EXIT_STEP14_PLAN.md` and stage 5's register of every
DuckDB touch point `.planning/DUCKDB_EXIT_STAGE5_DECOUPLING.md`. What a PR
decided is also in its description, which names its deviations, its host
steps and the alert conditions it removed.

### What is left, and why

Deleted at the final stage (2026-11-12), after the rehearsal of 2026-11-11:
`data/analytics.duckdb` (unchanged since 2026-10-16, as the hourly hash
attested until then) and its `.old`, the nightly backups
`data/backups/analytics-*.duckdb`, `data/export_parquet/`,
`data/duckdb_tmp/` and `data/.duckdb_index_short.json`. Kept on disk: both
Arks (local and on the Storage Box), the off-site Parquet archive,
`data/write-chain-owners/` (the latch markers, until Z3),
`data/report-ledger-pending/`, `data/warehouse-utm-reparsed-at`, the `marks`
in `data/alert-gate-*.json`, and the hash check's record under
`/root/duckdb-silence`, as history. The image `rollback-step14` stays on the
host: it runs under `KS_DUCKDB=off` without the file.

Kept in Postgres as history, with no writer and no DROP (OD-11):
`app.sync_metadata`, `app.warehouse_refreshes` and `app.reconciliation_log`;
the `watch:read_fallbacks` and `watch:duckdb_switch` rows of
`app.alert_series` and the `lever_used` rows of `app.alert_events`. And live:
every `owner:*` row, chain 6's `writes:<table>` record and every `last_sync_*`
key in `meta.chain_watermarks`, under their old names — an image from before
step 14 continues its sync from them.

Kept in the code while `rollback-step14` can be a rollback target (owner
decision 8 of the plan: thirty days after S14-19's deploy without a
rollback, and not before the final stage): a chain's first write still takes
its marker and owner rows (decision 3), because that image routes by them;
each chain module keeps its `WRITE_ENV` name; no alert condition that image
treats as retired is reused or renamed (rule 15); and every `.env` line and
`environment:` line in `docker-compose.yml` it reads stays — for many of them
an absent value means `duckdb` there. What to check before such a rollback is
"Before any rollback to an image from before step 14", under Deployment.

### The week of silence, and its way back

What the week changed on the host stays changed: root's crontab no longer
runs the Sunday compaction (`scripts/weekly_compact.sh`) or the nightly
DuckDB snapshot (`deploy/daily_offsite.sh`) — both retired on 2026-10-16 and
deleted in step 14's S14-18. It ran the hourly hash of the file,
`deploy/duckdb_silence_check.sh`, from the week's start until the final
stage: on 2026-11-12, after the restore from the second Ark was rehearsed on
2026-11-11, its line came out of the crontab, the file was deleted, and the
script went from this checkout. Its record under `/root/duckdb-silence`
stays, as history. `.env` keeps `KS_DUCKDB=off`, written bare on a line of
its own: a step-14 web ignores it, `deploy/restore-test.sh` reads it
(`deploy/duckdb_env.sh`) and passes `-e KS_DUCKDB=on` to its own sidecar so
the drill still runs, and an image from before step 14 runs without the file
only under it. `deploy/offsite_check.sh` reported the DuckDB copy as frozen
on it until the final stage, which took every judgement of that copy out of
the check. The crontab changes were made by a person from the print of
`deploy/duckdb_silence_check.sh --crontab`, never by a script.

**On a step-14 image there is no way back to make**: leave `.env` at
`KS_DUCKDB=off` and do not re-add those three cron lines — the scripts are gone
from this checkout, and a step-14 web runs `off` whatever `.env` says. The
way back is a rollback to an image from before step 14 first ("Before any
rollback to an image from before step 14"), whose own code knows
`KS_DUCKDB=on`. If on that image the nightly snapshot's cron line is put
back, `deploy/backup.env` must set `BACKUP_RESTORE_IMAGE` to the image tagged
`rollback-step14`, and that tag must be on the host: the snapshot has had no
default image since S14-02, and without both it refuses every night (exit 2)
and pages "Daily snapshot FAILED". And since the final stage there is no
file for `on` to open: that image runs under `off`, and `on` would first need
a warehouse rebuilt from the second Ark (`deploy/restore_from_export.py`).

### What is left on disk, and how to restore it

The archives are read by DuckDB 1.5.5, the version that wrote every one, in
the image pinned as `keycrm-web:rollback-step14` — never `:latest`, which
carries no `duckdb` since S14-19. The second Ark is self-describing: the
schema, the Parquet, a `RESTORE.md` and its own `ark_freeze.py`, which is what
verifies it — the tools that froze and shipped it, `deploy/ark_freeze.py` and
`deploy/ark_ship.sh`, ran once at the start of the week of silence and were
deleted on 2026-11-19 with `tests/unit/test_ark_ship_script.py`. The restore
drill (`deploy/restore-test.sh`) pulls the newest off-site archive and
rebuilds a validated warehouse in a throwaway container of that image;
`deploy/restore_from_export.py` is the one restore path and is never deleted;
`deploy/duckdb_table_fates_check.py` reads a copy against the frozen
manifest — an Ark's byte copy, with `--file`, since the final stage left no
nightly backup to read. The two sections below are how those tools are held
to the image, and what each table became.

### The archive tools on a pinned image (step 14, S14-02)

Step 14 takes DuckDB out of the code, and since S14-19 out of the images:
`requirements.lock` installs no `duckdb`, so neither web's image nor the
bot's carries the driver. `tests/unit/test_images_carry_no_duckdb.py` holds
it: an AST walk of `core/`, `web/`, `bot/`, `scripts/`, `deploy/` and
`migrations/` finds no import of the driver in any form (aliased, inside a
function, `import_module`, `sys.modules`, a `python -c` program in a
string) but in the two host tools that run on the pinned image, and every
module under `core/`, `web/`, `bot/` and `scripts/` imports in a fresh
interpreter in which `duckdb` cannot be found. `requirements-dev.txt` names
`duckdb==1.5.5` on its own line, for those tools' tests and a few that
evaluate a SQL fragment in memory; it used to arrive there only through
`-r requirements.txt`. The
archives stay: the off-site Parquet archive, the nightly snapshots, two Arks.
What reads them is DuckDB 1.5.5, the version that wrote every one, with the
restore code they were proven against — `scripts/compact_duckdb.py`'s phases
2 and 3, which rebuild the schema from the application's own DDL. Both live in
every image built before step 14, and the host's `keycrm-web:rollback-step14`
is the last of them, pinned at S14-00's deploy (the plan's H1/H2; see "Before
any rollback to an image from before step 14"). A tag is never removed by the
deploy's `docker image prune -f`; `:latest` moves with every deploy and
carries no DuckDB since S14-19.

So `deploy/restore-test.sh` — like `deploy/daily_offsite.sh`, the nightly
snapshot, until S14-18 deleted it, and `deploy/ark_ship.sh`, the second Ark's
one-off shipment, until 2026-11-19 — no longer defaults to `:latest`. It takes
its image from `BACKUP_RESTORE_IMAGE` in `deploy/backup.env` (the Ark's was
`BACKUP_ARK_IMAGE`), and asks it before anything is fetched or linked
(`deploy/archive_image.sh`): a tag that does not move (not `:latest`, not
untagged), present on the host (nothing pulls it, and `rollback-step14` is on
no registry), and `import duckdb` inside it saying 1.5.5. Any of them false is
exit 2 with a line naming `rollback-step14`; the nightly snapshot, which only
runs on the way back, pages it as a failed night, which is why the way back's
step 3 sets the variable before it puts the snapshot's cron line back. Every
container it starts carries `--pull never`.

**What is mounted into it imports only what it carries.** The drill mounts
`restore_from_export.py`, and the table-fate check's recipe the check and
`core/duckdb_table_fates.py` — files from the checkout, run inside that
pinned image (the snapshot mounted `snapshot_export.py` and
`core/snapshot_validation.py` until S14-18 deleted all three, and the Ark
`ark_freeze.py` until 2026-11-19). A name main gains after it is a name
the container does not have. `tests/unit/test_archive_image.py` derives the
mounts from the scripts and their headers' recipes, read as the shell reads
them (`${PWD}`, `$(pwd)`, variables, function arguments, an array; a
checkout directory mounted whole is refused, and a source it cannot
resolve must be listed with a reason), and holds every import in them to a
frozen list of what the pinned image carries: the standard library, `duckdb`,
`compact_duckdb`'s eight names and the `core` modules they reach today —
read from 3.0.292's code and checked against 3.0.298's, where both modules it
names are unchanged. A step-14 PR that deletes `compact_duckdb.py` from main
changes nothing there; one that has a mounted file import something new fails
it.

**Response fingerprints.** `deploy/api_fingerprint.py` is how a read PR of
step 14 shows production answered the same before and after its deploy. It
asks a fixed list of GET routes, each with a window for one that is absolute
— by default the last whole month that ended at least 40 days ago, because
the 05:15 refresh rewrites the last 30 — and keeps each body's sha256 and
size, never the body. Routes the API offers no window for (cohorts, the SMS
preview with an absolute period, the stock pages, the goal tables and the
forecast, the header's filter lookups) are asked anyway and marked `live`.
So are routes that take a window and still answer something counted from
today: the smart goals for the window's month (one signal is counted back
from today), the customer insights (all-time lifetime value, purchase
frequency and repeat rate beside the window's figures, so any order moves
them) and the six /margin routes (the window's lines costed at today's
purchase price, which the hourly stock sync rewrites). A live route that
moved is a question the hashes cannot answer, so the "before" is taken just
before the merge and the "after" as soon as the deploy is done. An absolute
route still reads the catalogue as it is today: a brand renamed or a product
moved to another category in KeyCRM moves the past-window answers grouped by
brand or category.
Routes that need a production id or name in the request (a category's
drill-down, one campaign's results) are not asked. `compare`
exits 1 when a past window or any status moved, 3 when only live routes did,
2 when the two snapshots are not of one window. The admin session comes from
`KS_FINGERPRINT_SESSION` and nowhere else: never an argument, never printed
or written, sent only over https (or to loopback) and never after a redirect.
The token is unrevocable for seven days, so the owner runs it in their own
terminal (`read -rs`); the header has the commands. Take two "before"
snapshots first: a past-window route that moves between those is query
noise, not the deploy. Two "before"s say nothing about a live one.

### What becomes of every DuckDB table (stage 5's manifest)

**Since step 14's S14-18 the manifest is a frozen literal** (`FATES`, its
types and their vocabulary, standard library only). The schema, the
compaction, the snapshot validator and the switches' readers it was walked
against are deleted, and so are `duckdb_written()` and `STORE_SWITCHES`,
with the two store predicates they were the last to ask
(`pg_dashboard_users.user_store_is_postgres`, `core/pg_sms.py`). The test
holds the literal consistent with itself and with the chains' `CHAIN_TABLES`,
and `deploy/duckdb_table_fates_check.py` against a fixture file built from
it; the check, on the pinned image, and the final stage are its readers.
History below.

`core/duckdb_table_fates.py` names every table and view `analytics.duckdb` can
hold — the schema, a migration's scratch, and the names only the production
file still carries — with its fate: **moved** (the chain, its `KS_WRITE_*` and
the Postgres or ClickHouse successor), **derived** (rebuilt from Postgres),
**archive-only** (frozen where it stands), or **retired** with a reason; plus
what the weekly compaction does with it and whether it travels off-site.
`duckdb_written()` answers "which tables does DuckDB still write today" through
the readers the writers use — `chain_modes()` with its latch, the SMS and user
store switches, `KS_WRITE_WAREHOUSE` — and None where it cannot tell, which
for the warehouse is any process whose `configure_modes()` never ran (every
one but web's). Nothing in production imports it.

`tests/unit/test_duckdb_table_fates.py` does not trust it: the names come from
a fresh `DuckDBStore.connect()`, an AST walk of every `CREATE TABLE`/`VIEW`/
`RENAME TO` in `core/`, `web/`, `scripts/` and `deploy/`, and `DERIVED_TABLES`;
each entry is held to the real `phase1_export` (the off-site archive), every
tier of `snapshot_validation`, every DuckDB→Postgres pairing the shippers and
comparisons state, the migrated Postgres schema and the registered chains. **A
chain that registers names its `KS_WRITE_*` on the tables it takes in the same
change** — chain 4 was the first the guard stopped, and chains 3, 5, 6, 7b-3,
9, 10, 11a and 11b met it at the stage-4 integration. A shadow chain's tables
(OD-02 (c)) read DuckDB-written in either mode until step 14's S14-10 deleted
the shadow; they read as every latched chain's since, and the walk finds no
DuckDB writer of them. OD-11 is pinned there too:
`DERIVED_TABLES` and the set with no DDL are literals, so a DROP says so in
the diff.

**The DDL walk reads every shape or lists it**: a name joined with `+`, a
`%s` or a `{}` hole is a rendered site `RENDERED_DDL` must account for; the
relational API (`.create`, `.to_table`, `.create_view`, `.to_view`) is DDL;
a qualified name is the file's only as `main.x` or `analytics[.main].x`.
**Nothing outside the four trees opens DuckDB**, checked over every Python
file in the repository, import forms and `import_module` included. **Which
tables a store switch moves is read off the writers**, not declared: the
statements each router runs, rendered by the router itself, plus every
literal DuckDB write, and a table belongs to `KS_SMS_STORE`, `KS_USER_STORE`
or `KS_WRITE_WAREHOUSE` only if every writer runs on the branch where that
reader says DuckDB. Since step 14's S14-08 the first two have no DuckDB
branch left to read: their sets are literals (`STORE_SWITCH_TABLES`, what the
walk derived the commit before) and the walk requires that no literal DuckDB
write of those tables is left. That cannot see a DuckDB tail back inside a
router, since the walk reads every routed statement as Postgres's, so the
four routers and `_PgTx`'s methods are held to their syntax instead
(`tests/store_reach.py`, deleted with the tombstone tests on 2026-11-18): nothing on `self` but what renders the statement,
no `super`, no way to the store or its file. A write naming its table as a
`{hole}` — one text for two engines, chain 10's watchdog statements — is
rendered for DuckDB by its module's own function, or says what fills the hole
(`TEMPLATED_ELSEWHERE`): the walk lost all three sample tables before it read
them. `duckdb_written()` is held to the same writers, not to `kind` —
`schema_migrations` is retired at stage 5 and written until then.

`deploy/duckdb_table_fates_check.py` asks the same of a file: the newest
nightly backup, opened read-only, never the live database (refused by name, by
inode, and with a `.wal` beside it). Exit 0 every name declared, 1 a name to
decide, 2 refused. A copy of the 2026-08-31 production backup read 58 of 58.
It refuses what it cannot see, too: a newest backup over 48 h old (`--file`
reads an older one on purpose), and a file without `orders`, `sync_metadata`
and `schema_migrations` or holding under half of today's schema — an empty
file used to read "clean". Since the final stage there is no nightly backup
and no live file to refuse: the rehearsal of 2026-11-11 read the second
Ark's byte copy with `--file`, and every name in it was declared.

---

> **This file is public.** The repository is public, and 5 550 customer phone
> numbers had to be scrubbed from it once already. Keep server addresses,
> usernames, keys and people's names out of here — describe how the system
> works, not where it lives or who staffs it.

## Useful Links

- **Repository**: https://github.com/halloweex/key-api-bot
- **Dashboard**: https://ksanalytics.duckdns.org
- **Docker Hub**: images are published under the account in `DOCKER_USERNAME`

---

*Last updated: 2026-12-25 (the cohort block reads finished months only, `core/cohorts.py`; «Обзор» without the gift certificates, and the frozen capital at cost); 2026-12-24 (three more jobs of the checkout watch: buyers Chekly sends to Shopify's checkout, live and over seven days, and the theme's fix for sold-out lines); 2026-12-23 (revision 0050, the warehouse and the store apart, `/api/stocks/warehouses`); 2026-12-16 (the checkout watch's fifth job, `checkout_begin_watch`: adds to cart with nobody reaching a checkout, after the cart drawer's button stopped working on 2026-12-12); 2026-12-11 (the checkout watch's fourth job, `checkout_script_watch`: Chekly's script loaded exactly once by the cart page); 2026-12-10 (the checkout watch: three jobs that tell `KS_CHECKOUT_ALERT_RECIPIENTS` when buying on the site breaks, `core/checkout_watch.py`); 2026-12-08 (what the stock cost is the admin's only on «Обзор»: `core/stock_cost.py`; before it the same day, «Сняты с закупки» on «Дозаказ»: the restock answer's `stop`, the fold and the button); 2026-12-07 (revision 0045, the goods no longer bought and `/api/assortment/stops`; before it the same day, the assortment matrices and `/api/assortment/matrix`; before it the same day, «Дозаказ» on /inventory and `/api/stocks/restock`); 2026-11-28 (batch 3 of the test rewrite: the baseline and the sentence on what the font test checks; 2026-11-27: batch 2 of the test rewrite: the baseline and three references to tests it replaced; 2026-11-25: K0, who executes a scheduler job, Python or Rust, and a lease in Postgres that keeps each job to one process; 2026-11-20: the 05:30 reconciliation compares each order's discount with KeyCRM; 2026-11-19: revision 0039, the promotions calendar, phase 1 — its versions, the Monday question in the bot, `planned_promotions` on the forecast; before it the same day, revision 0038 and the dead-code cleanup)*
