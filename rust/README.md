# The Rust pilot

The dashboard's access layer in Rust — the session cookie, roles, tabs and
the rate limit in front of every route — and one endpoint behind it,
`GET /api/revenue/trend`, each answering exactly as the Python app does over
the same Postgres. It began as a measurement of what a port costs and what it
buys, which is why the names here still say "pilot".
**It answers one route, and nobody stands behind it.** `docker-compose.yml`
runs it (service `rust-api`, profile `rust`), and nginx sends it what
`nginx/rust/routes.conf` names: `GET /api/revenue/trend` alone, since the
owner's yes of 2026-12-02, and its header's filters since the owner's yes of
2026-12-06. At first nginx asked the Python app again whenever this service
would not or could not answer. It no longer does, so what the service cannot
read is its own 503 ("When it cannot answer" below), and a service that does
not answer at all pages ("The guards"). It checks sessions as the app does,
and nobody has reviewed it for exposure: it publishes no port, and listens on
`127.0.0.1:8090` unless `KS_PILOT_LISTEN` says otherwise.

```
rust/
├── Cargo.toml, Cargo.lock, rust-toolchain.toml   one workspace, one compiler (1.99.1)
├── contract/access.json    the app's routes and their gates — GENERATED, see below
├── crates/ks-api/          the service (axum, tokio, sqlx, serde)
│   ├── src/access/         web/routes/auth.py and core/permissions.py
│   │   ├── routing.rs      Starlette's route order, 404/405 before any gate, Python's `$`
│   │   ├── signer.rs       itsdangerous URLSafeTimedSerializer.loads, failure for failure
│   │   ├── pybase64.rs     its lenient base64 (CPython 3.14's non-strict decoder)
│   │   ├── pyjson.rs       json.loads as CPython's scanner reads a payload
│   │   ├── cookie.rs       Starlette's Cookie parsing; paths.rs uvicorn's path decoding
│   │   ├── session.rs      _resolve_session: the user list, the bot's list, asyncpg's BIGINT
│   │   ├── permissions.rs  the role matrix, the seed Python would write, the tab override
│   │   ├── gate.rs         api_gate, require_user/admin/permission/any_permission
│   │   ├── store.rs        the three Postgres reads, the revision check first
│   │   └── ratelimit.rs    slowapi's fixed window
│   ├── src/outage.rs       why a read failed; the answer to each is http.rs's
│   ├── src/schema.rs       which schema revisions this build serves
│   ├── src/stats.rs        /stats: what it answered, and what it could not
│   ├── src/trend.rs        the endpoint: route + service + repository in one
│   ├── src/gold.rs         fetch_series and the filters' Silver reads, statement for statement
│   ├── src/validate.rs     core/validators.py, messages to the character
│   ├── src/params.rs       FastAPI/pydantic query parsing and its 422s
│   ├── src/period.rs       core/filters.parse_period, Kyiv "today"
│   ├── src/pyrt.rs         CPython's int/float, round(), sum(), repr(), strip()
│   ├── src/strptime.rs     datetime.strptime(s, "%Y-%m-%d"), regex for regex
│   ├── src/pytables.rs     GENERATED: Unicode facts CPython 3.14 answers with
│   ├── gen_pytables.py     writes pytables.rs and tests/fixtures/python_semantics.jsonl
│   ├── gen_access_fixtures.py   writes tests/fixtures/access_semantics.jsonl
│   └── tests/              the port against 10 189 CPython answers
├── crates/ks-loadgen/      the benchmark's closed-loop client
└── bench/                  bench.sh, the Python side (py_app.py), paths.txt
```

## What it answers

**Every request is routed and gated as the app routes and gates it.** The
routes, in Starlette's order, with their dependencies in the order FastAPI
runs them, come from `contract/access.json`, which
`tests/rust_access_contract.py` exports from `web.main.app` and
`tests/unit/test_rust_access_contract.py` holds to it: a route added or
re-gated without the file following fails the suite. A refusal is the app's
to the byte — 401 `Authentication required`, 403 with the gate's words, 404
and 405 before any gate, the app's 500 where `_resolve_session` raises.

Past the gates it answers two endpoints: the trend (below), with its
30-a-minute limit, and the SPA catch-all's JSON 404 for an unmatched `/api`
path. **Any other route a request is let through to is a 501** naming it: it
is the Python app's, and nginx sends none of them here, so one in the counts
is a wrong line in `routes.conf`. The first dependency that is not a gate ends
the gates, as it ends what this compares: on three SMS routes the audience
parameters are parsed before the `sms` permission is asked.

The trend: the same status and body as `web/routes/api/analytics.py` for
every request — the validators' 400s, FastAPI's 422s and the 500s Python
raises on a date it cannot parse or a window outside the years 1–9999
included, and the stored forecast with its badge (`include_forecast`, read
from `app.revenue_predictions`). With no filter, or a source with a Gold
channel (1, 2, 4, 7), it reads Gold. **The header's filters read Silver**, as
`RevenueMixin.get_revenue_trend` does: a category (its whole branch, through
the filter bar's tree, `_CATEGORY_TREE_SQL`) or a brand (`brand_where`, the
"Unknown" bucket included) reads the order lines and answers `goods_value`; a
promocode or source 3 reads whole orders. A filtered answer carries no
forecast, as Python's does not. The service reads no `X-Pilot-Filters` header
any more: with Python out of the way there is nobody to hand a filter to.
nginx and the shadow still send it, for the image from before this change,
which runs for a few minutes after nginx has reloaded. The month badge's 80%
range and Black Friday line are not the trend's: the page asks
`/api/revenue/forecast` for them, which stays in Python.

What it never does: issue a session (the Telegram sign-in stays in Python),
write anything (the role matrix Python seeds on its first read is computed
here instead), or accept a WebSocket.

## When it cannot answer

One rule decides each case: **what Postgres refused is answered as the app
answers it; what this service could not ask is its own 503.**

| What happened | The answer |
|---|---|
| a read of the chart's data failed | the app's 503 for a failed read (`core/read_fallback.refuse`), naming `dashboard`, or `lookups` for the category tree. The page says the server is warming up and asks again by itself |
| the stored forecast could not be read | the chart without its forecast, as the app |
| the user list's statement failed | the app's 401; a hardcoded admin is not looked up, so theirs goes on to the read |
| the bot's list's statement failed | the app's 500 |
| the role matrix's statement failed | the code's own matrix, as the app |
| Postgres refused the connection, no pooled connection within `KS_PILOT_POOL_WAIT` (2.5 s), or a statement past the role's `statement_timeout` or `lock_timeout`, the session's reads included | the same 503 naming `dashboard`. The app would say 401 to a session it could not read, and the page asks again after a 503 and never after a 401 |
| the service's role may not read a table (SQLSTATE 42501): a migration that drops and recreates one loses its grant, and web, which reads as another role, does not notice | the same 503, the session's reads included. Run `deploy/rust/ks_rust_api.sql` again on the host, as its header says |
| the schema is behind this build | the same 503 |

Each is counted in `/stats` by its reason and written to the log with the
cause; the answer never carries it.

**The schema** (`src/schema.rs`). A deploy migrates the database first,
replaces web next and this service two to four minutes later, so for those
minutes the database is ahead of the build. The build serves then, and says
so in its log and in `/readyz` (`ahead_s`): it only reads, and its statements
name their columns, so a column a migration dropped is a 503 here and never a
wrong number. A database behind the build is refused, and so is a revision
whose number cannot be read. **What this cannot see is a migration that keeps
a column's name and changes what it means**: for those minutes the old image
answers with the old meaning. Such a migration needs a release of this
service that reads both, before it.

## Build, run, test

No toolchain on the host is needed; `rust:1.99.1-slim-bookworm` is enough.

```bash
docker build -f Dockerfile.rust -t ks-rust-pilot rust
docker run --rm -p 127.0.0.1:8090:8090 -e KS_PG_DSN=postgresql://… \
    -e DASHBOARD_SECRET_KEY=… -e KS_HARDCODED_ADMIN_IDS=… \
    -e KS_USER_STORE=postgres -e KS_BOT_STORE=postgres ks-rust-pilot
cd rust && cargo fmt --all --check && cargo clippy --workspace --all-targets --all-features -- -D warnings \
    && cargo test --workspace --all-features
```

Configuration shares the Python app's names where they mean the same:
`KS_PG_DSN`, `KS_PG_POOL_MIN` (1), `KS_PG_POOL_MAX` (5), `KS_PG_TIMEOUT` (30 s),
`KS_PILOT_POOL_WAIT` (2.5 s; the pilot's own, where asyncpg waits 30 s),
the signing key `DASHBOARD_SECRET_KEY` — `BOT_TOKEN` when that is empty, as
`web/routes/auth.py` falls back — and `KS_USER_STORE` / `KS_BOT_STORE`, which
must both say `postgres`: access is read where production keeps it, and from
nowhere else. `KS_HARDCODED_ADMIN_IDS` carries `core.permissions.ADMIN_USER_IDS`,
comma-separated; the contract holds only their SHA-256, so it is not another
file that lists them, and the pilot refuses to start on ids that do not hash
to it:

```bash
python -c "from core.permissions import ADMIN_USER_IDS as a; print(','.join(map(str, sorted(a))))"
```

The trend's "now" can be frozen only in the harness image —
`docker build --target harness`, the `test-clock` feature — with
`KS_PILOT_TEST_CLOCK=1` and an `X-Pilot-Now: <RFC 3339>` header. The service
image has no such door, and neither image lets anything set the clock the
session check reads.

## The comparison

Two harnesses, one Postgres: the Python app in-process, the pilot over HTTP.
`.github/workflows/rust-pilot.yml` runs both on every pull request; locally,
with the pilot's harness image running:

```bash
KS_PG_DSN=postgresql://… KS_RUST_PILOT_URL=http://127.0.0.1:8090 TZ=UTC pytest -q \
    tests/integration/test_rust_pilot_trend.py tests/integration/test_rust_pilot_access.py
```

- `test_rust_pilot_trend.py` seeds ~42 000 orders through production's own
  Silver and Gold derivations (`tests/rust_pilot_fixture.py`) and sends every
  request of its space at frozen instants either side of the Kyiv midnights
  that matter; then takes each table the trend reads away, and asks again.
- `test_rust_pilot_access.py` sends cookie states × users × tab sets × every
  route × `sales_type`, the matrix empty and customised, each store
  unreadable, the schema behind the build and ahead of it, routing probes and
  the rate limit, and has the bot's canary read the service in those states.
  For a route the pilot does not port, only the gates' decision is compared:
  Python's endpoint is replaced in the test process by one that keeps the
  route's gates, and its pass must be Rust's 501.

The CPython fixtures cover what HTTP cannot reach on realistic data —
`round()` ties, `sum()`'s compensation, base64 that skips junk, payloads only
the signing key can produce. Regenerate them, and the contract, only on the
Python production runs:

```bash
IMAGE="<python:3.14-slim + requirements-dev.lock>"
docker run --rm -v "$PWD:/app" -w /app $IMAGE python rust/crates/ks-api/gen_pytables.py
docker run --rm -v "$PWD:/app" -w /app $IMAGE python rust/crates/ks-api/gen_access_fixtures.py
docker run --rm -v "$PWD:/app" -w /app $IMAGE python -m tests.rust_access_contract
```

## The benchmark

```bash
rust/bench/bench.sh        # ~10 minutes; leaves nothing behind
```

Both servers check the session and the limit: the load runs as a hardcoded
admin (a signature check, no read) and as an approved viewer (the session
read from Postgres), each request with its own `X-Real-IP`. `paths.txt` is
these 216 requests plus four explicit ranges:

```bash
for p in today yesterday week last_week month last_month last_7_days last_28_days; do
  for s in retail b2b all; do for src in "" 1 4; do
    for c in previous_period year_ago month_ago; do
      q="period=$p&sales_type=$s"; [ -n "$src" ] && q="$q&source_id=$src"
      echo "/api/revenue/trend?$q&compare_type=$c"
done; done; done; done
```

## Switching a route

What moves a route, and what a moved route rests on:

- **The service.** `rust-api` in `docker-compose.yml`, in the `rust` profile, so
  a plain `docker compose pull` / `up -d` never touches it. It reads Postgres as
  `ks_rust_api` (below), publishes no port, and its healthcheck (`ks-api healthcheck`)
  asks `/readyz`: Postgres answers that role, at a revision this build
  serves. An image older than the schema is healthy, and says since when
  (`ahead_s`); the canary tells after an hour of it.
- **The switch.** `nginx/rust/routes.conf`, mounted as a directory; it names the
  trend alone (the owner's yes, 2026-12-02).
  One line per route switches it —
  `location = /api/revenue/trend { include /etc/nginx/rust/proxy.conf; }` —
  and deleting the line and reloading nginx takes it back, while web still
  has the route. The trend's line also sets `$rust_trend_filters serve`, the
  header described under "What it answers", which the running image reads no
  more.
- **No fallback.** Every answer of the service reaches the page as it is, its
  503 included. Where there is none — no container, a refused or reset
  connection, or nothing within `proxy_read_timeout` — nginx answers a JSON
  503 of its own (`@rust_unavailable` in `server.conf`), the same body as the
  service's. In nginx's log such a request has `us=502` or `us=504` beside its
  503, or `ua=- us=-` when the container's name resolved to nothing.
- **The deploy.** `deploy.yml` builds this image only when `rust/**` or
  `Dockerfile.rust` changed, on an arm64 runner, and deploys it in its own job:
  pull, `up` under the profile, wait for healthy, `nginx -t`, `nginx -s reload`.
  A change to `routes.conf` alone is that job's reload and nothing else
  (`deploy/changed_components.py` decides).

## The guards

Four things stand between the service and a wrong answer, or a missing one,
that nobody notices.

- **`Vary: Accept-Encoding`**, as the app's stack sets it: on every answer
  with a body, compressed or not, because its `BaseHTTPMiddleware`s hand GZip
  a stream and GZip marks any stream; not on an empty body, the timeout's own
  504 or an unhandled exception's 500 (`vary` in `src/http.rs`). nginx's
  `gzip_vary` covers only what it would compress, a 200, 403 or 404 of 256
  bytes and up. Both harnesses compare the header; the first port, by GZip's
  500-byte minimum, differed on 11 140 answers.
- **The canary**, in the bot's container (`bot/canary.py`, "The revenue
  chart's own service"): every 15 minutes it asks `/readyz` and `/stats` where
  `KS_RUST_API_URL` says the service is (`http://ks-rust-api:8090` in
  compose), and tells the admins, never through web:
  - `trend_service_down` (CRITICAL): it does not answer, or cannot read
    Postgres — asked twice, 20 seconds apart, on two passes running, so a
    deploy's restart is no page;
  - `trend_requests_refused` (WARN): it is up, and a request of the last half
    hour ended in an answer it could not give, each reason named with its
    count; one is enough, as for web's own `read_refused`;
  - `trend_service_older_than_schema` (WARN): the database has been ahead of
    its build for over an hour, so the Rust half of a deploy did not land;
  - `trend_service_unwatched` (WARN): it answers, and not in the form the
    canary reads.

  Each says so once more when it is over. While Python answered for it, a
  dead service was only a line in the 09:00 digest.
- **The drift sensor**: `test_python_answers_the_trend_as_recorded` in
  `tests/integration/test_rust_pilot_trend.py`, the `drift` job of
  `.github/workflows/rust-pilot.yml`. Python's answers to the harness's 8 655
  requests, the page's own and the filtered ones included, on the harness's
  seed, against the ones kept in full in
  `tests/integration/golden/rust_trend.json.xz`; no Rust is built. A Python
  change that moves the trend's answer fails the pull request that made it.
  Then: port it to `crates/ks-api` and record again with
  `KS_TREND_GOLDEN=write` (the module says how).
- **Its own role**, `deploy/rust/ks_rust_api.sql`: SELECT on the nine tables
  the pilot reads (`tests/unit/test_rust_api_role.py` holds the list to its
  statements), read-only sessions, five connections, `statement_timeout` 3 s
  and `lock_timeout` 1 s. A statement the role stops is a 503 the page asks
  again after (`timeout` in `/stats`); Python's role has no such limits, and
  while Python stood behind this service its answer took the place. The pool
  waits 2.5 s for a connection (`KS_PILOT_POOL_WAIT`). CI's harness reads as
  this role; compose names it with `KS_RUST_API_PASSWORD` from `.env`, empty
  by default so that a missing password costs the Rust step and not every
  compose command.
