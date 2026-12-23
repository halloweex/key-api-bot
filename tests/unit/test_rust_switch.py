"""The switch that sends a route to the Rust service, as facts about five files.

What these hold is the promise that makes merging the switch safe: until
nginx/rust/routes.conf names a location, nothing anybody is answered changes.
The service starts in a profile the Python deploy never names, nginx reaches it
by a name resolved per request, so nginx starts with or without it, and the
include that routes to it names the trend alone, switched on the owner's yes
(the Rust plan, revision 3, step 5). When a route is listed, the service
reads as `ks_rust_api`, answers from an image built without the test clock,
and answers alone: what it says reaches the page as it said it, and when it
says nothing nginx gives the app's own 503, never web's answer.

The behaviour itself was rehearsed with real containers — nginx 1.31, the
service built from Dockerfile.rust, uvicorn serving `web.main.app`, one
Postgres; and an upstream that refuses, closes, sleeps or is not there — and
is described in the pull requests; these pin the wiring it relied on.
"""
from __future__ import annotations

import asyncio
import re
from pathlib import Path
from typing import List

import yaml

REPO = Path(__file__).resolve().parents[2]
COMPOSE = yaml.safe_load((REPO / "docker-compose.yml").read_text())
SERVICE = COMPOSE["services"]["rust-api"]
NGINX_SERVICE = COMPOSE["services"]["nginx"]
WORKFLOW = yaml.safe_load((REPO / ".github" / "workflows" / "deploy.yml").read_text())
JOBS = WORKFLOW["jobs"]
NGINX_CONF = (REPO / "nginx" / "nginx.conf").read_text()
RUST_DIR = REPO / "nginx" / "rust"
ROUTES = (RUST_DIR / "routes.conf").read_text()
SERVER = (RUST_DIR / "server.conf").read_text()
PROXY = (RUST_DIR / "proxy.conf").read_text()
DOCKERFILE = (REPO / "Dockerfile.rust").read_text()
RUST_SRC = REPO / "rust" / "crates" / "ks-api" / "src"
# The trend's filters switch, as proxy.conf sends it to the pilot.
FILTERS_HEADER = "proxy_set_header X-Pilot-Filters $rust_trend_filters;"
TREND_LINE = "location = /api/revenue/trend { include /etc/nginx/rust/proxy.conf; }"
SWITCHED_TREND_LINE = ("location = /api/revenue/trend { set $rust_trend_filters serve; "
                       "include /etc/nginx/rust/proxy.conf; }")


def _directives(text: str) -> str:
    """The configuration with its comments and blank lines taken out."""
    lines = (line.split("#", 1)[0].strip() for line in text.splitlines())
    return "\n".join(line for line in lines if line)


def _block(text: str, opener: str) -> str:
    """The body of the first `opener { ... }`, braces matched."""
    start = text.index(opener)
    depth, i = 0, text.index("{", start)
    for j in range(i, len(text)):
        if text[j] == "{":
            depth += 1
        elif text[j] == "}":
            depth -= 1
            if depth == 0:
                return text[i + 1:j]
    raise AssertionError(f"{opener!r} is never closed")


def _headers(block: str) -> List[str]:
    return sorted(re.findall(r"^\s*(proxy_set_header .+;)", block, re.MULTILINE))


def _rust_deploy_script() -> str:
    return JOBS["deploy-rust"]["steps"][0]["with"]["script"]


def _python_deploy_script() -> str:
    step = next(s for s in JOBS["deploy"]["steps"] if "script" in (s.get("with") or {}))
    return step["with"]["script"]


class TestOnlyTheTrendIsSwitched:
    def test_routes_conf_names_the_trend_alone(self):
        """The one promise the rest depends on: as merged, this file routes
        the trend's exact location and nothing else, so every other request
        still goes to web through nginx.conf. A second route is a second yes.
        Its filters are switched on (the owner's yes of 2026-12-06)."""
        assert _directives(ROUTES) == SWITCHED_TREND_LINE, _directives(ROUTES)

    def test_the_line_it_documents_is_the_one_proxy_conf_serves(self):
        """The commented example is what an operator copies when switching."""
        assert TREND_LINE in ROUTES
        assert SWITCHED_TREND_LINE.replace("set $rust_trend_filters serve; ", "") == TREND_LINE

    def test_the_always_included_part_routes_nothing(self):
        """server.conf is included whatever routes.conf says, so a location
        with a path in it would be a route switched by default. It declares
        the named answer for a service that gave none, and nothing else."""
        assert re.findall(r"^\s*location\s+(\S+)", _directives(SERVER), re.MULTILINE) == [
            "@rust_unavailable"
        ]


class TestTheTrendFiltersSwitch:
    """The trend's header filters (a category, a brand, a promocode, source 3)
    are the service's whatever nginx says. It used to need the word:
    proxy.conf sends `X-Pilot-Filters` from a variable server.conf leaves
    empty and routes.conf sets on the trend, the owner's yes of 2026-12-06.
    It goes on doing so, because a deploy reloads nginx minutes before it
    replaces the service, and the image from before this one answers a
    filtered request with a 501 without it. Rehearsed with nginx 1.31 and the
    real files: whatever a client sends, the service sees one `serve`."""

    def test_proxy_conf_sends_it_from_the_variable_alone(self):
        assert _headers(PROXY).count(FILTERS_HEADER) == 1
        assert not [h for h in _headers(PROXY)
                    if "x-pilot-filters" in h.lower() and h != FILTERS_HEADER]

    def test_server_conf_leaves_it_empty(self):
        assert 'set $rust_trend_filters "";' in _directives(SERVER)

    def test_routes_conf_switches_them_on_the_trend_alone(self):
        """The owner's yes of 2026-12-06, after three clean evenings of their
        shadow: the trend's line sets the variable, and no other line does."""
        directives = _directives(ROUTES).splitlines()
        assert SWITCHED_TREND_LINE in directives
        assert sum("rust_trend_filters" in line for line in directives) == 1

    def test_the_service_reads_no_such_header(self):
        for path in sorted(RUST_SRC.rglob("*.rs")):
            assert "pilot-filters" not in path.read_text().lower(), path

    def test_the_shadow_sends_the_same(self):
        from core import rust_trend_shadow as shadow

        assert (shadow.FILTERS_HEADER.lower(), shadow.FILTERS_SERVE) == ("x-pilot-filters", "serve")


class TestNginxStartsWithOrWithoutThePilot:
    def test_the_include_sits_in_the_https_server(self):
        bodies = [_block(NGINX_CONF[m.start():], "server")
                  for m in re.finditer(r"\bserver\s*\{", NGINX_CONF)]
        tls = [b for b in bodies if "listen 443 ssl;" in b]
        assert len(tls) == 1
        assert "include /etc/nginx/rust/server.conf;" in _directives(tls[0])

    def test_the_directory_is_mounted_not_its_files(self):
        """A single-file bind mount is bound to the inode it saw at creation,
        and `git reset --hard` replaces the file: nginx would reload the old
        routes and report success (deploy/postgres-move-runbook.md)."""
        volumes = NGINX_SERVICE["volumes"]
        assert "./nginx/rust:/etc/nginx/rust:ro" in volumes
        assert not [v for v in volumes if v.startswith("./nginx/rust/")], volumes

    def test_the_pilot_is_reached_by_a_variable_never_an_upstream_block(self):
        """An `upstream` block resolves its names once, at load, and fails the
        load when one does not resolve — and the pilot's container is absent
        whenever its profile is not started. The 2026-08-23 outage is why
        nginx.conf has no upstream block either."""
        for name, text in (("nginx.conf", NGINX_CONF), ("server.conf", SERVER),
                           ("proxy.conf", PROXY), ("routes.conf", ROUTES)):
            assert not re.search(r"^\s*upstream\s", _directives(text), re.MULTILINE), name
        assert "set $rust_upstream ks-rust-api;" in _directives(SERVER)
        assert "proxy_pass http://$rust_upstream:8090;" in _directives(PROXY)

    def test_nginx_does_not_wait_for_the_pilot(self):
        assert "rust-api" not in (NGINX_SERVICE.get("depends_on") or {})


def _unavailable() -> str:
    return _block(SERVER, "location @rust_unavailable")


class TestTheServiceAnswersAlone:
    def test_web_is_never_asked_instead(self):
        """Nothing in the switched part names web. Read off the directives:
        the comments say who web is."""
        for name, text in (("server.conf", SERVER), ("proxy.conf", PROXY),
                           ("routes.conf", ROUTES)):
            assert "web" not in _directives(text), name

    def test_what_the_service_says_passes_through(self):
        """With `proxy_intercept_errors` off, nginx's default, `error_page`
        is for the errors nginx makes itself: no container, a refused or a cut
        connection, no answer in time. Turned on it would put the page's one
        sentence over the service's own 500s and 503s."""
        for text in (NGINX_CONF, SERVER, PROXY, ROUTES):
            assert "proxy_intercept_errors" not in _directives(text)
        assert re.findall(r"^error_page .+;$", _directives(PROXY), re.MULTILINE) == [
            "error_page 502 503 504 = @rust_unavailable;"
        ]

    def test_when_it_says_nothing_the_page_gets_the_apps_own_503(self):
        """To the byte what web answers for data it cannot read, so the page
        reads it as it reads every other tab's: the server is warming up, and
        it asks again by itself. Under the server's own `error_page` it would
        be an HTML page."""
        from core.read_fallback import ReadUnavailable
        from web.main import app

        handler = app.exception_handlers[ReadUnavailable]
        answer = asyncio.run(handler(None, ReadUnavailable("dashboard")))
        block = _unavailable()
        [(status, body)] = re.findall(r"^\s*return (\d+) '((?:[^'\\]|\\.)*)';$", block,
                                      re.MULTILINE)
        assert (int(status), body.replace("\\'", "'").encode()) == (
            answer.status_code, answer.body)
        assert "default_type application/json;" in _directives(block)
        assert answer.headers["content-type"] == "application/json"

    def test_it_keeps_the_sites_security_headers(self):
        """An `add_header` of a block's own drops every inherited one."""
        for text in (PROXY, _unavailable(), ROUTES):
            assert "add_header" not in _directives(text)

    def test_a_switched_route_is_proxied_as_the_api_location_proxies(self):
        """The service's location sends web's headers and adds `location
        /api/`'s `expires`: a client cannot tell who answered. Read off
        `location /api/` rather than written here: it went from `expires 60s`
        to `expires -1` on 2026-11-20, and a switched route would have kept the
        browser's minute of cache that change removed."""
        api = _block(NGINX_CONF, "location /api/")
        # The filters switch goes to the service alone (TestTheTrendFiltersSwitch).
        assert [h for h in _headers(PROXY) if h != FILTERS_HEADER] == _headers(api)
        expires = re.findall(r"^expires .+;$", _directives(api), re.MULTILINE)
        assert len(expires) == 1, expires
        assert re.findall(r"^expires .+;$", _directives(PROXY), re.MULTILINE) == expires

    def test_both_ends_log_what_the_service_gave(self):
        log_format = re.search(r"log_format timed_upstream (.+?);", NGINX_CONF, re.DOTALL).group(1)
        assert "$upstream_addr" in log_format and "$upstream_status" in log_format
        for text in (PROXY, _unavailable()):
            assert "access_log /var/log/nginx/access.log timed_upstream;" in _directives(text)


class TestTheService:
    def test_it_sits_in_a_profile_the_python_deploy_never_names(self):
        """A plain `docker compose pull` / `up -d` neither pulls its image nor
        starts it, so the pilot cannot fail a Python deploy."""
        assert SERVICE["profiles"] == ["rust"]
        assert "--profile" not in _python_deploy_script()

    def test_it_publishes_no_port(self):
        """Charter rule 12. nginx reaches it inside the project's network."""
        assert "ports" not in SERVICE

    def test_it_is_on_the_internal_network_only(self):
        assert SERVICE["networks"] == ["default"]

    def test_it_reads_as_its_own_role(self):
        """`ks_rust_api` holds SELECT on the tables the pilot reads and nothing
        else (deploy/rust/ks_rust_api.sql, tests/unit/test_rust_api_role.py), so
        "the pilot writes nothing" is a grant, not only a property of its code."""
        env = SERVICE["environment"]
        assert env["KS_PG_DSN"].startswith("postgresql://ks_rust_api:${KS_RUST_API_PASSWORD")
        assert env["KS_PG_DSN"].endswith("@postgres:5432/ks")
        assert not [k for k, v in env.items() if "ks_app" in str(v)]

    def test_it_takes_no_env_file(self):
        """Named variables only: `.env` whole would hand it every secret."""
        assert "env_file" not in SERVICE
        assert set(SERVICE["environment"]) == {
            "KS_PG_DSN", "KS_PG_POOL_MAX", "KS_USER_STORE", "KS_BOT_STORE",
            "DASHBOARD_SECRET_KEY", "KS_HARDCODED_ADMIN_IDS",
        }

    def test_the_session_key_is_the_one_web_signs_with(self):
        """`config.web.secret_key or config.bot.token` (web/routes/auth.py):
        compose's `:-` takes the default when the variable is unset or empty,
        as `or` does."""
        assert SERVICE["environment"]["DASHBOARD_SECRET_KEY"] == "${DASHBOARD_SECRET_KEY:-${BOT_TOKEN:-}}"
        assert "config.web.secret_key or config.bot.token" in (REPO / "web" / "routes" / "auth.py").read_text()

    def test_the_admins_come_from_the_same_env(self):
        """The pilot refuses to start unless they hash to core.permissions'
        set, so a disagreement is loud at start rather than a session judged
        differently."""
        assert SERVICE["environment"]["KS_HARDCODED_ADMIN_IDS"] == "${ADMIN_USER_IDS:-}"
        assert "their hash is not the contract's" in (RUST_SRC / "main.rs").read_text()

    def test_its_memory_is_capped_without_swap(self):
        """The host is shared with other projects."""
        assert SERVICE["mem_limit"] == SERVICE["memswap_limit"]
        assert re.fullmatch(r"\d+m", SERVICE["mem_limit"]) and int(SERVICE["mem_limit"][:-1]) <= 256

    def test_its_healthcheck_asks_readiness(self):
        """Rule 13: a check that does the system's work. `/readyz` reads the
        schema's revision as ks_rust_api and answers 200 while the image can
        serve it (`schema.rs`); the image has no shell, so the binary itself
        asks it."""
        assert SERVICE["healthcheck"]["test"] == ["CMD", "/usr/local/bin/ks-api", "healthcheck"]
        assert 'probe(target, "/readyz")' in (RUST_SRC / "main.rs").read_text()
        assert '.route("/readyz", get(readyz))' in (RUST_SRC / "http.rs").read_text()

    def test_the_image_is_the_one_the_deploy_pushes(self):
        tags = _pilot_build()["tags"]
        assert SERVICE["image"] == "halloweex/keycrm-rust-api:latest"
        assert "${{ secrets.DOCKER_USERNAME }}/keycrm-rust-api:latest" in tags

    def test_it_listens_where_nginx_dials(self):
        last_stage = DOCKERFILE.rsplit("\nFROM ", 1)[1]
        assert "ENV KS_PILOT_LISTEN=0.0.0.0:8090" in last_stage
        assert SERVICE["expose"] == ["8090"]


def _pilot_build() -> dict:
    """build-rust's step that pushes the pilot's image, found by its tag: the
    same job pushes the core's worker too (Dockerfile.rust's `worker`)."""
    return next(step["with"] for step in JOBS["build-rust"]["steps"]
                if "keycrm-rust-api:latest" in step.get("with", {}).get("tags", ""))


class TestTheImageHasNoTestClock:
    def test_the_last_stage_is_the_service_built_without_the_feature(self):
        """A plain build — what the deploy does — produces the last stage. It
        copies the binary `build-api` made, and that build names no feature:
        `X-Pilot-Now` is compiled out of what production runs."""
        stages = re.split(r"^FROM ", DOCKERFILE, flags=re.MULTILINE)[1:]
        last = stages[-1]
        assert " AS " not in last.splitlines()[0], "the service must be the unnamed last stage"
        assert "COPY --from=build-api /out/ks-api /usr/local/bin/ks-api" in last
        build_api = next(s for s in stages if s.splitlines()[0].endswith(" AS build-api"))
        assert "cargo build --release --locked -p ks-api" in build_api
        assert "test-clock" not in build_api and "--features" not in build_api

    def test_the_deploy_builds_that_stage(self):
        build = _pilot_build()
        assert build["file"] == "./Dockerfile.rust"
        assert build["context"] == "rust"
        assert "target" not in build
        assert build["platforms"] == "linux/arm64"


class TestTheDeploySplitsTheHalves:
    def test_the_python_half_waits_for_its_flag(self):
        for job in ("build", "deploy"):
            assert JOBS[job]["if"] == "needs.changes.outputs.python == 'true'", job
        assert "changes" in JOBS["deploy"]["needs"]

    def test_the_rust_image_is_built_only_when_it_changed(self):
        assert JOBS["build-rust"]["if"] == "needs.changes.outputs.rust_image == 'true'"
        assert JOBS["build-rust"]["runs-on"] == "ubuntu-24.04-arm"

    def test_the_rust_deploy_runs_after_the_python_one_and_survives_its_skip(self):
        """`!failure()` and not the default `success()`: a skipped Python half
        is not a failure, a failed one is."""
        job = JOBS["deploy-rust"]
        assert job["needs"] == ["changes", "build-rust", "deploy"]
        assert job["if"].startswith("!cancelled() && !failure() && ")
        assert job["if"].endswith("needs.changes.outputs.rust_deploy == 'true'")

    def test_the_rust_deploy_touches_its_service_and_reloads_nginx(self):
        script = _rust_deploy_script()
        for line in ('git reset --hard "$GH_SHA"',
                     "docker compose --profile rust pull rust-api",
                     "docker compose --profile rust up -d --no-deps rust-api",
                     "docker exec keycrm-nginx nginx -t",
                     "docker exec keycrm-nginx nginx -s reload"):
            assert line in script, line
        assert script.index("nginx -t") < script.index("nginx -s reload")
        assert "= healthy ]" in script, "started is not ready"

    def test_each_half_is_measured_from_its_own_last_deploy(self):
        """Measured from the previous push, a run cancelled while pending would
        leave its changes undeployed: the newer run would not see them."""
        run = JOBS["changes"]["steps"][-1]["run"]
        assert "last_deployed deploy)" in run and "last_deployed deploy-rust)" in run
        assert "deploy/changed_components.py" in run
        assert (REPO / "deploy" / "changed_components.py").is_file()

    def test_one_deploy_at_a_time_still(self):
        assert WORKFLOW["concurrency"] == {"group": "deploy-production", "cancel-in-progress": False}
