"""What a deploy writes into nginx/ is what nginx then serves, with no restart.

Until 2026-11-29 nginx.conf, security-headers.conf and error.html were each
bind-mounted alone. A single-file bind mount is bound to the inode it saw when
the container was created, and a deploy's `git reset --hard` replaces every
file it changes: the container went on reading the old file, `nginx -s
reload` re-read it and reported success, and an edit reached nginx only when
something recreated the container. Found on 2026-08-23, when that day's
resolver fix was not in the running nginx, and again on 2026-11-29, when
#420's SMS send timeout was not.

Now nginx/ is mounted as a directory, where each open finds the file the reset
wrote. nginx/entry.conf is the one file mounted alone, at the path nginx opens
at start, and only includes the configuration. Every Python deploy runs
`nginx -t`, then `nginx -s reload`, before its health gate, and
`worker_shutdown_timeout` bounds the old worker each reload leaves.

There is no nginx here. The wiring was rehearsed on nginx 1.31 with these
files before merging (the pull request has the run); these hold the facts it
relied on, read from the files' structure rather than grepped.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Dict, Iterator, List, Optional, Tuple

import yaml

from web import middleware

REPO = Path(__file__).resolve().parents[2]
COMPOSE = yaml.safe_load((REPO / "docker-compose.yml").read_text(encoding="utf-8"))
NGINX_SERVICE = COMPOSE["services"]["nginx"]
WORKFLOW = yaml.safe_load(
    (REPO / ".github" / "workflows" / "deploy.yml").read_text(encoding="utf-8"))

# The one file mounted alone, and the path nginx opens without being told.
ENTRY_SOURCE = "./nginx/entry.conf"
NGINX_MAIN = "/etc/nginx/nginx.conf"
# Where the directory mount puts nginx/.
CONFIG_DIR = "/etc/nginx/ks"
# The host's other sites: one folder per app under /opt/nginx-sites on the host,
# written by that app's own installer and never by a deploy of this project.
# nginx reads them by this one glob. The include graph stops there: none of
# those files is in the checkout, and none of them is this project's to check.
SITES_SOURCE = "/opt/nginx-sites"
SITES_DIR = "/etc/nginx/sites"
SITES_INCLUDE = f"{SITES_DIR}/*/*.conf"
# nginx's own proxy_read_timeout and proxy_send_timeout where none is set.
NGINX_DEFAULT_TIMEOUT_S = 60


# ── the configuration, as nginx reads it ────────────────────────────────────


@dataclass
class Directive:
    name: str
    args: List[str]
    block: Optional[List["Directive"]] = None


def _tokens(text: str) -> Iterator[str]:
    """Words, quoted strings, and `{`, `}`, `;`; comments dropped."""
    i, n = 0, len(text)
    while i < n:
        c = text[i]
        if c.isspace():
            i += 1
        elif c == "#":
            while i < n and text[i] != "\n":
                i += 1
        elif c in "{};":
            yield c
            i += 1
        elif c in "\"'":
            j = i + 1
            while j < n and text[j] != c:
                j += 2 if text[j] == "\\" else 1
            yield text[i:j + 1]
            i = j + 1
        else:
            j = i
            while j < n and not text[j].isspace() and text[j] not in "{};\"'":
                j += 1
            yield text[i:j]
            i = j


def _parse(tokens: Iterator[str]) -> List[Directive]:
    directives: List[Directive] = []
    words: List[str] = []
    for token in tokens:
        if token == ";":
            directives.append(Directive(words[0], words[1:]))
            words = []
        elif token == "{":
            directives.append(Directive(words[0], words[1:], _parse(tokens)))
            words = []
        elif token == "}":
            assert not words, f"`{' '.join(words)}` is not closed before `}}`"
            return directives
        else:
            words.append(token)
    assert not words, f"`{' '.join(words)}` is not closed at the end of the file"
    return directives


def _unquote(word: str) -> str:
    return word[1:-1] if len(word) > 1 and word[0] == word[-1] and word[0] in "\"'" else word


def _conf(path: Path) -> List[Directive]:
    return _parse(_tokens(path.read_text(encoding="utf-8")))


def _walk(directives: List[Directive],
          skip: Callable[[Directive], bool] = lambda d: False) -> Iterator[Directive]:
    """Every directive, blocks entered, except a block `skip` names."""
    for d in directives:
        if skip(d):
            continue
        yield d
        if d.block is not None:
            yield from _walk(d.block, skip)


def _seconds(value: str) -> float:
    m = re.fullmatch(r"(\d+)(ms|s|m|h)?", value)
    assert m, f"{value!r} is not an nginx time this test reads"
    return int(m.group(1)) * {"ms": 0.001, "s": 1, "m": 60, "h": 3600}[m.group(2) or "s"]


# ── the mounts, as compose declares them ────────────────────────────────────


@dataclass(frozen=True)
class Mount:
    service: str
    source: str  # as written in docker-compose.yml
    target: str

    @property
    def from_checkout(self) -> bool:
        return not self.source.startswith(("/", "~"))

    @property
    def host(self) -> Path:
        return (REPO / self.source).resolve()


def _bind_mounts(name: str, service: dict) -> List[Mount]:
    mounts = []
    for volume in service.get("volumes") or []:
        if isinstance(volume, dict):
            if volume.get("type") == "bind":
                mounts.append(Mount(name, volume["source"], volume["target"]))
        else:
            source, target = volume.split(":")[:2]
            if source.startswith((".", "/", "~")):  # anything else names a volume
                mounts.append(Mount(name, source, target))
    return mounts


def _resolve(container_path: str) -> Tuple[Mount, Path]:
    """The nginx mount a path in its container comes through, and the file."""
    candidates = [
        m for m in _bind_mounts("nginx", NGINX_SERVICE)
        if container_path == m.target or container_path.startswith(m.target.rstrip("/") + "/")
    ]
    assert candidates, f"{container_path} comes through no mount of the nginx service"
    mount = max(candidates, key=lambda m: len(m.target))
    assert mount.from_checkout, (
        f"{container_path} comes from {mount.source} on the host, which no deploy writes")
    rest = container_path[len(mount.target):].lstrip("/")
    return mount, (mount.host / rest) if rest else mount.host


def _read_by_nginx() -> Dict[str, Path]:
    """Every file nginx reads, by its path in the container: the include
    graph followed from the file nginx opens at start."""
    seen: Dict[str, Path] = {}
    todo = [NGINX_MAIN]
    while todo:
        path = todo.pop()
        if path in seen:
            continue
        mount, host = _resolve(path)
        assert host.is_file(), f"nginx reads {path}, which is {host}, not a file in the checkout"
        assert mount.source == ENTRY_SOURCE or mount.host.is_dir(), (
            f"nginx reads {path} through {mount.source}, a single-file mount: "
            f"a deploy's edit of it would never reach nginx")
        seen[path] = host
        for d in _walk(_conf(host)):
            if d.name == "include":
                (arg,) = d.args
                arg = _unquote(arg)
                if arg == SITES_INCLUDE:
                    continue  # the host's other sites: not this checkout's (SITES_DIR)
                assert not set(arg) & set("*?["), (
                    f"{host.name} includes {arg}, a glob; teach this test to follow it")
                todo.append(arg)
    return seen


def _python_deploy_script() -> str:
    step = next(s for s in WORKFLOW["jobs"]["deploy"]["steps"] if "script" in (s.get("with") or {}))
    return step["with"]["script"]


# ── the tests ───────────────────────────────────────────────────────────────


def test_no_service_mounts_a_single_file_of_the_checkout():
    """A deploy's `git reset --hard` replaces each file it changes, and a
    single-file bind mount keeps the inode it was created with: the service
    reads the old file until it is recreated, and nothing says so. Mount the
    directory. Every service is read, not only nginx: postgres, the api log
    and the pilot would fall into the same trap. The one exception is nginx's
    entry, which never changes (the next test)."""
    alone = sorted(
        (m.service, m.source)
        for name, service in COMPOSE["services"].items()
        for m in _bind_mounts(name, service)
        if m.from_checkout and m.host.is_file()
    )
    assert alone == [("nginx", ENTRY_SOURCE)], alone


def test_the_entry_only_includes_the_configuration():
    """nginx opens /etc/nginx/nginx.conf without being told, so that path is
    the one a file has to be mounted at, and every `nginx -t`, `nginx -T` and
    `nginx -s reload` (the healthcheck, both deploys, a human) finds the
    configuration without a `-c`. Mounted alone, the file may never change, or
    the inode trap is back: it holds one directive, and the configuration it
    names comes through the directory."""
    mounts = {(m.source, m.target) for m in _bind_mounts("nginx", NGINX_SERVICE)}
    assert (ENTRY_SOURCE, NGINX_MAIN) in mounts, mounts
    assert ("./nginx", CONFIG_DIR) in mounts, mounts
    entry = _conf(REPO / "nginx" / "entry.conf")
    assert [(d.name, d.args) for d in entry] == [("include", [f"{CONFIG_DIR}/nginx.conf"])]


def test_every_file_nginx_reads_comes_through_a_directory():
    """Followed from the entry, include by include: each file exists in the
    checkout, and each but the entry arrives through a directory mount. The
    reading is not vacuous: the files the configuration is known to include
    are among those reached."""
    reached = {str(host.relative_to(REPO)) for host in _read_by_nginx().values()}
    assert {
        "nginx/entry.conf",
        "nginx/nginx.conf",
        "nginx/security-headers.conf",
        "nginx/rust/server.conf",
        "nginx/rust/routes.conf",
    } <= reached, sorted(reached)


def test_the_hosts_other_sites_come_from_their_own_folders():
    """Another app on this host that needs 80 or 443 brings its own folder
    under /opt/nginx-sites. nginx may only read it. It is included beside the
    dashboard's server, never inside it. And that one glob is the only place
    nginx reads a file that no deploy of this project writes."""
    volumes = NGINX_SERVICE["volumes"]
    assert f"{SITES_SOURCE}:{SITES_DIR}:ro" in volumes, volumes
    main = _conf(_resolve(f"{CONFIG_DIR}/nginx.conf")[1])
    (http,) = [d for d in main if d.name == "http"]
    beside = [d.args for d in http.block or [] if d.name == "include"]
    assert [SITES_INCLUDE] in beside, beside
    servers = [d for d in http.block or [] if d.name == "server"]
    inside = [d.args for s in servers for d in _walk(s.block or []) if d.name == "include"]
    assert [SITES_INCLUDE] not in inside, inside
    host_mounts = [m.target for m in _bind_mounts("nginx", NGINX_SERVICE)
                   if not m.from_checkout and m.target.startswith("/etc/nginx")]
    assert host_mounts == [SITES_DIR], host_mounts


def test_the_error_page_comes_through_the_directory_and_nothing_else_does():
    """`error_page` sends a 502 to /error.html, which nginx serves from a
    `root`. That root is now nginx/ itself, so the location stays an exact,
    internal one: no other file in the directory can ever be served."""
    main = _conf(_resolve(f"{CONFIG_DIR}/nginx.conf")[1])
    assert any(d.name == "error_page" and d.args[-1] == "/error.html" for d in _walk(main))
    pages = [d for d in _walk(main) if d.name == "location" and d.args == ["=", "/error.html"]]
    assert len(pages) == 1, pages
    body = pages[0].block or []
    assert any(d.name == "internal" for d in body)
    (root,) = [d.args[0] for d in body if d.name == "root"]
    mount, host = _resolve(f"{root.rstrip('/')}/error.html")
    assert host == (REPO / "nginx" / "error.html").resolve()
    assert mount.host.is_dir(), mount


def test_every_python_deploy_tests_then_reloads_nginx():
    """`up -d` recreates nginx only when its own service changes, so without
    a reload an edit waits for the next recreate. The order is the point:
    after the reset and `up -d`, so the files and the container are this
    commit's; `-t` failing the run rather than a reload nginx would refuse in
    silence; and before the health gate, which then goes through the reloaded
    nginx. Either step failing fails the run."""
    nginx = NGINX_SERVICE["container_name"]
    lines = [line.strip() for line in _python_deploy_script().splitlines()]

    def at(fragment: str) -> int:
        found = [i for i, line in enumerate(lines) if fragment in line and not line.startswith("#")]
        assert found, f"the Python deploy runs no {fragment!r}"
        return found[0]

    def fails_the_run(start: int) -> bool:
        end = next(i for i in range(start, len(lines)) if lines[i] == "fi")
        return "exit 1" in lines[start + 1:end]

    reset = at("git reset --hard")
    up = at("docker compose up -d")
    test = at(f"if ! docker exec {nginx} nginx -t; then")
    reload_ = at(f"docker exec {nginx} nginx -s reload")
    gate = at("https://ksanalytics.duckdns.org/api/health")
    assert reset < up < test < reload_ < gate, (reset, up, test, reload_, gate)
    assert lines[reload_].startswith("if ! "), lines[reload_]
    assert fails_the_run(test) and fails_the_run(reload_)


def test_a_reload_never_cuts_a_request_that_is_still_given_time():
    """Every deploy reloads nginx, and an old worker serves what it holds
    until it ends. A WebSocket under /ws/ can hold one for hours, so each
    deploy could leave a worker behind, in a container of 128 MB. The bound is
    `worker_shutdown_timeout`, in nginx's main context, and it must outlast
    every timeout a request is still given — nginx's, in every file under
    nginx/, and the app's — or a reload would cut an SMS send mid-roster. The
    WebSocket is what it is there to end: the page reconnects."""
    top = _conf(_resolve(f"{CONFIG_DIR}/nginx.conf")[1])
    (bound,) = [_seconds(d.args[0]) for d in top if d.name == "worker_shutdown_timeout"]

    def websocket(d: Directive) -> bool:
        return d.name == "location" and d.args[-1] == "/ws/"

    given = {
        "nginx default": NGINX_DEFAULT_TIMEOUT_S,
        "SLOW_ENDPOINT_TIMEOUT": middleware.SLOW_ENDPOINT_TIMEOUT,
        "DEFAULT_REQUEST_TIMEOUT": middleware.DEFAULT_REQUEST_TIMEOUT,
    }
    for conf in sorted((REPO / "nginx").rglob("*.conf")):
        for d in _walk(_conf(conf), skip=websocket):
            if d.name in ("proxy_read_timeout", "proxy_send_timeout"):
                given[f"{conf.relative_to(REPO)}: {d.name} {d.args[0]}"] = _seconds(d.args[0])
    assert len(given) > 3, "no timeout read from nginx/: the reading is vacuous"
    assert bound > max(given.values()), (bound, given)
    assert any(websocket(d) for d in _walk(top)), (
        "the WebSocket location this exempts is gone; rewrite this test's exemption")
