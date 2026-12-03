"""The owner's Garmin connector: a server of its own in this nginx.

Not part of this project. garmin-mcp.service is a Python process on the host,
outside Docker, that serves the owner's own Garmin data read-only to claude.ai.
claude.ai reaches a custom connector only on the standard HTTPS port, and 443
is this nginx's, so nginx/garmin.conf hands the connector's name to the
service. These hold the three facts that file relies on, read from its
structure:

* Its names are never ksanalytics.duckdns.org or a name under it. The
  dashboard's session cookie is `samesite="lax"`, which a browser attaches to
  every same-site request, and a subdomain is the same site: a page served
  under one could POST to /api/ with the owner's session. duckdns.org being a
  public suffix is what makes another name under it another site
  (tests/integration/test_unauthenticated_surface.py measured it).
* It proxies to an address, never a name. A literal is not resolved, so
  nothing about the connector can fail this configuration's load (the
  2026-08-23 outage, at the top of nginx.conf).
* It does not serve the connector's dashboard, whose link carries its key in
  the path: the access log here would keep the key.
"""
from __future__ import annotations

import re
from pathlib import Path
from typing import List

REPO = Path(__file__).resolve().parents[2]
NGINX_CONF = (REPO / "nginx" / "nginx.conf").read_text(encoding="utf-8")
GARMIN_CONF = (REPO / "nginx" / "garmin.conf").read_text(encoding="utf-8")
DASHBOARD_SITE = "ksanalytics.duckdns.org"
INCLUDE = "include /etc/nginx/ks/garmin.conf;"


def _directives(text: str) -> str:
    """The file without its comments and blank lines."""
    lines = (line.split("#", 1)[0].rstrip() for line in text.splitlines())
    return "\n".join(line for line in lines if line.strip())


def _blocks(text: str, name: str) -> List[str]:
    """The bodies of every `name { … }` block, braces balanced."""
    bodies = []
    for match in re.finditer(rf"\b{name}\s*\{{", text):
        depth, i = 1, match.end()
        while depth:
            depth += {"{": 1, "}": -1}.get(text[i], 0)
            i += 1
        bodies.append(text[match.end():i - 1])
    return bodies


def _values(directive: str, text: str) -> List[str]:
    return re.findall(rf"^\s*{directive}\s+([^;]+);", text, re.MULTILINE)


def test_nginx_conf_includes_it_beside_its_servers_not_in_one():
    directives = _directives(NGINX_CONF)
    assert INCLUDE in directives
    for server in _blocks(directives, "server"):
        assert INCLUDE not in server, "garmin.conf declares servers: it belongs in `http`"


def test_its_names_are_never_the_dashboards_site():
    names = [n for line in _values("server_name", _directives(GARMIN_CONF)) for n in line.split()]
    assert names, "garmin.conf names no server"
    for name in names:
        assert name != DASHBOARD_SITE and not name.endswith("." + DASHBOARD_SITE), (
            f"{name} is the same site as the dashboard, whose Lax session cookie a "
            f"browser would send on its requests"
        )


def test_it_proxies_to_an_address_never_a_name():
    targets = _values("proxy_pass", _directives(GARMIN_CONF))
    assert targets, "garmin.conf proxies nothing: the reading is vacuous"
    for target in targets:
        assert re.fullmatch(r"https?://\d{1,3}(\.\d{1,3}){3}:\d+", target), (
            f"{target}: a name is resolved at load, and one that does not resolve "
            f"fails the load of the dashboard's nginx too"
        )


def test_it_does_not_serve_the_connectors_dashboard():
    directives = _directives(GARMIN_CONF)
    assert re.search(r"^\s*location\s+/d/\s*\{\s*return\s+404;\s*\}", directives, re.MULTILINE), (
        "the dashboard's link carries its key, and this nginx's access log would keep it"
    )
