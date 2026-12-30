#
# Copyright IBM Corp. 2025 - 2026
# SPDX-License-Identifier: Apache-2.0
#

"""
Tests for ``scripts/ci/serve_pages.py``.

The end-to-end tests open the exported site through this server, so it has to
answer as GitHub Pages does.  The redirects also have to be written from the
folder on disk: a ``Location`` copied from the request is a response-splitting
finding (CodeQL ``py/http-response-splitting``).
"""

from __future__ import annotations

import http.client
import importlib.util
import sys
import threading
from functools import partial
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "ci" / "serve_pages.py"
BASE = "/site/"


def _load():
    """Import the script by path; ``scripts/`` is not an importable package."""
    spec = importlib.util.spec_from_file_location("serve_pages", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


serve_pages = _load()


@pytest.fixture
def site(tmp_path: Path) -> Path:
    root = (tmp_path / "site").resolve()
    for name in ("index.html", "404.html", "about.html", "docs/index.html"):
        file = root / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(name)
    (root / "a b" / "ü").mkdir(parents=True)
    (root / "a b" / "ü" / "index.html").write_text("nested")
    (tmp_path / "secret.html").write_text("outside")
    return root


@pytest.fixture
def get(site: Path):
    """Return a function that requests a path and gives (status, headers, body)."""
    handler = partial(serve_pages.PagesHandler, root=site, base=BASE)
    with serve_pages.PagesServer(("127.0.0.1", 0), handler) as server:
        # shutdown() waits out one poll; the default of 0.5 s would dominate the tests.
        serve = partial(server.serve_forever, poll_interval=0.01)
        thread = threading.Thread(target=serve, daemon=True)
        thread.start()

        def request(path: str):
            connection = http.client.HTTPConnection(*server.server_address, timeout=10)
            try:
                connection.request("GET", path)
                response = connection.getresponse()
                return response.status, response.headers, response.read().decode()
            finally:
                connection.close()

        yield request
        server.shutdown()
        thread.join()


@pytest.mark.parametrize(
    "path, status, body",
    [
        ("/site/", 200, "index.html"),
        ("/site/about", 200, "about.html"),
        ("/site/about.html", 200, "about.html"),
        ("/site/docs/", 200, "docs/index.html"),
        ("/site/no/such/page", 404, "404.html"),
        ("/elsewhere", 404, "404.html"),
        ("/site/../secret", 404, "404.html"),
        ("/site/%2e%2e/secret.html", 404, "404.html"),
    ],
)
def test_answers_as_pages_does(get, path: str, status: int, body: str) -> None:
    assert get(path)[::2] == (status, body)


@pytest.mark.parametrize(
    "path, location",
    [
        ("/site", "/site/"),
        ("/site?x=1", "/site/"),
        ("/site/docs", "/site/docs/"),
        ("/site/a%20b/%C3%BC", "/site/a%20b/%C3%BC/"),
    ],
)
def test_redirects_a_folder_to_its_trailing_slash(
    get, path: str, location: str
) -> None:
    status, headers, body = get(path)
    assert (status, headers["Location"], body) == (301, location, "")
    assert get(location)[0] == 200


def test_the_redirect_is_written_from_the_folder_not_the_request(get) -> None:
    # The same folder, spelled differently: the client's spelling is not echoed.
    status, headers, _ = get("/site/docs/%2e%2e/./docs")
    assert (status, headers["Location"]) == (301, "/site/docs/")


def test_line_breaks_never_reach_the_location_header(tmp_path: Path) -> None:
    folder = tmp_path / "a\r\nX-Injected: 1"
    location = serve_pages.folder_url(tmp_path, BASE, folder)
    assert location == "/site/a%0D%0AX-Injected%3A%201/"


def test_the_site_can_be_served_at_the_root(site: Path) -> None:
    assert serve_pages.resolve(site, "/", "/docs") == (301, site / "docs")
    assert serve_pages.folder_url(site, "/", site / "docs") == "/docs/"
    assert serve_pages.folder_url(site, "/", site) == "/"
