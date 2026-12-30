#
# Copyright IBM Corp. 2025 - 2026
# SPDX-License-Identifier: Apache-2.0
#

"""
Serve an exported site the way GitHub Pages does, to test and preview it.

    python scripts/ci/serve_pages.py _site --port 8124

`python -m http.server` will not do: what needs testing is what it leaves out.
The site lives under the repository's name rather than at the root, an address
without an extension finds its `.html` file, and any other unknown address gets
`404.html` *with a 404 status*, which is what lets a deep link open the app.
"""

import argparse
import gzip
import mimetypes
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Tuple
from urllib.parse import quote, unquote, urlsplit

COMPRESSIBLE = ("text/", "application/json", "application/javascript", "image/svg")


def resolve(root: Path, base: str, path: str) -> Tuple[int, Path]:
    """
    Return the status and the file GitHub Pages would answer *path* with.

    With a 301 it is the folder to redirect to, whose address `folder_url` gives.
    """
    if path == base.rstrip("/"):
        return 301, root
    if path.startswith(base):
        relative = unquote(path[len(base) :])
        target = (root / relative).resolve()
        if target == root or root in target.parents:
            if target.is_file():
                return 200, target
            page = target.with_name(target.name + ".html")
            if target != root and page.is_file():
                return 200, page
            if (target / "index.html").is_file():
                if path[-1] == "/":
                    return 200, target / "index.html"
                return 301, target
    return 404, root / "404.html"


def folder_url(root: Path, base: str, folder: Path) -> str:
    """
    Return the address of *folder*, with its trailing slash.

    It is written from the folder that was found rather than copied from the
    request, and percent-encoded, so it cannot put a line break in a header.
    """
    if folder == root:
        return base
    return f"{base}{quote(folder.relative_to(root).as_posix())}/"


class PagesHandler(BaseHTTPRequestHandler):
    """Answers GET and HEAD from a directory, by `resolve`'s rules."""

    protocol_version = "HTTP/1.1"

    def __init__(self, *args, root: Path, base: str, **kwargs):
        self.root = root
        self.base = base
        super().__init__(*args, **kwargs)

    def do_GET(self) -> None:
        path = urlsplit(self.path).path
        status, target = resolve(self.root, self.base, path)
        if status == 301:
            self.send_response(status)
            self.send_header("Location", folder_url(self.root, self.base, target))
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        body = target.read_bytes() if target.is_file() else b"Not found"
        kind = mimetypes.guess_type(target.name)[0] or "application/octet-stream"
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Cache-Control", "max-age=600")
        if kind.startswith(COMPRESSIBLE) and "gzip" in self.headers.get(
            "Accept-Encoding", ""
        ):
            body = gzip.compress(body, compresslevel=5)
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    do_HEAD = do_GET

    def log_message(self, format: str, *args) -> None:
        """Say nothing: a test run would drown in it."""


class PagesServer(ThreadingHTTPServer):
    """Several browsers opening at once is more than the default backlog of 5."""

    request_queue_size = 128
    daemon_threads = True


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0].strip())
    parser.add_argument("site", type=Path, help="Directory written by `site export`.")
    parser.add_argument("--port", type=int, default=8124)
    parser.add_argument("--base", default="/text2sql-eval-toolkit/")
    args = parser.parse_args()

    root = args.site.resolve()
    if not (root / "index.html").is_file():
        parser.error(f"{root} has no index.html; export it with --shell")
    base = "/" + args.base.strip("/") + "/" if args.base.strip("/") else "/"
    handler = partial(PagesHandler, root=root, base=base)
    with PagesServer(("127.0.0.1", args.port), handler) as server:
        print(f"http://127.0.0.1:{args.port}{base}")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
