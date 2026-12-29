#
# Copyright IBM Corp. 2025 - 2026
# SPDX-License-Identifier: Apache-2.0
#

"""
The golden files the static dashboard is tested against are up to date.

``dashboard/src/lib/staticApi.test.ts`` checks the browser's answers against
these files; this checks the files against the API. Together they mean that a
change to an endpoint cannot leave the static site quietly answering the old
way.
"""

import json
from pathlib import Path

import pytest

pytest.importorskip("fastapi")

from tests.regen_static_golden import GOLDEN_DIR, write_golden  # noqa: E402

STALE = (
    "The API or the site export changed. Regenerate with "
    "`python -m tests.regen_static_golden`, then run the frontend tests: they "
    "will show whether staticApi.ts has to change too."
)


def _tree(root: Path) -> dict:
    # Parsed, not compared as bytes: key order is not part of the contract.
    return {
        str(p.relative_to(root)): (
            json.loads(p.read_text(encoding="utf-8"))
            if p.suffix == ".json"
            else p.read_bytes()
        )
        for p in root.rglob("*")
        if p.is_file()
    }


def test_golden_files_are_current(tmp_path):
    write_golden(tmp_path)
    fresh, committed = _tree(tmp_path), _tree(GOLDEN_DIR)
    assert sorted(fresh) == sorted(committed), STALE
    changed = [name for name in fresh if fresh[name] != committed[name]]
    assert not changed, f"{changed}: {STALE}"
