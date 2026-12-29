#
# Copyright IBM Corp. 2025 - 2026
# SPDX-License-Identifier: Apache-2.0
#

"""
Export the dashboard's data as static files, so it can be hosted without a server.

``text2sql-eval-toolkit site export`` writes a ``data/`` tree that a static build
of the frontend (``npm run build:static``) reads instead of calling ``/api``.
GitHub Pages is the target, but nothing here is specific to it.

**One source of truth.** Every payload comes from the function that answers the
matching API route, so the two cannot disagree about a summary or a document.
What the API computes per request -- filtering, pagination, confusion matrices,
one pipeline's view of a record -- is computed in the browser by
``dashboard/src/lib/staticApi.ts``, and ``tests/test_static_site_golden.py``
holds that code to the real API's answers.

**Restricted benchmarks.** A benchmark flagged ``requires_sign_in`` gets exactly
what an anonymous visitor to a server gets: its tile, its overall scores and its
pipeline aliases. The check is here as well as in the data the public site is
built from (the published snapshot carries no Beaver records at all), because
this command also runs on machines that hold the full files.

Layout, relative to the output directory::

    data/site.json                       what was exported, from which snapshot
    data/deployment.json                 GET /api/deployment
    data/benchmarks.json                 GET /api/benchmarks
    data/metric-definitions.json         GET /api/evaluation-metric-definitions
    data/judge-configs/{index,NAME}.json GET /api/llm-judge/configs[/NAME]
    data/docs/{index,NAME}.json          GET /api/docs[/NAME]
    data/docs/assets/*                   images the notes reference
    data/logos/*                         benchmark logos
    data/benchmarks/ID/summary.json      GET .../summary
    data/benchmarks/ID/by-category.json  GET .../summary/by-category
    data/benchmarks/ID/aliases.json      GET .../pipeline-aliases
    data/benchmarks/ID/records.json      ids, questions and metrics, by column
    data/benchmarks/ID/records/N.json    one record, trimmed
"""

from __future__ import annotations

import json
import math
import re
import shutil
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence

from text2sql_eval_toolkit import __version__
from text2sql_eval_toolkit.indexing import build_index
from text2sql_eval_toolkit.indexing.store import EvalIndex, default_filters
from text2sql_eval_toolkit.logging import get_logger
from text2sql_eval_toolkit.safe_paths import safe_join
from text2sql_eval_toolkit.ui import (
    routers_benchmarks,
    routers_docs,
    routers_execution,
    routers_judge_configs,
)
from text2sql_eval_toolkit.ui.benchmark_access import NOINDEX, is_restricted
from text2sql_eval_toolkit.ui.dataframes import truncate_dataframe
from text2sql_eval_toolkit.ui.indexes import get_index
from text2sql_eval_toolkit.ui.models import BenchmarkSummary, DeploymentInfo
from text2sql_eval_toolkit.ui.paths import get_data_root, get_results_dir
from text2sql_eval_toolkit.ui.registry import STATIC_ASSET_SUBDIR
from text2sql_eval_toolkit.utils import get_benchmarks_info

logger = get_logger(__name__)

#: Bumped when the layout above changes shape.
SITE_FORMAT = 1

#: Marks a directory as this command's own output, and so safe to overwrite.
SITE_MARKER = Path("data") / "site.json"

#: The logo a tile falls back to when its benchmark names none.
GENERIC_LOGO = "generic.png"

#: Fields left out of a published record. Agent traces are about 70% of the
#: results by size; with them the site would not fit in GitHub Pages' 1 GB.
DROPPED_PREDICTION_FIELDS = ("agent_trace",)

#: Result tables inside a prediction, cut to the rows the dashboard shows.
PREDICTION_FRAMES = ("predicted_df", "logic_df")

#: GitHub Pages refuses a site above 1 GB. Warn with room to react.
SIZE_WARNING_BYTES = 800 * 1000 * 1000

#: Addresses that also get their own HTML file. GitHub Pages serves any other
#: address through 404.html, which works in a browser but carries a 404 status
#: that link previews and crawlers take at face value.
SHELL_PAGES = ("benchmarks", "insights", "compare", "errors", "llm-judge", "docs")

_NOINDEX_TAG = f'<meta name="robots" content="{NOINDEX}" />'

_BENCHMARK_ID = re.compile(r"[A-Za-z0-9_-]+")


class SiteExportError(RuntimeError):
    """The export cannot go ahead; the message says what to change."""


@dataclass
class SiteExportResult:
    """What an export produced."""

    out_dir: Path
    benchmarks: List[str]
    restricted: List[str]
    summary_only: List[str]
    files: int
    total_bytes: int


def _finite(value: Any) -> Any:
    """Replace NaN and infinities, which are not JSON, with null."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {k: _finite(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_finite(v) for v in value]
    return value


def _write_json(path: Path, payload: Any) -> None:
    if hasattr(payload, "model_dump"):
        payload = payload.model_dump(mode="json")
    path.parent.mkdir(parents=True, exist_ok=True)
    options: Dict[str, Any] = {"ensure_ascii": False, "separators": (",", ":")}
    try:
        text = json.dumps(payload, allow_nan=False, **options)
    except ValueError:
        # Python writes a bare NaN and a browser refuses the whole file over it.
        text = json.dumps(_finite(payload), allow_nan=False, **options)
    path.write_text(text, encoding="utf-8")


def _record_table(index: EvalIndex) -> Dict[str, Any]:
    """
    Every record's id, question and numeric metrics, stored by column.

    This is what the listing, its filters and the confusion matrices need, and
    all they need: at most 0.3 MB compressed for the published benchmarks, so
    the browser loads it once and never asks again.
    """
    count = index.record_count()
    summaries, _ = index.list_records(
        page=1, page_size=max(count, 1), **default_filters()
    )
    pipelines = index.pipeline_ids()
    metrics = index.metric_names()
    metric_ref = {name: i for i, name in enumerate(metrics)}

    values: List[Dict[str, List[Any]]] = [{} for _ in pipelines]
    absent: List[List[int]] = [[] for _ in pipelines]
    for position, summary in enumerate(summaries):
        for p, pipeline in enumerate(pipelines):
            evaluation = summary.predictions.get(pipeline)
            if evaluation is None:
                absent[p].append(position)
                continue
            for metric, value in evaluation.items():
                # The index's own test for what counts as a metric value.
                if not isinstance(value, (int, float)):
                    continue
                column = values[p].setdefault(
                    str(metric_ref[metric]), [None] * len(summaries)
                )
                column[position] = value

    return {
        "ids": [s.record_id for s in summaries],
        "questions": [s.question for s in summaries],
        "pipelines": pipelines,
        "metrics": metrics,
        "values": values,
        "absent": absent,
    }


def _trim_record(record_id: str, record: Dict[str, Any]) -> Dict[str, Any]:
    """
    One record as published: its own field names and shapes, cut for display.

    ``frames`` carries the true row counts, because a table that silently shows
    200 of 86,502 rows misreports the query's result. ``id`` lets a page opened
    before the results changed notice that this position holds another record.
    """
    trimmed = dict(record)
    frames: Dict[str, Any] = {"gt": [], "predictions": {}}

    if "gt_df" in record:
        gt = record["gt_df"]
        previews = []
        for frame in gt if isinstance(gt, list) else [gt]:
            preview, total, was_cut = truncate_dataframe(frame)
            previews.append(preview)
            frames["gt"].append([total, was_cut])
        trimmed["gt_df"] = previews if isinstance(gt, list) else previews[0]

    predictions: Dict[str, Any] = {}
    for pipeline, prediction in (record.get("predictions") or {}).items():
        if not isinstance(prediction, dict):
            predictions[pipeline] = prediction
            continue
        kept = {
            k: v for k, v in prediction.items() if k not in DROPPED_PREDICTION_FIELDS
        }
        for field in PREDICTION_FRAMES:
            if field not in kept:
                continue
            kept[field], total, was_cut = truncate_dataframe(kept[field])
            if field == "predicted_df":
                frames["predictions"][pipeline] = [total, was_cut]
        predictions[pipeline] = kept
    trimmed["predictions"] = predictions

    return {"id": record_id, "record": trimmed, "frames": frames}


def _artifact(benchmark_id: str) -> Path:
    return safe_join(get_results_dir(), f"{benchmark_id}-predictions_eval.json")


def _build_index(benchmark_id: str) -> None:
    """
    Make sure a benchmark's index is current, where it will be read.

    A server in public mode never builds one while answering, and public is the
    default mode, so on a fresh machine the routes would have nothing to read.
    """
    artifact = _artifact(benchmark_id)
    if artifact.is_file() and not is_restricted(benchmark_id):
        build_index(artifact)


def _export_benchmark(benchmark_id: str, out: Path) -> str:
    """Write one benchmark's files. Returns ``full``, ``summary`` or ``restricted``."""
    base = safe_join(out / "data" / "benchmarks", benchmark_id)
    _write_json(
        base / "summary.json", routers_benchmarks.get_benchmark_summary(benchmark_id)
    )
    _write_json(
        base / "aliases.json", routers_benchmarks.get_pipeline_aliases(benchmark_id)
    )
    if is_restricted(benchmark_id):
        return "restricted"

    _write_json(
        base / "by-category.json",
        routers_benchmarks.get_benchmark_summary_by_category(benchmark_id),
    )
    if not _artifact(benchmark_id).is_file():
        return "summary"

    index = get_index(benchmark_id)
    table = _record_table(index)
    _write_json(base / "records.json", table)
    # Named by position rather than by id: an id is free text, and a file name
    # is not.
    for position, record_id in enumerate(table["ids"]):
        record = index.read_record(record_id)
        if record is None:  # pragma: no cover - the id came from this index
            raise SiteExportError(f"{benchmark_id}: record {record_id} disappeared")
        _write_json(
            base / "records" / f"{position}.json", _trim_record(record_id, record)
        )
    return "full"


def _copy_logos(items: Sequence[BenchmarkSummary], out: Path) -> None:
    source = get_data_root() / STATIC_ASSET_SUBDIR
    target = out / "data" / "logos"
    target.mkdir(parents=True, exist_ok=True)
    for name in sorted({GENERIC_LOGO, *(i.logo for i in items if i.logo)}):
        try:
            logo = safe_join(source, name)
        except ValueError:
            logger.warning("Skipping logo with an unusable name: %s", name)
            continue
        if logo.is_file():
            shutil.copyfile(logo, target / logo.name)
        else:
            logger.warning("No logo at %s", logo)


def _export_docs(out: Path) -> None:
    listing = routers_docs.list_docs()
    base = out / "data" / "docs"
    _write_json(base / "index.json", listing)
    for doc in listing.items:
        _write_json(base / f"{doc.name}.json", routers_docs.get_doc(doc.name))

    source = routers_docs.docs_dir()
    if source is None or not (source / "assets").is_dir():
        return
    (base / "assets").mkdir(parents=True, exist_ok=True)
    for asset in sorted((source / "assets").iterdir()):
        # The API's own rule for what it serves, containment included.
        try:
            response = routers_docs.get_doc_asset(asset.name)
        except routers_docs.HTTPException:
            continue
        shutil.copyfile(response.path, base / "assets" / asset.name)


def _export_judge_configs(out: Path) -> None:
    listing = routers_judge_configs.list_llm_judge_configs()
    base = out / "data" / "judge-configs"
    for item in listing.items:
        # A path on the machine that ran the export means nothing to a reader.
        item.path = ""
        _write_json(
            base / f"{item.name}.json",
            routers_judge_configs.get_llm_judge_config(item.name),
        )
    _write_json(base / "index.json", listing)


def _check_shell(shell: Path) -> None:
    if not (shell / "index.html").is_file():
        raise SiteExportError(
            f"{shell} has no index.html. Build the static frontend first: "
            "cd dashboard && npm ci && npm run build:static"
        )


def _check_complete(registered: Sequence[str], exported: Sequence[str]) -> None:
    """Refuse to go on when a benchmark's results are not all here."""
    missing = [b for b in registered if b not in exported]
    missing += [
        b for b in exported if not is_restricted(b) and not _artifact(b).is_file()
    ]
    if missing:
        raise SiteExportError(
            f"Incomplete results in {get_results_dir()} for: {', '.join(missing)}. "
            "The site would be missing their scores or records."
        )


def _install_shell(shell: Path, out: Path, by_kind: Mapping[str, str]) -> None:
    """
    Put the static frontend build around the data.

    A restricted benchmark's page asks not to be indexed, as the server does
    with a header.
    """
    index = shell / "index.html"
    shutil.copytree(shell, out, dirs_exist_ok=True)
    # What GitHub Pages serves for an address it has no file for. It keeps the
    # address, so the app routes it exactly as the server's fallback would.
    shutil.copyfile(index, out / "404.html")
    html = index.read_text(encoding="utf-8")
    pages = {page: html for page in SHELL_PAGES}
    for benchmark_id, kind in by_kind.items():
        pages[f"benchmark/{benchmark_id}"] = (
            html.replace("</head>", f"  {_NOINDEX_TAG}\n  </head>", 1)
            if kind == "restricted"
            else html
        )
    for page, content in pages.items():
        target = out / f"{page}.html"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")


def _prepare_out_dir(out: Path) -> None:
    if out.exists() and not out.is_dir():
        raise SiteExportError(f"{out} is not a directory.")
    if out.is_dir() and any(out.iterdir()):
        if not (out / SITE_MARKER).is_file():
            raise SiteExportError(
                f"{out} is not empty and was not written by this command, so it "
                "will not be overwritten. Choose another --out."
            )
        shutil.rmtree(out)
    # Claimed first, so that an export cut short does not leave a directory the
    # next one refuses to replace.
    _write_json(out / SITE_MARKER, {"format": SITE_FORMAT, "complete": False})


def export_site(
    out_dir: Path,
    *,
    shell_dir: Optional[Path] = None,
    revision: Optional[str] = None,
    benchmarks: Optional[Sequence[str]] = None,
    exported_at: Optional[datetime] = None,
    jobs: int = 1,
    require_records: bool = False,
) -> SiteExportResult:
    """
    Write the dashboard's data, and optionally its frontend, as static files.

    Reads the data root the dashboard itself would use (``TEXT2SQL_DATA_ROOT``,
    else ``./data``).

    Args:
        out_dir: Where to write. Must be empty, absent, or an earlier export.
        shell_dir: A static frontend build to include, so that ``out_dir`` is a
            complete site. Without it only ``data/`` is written.
        revision: The results snapshot the data came from, shown on every page.
        benchmarks: Benchmark ids to include. Defaults to every registered
            benchmark that has a summary.
        exported_at: Timestamp to record. Defaults to now.
        jobs: How many benchmarks to export at once, each in its own process.
        require_records: Fail when a benchmark has no results, or has only its
            summary and is not restricted to it. For publishing, where a
            partial download must not replace a complete site.

    Returns:
        What was written.

    Raises:
        SiteExportError: Nothing to export, an unknown benchmark, no frontend
            build at ``shell_dir``, an output directory this command did not
            create, or results that ``require_records`` finds missing.
    """
    out = Path(out_dir).expanduser().resolve()
    registered = list(get_benchmarks_info(is_test=False))
    if benchmarks is not None:
        unknown = sorted(set(benchmarks) - set(registered))
        if unknown:
            raise SiteExportError(
                f"Unknown benchmark(s): {', '.join(unknown)}. "
                f"Registered: {', '.join(sorted(registered))}"
            )
        registered = [b for b in registered if b in set(benchmarks)]

    ids = []
    for benchmark_id in registered:
        if not _BENCHMARK_ID.fullmatch(benchmark_id):
            logger.warning("Skipping benchmark with an unusable id: %r", benchmark_id)
        elif not safe_join(
            get_results_dir(), f"{benchmark_id}-predictions_eval_summary.json"
        ).is_file():
            logger.warning("Skipping %s: it has no results", benchmark_id)
        else:
            ids.append(benchmark_id)
    if not ids:
        raise SiteExportError(
            f"No results to export in {get_results_dir()}. Download them with: "
            "text2sql-eval-toolkit results fetch"
        )

    if require_records:
        _check_complete(registered, ids)
    shell = Path(shell_dir).expanduser().resolve() if shell_dir is not None else None
    if shell is not None:
        _check_shell(shell)

    _prepare_out_dir(out)
    if jobs > 1 and len(ids) > 1:
        with ProcessPoolExecutor(max_workers=min(jobs, len(ids))) as pool:
            list(pool.map(_build_index, ids))
            kinds = list(pool.map(_export_benchmark, ids, [out] * len(ids)))
    else:
        for benchmark_id in ids:
            _build_index(benchmark_id)
        kinds = [_export_benchmark(benchmark_id, out) for benchmark_id in ids]
    by_kind = dict(zip(ids, kinds, strict=True))
    # After the indexes, because the record counts come from them.
    items = [
        item
        for item in routers_benchmarks.benchmark_summaries(signed_in=False)
        if item.benchmark_id in by_kind
    ]

    data = out / "data"
    when = (exported_at or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ")
    _write_json(data / "benchmarks.json", {"items": [i.model_dump() for i in items]})
    _write_json(
        data / "deployment.json",
        DeploymentInfo(
            mode="public",
            toolkit_version=__version__,
            data_revision=revision,
            data_provisioned_at=when,
        ),
    )
    _write_json(
        data / "metric-definitions.json",
        routers_execution.evaluation_metric_definitions(),
    )
    _export_judge_configs(out)
    _export_docs(out)
    _copy_logos(items, out)
    if shell is not None:
        _install_shell(shell, out, by_kind)

    _write_json(
        out / SITE_MARKER,
        {
            "format": SITE_FORMAT,
            "toolkit_version": __version__,
            "revision": revision,
            "exported_at": when,
            "benchmarks": by_kind,
        },
    )

    sizes = [p.stat().st_size for p in out.rglob("*") if p.is_file()]
    if sum(sizes) > SIZE_WARNING_BYTES:
        logger.warning(
            "The site is %.0f MB. GitHub Pages refuses one above 1 GB.",
            sum(sizes) / 1e6,
        )
    return SiteExportResult(
        out_dir=out,
        benchmarks=ids,
        restricted=[b for b, kind in by_kind.items() if kind == "restricted"],
        summary_only=[b for b, kind in by_kind.items() if kind == "summary"],
        files=len(sizes),
        total_bytes=sum(sizes),
    )
