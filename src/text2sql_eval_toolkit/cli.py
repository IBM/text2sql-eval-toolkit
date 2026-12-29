#
# Copyright IBM Corp. 2025 - 2026
# SPDX-License-Identifier: Apache-2.0
#
"""
Command-line interface for the text2sql-eval-toolkit.

Entry point: ``text2sql-eval-toolkit`` (wired in pyproject.toml).

Subcommands
-----------
results fetch   Download pre-computed results from the Hugging Face Hub.
results list    Print the available results manifest as a table.
results clear   Remove previously downloaded results.
index build     Build the query index used by the dashboard.
index status    Show whether each benchmark's index is current.
site export     Write the dashboard as static files, to host without a server.
"""

import argparse
import sys
from pathlib import Path
from typing import List, Optional

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _normalise_list(values: Optional[List[str]]) -> Optional[List[str]]:
    """
    Accept both ``--flag a,b`` (comma-separated) and ``--flag a --flag b``
    (repeated) forms and return a flat list, or ``None`` if the input is empty.
    """
    if not values:
        return None
    out: List[str] = []
    for v in values:
        out.extend(x.strip() for x in v.split(",") if x.strip())
    return out or None


# ---------------------------------------------------------------------------
# Sub-command handlers
# ---------------------------------------------------------------------------


def _cmd_fetch(args: argparse.Namespace) -> int:
    from text2sql_eval_toolkit.results import fetch_results

    benchmarks = _normalise_list(args.benchmarks)
    pipelines = _normalise_list(args.pipelines)
    models = _normalise_list(args.models)
    data_root = Path(args.data_root) if args.data_root else None
    revision: Optional[str] = args.revision or None

    try:
        results_dir = fetch_results(
            benchmarks=benchmarks,
            pipelines=pipelines,
            models=models,
            revision=revision,
            data_root=data_root,
            force=args.force,
            show_progress=True,
        )
        print(f"Results fetched to: {results_dir}")
        return 0
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


def _cmd_list(args: argparse.Namespace) -> int:
    from text2sql_eval_toolkit.results import list_available_results

    revision: Optional[str] = getattr(args, "revision", None) or None

    try:
        manifest = list_available_results(revision=revision)
    except Exception as exc:
        print(f"Error fetching manifest: {exc}", file=sys.stderr)
        return 1

    generated_at = manifest.get("generated_at", "N/A")
    compat = manifest.get("toolkit_version_compat", "N/A")
    total_gb = manifest.get("total_size_bytes", 0) / 1e9

    print(f"Generated:  {generated_at}")
    print(f"Compat:     {compat}")
    print(f"Total size: {total_gb:.2f} GB")
    print()

    benchmarks = manifest.get("benchmarks", {})

    # A manifest generated before the flat-layout fix lists the results/
    # sub-directories (bak, logs, charts) as if they were benchmarks. Presenting
    # those as available data is worse than saying nothing, so call it out.
    stale_markers = {"bak", "logs", "charts"}
    looks_stale = bool(benchmarks) and set(benchmarks).issubset(stale_markers)
    if looks_stale:
        print(
            "WARNING: this manifest lists no benchmarks -- only the results/ "
            "sub-directories below. It predates the manifest-generation fix and "
            "needs regenerating with scripts/curation/upload_results_to_hub.py.",
            file=sys.stderr,
        )
        print(
            "         Downloads still work: `results fetch` ignores the manifest "
            "when no filters are given, and falls back to direct paths when they "
            "are.",
            file=sys.stderr,
        )
        print(file=sys.stderr)

    col_b, col_p, col_m = 30, 20, 60
    header = f"{'Benchmark':<{col_b}}" f"{'Pipeline':<{col_p}}" f"{'Models':<{col_m}}"
    print(header)
    print("-" * (col_b + col_p + col_m))
    for b_name, b_info in benchmarks.items():
        for p_name, p_info in b_info.get("pipelines", {}).items():
            models_str = ", ".join(p_info.get("models", []))
            # Wrap long model lists for readability.
            if len(models_str) > col_m:
                models_str = models_str[: col_m - 3] + "..."
            print(f"{b_name:<{col_b}}{p_name:<{col_p}}{models_str:<{col_m}}")
    return 0


def _cmd_clear(args: argparse.Namespace) -> int:
    from text2sql_eval_toolkit.results import clear_cache

    data_root = Path(args.data_root) if args.data_root else None
    confirm = not args.yes

    try:
        clear_cache(data_root=data_root, confirm=confirm)
        return 0
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


def _results_dir(args: argparse.Namespace) -> Path:
    import os

    if getattr(args, "data_root", None):
        root = Path(args.data_root)
    else:
        env = os.getenv("TEXT2SQL_DATA_ROOT")
        root = Path(env) if env else Path.cwd() / "data"
    return root.expanduser().resolve() / "results"


def _cmd_index_build(args: argparse.Namespace) -> int:
    from text2sql_eval_toolkit.indexing import build_all

    results_dir = _results_dir(args)
    if not results_dir.is_dir():
        print(f"Error: results directory not found: {results_dir}", file=sys.stderr)
        print(
            "Download results first with: text2sql-eval-toolkit results fetch",
            file=sys.stderr,
        )
        return 1

    benchmarks = _normalise_list(args.benchmarks)
    try:
        built = build_all(results_dir, benchmarks=benchmarks, force=args.force)
    except Exception as exc:
        print(f"Error building index: {exc}", file=sys.stderr)
        return 1

    if not built:
        print(f"No evaluation artifacts found in {results_dir}")
        return 1
    for benchmark_id, path in sorted(built.items()):
        size = path.stat().st_size / 1e6
        print(f"{benchmark_id:35} {size:8.1f} MB  {path}")
    return 0


def _cmd_index_status(args: argparse.Namespace) -> int:
    from text2sql_eval_toolkit.indexing import index_path_for, is_stale

    results_dir = _results_dir(args)
    if not results_dir.is_dir():
        print(f"Error: results directory not found: {results_dir}", file=sys.stderr)
        return 1

    artifacts = sorted(results_dir.glob("*-predictions_eval.json"))
    if not artifacts:
        print(f"No evaluation artifacts found in {results_dir}")
        return 1

    stale_count = 0
    print(f"{'Benchmark':35}{'Index':12}{'Size':>10}")
    print("-" * 57)
    for artifact in artifacts:
        benchmark_id = artifact.name[: -len("-predictions_eval.json")]
        path = index_path_for(artifact)
        if is_stale(artifact, path):
            stale_count += 1
            state, size = "stale", "-"
        else:
            state = "current"
            size = f"{path.stat().st_size / 1e6:.1f} MB"
        print(f"{benchmark_id:35}{state:12}{size:>10}")
    if stale_count:
        print(
            f"\n{stale_count} index(es) need building: "
            "text2sql-eval-toolkit index build"
        )
    return 0


def _cmd_site_export(args: argparse.Namespace) -> int:
    import os

    if args.data_root:
        # The dashboard's own code resolves the data root, and from here.
        os.environ["TEXT2SQL_DATA_ROOT"] = str(
            Path(args.data_root).expanduser().resolve()
        )
    try:
        from text2sql_eval_toolkit.ui.site_export import SiteExportError, export_site
    except ImportError as exc:
        print(
            f"Error: the site export needs the dashboard extra ({exc}). Install it "
            'with: pip install "text2sql-eval-toolkit[dashboard]"',
            file=sys.stderr,
        )
        return 1

    try:
        result = export_site(
            Path(args.out),
            shell_dir=Path(args.shell) if args.shell else None,
            revision=args.revision,
            benchmarks=_normalise_list(args.benchmarks),
            jobs=args.jobs or os.cpu_count() or 1,
            require_records=args.require_records,
        )
    except SiteExportError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    for benchmark_id in result.benchmarks:
        note = ""
        if benchmark_id in result.restricted:
            note = "overall scores only (requires sign-in)"
        elif benchmark_id in result.summary_only:
            note = "summary only (no per-record results found)"
        print(f"{benchmark_id:35}{note}".rstrip())
    print(
        f"\n{result.files} files, {result.total_bytes / 1e6:.1f} MB, "
        f"written to {result.out_dir}"
    )
    return 0


# ---------------------------------------------------------------------------
# Argument parser
# ---------------------------------------------------------------------------


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="text2sql-eval-toolkit",
        description="Text2SQL Evaluation Toolkit CLI",
    )
    sub = parser.add_subparsers(dest="command", metavar="COMMAND")

    # ── results ──────────────────────────────────────────────────────────────
    results_parser = sub.add_parser(
        "results",
        help="Manage pre-computed evaluation results.",
    )
    results_sub = results_parser.add_subparsers(
        dest="results_command", metavar="ACTION"
    )

    # results fetch
    fetch_p = results_sub.add_parser(
        "fetch",
        help="Download results from the Hugging Face Hub.",
    )
    fetch_p.add_argument(
        "--benchmarks",
        action="append",
        default=[],
        metavar="BENCHMARK",
        help=(
            "Benchmark(s) to fetch.  Accepts repeated flags "
            "(--benchmarks a --benchmarks b) or comma-separated values "
            "(--benchmarks a,b).  Omit to fetch all."
        ),
    )
    fetch_p.add_argument(
        "--pipelines",
        action="append",
        default=[],
        metavar="PIPELINE",
        help="Pipeline(s) to fetch (repeated or comma-separated).",
    )
    fetch_p.add_argument(
        "--models",
        action="append",
        default=[],
        metavar="MODEL",
        help="Model(s) to fetch (repeated or comma-separated).",
    )
    fetch_p.add_argument(
        "--revision",
        default=None,
        metavar="REVISION",
        help=(
            "HF repo revision / git tag to download from "
            "(default: tag matching the installed toolkit version)."
        ),
    )
    fetch_p.add_argument(
        "--data-root",
        default=None,
        metavar="PATH",
        help=("Root data directory.  " "Falls back to $TEXT2SQL_DATA_ROOT or ./data."),
    )
    fetch_p.add_argument(
        "--force",
        action="store_true",
        help="Force re-download even if files are already present.",
    )

    # results list
    list_p = results_sub.add_parser(
        "list",
        help="List available results from the Hub manifest.",
    )
    list_p.add_argument(
        "--revision",
        default=None,
        metavar="REVISION",
        help="HF repo revision / tag (default: installed toolkit version tag).",
    )
    list_p.add_argument("--data-root", default=None, metavar="PATH")

    # results clear
    clear_p = results_sub.add_parser(
        "clear",
        help="Remove downloaded results from the local data root.",
    )
    clear_p.add_argument(
        "--yes",
        action="store_true",
        help="Skip confirmation prompt.",
    )
    clear_p.add_argument("--data-root", default=None, metavar="PATH")

    # ── index ────────────────────────────────────────────────────────────────
    index_parser = sub.add_parser(
        "index",
        help="Build and inspect the dashboard's query index.",
    )
    index_sub = index_parser.add_subparsers(dest="index_command", metavar="ACTION")

    build_p = index_sub.add_parser(
        "build",
        help="Build the query index for downloaded evaluation results.",
    )
    build_p.add_argument(
        "--benchmarks",
        action="append",
        default=[],
        metavar="BENCHMARK",
        help="Benchmark(s) to index (repeated or comma-separated). Omit for all.",
    )
    build_p.add_argument(
        "--force",
        action="store_true",
        help="Rebuild even when the existing index is current.",
    )
    build_p.add_argument("--data-root", default=None, metavar="PATH")

    status_p = index_sub.add_parser(
        "status",
        help="Report whether each benchmark's index is current.",
    )
    status_p.add_argument("--data-root", default=None, metavar="PATH")

    # ── site ─────────────────────────────────────────────────────────────────
    site_parser = sub.add_parser(
        "site",
        help="Publish the dashboard as a static site.",
    )
    site_sub = site_parser.add_subparsers(dest="site_command", metavar="ACTION")

    export_p = site_sub.add_parser(
        "export",
        help="Write the dashboard's data, and optionally its UI, as static files.",
    )
    export_p.add_argument(
        "--out",
        default="_site",
        metavar="PATH",
        help="Output directory (default: _site). An earlier export is replaced.",
    )
    export_p.add_argument(
        "--shell",
        default=None,
        metavar="PATH",
        help=(
            "A static frontend build to include (dashboard/dist-static, from "
            "`npm run build:static`). Omit to write the data alone."
        ),
    )
    export_p.add_argument(
        "--revision",
        default=None,
        metavar="REVISION",
        help="Results snapshot the data came from, shown on every page.",
    )
    export_p.add_argument(
        "--benchmarks",
        action="append",
        default=[],
        metavar="BENCHMARK",
        help="Benchmark(s) to include (repeated or comma-separated). Omit for all.",
    )
    export_p.add_argument(
        "--jobs",
        type=int,
        default=None,
        metavar="N",
        help="Benchmarks to export at once (default: one per CPU).",
    )
    export_p.add_argument(
        "--require-records",
        action="store_true",
        help=(
            "Fail if any benchmark's results are missing or incomplete, instead "
            "of exporting what is there. Use it when publishing."
        ),
    )
    export_p.add_argument("--data-root", default=None, metavar="PATH")

    return parser


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main(argv: Optional[List[str]] = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "index":
        if args.index_command == "build":
            sys.exit(_cmd_index_build(args))
        elif args.index_command == "status":
            sys.exit(_cmd_index_status(args))
        else:
            parser.parse_args(["index", "--help"])
            sys.exit(1)

    if args.command == "site":
        if args.site_command == "export":
            sys.exit(_cmd_site_export(args))
        parser.parse_args(["site", "--help"])
        sys.exit(1)

    if args.command == "results":
        if args.results_command == "fetch":
            sys.exit(_cmd_fetch(args))
        elif args.results_command == "list":
            sys.exit(_cmd_list(args))
        elif args.results_command == "clear":
            sys.exit(_cmd_clear(args))
        else:
            parser.parse_args(["results", "--help"])
            sys.exit(1)
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
