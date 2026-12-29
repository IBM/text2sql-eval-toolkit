#
# Copyright IBM Corp. 2025 - 2026
# SPDX-License-Identifier: Apache-2.0
#

"""
Regenerate the golden files that hold the static dashboard to the real API.

    python -m tests.regen_static_golden

The static site answers the API's questions in the browser
(``dashboard/src/lib/staticApi.ts``). Two implementations of one filter drift
unless something compares them, and they are in different languages, so the
comparison goes through files: this writes a small exported site together with
the real API's answer to a list of requests about the same data. The frontend's
tests replay the requests against the exported site, and
``test_static_site_golden.py`` fails when these files are out of date.
"""

from __future__ import annotations

import base64
import json
import os
import shutil
import sys
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, List
from unittest import mock
from urllib.parse import quote, urlencode

GOLDEN_DIR = (
    Path(__file__).resolve().parents[1] / "dashboard" / "src" / "lib" / "__golden__"
)

PIPE_A = "wxai:openai/model-a-greedy-zero-shot-chatapi"
PIPE_B = "wxai:ibm/model-b-agentic-baseline1-3attempts"
PIPE_C = "vllm:model-c-greedy-zero-shot-chatapi"

#: Appears in every field of the restricted benchmark that must not be published.
CANARY = "GATED-CANARY"

EXPORTED_AT = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
REVISION = "v0.0.0-golden"

_PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9"
    "awAAAABJRU5ErkJggg=="
)


def _frame(rows: int, value: Any = 1) -> str:
    return json.dumps(
        {
            "columns": ["n"],
            "index": list(range(rows)),
            "data": [[value] for _ in range(rows)],
        }
    )


def demo_records() -> List[Dict[str, Any]]:
    """Records covering the shapes the API tolerates, not only the usual one."""
    questions = [
        "How many customers are there?",
        "What share is above 50%?",
        "List snake_case columns",
        "Welche Straße ist die längste?",
        "HOW MANY ORDERS?",
        "",
        "Orders per customer",
        "Backslash \\ in a question",
        "Count the orders",
        "Largest result",
    ]
    out: List[Dict[str, Any]] = []
    for i, question in enumerate(questions):
        a: Dict[str, Any] = {
            "predicted_sql": f"SELECT {i}",
            "prompt": f"Schema... question {i}",
            "predicted_df": _frame(1, i),
            "model_name": "wxai:openai/model-a",
            "token_usage": {"prompt_tokens": 10 + i, "completion_tokens": i},
            "inference_time_ms": 100.5 + i,
            "execution_time_ms": 1.25,
            "agent_trace": [{"step": 1, "thought": "x" * 50}],
            "evaluation": {
                "execution_accuracy": i % 2,
                "subset_non_empty_execution_accuracy": int(i % 3 != 0),
                "llm_score": 0.5 if i % 4 == 0 else float(i % 2),
                "llm_explanation": f"because {i}",
                "prompt_tokens": 10 + i,
            },
        }
        b: Dict[str, Any] = {
            "predicted_sql": f"SELECT {i} -- b",
            "predicted_df": _frame(2, None),
            "evaluation": {
                "execution_accuracy": (i // 2) % 2,
                "subset_non_empty_execution_accuracy": bool(i % 2),
            },
        }
        predictions: Dict[str, Any] = {PIPE_A: a, PIPE_B: b}
        if i % 3 == 0:
            # Another key order, and a pipeline only some records have.
            predictions = {PIPE_C: {"evaluation": {"llm_score": 1.0}}, **predictions}
        if i == 4:
            predictions.pop(PIPE_B)
        out.append(
            {
                "id": f"rec-{i:02d}",
                "question": question,
                "db_id": "shop" if i % 2 else None,
                "sql": [f"SELECT {i} -- gold"],
                "gt_df": [_frame(1, i)],
                "meta": {"categories": ["has_join"] if i % 2 else ["simple"]},
                "predictions": predictions,
            }
        )

    # The irregular shapes, one record each.
    out[1]["id"] = "50% of a_b?"
    out[2]["sql"] = "SELECT 2 -- a bare string"
    out[3]["gt_df"] = _frame(3)  # not in a list
    out[4]["gt_df"] = None
    del out[5]["gt_df"]
    out[5]["utterance"] = "Asked as an utterance"
    out[6]["predictions"][PIPE_A]["predicted_df"] = "not json"
    out[6]["predictions"][PIPE_A]["sql_execution_error"] = "no such column: x"
    out[7]["predictions"][PIPE_A] = {"inference_error": "timed out"}
    out[8]["predictions"][PIPE_B]["predicted_df"] = json.loads(_frame(1))  # a dict
    out[9]["gt_df"] = [_frame(205), _frame(1)]
    out[9]["predictions"][PIPE_A]["predicted_df"] = _frame(300)
    out[9]["predictions"][PIPE_A]["logic_df"] = _frame(250)
    return out


def gated_records() -> List[Dict[str, Any]]:
    return [
        {
            "id": f"{CANARY}-id",
            "question": f"{CANARY} question",
            "db_id": f"{CANARY}_db",
            "sql": [f"SELECT '{CANARY}'"],
            "gt_df": [_frame(1, CANARY)],
            "meta": {"categories": [f"{CANARY}-category"]},
            "predictions": {
                PIPE_A: {
                    "predicted_sql": f"SELECT '{CANARY}'",
                    "prompt": CANARY,
                    "predicted_df": _frame(1, CANARY),
                    "evaluation": {"execution_accuracy": 1, "llm_explanation": CANARY},
                }
            },
        }
    ]


def _summary(records: List[Dict[str, Any]]) -> Dict[str, Any]:
    values: Dict[str, Dict[str, List[float]]] = {}
    for record in records:
        for pipeline, prediction in record["predictions"].items():
            for metric, value in (prediction.get("evaluation") or {}).items():
                if isinstance(value, (int, float)):
                    values.setdefault(pipeline, {}).setdefault(metric, []).append(
                        float(value)
                    )
    return {
        pipeline: {
            metric: {"average": sum(v) / len(v), "stddev": 0.0}
            for metric, v in metrics.items()
        }
        for pipeline, metrics in values.items()
    }


def build_fixture(root: Path) -> Path:
    """
    Write a miniature checkout under *root* and return its data root.

    It carries its own ``pyproject.toml`` and notes, because the documents are
    found by walking up from the working directory.
    """
    data = root / "data"
    results = data / "results"
    logos = data / "benchmarks" / "logos"
    notes = root / "docs" / "notes"
    for folder in (results, logos, notes / "assets"):
        folder.mkdir(parents=True)

    (root / "pyproject.toml").write_text('[project]\nname = "text2sql-eval-toolkit"\n')
    (notes / "a-note.md").write_text(
        "# A note\n\nIts first paragraph.\n\n![shot](assets/shot.png)\n\n"
        "[Compare](/compare?benchmark=demo)\n"
    )
    (notes / "README.md").write_text("# Index\n\nNot listed.\n")
    (notes / "assets" / "shot.png").write_bytes(_PNG)
    for name in ("generic.png", "demo.png"):
        (logos / name).write_bytes(_PNG)

    registry: Dict[str, Any] = {}
    for name, records in (
        ("demo", demo_records()),
        ("gated", gated_records()),
        ("summary_only", demo_records()[:3]),
    ):
        stem = results / f"{name}-predictions_eval"
        stem.with_name(stem.name + "_summary.json").write_text(
            json.dumps(_summary(records))
        )
        if name != "summary_only":
            stem.with_name(stem.name + ".json").write_text(
                json.dumps(records, ensure_ascii=False), encoding="utf-8"
            )
        registry[name] = {
            "name": name,
            "description": f"The {name} benchmark.",
            "data": f"benchmarks/{name}.json",
            "schema": f"benchmarks/{name}-schema.json",
            "predictions": f"results/{name}-predictions.json",
            "db_engine": {"db_type": "sqlite", "db_folder": "none"},
        }
    registry["demo"]["logo"] = "demo.png"
    registry["gated"]["requires_sign_in"] = True
    registry["gated"]["num_records"] = 1
    registry["summary_only"]["num_records"] = 3
    # Registered but never evaluated, so it is left out of the site.
    registry["no_results"] = {**registry["demo"], "name": "no_results"}
    (data / "benchmarks.json").write_text(json.dumps(registry))
    (data / "test-benchmarks.json").write_text("{}")
    (data / ".provisioned").write_text(
        f"revision={REVISION}\n"
        f"provisioned_at={EXPORTED_AT.strftime('%Y-%m-%dT%H:%M:%SZ')}\n"
    )
    (root / "judge").mkdir()
    (root / "judge" / "golden_judge.yaml").write_text(
        "model:\n  id: wxai:some/model\nprompt_template: |\n  Judge {question}\n"
    )
    return data


@contextmanager
def fixture_environment(root: Path) -> Iterator[Path]:
    """
    Point the dashboard's code at a fixture under *root*.

    The version, the metric definitions and the packaged judge configs are
    replaced too: they change for reasons that have nothing to do with the
    static site, and none of those should make these files stale.
    """
    from text2sql_eval_toolkit.ui import (
        indexes,
        routers_execution,
        routers_judge,
        routers_judge_configs,
        server,
        site_export,
    )

    data = build_fixture(root)
    definitions = {
        "groups": ["Execution match"],
        "metrics": [
            {
                "group": "Execution match",
                "name": "execution_accuracy",
                "description": "Same result.",
                "value_type": "binary",
            }
        ],
    }
    cwd = Path.cwd()
    environment = {
        "TEXT2SQL_DATA_ROOT": str(data),
        "TEXT2SQL_SIGN_IN_BENCHMARKS": "",
        "GOOGLE_CLIENT_ID": "",
        "GOOGLE_CLIENT_SECRET": "",
    }
    with (
        mock.patch.dict(os.environ, environment),
        mock.patch.object(server, "__version__", "0.0.0"),
        mock.patch.object(site_export, "__version__", "0.0.0"),
        mock.patch.object(
            routers_execution, "get_metric_definitions_payload", lambda: definitions
        ),
        mock.patch.object(routers_judge, "_judge_config_dir", lambda: root / "judge"),
        mock.patch.object(
            routers_judge_configs, "_judge_config_dir", lambda: root / "judge"
        ),
    ):
        indexes.invalidate_index_cache()
        os.chdir(root)
        try:
            yield data
        finally:
            os.chdir(cwd)
            indexes.invalidate_index_cache()


def requests() -> List[str]:
    """Every request the static site has to answer as the API does."""

    def listing(**params: Any) -> str:
        return f"/api/benchmarks/demo/errors?{urlencode(params)}"

    both = {"pipeline": PIPE_A, "pipeline2": PIPE_B, "disagree": "true"}
    out = [
        "/api/me",
        "/api/deployment",
        "/api/benchmarks",
        "/api/evaluation-metric-definitions",
        "/api/llm-judge/configs",
        "/api/llm-judge/configs/golden_judge",
        "/api/llm-judge/configs/missing",
        "/api/docs",
        "/api/docs/a-note",
        "/api/docs/missing",
        # Listing: paging, search, each operator, each filter combination.
        "/api/benchmarks/demo/errors",
        listing(page=2, page_size=4),
        listing(page=99, page_size=4),
        listing(page=0),
        listing(page_size=501),
        listing(q="ORDERS"),
        listing(q="50%"),
        listing(q="_"),
        listing(q="\\"),
        listing(q="STRASSE"),
        listing(q="rec-0"),
        listing(q="nothing matches this"),
        listing(pipeline=PIPE_A),
        listing(value=0),
        listing(pipeline="unknown", value=0),
        listing(pipeline=PIPE_A, metric="unknown", value=0),
        listing(pipeline=PIPE_A, value=1, op="nonsense"),
        listing(pipeline=PIPE_A, value="abc"),
        listing(pipeline=PIPE_C, metric="llm_score", value=1),
        listing(pipeline=PIPE_B, value=1, q="orders"),
        listing(pipeline=PIPE_B, metric="subset_non_empty_execution_accuracy", value=1),
        listing(pipeline=PIPE_A, failed_only="true"),
        listing(failed_only="true"),
        listing(**both),
        listing(**both, metric2="subset_non_empty_execution_accuracy"),
        listing(**both, metric="llm_score", metric2="execution_accuracy", value=1),
        listing(**{**both, "pipeline2": "unknown"}),
        listing(**{**both, "disagree": "false"}),
    ]
    out += [
        listing(pipeline=PIPE_A, metric="llm_score", value=0.5, op=op)
        for op in ("eq", "ne", "lt", "gt", "le", "ge")
    ]
    for benchmark in ("demo", "summary_only", "gated", "nope"):
        base = f"/api/benchmarks/{benchmark}"
        out += [
            f"{base}/summary",
            f"{base}/summary/by-category",
            f"{base}/pipeline-aliases",
        ]
        if benchmark != "demo":
            out += [
                f"{base}/errors",
                f"{base}/errors/rec-00",
                f"{base}/errors/rec-00/detail?{urlencode({'pipeline': PIPE_A})}",
                f"{base}/insights/binary-metric-confusion-by-pipeline?"
                "metric_a=llm_score&metric_b=execution_accuracy",
            ]
    for record in demo_records():
        base = f"/api/benchmarks/demo/errors/{quote(record['id'], safe='')}/detail"
        out += [
            f"{base}?{urlencode({'pipeline': pipeline})}"
            for pipeline in (PIPE_A, PIPE_B, PIPE_C)
        ]
    out += [
        "/api/benchmarks/demo/errors/rec-00",
        "/api/benchmarks/demo/errors/rec-03",
        "/api/benchmarks/demo/errors/rec-04",
        "/api/benchmarks/demo/errors/missing",
        f"/api/benchmarks/demo/errors/missing/detail?{urlencode({'pipeline': PIPE_A})}",
        "/api/benchmarks/demo/errors/rec-00/detail",
    ]
    for a, b in (
        ("llm_score", "execution_accuracy"),
        ("execution_accuracy", "subset_non_empty_execution_accuracy"),
        ("execution_accuracy", "unknown"),
    ):
        out.append(
            "/api/benchmarks/demo/insights/binary-metric-confusion-by-pipeline?"
            + urlencode({"metric_a": a, "metric_b": b})
        )
    for params in (
        {"pipeline_left": PIPE_A, "pipeline_right": PIPE_B},
        {
            "pipeline_left": PIPE_A,
            "pipeline_right": PIPE_C,
            "metric_left": "execution_accuracy",
            "metric_right": "llm_score",
        },
        {"pipeline_left": PIPE_A, "pipeline_right": "unknown"},
        {"pipeline_left": PIPE_A},
    ):
        out.append(
            "/api/benchmarks/demo/insights/cross-pipeline-binary-metric-confusion?"
            + urlencode(params)
        )
    return out


def write_golden(target: Path) -> None:
    """Write ``exported/`` and ``responses.json`` into *target*, which must not exist."""
    from fastapi.testclient import TestClient

    from text2sql_eval_toolkit.ui import runtime, server
    from text2sql_eval_toolkit.ui.capabilities import Tier
    from text2sql_eval_toolkit.ui.site_export import export_site

    target = target.resolve()
    with tempfile.TemporaryDirectory() as tmp:
        with fixture_environment(Path(tmp).resolve()):
            # First, because it builds the indexes a public server refuses to.
            export_site(target / "exported", revision=REVISION, exported_at=EXPORTED_AT)

            before = runtime.get_mode()
            server.set_mode(Tier.PUBLIC)
            try:
                with TestClient(server.app) as client:
                    answers = []
                    for url in requests():
                        server.reset_rate_limits()
                        response = client.get(url)
                        assert response.status_code != 429, url
                        body = response.json()
                        if url == "/api/benchmarks":
                            # The site leaves out what it has nothing to show for.
                            body["items"] = [
                                i
                                for i in body["items"]
                                if i["benchmark_id"] != "no_results"
                            ]
                        if response.status_code != 200:
                            # Only what the frontend acts on. The wording is
                            # partly pydantic's and changes with its version.
                            body = {
                                k: v for k, v in body.items() if k == "sign_in_required"
                            }
                        answers.append(
                            {"url": url, "status": response.status_code, "body": body}
                        )
            finally:
                server.set_mode(before)
                server.reset_rate_limits()
    (target / "responses.json").write_text(
        json.dumps(answers, ensure_ascii=False, indent=1) + "\n", encoding="utf-8"
    )


def main() -> None:
    if GOLDEN_DIR.exists():
        shutil.rmtree(GOLDEN_DIR)
    write_golden(GOLDEN_DIR)
    files = [p for p in GOLDEN_DIR.rglob("*") if p.is_file()]
    print(f"{len(files)} files written to {GOLDEN_DIR}")


if __name__ == "__main__":
    sys.exit(main())
