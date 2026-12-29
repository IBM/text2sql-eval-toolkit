#
# Copyright IBM Corp. 2025 - 2026
# SPDX-License-Identifier: Apache-2.0
#

"""
The static site export: what it publishes, and above all what it does not.

``test_static_site_golden.py`` covers the exported payloads against the API.
"""

import json
import sys
from pathlib import Path
from unittest import mock

import pytest

pytest.importorskip("fastapi")

from tests.regen_static_golden import (  # noqa: E402
    CANARY,
    PIPE_A,
    PIPE_B,
    build_fixture,
    fixture_environment,
)
from text2sql_eval_toolkit import cli  # noqa: E402
from text2sql_eval_toolkit.ui import (  # noqa: E402
    indexes,
    routers_benchmarks,
    site_export,
)
from text2sql_eval_toolkit.ui.models import BenchmarkConfigInput  # noqa: E402
from text2sql_eval_toolkit.ui.site_export import (  # noqa: E402
    SiteExportError,
    export_site,
)


@pytest.fixture
def data_root(tmp_path):
    with fixture_environment(tmp_path / "checkout") as data:
        yield data


@pytest.fixture
def shell(tmp_path):
    build = tmp_path / "dist-static"
    (build / "assets").mkdir(parents=True)
    (build / "index.html").write_text("<html><head></head><body>app</body></html>")
    (build / "assets" / "index-abc.js").write_text("//")
    return build


def _load(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def _files(root: Path) -> list:
    return sorted(str(p.relative_to(root)) for p in root.rglob("*") if p.is_file())


class TestRestrictedBenchmarks:
    def test_nothing_gated_is_anywhere_in_the_output(self, data_root, shell, tmp_path):
        """
        Run where the full gated file is present, as on a developer's machine.

        Everything is searched, names included, rather than the files expected
        to matter: the failure to guard against is a new file nobody thought of.
        """
        results = data_root / "results" / "gated-predictions_eval.json"
        assert CANARY in results.read_text(), "the fixture must hold gated content"

        out = tmp_path / "site"
        result = export_site(out, shell_dir=shell)

        assert result.restricted == ["gated"]
        assert _files(out / "data" / "benchmarks" / "gated") == [
            "aliases.json",
            "summary.json",
        ]
        for path in out.rglob("*"):
            assert CANARY not in path.name
            if path.is_file():
                assert CANARY.encode() not in path.read_bytes(), path

    def test_the_environment_can_restrict_one_too(
        self, data_root, tmp_path, monkeypatch
    ):
        monkeypatch.setenv("TEXT2SQL_SIGN_IN_BENCHMARKS", "demo")
        out = tmp_path / "site"
        assert export_site(out).restricted == ["demo", "gated"]
        assert _files(out / "data" / "benchmarks" / "demo") == [
            "aliases.json",
            "summary.json",
        ]

    def test_its_page_asks_not_to_be_indexed(self, data_root, shell, tmp_path):
        out = tmp_path / "site"
        export_site(out, shell_dir=shell)
        assert "noindex" in (out / "benchmark" / "gated.html").read_text()
        assert "noindex" not in (out / "benchmark" / "demo.html").read_text()

    def test_its_record_count_comes_from_the_registry(self, data_root):
        (data_root / "results" / "gated-predictions_eval.json").unlink()
        items = routers_benchmarks.benchmark_summaries(signed_in=False)
        gated = next(i for i in items if i.benchmark_id == "gated")
        assert (gated.num_records, gated.details_locked) == (1, True)

    def test_editing_a_benchmark_keeps_its_declared_count(self, data_root):
        routers_benchmarks.update_benchmark(
            "gated",
            BenchmarkConfigInput(
                name="gated",
                description="Edited.",
                data="benchmarks/gated.json",
                schema="benchmarks/gated-schema.json",
                predictions="results/gated-predictions.json",
                db_engine={"db_type": "sqlite", "db_folder": "none"},
            ),
        )
        entry = _load(data_root / "benchmarks.json")["gated"]
        assert (entry["num_records"], entry["requires_sign_in"]) == (1, True)


class TestRecords:
    def test_large_results_are_cut_and_say_so(self, data_root, tmp_path):
        out = tmp_path / "site"
        export_site(out)
        published = _load(out / "data" / "benchmarks" / "demo" / "records" / "9.json")
        record, frames = published["record"], published["frames"]

        def rows(frame):
            return len(json.loads(frame)["data"])

        assert [rows(f) for f in record["gt_df"]] == [200, 1]
        assert frames["gt"] == [[205, True], [1, False]]
        prediction = record["predictions"][PIPE_A]
        assert (rows(prediction["predicted_df"]), rows(prediction["logic_df"])) == (
            200,
            200,
        )
        assert frames["predictions"][PIPE_A] == [300, True]
        assert frames["predictions"][PIPE_B] == [2, False]

    def test_agent_traces_are_left_out_and_nothing_else_is(self, data_root, tmp_path):
        out = tmp_path / "site"
        export_site(out)
        original = _load(data_root / "results" / "demo-predictions_eval.json")[1]
        published = _load(out / "data" / "benchmarks" / "demo" / "records" / "1.json")
        del original["predictions"][PIPE_A]["agent_trace"]
        assert published["record"] == original

    def test_values_json_cannot_hold_become_null(self, data_root, tmp_path):
        """Python writes a bare NaN; a browser then rejects the whole file."""
        path = data_root / "results" / "demo-predictions_eval.json"
        records = _load(path)
        records[0]["predictions"][PIPE_A]["inference_time_ms"] = float("nan")
        path.write_text(json.dumps(records))

        out = tmp_path / "site"
        export_site(out)

        def refuse(token):
            raise AssertionError(f"{token} is not JSON")

        for file in (out / "data").rglob("*.json"):
            json.loads(file.read_text(encoding="utf-8"), parse_constant=refuse)

    def test_exporting_in_parallel_gives_the_same_files(self, tmp_path, monkeypatch):
        # Not `fixture_environment`: its patches do not reach another process.
        monkeypatch.setenv(
            "TEXT2SQL_DATA_ROOT", str(build_fixture(tmp_path / "checkout"))
        )
        indexes.invalidate_index_cache()
        try:
            for jobs, name in ((1, "one"), (4, "four")):
                export_site(tmp_path / name, jobs=jobs)
        finally:
            indexes.invalidate_index_cache()
        one, four = (tmp_path / n / "data" / "benchmarks" for n in ("one", "four"))
        assert _files(one) == _files(four)
        for name in _files(one):
            assert (one / name).read_bytes() == (four / name).read_bytes(), name


class TestOutput:
    def test_the_shell_answers_deep_links(self, data_root, shell, tmp_path):
        out = tmp_path / "site"
        export_site(out, shell_dir=shell)
        app = (out / "index.html").read_text()
        for page in ("404.html", "errors.html", "docs.html", "benchmark/demo.html"):
            assert (out / page).read_text() == app
        assert (out / "assets" / "index-abc.js").is_file()

    def test_a_missing_frontend_build_is_explained(self, data_root, tmp_path):
        """And costs nothing: the export already there is still there."""
        out = tmp_path / "site"
        export_site(out)
        before = _files(out)
        with pytest.raises(SiteExportError, match="npm run build:static"):
            export_site(out, shell_dir=tmp_path / "nothing")
        assert _files(out) == before

    def test_an_export_cut_short_can_be_run_again(self, data_root, tmp_path):
        out = tmp_path / "site"
        with mock.patch.object(site_export, "_export_docs", side_effect=OSError):
            with pytest.raises(OSError):
                export_site(out)
        export_site(out)
        assert _load(out / "data" / "site.json")["benchmarks"]["demo"] == "full"

    def test_an_earlier_export_is_replaced(self, data_root, tmp_path):
        out = tmp_path / "site"
        export_site(out)
        stale = out / "data" / "benchmarks" / "removed" / "summary.json"
        stale.parent.mkdir()
        stale.write_text("{}")
        export_site(out)
        assert not stale.exists()

    def test_a_directory_with_other_contents_is_left_alone(self, data_root, tmp_path):
        out = tmp_path / "precious"
        out.mkdir()
        (out / "thesis.txt").write_text("years of work")
        with pytest.raises(SiteExportError, match="not written by this command"):
            export_site(out)
        assert _files(out) == ["thesis.txt"]

    def test_only_the_benchmarks_asked_for(self, data_root, tmp_path):
        out = tmp_path / "site"
        assert export_site(out, benchmarks=["demo"]).benchmarks == ["demo"]
        listed = _load(out / "data" / "benchmarks.json")["items"]
        assert [i["benchmark_id"] for i in listed] == ["demo"]

    def test_an_unknown_benchmark_is_an_error(self, data_root, tmp_path):
        with pytest.raises(SiteExportError, match="Unknown benchmark.*nope"):
            export_site(tmp_path / "site", benchmarks=["demo", "nope"])

    def test_nothing_to_export_is_an_error(self, data_root, tmp_path):
        with pytest.raises(SiteExportError, match="results fetch"):
            export_site(tmp_path / "site", benchmarks=["no_results"])
        assert not (tmp_path / "site").exists()


class TestRequireRecords:
    """
    What stops a partial download from replacing a complete site.

    The repository holds every benchmark's summary, so without this an export
    of a failed download looks like a success with fewer records in it.
    """

    @pytest.mark.parametrize("benchmark", ["summary_only", "no_results"])
    def test_a_benchmark_without_its_records_stops_the_export(
        self, data_root, tmp_path, benchmark
    ):
        out = tmp_path / "site"
        with pytest.raises(SiteExportError, match=f"Incomplete.*{benchmark}"):
            export_site(out, benchmarks=["demo", benchmark], require_records=True)
        assert not out.exists()

    def test_a_restricted_benchmark_needs_only_its_summary(self, data_root, tmp_path):
        (data_root / "results" / "gated-predictions_eval.json").unlink()
        result = export_site(
            tmp_path / "site", benchmarks=["demo", "gated"], require_records=True
        )
        assert result.benchmarks == ["demo", "gated"]

    def test_the_command_passes_it_on(self, data_root, tmp_path, capsys):
        argv = ["site", "export", "--out", str(tmp_path / "site"), "--require-records"]
        with pytest.raises(SystemExit) as done:
            cli.main(argv)
        assert done.value.code == 1
        assert "Incomplete results" in capsys.readouterr().err

    def test_the_workflow_uses_it(self):
        workflow = Path(__file__).parents[1] / ".github" / "workflows" / "pages.yml"
        assert "--require-records" in workflow.read_text()


class TestCommand:
    def _run(self, *args) -> int:
        argv = ["text2sql-eval-toolkit", "site", "export", *map(str, args)]
        with mock.patch.object(sys, "argv", argv), pytest.raises(SystemExit) as done:
            cli.main()
        return done.value.code

    def test_writes_the_site_and_reports_what_is_in_it(
        self, data_root, shell, tmp_path, capsys
    ):
        out = tmp_path / "site"
        code = self._run(
            *("--out", out, "--shell", shell, "--revision", "v9"),
            *("--data-root", data_root, "--jobs", 1),
        )
        assert code == 0
        printed = capsys.readouterr().out
        assert "overall scores only" in printed
        assert str(out) in printed
        assert _load(out / "data" / "deployment.json")["data_revision"] == "v9"

    def test_a_failure_is_a_message_and_not_a_traceback(
        self, data_root, tmp_path, capsys
    ):
        code = self._run("--out", tmp_path / "site", "--benchmarks", "nope")
        assert code == 1
        assert "Unknown benchmark" in capsys.readouterr().err
