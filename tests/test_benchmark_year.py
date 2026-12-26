import csv
import json
import sqlite3
import subprocess
import sys
from calendar import monthrange
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock

import duckdb
import pytest

from aeroflow.gold import dedup, lineage, prepare, query, session
from aeroflow.infrastructure.locking import LockBusy, file_lock
from aeroflow.infrastructure.observability import listen
from aeroflow.pipeline import run_pipeline_many
from aeroflow.validation.profile import FLIGHT_COLUMNS
from scripts import benchmark_candidate as candidate
from scripts import benchmark_parallel_silver as parallel
from scripts import benchmark_query_options as options
from scripts import benchmark_silver_scale as scale
from scripts import benchmark_silver_year as integrated
from scripts.benchmark_year import STEM, benchmark, inputs_for_year
from scripts.compare_gold_years import compare, read
from scripts.compare_silver_years import compare_years, verify_layers


def make_year(directory: Path, *, omit_leap_day: bool = False) -> None:
    (directory / "airport-lookup").write_text(
        "Code,Description\n10,AAA\n20,BBB\n", encoding="utf-8"
    )
    for month in range(1, 13):
        path = directory / f"{STEM}(1987_present)_2024_{month}.csv"
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=FLIGHT_COLUMNS)
            writer.writeheader()
            for day in range(1, monthrange(2024, month)[1] + 1):
                if omit_leap_day and (month, day) == (2, 29):
                    continue
                writer.writerow(
                    {
                        "FlightDate": f"2024-{month:02d}-{day:02d}",
                        "Reporting_Airline": "AA",
                        "Flight_Number_Reporting_Airline": "101",
                        "Origin": "AAA",
                        "OriginAirportID": "10",
                        "Dest": "BBB",
                        "DestAirportID": "20",
                        "CRSDepTime": "0800",
                        "CRSArrTime": "0900",
                        "Cancelled": "0",
                        "Diverted": "0",
                        "DepDelay": "15",
                        "ArrDelay": "14",
                    }
                )


def test_sequential_candidate_matches_original_on_all_interfaces(tmp_path):
    make_year(tmp_path)
    reference = tmp_path / "reference"
    root = tmp_path / "candidate"
    benchmark(tmp_path, reference, 2024, 1)
    candidate.run(tmp_path, root, 2024, 1)
    candidate.verify(reference, root)
    report = read(root, "comparison")
    assert report["interfaces"] == {"python": True, "api": True, "cli": True}
    assert report["silver"]["matching_parquets"] == 24
    assert report["counts"]["retained"] == 366
    assert read(root, "query-memory")["peak_bytes"] > 0
    assert session.connect_lineage is lineage.connect_lineage


def test_candidate_keeps_repeated_keys_and_limits_scope_to_its_batch(tmp_path):
    make_year(tmp_path)
    inputs = inputs_for_year(tmp_path, 2024)
    first = inputs[0].source
    with first.open(encoding="utf8", newline="") as stream:
        original = next(csv.DictReader(stream))
    with first.open("a", encoding="utf8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=FLIGHT_COLUMNS)
        writer.writerow(original)
        writer.writerow(dict(original, Tail_Number="OTHER"))
    root = tmp_path / "trial"
    batch = run_pipeline_many(inputs[:1], root).gold
    outside = run_pipeline_many(inputs[1:2], tmp_path / "outside").gold
    expected = query.summarize(batch, (), filters={"airline": "AA"})
    assert expected[0]["candidate_repeated_in_selection"] == 1
    assert expected[0]["exact_duplicates_excluded"] == 1
    with candidate.analytical_candidate(root) as decisions:
        query.summarize(outside, ())
        assert not decisions
        assert query.summarize(batch, (), filters={"airline": "AA"}) == expected
        assert decisions == [False]
    assert query.connect_lineage is lineage.connect_lineage


def test_query_profile_matches_reference_and_cleans_up(tmp_path):
    make_year(tmp_path)
    batch = run_pipeline_many(
        inputs_for_year(tmp_path, 2024)[:1], tmp_path / "trial"
    ).gold
    with lineage.connect_lineage(batch) as db:
        plan = db.execute(
            "EXPLAIN SELECT candidate_position FROM numbered_lineage"
        ).fetchone()[1]
        assert "WINDOW" not in plan
    original = options.trial(batch, ("month",), "reference")
    alternative = options.trial(batch, ("month",), "unique")
    assert original["sha256"] == alternative["sha256"]
    assert alternative["shortcut"]
    assert alternative["session"]["peak_bytes"] > 0
    assert "WINDOW" in original["operator_microseconds"]
    assert "WINDOW" not in alternative["operator_microseconds"]
    with pytest.raises(ValueError, match="Unknown query option"):
        options.trial(batch, (), "unsupported")


@pytest.mark.parametrize(
    ("keys", "unique"),
    [
        ([], True),
        (["a", None, "b"], True),
        (["a", "b", "a"], False),
        ([None, None], False),
    ],
)
def test_query_shortcut_requires_unique_partitions_including_null(keys, unique):
    with duckdb.connect() as db:
        db.execute("CREATE TABLE lineage (i INTEGER, candidate_flight_key VARCHAR)")
        if keys:
            db.executemany("INSERT INTO lineage VALUES (?, ?)", list(enumerate(keys)))
        db.execute("""CREATE VIEW numbered_lineage AS SELECT *,
            row_number() OVER (PARTITION BY candidate_flight_key ORDER BY i)
            AS candidate_position FROM lineage""")
        sql = "SELECT * FROM numbered_lineage ORDER BY i"
        expected = db.execute(sql).fetchall()
        assert options.configure(db, "unique") is unique
        assert db.execute(sql).fetchall() == expected


def test_parallel_selection_respects_measured_peak_reservation_and_tolerance():
    timings = {1: 20.0, 2: 10.5, 3: 10.0, 4: 7.0}
    peaks = {n: n * 250.0 * 2**20 for n in timings}
    assert parallel.select_workers(timings, peaks) == ([1, 2, 3], 2)
    peaks[2] = (parallel.BUDGET_MIB + 1.0) * 2**20
    assert parallel.select_workers(timings, peaks) == ([1, 3], 3)
    with pytest.raises(ValueError, match="planning budget"):
        parallel.select_workers({4: 5.0}, peaks)


def test_parallel_year_and_scale_preserve_reference(tmp_path, monkeypatch):
    make_year(tmp_path)
    reference, candidate = tmp_path / "reference", tmp_path / "candidate"
    benchmark(tmp_path, reference, 2024, 1)
    # On POSIX, multiprocessing's resource tracker can outlive the first pool.
    pool = Mock(wraps=parallel.ProcessPoolExecutor)
    monkeypatch.setattr(parallel, "ProcessPoolExecutor", pool)
    parallel.annual(tmp_path, candidate, 2024, 1, 1, integrated.Limits())
    pool.assert_called_once()
    report = compare_years(reference, candidate)
    assert report["silver"]["matching_parquets"] == 24
    assert report["counts"]["retained"] == 366
    assert len(report["parallel"]["worker_seconds"]) == 12
    for run in ("fresh", "replay"):
        metrics = report["parallel"][run]
        assert set(metrics) == {"bronze", "silver", "gold"}
        for stage in metrics.values():
            assert stage["samples"] >= 2
            assert stage["peak_bytes"] >= stage["peak_parent_bytes"] > 0
    result = scale.run_one(reference, tmp_path, 36, integrated.Limits(rows=25))
    assert result["build"]["spill_reason"] == "rows"
    assert result["build"]["spill_bytes"] > 0
    assert result["build"]["counts"]["candidate_key_repeated_rows"] == 2
    with pytest.raises(ValueError, match="Insufficient"):
        scale.fixture(reference, tmp_path / "too-large.csv", 370)
    with closing(sqlite3.connect(candidate / "catalog.sqlite3")) as db:
        db.execute("UPDATE executions SET status='failed'")
        db.commit()
    with pytest.raises(ValueError, match="Annual execution"):
        verify_layers(candidate, grouped=True)


def test_parallel_partial_publication_resumes_and_excludes_other_coordinators(
    tmp_path, monkeypatch
):
    make_year(tmp_path)
    root = tmp_path / "trial"
    sources = inputs_for_year(tmp_path, 2024)[:2]
    builds = []

    def run():
        return parallel.run_pipeline(sources, root, 2, integrated.Limits(), builds, {})

    def fail_second(source, destination):
        if builds:
            raise OSError("publication interrupted")
        parallel_publish(source, destination)

    parallel_publish = parallel.publish_directory
    with monkeypatch.context() as patch:
        patch.setattr(parallel, "publish_directory", fail_second)
        with pytest.raises(OSError, match="publication interrupted"):
            run()
    assert len(builds) == 1
    with closing(sqlite3.connect(root / "catalog.sqlite3")) as db:
        assert db.execute("SELECT count(*) FROM batches").fetchone() == (0,)
    with file_lock(root / ".parallel-coordinator.lock"), pytest.raises(LockBusy):
        run()
    builds.clear()
    batch = run()
    assert [b["worker_reused"] for b in builds] == [True]
    builds.clear()
    assert run() == batch
    assert not builds
    with closing(sqlite3.connect(root / "catalog.sqlite3")) as db:
        assert db.execute("SELECT count(*) FROM files").fetchone() == (2,)
        assert db.execute("SELECT count(*) FROM batches").fetchone() == (1,)
        assert db.execute(
            "SELECT status FROM executions ORDER BY rowid"
        ).fetchall() == [("failed",), ("succeeded",), ("succeeded",)]


def test_parallel_crash_before_catalog_commit_recovers_published_batch(tmp_path):
    make_year(tmp_path)
    root = tmp_path / "crash"
    crash = """
import os, sys
from pathlib import Path
from scripts import benchmark_parallel_silver as p

sources = p.benchmark_year.inputs_for_year(Path(sys.argv[1]), 2024)[:2]
p.Catalog.register_batch = lambda *args, **kwargs: os._exit(9)
p.run_pipeline(sources, Path(sys.argv[2]), 2, p.Limits(), [], {})
"""
    child = subprocess.run(
        [sys.executable, "-c", crash, tmp_path, root], check=False, timeout=90
    )
    assert child.returncode == 9
    builds = []
    parallel.run_pipeline(
        inputs_for_year(tmp_path, 2024)[:2], root, 2, integrated.Limits(), builds, {}
    )
    assert not builds
    with closing(sqlite3.connect(root / "catalog.sqlite3")) as db:
        assert db.execute(
            "SELECT status FROM executions ORDER BY rowid"
        ).fetchall() == [("interrupted",), ("succeeded",)]
        assert db.execute("SELECT count(*) FROM batches").fetchone() == (1,)
        assert db.execute("SELECT sum(reused) FROM execution_stages").fetchone() == (5,)


def test_annual_run_and_replay_preserve_batch(tmp_path):
    make_year(tmp_path)
    output = tmp_path / "results"
    benchmark(tmp_path, output, 2024, 2)

    def read(name):
        return json.loads((output / f"{name}.json").read_text(encoding="utf-8"))

    fresh, replay, audit = read("fresh"), read("replay"), read("audit")
    assert (
        fresh["execution"]["batch_id"]
        == replay["execution"]["batch_id"]
        == audit["batch_id"]
    )
    assert fresh["execution"]["summary"]["reused_stages"] == 0
    assert replay["execution"]["summary"]["reused_stages"] == 25
    assert fresh["samples"] > 0 and fresh["peak_rss_bytes"] > 0
    assert audit["overall"]["records"] == 366
    assert audit["overall"]["departure_delay_rate"] == 1
    assert audit["overall"]["arrival_delay_rate"] == 0
    assert read("queries")["month"]["groups"] == 12
    assert len(read("queries")["overall"]["seconds"]) == 2
    with pytest.raises(FileExistsError):
        benchmark(tmp_path, output, 2024, 2)
    assert read("fresh") == fresh


def test_annual_benchmark_requires_all_files_before_writing(tmp_path):
    output = tmp_path / "results"
    with pytest.raises(FileNotFoundError, match="2024_1.csv"):
        benchmark(tmp_path, output, 2024, 1)
    assert not output.exists()


def test_integrated_year_verifies_silver_journals_artifacts_and_catalog(tmp_path):
    make_year(tmp_path)
    reference, candidate = tmp_path / "reference", tmp_path / "candidate"
    benchmark(tmp_path, reference, 2024, 1)
    integrated.run(tmp_path, candidate, 2024, 1, integrated.Limits(rows=30))
    report = compare_years(reference, candidate)
    assert report["silver"]["matching_manifests"] == 12
    assert report["silver"]["matching_parquets"] == 24
    assert report["silver"]["spills"] == 7
    assert report["counts"]["retained"] == 366
    assert len(report["candidate"]["monthly_silver_seconds"]) == 12
    with pytest.raises(FileExistsError):
        integrated.run(tmp_path, candidate, 2024, 1, integrated.Limits())

    manifest = next((candidate / "silver").glob("*-v7/manifest.json"))
    original = manifest.read_bytes()
    changed = json.loads(original)
    changed["counts"]["candidate_key_repeated_rows"] = 1
    manifest.write_text(json.dumps(changed), encoding="utf-8")
    with pytest.raises(ValueError, match="Silver manifests differ"):
        compare_years(reference, candidate)
    manifest.write_bytes(original)

    with closing(
        sqlite3.connect(candidate / "silver" / "ingestion_runs.sqlite3")
    ) as db:
        db.execute("UPDATE runs SET status='failed' WHERE rowid=1")
        db.commit()
    with pytest.raises(ValueError, match="journal"):
        verify_layers(candidate)
    with closing(sqlite3.connect(reference / "catalog.sqlite3")) as db:
        db.execute("UPDATE execution_stages SET input_rows=0 WHERE stage='silver'")
        db.commit()
    with pytest.raises(ValueError, match="Catalog"):
        verify_layers(reference)


def test_independent_years_match_without_opening_an_index(tmp_path, monkeypatch):
    make_year(tmp_path)
    reference, candidate = tmp_path / "reference", tmp_path / "candidate"
    benchmark(tmp_path, reference, 2024, 1)

    def unexpected_index(*args):
        pytest.fail("Disjoint dates should bypass the index")

    monkeypatch.setattr(dedup, "CompactIndex", unexpected_index)
    benchmark(tmp_path, candidate, 2024, 1)
    report = compare(reference, candidate)
    assert report["counts"]["retained"] == 366
    assert report["strategy"]["index"] == "direct"
    assert report["strategy"]["payload_bytes"] == 0
    assert report["strategy"]["comparisons"] == 0
    assert report["strategy"]["coverage"]["distinct_dates"] == 366
    assert report["matching_groups"] == {
        "overall": 1,
        "month": 12,
        "airline": 1,
        "origin_id,destination_id": 1,
    }
    with pytest.raises(FileExistsError):
        benchmark(tmp_path, reference, 2024, 1)
    with pytest.raises(ValueError, match="independent"):
        compare(reference, reference)

    audit = candidate / "audit.json"
    data = json.loads(audit.read_text())
    data["overall"]["records"] -= 1
    audit.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="audit"):
        compare(reference, candidate)
    replay = candidate / "replay.json"
    data = json.loads(replay.read_text())
    data["execution"]["stages"][-1]["reused"] = 0
    replay.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="complete reuse"):
        compare(reference, candidate)


def test_overlap_replay_and_cleanup_after_failure(tmp_path, monkeypatch):
    make_year(tmp_path)
    sources = inputs_for_year(tmp_path, 2024)[:2]
    first, second = (item.source for item in sources)
    with second.open("a", encoding="utf-8") as stream:
        stream.write(first.read_text().splitlines()[1] + "\n")
        stream.write("invalid,width\n")
    root = tmp_path / "candidate"

    def interrupted(*args):
        raise OSError("Interrupted during compact lookup")

    with monkeypatch.context() as patch:
        patch.setattr(dedup.CompactIndex, "find_or_add", interrupted)
        with pytest.raises(OSError, match="Interrupted"):
            run_pipeline_many(sources, root)
    assert not any(path.is_dir() for path in (root / "gold").iterdir())

    decisions = []

    def capture(name, fields):
        if name == "gold.deduplication":
            decisions.append(fields)

    with listen(capture):
        result = run_pipeline_many(sources, root)
        assert run_pipeline_many(sources, root).gold == result.gold
    assert len(decisions) == 1
    assert decisions[0]["index"] == "compact"
    assert decisions[0]["decision"] == "shared_date"
    assert decisions[0]["comparisons"] == 1
    assert decisions[0]["payload_read_bytes"] > 0
    assert prepare.verify_gold(result.gold)["counts"] == {
        "input": 62,
        "silver": 61,
        "retained": 60,
        "quarantine": 1,
        "excluded_exact_duplicates": 1,
    }
    assert not (result.gold / "rows.bin").exists()
    assert not (result.gold / "seen.sqlite3").exists()
    assert [p for p in (root / "gold").iterdir() if p.is_dir()] == [result.gold]


def test_missing_calendar_day_preserves_audit_and_stops_queries(tmp_path):
    make_year(tmp_path, omit_leap_day=True)
    output = tmp_path / "results"
    with pytest.raises(ValueError, match="Incomplete calendar coverage"):
        benchmark(tmp_path, output, 2024, 1)
    assert (output / "audit.json").exists()
    assert not (output / "queries.json").exists()
