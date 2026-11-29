"""Offline batch Silver and extraction-specific daily Gold checks."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from test_transform_parquet import payload, seed

from weather_pipeline.cli import main
from weather_pipeline.config import Settings
from weather_pipeline.ingestion.client import ApiResponse, OpenMeteoClientError
from weather_pipeline.ingestion.models import Location
from weather_pipeline.ingestion.service import run_ingestion
from weather_pipeline.logging import get_logger


def _call(monkeypatch, capsys, root: Path, *args: str) -> tuple[int, list[dict]]:
    monkeypatch.setenv("WEATHER_PIPELINE_PROJECT_ROOT", str(root))
    code = main(list(args))
    return code, [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def _day_payload(day: date, *, missing: set[int] | None = None) -> dict:
    zone = ZoneInfo("Europe/Bucharest")
    start = datetime.combine(day, datetime.min.time(), zone).astimezone(UTC)
    end = datetime.combine(day + timedelta(days=1), datetime.min.time(), zone).astimezone(UTC)
    hours = int((end - start).total_seconds() // 3600)
    times = [
        int((start + timedelta(hours=i)).timestamp())
        for i in range(hours)
        if i not in (missing or set())
    ]
    return {
        "hourly": {
            "time": times,
            "temperature_2m": [None if i == 0 else 10.0 for i in range(len(times))],
            "wind_speed_10m": [None for _ in times],
            "direct_radiation": [1.0 for _ in times],
        },
        "hourly_units": payload()["hourly_units"],
    }


@pytest.mark.parametrize(("day", "hours"), [(date(2026, 3, 29), 23), (date(2026, 10, 25), 25)])
def test_gold_dst_full_days_and_null_metrics(tmp_path, monkeypatch, capsys, day, hours) -> None:
    seed(tmp_path, data=_day_payload(day))
    assert _call(monkeypatch, capsys, tmp_path, "transform", "--extraction-id", "extract1")[0] == 0
    code, entries = _call(monkeypatch, capsys, tmp_path, "aggregate", "--extraction-id", "extract1")
    assert code == 0
    table = pq.ParquetFile(entries[0]["output_path"]).read()
    assert table.schema.field("temperature_avg_c").type == pa.float64()
    row = table.to_pylist()[0]
    assert row["local_date"] == day
    assert (row["expected_hours"], row["received_hours"]) == (hours, hours)
    assert row["coverage_fraction"] == 1.0
    assert row["is_partial"] is False
    assert row["temperature_valid_count"] == hours - 1
    assert row["temperature_avg_c"] == row["temperature_min_c"] == row["temperature_max_c"] == 10
    assert row["wind_valid_count"] == 0
    assert row["wind_avg_ms"] is row["wind_max_ms"] is None
    if hours == 25:
        start = datetime.combine(day, datetime.min.time(), ZoneInfo("Europe/Bucharest")).astimezone(
            UTC
        )
        utc_hours = [start + timedelta(hours=i) for i in range(hours)]
        assert (
            sum(hour.astimezone(ZoneInfo("Europe/Bucharest")).hour == 3 for hour in utc_hours) == 2
        )


def test_gold_gap_edge_days_versions_and_rerun(tmp_path, monkeypatch, capsys) -> None:
    data = _day_payload(date(2026, 10, 25), missing={2, 12})
    edge = int(datetime(2026, 10, 24, 20, tzinfo=UTC).timestamp())
    data["hourly"]["time"].insert(0, edge)
    for metric in ("temperature_2m", "wind_speed_10m", "direct_radiation"):
        data["hourly"][metric].insert(0, 2.0)
    seed(tmp_path, data=data)
    seed(tmp_path, "extract2", data=data)
    for extraction in ("extract1", "extract2"):
        assert (
            _call(monkeypatch, capsys, tmp_path, "transform", "--extraction-id", extraction)[0] == 0
        )
        code, entries = _call(
            monkeypatch, capsys, tmp_path, "aggregate", "--extraction-id", extraction
        )
        assert code == 0
        path = Path(entries[0]["output_path"])
        rows = pq.ParquetFile(path).read().to_pylist()
        assert [row["local_date"] for row in rows] == [date(2026, 10, 24), date(2026, 10, 25)]
        assert rows[0]["received_hours"] == 1 and rows[0]["expected_hours"] == 24
        assert rows[1]["received_hours"] == 23 and rows[1]["expected_hours"] == 25
        assert all(row["is_partial"] for row in rows)
        original = path.read_bytes()
        assert (
            _call(monkeypatch, capsys, tmp_path, "aggregate", "--extraction-id", extraction)[0] == 0
        )
        assert path.read_bytes() == original
    assert len(list(Settings(project_root=tmp_path).gold_dir.rglob("*.parquet"))) == 2


def test_gold_missing_invalid_silver_and_atomic_write(tmp_path, monkeypatch, capsys) -> None:
    seed(tmp_path)
    code, entries = _call(monkeypatch, capsys, tmp_path, "aggregate", "--extraction-id", "extract1")
    assert code == 1
    assert "transform --extraction-id extract1" in entries[0]["errors"][0]
    assert _call(monkeypatch, capsys, tmp_path, "transform", "--extraction-id", "extract1")[0] == 0
    code, entries = _call(monkeypatch, capsys, tmp_path, "aggregate", "--extraction-id", "extract1")
    assert code == 0
    path = Path(entries[0]["output_path"])
    original = path.read_bytes()
    with patch(
        "weather_pipeline.transformations.parquet.pq.write_table", side_effect=OSError("disk full")
    ):
        code, _ = _call(monkeypatch, capsys, tmp_path, "aggregate", "--extraction-id", "extract1")
    assert code == 1 and path.read_bytes() == original
    assert pq.ParquetFile(path).read().num_rows == 1
    assert not list(path.parent.glob("*.tmp"))
    silver = next(Settings(project_root=tmp_path).silver_dir.rglob("*.parquet"))
    table = pq.ParquetFile(silver).read()
    changed = table.set_column(5, table.schema.field(5), pa.array(["other"] * table.num_rows))
    pq.write_table(changed, silver)
    code, entries = _call(monkeypatch, capsys, tmp_path, "aggregate", "--extraction-id", "extract1")
    assert code == 1 and "provenance" in entries[0]["errors"][0]
    assert path.read_bytes() == original


def test_gold_rejects_invalid_schema_and_duplicate_utc_hours(tmp_path, monkeypatch, capsys) -> None:
    settings, _, _ = seed(tmp_path)
    assert _call(monkeypatch, capsys, tmp_path, "transform", "--extraction-id", "extract1")[0] == 0
    silver = next(settings.silver_dir.rglob("*.parquet"))
    table = pq.ParquetFile(silver).read()
    pq.write_table(table.drop(["temperature_c"]), silver)
    code, entries = _call(monkeypatch, capsys, tmp_path, "aggregate", "--extraction-id", "extract1")
    assert code == 1 and "schema mismatch" in entries[0]["errors"][0]
    duplicated = pa.concat_tables([table, table.slice(0, 1)])
    pq.write_table(duplicated, silver)
    code, entries = _call(monkeypatch, capsys, tmp_path, "aggregate", "--extraction-id", "extract1")
    assert code == 1 and "duplicate UTC" in entries[0]["errors"][0]
    assert not list(settings.gold_dir.rglob("*.parquet"))


def test_batch_isolation_skips_failure_continues_and_rejects_duplicates(
    tmp_path, monkeypatch, capsys
) -> None:
    settings, _, _ = seed(
        tmp_path, "bad", data={"hourly": {}, "hourly_units": payload()["hourly_units"]}
    )
    seed(tmp_path, "good")
    seed(tmp_path, "failed", status="FAILED")
    _, other_bronze, other_record = seed(tmp_path, "other")
    records = [json.loads(line) for line in settings.manifest_path.read_text().splitlines()]
    records[-1]["run_id"] = "run2"
    other_record["run_id"] = "run2"
    other_bronze.with_suffix(".metadata.json").write_text(json.dumps(other_record))
    settings.manifest_path.write_text("\n".join(json.dumps(record) for record in records) + "\n")
    code, entries = _call(monkeypatch, capsys, tmp_path, "transform", "--run-id", "run1")
    assert code == 1
    assert [entry["outcome"] for entry in entries] == ["FAILED", "SUCCESS", "SKIPPED", "FAILED"]
    assert [(entry["extraction_id"], entry["location_id"]) for entry in entries[:-1]] == [
        ("bad", "iasi"),
        ("good", "iasi"),
        ("failed", "iasi"),
    ]
    assert entries[-1]["summary"] == {"eligible": 2, "succeeded": 1, "failed": 1, "skipped": 1}
    good_path = Path(entries[1]["output_path"])
    assert good_path.exists()
    assert good_path.name == "good.parquet"
    assert len(list(settings.silver_dir.rglob("*.parquet"))) == 1
    code, entries = _call(monkeypatch, capsys, tmp_path, "transform", "--run-id", "run2")
    assert code == 0 and entries[-1]["summary"]["succeeded"] == 1
    # Duplicate IDs anywhere in the manifest stop publication before any writer runs.
    settings.manifest_path.write_text(
        "\n".join(json.dumps(item) for item in [*records, records[0]]) + "\n"
    )
    code, entries = _call(monkeypatch, capsys, tmp_path, "transform", "--run-id", "run1")
    assert code == 1 and "duplicate" in entries[0]["errors"][0]
    code, entries = _call(monkeypatch, capsys, tmp_path, "transform", "--run-id", "missing")
    assert code == 1 and "duplicate" in entries[0]["errors"][0]


def test_batch_unknown_no_eligible_and_single_output(tmp_path, monkeypatch, capsys) -> None:
    seed(tmp_path, status="FAILED")
    code, entries = _call(monkeypatch, capsys, tmp_path, "transform", "--run-id", "missing")
    assert code == 1 and "no manifest records" in entries[0]["errors"][0]
    code, entries = _call(monkeypatch, capsys, tmp_path, "transform", "--run-id", "run1")
    assert code == 1 and entries[-1]["summary"]["eligible"] == 0
    seed(tmp_path, "good")
    code, entries = _call(monkeypatch, capsys, tmp_path, "transform", "--extraction-id", "good")
    assert code == 0 and len(entries) == 1
    assert "summary" not in entries[0] and "run_id" not in entries[0]


def test_transform_selector_errors(capsys) -> None:
    with pytest.raises(SystemExit) as missing:
        main(["transform"])
    assert missing.value.code == 2
    assert "required" in capsys.readouterr().err
    with pytest.raises(SystemExit) as both:
        main(["transform", "--run-id", "run1", "--extraction-id", "one"])
    assert both.value.code == 2
    assert "not allowed" in capsys.readouterr().err


def test_mocked_multi_location_ingest_batch_gold(tmp_path, monkeypatch, capsys) -> None:
    class Client:
        def get_json(self, _url, parameters):
            if parameters["latitude"] == 44:
                raise OpenMeteoClientError("offline")
            data = _day_payload(date(2026, 10, 25))
            body = json.dumps(data).encode()
            return ApiResponse(200, body, data, 1)

    settings = Settings(project_root=tmp_path)
    summary = run_ingestion(
        settings,
        (
            Location("iasi", "Iasi", 47, 27, "Europe/Bucharest"),
            Location("cluj", "Cluj", 46, 23, "Europe/Bucharest"),
            Location("bucharest", "Bucharest", 44, 26, "Europe/Bucharest"),
        ),
        dataset="forecast",
        forecast_days=1,
        start_date=None,
        end_date=None,
        logger=get_logger(__name__, "integration"),
        client=Client(),
    )
    assert summary.status == "PARTIAL"
    code, entries = _call(monkeypatch, capsys, tmp_path, "transform", "--run-id", summary.run_id)
    assert code == 0 and entries[-1]["summary"] == {
        "eligible": 2,
        "succeeded": 2,
        "failed": 0,
        "skipped": 1,
    }
    assert [entry["location_id"] for entry in entries[:-1]] == ["iasi", "cluj", "bucharest"]
    assert [entry["outcome"] for entry in entries[:-1]] == ["SUCCESS", "SUCCESS", "SKIPPED"]
    first_paths = {entry["location_id"]: entry["output_path"] for entry in entries[:2]}
    assert len(set(first_paths.values())) == 2
    assert all(Path(path).exists() for path in first_paths.values())
    first_tables = {location: pq.ParquetFile(path).read() for location, path in first_paths.items()}

    code, rerun_entries = _call(
        monkeypatch, capsys, tmp_path, "transform", "--run-id", summary.run_id
    )
    assert code == 0
    assert rerun_entries[-1]["summary"] == entries[-1]["summary"]
    assert {
        entry["location_id"]: entry["output_path"] for entry in rerun_entries[:2]
    } == first_paths
    for location, path in first_paths.items():
        rerun_table = pq.ParquetFile(path).read()
        assert rerun_table.schema.equals(first_tables[location].schema)
        assert rerun_table.to_pylist() == first_tables[location].to_pylist()

    code, gold = _call(
        monkeypatch,
        capsys,
        tmp_path,
        "aggregate",
        "--extraction-id",
        summary.results[0].extraction_id,
    )
    assert code == 0
    gold_row = pq.ParquetFile(gold[0]["output_path"]).read().to_pylist()[0]
    manifest = [json.loads(line) for line in settings.manifest_path.read_text().splitlines()]
    selected_record = next(
        record for record in manifest if record["extraction_id"] == summary.results[0].extraction_id
    )
    assert gold_row["expected_hours"] == 25
    assert gold_row["run_id"] == summary.run_id
    assert gold_row["extraction_id"] == selected_record["extraction_id"]
    assert gold_row["location_id"] == selected_record["location_id"] == "iasi"
    assert gold_row["bronze_checksum_sha256"] == selected_record["response_checksum_sha256"]
