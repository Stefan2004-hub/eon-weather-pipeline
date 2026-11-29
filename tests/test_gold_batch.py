"""Offline batch Silver and extraction-specific daily Gold checks."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

import pandas as pd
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


def _indicator_payload(
    day: date,
    temperatures: list[float | None],
    winds: list[float | None],
    *,
    missing: set[int] | None = None,
) -> dict:
    zone = ZoneInfo("Europe/Bucharest")
    start = datetime.combine(day, datetime.min.time(), zone).astimezone(UTC)
    end = datetime.combine(day + timedelta(days=1), datetime.min.time(), zone).astimezone(UTC)
    hours = int((end - start).total_seconds() // 3600)
    assert len(temperatures) == len(winds) == hours
    indices = [i for i in range(hours) if i not in (missing or set())]
    return {
        "hourly": {
            "time": [int((start + timedelta(hours=i)).timestamp()) for i in indices],
            "temperature_2m": [temperatures[i] for i in indices],
            "wind_speed_10m": [winds[i] for i in indices],
            "direct_radiation": [0.0 for _ in indices],
        },
        "hourly_units": payload()["hourly_units"],
    }


def _radiation_payload(times: list[datetime], values: list[float | None]) -> dict:
    return {
        "hourly": {
            "time": [int(value.timestamp()) for value in times],
            "temperature_2m": [10.0] * len(times),
            "wind_speed_10m": [2.0] * len(times),
            "direct_radiation": values,
        },
        "hourly_units": payload()["hourly_units"],
    }


def _seed_radiation(
    root: Path,
    times: list[datetime],
    values: list[float | None],
    *,
    timezone: str = "Europe/Bucharest",
    extraction_id: str = "extract1",
    dataset: str = "forecast",
) -> Settings:
    settings, bronze, record = seed(
        root, extraction_id, dataset=dataset, data=_radiation_payload(times, values)
    )
    if timezone != "Europe/Bucharest":
        record["location_timezone"] = timezone
        bronze.with_suffix(".metadata.json").write_text(json.dumps(record))
        records = [json.loads(line) for line in settings.manifest_path.read_text().splitlines()]
        records[-1] = record
        settings.manifest_path.write_text("\n".join(json.dumps(item) for item in records) + "\n")
    return settings


def _aggregate_rows(
    monkeypatch, capsys, root: Path, extraction_id: str = "extract1"
) -> tuple[Path, list[dict]]:
    assert _call(monkeypatch, capsys, root, "transform", "--extraction-id", extraction_id)[0] == 0
    code, result = _call(monkeypatch, capsys, root, "aggregate", "--extraction-id", extraction_id)
    assert code == 0
    path = Path(result[0]["output_path"])
    return path, pq.ParquetFile(path).read().to_pylist()


@pytest.mark.parametrize("dataset", ["forecast", "historical"])
@pytest.mark.parametrize(
    ("temperatures", "winds", "heating", "cooling", "windy"),
    [
        ([10.0] * 24, [9.0] * 8 + [10.0] * 8 + [11.0] * 8, 8.0, 0.0, 16),
        ([25.0] * 24, [9.0] * 24, 0.0, 3.0, 0),
        ([18.0] * 24, [10.0] * 24, 0.0, 0.0, 24),
        ([22.0] * 24, [10.0] * 24, 0.0, 0.0, 24),
        ([10.0] * 12 + [30.0] * 12, [10.0] * 24, 0.0, 0.0, 24),
    ],
)
def test_complete_day_indicators(
    tmp_path, monkeypatch, capsys, dataset, temperatures, winds, heating, cooling, windy
) -> None:
    day = date(2026, 10, 15)
    settings, _, record = seed(
        tmp_path, dataset=dataset, data=_indicator_payload(day, temperatures, winds)
    )
    path, rows = _aggregate_rows(monkeypatch, capsys, tmp_path)
    row = rows[0]
    assert row["temperature_avg_c"] == sum(temperatures) / 24
    assert row["heating_degree_days_c_day"] == heating
    assert row["cooling_degree_days_c_day"] == cooling
    assert row["windy_hour_count"] == windy
    assert row["bronze_checksum_sha256"] == record["response_checksum_sha256"]
    assert row["dataset"] == dataset
    schema = pq.ParquetFile(path).schema_arrow
    for name in ("heating_degree_days_c_day", "cooling_degree_days_c_day"):
        field = schema.field(name)
        assert field.type == pa.float64() and field.nullable
        assert field.metadata == {b"unit": "°C·day".encode()}
    field = schema.field("windy_hour_count")
    assert field.type == pa.int32() and field.nullable
    assert field.metadata == {b"unit": b"hourly samples"}
    assert schema.metadata == {
        b"heating_base_c": str(settings.heating_base_c).encode(),
        b"cooling_base_c": str(settings.cooling_base_c).encode(),
        b"windy_threshold_ms": str(settings.windy_threshold_ms).encode(),
    }


@pytest.mark.parametrize("missing", [{12}, set()])
@pytest.mark.parametrize("null_metric", ["temperature", "wind", None])
def test_indicator_completeness_independent(
    tmp_path, monkeypatch, capsys, missing, null_metric
) -> None:
    temperatures = [10.0] * 24
    winds = [10.0] * 24
    if null_metric == "temperature":
        temperatures[4] = None
    if null_metric == "wind":
        winds[4] = None
    seed(
        tmp_path,
        data=_indicator_payload(date(2026, 10, 15), temperatures, winds, missing=missing),
    )
    _, rows = _aggregate_rows(monkeypatch, capsys, tmp_path)
    row = rows[0]
    assert (row["heating_degree_days_c_day"], row["cooling_degree_days_c_day"]) == (
        (8.0, 0.0) if not missing and null_metric != "temperature" else (None, None)
    )
    assert row["windy_hour_count"] == (24 if not missing and null_metric != "wind" else None)


@pytest.mark.parametrize(("day", "hours"), [(date(2026, 3, 29), 23), (date(2026, 10, 25), 25)])
def test_indicator_dst_full_days(tmp_path, monkeypatch, capsys, day, hours) -> None:
    seed(tmp_path, data=_indicator_payload(day, [10.0] * hours, [10.0] * hours))
    path, rows = _aggregate_rows(monkeypatch, capsys, tmp_path)
    assert len(rows) == 1
    row = rows[0]
    assert (row["expected_hours"], row["windy_hour_count"]) == (hours, hours)
    assert (row["heating_degree_days_c_day"], row["cooling_degree_days_c_day"]) == (8.0, 0.0)
    if hours == 25:
        silver = next(Settings(project_root=tmp_path).silver_dir.rglob("*.parquet"))
        times = pq.ParquetFile(silver).read().column("weather_valid_time_utc").to_pylist()
        repeated = [
            time for time in times if time.astimezone(ZoneInfo("Europe/Bucharest")).hour == 3
        ]
        assert len(repeated) == 2 and repeated[0] != repeated[1]
    assert pq.ParquetFile(path).read().num_rows == 1


def test_indicator_reaggregate_upgrades_older_gold_and_settings(
    tmp_path, monkeypatch, capsys
) -> None:
    seed(
        tmp_path, data=_indicator_payload(date(2026, 10, 15), [10.0] * 24, [0.0] * 12 + [10.0] * 12)
    )
    path, rows = _aggregate_rows(monkeypatch, capsys, tmp_path)
    assert (rows[0]["heating_degree_days_c_day"], rows[0]["windy_hour_count"]) == (8.0, 12)
    old = (
        pq.ParquetFile(path)
        .read()
        .drop(["heating_degree_days_c_day", "cooling_degree_days_c_day", "windy_hour_count"])
        .replace_schema_metadata(None)
    )
    pq.write_table(old, path)
    monkeypatch.setenv("WEATHER_PIPELINE_HEATING_BASE_C", "12")
    monkeypatch.setenv("WEATHER_PIPELINE_COOLING_BASE_C", "8")
    monkeypatch.setenv("WEATHER_PIPELINE_WINDY_THRESHOLD_MS", "0")
    code, result = _call(monkeypatch, capsys, tmp_path, "aggregate", "--extraction-id", "extract1")
    assert code == 0 and Path(result[0]["output_path"]) == path
    upgraded = pq.ParquetFile(path).read()
    assert upgraded.schema.metadata == {
        b"heating_base_c": b"12.0",
        b"cooling_base_c": b"8.0",
        b"windy_threshold_ms": b"0.0",
    }
    row = upgraded.to_pylist()[0]
    assert (row["heating_degree_days_c_day"], row["cooling_degree_days_c_day"]) == (2.0, 2.0)
    assert row["windy_hour_count"] == 24


@pytest.mark.parametrize("dataset", ["forecast", "historical"])
@pytest.mark.parametrize("radiation", [100.0, 0.0])
def test_irradiation_through_ingestion_and_gold(
    tmp_path, monkeypatch, capsys, dataset: str, radiation: float
) -> None:
    day = date(2026, 10, 15)
    zone = ZoneInfo("Europe/Bucharest")
    start = datetime.combine(day, datetime.min.time(), zone).astimezone(UTC)
    times = [start + timedelta(hours=hour) for hour in range(25)]
    data = _radiation_payload(times, [radiation] * len(times))
    client = Mock()
    client.get_json.return_value = ApiResponse(200, json.dumps(data).encode(), data, 1)
    settings = Settings(project_root=tmp_path)
    summary = run_ingestion(
        settings,
        (Location("iasi", "Iasi", 47, 27, "Europe/Bucharest"),),
        dataset=dataset,
        forecast_days=1 if dataset == "forecast" else None,
        start_date=day if dataset == "historical" else None,
        end_date=day if dataset == "historical" else None,
        logger=get_logger(__name__, "irradiation"),
        client=client,
    )
    assert summary.status == "COMPLETED"
    extraction_id = summary.results[0].extraction_id
    path, rows = _aggregate_rows(monkeypatch, capsys, tmp_path, extraction_id)
    row = next(row for row in rows if row["local_date"] == day)
    assert row["direct_solar_irradiation_kwh_m2"] == pytest.approx(radiation * 24 / 1000)
    assert row["direct_radiation_covered_seconds"] == 86_400
    assert row["direct_radiation_coverage_fraction"] == 1.0
    assert row["coverage_fraction"] == 1.0
    schema = pq.ParquetFile(path).schema_arrow
    assert schema.field("direct_solar_irradiation_kwh_m2").type == pa.float64()
    assert schema.field("direct_solar_irradiation_kwh_m2").nullable
    assert schema.field("direct_solar_irradiation_kwh_m2").metadata[b"unit"] == "kWh/m²".encode()
    assert schema.field("direct_radiation_covered_seconds").type == pa.int32()
    assert not schema.field("direct_radiation_covered_seconds").nullable
    assert schema.field("direct_radiation_covered_seconds").metadata[b"unit"] == b"s"
    assert schema.field("direct_radiation_coverage_fraction").type == pa.float64()
    assert not schema.field("direct_radiation_coverage_fraction").nullable


def test_radiation_coverage_can_differ_from_weather_coverage(tmp_path, monkeypatch, capsys) -> None:
    day = date(2026, 10, 15)
    start = datetime.combine(day, datetime.min.time(), ZoneInfo("Europe/Bucharest")).astimezone(UTC)
    weather_times = [start + timedelta(hours=hour) for hour in range(24)]
    _seed_radiation(tmp_path, weather_times, [100.0] * len(weather_times))
    _, rows = _aggregate_rows(monkeypatch, capsys, tmp_path)
    row = next(row for row in rows if row["local_date"] == day)
    assert row["coverage_fraction"] == 1.0
    assert row["is_partial"] is False
    assert row["direct_radiation_covered_seconds"] == 23 * 3600
    assert row["direct_radiation_coverage_fraction"] == pytest.approx(23 / 24)
    assert row["direct_solar_irradiation_kwh_m2"] is None

    missing_hour = [time for time in weather_times if time != start + timedelta(hours=12)]
    _seed_radiation(tmp_path / "gap", missing_hour + [start + timedelta(hours=24)], [100.0] * 24)
    _, gap_rows = _aggregate_rows(monkeypatch, capsys, tmp_path / "gap")
    gap = next(row for row in gap_rows if row["local_date"] == day)
    assert gap["coverage_fraction"] == pytest.approx(23 / 24)
    assert gap["direct_radiation_covered_seconds"] == 23 * 3600
    assert gap["direct_solar_irradiation_kwh_m2"] is None

    _seed_radiation(
        tmp_path / "null",
        weather_times + [start + timedelta(hours=24)],
        [100.0] * 12 + [None] + [100.0] * 12,
    )
    _, null_rows = _aggregate_rows(monkeypatch, capsys, tmp_path / "null")
    null_row = next(row for row in null_rows if row["local_date"] == day)
    assert null_row["coverage_fraction"] == 1.0
    assert null_row["direct_radiation_covered_seconds"] == 23 * 3600
    assert null_row["direct_solar_irradiation_kwh_m2"] is None

    _seed_radiation(tmp_path / "all-null", weather_times, [None] * 24)
    _, all_null_rows = _aggregate_rows(monkeypatch, capsys, tmp_path / "all-null")
    all_null = next(row for row in all_null_rows if row["local_date"] == day)
    assert all_null["direct_radiation_covered_seconds"] == 0
    assert all_null["direct_radiation_coverage_fraction"] == 0.0
    assert all_null["direct_solar_irradiation_kwh_m2"] is None


@pytest.mark.parametrize(("day", "hours"), [(date(2026, 3, 29), 23), (date(2026, 10, 25), 25)])
def test_complete_radiation_on_bucharest_dst_days(
    tmp_path, monkeypatch, capsys, day, hours
) -> None:
    zone = ZoneInfo("Europe/Bucharest")
    start = datetime.combine(day, datetime.min.time(), zone).astimezone(UTC)
    times = [start + timedelta(hours=hour) for hour in range(hours + 1)]
    _seed_radiation(tmp_path, times, [100.0] * len(times))
    _, rows = _aggregate_rows(monkeypatch, capsys, tmp_path)
    row = next(row for row in rows if row["local_date"] == day)
    assert row["direct_radiation_covered_seconds"] == hours * 3600
    assert row["direct_radiation_coverage_fraction"] == 1.0
    assert row["direct_solar_irradiation_kwh_m2"] == pytest.approx(hours / 10)


def test_exact_midnight_reading_belongs_to_previous_day(tmp_path, monkeypatch, capsys) -> None:
    day = date(2026, 10, 15)
    zone = ZoneInfo("Europe/Bucharest")
    start = datetime.combine(day, datetime.min.time(), zone).astimezone(UTC)
    times = [start + timedelta(hours=hour) for hour in range(49)]
    radiation = [100.0] * len(times)
    radiation[24] = 200.0  # The interval ends exactly at the next local midnight.
    radiation[25] = 300.0  # The following interval belongs to the next date.
    _seed_radiation(tmp_path, times, radiation)
    _, rows = _aggregate_rows(monkeypatch, capsys, tmp_path)
    by_date = {row["local_date"]: row for row in rows}
    assert by_date[day]["direct_solar_irradiation_kwh_m2"] == pytest.approx(2.5)
    assert by_date[day + timedelta(days=1)]["direct_solar_irradiation_kwh_m2"] == pytest.approx(2.6)
    assert by_date[day]["direct_radiation_coverage_fraction"] == 1.0
    assert by_date[day + timedelta(days=1)]["direct_radiation_coverage_fraction"] == 1.0


def test_fractional_midnight_splits_radiation_interval(tmp_path, monkeypatch, capsys) -> None:
    day = date(2026, 10, 15)
    zone = ZoneInfo("Asia/Kolkata")
    start = datetime.combine(day, datetime.min.time(), zone).astimezone(UTC)
    first_end = start.replace(minute=0) + timedelta(hours=1)
    times = [first_end + timedelta(hours=hour) for hour in range(49)]
    radiation = [100.0] * len(times)
    radiation[23] = 200.0  # Full hour before the boundary interval.
    radiation[24] = 300.0  # Half hour on each side of midnight.
    radiation[25] = 400.0  # Full hour after the boundary interval.
    _seed_radiation(tmp_path, times, radiation, timezone="Asia/Kolkata")
    _, rows = _aggregate_rows(monkeypatch, capsys, tmp_path)
    by_date = {row["local_date"]: row for row in rows}
    assert by_date[day]["direct_solar_irradiation_kwh_m2"] == pytest.approx(2.6)
    assert by_date[day + timedelta(days=1)]["direct_solar_irradiation_kwh_m2"] == pytest.approx(2.8)
    assert by_date[day]["direct_radiation_covered_seconds"] == 86_400
    assert by_date[day + timedelta(days=1)]["direct_radiation_covered_seconds"] == 86_400


def test_radiation_interval_does_not_create_gold_date(tmp_path, monkeypatch, capsys) -> None:
    day = date(2026, 10, 15)
    next_midnight = datetime.combine(
        day + timedelta(days=1), datetime.min.time(), ZoneInfo("Europe/Bucharest")
    ).astimezone(UTC)
    _seed_radiation(tmp_path, [next_midnight], [100.0])
    _, rows = _aggregate_rows(monkeypatch, capsys, tmp_path)
    assert [row["local_date"] for row in rows] == [day + timedelta(days=1)]
    assert rows[0]["direct_solar_irradiation_kwh_m2"] is None


def test_overlapping_forecast_extractions_keep_radiation_isolated_and_rerun(
    tmp_path, monkeypatch, capsys
) -> None:
    day = date(2026, 10, 15)
    start = datetime.combine(day, datetime.min.time(), ZoneInfo("Europe/Bucharest")).astimezone(UTC)
    times = [start + timedelta(hours=hour) for hour in range(25)]
    _seed_radiation(tmp_path, times, [100.0] * 25)
    _seed_radiation(tmp_path, times, [200.0] * 25, extraction_id="extract2")
    paths = []
    for extraction_id, expected in (("extract1", 2.4), ("extract2", 4.8)):
        path, rows = _aggregate_rows(monkeypatch, capsys, tmp_path, extraction_id)
        row = next(row for row in rows if row["local_date"] == day)
        assert row["extraction_id"] == extraction_id
        assert row["direct_solar_irradiation_kwh_m2"] == pytest.approx(expected)
        original = path.read_bytes()
        if extraction_id == "extract1":
            legacy = (
                pq.ParquetFile(path)
                .read()
                .drop(
                    [
                        "direct_solar_irradiation_kwh_m2",
                        "direct_radiation_covered_seconds",
                        "direct_radiation_coverage_fraction",
                    ]
                )
            )
            pq.write_table(legacy, path)
            assert "direct_solar_irradiation_kwh_m2" not in pq.ParquetFile(path).schema_arrow.names
        code, rerun = _call(
            monkeypatch, capsys, tmp_path, "aggregate", "--extraction-id", extraction_id
        )
        assert code == 0 and Path(rerun[0]["output_path"]) == path
        assert path.read_bytes() == original
        assert "direct_solar_irradiation_kwh_m2" in pq.ParquetFile(path).schema_arrow.names
        paths.append(path)
    assert len(set(paths)) == 2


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
    vintages = {
        "extract1": datetime(2026, 10, 24, 12, tzinfo=UTC),
        "extract2": datetime(2026, 10, 24, 18, tzinfo=UTC),
    }
    snapshots = {}
    for extraction, issue_time in vintages.items():
        seed(tmp_path, extraction, data=data, issue_time=issue_time.isoformat())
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
        assert {row["forecast_issue_time_utc"] for row in rows} == {issue_time}
        original = path.read_bytes()
        snapshots[path] = original
        assert (
            _call(monkeypatch, capsys, tmp_path, "aggregate", "--extraction-id", extraction)[0] == 0
        )
        assert path.read_bytes() == original
    assert len(list(Settings(project_root=tmp_path).gold_dir.rglob("*.parquet"))) == 2
    assert all(path.read_bytes() == original for path, original in snapshots.items())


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


@pytest.mark.parametrize("existing_gold", [False, True], ids=["first-write", "rerun"])
def test_gold_ignores_orphaned_silver_and_recovers_after_truncation(
    tmp_path, monkeypatch, capsys, existing_gold
) -> None:
    settings, _, _ = seed(tmp_path)
    transform = ("transform", "--extraction-id", "extract1")
    aggregate = ("aggregate", "--extraction-id", "extract1")
    code, entries = _call(monkeypatch, capsys, tmp_path, *transform)
    assert code == 0
    silver = Path(entries[0]["output_path"])
    gold = settings.gold_dir / silver.relative_to(settings.silver_dir)
    original = None
    if existing_gold:
        assert _call(monkeypatch, capsys, tmp_path, *aggregate)[0] == 0
        original = gold.read_bytes()

    # A complete temporary file can be left behind if the writer stops before replacement.
    orphan = silver.with_name(f".{silver.name}.orphan.tmp")
    silver.rename(orphan)
    silver_bytes = orphan.read_bytes()
    code, entries = _call(monkeypatch, capsys, tmp_path, *aggregate)
    assert code == 1 and "Silver file missing" in entries[0]["errors"][0]
    assert (gold.read_bytes() if gold.exists() else None) == original

    silver.write_bytes(silver_bytes[:-8])  # Remove the footer length and trailing magic.
    code, entries = _call(monkeypatch, capsys, tmp_path, *aggregate)
    assert code == 1 and "cannot read Silver file" in entries[0]["errors"][0]
    assert (gold.read_bytes() if gold.exists() else None) == original

    assert _call(monkeypatch, capsys, tmp_path, *transform)[0] == 0
    assert silver.read_bytes() == silver_bytes
    code, entries = _call(monkeypatch, capsys, tmp_path, *aggregate)
    assert code == 0 and Path(entries[0]["output_path"]) == gold
    assert pq.ParquetFile(gold).read().num_rows == 1
    if existing_gold:
        assert gold.read_bytes() == original
    assert orphan.read_bytes() == silver_bytes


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
    gold_path = Path(gold[0]["output_path"])
    gold_row = pq.ParquetFile(gold_path).read().to_pylist()[0]
    manifest = [json.loads(line) for line in settings.manifest_path.read_text().splitlines()]
    selected_record = next(
        record for record in manifest if record["extraction_id"] == summary.results[0].extraction_id
    )
    assert gold_row["expected_hours"] == 25
    bronze = Path(selected_record["bronze_file_path"])
    sidecar = json.loads(bronze.with_suffix(".metadata.json").read_text(encoding="utf-8"))
    checksum = hashlib.sha256(bronze.read_bytes()).hexdigest()
    assert sidecar == selected_record
    assert checksum == selected_record["response_checksum_sha256"]
    assert gold_row["location_id"] == "iasi"
    lineage = {
        "source": selected_record["api_provider"],
        "dataset": selected_record["dataset"],
        "location_id": selected_record["location_id"],
        "location_timezone": selected_record["location_timezone"],
        "run_id": selected_record["run_id"],
        "extraction_id": selected_record["extraction_id"],
        "bronze_checksum_sha256": checksum,
        "retrieved_at_utc": datetime.fromisoformat(selected_record["retrieved_at_utc"]),
        "forecast_issue_time_utc": selected_record["forecast_issue_time_utc"],
    }
    assert {key: gold_row[key] for key in lineage} == lineage
    assert all(
        {key: row[key] for key in lineage} == lineage for row in first_tables["iasi"].to_pylist()
    )
    for path, row_count in ((first_paths["iasi"], 25), (gold_path, 1)):
        frame = pd.read_parquet(path, engine="pyarrow")
        assert len(frame) == row_count
        assert frame["extraction_id"].tolist() == [lineage["extraction_id"]] * row_count
