"""Network-free checks for the offline Bronze-to-Silver command."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from weather_pipeline.cli import main
from weather_pipeline.config import Settings

BASE_HOUR = 1790812800


def payload() -> dict[str, object]:
    return {
        "hourly": {
            "time": [BASE_HOUR + 7200, BASE_HOUR, BASE_HOUR + 3600],
            "temperature_2m": [None, 10, 11.5],
            "wind_speed_10m": [3, None, 4],
            "direct_radiation": [2, 3, None],
        },
        "hourly_units": {
            "temperature_2m": "°C",
            "wind_speed_10m": "m/s",
            "direct_radiation": "W/m²",
        },
    }


def seed(
    root: Path,
    extraction_id: str = "extract1",
    *,
    dataset: str = "forecast",
    data: dict[str, object] | None = None,
    issue_time: str | None = None,
    status: str = "SUCCESS",
) -> tuple[Settings, Path, dict[str, object]]:
    settings = Settings(project_root=root)
    bronze = (
        settings.bronze_dir
        / "source=open_meteo"
        / f"dataset={dataset}"
        / "location=iasi"
        / "ingestion_date=2026-10-01"
        / f"{extraction_id}.json"
    )
    bronze.parent.mkdir(parents=True, exist_ok=True)
    weather = data if data is not None else payload()
    body = json.dumps(weather).encode()
    bronze.write_bytes(body)
    record: dict[str, object] = {
        "run_id": "run1",
        "extraction_id": extraction_id,
        "api_provider": "open_meteo",
        "dataset": dataset,
        "location_id": "iasi",
        "location_timezone": "Europe/Bucharest",
        "retrieved_at_utc": "2026-10-01T12:00:00+00:00",
        "forecast_issue_time_utc": issue_time,
        "valid_time_encoding": "unix_seconds_utc",
        "response_checksum_sha256": hashlib.sha256(body).hexdigest(),
        "bronze_file_path": str(bronze),
        "response_units": weather.get("hourly_units"),
        "status": status,
    }
    bronze.with_suffix(".metadata.json").write_text(json.dumps(record), encoding="utf-8")
    settings.manifest_path.parent.mkdir(parents=True, exist_ok=True)
    with settings.manifest_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record) + "\n")
    return settings, bronze, record


def run_cli(monkeypatch, capsys, root: Path, extraction_id: str) -> tuple[int, dict[str, object]]:
    monkeypatch.setenv("WEATHER_PIPELINE_PROJECT_ROOT", str(root))
    code = main(["transform", "--extraction-id", extraction_id])
    return code, json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("dataset", ["forecast", "historical"])
def test_transform_cli_round_trip_and_sorted_rows(
    tmp_path: Path, monkeypatch, capsys, dataset: str
) -> None:
    settings, _, record = seed(tmp_path, dataset=dataset, issue_time="2026-10-01T10:00:00+02:00")

    code, result = run_cli(monkeypatch, capsys, tmp_path, "extract1")

    assert code == 0
    assert result["outcome"] == "SUCCESS"
    assert result["input_rows"] == result["output_rows"] == 3
    assert result["warnings"]["null_measurements"] == {
        "temperature_c": 1,
        "wind_speed_ms": 1,
        "direct_radiation_w_m2": 1,
    }
    assert result["warnings"]["missing_interior_hours"] == 0
    path = Path(result["output_path"])
    assert (
        path
        == settings.silver_dir
        / f"source=open_meteo/dataset={dataset}/location=iasi/extract1.parquet"
    )
    table = pq.read_table(path)
    schema = table.schema
    assert schema.field("weather_valid_time_utc").type == pa.timestamp("us", tz="UTC")
    assert schema.field("retrieved_at_utc").nullable is False
    assert schema.field("temperature_c").type == pa.float64()
    assert schema.field("temperature_c").metadata[b"unit"] == "°C".encode()
    assert schema.field("wind_speed_ms").metadata[b"unit"] == b"m/s"
    assert schema.field("direct_radiation_w_m2").metadata[b"unit"] == "W/m²".encode()
    rows = table.to_pylist()
    assert [row["weather_valid_time_utc"].timestamp() for row in rows] == [
        BASE_HOUR,
        BASE_HOUR + 3600,
        BASE_HOUR + 7200,
    ]
    assert rows[0]["source"] == "open_meteo"
    assert rows[0]["dataset"] == dataset
    assert rows[0]["location_timezone"] == "Europe/Bucharest"
    assert rows[0]["run_id"] == "run1"
    assert rows[0]["bronze_checksum_sha256"] == record["response_checksum_sha256"]
    assert rows[0]["forecast_issue_time_utc"].hour == 8
    assert rows[2]["temperature_c"] is None


def test_unknown_and_failed_manifest_ids(tmp_path: Path, monkeypatch, capsys) -> None:
    seed(tmp_path, status="FAILED")
    code, result = run_cli(monkeypatch, capsys, tmp_path, "unknown")
    assert code == 1
    assert result["errors"] == ["No successful manifest record found for extraction unknown"]
    code, result = run_cli(monkeypatch, capsys, tmp_path, "extract1")
    assert code == 1
    assert "manifest status 'FAILED'" in result["errors"][0]


def test_missing_issue_time_stays_null(tmp_path: Path, monkeypatch, capsys) -> None:
    seed(tmp_path)
    code, result = run_cli(monkeypatch, capsys, tmp_path, "extract1")
    assert code == 0
    table = pq.read_table(result["output_path"])
    assert table.column("forecast_issue_time_utc").null_count == 3


def test_invalid_issue_time_rejected(tmp_path: Path, monkeypatch, capsys) -> None:
    settings, _, _ = seed(tmp_path, issue_time="2026-10-01T08:00:00")
    code, result = run_cli(monkeypatch, capsys, tmp_path, "extract1")
    assert code == 1
    assert "forecast_issue_time_utc must include a timezone offset" in result["errors"][0]
    assert not list(settings.silver_dir.rglob("*.parquet"))


def test_sidecar_without_manifest_is_not_recovered(tmp_path: Path, monkeypatch, capsys) -> None:
    settings, _, _ = seed(tmp_path)
    settings.manifest_path.unlink()
    code, result = run_cli(monkeypatch, capsys, tmp_path, "extract1")
    assert code == 1
    assert result["errors"] == ["No successful manifest record found for extraction extract1"]


def test_relative_bronze_path_works_outside_project(tmp_path: Path, monkeypatch, capsys) -> None:
    project_root = tmp_path / "project"
    settings, bronze, record = seed(project_root)
    record["bronze_file_path"] = str(bronze.relative_to(project_root))
    bronze.with_suffix(".metadata.json").write_text(json.dumps(record), encoding="utf-8")
    settings.manifest_path.write_text(json.dumps(record) + "\n", encoding="utf-8")

    monkeypatch.chdir(tmp_path)
    code, result = run_cli(monkeypatch, capsys, project_root, "extract1")

    assert code == 0
    assert result["outcome"] == "SUCCESS"
    assert Path(result["output_path"]).exists()


def test_duplicate_manifest_id_rejected(tmp_path: Path, monkeypatch, capsys) -> None:
    settings, _, record = seed(tmp_path)
    with settings.manifest_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record) + "\n")
    code, result = run_cli(monkeypatch, capsys, tmp_path, "extract1")
    assert code == 1
    assert "duplicate manifest records" in result["errors"][0]


def test_checksum_and_sidecar_mismatch_rejected(tmp_path: Path, monkeypatch, capsys) -> None:
    settings, bronze, _ = seed(tmp_path)
    bronze.write_bytes(bronze.read_bytes() + b" ")
    code, result = run_cli(monkeypatch, capsys, tmp_path, "extract1")
    assert code == 1
    assert "checksum" in result["errors"][0]
    assert not list(settings.silver_dir.rglob("*.parquet"))

    _, bronze, _ = seed(tmp_path / "other")
    sidecar = bronze.with_suffix(".metadata.json")
    record = json.loads(sidecar.read_text())
    record["run_id"] = "wrong"
    sidecar.write_text(json.dumps(record))
    code, result = run_cli(monkeypatch, capsys, tmp_path / "other", "extract1")
    assert code == 1
    assert "disagree on run_id" in result["errors"][0]


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (lambda p: p["hourly"].pop("temperature_2m"), "missing required hourly array"),
        (lambda p: p["hourly"]["wind_speed_10m"].pop(), "inconsistent lengths"),
        (lambda p: p["hourly"].update(time=[]), "empty"),
        (lambda p: p["hourly"]["time"].__setitem__(0, "bad"), "invalid UTC hourly"),
        (lambda p: p["hourly"]["time"].__setitem__(0, BASE_HOUR + 1), "invalid UTC hourly"),
        (lambda p: p["hourly"]["temperature_2m"].__setitem__(0, "hot"), "invalid numeric"),
        (lambda p: p["hourly"]["temperature_2m"].__setitem__(0, float("nan")), "invalid numeric"),
        (lambda p: p["hourly_units"].update(wind_speed_10m="km/h"), "unit mismatch"),
        (lambda p: p["hourly"]["time"].__setitem__(0, BASE_HOUR), "duplicate weather valid"),
    ],
)
def test_bad_payload_does_not_publish(
    tmp_path: Path, monkeypatch, capsys, change, reason: str
) -> None:
    data = payload()
    change(data)
    settings, _, _ = seed(tmp_path, data=data)
    code, result = run_cli(monkeypatch, capsys, tmp_path, "extract1")
    assert code == 1
    assert reason in result["errors"][0]
    assert not list(settings.silver_dir.rglob("*.parquet"))


def test_gaps_rerun_and_forecast_versions(tmp_path: Path, monkeypatch, capsys) -> None:
    data = payload()
    data["hourly"]["time"] = [BASE_HOUR + 10800, BASE_HOUR, BASE_HOUR + 3600]
    settings, _, _ = seed(tmp_path, data=data)
    first_code, first = run_cli(monkeypatch, capsys, tmp_path, "extract1")
    assert first_code == 0
    assert first["warnings"]["missing_interior_hours"] == 1
    first_bytes = Path(first["output_path"]).read_bytes()
    second_code, second = run_cli(monkeypatch, capsys, tmp_path, "extract1")
    assert second_code == 0
    assert second["output_path"] == first["output_path"]
    assert Path(first["output_path"]).read_bytes() == first_bytes
    seed(tmp_path, "extract2", data=data)
    third_code, third = run_cli(monkeypatch, capsys, tmp_path, "extract2")
    assert third_code == 0
    assert Path(third["output_path"]).exists()
    assert len(list(settings.silver_dir.rglob("*.parquet"))) == 2


@pytest.mark.parametrize("existing", [False, True], ids=["first-write", "rerun"])
@pytest.mark.parametrize("failure", ["write", "replace"])
def test_failed_parquet_publication(tmp_path: Path, monkeypatch, capsys, existing, failure) -> None:
    settings, _, _ = seed(tmp_path)
    path = settings.silver_dir / "source=open_meteo/dataset=forecast/location=iasi/extract1.parquet"
    original = None
    if existing:
        code, result = run_cli(monkeypatch, capsys, tmp_path, "extract1")
        assert code == 0 and Path(result["output_path"]) == path
        original = path.read_bytes()

    def fail_write(_table, temporary):
        assert temporary.parent == path.parent and temporary.suffix == ".tmp"
        temporary.write_bytes(b"PAR1\x00")
        raise OSError("injected write failure")

    def fail_replace(temporary, destination):
        assert temporary.parent == path.parent and temporary.suffix == ".tmp"
        assert destination == path
        assert pq.ParquetFile(temporary).read().num_rows == 3
        raise OSError("injected replace failure")

    with (
        patch("weather_pipeline.transformations.parquet.pq.write_table", side_effect=fail_write)
        if failure == "write"
        else patch("weather_pipeline.transformations.parquet.os.replace", side_effect=fail_replace)
    ):
        code, result = run_cli(monkeypatch, capsys, tmp_path, "extract1")
    assert code == 1
    assert f"injected {failure} failure" in result["errors"][0]
    if existing:
        assert path.read_bytes() == original
        assert pq.ParquetFile(path).read().num_rows == 3
    else:
        assert not list(settings.silver_dir.rglob("*.parquet"))
    assert not list(settings.silver_dir.rglob("*.tmp"))
