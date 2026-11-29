"""Offline, validated Bronze-to-Silver Parquet transformation."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from weather_pipeline.config import Settings

MEASUREMENTS = {
    "temperature_2m": ("temperature_c", "°C"),
    "wind_speed_10m": ("wind_speed_ms", "m/s"),
    "direct_radiation": ("direct_radiation_w_m2", "W/m²"),
}
SAFE_PART = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*\Z")

SILVER_SCHEMA = pa.schema(
    [
        pa.field("source", pa.string(), nullable=False),
        pa.field("dataset", pa.string(), nullable=False),
        pa.field("location_id", pa.string(), nullable=False),
        pa.field("location_timezone", pa.string(), nullable=False),
        pa.field("run_id", pa.string(), nullable=False),
        pa.field("extraction_id", pa.string(), nullable=False),
        pa.field("bronze_checksum_sha256", pa.string(), nullable=False),
        pa.field("retrieved_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("weather_valid_time_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("forecast_issue_time_utc", pa.timestamp("us", tz="UTC")),
        pa.field("temperature_c", pa.float64(), metadata={b"unit": "°C".encode()}),
        pa.field("wind_speed_ms", pa.float64(), metadata={b"unit": b"m/s"}),
        pa.field("direct_radiation_w_m2", pa.float64(), metadata={b"unit": "W/m²".encode()}),
    ]
)


class SilverValidationError(ValueError):
    """A Bronze extraction cannot safely become Silver data."""

    def __init__(self, message: str, input_rows: int = 0):
        super().__init__(message)
        self.input_rows = input_rows


@dataclass(frozen=True, slots=True)
class TransformResult:
    extraction_id: str
    input_rows: int
    output_rows: int
    output_path: Path
    warnings: dict[str, object]


def transform_extraction(settings: Settings, extraction_id: str) -> TransformResult:
    """Validate a manifest-indexed extraction and publish one Parquet file."""

    manifest = _find_manifest_record(settings.manifest_path, extraction_id)
    return transform_record(settings, manifest)


def transform_record(settings: Settings, manifest: dict[str, object]) -> TransformResult:
    """Transform a record already selected from the manifest."""

    extraction_id = str(manifest["extraction_id"])
    bronze_path = _bronze_path(settings, manifest)
    sidecar = _read_json_object(bronze_path.with_suffix(".metadata.json"), "metadata sidecar")
    _check_metadata(manifest, sidecar, extraction_id)

    try:
        body = bronze_path.read_bytes()
    except OSError as exc:
        raise SilverValidationError(f"cannot read Bronze payload: {exc}") from exc
    checksum = hashlib.sha256(body).hexdigest()
    if checksum != manifest["response_checksum_sha256"]:
        raise SilverValidationError("Bronze payload SHA-256 checksum does not match metadata")
    try:
        payload = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SilverValidationError(f"Bronze payload is not valid JSON: {exc}") from exc

    dataframe, warnings = _validate_and_frame(payload, manifest)
    destination = (
        settings.silver_dir
        / f"source={manifest['api_provider']}"
        / f"dataset={manifest['dataset']}"
        / f"location={manifest['location_id']}"
        / f"{extraction_id}.parquet"
    )
    table = pa.Table.from_pandas(dataframe, schema=SILVER_SCHEMA, preserve_index=False)
    _write_parquet_atomically(destination, table)
    return TransformResult(extraction_id, len(dataframe), len(dataframe), destination, warnings)


def _find_manifest_record(path: Path, extraction_id: str) -> dict[str, object]:
    matches = [
        record for record in read_manifest(path) if record.get("extraction_id") == extraction_id
    ]
    if not matches:
        raise SilverValidationError(
            f"No successful manifest record found for extraction {extraction_id}"
        )
    if len(matches) != 1:
        raise SilverValidationError(f"duplicate manifest records for extraction {extraction_id}")
    record = matches[0]
    if record.get("status") != "SUCCESS":
        raise SilverValidationError(
            f"extraction {extraction_id} has manifest status {record.get('status')!r}"
        )
    return record


def read_manifest(path: Path) -> list[dict[str, object]]:
    """Read and validate the complete local manifest once."""

    records = []
    try:
        with path.open(encoding="utf-8") as handle:
            for line_number, line in enumerate(handle, 1):
                try:
                    record = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise SilverValidationError(
                        f"invalid manifest JSON at line {line_number}"
                    ) from exc
                if not isinstance(record, dict):
                    raise SilverValidationError(f"invalid manifest record at line {line_number}")
                records.append(record)
    except FileNotFoundError:
        pass
    except (OSError, UnicodeDecodeError) as exc:
        raise SilverValidationError(f"cannot read Bronze manifest: {exc}") from exc
    return records


def _bronze_path(settings: Settings, metadata: dict[str, object]) -> Path:
    raw_path = metadata.get("bronze_file_path")
    if not isinstance(raw_path, str) or not raw_path:
        raise SilverValidationError("manifest is missing bronze_file_path")
    path = Path(raw_path)
    if not path.is_absolute():
        path = settings.project_root / path
    path = path.resolve()
    if not path.is_relative_to(settings.bronze_dir.resolve()):
        raise SilverValidationError("Bronze path lies outside the configured Bronze directory")
    if path.suffix != ".json" or path.name != f"{metadata['extraction_id']}.json":
        raise SilverValidationError("Bronze path does not match the extraction ID")
    parts = path.relative_to(settings.bronze_dir.resolve()).parts
    expected_prefix = (
        f"source={metadata.get('api_provider')}",
        f"dataset={metadata.get('dataset')}",
        f"location={metadata.get('location_id')}",
    )
    if (
        len(parts) != 5
        or parts[:3] != expected_prefix
        or not parts[3].startswith("ingestion_date=")
    ):
        raise SilverValidationError("Bronze path does not match metadata provenance")
    return path


def _read_json_object(path: Path, label: str) -> dict[str, object]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SilverValidationError(f"cannot read {label} at {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise SilverValidationError(f"{label} must be a JSON object")
    return value


def _check_metadata(
    manifest: dict[str, object], sidecar: dict[str, object], extraction_id: str
) -> None:
    required = (
        "run_id",
        "extraction_id",
        "api_provider",
        "dataset",
        "location_id",
        "location_timezone",
        "retrieved_at_utc",
        "valid_time_encoding",
        "response_checksum_sha256",
        "bronze_file_path",
        "response_units",
        "status",
        "forecast_issue_time_utc",
    )
    for field in required:
        if field not in manifest or field not in sidecar or manifest[field] != sidecar[field]:
            raise SilverValidationError(f"manifest and sidecar disagree on {field}")
    if manifest["extraction_id"] != extraction_id or manifest["status"] != "SUCCESS":
        raise SilverValidationError("metadata extraction identity or status is invalid")
    for field in ("run_id", "extraction_id", "location_id"):
        value = manifest[field]
        if not isinstance(value, str) or not SAFE_PART.fullmatch(value):
            raise SilverValidationError(f"invalid {field} in extraction metadata")
    if manifest["api_provider"] != "open_meteo":
        raise SilverValidationError("unsupported Bronze source")
    if manifest["dataset"] not in ("forecast", "historical"):
        raise SilverValidationError("unsupported Bronze dataset")
    if manifest["valid_time_encoding"] != "unix_seconds_utc":
        raise SilverValidationError("unsupported weather valid-time encoding")
    if not isinstance(manifest["response_checksum_sha256"], str) or not re.fullmatch(
        r"[0-9a-f]{64}", manifest["response_checksum_sha256"]
    ):
        raise SilverValidationError("invalid Bronze SHA-256 checksum in metadata")
    timezone = manifest["location_timezone"]
    try:
        if not isinstance(timezone, str):
            raise TypeError
        ZoneInfo(timezone)
    except (TypeError, ZoneInfoNotFoundError) as exc:
        raise SilverValidationError("invalid location timezone in metadata") from exc
    _parse_datetime(manifest["retrieved_at_utc"], "retrieved_at_utc")
    if manifest["forecast_issue_time_utc"] is not None:
        _parse_datetime(manifest["forecast_issue_time_utc"], "forecast_issue_time_utc")


def _parse_datetime(value: object, field: str) -> datetime:
    if not isinstance(value, str):
        raise SilverValidationError(f"{field} must be a timezone-aware ISO timestamp")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise SilverValidationError(f"{field} is not a valid ISO timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise SilverValidationError(f"{field} must include a timezone offset")
    return parsed.astimezone(UTC)


def _validate_and_frame(
    payload: object, metadata: dict[str, object]
) -> tuple[pd.DataFrame, dict[str, object]]:
    if not isinstance(payload, dict):
        raise SilverValidationError("Bronze payload must be a JSON object")
    hourly = payload.get("hourly")
    if not isinstance(hourly, dict):
        raise SilverValidationError("Bronze payload is missing an hourly object")
    names = ("time", *MEASUREMENTS)
    for name in names:
        if name not in hourly:
            raise SilverValidationError(f"missing required hourly array: {name}")
        if not isinstance(hourly[name], list):
            raise SilverValidationError(f"hourly {name} must be an array")
    count = len(hourly["time"])
    if count == 0:
        raise SilverValidationError("hourly series is empty")
    if any(len(hourly[name]) != count for name in names):
        raise SilverValidationError("hourly arrays have inconsistent lengths", count)
    units = payload.get("hourly_units")
    if not isinstance(units, dict) or not isinstance(metadata["response_units"], dict):
        raise SilverValidationError("hourly units are missing or invalid", count)
    for name, (_, unit) in MEASUREMENTS.items():
        if units.get(name) != unit or metadata["response_units"].get(name) != unit:
            raise SilverValidationError(f"unit mismatch for {name}: expected {unit}", count)

    seconds = hourly["time"]
    for index, value in enumerate(seconds):
        if type(value) is not int or value % 3600 != 0:
            raise SilverValidationError(f"invalid UTC hourly timestamp at row {index}", count)
        try:
            datetime.fromtimestamp(value, UTC)
        except (OverflowError, OSError, ValueError) as exc:
            raise SilverValidationError(
                f"invalid UTC hourly timestamp at row {index}", count
            ) from exc
    if len(set(seconds)) != count:
        raise SilverValidationError("duplicate weather valid hours within extraction", count)

    columns: dict[str, object] = {}
    null_counts: dict[str, int] = {}
    for name, (column, _) in MEASUREMENTS.items():
        values = hourly[name]
        for index, value in enumerate(values):
            if value is None:
                continue
            try:
                valid = type(value) in (int, float) and math.isfinite(float(value))
            except (OverflowError, ValueError):
                valid = False
            if not valid:
                raise SilverValidationError(
                    f"invalid numeric value in {name} at row {index}", count
                )
        columns[column] = values
        null_counts[column] = sum(value is None for value in values)

    ordered = sorted(seconds)
    gap_count = sum(
        (right - left) // 3600 - 1 for left, right in zip(ordered, ordered[1:], strict=False)
    )
    frame = pd.DataFrame(columns)
    try:
        valid_times = pd.to_datetime(seconds, unit="s", utc=True)
    except (OverflowError, ValueError, TypeError) as exc:
        raise SilverValidationError(
            "weather valid timestamp is outside the supported range", count
        ) from exc
    frame.insert(0, "weather_valid_time_utc", valid_times)
    frame = frame.sort_values("weather_valid_time_utc", kind="stable").reset_index(drop=True)
    frame.insert(
        0,
        "forecast_issue_time_utc",
        (
            _parse_datetime(metadata["forecast_issue_time_utc"], "forecast_issue_time_utc")
            if metadata["forecast_issue_time_utc"] is not None
            else None
        ),
    )
    frame.insert(
        0, "retrieved_at_utc", _parse_datetime(metadata["retrieved_at_utc"], "retrieved_at_utc")
    )
    for column, value in reversed(
        (
            ("source", metadata["api_provider"]),
            ("dataset", metadata["dataset"]),
            ("location_id", metadata["location_id"]),
            ("location_timezone", metadata["location_timezone"]),
            ("run_id", metadata["run_id"]),
            ("extraction_id", metadata["extraction_id"]),
            ("bronze_checksum_sha256", metadata["response_checksum_sha256"]),
        )
    ):
        frame.insert(0, column, value)
    return frame, {"missing_interior_hours": gap_count, "null_measurements": null_counts}


def _write_parquet_atomically(path: Path, table: pa.Table) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=path.parent, prefix=f".{path.name}.", suffix=".tmp", delete=False
        ) as handle:
            temporary = Path(handle.name)
        pq.write_table(table, temporary)
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
