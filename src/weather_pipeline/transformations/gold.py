"""Offline daily aggregation of one validated Silver extraction."""

from __future__ import annotations

import math
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pyarrow as pa
import pyarrow.parquet as pq

from weather_pipeline.config import Settings
from weather_pipeline.transformations.parquet import (
    SILVER_SCHEMA,
    SilverValidationError,
    _find_manifest_record,
    _parse_datetime,
    _write_parquet_atomically,
)

GOLD_SCHEMA = pa.schema(
    [
        pa.field("source", pa.string(), nullable=False),
        pa.field("dataset", pa.string(), nullable=False),
        pa.field("location_id", pa.string(), nullable=False),
        pa.field("location_timezone", pa.string(), nullable=False),
        pa.field("run_id", pa.string(), nullable=False),
        pa.field("extraction_id", pa.string(), nullable=False),
        pa.field("bronze_checksum_sha256", pa.string(), nullable=False),
        pa.field("retrieved_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("forecast_issue_time_utc", pa.timestamp("us", tz="UTC")),
        pa.field("local_date", pa.date32(), nullable=False),
        pa.field("expected_hours", pa.int32(), nullable=False),
        pa.field("received_hours", pa.int32(), nullable=False),
        pa.field("coverage_fraction", pa.float64(), nullable=False),
        pa.field("is_partial", pa.bool_(), nullable=False),
        pa.field("temperature_valid_count", pa.int32(), nullable=False),
        pa.field("temperature_avg_c", pa.float64()),
        pa.field("temperature_min_c", pa.float64()),
        pa.field("temperature_max_c", pa.float64()),
        pa.field("heating_degree_days_c_day", pa.float64(), metadata={b"unit": "°C·day".encode()}),
        pa.field("cooling_degree_days_c_day", pa.float64(), metadata={b"unit": "°C·day".encode()}),
        pa.field("wind_valid_count", pa.int32(), nullable=False),
        pa.field("wind_avg_ms", pa.float64()),
        pa.field("wind_max_ms", pa.float64()),
        pa.field("windy_hour_count", pa.int32(), metadata={b"unit": b"hourly samples"}),
        pa.field(
            "direct_solar_irradiation_kwh_m2",
            pa.float64(),
            metadata={b"unit": b"kWh/m\xc2\xb2"},
        ),
        pa.field(
            "direct_radiation_covered_seconds",
            pa.int32(),
            nullable=False,
            metadata={b"unit": b"s"},
        ),
        pa.field("direct_radiation_coverage_fraction", pa.float64(), nullable=False),
    ]
)


class GoldValidationError(ValueError):
    """Silver data cannot safely be aggregated."""


@dataclass(frozen=True, slots=True)
class AggregateResult:
    extraction_id: str
    input_rows: int
    output_rows: int
    output_path: Path


def aggregate_extraction(settings: Settings, extraction_id: str) -> AggregateResult:
    """Validate one manifest-indexed Silver file and atomically write daily Gold."""

    try:
        record = _find_manifest_record(settings.manifest_path, extraction_id)
    except SilverValidationError as exc:
        raise GoldValidationError(str(exc)) from exc
    for key in ("api_provider", "dataset", "location_id", "run_id", "location_timezone"):
        if not isinstance(record.get(key), str) or not record[key]:
            raise GoldValidationError(f"invalid {key} in manifest")
    for key in ("api_provider", "dataset", "location_id"):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", record[key]):
            raise GoldValidationError(f"invalid {key} in manifest")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", extraction_id):
        raise GoldValidationError("invalid extraction ID")
    if record["api_provider"] != "open_meteo" or record["dataset"] not in (
        "forecast",
        "historical",
    ):
        raise GoldValidationError("unsupported source or dataset in manifest")
    try:
        timezone = ZoneInfo(record["location_timezone"])
        retrieved = _parse_datetime(record.get("retrieved_at_utc"), "retrieved_at_utc")
        issue = record.get("forecast_issue_time_utc")
        issue_time = (
            _parse_datetime(issue, "forecast_issue_time_utc") if issue is not None else None
        )
    except (ZoneInfoNotFoundError, SilverValidationError) as exc:
        raise GoldValidationError(f"invalid manifest provenance: {exc}") from exc
    relative = (
        Path(f"source={record['api_provider']}")
        / f"dataset={record['dataset']}"
        / f"location={record['location_id']}"
        / f"{extraction_id}.parquet"
    )
    silver_path = settings.silver_dir / relative
    if not silver_path.is_file():
        raise GoldValidationError(
            f"Silver file missing for extraction {extraction_id}; run "
            f"transform --extraction-id {extraction_id}"
        )
    try:
        table = pq.ParquetFile(silver_path).read()
    except (OSError, pa.ArrowException) as exc:
        raise GoldValidationError(f"cannot read Silver file for {extraction_id}: {exc}") from exc
    if not table.schema.equals(SILVER_SCHEMA, check_metadata=False):
        raise GoldValidationError(f"Silver schema mismatch for extraction {extraction_id}")
    if table.num_rows == 0:
        raise GoldValidationError(f"Silver file is empty for extraction {extraction_id}")

    expected = {
        "source": record["api_provider"],
        "dataset": record["dataset"],
        "location_id": record["location_id"],
        "location_timezone": record["location_timezone"],
        "run_id": record["run_id"],
        "extraction_id": extraction_id,
        "bronze_checksum_sha256": record.get("response_checksum_sha256"),
        "retrieved_at_utc": retrieved,
        "forecast_issue_time_utc": issue_time,
    }
    days: dict[date, list[dict[str, object]]] = defaultdict(list)
    radiation_by_interval_end: dict[datetime, float] = {}
    seen: set[datetime] = set()
    for row in table.to_pylist():
        if any(row[key] != value for key, value in expected.items()):
            raise GoldValidationError(f"Silver provenance mismatch for extraction {extraction_id}")
        valid_time = row["weather_valid_time_utc"]
        if valid_time is None or valid_time.utcoffset() != timedelta(0):
            raise GoldValidationError("Silver valid time is missing or not UTC")
        if valid_time.minute or valid_time.second or valid_time.microsecond:
            raise GoldValidationError("Silver valid time is not a whole UTC hour")
        if valid_time in seen:
            raise GoldValidationError("duplicate UTC valid hour in Silver")
        seen.add(valid_time)
        for metric in ("temperature_c", "wind_speed_ms", "direct_radiation_w_m2"):
            value = row[metric]
            if value is not None and not math.isfinite(value):
                raise GoldValidationError(f"non-finite {metric} in Silver")
        if row["direct_radiation_w_m2"] is not None:
            radiation_by_interval_end[valid_time] = row["direct_radiation_w_m2"]
        days[valid_time.astimezone(timezone).date()].append(row)

    output = []
    for local_date, rows in sorted(days.items()):
        start = datetime.combine(local_date, time.min, timezone).astimezone(UTC)
        end = datetime.combine(local_date + timedelta(days=1), time.min, timezone).astimezone(UTC)
        expected_hours = math.ceil(end.timestamp() / 3600) - math.ceil(start.timestamp() / 3600)
        received_hours = len(rows)
        if expected_hours <= 0 or received_hours > expected_hours:
            raise GoldValidationError(f"invalid hourly coverage on {local_date}")
        temperatures = [row["temperature_c"] for row in rows if row["temperature_c"] is not None]
        winds = [row["wind_speed_ms"] for row in rows if row["wind_speed_ms"] is not None]
        mean_temperature = sum(temperatures) / len(temperatures) if temperatures else None
        complete_temperature = len(temperatures) == expected_hours
        complete_wind = len(winds) == expected_hours
        day_seconds = int((end - start).total_seconds())
        covered_seconds = 0
        irradiation = 0.0
        interval_end = start.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        last_interval_end = end.replace(minute=0, second=0, microsecond=0)
        if last_interval_end < end:
            last_interval_end += timedelta(hours=1)
        while interval_end <= last_interval_end:
            radiation = radiation_by_interval_end.get(interval_end)
            if radiation is not None:
                overlap_start = max(start, interval_end - timedelta(hours=1))
                overlap_end = min(end, interval_end)
                overlap_seconds = max(0, int((overlap_end - overlap_start).total_seconds()))
                covered_seconds += overlap_seconds
                irradiation += radiation * overlap_seconds / 3_600_000
            interval_end += timedelta(hours=1)
        output.append(
            {
                **expected,
                "local_date": local_date,
                "expected_hours": expected_hours,
                "received_hours": received_hours,
                "coverage_fraction": received_hours / expected_hours,
                "is_partial": received_hours < expected_hours,
                "temperature_valid_count": len(temperatures),
                "temperature_avg_c": mean_temperature,
                "temperature_min_c": min(temperatures) if temperatures else None,
                "temperature_max_c": max(temperatures) if temperatures else None,
                "heating_degree_days_c_day": (
                    max(settings.heating_base_c - mean_temperature, 0.0)
                    if complete_temperature
                    else None
                ),
                "cooling_degree_days_c_day": (
                    max(mean_temperature - settings.cooling_base_c, 0.0)
                    if complete_temperature
                    else None
                ),
                "wind_valid_count": len(winds),
                "wind_avg_ms": sum(winds) / len(winds) if winds else None,
                "wind_max_ms": max(winds) if winds else None,
                "windy_hour_count": (
                    sum(wind >= settings.windy_threshold_ms for wind in winds)
                    if complete_wind
                    else None
                ),
                "direct_solar_irradiation_kwh_m2": (
                    irradiation if covered_seconds == day_seconds else None
                ),
                "direct_radiation_covered_seconds": covered_seconds,
                "direct_radiation_coverage_fraction": covered_seconds / day_seconds,
            }
        )
    destination = settings.gold_dir / relative
    schema = GOLD_SCHEMA.with_metadata(
        {
            key.encode(): str(getattr(settings, key)).encode()
            for key in ("heating_base_c", "cooling_base_c", "windy_threshold_ms")
        }
    )
    _write_parquet_atomically(destination, pa.Table.from_pylist(output, schema=schema))
    return AggregateResult(extraction_id, table.num_rows, len(output), destination)
