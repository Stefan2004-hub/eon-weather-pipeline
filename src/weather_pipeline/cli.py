"""Command-line interface for the local weather pipeline."""

from __future__ import annotations

import argparse
import json
import logging
from collections.abc import Sequence
from datetime import date
from uuid import uuid4

from pydantic import ValidationError

from weather_pipeline.config import Settings
from weather_pipeline.ingestion import run_ingestion
from weather_pipeline.ingestion.locations import LocationConfigurationError, load_locations
from weather_pipeline.ingestion.service import IngestionValidationError
from weather_pipeline.logging import configure_logging, get_logger
from weather_pipeline.orchestration import run_pipeline
from weather_pipeline.transformations.gold import aggregate_extraction
from weather_pipeline.transformations.parquet import (
    SilverValidationError,
    read_manifest,
    transform_extraction,
    transform_record,
)


def build_parser() -> argparse.ArgumentParser:
    """Build the public command-line parser."""

    parser = argparse.ArgumentParser(description="Run the E.ON weather intelligence pipeline.")
    subcommands = parser.add_subparsers(dest="command", required=True)
    subcommands.add_parser("run", help="Run Bronze, Silver, Gold, and reporting stages.")
    ingest_parser = subcommands.add_parser(
        "ingest", help="Extract immutable raw forecast or historical Bronze data."
    )
    ingest_parser.add_argument("--dataset", choices=("forecast", "historical"), default="forecast")
    ingest_parser.add_argument(
        "--location",
        action="append",
        dest="location_ids",
        metavar="ID",
        help="Location ID; repeatable.",
    )
    ingest_parser.add_argument("--start-date", type=_parse_date, metavar="YYYY-MM-DD")
    ingest_parser.add_argument("--end-date", type=_parse_date, metavar="YYYY-MM-DD")
    ingest_parser.add_argument("--forecast-days", type=int, metavar="DAYS")
    transform_parser = subcommands.add_parser(
        "transform", help="Validate Bronze extractions and write Silver Parquet."
    )
    selector = transform_parser.add_mutually_exclusive_group(required=True)
    selector.add_argument("--extraction-id", metavar="ID")
    selector.add_argument("--run-id", metavar="RUN_ID")
    aggregate_parser = subcommands.add_parser(
        "aggregate", help="Aggregate one Silver extraction into daily Gold Parquet."
    )
    aggregate_parser.add_argument("--extraction-id", required=True, metavar="ID")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI and return a shell-compatible process exit code."""

    parser = build_parser()
    arguments = parser.parse_args(argv)
    try:
        settings = Settings()
    except ValidationError as exc:
        logging.basicConfig(level=logging.ERROR, format="%(levelname)s %(message)s")
        logging.getLogger(__name__).error("invalid configuration: %s", exc)
        return 2
    if arguments.command == "run":
        try:
            artifacts = run_pipeline(settings)
        except Exception:
            return 1
        return 0 if artifacts.ingestion.status == "COMPLETED" else 1
    if arguments.command == "ingest":
        return _run_ingest(settings, arguments)
    if arguments.command == "transform":
        if arguments.run_id is not None:
            return _run_transform_batch(settings, arguments.run_id)
        return _run_transform(settings, arguments.extraction_id)
    if arguments.command == "aggregate":
        return _run_aggregate(settings, arguments.extraction_id)
    parser.error(f"unsupported command: {arguments.command}")
    return 2


def _run_transform(settings: Settings, extraction_id: str) -> int:
    """Render one machine-readable outcome for an offline transformation."""

    try:
        result = transform_extraction(settings, extraction_id)
    except SilverValidationError as exc:
        print(
            json.dumps(
                {
                    "extraction_id": extraction_id,
                    "outcome": "FAILED",
                    "input_rows": exc.input_rows,
                    "output_rows": 0,
                    "output_path": None,
                    "warnings": {},
                    "errors": [str(exc)],
                }
            )
        )
        return 1
    except Exception as exc:
        print(
            json.dumps(
                {
                    "extraction_id": extraction_id,
                    "outcome": "FAILED",
                    "input_rows": 0,
                    "output_rows": 0,
                    "output_path": None,
                    "warnings": {},
                    "errors": [f"Silver Parquet write or processing failed: {exc}"],
                }
            )
        )
        return 1
    print(
        json.dumps(
            {
                "extraction_id": result.extraction_id,
                "outcome": "SUCCESS",
                "input_rows": result.input_rows,
                "output_rows": result.output_rows,
                "output_path": str(result.output_path),
                "warnings": result.warnings,
                "errors": [],
            }
        )
    )
    return 0


def _run_transform_batch(settings: Settings, run_id: str) -> int:
    """Transform eligible entries from one run, keeping failures independent."""

    try:
        records = read_manifest(settings.manifest_path)
        ids: set[str] = set()
        for record in records:
            extraction_id = record.get("extraction_id")
            if not isinstance(extraction_id, str) or not extraction_id:
                raise SilverValidationError("manifest record is missing extraction_id")
            if extraction_id in ids:
                raise SilverValidationError(
                    f"duplicate manifest records for extraction {extraction_id}"
                )
            ids.add(extraction_id)
        selected = [record for record in records if record.get("run_id") == run_id]
        if not selected:
            raise SilverValidationError(f"no manifest records for run {run_id}")
    except SilverValidationError as exc:
        print(json.dumps({"run_id": run_id, "outcome": "FAILED", "errors": [str(exc)]}))
        return 1

    succeeded = failed = skipped = eligible = 0
    for record in selected:
        extraction_id = record["extraction_id"]
        if record.get("status") != "SUCCESS":
            skipped += 1
            print(
                json.dumps(
                    {
                        "run_id": run_id,
                        "extraction_id": extraction_id,
                        "location_id": record.get("location_id"),
                        "outcome": "SKIPPED",
                        "ingestion_status": record.get("status"),
                        "errors": [record.get("error", "ingestion did not succeed")],
                    }
                )
            )
            continue
        eligible += 1
        try:
            result = transform_record(settings, record)
            succeeded += 1
            entry = {
                "run_id": run_id,
                "extraction_id": extraction_id,
                "location_id": record.get("location_id"),
                "outcome": "SUCCESS",
                "input_rows": result.input_rows,
                "output_rows": result.output_rows,
                "output_path": str(result.output_path),
                "warnings": result.warnings,
                "errors": [],
            }
        except Exception as exc:
            failed += 1
            entry = {
                "run_id": run_id,
                "extraction_id": extraction_id,
                "location_id": record.get("location_id"),
                "outcome": "FAILED",
                "input_rows": exc.input_rows if isinstance(exc, SilverValidationError) else 0,
                "output_rows": 0,
                "output_path": None,
                "warnings": {},
                "errors": [str(exc)],
            }
        print(json.dumps(entry))
    print(
        json.dumps(
            {
                "run_id": run_id,
                "outcome": "SUCCESS" if eligible and not failed else "FAILED",
                "summary": {
                    "eligible": eligible,
                    "succeeded": succeeded,
                    "failed": failed,
                    "skipped": skipped,
                },
            }
        )
    )
    return 0 if eligible and not failed else 1


def _run_aggregate(settings: Settings, extraction_id: str) -> int:
    try:
        result = aggregate_extraction(settings, extraction_id)
    except Exception as exc:
        print(
            json.dumps({"extraction_id": extraction_id, "outcome": "FAILED", "errors": [str(exc)]})
        )
        return 1
    print(
        json.dumps(
            {
                "extraction_id": extraction_id,
                "outcome": "SUCCESS",
                "input_rows": result.input_rows,
                "output_rows": result.output_rows,
                "output_path": str(result.output_path),
                "errors": [],
            }
        )
    )
    return 0


def _run_ingest(settings: Settings, arguments: argparse.Namespace) -> int:
    """Run the Phase 2 raw-ingestion command and render its concise outcome."""

    try:
        locations = load_locations(settings.locations_file)
        if arguments.location_ids:
            requested_ids = set(arguments.location_ids)
            known_ids = {location.id for location in locations}
            unknown_ids = requested_ids - known_ids
            if unknown_ids:
                raise IngestionValidationError(
                    f"unknown location IDs: {', '.join(sorted(unknown_ids))}"
                )
            locations = tuple(location for location in locations if location.id in requested_ids)
        configure_logging(settings.log_level)
        logger = get_logger(__name__, uuid4().hex)
        summary = run_ingestion(
            settings,
            locations,
            dataset=arguments.dataset,
            forecast_days=(settings.forecast_days if arguments.dataset == "forecast" else None)
            if arguments.forecast_days is None
            else arguments.forecast_days,
            start_date=arguments.start_date,
            end_date=arguments.end_date,
            logger=logger,
        )
    except (IngestionValidationError, LocationConfigurationError) as exc:
        logging.basicConfig(level=logging.ERROR, format="%(levelname)s %(message)s")
        logging.getLogger(__name__).error("invalid ingestion request: %s", exc)
        return 2
    except Exception:
        logging.getLogger(__name__).exception("ingestion setup failed")
        return 1

    failed_locations = [
        f"{result.location_id}: {result.status}"
        for result in summary.results
        if result.status != "SUCCESS"
    ]
    logging.getLogger(__name__).info(
        "ingestion %s: run_id=%s, %s succeeded, %s failed%s",
        summary.status,
        summary.run_id,
        summary.successful_count,
        summary.failed_count,
        f" (failed: {', '.join(failed_locations)})" if failed_locations else "",
    )
    return 0 if summary.status == "COMPLETED" else 1


def _parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must use YYYY-MM-DD") from exc


if __name__ == "__main__":
    raise SystemExit(main())
