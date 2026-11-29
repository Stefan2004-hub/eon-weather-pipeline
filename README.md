# E.ON Energy Weather Intelligence Pipeline

A local Python weather pipeline for grid-load forecasting and renewable-generation planning. It retrieves immutable, multi-location Open-Meteo Bronze data and supports a report-producing CSV workflow and an offline, extraction-specific Parquet workflow.

## Pipeline flow

```text
Open-Meteo forecast (all configured locations)
  -> Bronze: immutable raw JSON + per-extraction metadata
  -> Silver: location-partitioned weather_cleaned.csv
  -> Gold: location-partitioned weather_daily_summary.csv
  -> Delivery: location-partitioned analyst_report.md

Offline workflow (forecast or historical, selected extraction)
  -> Bronze: manifest-indexed raw JSON
  -> Silver: <extraction-id>.parquet
  -> Gold: <extraction-id>.parquet
```

In the `run` workflow, Silver removes rows missing a timestamp, temperature, wind speed, or radiation. Its Gold CSV groups UTC timestamps by date and reports daily average temperature, maximum wind speed, and summed direct radiation.

The offline `transform` and `aggregate` commands write validated, typed Silver and Gold Parquet for individual extractions. Gold Parquet uses the configured location's local calendar day and includes coverage and energy-planning indicators. These commands do not produce an analyst report or change the CSV outputs used by `run`.

## Setup and execution

Requires Python 3.12+ and [uv](https://docs.astral.sh/uv/).

```bash
uv sync --all-groups
cp .env.example .env
uv run weather-pipeline run
```

Use `uv run weather-pipeline --help` to see available commands. `uv run python main.py` remains available as a compatibility entry point.

For offline processing, run `ingest`, copy the `run_id` from its completion log, then transform every successful extraction in that run. Choose an `extraction_id` from the transform output to create its daily Gold Parquet:

```bash
uv run weather-pipeline ingest
uv run weather-pipeline transform --run-id <run-id>
uv run weather-pipeline aggregate --extraction-id <extraction-id>
```

`aggregate` currently accepts one extraction ID at a time. Repeat it for each successful extraction you want to aggregate.

## Production-style ingestion

The default `run` command uses the production ingestion engine for every configured location. It continues processing successful locations after isolated ingestion failures and returns a non-zero exit code for a partial or failed run. `ingest` remains available when only raw Bronze extraction is wanted.

```bash
# Forecasts for every configured location.
uv run weather-pipeline ingest

# A selected forecast location and horizon.
uv run weather-pipeline ingest --location iasi --forecast-days 10

# Historical modeled/reanalysis data for selected locations.
uv run weather-pipeline ingest --dataset historical --location bucharest \
  --start-date 2026-09-01 --end-date 2026-09-30
```

Configured locations live in `config/locations.yaml`: Iași, Bucharest, Cluj-Napoca, Timișoara, and Constanța. Omit `--location` to process all five. Historical requests require inclusive dates between 1940-01-01 and today. They are modeled/reanalysis data, not station observations.

Each successful request preserves the raw provider JSON under a unique path such as:

```text
data/bronze/source=open_meteo/dataset=forecast/location=iasi/
  ingestion_date=2026-10-12/<extraction-id>.json
```

`data/bronze/manifest.jsonl` records every successful or failed attempt, including the request, retrieval time, total duration, attempt count, response checksum, HTTP status when available, units, and Bronze file path. Each successful payload has an adjacent atomic metadata record for recovery if the manifest index cannot be written. A manifest-index failure is reported as `FAILED_UNTRACEABLE` and is never silently treated as success. The completion log includes the run ID and each failed location's status. Offline replay can report only failures recorded in the manifest; `FAILED_UNTRACEABLE` cannot be replayed from its run ID.

Weather valid times are requested as Unix seconds in UTC. The configured IANA location timezone is retained as provenance for later local-day aggregation. Forecast issue time is recorded as unavailable because this Open-Meteo integration does not expose a dependable issue timestamp.

## Offline Bronze to Silver Parquet

Choose an extraction ID from a `SUCCESS` record in `data/bronze/manifest.jsonl`, then run:

```bash
uv run weather-pipeline transform --extraction-id <extraction-id>
```

For example, if the manifest contains `"extraction_id":"abc123"`, run `uv run weather-pipeline transform --extraction-id abc123`. This command reads only local Bronze files and makes no Open-Meteo request. The manifest is authoritative: an ID absent from it cannot be transformed, even if a Bronze payload and sidecar exist. The command prints one JSON result with the outcome, row counts, output path, warnings, and errors. Failures return a nonzero exit code.

Output is written to `data/silver/source=open_meteo/dataset=<forecast|historical>/location=<location-id>/<extraction-id>.parquet`, or under the configured Silver directory. Rerunning the same extraction replaces that file atomically; a different forecast extraction retains its own file even when valid hours overlap. Bronze remains read-only.

| Silver column | Arrow type | Nullable | Meaning |
| --- | --- | --- | --- |
| `source`, `dataset`, `location_id`, `location_timezone` | string | No | Source and location provenance |
| `run_id`, `extraction_id`, `bronze_checksum_sha256` | string | No | Lineage to the manifest and original Bronze bytes |
| `retrieved_at_utc`, `weather_valid_time_utc` | timestamp[us, UTC] | No | Retrieval and weather valid times |
| `forecast_issue_time_utc` | timestamp[us, UTC] | Yes | Issue time if valid metadata supplies it; distinct from retrieval time |
| `temperature_c` | float64 | Yes | Temperature, °C |
| `wind_speed_ms` | float64 | Yes | Wind speed, m/s |
| `direct_radiation_w_m2` | float64 | Yes | Direct radiation, W/m² |

Measurement units are also stored in the corresponding Arrow field metadata. Forecast row identity is source, location, valid time, and extraction ID. Historical valid hours must be unique by source, location, and valid time within an extraction; overlapping historical extractions can contain the same logical hour and are not reconciled in this slice.

The command verifies the manifest, sidecar, and Bronze checksum; validates arrays, units, timestamps, numeric values, and duplicate hours; then sorts rows by UTC valid time. Null measurements remain null. It reports missing whole hours **between** the first and last timestamps and counts null measurements as warnings, without filling them. Missing hours at the request window boundaries are not detected. Invalid input produces no new Parquet file.

`transform --run-id <run-id>` reads the manifest once and processes every `SUCCESS` extraction for that run. It prints one JSON line per entry with `extraction_id` and `location_id`, including `SKIPPED` for manifest-recorded ingestion failures, followed by a JSON summary with eligible, succeeded, failed, and skipped counts. An individual Silver failure does not stop other entries. Duplicate extraction IDs anywhere in the manifest stop the batch before it publishes files. The exit code is zero only when at least one extraction was eligible and all eligible transforms succeeded. `--run-id` and `--extraction-id` are required alternatives; the single-ID JSON output is unchanged.

## Offline Silver to daily Gold Parquet

After transforming an extraction, aggregate it without network access:

```bash
uv run weather-pipeline aggregate --extraction-id <extraction-id>
```

Gold is stored at `data/gold/source=open_meteo/dataset=<forecast|historical>/location=<location-id>/<extraction-id>.parquet`. Each extraction has its own file, so overlapping forecasts remain separate. A rerun replaces that file atomically. If Silver is missing, the error includes the exact `transform --extraction-id <extraction-id>` command. Gold validates the Silver schema, manifest lineage, UTC hour uniqueness, and metric finiteness before writing.

| Gold column | Arrow type | Meaning |
| --- | --- | --- |
| `source`, `dataset`, `location_id`, `location_timezone`, `run_id`, `extraction_id`, `bronze_checksum_sha256` | non-null string | Extraction lineage |
| `retrieved_at_utc`, `forecast_issue_time_utc` | timestamp[us, UTC] | Retrieval time and nullable forecast issue time |
| `local_date` | date32 | Date in the location timezone |
| `expected_hours`, `received_hours` | non-null int32 | Whole UTC hours in the full local day, and distinct hours present in Silver |
| `coverage_fraction`, `is_partial` | non-null float64, bool | Received divided by expected; true when received is below expected |
| `temperature_valid_count`, `wind_valid_count` | non-null int32 | Non-null samples for each metric |
| `temperature_avg_c`, `temperature_min_c`, `temperature_max_c` | nullable float64 | Temperature statistics, °C |
| `heating_degree_days_c_day`, `cooling_degree_days_c_day` | nullable float64 | Heating and cooling degree days, °C·day |
| `wind_avg_ms`, `wind_max_ms` | nullable float64 | Wind statistics, m/s |
| `windy_hour_count` | nullable int32 | Wind speeds at or above the threshold, hourly samples |
| `direct_solar_irradiation_kwh_m2` | nullable float64 | Complete-day direct irradiation on a horizontal plane, kWh/m² |
| `direct_radiation_covered_seconds` | non-null int32 | Seconds covered by non-null direct-radiation intervals, s |
| `direct_radiation_coverage_fraction` | non-null float64 | Covered seconds divided by actual local-day duration |

`expected_hours` counts whole-hour UTC timestamps from one local midnight up to the next, so Bucharest daylight-saving days have 23 or 25 hours. Received hours count rows even when measurements are null; each metric uses its own non-null count and returns null statistics if no valid sample exists. Gold writes a row only for a local date with at least one received hour. Wholly absent dates have no row, and edge dates use full-day expected hours.

Heating degree days are `max(heating_base_c − daily mean temperature, 0)`; cooling degree days are `max(daily mean temperature − cooling_base_c, 0)`. Defaults are 18 °C and 22 °C. Each complete local calendar day contributes one °C·day value regardless of whether daylight saving makes it 23, 24, or 25 hours long. Both values are null unless `temperature_valid_count == expected_hours`; a complete day can yield `0.0` for either or both. Windy hours count hourly wind speeds **greater than or equal to** the default 10 m/s threshold. The count is null unless `wind_valid_count == expected_hours`; a complete day can yield zero. Temperature and wind completeness are independent. These indicators are configurable weather proxies for energy planning, not measured energy production.

The effective bases and threshold are stored in Gold schema metadata under `heating_base_c`, `cooling_base_c`, and `windy_threshold_ms`. Set the corresponding environment variables or `.env` entries to override them. Reaggregating an extraction from its existing Silver file replaces Gold at the same path, including older Gold files, with these columns and metadata for the current settings.

For both the [Open-Meteo Forecast API](https://open-meteo.com/en/docs) and [Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api), `direct_radiation` is the mean direct solar radiation on a horizontal plane over the **preceding hour**. A value at UTC time `t` therefore covers `[t − 1 hour, t)`. Gold converts each overlap with a local day using `radiation W/m² × overlap seconds ÷ 3,600,000`; a full hour at 500 W/m² contributes 0.5 kWh/m². When local midnight splits a UTC hour, the hourly mean is assumed uniform within that hour and allocated in proportion to each day's overlap. A reading ending exactly at midnight belongs to the preceding day.

Gold reports an irradiation total only when non-null intervals cover the entire local day, measured between successive local midnights in UTC. Zero radiation is valid coverage and can produce a `0.0` total. Missing timestamps or null radiation reduce `direct_radiation_coverage_fraction` and make the total null. Weather coverage and `is_partial` retain their separate timestamp-based meaning: an extraction can contain every weather timestamp for a day but lack the next-midnight radiation reading needed to complete its final hour. Radiation from an adjacent timestamp may complete an existing Gold date, but it never creates a date without a weather timestamp.

## Configuration

Configuration is read from environment variables or an optional `.env` file. Copy `.env.example` and adjust it locally; never commit `.env`.

| Variable | Default | Purpose |
| --- | --- | --- |
| `WEATHER_PIPELINE_API_BASE_URL` | Open-Meteo forecast URL | Forecast endpoint |
| `WEATHER_PIPELINE_ARCHIVE_API_BASE_URL` | Open-Meteo archive URL | Historical endpoint |
| `WEATHER_PIPELINE_LOCATIONS_FILE` | `config/locations.yaml` | Multi-location catalogue |
| `WEATHER_PIPELINE_PROJECT_ROOT` | Repository root | Base directory for relative configuration and output paths |
| `WEATHER_PIPELINE_MANIFEST_PATH` | `data/bronze/manifest.jsonl` | Append-only extraction metadata |
| `WEATHER_PIPELINE_CONNECT_TIMEOUT_SECONDS` / `READ_TIMEOUT_SECONDS` | `5` / `30` | HTTP timeout values |
| `WEATHER_PIPELINE_MAX_RETRIES` | `3` | Retries for transient request failures |
| `WEATHER_PIPELINE_RETRY_BACKOFF_SECONDS` | `1` | Initial exponential-backoff delay |
| `WEATHER_PIPELINE_MAX_RETRY_AFTER_SECONDS` | `300` | Maximum provider-directed wait; longer rate limits fail explicitly rather than being retried early |
| `WEATHER_PIPELINE_FORECAST_DAYS` | `7` | Default forecast horizon, 1–16 days |
| `WEATHER_PIPELINE_LATITUDE` / `LONGITUDE` | Iași coordinates | Legacy single-location settings; multi-location ingestion uses `config/locations.yaml` |
| `WEATHER_PIPELINE_TIMEZONE` | `GMT` | Legacy setting; ingestion requests UTC (`GMT`) and uses each configured location's timezone for provenance |
| `WEATHER_PIPELINE_BRONZE_DIR` | `data/bronze` | Raw JSON output directory |
| `WEATHER_PIPELINE_SILVER_DIR` | `data/silver` | Clean CSV and offline Parquet output directory |
| `WEATHER_PIPELINE_GOLD_DIR` | `data/gold` | Daily summary output directory |
| `WEATHER_PIPELINE_HEATING_BASE_C` | `18` | Heating degree-day base, °C; finite value |
| `WEATHER_PIPELINE_COOLING_BASE_C` | `22` | Cooling degree-day base, °C; finite value |
| `WEATHER_PIPELINE_WINDY_THRESHOLD_MS` | `10` | Inclusive windy-hour threshold, m/s; finite and nonnegative, including zero |
| `WEATHER_PIPELINE_REPORT_PATH` | `data/analyst_report.md` | Markdown report location |
| `WEATHER_PIPELINE_LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, or `ERROR` |

Relative output paths resolve from the project root, so the CLI can be invoked from another working directory. Bronze payloads and their sidecar metadata are immutable. Silver, Gold, and reports are partitioned by source, dataset, and location.

## Development

```bash
uv run pytest
uv run ruff check .
uv run ruff format --check .
```

Tests mock Open-Meteo responses and never require internet access.
