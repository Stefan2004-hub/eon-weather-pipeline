from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from weather_pipeline.config import Settings


def test_settings_resolve_output_paths_from_project_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("BRONZE_DIR", "SILVER_DIR", "GOLD_DIR", "REPORT_PATH", "TIMEZONE"):
        monkeypatch.delenv(f"WEATHER_PIPELINE_{name}", raising=False)
    settings = Settings(project_root=tmp_path, _env_file=None)

    assert settings.bronze_dir == tmp_path / "data/bronze"
    assert settings.silver_dir == tmp_path / "data/silver"
    assert settings.gold_dir == tmp_path / "data/gold"
    assert settings.report_path == tmp_path / "data/analyst_report.md"
    assert settings.timezone == "GMT"
    assert (settings.heating_base_c, settings.cooling_base_c, settings.windy_threshold_ms) == (
        18,
        22,
        10,
    )


def test_settings_accept_environment_overrides(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("WEATHER_PIPELINE_PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("WEATHER_PIPELINE_LATITUDE", "44.4268")
    monkeypatch.setenv("WEATHER_PIPELINE_LOG_LEVEL", "debug")
    monkeypatch.setenv("WEATHER_PIPELINE_HEATING_BASE_C", "16.5")
    monkeypatch.setenv("WEATHER_PIPELINE_COOLING_BASE_C", "24.5")
    monkeypatch.setenv("WEATHER_PIPELINE_WINDY_THRESHOLD_MS", "0")

    settings = Settings()

    assert settings.latitude == 44.4268
    assert settings.log_level == "DEBUG"
    assert settings.bronze_dir == tmp_path / "data/bronze"
    assert (settings.heating_base_c, settings.cooling_base_c, settings.windy_threshold_ms) == (
        16.5,
        24.5,
        0,
    )


def test_settings_load_dotenv_file_and_resolve_relative_paths(tmp_path: Path) -> None:
    dotenv_file = tmp_path / ".env"
    dotenv_file.write_text(
        "\n".join(
            [
                "WEATHER_PIPELINE_LATITUDE=44.4268",
                "WEATHER_PIPELINE_LONGITUDE=26.1025",
                "WEATHER_PIPELINE_TIMEZONE=Europe/Bucharest",
                "WEATHER_PIPELINE_BRONZE_DIR=output/bronze",
                "WEATHER_PIPELINE_LOG_LEVEL=debug",
            ]
        ),
        encoding="utf-8",
    )

    settings = Settings(project_root=tmp_path, _env_file=dotenv_file)

    assert settings.latitude == 44.4268
    assert settings.longitude == 26.1025
    assert settings.timezone == "Europe/Bucharest"
    assert settings.bronze_dir == tmp_path / "output/bronze"
    assert settings.log_level == "DEBUG"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("latitude", 91),
        ("longitude", 181),
        ("timezone", "not/a-timezone"),
        ("log_level", "verbose"),
        ("api_base_url", "not-a-url"),
        ("heating_base_c", float("nan")),
        ("heating_base_c", float("inf")),
        ("cooling_base_c", float("-inf")),
        ("windy_threshold_ms", float("nan")),
        ("windy_threshold_ms", float("inf")),
        ("windy_threshold_ms", -0.1),
    ],
)
def test_settings_reject_invalid_values(field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        Settings(**{field: value})
