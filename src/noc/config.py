"""Configuration for the NOC pipeline, loaded from config.yaml."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml


@dataclass(frozen=True)
class SleepingCellThresholds:
    """Thresholds for the sleeping-cell detector.

    Placeholder values: tune them after the A6/A7 evaluation.
    """

    prb_util_mean_max: float = 2.0
    dl_bytes_per_hour_max: int = 10_000_000
    min_intervals: int = 72
    max_drop_calls: int = 0


@dataclass(frozen=True)
class Config:
    interval_minutes: int = 5
    min_consecutive_down: int = 2
    workers: int = 4
    handover_ref: str = "NOC-5346"
    bytes_per_gb: int = 1_000_000_000
    sleeping_cells: SleepingCellThresholds = SleepingCellThresholds()


def load_config(path: str | Path = "config.yaml") -> Config:
    """Read config.yaml and return a Config. Missing keys use defaults."""
    with open(path, "r", encoding="utf-8") as handle:
        raw = yaml.safe_load(handle)

    if raw is None:
        raw = {}
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: top level must be a mapping, got {type(raw).__name__}")

    sleep_raw = raw.get("sleeping_cells") or {}
    if not isinstance(sleep_raw, dict):
        raise ValueError(f"{path}: 'sleeping_cells' must be a mapping")

    defaults = SleepingCellThresholds()
    known = set(SleepingCellThresholds.__dataclass_fields__)
    unknown = set(sleep_raw) - known
    if unknown:
        raise ValueError(f"{path}: unknown sleeping_cells keys: {sorted(unknown)}")

    sleeping = SleepingCellThresholds(
        prb_util_mean_max=float(sleep_raw.get("prb_util_mean_max", defaults.prb_util_mean_max)),
        dl_bytes_per_hour_max=int(sleep_raw.get("dl_bytes_per_hour_max", defaults.dl_bytes_per_hour_max)),
        min_intervals=int(sleep_raw.get("min_intervals", defaults.min_intervals)),
        max_drop_calls=int(sleep_raw.get("max_drop_calls", defaults.max_drop_calls)),
    )

    top = Config()
    return Config(
        interval_minutes=int(raw.get("interval_minutes", top.interval_minutes)),
        min_consecutive_down=int(raw.get("min_consecutive_down", top.min_consecutive_down)),
        workers=int(raw.get("workers", top.workers)),
        handover_ref=str(raw.get("handover_ref", top.handover_ref)),
        bytes_per_gb=int(raw.get("bytes_per_gb", top.bytes_per_gb)),
        sleeping_cells=sleeping,
    )
