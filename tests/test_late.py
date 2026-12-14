"""Tests for the late-row merge (R1: higher ingest_seq wins)."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from noc.config import load_config  # noqa: E402
from noc.incidents import find_cell_runs  # noqa: E402
from noc.late import (  # noqa: E402
    LateMergeResult,
    merge_late_rows,
    read_clean_series,
    series_path,
    write_clean_series,
)
from noc.models import Reading  # noqa: E402
from noc.traffic import compute_traffic  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
START = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)


def reading(
    minutes: int,
    seq: int,
    total: int = 1000,
    avail_sec: int = 300,
    cell_id: str = "C1",
) -> Reading:
    return Reading(
        ingest_seq=seq,
        ts=START + timedelta(minutes=minutes),
        cell_id=cell_id,
        dl_bytes_total=total,
        prb_util=1.0,
        rrc_conn=1,
        drop_calls=0,
        call_attempts=1,
        avail_sec=avail_sec,
    )


def test_late_row_fills_a_gap(tmp_path: Path) -> None:
    write_clean_series(tmp_path, {"C1": [reading(0, 1), reading(10, 2)]})

    result = merge_late_rows(tmp_path, [reading(5, 3)])

    assert isinstance(result, LateMergeResult)
    assert result.dirty_cell_ids == ("C1",)
    assert [item.ts for item in result.series["C1"]] == [
        START,
        START + timedelta(minutes=5),
        START + timedelta(minutes=10),
    ]


def test_late_row_replaces_reading_with_higher_seq(tmp_path: Path) -> None:
    write_clean_series(tmp_path, {"C1": [reading(0, 1, total=1000), reading(5, 2, total=2000)]})

    result = merge_late_rows(tmp_path, [reading(5, 9, total=2500)])

    assert result.dirty_cell_ids == ("C1",)
    by_ts = {item.ts: item for item in result.series["C1"]}
    assert by_ts[START + timedelta(minutes=5)].ingest_seq == 9
    assert by_ts[START + timedelta(minutes=5)].dl_bytes_total == 2500
    assert len(result.series["C1"]) == 2


def test_late_row_with_lower_seq_is_discarded(tmp_path: Path) -> None:
    baseline = {"C1": [reading(0, 1, total=1000), reading(5, 7, total=2000)]}
    write_clean_series(tmp_path, baseline)

    result = merge_late_rows(tmp_path, [reading(5, 2, total=999_999)])

    assert result.dirty_cell_ids == ()
    assert result.series == {}
    assert read_clean_series(tmp_path)["C1"][1].dl_bytes_total == 2000


def test_filled_gap_changes_the_next_traffic_diff(tmp_path: Path) -> None:
    write_clean_series(tmp_path, {"C1": [reading(0, 1, total=1000), reading(10, 2, total=3000)]})
    before = compute_traffic(read_clean_series(tmp_path)["C1"])
    assert before == [0, 2000]

    result = merge_late_rows(tmp_path, [reading(5, 3, total=1800)])

    after = compute_traffic(result.series["C1"])
    assert after == [0, 800, 1200]
    assert after[1] != before[1]


def test_filled_gap_joins_two_down_runs_into_one(tmp_path: Path) -> None:
    # Down at 5 and 10, gap at 15, down at 20 and 25: two runs of 2, no run of 3.
    series = [
        reading(0, 1),
        reading(5, 2, avail_sec=0),
        reading(10, 3, avail_sec=0),
        reading(20, 4, avail_sec=0),
        reading(25, 5, avail_sec=0),
    ]
    write_clean_series(tmp_path, {"C1": series})

    assert len(find_cell_runs(series, 5, 2, site_id="S1")) == 2
    assert find_cell_runs(series, 5, 3, site_id="S1") == []

    result = merge_late_rows(tmp_path, [reading(15, 6, avail_sec=0)])
    runs = find_cell_runs(result.series["C1"], 5, 3, site_id="S1")

    assert len(runs) == 1
    assert runs[0].start == START + timedelta(minutes=5)
    assert runs[0].end_exclusive == START + timedelta(minutes=30)
    assert runs[0].n_intervals == 5


def test_late_row_keeps_other_cells_unchanged(tmp_path: Path) -> None:
    write_clean_series(
        tmp_path,
        {
            "C1": [reading(0, 1), reading(5, 2)],
            "C2": [reading(0, 1, cell_id="C2")],
        },
    )
    before = series_path(tmp_path).read_bytes()

    result = merge_late_rows(tmp_path, [reading(5, 3, cell_id="C2")])

    assert result.dirty_cell_ids == ("C2",)
    assert list(result.series) == ["C2"]
    assert series_path(tmp_path).read_bytes() == before

    saved = read_clean_series(tmp_path)
    assert [item.ingest_seq for item in saved["C1"]] == [1, 2]
    assert len(saved["C2"]) == 1


def test_merge_never_writes_the_baseline_file(tmp_path: Path) -> None:
    write_clean_series(tmp_path, {"C1": [reading(0, 1)]})
    path = series_path(tmp_path)
    before_bytes = path.read_bytes()
    before_mtime = path.stat().st_mtime_ns
    raw_before = json.loads(before_bytes)

    merge_late_rows(tmp_path, [reading(5, 2)])

    assert path.read_bytes() == before_bytes
    assert path.stat().st_mtime_ns == before_mtime
    assert json.loads(path.read_bytes()) == raw_before


def test_empty_late_file_changes_nothing(tmp_path: Path) -> None:
    write_clean_series(tmp_path, {"C1": [reading(0, 1)]})

    result = merge_late_rows(tmp_path, [])

    assert result.dirty_cell_ids == ()
    assert result.series == {}


def test_config_holds_both_rule_sets() -> None:
    with open(ROOT / "config.yaml", "r", encoding="utf-8") as handle:
        raw = yaml.safe_load(handle)

    assert raw["rules"]["baseline"]["min_consecutive_down"] == 2
    assert raw["rules"]["change_request"]["min_consecutive_down"] == 3
    assert load_config(ROOT / "config.yaml").min_consecutive_down == 2
