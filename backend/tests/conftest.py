"""Shared deterministic factories for streaming dispatch tests."""
import os
import sys
from pathlib import Path

# Opt-in real-PostgreSQL integration test: STREAMING_DB_URL is mapped onto the
# DATABASE_URL consumed by src.config before any application module is imported.
if os.environ.get("STREAMING_DB_URL"):
    os.environ.setdefault("DATABASE_URL", os.environ["STREAMING_DB_URL"])

import numpy as np
import pytest

BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from src.domain.streaming import ShiftMonitor, ShiftPolicy, score_rows  # noqa: E402


def normal_rows(n, seed, station="QC-1", start_min=0, window="opening", day="2026-12-02"):
    """Deterministic normal-ish tallies from the same generator family as fixture."""
    rng = np.random.default_rng(seed)
    rows = []
    for i in range(n):
        minute = start_min + i
        hour = 8 + minute // 60
        minute_of_hour = minute % 60
        rows.append({
            "id": f"{station}-n{seed}-{i:04d}",
            "station": station,
            "session_window": window,
            "occurred_at": f"{day}T{hour:02d}:{minute_of_hour:02d}:00+00:00",
            "dwell_s": round(float(rng.lognormal(4.37, 0.31)), 3),
            "button_presses": int(rng.poisson(4)),
            "segments_played": int(rng.poisson(3)) + 1,
        })
    return rows


def strong_row(row_id="ANOM-1", station="QC-1", occurred_at="2026-12-02T09:05:00+00:00",
              kind="low_start"):
    """Extreme fault-like session that scores far above any calibrated line."""
    if kind == "low_start":
        return {"id": row_id, "station": station, "session_window": "opening",
                "occurred_at": occurred_at, "dwell_s": 8.0, "button_presses": 0,
                "segments_played": 0}
    if kind == "high_clicks":
        return {"id": row_id, "station": station, "session_window": "late-morning",
                "occurred_at": occurred_at, "dwell_s": 174.0, "button_presses": 40,
                "segments_played": 0}
    return {"id": row_id, "station": station, "session_window": "early-afternoon",
            "occurred_at": occurred_at, "dwell_s": 500.0, "button_presses": 2,
            "segments_played": 1}


def find_marginal(policy, reference_rows, calibration_rows, n_late=6, seed=77):
    """Find a row that crosses at live look j=1 but fails at event look n_late+1.

    This is the deterministic edge that makes event-time recomputation overturn
    a pending dispatch once earlier-occurring late records shift its look index.
    """
    monitor = ShiftMonitor(policy, reference_rows, calibration_rows)
    low_line = monitor.line_for(0, 1)[0]
    high_line = monitor.line_for(0, n_late + 1)[0]
    assert high_line > low_line, "spend schedule must raise the line with look index"
    rng = np.random.default_rng(seed)
    for k in range(800):
        choice = int(rng.integers(0, 3))
        if choice == 0:
            dwell = float(rng.lognormal(4.37, 0.5))
        elif choice == 1:
            dwell = float(rng.uniform(5, 40))
        else:
            dwell = float(rng.uniform(120, 300))
        button = int(rng.choice([0, 1, 2, 40 + int(rng.integers(0, 20))]))
        segments = int(rng.choice([0, 1, 8 + int(rng.integers(0, 15))]))
        row = {
            "id": f"marg-{seed}-{k}", "station": policy.stations[0],
            "session_window": "opening", "occurred_at": "2026-12-02T08:30:00+00:00",
            "dwell_s": round(dwell, 2), "button_presses": button, "segments_played": segments,
        }
        score = score_rows(reference_rows, [row])[0]["tail_score"]
        if low_line < score <= high_line:
            return row, score, low_line, high_line
    raise AssertionError("No marginal trigger found for the chosen calibration/policy window")


@pytest.fixture(scope="module")
def reference_rows():
    return normal_rows(240, 101)


@pytest.fixture(scope="module")
def calibration_rows():
    return normal_rows(800, 202)


@pytest.fixture()
def single_station_policy():
    return ShiftPolicy(alpha_shift=0.05, patrol_capacity=5, stations=("QC-1",),
                       max_segments_per_station=2)


@pytest.fixture()
def two_station_capacity_one_policy():
    return ShiftPolicy(alpha_shift=0.05, patrol_capacity=1,
                       stations=("QC-1", "QC-2"), max_segments_per_station=1)
