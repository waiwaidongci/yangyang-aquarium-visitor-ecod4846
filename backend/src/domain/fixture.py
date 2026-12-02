"""Generate synthetic interactive kiosk behavior without identifying visitors."""
import numpy as np


WINDOWS = ("opening", "late-morning", "early-afternoon", "late-afternoon", "closing")


def sample_rows():
    rng = np.random.default_rng(66187)
    rows = []
    for i in range(180):
        dwell = float(rng.lognormal(4.37, 0.31))
        clicks = int(rng.poisson(4))
        segments = int(rng.poisson(3)) + 1
        if i % 29 == 7:
            dwell, clicks, segments = 8.0 + i % 5, 0, 0
        elif i % 27 == 13:
            dwell, clicks, segments = 174.0 + i % 9, 40 + i % 8, 0
        elif i % 37 == 19:
            dwell, clicks, segments = 500.0 + i % 30, 2, 1
        rows.append({
            "id": f"qc-session-{i + 1:03d}", "station": f"QC-{i % 6 + 1}",
            "session_window": WINDOWS[(i // 6) % len(WINDOWS)],
            "dwell_s": round(dwell, 3), "button_presses": clicks, "segments_played": segments,
        })
    return rows
