"""Group anomalous sessions by time and kiosk, then allocate play-through checks."""
from collections import Counter, defaultdict


CHECKS = {
    ("dwell_s", "low"): "start_prompt",
    ("dwell_s", "high"): "long_session_reset",
    ("button_presses", "low"): "first_input_response",
    ("button_presses", "high"): "repeated_input_response",
    ("segments_played", "low"): "first_segment_start",
    ("segments_played", "high"): "segment_loop",
}


def plan(records, capacity):
    windows = defaultdict(list)
    for row in records:
        if row["review"]:
            windows[row["station"], row["session_window"]].append(row)

    ranked = []
    for (station, window), flagged in windows.items():
        strongest = min(flagged, key=lambda row: (-row["tail_score"], row["id"]))
        modes = Counter(CHECKS[row["dominant_channel"], row["dominant_tail"]] for row in flagged)
        check = min(modes, key=lambda value: (-modes[value], value))
        ranked.append({
            "id": strongest["id"], "station": station, "session_window": window,
            "flagged_sessions": len(flagged), "max_tail_score": strongest["tail_score"],
            "first_check": check, "first_check_sessions": modes[check],
        })
    ranked.sort(key=lambda item: (-item["flagged_sessions"], -item["max_tail_score"], item["id"]))
    items = ranked[:capacity]
    return {
        "items": items, "capacity_unit": "station_window_walkthroughs",
        "eligible_station_windows": len(ranked), "waiting_station_windows": len(ranked) - len(items),
        "sessions_covered": sum(item["flagged_sessions"] for item in items),
    }
