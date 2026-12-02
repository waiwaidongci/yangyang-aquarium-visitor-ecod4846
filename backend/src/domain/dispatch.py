"""Compatibility facade for the streaming dispatch engine.

The canonical implementation lives in :mod:`src.domain.streaming`; this module
re-exports its public surface so integrations/tests can import either name.
"""
from src.domain.streaming import (  # noqa: F401
    ALPHA_SHIFT_DEFAULT,
    CAL_CONFORMAL,
    CAL_QUANTILE,
    DEFAULT_STATIONS,
    MAX_LOOKS_DEFAULT,
    MAX_SEGMENTS_DEFAULT,
    PATROL_CAPACITY_DEFAULT,
    SCHEDULE_GRID_BONFERRONI,
    SCHEDULE_LANE_SPEND,
    ACTIVE_STATUSES,
    QUOTA_STATUSES,
    STATUS_ARRIVED,
    STATUS_DISPATCHED,
    STATUS_REPAIRED,
    STATUS_WITHDRAWN,
    DispatchEngine,
    OrderNotFound,
    OrderStateError,
    OrderWithdrawn,
    ShiftDispatcher,
    ShiftMonitor,
    ShiftPolicy,
    StreamDispatcher,
    StreamingMonitor,
    StreamingError,
    calibration_line,
    calibrate_threshold,
    choose_first_check,
    coerce_time,
    fingerprint_rows,
    new_id,
    open_shift,
    score_rows,
    score_stream_sessions,
    simulate,
)

__all__ = [
    "ShiftMonitor", "ShiftPolicy", "StreamingError", "OrderNotFound",
    "OrderStateError", "OrderWithdrawn", "StreamingMonitor", "StreamDispatcher",
    "ShiftDispatcher", "DispatchEngine", "calibration_line", "calibrate_threshold",
    "score_rows", "score_stream_sessions", "choose_first_check", "coerce_time",
    "fingerprint_rows", "new_id", "open_shift", "simulate", "DEFAULT_STATIONS",
    "ALPHA_SHIFT_DEFAULT", "PATROL_CAPACITY_DEFAULT", "MAX_SEGMENTS_DEFAULT",
    "MAX_LOOKS_DEFAULT", "SCHEDULE_LANE_SPEND", "SCHEDULE_GRID_BONFERRONI",
    "CAL_QUANTILE", "CAL_CONFORMAL", "STATUS_DISPATCHED", "STATUS_ARRIVED",
    "STATUS_REPAIRED", "STATUS_WITHDRAWN", "ACTIVE_STATUSES", "QUOTA_STATUSES",
]
