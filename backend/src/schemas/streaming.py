"""Request/response schemas for the streaming shift dispatch API."""
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from src.domain.streaming import DEFAULT_STATIONS


class MeasureInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True, allow_inf_nan=False)

    dwell_s: float = Field(ge=1, le=3600)
    button_presses: int = Field(ge=0, le=120)
    segments_played: int = Field(ge=0, le=25)


class CalibrationRow(MeasureInput):
    """Independent normal sample row; only the three measures are scored."""

    id: str | None = Field(default=None, min_length=1, max_length=48,
                          pattern=r"^[A-Za-z0-9._-]+$")
    station: str | None = Field(default=None, min_length=1, max_length=32,
                                pattern=r"^[A-Za-z0-9._-]+$")
    session_window: str | None = Field(default=None, min_length=1, max_length=32,
                                       pattern=r"^[A-Za-z0-9._-]+$")


class StreamSessionInput(MeasureInput):
    """One tallied session arriving during the shift; occurrence time is required."""

    id: str = Field(min_length=1, max_length=48, pattern=r"^[A-Za-z0-9._-]+$")
    station: str = Field(min_length=1, max_length=32, pattern=r"^[A-Za-z0-9._-]+$")
    session_window: str = Field(min_length=1, max_length=32, pattern=r"^[A-Za-z0-9._-]+$")
    occurred_at: datetime


class ShiftCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    name: str = Field(min_length=1, max_length=120)
    opened_at: datetime | None = None
    alpha_shift: float = Field(default=0.05, gt=0, le=0.5)
    patrol_capacity: int = Field(default=5, ge=0, le=500)
    stations: list[str] = Field(default_factory=lambda: list(DEFAULT_STATIONS),
                                min_length=1, max_length=12)
    max_segments_per_station: int = Field(default=4, ge=1, le=24)
    schedule: Literal["lane_spend", "grid_bonferroni"] = "lane_spend"
    max_looks_per_segment: int = Field(default=64, ge=1, le=10000)
    calibration_method: Literal["quantile", "conformal"] = "quantile"
    reference_rows: list[MeasureInput] = Field(min_length=2, max_length=5000)
    calibration_rows: list[CalibrationRow] = Field(min_length=1, max_length=5000)


class SessionIngest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rows: list[StreamSessionInput] = Field(min_length=1, max_length=2000)
    received_at: datetime | None = None


class BackfillCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    rows: list[StreamSessionInput] = Field(min_length=1, max_length=2000)
    received_at: datetime | None = None
    note: str | None = Field(default=None, max_length=600)


class ArrivalInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    at: datetime | None = None
    note: str | None = Field(default=None, max_length=600)


class RepairReceiptInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    repaired_at: datetime
    note: str = Field(min_length=1, max_length=600)
    receipt_at: datetime | None = None
    arrived_at: datetime | None = None
