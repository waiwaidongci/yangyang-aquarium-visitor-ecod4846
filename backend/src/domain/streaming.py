"""Streaming shift dispatch with one shared shift-wide false-dispatch cap.

本模块把已获批的 ECOD 尾部判分（:func:`src.domain.algorithm.contributions`）
接到“边收会话边派复看”的班次流程上，全部为纯 Python/NumPy 状态机，不依赖
数据库或网络，便于确定性测试与事件回放。

业务规则与本实现的对应关系
--------------------------
1. **沿用获批的尾部判分**：每条会话用同一份固定拟合样本（reference）打分，
   分数定义与 ``algorithm.evaluate`` 完全一致（经验左右尾负对数 + 加一平滑 +
   偏度方向修正）。待复看记录的分数不依赖其他流入记录。
2. **独立正常样本校准**：calibration 是与拟合样本、当班流都独立的正常样本，
   只用它把“每一看”的越线阈值标定到给定 alpha 水平。
3. **整班反复查看的误派控制**：整班 ``alpha_shift`` 是所有站 × 所有修复段 ×
   所有查看共用的误派上限。默认 ``lane_spend`` 调度把上限先分到
   ``站数 × 每站最大段数`` 条车道，车道内第 j 次查看分配
   ``alpha_j = beta / (j(j+1))``（权重望远镜求和为 1），由并集界
   ``P(任一正常站被误派) <= alpha_shift``。另有 ``grid_bonferroni`` 固定
   网格（站 × 段 × 每段查看上限）的 Bonferroni 方案。
4. **越线按巡场名额派单**：越线产生信号，同站同段合并证据；有名额立即派单，
   无名额进入优先队列；撤单释放名额后按优先级补派。
5. **回执确认修好后从实际修复时刻重新监测**：修复回执携带 ``repaired_at``
   （实际修复时刻，而非回执到达时刻），新段从该时刻开始；回执晚到时把旧段中
   ``occurred_at >= repaired_at`` 的记录迁入新段并补评估。
6. **各站各段共用整班误派上限**：预算对象只有一个，所有车道都从
   ``alpha_shift`` 分配；每张单的依据里记录当次使用的 alpha/阈值/调度。
7. **晚到记录按发生时间补算**：补录批次保存后在确认时并入对应段，按
   ``(occurred_at, id)`` 排序重放，用事件时间位置重算越线判定。
8. **证据不足的待到场单撤下，已到场照占名额**：补录确认重放后，原触发记录在
   事件时间轴上不能复现越线的，若订单仍为 ``dispatched``（待到场）则撤单并
   收回派单回执、释放名额；若已 ``arrived`` 则只记录复核结论，订单与名额保留。
9. **补录与到场并发**：引擎每次只处理一个命令，调用方（服务层）用行锁把并发
   请求线性化；先确认补录则可能撤单并 ``receipt.revoked``（收回执），之后到场
   会得到 ``OrderWithdrawn``；先到场则订单锁定，补录翻案也不撤。
10. **原派单依据可回读**：每张单保存不可变 ``basis``（策略、校准指纹、alpha、
    阈值、触发记录、合并证据、名额位置、摘要），事件日志只追加，可随时回读。
"""
from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable
from uuid import uuid4

import numpy as np

from src.domain.algorithm import FIELDS, contributions
from src.domain.handoff import CHECKS
from collections import Counter

ALPHA_SHIFT_DEFAULT = 0.05
PATROL_CAPACITY_DEFAULT = 5
MAX_SEGMENTS_DEFAULT = 4
MAX_LOOKS_DEFAULT = 64
DEFAULT_STATIONS: tuple[str, ...] = ("QC-1", "QC-2", "QC-3", "QC-4", "QC-5", "QC-6")

STATUS_DISPATCHED = "dispatched"   # 已派单，巡场尚未到场（待到场）
STATUS_ARRIVED = "arrived"         # 巡场已到场，名额锁定
STATUS_REPAIRED = "repaired"       # 修复回执确认修好，段已重启
STATUS_WITHDRAWN = "withdrawn"     # 补算证据不足，待到场单被撤下

ACTIVE_STATUSES = (STATUS_DISPATCHED, STATUS_ARRIVED)
QUOTA_STATUSES = (STATUS_DISPATCHED, STATUS_ARRIVED, STATUS_REPAIRED)

SCHEDULE_LANE_SPEND = "lane_spend"
SCHEDULE_GRID_BONFERRONI = "grid_bonferroni"
CAL_QUANTILE = "quantile"
CAL_CONFORMAL = "conformal"


class StreamingError(ValueError):
    """Base class for streaming workflow rule violations."""


class OrderNotFound(StreamingError):
    pass


class OrderStateError(StreamingError):
    pass


class OrderWithdrawn(OrderStateError):
    """Raised when an arrival/repair targets an order withdrawn by backfill."""

    def __init__(self, order_id: str, receipt_id: str | None = None, reason: str | None = None):
        super().__init__(f"Order {order_id} was withdrawn after recomputation; dispatch receipt recalled.")
        self.order_id = order_id
        self.receipt_id = receipt_id
        self.reason = reason


# --------------------------------------------------------------------------- #
# Time and canonical JSON helpers
# --------------------------------------------------------------------------- #

def coerce_time(value: Any, default: datetime | None = None) -> datetime | None:
    """Accept datetime, ISO-8601 string, or epoch seconds; return aware UTC."""
    if value is None:
        return default
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, bool):
        raise StreamingError("boolean is not a timestamp")
    elif isinstance(value, (int, float)):
        dt = datetime.fromtimestamp(float(value), tz=timezone.utc)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return default
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError as exc:
            raise StreamingError(f"Unparseable timestamp: {value!r}") from exc
    else:
        raise StreamingError(f"Unsupported timestamp type: {type(value)!r}")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def iso_time(value: Any, default: Any = None) -> str | None:
    dt = coerce_time(value)
    return dt.isoformat() if dt is not None else default


def time_key(iso_string: str) -> datetime:
    return datetime.fromisoformat(iso_string)


def canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def fingerprint_rows(rows: Iterable[dict]) -> str:
    return sha256_text(canonical_json(list(rows)))


def new_id(prefix: str) -> str:
    return f"{prefix}-{uuid4().hex[:12]}"


# --------------------------------------------------------------------------- #
# Approved tail scoring against a fixed fitting sample
# --------------------------------------------------------------------------- #

def score_rows(reference_rows: list[dict], rows: list[dict]) -> list[dict]:
    """Score rows with the approved ECOD tail contribution against fixed reference.

    Mirrors :func:`src.domain.algorithm.evaluate` scoring: the reference sample
    is fixed by the caller, so a scored row's value never moves with other
    streaming rows.
    """
    if not reference_rows:
        raise StreamingError("A fixed fitting reference sample is required for tail scoring.")
    ref_values = np.asarray([[row[field] for field in FIELDS] for row in reference_rows], dtype=float)
    row_values = np.asarray([[row[field] for field in FIELDS] for row in rows], dtype=float)
    if np.count_nonzero(np.ptp(ref_values, axis=0)) < 2:
        raise StreamingError("Reference sample must vary in at least two session measures.")
    weights, left, right = contributions(ref_values, row_values)
    scores = weights.sum(axis=1)
    scored: list[dict] = []
    for i, row in enumerate(rows):
        dominant = int(weights[i].argmax())
        record = dict(row)
        record.update({
            "id": str(row.get("id") or f"row-{i + 1:04d}"),
            "tail_score": float(scores[i]),
            "dominant_channel": FIELDS[dominant],
            "dominant_tail": "low" if float(left[i, dominant]) >= float(right[i, dominant]) else "high",
            "dominant_reading": row[FIELDS[dominant]],
            "score_contributions": [round(float(v), 9) for v in weights[i]],
        })
        scored.append(record)
    return scored


# --------------------------------------------------------------------------- #
# Independent-normal calibration and shared alpha budget
# --------------------------------------------------------------------------- #

def calibration_line(calibration_scores: list[float], alpha: float,
                    method: str = CAL_QUANTILE) -> tuple[float, dict]:
    """Return ``(threshold, info)`` calibrated on independent normal scores.

    ``quantile`` uses the same empirical-quantile convention as the approved
    pipeline (``np.quantile`` linear interpolation). ``conformal`` uses the
    finite-sample order-statistic rule so a single look has a distribution-free
    false-alarm bound of roughly ``alpha`` under exchangeability.
    """
    arr = np.asarray([float(s) for s in calibration_scores], dtype=float)
    if arr.size == 0:
        raise StreamingError("Independent normal calibration sample is empty.")
    if not 0.0 < float(alpha) < 1.0:
        raise StreamingError("Per-look alpha must lie strictly between 0 and 1.")
    alpha = float(alpha)
    if method == CAL_CONFORMAL:
        ordered = np.sort(arr)
        m = ordered.size
        rank = int(math.ceil((m + 1) * (1.0 - alpha)))  # 1-based rank
        rank = max(1, min(rank, m))
        return float(ordered[rank - 1]), {
            "method": CAL_CONFORMAL, "alpha": alpha, "calibration_rows": m,
            "order_rank": rank, "effective_per_look_bound": min(alpha, 1.0 / (m + 1)),
        }
    if method != CAL_QUANTILE:
        raise StreamingError(f"Unknown calibration method: {method!r}")
    return float(np.quantile(arr, 1.0 - alpha)), {
        "method": CAL_QUANTILE, "alpha": alpha, "calibration_rows": int(arr.size),
        "quantile_level": 1.0 - alpha,
    }


@dataclass(frozen=True)
class ShiftPolicy:
    """Immutable shift policy. All station/segment/look decisions share one cap."""

    alpha_shift: float = ALPHA_SHIFT_DEFAULT
    patrol_capacity: int = PATROL_CAPACITY_DEFAULT
    stations: tuple[str, ...] = DEFAULT_STATIONS
    max_segments_per_station: int = MAX_SEGMENTS_DEFAULT
    schedule: str = SCHEDULE_LANE_SPEND
    max_looks_per_segment: int = MAX_LOOKS_DEFAULT
    calibration_method: str = CAL_QUANTILE
    basis_version: int = 1

    def __post_init__(self) -> None:
        if not 0.0 < self.alpha_shift <= 0.5:
            raise StreamingError("alpha_shift must be within (0, 0.5].")
        if not isinstance(self.patrol_capacity, int) or not 0 <= self.patrol_capacity <= 500:
            raise StreamingError("patrol_capacity must be an integer in [0, 500].")
        stations = tuple(str(s) for s in self.stations)
        if not stations or len(set(stations)) != len(stations) or any(not s for s in stations):
            raise StreamingError("stations must be a non-empty list of unique non-empty names.")
        object.__setattr__(self, "stations", stations)
        if not 1 <= self.max_segments_per_station <= 24:
            raise StreamingError("max_segments_per_station must be in [1, 24].")
        if not 1 <= self.max_looks_per_segment <= 10000:
            raise StreamingError("max_looks_per_segment must be in [1, 10000].")
        if self.schedule not in (SCHEDULE_LANE_SPEND, SCHEDULE_GRID_BONFERRONI):
            raise StreamingError(f"Unknown schedule: {self.schedule!r}")
        if self.calibration_method not in (CAL_QUANTILE, CAL_CONFORMAL):
            raise StreamingError(f"Unknown calibration method: {self.calibration_method!r}")

    @property
    def station_count(self) -> int:
        return len(self.stations)

    @property
    def lane_count(self) -> int:
        """Pre-registered station × segment lanes sharing the shift cap."""
        return self.station_count * self.max_segments_per_station

    def alpha_for_look(self, segment_index: int, look_index: int) -> float:
        """Alpha slice for one look inside one station-segment lane."""
        j = max(1, int(look_index))
        if self.schedule == SCHEDULE_GRID_BONFERRONI:
            return self.alpha_shift / self.lane_count / self.max_looks_per_segment
        lane_beta = self.alpha_shift / self.lane_count
        # Sum over j>=1 of 1/(j(j+1)) = 1, so a lane's total spend <= beta.
        return lane_beta / (j * (j + 1))

    def to_dict(self) -> dict[str, Any]:
        return {
            "alpha_shift": self.alpha_shift,
            "patrol_capacity": self.patrol_capacity,
            "stations": list(self.stations),
            "max_segments_per_station": self.max_segments_per_station,
            "schedule": self.schedule,
            "max_looks_per_segment": self.max_looks_per_segment,
            "calibration_method": self.calibration_method,
            "basis_version": self.basis_version,
            "lane_count": self.lane_count,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ShiftPolicy":
        return cls(
            alpha_shift=float(data.get("alpha_shift", ALPHA_SHIFT_DEFAULT)),
            patrol_capacity=int(data.get("patrol_capacity", PATROL_CAPACITY_DEFAULT)),
            stations=tuple(data.get("stations", DEFAULT_STATIONS)),
            max_segments_per_station=int(data.get("max_segments_per_station", MAX_SEGMENTS_DEFAULT)),
            schedule=str(data.get("schedule", SCHEDULE_LANE_SPEND)),
            max_looks_per_segment=int(data.get("max_looks_per_segment", MAX_LOOKS_DEFAULT)),
            calibration_method=str(data.get("calibration_method", CAL_QUANTILE)),
            basis_version=int(data.get("basis_version", 1)),
        )


def choose_first_check(evidence: list[dict]) -> tuple[str, int]:
    """Mirror ``decision.plan``: most common dominant channel check, id tiebreak."""
    modes = Counter(CHECKS[(row["dominant_channel"], row["dominant_tail"])] for row in evidence)
    check = min(modes, key=lambda value: (-modes[value], value))
    return check, modes[check]


def queue_rank(signal: dict) -> tuple:
    """Priority shared with the offline plan: more merged sessions, higher score."""
    return (-int(signal["support_count"]), -float(signal["max_tail_score"]),
            int(signal["first_seq"]), signal["station"], signal["trigger_record_id"])


# --------------------------------------------------------------------------- #
# The shift monitor (event-sourced, in-memory projection)
# --------------------------------------------------------------------------- #

class ShiftMonitor:
    """Stateful streaming dispatcher for one shift.

    Every mutation appends an immutable event to ``self.events`` and updates the
    projection. Use :meth:`to_state` / :meth:`restore` to persist and rebuild;
    the PostgreSQL service serializes commands with a per-shift row lock so
    backfill confirmation and arrival linearize exactly like sequential calls.
    """

    def __init__(self, policy: ShiftPolicy | dict, reference_rows: list[dict],
                 calibration_rows: list[dict], *, shift_id: str | None = None,
                 opened_at: Any = None, actor: str | None = None):
        self.policy = policy if isinstance(policy, ShiftPolicy) else ShiftPolicy.from_dict(policy)
        self.reference_rows = [dict(row) for row in reference_rows]
        self.calibration_rows = [dict(row) for row in calibration_rows]
        if not self.reference_rows or not self.calibration_rows:
            raise StreamingError("Both reference fitting sample and independent normal calibration sample are required.")
        self.shift_id = shift_id or new_id("shift")
        self.opened_at = iso_time(opened_at, default=datetime.now(timezone.utc).isoformat())
        self.actor = actor
        self.reference_fingerprint = fingerprint_rows(self.reference_rows)
        self.calibration_fingerprint = fingerprint_rows(self.calibration_rows)
        cal_scored = score_rows(self.reference_rows, self.calibration_rows)
        self.calibration_scores = [row["tail_score"] for row in cal_scored]
        self.calibration_summary = {
            "rows": len(self.calibration_rows),
            "fingerprint": self.calibration_fingerprint,
            "score_min": min(self.calibration_scores),
            "score_max": max(self.calibration_scores),
        }
        self.segments: dict[str, dict] = {}
        self.orders: dict[str, dict] = {}
        self.signals: dict[str, dict] = {}
        self.batches: dict[str, dict] = {}
        self.events: list[dict] = []
        self.request_keys: dict[str, dict] = {}
        self._seq = 0
        self._ingest_seq = 0
        self._emit("shift.opened", {
            "shift_id": self.shift_id, "opened_at": self.opened_at, "actor": self.actor,
            "policy": self.policy.to_dict(),
            "reference": {"rows": len(self.reference_rows), "fingerprint": self.reference_fingerprint},
            "calibration": self.calibration_summary,
        }, at=self.opened_at)
        self._open_initial_segments()

    # ---- persistence ------------------------------------------------------ #

    def to_state(self) -> dict[str, Any]:
        return {
            "shift_id": self.shift_id, "opened_at": self.opened_at, "actor": self.actor,
            "policy": self.policy.to_dict(),
            "reference_fingerprint": self.reference_fingerprint,
            "calibration_fingerprint": self.calibration_fingerprint,
            "calibration_summary": self.calibration_summary,
            "calibration_scores": self.calibration_scores,
            "segments": list(self.segments.values()),
            "orders": list(self.orders.values()),
            "signals": list(self.signals.values()),
            "batches": list(self.batches.values()),
            "events": self.events,
            "request_keys": self.request_keys,
            "seq": self._seq, "ingest_seq": self._ingest_seq,
        }

    @classmethod
    def restore(cls, policy: ShiftPolicy | dict, reference_rows: list[dict],
                calibration_rows: list[dict], state: dict) -> "ShiftMonitor":
        monitor = cls.__new__(cls)
        monitor.policy = policy if isinstance(policy, ShiftPolicy) else ShiftPolicy.from_dict(policy)
        monitor.reference_rows = [dict(row) for row in reference_rows]
        monitor.calibration_rows = [dict(row) for row in calibration_rows]
        monitor.shift_id = state["shift_id"]
        monitor.opened_at = state["opened_at"]
        monitor.actor = state.get("actor")
        monitor.reference_fingerprint = state.get("reference_fingerprint") or fingerprint_rows(monitor.reference_rows)
        monitor.calibration_fingerprint = state.get("calibration_fingerprint") or fingerprint_rows(monitor.calibration_rows)
        monitor.calibration_summary = state.get("calibration_summary", {"rows": len(calibration_rows)})
        monitor.calibration_scores = list(state.get("calibration_scores") or
                                          [r["tail_score"] for r in score_rows(monitor.reference_rows, monitor.calibration_rows)])
        monitor.segments = {seg["id"]: seg for seg in state.get("segments", [])}
        monitor.orders = {order["id"]: order for order in state.get("orders", [])}
        monitor.signals = {sig["id"]: sig for sig in state.get("signals", [])}
        monitor.batches = {batch["id"]: batch for batch in state.get("batches", [])}
        monitor.events = list(state.get("events", []))
        monitor.request_keys = dict(state.get("request_keys", {}))
        monitor._seq = int(state.get("seq", len(monitor.events)))
        monitor._ingest_seq = int(state.get("ingest_seq", 0))
        return monitor

    # ---- event log -------------------------------------------------------- #

    def _emit(self, event_type: str, payload: dict, *, at: Any = None) -> dict:
        self._seq += 1
        event = {
            "seq": self._seq, "type": event_type,
            "at": iso_time(at, default=datetime.now(timezone.utc).isoformat()),
            "shift_id": self.shift_id, "payload": payload,
        }
        self.events.append(event)
        return event

    # ---- segments --------------------------------------------------------- #

    def _segment_id(self, station: str, index: int) -> str:
        return f"{station}#seg-{index}"

    def _open_segment(self, station: str, index: int, started_at: str, *, reason: str,
                      repair_order_id: str | None = None) -> dict:
        seg = {
            "id": self._segment_id(station, index), "station": station, "index": index,
            "started_at": started_at, "ended_at": None, "reason": reason,
            "repair_order_id": repair_order_id,
            "records": [], "live_looks": 0, "crossings": [], "replay": None,
        }
        self.segments[seg["id"]] = seg
        self._emit("segment.opened", {
            "segment_id": seg["id"], "station": station, "segment_index": index,
            "started_at": started_at, "reason": reason, "repair_order_id": repair_order_id,
        }, at=started_at)
        return seg

    def _open_initial_segments(self) -> None:
        for station in self.policy.stations:
            self._open_segment(station, 0, self.opened_at, reason="shift_start")

    def current_segment(self, station: str) -> dict:
        segments = [seg for seg in self.segments.values() if seg["station"] == station]
        if not segments:
            raise StreamingError(f"Station {station} is not registered on this shift.")
        return max(segments, key=lambda seg: seg["index"])

    def segment_for_time(self, station: str, occurred_at: str) -> dict:
        """Assign a record by occurrence time to the interval containing it."""
        segments = [seg for seg in self.segments.values() if seg["station"] == station]
        if not segments:
            raise StreamingError(f"Station {station} is not registered on this shift.")
        wanted = time_key(occurred_at)
        containing = [seg for seg in segments if time_key(seg["started_at"]) <= wanted
                      and (seg["ended_at"] is None or wanted < time_key(seg["ended_at"]))]
        if containing:
            return max(containing, key=lambda seg: time_key(seg["started_at"]))
        started = [seg for seg in segments if time_key(seg["started_at"]) <= wanted]
        if started:
            return max(started, key=lambda seg: time_key(seg["started_at"]))
        return min(segments, key=lambda seg: seg["index"])

    # ---- budget / threshold ---------------------------------------------- #

    def line_for(self, segment_index: int, look_index: int) -> tuple[float, float, dict]:
        alpha = self.policy.alpha_for_look(segment_index, look_index)
        line, info = calibration_line(self.calibration_scores, alpha, self.policy.calibration_method)
        return line, alpha, info

    def budget_report(self) -> dict:
        """Shared shift cap accounting across the pre-registered lanes."""
        return {
            "alpha_shift": self.policy.alpha_shift,
            "schedule": self.policy.schedule,
            "stations": list(self.policy.stations),
            "max_segments_per_station": self.policy.max_segments_per_station,
            "lane_count": self.policy.lane_count,
            "lane_beta": self.policy.alpha_shift / self.policy.lane_count,
            "calibration_rows": len(self.calibration_rows),
            "calibration_method": self.policy.calibration_method,
            "events": len(self.events),
        }

    # ---- quota ------------------------------------------------------------ #

    def quota_occupied(self) -> int:
        return sum(1 for order in self.orders.values() if order["status"] in QUOTA_STATUSES)

    def quota_view(self) -> dict:
        occupied = self.quota_occupied()
        return {"capacity": self.policy.patrol_capacity, "occupied": occupied,
                "available": max(0, self.policy.patrol_capacity - occupied),
                "withdrawn_released": sum(1 for o in self.orders.values()
                                          if o["status"] == STATUS_WITHDRAWN)}

    def _active_order_for_segment(self, segment_id: str) -> dict | None:
        candidates = [o for o in self.orders.values()
                      if o["segment_id"] == segment_id and o["status"] in ACTIVE_STATUSES]
        return max(candidates, key=lambda o: o["created_seq"]) if candidates else None

    def _queued_signal_for_segment(self, segment_id: str) -> dict | None:
        candidates = [s for s in self.signals.values()
                      if s["segment_id"] == segment_id and s["status"] == "queued"]
        return max(candidates, key=lambda s: s["first_seq"]) if candidates else None

    # ---- evidence and order construction --------------------------------- #

    def _evidence_summary(self, evidence: list[dict]) -> dict:
        check, modes = choose_first_check(evidence)
        strongest = max(evidence, key=lambda r: (r["tail_score"], r["id"]))
        return {
            "support_count": len(evidence),
            "max_tail_score": float(strongest["tail_score"]),
            "strongest_record_id": strongest["id"],
            "first_check": check,
            "first_check_sessions": modes,
            "channels": sorted({row["dominant_channel"] for row in evidence}),
            "windows": sorted({row.get("session_window", "") for row in evidence if row.get("session_window")}),
        }

    def _build_basis(self, *, signal: dict, trigger: dict, segment: dict,
                     line: float, alpha: float, cal_info: dict, source: str,
                     occupied_before: int) -> dict:
        evidence = signal["evidence"]
        summary = self._evidence_summary(evidence)
        basis = {
            "basis_version": self.policy.basis_version,
            "shift_id": self.shift_id,
            "source": source,  # live | backfill_replay | queue_drain
            "created_at": signal["created_at"],
            "policy": self.policy.to_dict(),
            "budget": self.budget_report(),
            "calibration": {**self.calibration_summary, "threshold_info": cal_info},
            "reference": {"rows": len(self.reference_rows), "fingerprint": self.reference_fingerprint},
            "segment": {"id": segment["id"], "station": segment["station"], "index": segment["index"],
                        "started_at": segment["started_at"]},
            "trigger": {
                "record_id": trigger["id"], "occurred_at": trigger["occurred_at"],
                "station": trigger["station"], "session_window": trigger.get("session_window"),
                "measures": {field: trigger[field] for field in FIELDS},
                "tail_score": float(trigger["tail_score"]),
                "dominant_channel": trigger["dominant_channel"],
                "dominant_tail": trigger["dominant_tail"],
                "look_index": signal.get("look_index"),
                "alpha": alpha, "threshold": line,
            },
            "evidence": [
                {"id": row["id"], "occurred_at": row["occurred_at"],
                 "session_window": row.get("session_window"), "tail_score": float(row["tail_score"]),
                 "dominant_channel": row["dominant_channel"], "dominant_tail": row["dominant_tail"]}
                for row in evidence
            ],
            "evidence_summary": summary,
            "quota": {"capacity": self.policy.patrol_capacity, "occupied_before": occupied_before,
                      "slot_no": occupied_before + 1},
        }
        basis["basis_digest"] = sha256_text(canonical_json({k: v for k, v in basis.items() if k != "basis_digest"}))
        return basis

    def _create_order(self, signal: dict, *, at: str, source: str) -> dict:
        segment = self.segments[signal["segment_id"]]
        trigger = signal["trigger_record"]
        line = signal["threshold"]
        alpha = signal["alpha"]
        cal_info = signal["cal_info"]
        occupied_before = self.quota_occupied()
        order_id = new_id("ord")
        receipt_id = new_id("rcpt")
        basis = self._build_basis(signal=signal, trigger=trigger, segment=segment, line=line,
                                  alpha=alpha, cal_info=cal_info, source=source,
                                  occupied_before=occupied_before)
        summary = basis["evidence_summary"]
        order = {
            "id": order_id, "shift_id": self.shift_id,
            "station": segment["station"], "segment_id": segment["id"], "segment_index": segment["index"],
            "status": STATUS_DISPATCHED,
            "slot_no": basis["quota"]["slot_no"],
            "created_at": at, "created_seq": self._seq + 1,
            "source": source,
            "trigger_record_id": trigger["id"],
            "evidence": [dict(row) for row in signal["evidence"]],
            "support_count": summary["support_count"],
            "max_tail_score": summary["max_tail_score"],
            "first_check": summary["first_check"],
            "first_check_sessions": summary["first_check_sessions"],
            "basis": basis,
            "receipt": {"id": receipt_id, "order_id": order_id, "status": "issued",
                        "issued_at": at, "digest": basis["basis_digest"],
                        "revoked_at": None, "revoke_reason": None, "judgment": None},
            "arrival": None, "repair": None, "withdrawal": None, "rechecks": [],
            "signal_id": signal["id"],
        }
        self.orders[order_id] = order
        signal["status"] = "converted"
        signal["order_id"] = order_id
        self._emit("order.dispatched", {
            "order_id": order_id, "receipt_id": receipt_id, "station": order["station"],
            "segment_id": segment["id"], "slot_no": order["slot_no"], "source": source,
            "trigger_record_id": trigger["id"], "support_count": order["support_count"],
            "first_check": order["first_check"], "basis_digest": basis["basis_digest"],
            "threshold": line, "alpha": alpha,
        }, at=at)
        self._emit("receipt.issued", {"receipt_id": receipt_id, "order_id": order_id,
                                     "digest": basis["basis_digest"]}, at=at)
        return order

    def _make_signal(self, segment: dict, evidence: list[dict], trigger: dict, *,
                     at: str, look_index: int, source: str, first_seq: int | None = None) -> dict:
        line, alpha, cal_info = self.line_for(segment["index"], look_index)
        signal_id = new_id("sig")
        signal = {
            "id": signal_id, "shift_id": self.shift_id,
            "station": segment["station"], "segment_id": segment["id"], "segment_index": segment["index"],
            "status": "crossed", "created_at": at,
            "first_seq": self._ingest_seq if first_seq is None else first_seq,
            "first_record_id": trigger["id"], "trigger_record_id": trigger["id"],
            "trigger_record": dict(trigger),
            "evidence": [dict(row) for row in evidence],
            "support_count": len(evidence),
            "max_tail_score": max(float(r["tail_score"]) for r in evidence),
            "look_index": look_index, "threshold": line, "alpha": alpha, "cal_info": cal_info,
            "source": source, "order_id": None,
        }
        self.signals[signal_id] = signal
        return signal

    def _handle_crossing(self, record: dict, segment: dict, *, at: str, look_index: int,
                         source: str, effects: dict) -> None:
        crossing = {
            "record_id": record["id"], "occurred_at": record["occurred_at"],
            "look_index": look_index, "score": float(record["tail_score"]),
            "threshold": self.line_for(segment["index"], look_index)[0],
            "alpha": self.policy.alpha_for_look(segment["index"], look_index),
        }
        segment["crossings"].append(crossing)
        self._emit("look.crossed", {"segment_id": segment["id"], **crossing, "source": source}, at=at)

        active = self._active_order_for_segment(segment["id"])
        if active is not None:
            self._merge_into_order(active, record, at, effects)
            return
        queued = self._queued_signal_for_segment(segment["id"])
        if queued is not None:
            self._merge_into_signal(queued, record, at)
            effects["queued_updated"].append({"signal_id": queued["id"], "record_id": record["id"],
                                              "support_count": queued["support_count"]})
            return
        signal = self._make_signal(segment, [record], record, at=at, look_index=look_index, source=source)
        effects["crossings"].append({"signal_id": signal["id"], **crossing})
        if self.quota_occupied() < self.policy.patrol_capacity:
            order = self._create_order(signal, at=at, source=source)
            effects["orders"].append(self.order_view(order))
        else:
            signal["status"] = "queued"
            effects["queued"].append(self.signal_view(signal))
            self._emit("signal.queued", {
                "signal_id": signal["id"], "station": segment["station"], "segment_id": segment["id"],
                "trigger_record_id": record["id"], "quota": self.quota_view(),
            }, at=at)

    def _merge_into_order(self, order: dict, record: dict, at: str, effects: dict) -> None:
        if any(row["id"] == record["id"] for row in order["evidence"]):
            return
        order["evidence"].append(dict(record))
        summary = self._evidence_summary(order["evidence"])
        order["support_count"] = summary["support_count"]
        order["max_tail_score"] = summary["max_tail_score"]
        order["first_check"] = summary["first_check"]
        order["first_check_sessions"] = summary["first_check_sessions"]
        self._emit("order.evidence_merged", {
            "order_id": order["id"], "record_id": record["id"],
            "support_count": order["support_count"], "first_check": order["first_check"],
        }, at=at)
        effects["merged"].append({"order_id": order["id"], "record_id": record["id"],
                                  "support_count": order["support_count"]})

    def _merge_into_signal(self, signal: dict, record: dict, at: str) -> None:
        if any(row["id"] == record["id"] for row in signal["evidence"]):
            return
        signal["evidence"].append(dict(record))
        signal["support_count"] = len(signal["evidence"])
        signal["max_tail_score"] = max(signal["max_tail_score"], float(record["tail_score"]))
        self._emit("signal.evidence_merged", {
            "signal_id": signal["id"], "record_id": record["id"],
            "support_count": signal["support_count"],
        }, at=at)

    def _drain_queue(self, at: str, effects: dict) -> None:
        while self.quota_occupied() < self.policy.patrol_capacity:
            waiting = [s for s in self.signals.values() if s["status"] == "queued"]
            if not waiting:
                break
            signal = min(waiting, key=queue_rank)
            order = self._create_order(signal, at=at, source="queue_drain")
            effects["orders"].append(self.order_view(order))
            effects["drained"].append(order["id"])

    # ---- public commands: live ingestion ---------------------------------- #

    def ingest(self, rows: list[dict], *, received_at: Any = None,
                request_key: str | None = None) -> dict:
        """Ingest live session tallies; score, assign by event time, evaluate."""
        if request_key and request_key in self.request_keys:
            return dict(self.request_keys[request_key])
        at = iso_time(received_at, default=datetime.now(timezone.utc).isoformat())
        if not rows:
            raise StreamingError("At least one session row is required.")
        effects: dict[str, list] = {"observed": [], "crossings": [], "orders": [], "merged": [],
                                    "queued": [], "queued_updated": [], "drained": []}
        self._emit("sessions.received", {"count": len(rows), "received_at": at,
                                         "request_key": request_key}, at=at)
        for raw in rows:
            row = dict(raw)
            if not row.get("occurred_at"):
                row["occurred_at"] = at
            row["occurred_at"] = iso_time(row["occurred_at"])
            if row["station"] not in self.policy.stations:
                raise StreamingError(f"Station {row['station']!r} is not registered on this shift.")
            scored = score_rows(self.reference_rows, [row])[0]
            self._ingest_seq += 1
            scored["ingest_seq"] = self._ingest_seq
            seg = self.segment_for_time(scored["station"], scored["occurred_at"])
            seg["records"].append(scored)
            seg["live_looks"] += 1
            line, alpha, _info = self.line_for(seg["index"], seg["live_looks"])
            crossed = scored["tail_score"] > line
            effects["observed"].append({
                "id": scored["id"], "station": scored["station"], "segment_id": seg["id"],
                "occurred_at": scored["occurred_at"], "tail_score": scored["tail_score"],
                "look_index": seg["live_looks"], "alpha": alpha, "threshold": line, "crossed": crossed,
            })
            if crossed:
                self._handle_crossing(scored, seg, at=at, look_index=seg["live_looks"],
                                      source="live", effects=effects)
        result = {"shift_id": self.shift_id, "at": at, **effects, "quota": self.quota_view()}
        if request_key:
            self.request_keys[request_key] = result
        return result

    # ---- public commands: late backfill ----------------------------------- #

    def submit_backfill(self, rows: list[dict], *, received_at: Any = None,
                        batch_id: str | None = None, note: str | None = None) -> dict:
        """Stage late-arriving records; they are only applied on confirmation."""
        at = iso_time(received_at, default=datetime.now(timezone.utc).isoformat())
        bid = batch_id or new_id("bf")
        if bid in self.batches:
            raise StreamingError(f"Backfill batch {bid} already exists.")
        if not rows:
            raise StreamingError("Backfill batch must contain session rows.")
        prepared = []
        for raw in rows:
            row = dict(raw)
            if not row.get("occurred_at"):
                raise StreamingError("Late records must carry occurred_at (occurrence time).")
            row["occurred_at"] = iso_time(row["occurred_at"])
            if row["station"] not in self.policy.stations:
                raise StreamingError(f"Station {row['station']!r} is not registered on this shift.")
            prepared.append(row)
        scored = score_rows(self.reference_rows, prepared)
        for rec in scored:
            self._ingest_seq += 1
            rec["ingest_seq"] = self._ingest_seq
        batch = {"id": bid, "shift_id": self.shift_id, "status": "received", "created_at": at,
                 "note": note, "records": scored, "confirmed_at": None, "result": None}
        self.batches[bid] = batch
        self._emit("backfill.submitted", {"batch_id": bid, "count": len(scored), "received_at": at,
                                          "ids": [r["id"] for r in scored], "note": note}, at=at)
        return self.batch_view(batch)

    def confirm_backfill(self, batch_id: str, *, confirmed_at: Any = None) -> dict:
        """Apply a confirmed backfill, replay by occurrence time and reconcile."""
        batch = self.batches.get(batch_id)
        if batch is None:
            raise OrderNotFound(f"Backfill batch {batch_id} was not found.")
        if batch["status"] == "confirmed":
            return batch["result"]
        at = iso_time(confirmed_at, default=datetime.now(timezone.utc).isoformat())
        affected: dict[str, dict] = {}
        for rec in batch["records"]:
            seg = self.segment_for_time(rec["station"], rec["occurred_at"])
            rec["source"] = "backfill"
            seg["records"].append(rec)
            affected[seg["id"]] = seg
        batch["status"] = "confirmed"
        batch["confirmed_at"] = at
        self._emit("backfill.confirmed", {
            "batch_id": batch_id, "confirmed_at": at,
            "affected_segments": sorted(affected), "count": len(batch["records"]),
        }, at=at)
        effects: dict[str, list] = {"rechecked": [], "withdrawn": [], "receipts_revoked": [],
                                    "orders": [], "queued": [], "drained": [], "segments_opened": []}
        for seg_id in sorted(affected):
            self._reconcile_segment(self.segments[seg_id], at=at, effects=effects)
        self._drain_queue(at, effects)
        result = {"shift_id": self.shift_id, "batch_id": batch_id, "at": at, **effects,
                  "quota": self.quota_view()}
        batch["result"] = result
        return result

    def _replay_segment(self, seg: dict) -> list[dict]:
        ordered = sorted(seg["records"], key=lambda r: (time_key(r["occurred_at"]), str(r["id"])))
        crossings = []
        for j, rec in enumerate(ordered, 1):
            alpha = self.policy.alpha_for_look(seg["index"], j)
            line, _info = calibration_line(self.calibration_scores, alpha, self.policy.calibration_method)
            if float(rec["tail_score"]) > line:
                crossings.append({"record_id": rec["id"], "look_index": j,
                                  "score": float(rec["tail_score"]), "threshold": line, "alpha": alpha,
                                  "occurred_at": rec["occurred_at"]})
        seg["replay"] = {"at": datetime.now(timezone.utc).isoformat(),
                         "order": [r["id"] for r in ordered], "crossings": crossings}
        return crossings

    def _reconcile_segment(self, seg: dict, *, at: str, effects: dict) -> None:
        crossings = self._replay_segment(seg)
        ordered_ids = seg["replay"]["order"]
        active = self._active_order_for_segment(seg["id"])
        if active is not None:
            trigger_index = ordered_ids.index(active["trigger_record_id"]) if active["trigger_record_id"] in ordered_ids else None
            trigger_crosses = any(c["record_id"] == active["trigger_record_id"] for c in crossings)
            earlier_cross = any(c["look_index"] is not None and trigger_index is not None
                                and c["look_index"] <= trigger_index for c in crossings)
            supported = bool(trigger_crosses or earlier_cross)
            judgment = {
                "at": at, "verdict": "sufficient" if supported else "insufficient",
                "trigger_record_id": active["trigger_record_id"], "trigger_event_index": trigger_index,
                "trigger_crosses_at_event_index": trigger_crosses,
                "replay_crossings": crossings,
                "rule": "event_time_replay_with_shared_alpha_schedule",
            }
            active["rechecks"].append(judgment)
            self._emit("order.rechecked", {
                "order_id": active["id"], "segment_id": seg["id"], "verdict": judgment["verdict"],
                "trigger_event_index": trigger_index, "crossings": len(crossings),
            }, at=at)
            effects["rechecked"].append({"order_id": active["id"], "status": active["status"],
                                         "verdict": judgment["verdict"]})
            if not supported and active["status"] == STATUS_DISPATCHED:
                self._withdraw_order(active, at=at, reason="backfill_evidence_insufficient",
                                     judgment=judgment, effects=effects)
            return
        queued = self._queued_signal_for_segment(seg["id"])
        if crossings:
            first = crossings[0]
            trigger_rec = next(r for r in seg["records"] if r["id"] == first["record_id"])
            crossing_records = [next(r for r in seg["records"] if r["id"] == c["record_id"]) for c in crossings]
            if queued is not None:
                queued["evidence"] = crossing_records
                queued["support_count"] = len(crossing_records)
                queued["max_tail_score"] = max(float(r["tail_score"]) for r in crossing_records)
                queued["trigger_record"] = dict(trigger_rec)
                queued["trigger_record_id"] = trigger_rec["id"]
                queued["threshold"] = first["threshold"]
                queued["alpha"] = first["alpha"]
                self._emit("signal.replayed", {"signal_id": queued["id"], "crossings": len(crossings)}, at=at)
            else:
                signal = self._make_signal(seg, crossing_records, trigger_rec, at=at,
                                           look_index=first["look_index"], source="backfill_replay")
                if self.quota_occupied() < self.policy.patrol_capacity:
                    order = self._create_order(signal, at=at, source="backfill_replay")
                    effects["orders"].append(self.order_view(order))
                else:
                    signal["status"] = "queued"
                    effects["queued"].append(self.signal_view(signal))
                    self._emit("signal.queued", {"signal_id": signal["id"], "reason": "backfill_replay_quota_full"}, at=at)
        # No crossings and no active order: nothing to dispatch.

    def _withdraw_order(self, order: dict, *, at: str, reason: str, judgment: dict,
                        effects: dict) -> None:
        if order["status"] != STATUS_DISPATCHED:
            raise OrderStateError(f"Only pending-arrival orders can be withdrawn; {order['id']} is {order['status']}.")
        order["status"] = STATUS_WITHDRAWN
        order["withdrawal"] = {"at": at, "reason": reason, "judgment": judgment}
        receipt = order["receipt"]
        receipt["status"] = "revoked"
        receipt["revoked_at"] = at
        receipt["revoke_reason"] = reason
        receipt["judgment"] = {"verdict": judgment["verdict"], "rule": judgment["rule"],
                               "trigger_event_index": judgment["trigger_event_index"],
                               "crossings": len(judgment["replay_crossings"])}
        signal = self.signals.get(order["signal_id"])
        if signal is not None:
            signal["status"] = "withdrawn"
        self._emit("order.withdrawn", {
            "order_id": order["id"], "station": order["station"], "segment_id": order["segment_id"],
            "reason": reason, "receipt_id": receipt["id"],
        }, at=at)
        self._emit("receipt.revoked", {
            "receipt_id": receipt["id"], "order_id": order["id"], "reason": reason,
            "new_judgment": receipt["judgment"],
        }, at=at)
        effects["withdrawn"].append({"order_id": order["id"], "receipt_id": receipt["id"],
                                    "reason": reason, "judgment": judgment["verdict"]})
        effects["receipts_revoked"].append({"receipt_id": receipt["id"], "order_id": order["id"]})

    # ---- public commands: arrival and repair receipt ----------------------- #

    def arrive_order(self, order_id: str, *, at: Any = None, note: str | None = None) -> dict:
        order = self.orders.get(order_id)
        if order is None:
            raise OrderNotFound(f"Order {order_id} was not found.")
        at_iso = iso_time(at, default=datetime.now(timezone.utc).isoformat())
        if order["status"] == STATUS_ARRIVED:
            return {"order": self.order_view(order), "idempotent": True}
        if order["status"] == STATUS_WITHDRAWN:
            raise OrderWithdrawn(order_id, order["receipt"]["id"],
                                 order["withdrawal"]["reason"] if order.get("withdrawal") else None)
        if order["status"] == STATUS_REPAIRED:
            raise OrderStateError(f"Order {order_id} is already repaired and its segment restarted.")
        order["status"] = STATUS_ARRIVED
        order["arrival"] = {"at": at_iso, "note": note}
        self._emit("order.arrived", {"order_id": order_id, "at": at_iso, "note": note,
                                     "quota_locked": True}, at=at_iso)
        return {"order": self.order_view(order), "idempotent": False}

    def record_repair(self, order_id: str, repaired_at: Any, *, note: str,
                      receipt_at: Any = None, arrived_at: Any = None) -> dict:
        """Confirm the station is fixed; restart monitoring at the REAL repair time."""
        order = self.orders.get(order_id)
        if order is None:
            raise OrderNotFound(f"Order {order_id} was not found.")
        if order["status"] == STATUS_WITHDRAWN:
            raise OrderWithdrawn(order_id, order["receipt"]["id"],
                                 order["withdrawal"]["reason"] if order.get("withdrawal") else None)
        repair_iso = iso_time(repaired_at)
        if repair_iso is None:
            raise StreamingError("repaired_at (actual repair time) is required.")
        at_iso = iso_time(receipt_at, default=datetime.now(timezone.utc).isoformat())
        if time_key(repair_iso) > time_key(at_iso):
            raise StreamingError("repaired_at cannot be later than the receipt time.")
        if order["status"] == STATUS_REPAIRED:
            existing = order.get("repair") or {}
            if existing.get("repaired_at") == repair_iso and existing.get("note") == note:
                return {"order": self.order_view(order), "segments_opened": [], "idempotent": True}
            raise OrderStateError(f"Order {order_id} already has a repair receipt.")
        if order["status"] == STATUS_DISPATCHED:
            # A repair receipt may be the first field feedback; record arrival too.
            arrival_iso = iso_time(arrived_at, default=at_iso)
            order["status"] = STATUS_ARRIVED
            order["arrival"] = {"at": arrival_iso, "note": "arrival implied by repair receipt"}
            self._emit("order.arrived", {"order_id": order_id, "at": arrival_iso,
                                         "note": "implied_by_repair_receipt", "quota_locked": True}, at=arrival_iso)
        order["status"] = STATUS_REPAIRED
        order["repair"] = {"repaired_at": repair_iso, "note": note, "receipt_at": at_iso}
        self._emit("order.repaired", {"order_id": order_id, "repaired_at": repair_iso,
                                      "receipt_at": at_iso, "note": note}, at=at_iso)
        seg = self.segments[order["segment_id"]]
        seg["ended_at"] = repair_iso
        next_index = seg["index"] + 1
        new_seg = self._open_segment(order["station"], next_index, repair_iso,
                                     reason="repair_receipt", repair_order_id=order_id)
        moved = self._rehome_records_after_repair(seg, new_seg, repair_iso, at=at_iso)
        effects = {"orders": [], "merged": [], "queued": [], "crossings": [], "drained": [],
                   "segments_opened": [self.segment_view(new_seg)], "moved_records": moved}
        for rec in moved:
            new_seg["live_looks"] += 1
            line, alpha, _info = self.line_for(new_seg["index"], new_seg["live_looks"])
            if float(rec["tail_score"]) > line:
                self._handle_crossing(rec, new_seg, at=at_iso, look_index=new_seg["live_looks"],
                                      source="post_repair_replay", effects=effects)
        self._drain_queue(at_iso, effects)
        return {"order": self.order_view(order), "idempotent": False, **effects}

    def _rehome_records_after_repair(self, old_seg: dict, new_seg: dict, repair_iso: str,
                                     *, at: str) -> list[dict]:
        """Move records occurring at/after the real repair time into the new segment."""
        boundary = time_key(repair_iso)
        moved, kept = [], []
        for rec in old_seg["records"]:
            if time_key(rec["occurred_at"]) >= boundary:
                moved.append(rec)
            else:
                kept.append(rec)
        old_seg["records"] = kept
        new_seg["records"].extend(moved)
        if moved:
            self._emit("segment.records_rehomed", {
                "from_segment": old_seg["id"], "to_segment": new_seg["id"],
                "repaired_at": repair_iso, "count": len(moved),
                "record_ids": [r["id"] for r in moved],
            }, at=at)
        return sorted(moved, key=lambda r: (time_key(r["occurred_at"]), str(r["id"])))

    # ---- read models ------------------------------------------------------ #

    def order_view(self, order: dict) -> dict:
        return dict(order)

    def signal_view(self, signal: dict) -> dict:
        return {k: v for k, v in signal.items() if k not in ("trigger_record",)}

    def segment_view(self, seg: dict) -> dict:
        return {k: v for k, v in seg.items() if k != "records"} | {
            "record_count": len(seg["records"]),
            "record_ids": [r["id"] for r in seg["records"]],
        }

    def batch_view(self, batch: dict) -> dict:
        return {k: v for k, v in batch.items() if k != "records"} | {
            "record_count": len(batch["records"]),
            "records": [{"id": r["id"], "station": r["station"], "occurred_at": r["occurred_at"],
                         "tail_score": r["tail_score"], "dominant_channel": r["dominant_channel"],
                         "dominant_tail": r["dominant_tail"]} for r in batch["records"]],
        }

    def list_orders(self, *, station: str | None = None, status: str | None = None) -> list[dict]:
        orders = list(self.orders.values())
        if station:
            orders = [o for o in orders if o["station"] == station]
        if status:
            orders = [o for o in orders if o["status"] == status]
        return sorted(orders, key=lambda o: (o["created_seq"], o["id"]))

    def read_basis(self, order_id: str) -> dict:
        """Read back the immutable original dispatch basis plus the event trail."""
        order = self.orders.get(order_id)
        if order is None:
            raise OrderNotFound(f"Order {order_id} was not found.")
        related = [e for e in self.events if e["payload"].get("order_id") == order_id
                   or e["payload"].get("receipt_id") == order["receipt"]["id"]]
        return {
            "order_id": order_id,
            "shift_id": self.shift_id,
            "status": order["status"],
            "basis": order["basis"],
            "receipt": order["receipt"],
            "arrival": order["arrival"],
            "repair": order["repair"],
            "withdrawal": order["withdrawal"],
            "rechecks": order["rechecks"],
            "event_trail": related,
        }

    def snapshot(self) -> dict:
        return {
            "shift_id": self.shift_id, "opened_at": self.opened_at,
            "policy": self.policy.to_dict(), "budget": self.budget_report(),
            "calibration": self.calibration_summary,
            "quota": self.quota_view(),
            "segments": [self.segment_view(seg) for seg in sorted(self.segments.values(),
                                                                   key=lambda s: (s["station"], s["index"]))],
            "orders": self.list_orders(),
            "queued_signals": [self.signal_view(s) for s in self.signals.values() if s["status"] == "queued"],
            "batches": [self.batch_view(b) for b in sorted(self.batches.values(), key=lambda b: b["created_at"])],
            "event_count": len(self.events),
        }


# --------------------------------------------------------------------------- #
# Functional convenience helpers for tests and lightweight integrations
# --------------------------------------------------------------------------- #

def open_shift(policy: ShiftPolicy | dict | None = None, *, reference_rows: list[dict],
               calibration_rows: list[dict], shift_id: str | None = None,
               opened_at: Any = None) -> ShiftMonitor:
    return ShiftMonitor(policy or ShiftPolicy(), reference_rows, calibration_rows,
                        shift_id=shift_id, opened_at=opened_at)


def simulate(policy: ShiftPolicy | dict, reference_rows: list[dict], calibration_rows: list[dict],
             actions: list[dict]) -> ShiftMonitor:
    """Drive a monitor from a scripted list of actions.

    Each action is ``{"op": "ingest"|"backfill"|"confirm"|"arrive"|"repair", ...}``
    with the keyword arguments of the matching :class:`ShiftMonitor` method.
    Useful for deterministic scenario tests.
    """
    monitor = open_shift(policy, reference_rows=reference_rows, calibration_rows=calibration_rows)
    for action in actions:
        op = action["op"]
        kwargs = {k: v for k, v in action.items() if k != "op"}
        if op == "ingest":
            monitor.ingest(**kwargs)
        elif op == "backfill":
            monitor.submit_backfill(**kwargs)
        elif op == "confirm":
            monitor.confirm_backfill(**kwargs)
        elif op == "arrive":
            monitor.arrive_order(**kwargs)
        elif op == "repair":
            monitor.record_repair(**kwargs)
        else:
            raise StreamingError(f"Unknown simulation op: {op!r}")
    return monitor


# --------------------------------------------------------------------------- #
# Compatibility aliases for common naming conventions
# --------------------------------------------------------------------------- #

StreamingMonitor = ShiftMonitor
StreamDispatcher = ShiftMonitor
ShiftDispatcher = ShiftMonitor
DispatchEngine = ShiftMonitor

ShiftMonitor.add_sessions = ShiftMonitor.ingest
ShiftMonitor.observe = ShiftMonitor.ingest
ShiftMonitor.mark_arrived = ShiftMonitor.arrive_order
ShiftMonitor.check_in = ShiftMonitor.arrive_order
ShiftMonitor.confirm_repair = ShiftMonitor.record_repair
ShiftMonitor.get_basis = ShiftMonitor.read_basis
ShiftMonitor.replay_backfill = ShiftMonitor.confirm_backfill

calibrate_threshold = calibration_line
score_stream_sessions = score_rows

__all__ = [
    "ShiftMonitor", "ShiftPolicy", "StreamingError", "OrderNotFound",
    "OrderStateError", "OrderWithdrawn", "ShiftMonitor", "StreamingMonitor",
    "StreamDispatcher", "ShiftDispatcher", "DispatchEngine",
    "calibration_line", "calibrate_threshold", "score_rows",
    "score_stream_sessions", "choose_first_check", "coerce_time", "iso_time",
    "canonical_json", "sha256_text", "fingerprint_rows", "new_id",
    "open_shift", "simulate", "DEFAULT_STATIONS", "ALPHA_SHIFT_DEFAULT",
    "PATROL_CAPACITY_DEFAULT", "MAX_SEGMENTS_DEFAULT", "MAX_LOOKS_DEFAULT",
    "SCHEDULE_LANE_SPEND", "SCHEDULE_GRID_BONFERRONI",
    "CAL_QUANTILE", "CAL_CONFORMAL", "STATUS_DISPATCHED", "STATUS_ARRIVED",
    "STATUS_REPAIRED", "STATUS_WITHDRAWN", "ACTIVE_STATUSES", "QUOTA_STATUSES",
]
