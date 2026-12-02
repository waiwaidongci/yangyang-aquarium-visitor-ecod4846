"""Transactional application services for streaming shift dispatch.

Concurrency model: every command opens one PostgreSQL transaction and takes a
``FOR UPDATE`` lock on the shift row. Backfill confirmation and order arrival
for the same shift are therefore linearized exactly like sequential calls to
the in-memory :class:`~src.domain.streaming.ShiftMonitor`; the engine's event
order is the chosen linearization order. The engine projection is persisted as
a JSON snapshot while its append-only event log is also stored row-by-row.
"""
from src.database import pool
from src.domain.streaming import (
    OrderNotFound, OrderWithdrawn, ShiftMonitor, ShiftPolicy, StreamingError,
    new_id,
)
from src.errors import Problem
from src.models import audit, streaming as store


def _policy(data) -> ShiftPolicy:
    return ShiftPolicy(
        alpha_shift=data.alpha_shift,
        patrol_capacity=data.patrol_capacity,
        stations=tuple(data.stations),
        max_segments_per_station=data.max_segments_per_station,
        schedule=data.schedule,
        max_looks_per_segment=data.max_looks_per_segment,
        calibration_method=data.calibration_method,
    )


def _summary(monitor: ShiftMonitor) -> dict:
    snap = monitor.snapshot()
    return {
        "shift_id": monitor.shift_id,
        "name": None,
        "quota": snap["quota"],
        "budget": snap["budget"],
        "orders_total": len(monitor.orders),
        "orders_by_status": {
            status: sum(1 for o in monitor.orders.values() if o["status"] == status)
            for status in ("dispatched", "arrived", "repaired", "withdrawn")
        },
        "queued": len(snap["queued_signals"]),
        "segments": len(monitor.segments),
        "events": len(monitor.events),
    }


def _load(conn, shift_id: str, *, lock: bool = False) -> tuple[dict, ShiftMonitor]:
    row = store.get_shift(conn, shift_id, lock=lock)
    if row is None:
        raise Problem(404, "stream_shift_missing", "Streaming shift was not found.")
    try:
        policy = ShiftPolicy.from_dict(row["policy"])
        monitor = ShiftMonitor.restore(policy, row["reference_rows"], row["calibration_rows"],
                                       row["state"])
    except (StreamingError, ValueError, KeyError) as exc:
        raise Problem(500, "stream_state_corrupt", f"Stored shift state could not be restored: {exc}") from None
    return row, monitor


def _persist(conn, row: dict, monitor: ShiftMonitor, before_seq: int) -> None:
    state = monitor.to_state()
    summary = _summary(monitor)
    summary["name"] = row["name"]
    store.save_state(conn, row["id"], state, summary)
    store.append_events(conn, row["id"], monitor.events[before_seq:])
    store.replace_order_projection(conn, row["id"], monitor.orders.values())


def _handle_engine_error(exc: Exception) -> Problem:
    if isinstance(exc, OrderWithdrawn):
        return Problem(409, "order_withdrawn",
                       f"Order {exc.order_id} was withdrawn by backfill recomputation; "
                       f"its dispatch receipt {exc.receipt_id} was recalled.")
    if isinstance(exc, OrderNotFound):
        return Problem(404, "stream_order_missing", str(exc))
    if isinstance(exc, StreamingError):
        return Problem(422, "stream_rule_violation", str(exc))
    return Problem(422, "stream_invalid", str(exc))


def create_shift(data, actor_id) -> dict:
    policy = _policy(data)
    reference_rows = [row.model_dump() for row in data.reference_rows]
    calibration_rows = [row.model_dump() for row in data.calibration_rows]
    shift_id = new_id("shift")
    monitor = ShiftMonitor(policy, reference_rows, calibration_rows,
                           shift_id=shift_id, opened_at=data.opened_at, actor=str(actor_id))
    summary = _summary(monitor)
    summary["name"] = data.name
    with pool.connection() as conn:
        store.insert_shift(conn, shift_id, data.name, policy.to_dict(), reference_rows,
                           calibration_rows, monitor.to_state(), summary, actor_id)
        store.append_events(conn, shift_id, monitor.events)
        store.replace_order_projection(conn, shift_id, monitor.orders.values())
        audit.record(conn, actor_id, "stream_shift.opened", shift_id,
                     {"name": data.name, "alpha_shift": policy.alpha_shift,
                      "patrol_capacity": policy.patrol_capacity, "stations": list(policy.stations),
                      "reference_rows": len(reference_rows), "calibration_rows": len(calibration_rows)})
    return detail(shift_id)


def list_shifts(limit: int, offset: int) -> list[dict]:
    with pool.connection() as conn:
        return store.list_shifts(conn, limit, offset)


def detail(shift_id: str) -> dict:
    with pool.connection() as conn:
        _row, monitor = _load(conn, shift_id)
    return monitor.snapshot()


def events(shift_id: str) -> dict:
    with pool.connection() as conn:
        _row, monitor = _load(conn, shift_id)
    return {"shift_id": shift_id, "events": monitor.events}


def ingest_sessions(shift_id: str, data, actor_id, request_key: str | None = None) -> dict:
    rows = [row.model_dump() for row in data.rows]
    with pool.connection() as conn:
        _row, monitor = _load(conn, shift_id, lock=True)
        before_seq = monitor._seq
        try:
            result = monitor.ingest(rows, received_at=data.received_at, request_key=request_key)
        except (StreamingError, ValueError) as exc:
            raise _handle_engine_error(exc) from None
        _persist(conn, _row, monitor, before_seq)
        audit.record(conn, actor_id, "stream_sessions.ingested", shift_id,
                     {"rows": len(rows), "crossings": len(result["crossings"]),
                      "orders": len(result["orders"]), "queued": len(result["queued"])})
    return result


def submit_backfill(shift_id: str, data, actor_id) -> dict:
    rows = [row.model_dump() for row in data.rows]
    with pool.connection() as conn:
        _row, monitor = _load(conn, shift_id, lock=True)
        before_seq = monitor._seq
        try:
            batch = monitor.submit_backfill(rows, received_at=data.received_at, note=data.note)
        except (StreamingError, ValueError) as exc:
            raise _handle_engine_error(exc) from None
        _persist(conn, _row, monitor, before_seq)
        audit.record(conn, actor_id, "stream_backfill.submitted", shift_id,
                     {"batch_id": batch["id"], "rows": batch["record_count"]})
    return batch


def confirm_backfill(shift_id: str, batch_id: str, actor_id) -> dict:
    with pool.connection() as conn:
        _row, monitor = _load(conn, shift_id, lock=True)
        before_seq = monitor._seq
        try:
            result = monitor.confirm_backfill(batch_id)
        except (StreamingError, ValueError) as exc:
            raise _handle_engine_error(exc) from None
        _persist(conn, _row, monitor, before_seq)
        audit.record(conn, actor_id, "stream_backfill.confirmed", shift_id,
                     {"batch_id": batch_id, "withdrawn": len(result["withdrawn"]),
                      "receipts_revoked": len(result["receipts_revoked"]),
                      "new_orders": len(result["orders"])})
    return result


def _monitor_for_order(conn, order_id: str, *, lock_shift: bool = False):
    projection = store.shift_for_order(conn, order_id)
    if projection is None:
        raise Problem(404, "stream_order_missing", f"Order {order_id} was not found.")
    return _load(conn, projection["shift_id"], lock=lock_shift), projection["shift_id"]


def arrive_order(order_id: str, data, actor_id) -> dict:
    with pool.connection() as conn:
        (_row, monitor), shift_id = _monitor_for_order(conn, order_id, lock_shift=True)
        before_seq = monitor._seq
        try:
            result = monitor.arrive_order(order_id, at=data.at, note=data.note)
        except (StreamingError, ValueError) as exc:
            raise _handle_engine_error(exc) from None
        _persist(conn, _row, monitor, before_seq)
        audit.record(conn, actor_id, "stream_order.arrived", order_id,
                     {"shift_id": shift_id, "idempotent": result.get("idempotent", False)})
    return result


def record_repair(order_id: str, data, actor_id) -> dict:
    with pool.connection() as conn:
        (_row, monitor), shift_id = _monitor_for_order(conn, order_id, lock_shift=True)
        before_seq = monitor._seq
        try:
            result = monitor.record_repair(
                order_id, data.repaired_at, note=data.note,
                receipt_at=data.receipt_at, arrived_at=data.arrived_at,
            )
        except (StreamingError, ValueError) as exc:
            raise _handle_engine_error(exc) from None
        _persist(conn, _row, monitor, before_seq)
        audit.record(conn, actor_id, "stream_order.repaired", order_id,
                     {"shift_id": shift_id, "repaired_at": data.repaired_at.isoformat(),
                      "segments_opened": len(result.get("segments_opened", []))})
    return result


def order_detail(order_id: str) -> dict:
    with pool.connection() as conn:
        (_row, monitor), _shift_id = _monitor_for_order(conn, order_id)
        try:
            return monitor.read_basis(order_id)
        except OrderNotFound as exc:
            raise Problem(404, "stream_order_missing", str(exc)) from None
