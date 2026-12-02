"""HTTP surface for streaming shift dispatch (边收会话边派复看)."""
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Query

from src.cache import write_allowed
from src.enums import Role
from src.errors import Problem
from src.schemas.streaming import (
    ArrivalInput,
    BackfillCreate,
    RepairReceiptInput,
    SessionIngest,
    ShiftCreate,
)
from src.security import current_user, require
from src.services import streaming as service

router = APIRouter(prefix="/streaming", tags=["Streaming shift dispatch"])


@router.post("/shifts", status_code=201)
def create_shift(
    data: ShiftCreate,
    user=Depends(require(Role.ANALYST)),
):
    if not write_allowed(f"stream-shift:{user['id']}", 10):
        raise Problem(429, "stream_shift_limited", "Shift creation quota reached.")
    return service.create_shift(data, user["id"])


@router.get("/shifts")
def list_shifts(
    limit: Annotated[int, Query(ge=1, le=100)] = 30,
    offset: Annotated[int, Query(ge=0)] = 0,
    _user=Depends(current_user),
):
    return service.list_shifts(limit, offset)


@router.get("/shifts/{shift_id}")
def shift_detail(shift_id: str, _user=Depends(current_user)):
    return service.detail(shift_id)


@router.get("/shifts/{shift_id}/events")
def shift_events(shift_id: str, _user=Depends(current_user)):
    return service.events(shift_id)


@router.post("/shifts/{shift_id}/sessions")
def ingest_sessions(
    shift_id: str,
    data: SessionIngest,
    key: Annotated[str | None, Header(alias="Idempotency-Key", min_length=1, max_length=96)] = None,
    user=Depends(require(Role.ANALYST)),
):
    if not write_allowed(f"stream-ingest:{user['id']}", 120):
        raise Problem(429, "stream_ingest_limited", "Session ingestion quota reached.")
    return service.ingest_sessions(shift_id, data, user["id"], key)


@router.post("/shifts/{shift_id}/backfills", status_code=201)
def submit_backfill(
    shift_id: str,
    data: BackfillCreate,
    user=Depends(require(Role.ANALYST)),
):
    if not write_allowed(f"stream-backfill:{user['id']}", 60):
        raise Problem(429, "stream_backfill_limited", "Backfill quota reached.")
    return service.submit_backfill(shift_id, data, user["id"])


@router.post("/shifts/{shift_id}/backfills/{batch_id}/confirm")
def confirm_backfill(
    shift_id: str,
    batch_id: str,
    user=Depends(require(Role.ANALYST)),
):
    if not write_allowed(f"stream-backfill-confirm:{user['id']}", 60):
        raise Problem(429, "stream_backfill_limited", "Backfill confirmation quota reached.")
    return service.confirm_backfill(shift_id, batch_id, user["id"])


@router.post("/shifts/{shift_id}/orders/{order_id}/arrival")
def nested_arrival(
    shift_id: str,
    order_id: str,
    data: ArrivalInput,
    user=Depends(require(Role.REVIEWER)),
):
    if not write_allowed(f"stream-arrival:{user['id']}", 120):
        raise Problem(429, "stream_arrival_limited", "Arrival updates quota reached.")
    return service.arrive_order(order_id, data, user["id"])


@router.post("/shifts/{shift_id}/orders/{order_id}/repair-receipt")
def nested_repair(
    shift_id: str,
    order_id: str,
    data: RepairReceiptInput,
    user=Depends(require(Role.REVIEWER)),
):
    if not write_allowed(f"stream-repair:{user['id']}", 120):
        raise Problem(429, "stream_repair_limited", "Repair receipts quota reached.")
    return service.record_repair(order_id, data, user["id"])


@router.get("/orders/{order_id}/basis")
def order_basis(order_id: str, _user=Depends(current_user)):
    return service.order_detail(order_id)


@router.post("/orders/{order_id}/arrival")
def arrival(order_id: str, data: ArrivalInput, user=Depends(require(Role.REVIEWER))):
    if not write_allowed(f"stream-arrival:{user['id']}", 120):
        raise Problem(429, "stream_arrival_limited", "Arrival updates quota reached.")
    return service.arrive_order(order_id, data, user["id"])


@router.post("/orders/{order_id}/repair-receipt")
def repair_receipt(order_id: str, data: RepairReceiptInput, user=Depends(require(Role.REVIEWER))):
    if not write_allowed(f"stream-repair:{user['id']}", 120):
        raise Problem(429, "stream_repair_limited", "Repair receipts quota reached.")
    return service.record_repair(order_id, data, user["id"])
