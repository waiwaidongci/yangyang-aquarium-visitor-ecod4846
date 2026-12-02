"""Route/schema/role wiring tests for the streaming API.

The PostgreSQL/Redis-backed service is replaced by an in-memory engine adapter
so the HTTP layer (routing, pydantic contracts, role guards, status codes) is
exercised without external services. Domain semantics are covered in
test_streaming_spec.py.
"""
import uuid

import pytest
from fastapi.testclient import TestClient

from src.app import app
from src.domain.streaming import ShiftMonitor, ShiftPolicy
from src.routes import streaming as routes_streaming
from src.security import current_user
from src.services import streaming as svc
from conftest import normal_rows, strong_row


def user(role: str) -> dict:
    return {"id": uuid.uuid4(), "username": role, "role": role, "active": True}


@pytest.fixture()
def client(monkeypatch):
    mem: dict[str, ShiftMonitor] = {}

    def policy_from(data) -> ShiftPolicy:
        return ShiftPolicy(
            alpha_shift=data.alpha_shift, patrol_capacity=data.patrol_capacity,
            stations=tuple(data.stations), max_segments_per_station=data.max_segments_per_station,
            schedule=data.schedule, max_looks_per_segment=data.max_looks_per_segment,
            calibration_method=data.calibration_method,
        )

    def fake_create(data, actor_id):
        monitor = ShiftMonitor(
            policy_from(data),
            [row.model_dump() for row in data.reference_rows],
            [row.model_dump() for row in data.calibration_rows],
            shift_id="shift-api-1", opened_at=data.opened_at, actor=str(actor_id),
        )
        mem[monitor.shift_id] = monitor
        return monitor.snapshot()

    def fake_detail(shift_id):
        return mem[shift_id].snapshot()

    def fake_events(shift_id):
        return {"shift_id": shift_id, "events": mem[shift_id].events}

    def fake_list(limit, offset):
        return [{"id": sid, "name": "API shift", "created_at": None} for sid in mem]

    def fake_ingest(shift_id, data, actor_id, request_key=None):
        return mem[shift_id].ingest([row.model_dump() for row in data.rows],
                                    received_at=data.received_at, request_key=request_key)

    def fake_submit_backfill(shift_id, data, actor_id):
        return mem[shift_id].submit_backfill(
            [row.model_dump() for row in data.rows], received_at=data.received_at, note=data.note)

    def fake_confirm(shift_id, batch_id, actor_id):
        return mem[shift_id].confirm_backfill(batch_id)

    def _order_monitor(order_id):
        for monitor in mem.values():
            if order_id in monitor.orders:
                return monitor
        raise KeyError(order_id)

    def fake_arrive(order_id, data, actor_id):
        return _order_monitor(order_id).arrive_order(order_id, at=data.at, note=data.note)

    def fake_repair(order_id, data, actor_id):
        return _order_monitor(order_id).record_repair(
            order_id, data.repaired_at, note=data.note,
            receipt_at=data.receipt_at, arrived_at=data.arrived_at)

    def fake_basis(order_id):
        return _order_monitor(order_id).read_basis(order_id)

    monkeypatch.setattr(svc, "create_shift", fake_create)
    monkeypatch.setattr(svc, "detail", fake_detail)
    monkeypatch.setattr(svc, "events", fake_events)
    monkeypatch.setattr(svc, "list_shifts", fake_list)
    monkeypatch.setattr(svc, "ingest_sessions", fake_ingest)
    monkeypatch.setattr(svc, "submit_backfill", fake_submit_backfill)
    monkeypatch.setattr(svc, "confirm_backfill", fake_confirm)
    monkeypatch.setattr(svc, "arrive_order", fake_arrive)
    monkeypatch.setattr(svc, "record_repair", fake_repair)
    monkeypatch.setattr(svc, "order_detail", fake_basis)
    monkeypatch.setattr(routes_streaming, "write_allowed", lambda *a, **k: True)

    app.dependency_overrides[current_user] = lambda: user("analyst")
    test_client = TestClient(app)
    yield test_client, mem
    app.dependency_overrides.clear()


def _shift_payload():
    ref = normal_rows(120, 101)
    cal = normal_rows(120, 202)
    measures = lambda rows: [{k: r[k] for k in ("dwell_s", "button_presses", "segments_played")} for r in rows]
    return {
        "name": "API 班次 A16",
        "opened_at": "2026-12-02T08:00:00+00:00",
        "alpha_shift": 0.05,
        "patrol_capacity": 5,
        "stations": ["QC-1"],
        "max_segments_per_station": 2,
        "reference_rows": measures(ref),
        "calibration_rows": measures(cal),
    }


def test_streaming_routes_are_registered():
    paths = {route.path for route in app.routes}
    for expected in (
        "/api/streaming/shifts",
        "/api/streaming/shifts/{shift_id}",
        "/api/streaming/shifts/{shift_id}/events",
        "/api/streaming/shifts/{shift_id}/sessions",
        "/api/streaming/shifts/{shift_id}/backfills",
        "/api/streaming/shifts/{shift_id}/backfills/{batch_id}/confirm",
        "/api/streaming/orders/{order_id}/basis",
        "/api/streaming/orders/{order_id}/arrival",
        "/api/streaming/orders/{order_id}/repair-receipt",
    ):
        assert expected in paths, expected


def test_full_streaming_http_happy_path_and_role_guards(client):
    test_client, mem = client

    created = test_client.post("/api/streaming/shifts", json=_shift_payload())
    assert created.status_code == 201, created.text
    shift = created.json()
    assert shift["shift_id"] == "shift-api-1"
    assert shift["quota"]["capacity"] == 5

    listing = test_client.get("/api/streaming/shifts?limit=10&offset=0")
    assert listing.status_code == 200 and listing.json()[0]["id"] == "shift-api-1"

    detail = test_client.get("/api/streaming/shifts/shift-api-1")
    assert detail.status_code == 200 and detail.json()["policy"]["alpha_shift"] == 0.05

    events = test_client.get("/api/streaming/shifts/shift-api-1/events")
    assert events.status_code == 200
    assert any(e["type"] == "shift.opened" for e in events.json()["events"])

    session_payload = {"rows": [strong_row("API-ANOM-1", "QC-1", "2026-12-02T09:05:00+00:00")],
                      "received_at": "2026-12-02T09:05:01+00:00"}
    ingested = test_client.post("/api/streaming/shifts/shift-api-1/sessions", json=session_payload)
    assert ingested.status_code == 200, ingested.text
    orders = ingested.json()["orders"]
    assert len(orders) == 1
    order_id = orders[0]["id"]

    basis = test_client.get(f"/api/streaming/orders/{order_id}/basis")
    assert basis.status_code == 200
    assert basis.json()["basis"]["trigger"]["record_id"] == "API-ANOM-1"

    # Analyst cannot record field arrival (reviewer-only action).
    denied = test_client.post(f"/api/streaming/orders/{order_id}/arrival",
                              json={"at": "2026-12-02T09:20:00+00:00"})
    assert denied.status_code == 403

    # Analyst submits and confirms a late backfill while the order is still pending.
    backfill = test_client.post(
        "/api/streaming/shifts/shift-api-1/backfills",
        json={"rows": [normal_rows(2, 606)[0] | {"id": "API-LATE-1",
                                                 "occurred_at": "2026-12-02T08:05:00+00:00"}],
              "received_at": "2026-12-02T10:00:00+00:00", "note": "late tally"})
    assert backfill.status_code == 201, backfill.text
    batch_id = backfill.json()["id"]
    confirmed = test_client.post(
        f"/api/streaming/shifts/shift-api-1/backfills/{batch_id}/confirm")
    assert confirmed.status_code == 200, confirmed.text
    assert "rechecked" in confirmed.json()

    # Reviewer can arrive and confirm the repair with the real repair time.
    app.dependency_overrides[current_user] = lambda: user("reviewer")
    arrived = test_client.post(f"/api/streaming/orders/{order_id}/arrival",
                               json={"at": "2026-12-02T09:20:00+00:00", "note": "patrol on site"})
    assert arrived.status_code == 200, arrived.text
    assert arrived.json()["order"]["status"] == "arrived"

    repaired = test_client.post(
        f"/api/streaming/orders/{order_id}/repair-receipt",
        json={"repaired_at": "2026-12-02T09:25:00+00:00", "note": "controller replaced",
              "receipt_at": "2026-12-02T10:05:00+00:00"})
    assert repaired.status_code == 200, repaired.text
    body = repaired.json()
    assert body["order"]["status"] == "repaired"
    assert body["segments_opened"][0]["started_at"] == "2026-12-02T09:25:00+00:00"
    assert "shift-api-1" in mem


def test_streaming_schema_validation(client):
    test_client, _mem = client
    bad_alpha = _shift_payload()
    bad_alpha["alpha_shift"] = 0.0
    response = test_client.post("/api/streaming/shifts", json=bad_alpha)
    assert response.status_code == 422

    bad_measure = {"rows": [{
        "id": "BAD-1", "station": "QC-1", "session_window": "opening",
        "occurred_at": "2026-12-02T09:05:00+00:00",
        "dwell_s": 0, "button_presses": 0, "segments_played": 0}]}
    # Create a shift first with the analyst override.
    created = test_client.post("/api/streaming/shifts", json=_shift_payload())
    assert created.status_code == 201
    response = test_client.post("/api/streaming/shifts/shift-api-1/sessions", json=bad_measure)
    assert response.status_code == 422

    missing_time = {"rows": [{
        "id": "BAD-2", "station": "QC-1", "session_window": "opening",
        "dwell_s": 10.0, "button_presses": 0, "segments_played": 0}]}
    response = test_client.post("/api/streaming/shifts/shift-api-1/sessions", json=missing_time)
    assert response.status_code == 422
