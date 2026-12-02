"""Opt-in integration test against a real PostgreSQL.

Runs only when ``STREAMING_DB_URL`` is set (e.g.
``STREAMING_DB_URL=postgresql://lab@localhost:5432/lab pytest``). It exercises
the transactional service layer, migration 002, JSONB snapshot persistence and
the withdrawal/409 path through the real pool. Without the variable the module
is skipped so the default unit suite needs no database.
"""
import os
import uuid

import pytest

pytestmark = pytest.mark.skipif(
    not os.environ.get("STREAMING_DB_URL"),
    reason="Set STREAMING_DB_URL to run the PostgreSQL integration test.",
)


def test_service_layer_persists_shift_and_withdrawal():
    from src.database import migrate, pool
    from src.errors import Problem
    from src.domain.streaming import ShiftPolicy
    from src.schemas.streaming import (
        ArrivalInput, BackfillCreate, SessionIngest, ShiftCreate,
    )
    from src.services import streaming as svc
    from conftest import find_marginal, normal_rows

    pool.open(wait=True)
    try:
        migrate()
        actor_id = uuid.uuid4()
        with pool.connection() as conn:
            conn.execute(
                "INSERT INTO users(id,username,role,password_hash) VALUES (%s,%s,'analyst','x:y')",
                (actor_id, f"pytest-{actor_id.hex[:12]}"),
            )

        reference = normal_rows(240, 101)
        calibration = normal_rows(800, 202)
        measures = lambda rows: [{k: r[k] for k in ("dwell_s", "button_presses", "segments_played")} for r in rows]
        payload = ShiftCreate(
            name="pytest streaming db", opened_at="2026-12-02T08:00:00+00:00",
            alpha_shift=0.05, patrol_capacity=2, stations=["QC-1"],
            max_segments_per_station=1,
            reference_rows=measures(reference), calibration_rows=measures(calibration),
        )
        created = svc.create_shift(payload, actor_id)
        shift_id = created["shift_id"]

        policy = ShiftPolicy(alpha_shift=0.05, patrol_capacity=2,
                             stations=("QC-1",), max_segments_per_station=1)
        marginal, _score, _low, _high = find_marginal(policy, reference, calibration, n_late=6)
        marginal["id"] = "DB-MARG"
        ingested = svc.ingest_sessions(
            shift_id,
            SessionIngest(rows=[marginal], received_at="2026-12-02T08:31:00+00:00"),
            actor_id,
        )
        order_id = ingested["orders"][0]["id"]

        late = normal_rows(6, 909, start_min=1)
        for i, row in enumerate(late):
            row["id"] = f"DB-LATE-{i + 1}"
        batch = svc.submit_backfill(
            shift_id,
            BackfillCreate(rows=late, received_at="2026-12-02T10:00:00+00:00"),
            actor_id,
        )
        confirmed = svc.confirm_backfill(shift_id, batch["id"], actor_id)
        assert len(confirmed["withdrawn"]) == 1
        assert confirmed["withdrawn"][0]["order_id"] == order_id
        assert confirmed["receipts_revoked"]

        with pytest.raises(Problem) as excinfo:
            svc.arrive_order(order_id, ArrivalInput(at="2026-12-02T10:05:00+00:00"), actor_id)
        assert excinfo.value.status == 409
        assert excinfo.value.code == "order_withdrawn"

        detail = svc.detail(shift_id)
        assert any(o["id"] == order_id and o["status"] == "withdrawn" for o in detail["orders"])
        events = svc.events(shift_id)["events"]
        assert any(e["type"] == "receipt.revoked" for e in events)

        with pool.connection() as conn:
            row = conn.execute(
                "SELECT status FROM stream_orders WHERE id=%s", (order_id,),
            ).fetchone()
            assert row["status"] == "withdrawn"
    finally:
        pool.close()
