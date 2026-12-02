"""Deterministic specification tests for the streaming re-review dispatch.

Every clause of the shift handoff request is exercised here with fixed seeds:
approved tail scoring reuse, independent-normal calibration, shared shift alpha
cap with repeated looks, quota dispatch, repair restart at the real repair
time, event-time backfill recomputation, withdraw/recall vs arrival lock,
concurrent ordering, and immutable dispatch basis readback.
"""
import json

import numpy as np
import pytest

from src.domain.algorithm import FIELDS, contributions
from src.domain.streaming import (
    CAL_CONFORMAL,
    SCHEDULE_GRID_BONFERRONI,
    OrderNotFound,
    OrderWithdrawn,
    ShiftMonitor,
    ShiftPolicy,
    StreamingError,
    calibration_line,
    score_rows,
)
from conftest import find_marginal, normal_rows, strong_row

OPENED = "2026-12-02T08:00:00+00:00"


# --------------------------------------------------------------------------- #
# 1. Approved tail scoring is reused with a fixed reference
# --------------------------------------------------------------------------- #

def test_scoring_matches_approved_contributions_and_is_stream_invariant(reference_rows, calibration_rows):
    scored = score_rows(reference_rows, calibration_rows[:6])
    ref = np.asarray([[r[f] for f in FIELDS] for r in reference_rows], dtype=float)
    few = np.asarray([[r[f] for f in FIELDS] for r in calibration_rows[:6]], dtype=float)
    weights, _left, _right = contributions(ref, few)
    expected = weights.sum(axis=1)
    assert np.allclose([r["tail_score"] for r in scored], expected)
    for row in scored:
        assert row["dominant_channel"] in FIELDS
        assert row["dominant_tail"] in ("low", "high")
        assert isinstance(row["dominant_reading"], (int, float))

    # A row's score is unchanged by other incoming rows because the reference is fixed.
    target = strong_row("INV-1")
    alone = score_rows(reference_rows, [target])[0]["tail_score"]
    with_others = score_rows(reference_rows, [target, *normal_rows(20, 4242)])[0]["tail_score"]
    assert alone == with_others


# --------------------------------------------------------------------------- #
# 2. Independent normal calibration + one shared shift cap
# --------------------------------------------------------------------------- #

def test_calibration_line_quantile_and_conformal(reference_rows, calibration_rows):
    scores = [r["tail_score"] for r in score_rows(reference_rows, calibration_rows)]
    line, info = calibration_line(scores, 0.01, "quantile")
    assert line == pytest.approx(float(np.quantile(scores, 0.99)))
    assert info["calibration_rows"] == len(calibration_rows)
    line_c, info_c = calibration_line(scores, 0.01, CAL_CONFORMAL)
    assert line_c in sorted(scores)
    assert 1 <= info_c["order_rank"] <= len(scores)
    with pytest.raises(StreamingError):
        calibration_line([], 0.05)
    with pytest.raises(StreamingError):
        calibration_line(scores, 0.0)


def test_shared_alpha_budget_telescopes_across_station_segment_lanes():
    policy = ShiftPolicy(alpha_shift=0.05, stations=("QC-1", "QC-2"),
                         max_segments_per_station=2)
    assert policy.lane_count == 4
    # Within one lane the telescope weights sum to 1.
    lane_total = sum(policy.alpha_for_look(0, j) for j in range(1, 100001))
    # Partial telescope sum beta*(1 - 1/(N+1)); close to the full lane budget beta.
    assert lane_total == pytest.approx(policy.alpha_shift / policy.lane_count, rel=1e-4)
    # Every lane draws from the SAME cap; the union bound over all lanes stays <= alpha.
    per_lane_partial = sum(policy.alpha_for_look(0, j) for j in range(1, 64))
    worst_case = policy.lane_count * per_lane_partial
    assert worst_case < policy.alpha_shift

    grid = ShiftPolicy(alpha_shift=0.10, stations=("QC-1", "QC-2", "QC-3"),
                       max_segments_per_station=3, schedule=SCHEDULE_GRID_BONFERRONI,
                       max_looks_per_segment=10)
    assert grid.alpha_for_look(1, 1) == pytest.approx(0.10 / (3 * 3 * 10))
    assert grid.alpha_for_look(1, 99) == grid.alpha_for_look(1, 1)

    with pytest.raises(StreamingError):
        ShiftPolicy(alpha_shift=0.0)
    with pytest.raises(StreamingError):
        ShiftPolicy(patrol_capacity=-1)
    with pytest.raises(StreamingError):
        ShiftPolicy(stations=("QC-1", "QC-1"))


# --------------------------------------------------------------------------- #
# 3. Normal-only repeated viewing must not dispatch any normal station
# --------------------------------------------------------------------------- #

def test_seeded_normal_shift_dispatches_nothing(reference_rows, calibration_rows):
    policy = ShiftPolicy(alpha_shift=0.05, patrol_capacity=500)  # quota cannot mask crossings
    monitor = ShiftMonitor(policy, reference_rows, calibration_rows,
                           shift_id="normal-shift", opened_at=OPENED)
    batch = []
    for station_index, station in enumerate(policy.stations):
        batch.extend(normal_rows(18, seed=700 + station_index, station=station, start_min=station_index))
    result = monitor.ingest(batch, received_at="2026-12-02T08:40:00+00:00")
    assert result["orders"] == []
    assert all(not item["crossed"] for item in result["observed"])
    assert monitor.orders == {}
    assert monitor.quota_view()["occupied"] == 0
    assert not [e for e in monitor.events if e["type"] == "look.crossed"]


# --------------------------------------------------------------------------- #
# 4. Crossing dispatches per quota and the original basis is readable
# --------------------------------------------------------------------------- #

def test_crossing_creates_order_and_immutable_basis(reference_rows, calibration_rows,
                                                    single_station_policy):
    monitor = ShiftMonitor(single_station_policy, reference_rows, calibration_rows,
                           shift_id="basis-shift", opened_at=OPENED)
    result = monitor.ingest([strong_row("ANOM-1")], received_at="2026-12-02T09:05:01+00:00")
    assert len(result["orders"]) == 1
    order = result["orders"][0]
    assert order["status"] == "dispatched"
    assert order["station"] == "QC-1"
    assert order["segment_id"] == "QC-1#seg-0"
    assert order["slot_no"] == 1
    assert order["receipt"]["status"] == "issued"
    assert order["first_check"] == "start_prompt"

    basis = order["basis"]
    assert basis["policy"]["alpha_shift"] == 0.05
    assert basis["calibration"]["fingerprint"] == monitor.calibration_fingerprint
    assert basis["reference"]["fingerprint"] == monitor.reference_fingerprint
    assert basis["trigger"]["record_id"] == "ANOM-1"
    assert basis["trigger"]["measures"] == {"dwell_s": 8.0, "button_presses": 0, "segments_played": 0}
    assert basis["trigger"]["alpha"] == pytest.approx(single_station_policy.alpha_for_look(0, 1))
    assert basis["trigger"]["threshold"] == pytest.approx(monitor.line_for(0, 1)[0])
    digest = basis["basis_digest"]
    assert len(digest) == 64
    recomputed = __import__("src.domain.streaming", fromlist=["canonical_json", "sha256_text"])
    body = {k: v for k, v in basis.items() if k != "basis_digest"}
    assert recomputed.sha256_text(recomputed.canonical_json(body)) == digest

    readback = monitor.read_basis(order["id"])
    assert readback["basis"] is basis
    assert [e["type"] for e in readback["event_trail"]].count("order.dispatched") == 1
    assert "receipt.issued" in [e["type"] for e in readback["event_trail"]]
    # State is JSON-serializable (as the PostgreSQL snapshot will be).
    json.dumps(monitor.to_state(), allow_nan=False)


# --------------------------------------------------------------------------- #
# 5. Same station+segment merges evidence; different stations get separate orders
# --------------------------------------------------------------------------- #

def test_same_segment_merges_but_stations_split(reference_rows, calibration_rows):
    policy = ShiftPolicy(alpha_shift=0.05, patrol_capacity=5, stations=("QC-1", "QC-2"))
    monitor = ShiftMonitor(policy, reference_rows, calibration_rows, opened_at=OPENED)
    r1 = monitor.ingest([strong_row("A-1", "QC-1", "2026-12-02T09:05:00+00:00")],
                        received_at="2026-12-02T09:05:01+00:00")
    o1 = r1["orders"][0]
    r2 = monitor.ingest([strong_row("A-2", "QC-1", "2026-12-02T09:12:00+00:00")],
                        received_at="2026-12-02T09:12:01+00:00")
    assert r2["orders"] == []
    assert r2["merged"][0]["order_id"] == o1["id"]
    assert monitor.orders[o1["id"]]["support_count"] == 2
    assert {e["id"] for e in monitor.orders[o1["id"]]["evidence"]} == {"A-1", "A-2"}

    r3 = monitor.ingest([strong_row("B-1", "QC-2", "2026-12-02T09:13:00+00:00", "high_clicks")],
                        received_at="2026-12-02T09:13:01+00:00")
    assert len(r3["orders"]) == 1
    assert r3["orders"][0]["station"] == "QC-2"
    assert monitor.quota_view()["occupied"] == 2


# --------------------------------------------------------------------------- #
# 6. Quota bounds dispatch; withdrawn pending order releases slot and queue drains
# --------------------------------------------------------------------------- #

def test_quota_queue_priority_and_drain_after_withdrawal(reference_rows, calibration_rows,
                                                         two_station_capacity_one_policy):
    policy = two_station_capacity_one_policy
    marginal, score, low, high = find_marginal(policy, reference_rows, calibration_rows, n_late=6)
    marginal["id"] = "MARG-Q1"
    assert low < score <= high

    monitor = ShiftMonitor(policy, reference_rows, calibration_rows,
                           shift_id="quota-shift", opened_at=OPENED)
    q2a = strong_row("STRONG-Q2-A", "QC-2", "2026-12-02T08:31:00+00:00")
    q2b = strong_row("STRONG-Q2-B", "QC-2", "2026-12-02T08:32:00+00:00", "high_clicks")
    result = monitor.ingest([marginal, q2a, q2b], received_at="2026-12-02T08:33:00+00:00")

    assert [o["station"] for o in result["orders"]] == ["QC-1"]
    q1_order = result["orders"][0]
    assert len(result["queued"]) == 1
    queued_views = result["queued"]
    assert queued_views[0]["station"] == "QC-2"
    # The second QC-2 crossing merges into the still-queued signal.
    assert len(result["queued_updated"]) == 1
    live_queued = [s for s in monitor.signals.values() if s["status"] == "queued"]
    assert len(live_queued) == 1
    assert live_queued[0]["support_count"] == 2
    assert {e["id"] for e in live_queued[0]["evidence"]} == {"STRONG-Q2-A", "STRONG-Q2-B"}
    assert monitor.quota_view() == {"capacity": 1, "occupied": 1, "available": 0,
                                    "withdrawn_released": 0}

    late = normal_rows(6, 909, station="QC-1", start_min=1)
    for i, row in enumerate(late):
        row["id"] = f"LQ-{i + 1}"
    monitor.submit_backfill(late, batch_id="bf-quota", received_at="2026-12-02T10:00:00+00:00")
    confirmed = monitor.confirm_backfill("bf-quota", confirmed_at="2026-12-02T10:01:00+00:00")

    assert [w["order_id"] for w in confirmed["withdrawn"]] == [q1_order["id"]]
    assert len(confirmed["receipts_revoked"]) == 1
    assert len(confirmed["drained"]) == 1
    drained_order = confirmed["orders"][0]
    assert drained_order["station"] == "QC-2"
    assert drained_order["source"] == "queue_drain"
    assert drained_order["support_count"] == 2
    assert {e["id"] for e in drained_order["evidence"]} == {"STRONG-Q2-A", "STRONG-Q2-B"}

    statuses = {o["station"]: o["status"] for o in monitor.list_orders()}
    assert statuses == {"QC-1": "withdrawn", "QC-2": "dispatched"}
    quota = monitor.quota_view()
    assert quota["occupied"] == 1 and quota["available"] == 0 and quota["withdrawn_released"] == 1


# --------------------------------------------------------------------------- #
# 7. Backfill confirmed first: event-time recompute overturns, withdraw + recall
# --------------------------------------------------------------------------- #

def test_backfill_first_withdraws_pending_and_recalls_receipt(reference_rows, calibration_rows,
                                                              single_station_policy):
    marginal, score, low, high = find_marginal(single_station_policy, reference_rows,
                                               calibration_rows, n_late=6)
    marginal["id"] = "TRIG-A"
    monitor = ShiftMonitor(single_station_policy, reference_rows, calibration_rows,
                           shift_id="race-a", opened_at=OPENED)
    dispatched = monitor.ingest([marginal], received_at="2026-12-02T08:31:00+00:00")
    order = dispatched["orders"][0]
    oid, receipt_id, digest_before = order["id"], order["receipt"]["id"], order["basis"]["basis_digest"]
    assert order["receipt"]["status"] == "issued"

    late = normal_rows(6, 909, station="QC-1", start_min=1)
    for i, row in enumerate(late):
        row["id"] = f"LATE-A-{i + 1}"
    monitor.submit_backfill(late, batch_id="bf-a", received_at="2026-12-02T10:00:00+00:00")
    confirmed = monitor.confirm_backfill("bf-a", confirmed_at="2026-12-02T10:01:00+00:00")

    recheck = confirmed["rechecked"][0]
    assert recheck["verdict"] == "insufficient" and recheck["status"] == "dispatched"
    assert confirmed["withdrawn"][0]["order_id"] == oid
    assert confirmed["receipts_revoked"][0]["receipt_id"] == receipt_id

    assert monitor.orders[oid]["status"] == "withdrawn"
    assert monitor.orders[oid]["receipt"]["status"] == "revoked"
    assert monitor.orders[oid]["receipt"]["revoke_reason"] == "backfill_evidence_insufficient"
    assert monitor.quota_view()["occupied"] == 0

    # The concurrent arrival loses the race: the recalled receipt blocks it.
    with pytest.raises(OrderWithdrawn) as excinfo:
        monitor.arrive_order(oid, at="2026-12-02T10:05:00+00:00")
    assert excinfo.value.order_id == oid
    assert excinfo.value.receipt_id == receipt_id

    # Original dispatch basis is frozen and still fully readable.
    readback = monitor.read_basis(oid)
    assert readback["basis"]["trigger"]["record_id"] == "TRIG-A"
    assert readback["basis"]["basis_digest"] == digest_before
    trail_types = [e["type"] for e in readback["event_trail"]]
    assert trail_types == ["order.dispatched", "receipt.issued", "order.rechecked",
                           "order.withdrawn", "receipt.revoked"]

    # Confirmation is idempotent and does not append duplicate events.
    events_before = len(monitor.events)
    again = monitor.confirm_backfill("bf-a")
    assert again == confirmed
    assert len(monitor.events) == events_before

    with pytest.raises(OrderNotFound):
        monitor.arrive_order("ord-does-not-exist")
    with pytest.raises(OrderNotFound):
        monitor.read_basis("ord-does-not-exist")


# --------------------------------------------------------------------------- #
# 8. Arrival first: the order is locked and keeps its quota even if backfill flips
# --------------------------------------------------------------------------- #

def test_arrival_first_locks_quota_against_insufficient_backfill(reference_rows, calibration_rows,
                                                                  single_station_policy):
    marginal, _score, _low, _high = find_marginal(single_station_policy, reference_rows,
                                                  calibration_rows, n_late=6)
    marginal["id"] = "TRIG-B"
    monitor = ShiftMonitor(single_station_policy, reference_rows, calibration_rows,
                           shift_id="race-b", opened_at=OPENED)
    order = monitor.ingest([marginal], received_at="2026-12-02T08:31:00+00:00")["orders"][0]
    oid = order["id"]

    first = monitor.arrive_order(oid, at="2026-12-02T09:00:00+00:00")
    assert first["idempotent"] is False
    assert monitor.orders[oid]["status"] == "arrived"
    again = monitor.arrive_order(oid, at="2026-12-02T09:01:00+00:00")
    assert again["idempotent"] is True

    late = normal_rows(6, 909, station="QC-1", start_min=1)
    for i, row in enumerate(late):
        row["id"] = f"LATE-B-{i + 1}"
    monitor.submit_backfill(late, batch_id="bf-b", received_at="2026-12-02T10:00:00+00:00")
    confirmed = monitor.confirm_backfill("bf-b", confirmed_at="2026-12-02T10:01:00+00:00")

    assert confirmed["rechecked"][0]["verdict"] == "insufficient"
    assert confirmed["withdrawn"] == []
    assert monitor.orders[oid]["status"] == "arrived"
    assert monitor.orders[oid]["receipt"]["status"] == "issued"  # receipt not recalled
    assert monitor.quota_view()["occupied"] == 1  # arrived order still occupies the slot


# --------------------------------------------------------------------------- #
# 9. Repair receipt restarts monitoring from the ACTUAL repair time
# --------------------------------------------------------------------------- #

def test_repair_restarts_segment_at_real_repair_time_and_rehomes_late_records(
        reference_rows, calibration_rows):
    policy = ShiftPolicy(alpha_shift=0.05, patrol_capacity=5, stations=("QC-1",))
    monitor = ShiftMonitor(policy, reference_rows, calibration_rows,
                           shift_id="repair-shift", opened_at=OPENED)
    order = monitor.ingest([strong_row("TRIG-R", occurred_at="2026-12-02T08:30:00+00:00")],
                           received_at="2026-12-02T08:31:00+00:00")["orders"][0]
    oid = order["id"]
    monitor.arrive_order(oid, at="2026-12-02T08:50:00+00:00")

    # A session occurring after the (not yet reported) repair is still collected
    # into the old segment while the repair receipt is outstanding.
    delayed = strong_row("POST-DELAY", occurred_at="2026-12-02T09:25:00+00:00")
    ingest = monitor.ingest([delayed], received_at="2026-12-02T09:30:00+00:00")
    assert ingest["orders"] == []  # merged into the arrived order
    assert monitor.orders[oid]["support_count"] == 2

    result = monitor.record_repair(
        oid, repaired_at="2026-12-02T09:20:00+00:00", note="Replaced touch controller",
        receipt_at="2026-12-02T10:05:00+00:00",
    )
    assert monitor.orders[oid]["status"] == "repaired"
    assert monitor.orders[oid]["repair"]["repaired_at"] == "2026-12-02T09:20:00+00:00"
    new_segment = result["segments_opened"][0]
    assert new_segment["id"] == "QC-1#seg-1"
    assert new_segment["started_at"] == "2026-12-02T09:20:00+00:00"  # actual time, not receipt time
    moved_ids = [r["id"] for r in result["moved_records"]]
    assert moved_ids == ["POST-DELAY"]  # 09:25 >= 09:20; TRIG-R at 08:30 stays in seg-0

    # Re-homed record is re-evaluated under the new segment and dispatches there.
    assert len(result["orders"]) == 1
    new_order = result["orders"][0]
    assert new_order["segment_id"] == "QC-1#seg-1"
    assert new_order["trigger_record_id"] == "POST-DELAY"
    assert monitor.current_segment("QC-1")["started_at"] == "2026-12-02T09:20:00+00:00"
    # Both the repaired walkthrough and the new segment order occupy quota.
    assert monitor.quota_view()["occupied"] == 2

    with pytest.raises(StreamingError):
        monitor.record_repair(oid, repaired_at="2026-12-02T11:00:00+00:00",
                              note="future repair", receipt_at="2026-12-02T10:05:00+00:00")


# --------------------------------------------------------------------------- #
# 10. Input validation and event-time assignment
# --------------------------------------------------------------------------- #

def test_backfill_and_ingest_validation(reference_rows, calibration_rows):
    monitor = ShiftMonitor(ShiftPolicy(stations=("QC-1",)), reference_rows, calibration_rows,
                           opened_at=OPENED)
    missing_time = normal_rows(1, 1)
    del missing_time[0]["occurred_at"]
    with pytest.raises(StreamingError):
        monitor.submit_backfill(missing_time, batch_id="bf-no-time")

    with pytest.raises(StreamingError):
        monitor.ingest([strong_row("UNKNOWN-STATION", station="QC-9")])

    with pytest.raises(OrderNotFound):
        monitor.confirm_backfill("bf-missing")

    batch = monitor.submit_backfill(normal_rows(2, 55), batch_id="bf-dup")
    assert batch["status"] == "received" and batch["record_count"] == 2
    with pytest.raises(StreamingError):
        monitor.submit_backfill(normal_rows(2, 55), batch_id="bf-dup")


def test_late_records_are_assigned_by_occurrence_time_across_repair_boundary(
        reference_rows, calibration_rows):
    policy = ShiftPolicy(stations=("QC-1",), max_segments_per_station=2)
    monitor = ShiftMonitor(policy, reference_rows, calibration_rows, opened_at=OPENED)
    order = monitor.ingest([strong_row("R-1", occurred_at="2026-12-02T08:10:00+00:00")])["orders"][0]
    monitor.arrive_order(order["id"], at="2026-12-02T08:40:00+00:00")
    monitor.record_repair(order["id"], repaired_at="2026-12-02T09:00:00+00:00",
                          note="fixed", receipt_at="2026-12-02T09:10:00+00:00")
    # A late record that actually occurred before the repair belongs to seg-0.
    late_before = [dict(normal_rows(1, 88)[0], id="LATE-BEFORE",
                        occurred_at="2026-12-02T08:50:00+00:00")]
    monitor.submit_backfill(late_before, batch_id="bf-time")
    monitor.confirm_backfill("bf-time")
    seg0 = monitor.segments["QC-1#seg-0"]
    seg1 = monitor.segments["QC-1#seg-1"]
    assert "LATE-BEFORE" in [r["id"] for r in seg0["records"]]
    assert "LATE-BEFORE" not in [r["id"] for r in seg1["records"]]


# --------------------------------------------------------------------------- #
# 11. Snapshot restore lets the service layer persist and continue
# --------------------------------------------------------------------------- #

def test_state_roundtrip_restores_and_continues(reference_rows, calibration_rows,
                                                single_station_policy):
    monitor = ShiftMonitor(single_station_policy, reference_rows, calibration_rows,
                           shift_id="roundtrip", opened_at=OPENED)
    order = monitor.ingest([strong_row("RT-1")], received_at="2026-12-02T09:05:01+00:00")["orders"][0]
    monitor.arrive_order(order["id"], at="2026-12-02T09:20:00+00:00")
    state = monitor.to_state()

    restored = ShiftMonitor.restore(single_station_policy, reference_rows, calibration_rows, state)
    assert restored.shift_id == "roundtrip"
    assert len(restored.orders) == 1
    assert restored.orders[order["id"]]["status"] == "arrived"
    assert len(restored.events) == len(monitor.events)
    assert restored.quota_view() == monitor.quota_view()

    result = restored.record_repair(order["id"], repaired_at="2026-12-02T09:30:00+00:00",
                                    note="fixed after restore",
                                    receipt_at="2026-12-02T09:40:00+00:00")
    assert result["segments_opened"][0]["started_at"] == "2026-12-02T09:30:00+00:00"
    assert restored.current_segment("QC-1")["index"] == 1


# --------------------------------------------------------------------------- #
# 12. Seeded multi-shift FWER sanity: conservative shared schedule stays silent
# --------------------------------------------------------------------------- #

def test_seeded_normal_shifts_have_no_false_dispatch(reference_rows, calibration_rows):
    policy = ShiftPolicy(alpha_shift=0.05, patrol_capacity=500)  # default 6 stations / 4 segments
    false_dispatches = 0
    for shift_seed in range(12):
        monitor = ShiftMonitor(policy, reference_rows, calibration_rows,
                               shift_id=f"fwer-{shift_seed}", opened_at=OPENED)
        batch = []
        for station_index, station in enumerate(policy.stations):
            batch.extend(normal_rows(12, seed=1000 + shift_seed * 100 + station_index,
                                     station=station, start_min=station_index * 5))
        result = monitor.ingest(batch, received_at="2026-12-02T09:00:00+00:00")
        false_dispatches += len(result["orders"])
    assert false_dispatches == 0
