"""Persistence for streaming shifts, append-only events and order projection."""
from datetime import datetime

from psycopg.types.json import Jsonb


def insert_shift(conn, shift_id, name, policy, reference_rows, calibration_rows, state,
                 summary, actor_id):
    conn.execute(
        """INSERT INTO stream_shifts
               (id, name, policy, reference_rows, calibration_rows, state, summary, created_by)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
        (shift_id, name, Jsonb(policy), Jsonb(reference_rows), Jsonb(calibration_rows),
         Jsonb(state), Jsonb(summary), actor_id),
    )


def get_shift(conn, shift_id, lock=False):
    statement = "SELECT * FROM stream_shifts WHERE id=%s FOR UPDATE" if lock else \
        "SELECT * FROM stream_shifts WHERE id=%s"
    return conn.execute(statement, (shift_id,)).fetchone()


def list_shifts(conn, limit, offset):
    return conn.execute(
        """SELECT id, name, summary, created_by, created_at, updated_at
           FROM stream_shifts ORDER BY created_at DESC, id DESC LIMIT %s OFFSET %s""",
        (limit, offset),
    ).fetchall()


def save_state(conn, shift_id, state, summary):
    conn.execute(
        "UPDATE stream_shifts SET state=%s, summary=%s, updated_at=now() WHERE id=%s",
        (Jsonb(state), Jsonb(summary), shift_id),
    )


def append_events(conn, shift_id, events):
    for event in events:
        at = event.get("at")
        if isinstance(at, str):
            at = datetime.fromisoformat(at)
        conn.execute(
            "INSERT INTO stream_events(shift_id, seq, type, at, payload) VALUES (%s,%s,%s,%s,%s) "
            "ON CONFLICT (shift_id, seq) DO NOTHING",
            (shift_id, event["seq"], event["type"], at, Jsonb(event.get("payload", {}))),
        )


def replace_order_projection(conn, shift_id, orders):
    conn.execute("DELETE FROM stream_orders WHERE shift_id=%s", (shift_id,))
    for order in orders:
        created_at = order["created_at"]
        if isinstance(created_at, str):
            created_at = datetime.fromisoformat(created_at)
        conn.execute(
            """INSERT INTO stream_orders(id, shift_id, station, segment_id, status, slot_no, created_at)
               VALUES (%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT (id) DO UPDATE SET status=EXCLUDED.status,
                   segment_id=EXCLUDED.segment_id, slot_no=EXCLUDED.slot_no, updated_at=now()""",
            (order["id"], shift_id, order["station"], order["segment_id"], order["status"],
             order["slot_no"], created_at),
        )


def shift_for_order(conn, order_id):
    return conn.execute(
        "SELECT shift_id FROM stream_orders WHERE id=%s", (order_id,),
    ).fetchone()


def list_order_ids(conn, shift_id):
    return [row["id"] for row in conn.execute(
        "SELECT id FROM stream_orders WHERE shift_id=%s ORDER BY created_at, id", (shift_id,),
    ).fetchall()]
