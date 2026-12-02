-- Shift-long streaming re-review dispatch (边收会话边派复看).
-- One row per shift; the full engine projection is kept as a JSON snapshot and
-- every state transition is appended to stream_events (append-only audit trail).
CREATE TABLE stream_shifts (
    id text PRIMARY KEY,
    name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 120),
    policy jsonb NOT NULL CHECK (jsonb_typeof(policy) = 'object'),
    reference_rows jsonb NOT NULL CHECK (jsonb_typeof(reference_rows) = 'array'),
    calibration_rows jsonb NOT NULL CHECK (jsonb_typeof(calibration_rows) = 'array'),
    state jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(state) = 'object'),
    summary jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(summary) = 'object'),
    created_by uuid REFERENCES users(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE stream_events (
    shift_id text NOT NULL REFERENCES stream_shifts(id) ON DELETE CASCADE,
    seq bigint NOT NULL CHECK (seq > 0),
    type text NOT NULL,
    at timestamptz NOT NULL DEFAULT now(),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    PRIMARY KEY (shift_id, seq)
);
CREATE INDEX stream_events_type ON stream_events(shift_id, type);

-- Projection of dispatch orders so top-level /streaming/orders/{id} routes can
-- resolve the owning shift and list orders without replaying every event.
CREATE TABLE stream_orders (
    id text PRIMARY KEY,
    shift_id text NOT NULL REFERENCES stream_shifts(id) ON DELETE CASCADE,
    station text NOT NULL,
    segment_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('dispatched','arrived','repaired','withdrawn')),
    slot_no integer NOT NULL CHECK (slot_no >= 1),
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX stream_orders_shift ON stream_orders(shift_id, created_at, id);
CREATE INDEX stream_orders_status ON stream_orders(status);
