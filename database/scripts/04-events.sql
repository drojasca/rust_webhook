DROP TABLE IF EXISTS events CASCADE;

CREATE TABLE events (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_type TEXT NOT NULL REFERENCES event_types(event_type),
    event_date TIMESTAMPTZ NOT NULL,
    key_id UUID REFERENCES api_keys(key_id),
    payload JSONB
);