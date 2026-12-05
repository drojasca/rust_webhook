DROP TABLE IF EXISTS outbox CASCADE;
DROP TABLE IF EXISTS deliveries CASCADE;


CREATE TABLE IF NOT EXISTS outbox (
    event_id UUID PRIMARY KEY REFERENCES events(event_id) ON DELETE CASCADE,
    event_status TEXT NOT NULL DEFAULT 'Unpublished'
        CHECK (event_status IN ('Unpublished', 'Published', 'Complete', 'Failed')),
    remaining INTEGER
        CHECK (remaining >= -1)
);

CREATE TABLE IF NOT EXISTS deliveries (
    delivery_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id UUID NOT NULL REFERENCES events(event_id) ON DELETE CASCADE,
    post_url TEXT NOT NULL,
    lock_id UUID,
    lock_expire TIMESTAMPTZ,
    event_status TEXT NOT NULL DEFAULT 'Unpublished'
        CHECK (event_status IN ('Unpublished', 'Publishing', 'Published', 'Complete', 'Failed'))
);