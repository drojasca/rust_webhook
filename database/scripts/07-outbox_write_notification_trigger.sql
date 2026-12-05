-- Create a notification function
CREATE OR REPLACE FUNCTION notify_data_change()
RETURNS TRIGGER AS $$
BEGIN
    PERFORM pg_notify('outbox_change', NEW.event_id::text);

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_notify_data_change ON outbox;

-- Apply trigger to table
CREATE TRIGGER trg_notify_data_change
AFTER INSERT ON outbox
FOR EACH ROW
EXECUTE FUNCTION notify_data_change();