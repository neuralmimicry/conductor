-- Safety loops read their own audit events by type. Without this index the
-- newest rare action events require a scan of all retained events.
CREATE INDEX IF NOT EXISTS conductor_events_type_created_at_idx
    ON conductor_events (event_type, created_at DESC);
