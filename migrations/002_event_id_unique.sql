DELETE FROM events older
USING events newer
WHERE older.event_id = newer.event_id
  AND older.id > newer.id;

DROP INDEX IF EXISTS idx_events_event_id;
CREATE UNIQUE INDEX idx_events_event_id ON events (event_id);