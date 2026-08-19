-- Remove duplicate event rows (keep the earliest by id) so the UNIQUE
-- constraint can be applied to an existing database.
DELETE FROM events a USING events b
  WHERE a.event_id = b.event_id AND a.id > b.id;

-- Replace the non-unique index with a UNIQUE index.  This is the
-- foundation for INSERT … ON CONFLICT (event_id) DO NOTHING.
DROP INDEX IF EXISTS idx_events_event_id;
CREATE UNIQUE INDEX idx_events_event_id ON events (event_id);
