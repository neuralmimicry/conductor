-- Optimistic concurrency for work items (CONDUCTOR-G05).
--
-- Every write to a work item bumps `version`.  Long-running writers (the AI
-- approval cycle, the executor) write conditionally against the version they
-- read and merge on conflict, so a stale copy can no longer undo an admin
-- hold, abort or de-approval made in the meantime.  Existing rows start at 0.
ALTER TABLE work_items
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0;
