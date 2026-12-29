-- Bound work-item notes (see WORK_ITEM_NOTES_RETAINED in src/models.rs).
--
-- Planner and executor passes appended a status note on every cycle, so a
-- few hundred work items carried over a million notes. Every work-item list
-- read then decompressed and parsed the whole history, which made the list
-- query take over a second and run several times a minute.
--
-- The full histories are copied to work_item_notes_archive first, so nothing
-- is lost. The rows then keep the same bounded history Conductor now writes:
-- each distinct message (ignoring a leading timestamp) keeps its newest copy,
-- and only the newest 200 notes stay on the row.

CREATE TABLE IF NOT EXISTS work_item_notes_archive (
    work_item_id uuid NOT NULL REFERENCES work_items(id) ON DELETE CASCADE,
    archived_at timestamptz NOT NULL DEFAULT now(),
    note_count integer NOT NULL,
    notes jsonb NOT NULL
);

CREATE INDEX IF NOT EXISTS work_item_notes_archive_item_idx
    ON work_item_notes_archive (work_item_id, archived_at DESC);

INSERT INTO work_item_notes_archive (work_item_id, note_count, notes)
SELECT id, jsonb_array_length(notes), notes
FROM work_items
WHERE jsonb_typeof(notes) = 'array' AND jsonb_array_length(notes) > 200;

WITH numbered AS (
    SELECT w.id, e.note, e.ord,
           row_number() OVER (
               PARTITION BY w.id,
                   regexp_replace(
                       e.note #>> '{}',
                       '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+(Z|[+-][0-9]{2}:[0-9]{2}) ',
                       ''
                   )
               ORDER BY e.ord DESC
           ) AS copy_rank
    FROM work_items w
    CROSS JOIN LATERAL jsonb_array_elements(w.notes) WITH ORDINALITY AS e(note, ord)
    WHERE jsonb_typeof(w.notes) = 'array' AND jsonb_array_length(w.notes) > 200
),
newest AS (
    SELECT id, note, ord,
           row_number() OVER (PARTITION BY id ORDER BY ord DESC) AS age_rank
    FROM numbered
    WHERE copy_rank = 1
),
kept AS (
    SELECT id, jsonb_agg(note ORDER BY ord) AS notes
    FROM newest
    WHERE age_rank <= 200
    GROUP BY id
)
UPDATE work_items w
SET notes = kept.notes,
    version = w.version + 1
FROM kept
WHERE w.id = kept.id;
