-- Agent runs: who worked, on what step, and who sent a message to whom.
--
-- A run is one piece of work done by one or more agents.  Its events carry
-- names, kinds, sizes and times only (docs/schemas/agent-events.v1.schema.json).
-- There is deliberately no column for the text of a message, a command, a
-- path or a tool result: such text must not reach this database.
--
-- Additive only: four new tables, no change to existing ones, so an older
-- Conductor image runs unchanged against this schema.  Plain SQL only.
CREATE TABLE IF NOT EXISTS agent_runs (
    run_id UUID PRIMARY KEY,
    label TEXT NOT NULL,
    source TEXT NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('live', 'replay', 'lab')),
    -- False when nobody reads the stop request (a read-only observer).
    stoppable BOOLEAN NOT NULL,
    work_item_id UUID REFERENCES work_items(id) ON DELETE SET NULL,
    -- The authenticated identity that opened the run; only it may report.
    reported_by TEXT NOT NULL,
    -- Raised by every stored batch and every change of the run itself.
    revision BIGINT NOT NULL DEFAULT 0,
    started_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    stop_requested_at TIMESTAMPTZ,
    stop_requested_by TEXT
);

CREATE INDEX IF NOT EXISTS agent_runs_updated_idx
    ON agent_runs (updated_at DESC);

CREATE TABLE IF NOT EXISTS agent_run_agents (
    run_id UUID NOT NULL REFERENCES agent_runs(run_id) ON DELETE CASCADE,
    agent_id TEXT NOT NULL,
    name TEXT NOT NULL,
    role TEXT NOT NULL,
    parent_agent_id TEXT,
    model TEXT,
    state TEXT NOT NULL,
    state_at TIMESTAMPTZ NOT NULL,
    first_at TIMESTAMPTZ NOT NULL,
    last_at TIMESTAMPTZ NOT NULL,
    steps BIGINT NOT NULL DEFAULT 0,
    input_tokens BIGINT NOT NULL DEFAULT 0,
    output_tokens BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, agent_id)
);

CREATE TABLE IF NOT EXISTS agent_run_tasks (
    run_id UUID NOT NULL REFERENCES agent_runs(run_id) ON DELETE CASCADE,
    task_id TEXT NOT NULL,
    -- The agent that worked on the task.  It can never record the check.
    agent_id TEXT,
    step TEXT,
    state TEXT NOT NULL,
    state_at TIMESTAMPTZ NOT NULL,
    verdict TEXT CHECK (verdict IN ('upheld', 'refuted', 'inconclusive')),
    checked_by TEXT,
    check_method TEXT,
    checked_at TIMESTAMPTZ,
    challenge_id UUID,
    PRIMARY KEY (run_id, task_id),
    CHECK ((verdict IS NULL) = (checked_by IS NULL)),
    CHECK (checked_by IS NULL OR agent_id IS NULL OR checked_by <> agent_id)
);

CREATE TABLE IF NOT EXISTS agent_events (
    run_id UUID NOT NULL REFERENCES agent_runs(run_id) ON DELETE CASCADE,
    event_id UUID NOT NULL,
    position BIGINT GENERATED ALWAYS AS IDENTITY,
    at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    kind TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    to_agent_id TEXT,
    message_kind TEXT,
    task_id TEXT,
    step TEXT,
    state TEXT,
    tool TEXT,
    call_id TEXT,
    outcome TEXT,
    model TEXT,
    verdict TEXT,
    check_method TEXT,
    challenge_id UUID,
    artifact_id TEXT,
    artifact_kind TEXT,
    sha256 TEXT,
    duration_ms BIGINT,
    size_bytes BIGINT,
    input_tokens BIGINT,
    output_tokens BIGINT,
    PRIMARY KEY (run_id, event_id)
);

CREATE INDEX IF NOT EXISTS agent_events_run_at_idx
    ON agent_events (run_id, at DESC, position DESC);
CREATE INDEX IF NOT EXISTS agent_events_call_idx
    ON agent_events (run_id, call_id)
    WHERE call_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS agent_events_message_idx
    ON agent_events (run_id, agent_id, to_agent_id)
    WHERE to_agent_id IS NOT NULL;
