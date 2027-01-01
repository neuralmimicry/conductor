//! Agent runs in Postgres (migration 0019).

use std::collections::HashSet;

use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use sqlx::{PgConnection, Row, postgres::PgRow};
use uuid::Uuid;

use super::postgres::PostgresRepository;
use crate::{
    agent_runs::{
        AgentEvent, AgentRun, AgentRunStore, AgentState, ArtifactKind, Changed, CheckMethod,
        EventKind, LedgerEntry, MessageKind, OpenRun, RecordEvents, Role, Route, RunAgent, RunMode,
        RunState, RunTask, RunView, SNAPSHOT_ENDED_SECONDS, SNAPSHOT_MAX_EVENTS, SNAPSHOT_MAX_RUNS,
        SNAPSHOT_SILENT_HOURS, Score, SnapshotWindow, Step, StoredEvent, TaskState, ToolOutcome,
    },
    challenges::{Outcome, Verdict},
};

/// A stored word that this release does not know is an error, not a guess.
fn word<T>(row: &PgRow, column: &str, parse: fn(&str) -> Option<T>) -> Result<T> {
    let value: String = row.try_get(column)?;
    parse(&value).with_context(|| format!("unknown {column} in the agent run tables"))
}

fn optional_word<T>(row: &PgRow, column: &str, parse: fn(&str) -> Option<T>) -> Result<Option<T>> {
    row.try_get::<Option<String>, _>(column)?
        .map(|value| {
            parse(&value).with_context(|| format!("unknown {column} in the agent run tables"))
        })
        .transpose()
}

fn map_run(row: &PgRow) -> Result<AgentRun> {
    Ok(AgentRun {
        run_id: row.try_get("run_id")?,
        label: row.try_get("label")?,
        source: row.try_get("source")?,
        mode: word(row, "mode", RunMode::from_db)?,
        stoppable: row.try_get("stoppable")?,
        work_item_id: row.try_get("work_item_id")?,
        reported_by: row.try_get("reported_by")?,
        revision: row.try_get("revision")?,
        started_at: row.try_get("started_at")?,
        updated_at: row.try_get("updated_at")?,
        ended_at: row.try_get("ended_at")?,
        stop_requested_at: row.try_get("stop_requested_at")?,
        stop_requested_by: row.try_get("stop_requested_by")?,
    })
}

fn map_agent(row: &PgRow) -> Result<RunAgent> {
    Ok(RunAgent {
        agent_id: row.try_get("agent_id")?,
        name: row.try_get("name")?,
        role: word(row, "role", Role::from_db)?,
        parent_agent_id: row.try_get("parent_agent_id")?,
        model: row.try_get("model")?,
        state: word(row, "state", AgentState::from_db)?,
        state_at: row.try_get("state_at")?,
        first_at: row.try_get("first_at")?,
        last_at: row.try_get("last_at")?,
        steps: row.try_get("steps")?,
        input_tokens: row.try_get("input_tokens")?,
        output_tokens: row.try_get("output_tokens")?,
    })
}

fn map_task(row: &PgRow, run: &AgentRun) -> Result<RunTask> {
    let mut task = RunTask {
        task_id: row.try_get("task_id")?,
        agent_id: row.try_get("agent_id")?,
        step: optional_word(row, "step", Step::from_db)?,
        state: word(row, "state", TaskState::from_db)?,
        state_at: row.try_get("state_at")?,
        verdict: optional_word(row, "verdict", Verdict::from_db)?,
        checked_by: row.try_get("checked_by")?,
        check_method: optional_word(row, "check_method", CheckMethod::from_db)?,
        checked_at: row.try_get("checked_at")?,
        challenge_id: row.try_get("challenge_id")?,
        outcome: None,
        independent: false,
    };
    let outcome = optional_word(row, "outcome", Outcome::from_db)?;
    let entry = match (
        row.try_get::<Option<&str>, _>("subject_kind")?,
        row.try_get::<Option<&str>, _>("subject_ref")?,
        row.try_get::<Option<&str>, _>("recorded_by")?,
    ) {
        (Some(subject_kind), Some(subject_ref), Some(recorded_by)) => Some(LedgerEntry {
            subject_kind,
            subject_ref,
            recorded_by,
            outcome,
        }),
        _ => None,
    };
    task.follow(run, entry);
    Ok(task)
}

fn map_event(row: &PgRow) -> Result<StoredEvent> {
    let kind = word(row, "kind", EventKind::from_db)?;
    let mut event = AgentEvent::new(
        row.try_get("event_id")?,
        row.try_get("at")?,
        kind,
        row.try_get::<String, _>("agent_id")?,
    );
    match kind {
        EventKind::AgentStatus => {
            event.agent_state = optional_word(row, "state", AgentState::from_db)?;
        }
        EventKind::TaskStatus => {
            event.task_state = optional_word(row, "state", TaskState::from_db)?;
        }
        _ => {}
    }
    event.task_id = row.try_get("task_id")?;
    event.step = optional_word(row, "step", Step::from_db)?;
    event.tool = row.try_get("tool")?;
    event.call_id = row.try_get("call_id")?;
    event.outcome = optional_word(row, "outcome", ToolOutcome::from_db)?;
    event.model = row.try_get("model")?;
    event.to_agent_id = row.try_get("to_agent_id")?;
    event.message_kind = optional_word(row, "message_kind", MessageKind::from_db)?;
    event.verdict = optional_word(row, "verdict", Verdict::from_db)?;
    event.method = optional_word(row, "check_method", CheckMethod::from_db)?;
    event.challenge_id = row.try_get("challenge_id")?;
    event.artifact_id = row.try_get("artifact_id")?;
    event.artifact_kind = optional_word(row, "artifact_kind", ArtifactKind::from_db)?;
    event.sha256 = row.try_get("sha256")?;
    event.duration_ms = row.try_get("duration_ms")?;
    event.size_bytes = row.try_get("size_bytes")?;
    event.input_tokens = row.try_get("input_tokens")?;
    event.output_tokens = row.try_get("output_tokens")?;
    Ok(StoredEvent {
        position: row.try_get("position")?,
        event,
    })
}

async fn load_state(connection: &mut PgConnection, run: &AgentRun) -> Result<RunState> {
    let mut state = RunState::default();
    for row in sqlx::query("SELECT * FROM agent_run_agents WHERE run_id = $1")
        .bind(run.run_id)
        .fetch_all(&mut *connection)
        .await?
    {
        let agent = map_agent(&row)?;
        state.agents.insert(agent.agent_id.clone(), agent);
    }
    for row in sqlx::query(
        "SELECT t.*, c.outcome, c.subject_kind, c.subject_ref, c.recorded_by \
         FROM agent_run_tasks t \
         LEFT JOIN challenges c ON c.id = t.challenge_id WHERE t.run_id = $1",
    )
    .bind(run.run_id)
    .fetch_all(&mut *connection)
    .await?
    {
        let task = map_task(&row, run)?;
        state.tasks.insert(task.task_id.clone(), task);
    }
    Ok(state)
}

async fn load_routes(connection: &mut PgConnection, run_id: Uuid) -> Result<Vec<Route>> {
    sqlx::query(
        "SELECT agent_id, to_agent_id, count(*) AS messages FROM agent_events \
         WHERE run_id = $1 AND to_agent_id IS NOT NULL \
         GROUP BY agent_id, to_agent_id ORDER BY agent_id, to_agent_id",
    )
    .bind(run_id)
    .fetch_all(&mut *connection)
    .await?
    .iter()
    .map(|row| {
        Ok(Route {
            from: row.try_get("agent_id")?,
            to: row.try_get("to_agent_id")?,
            count: row.try_get("messages")?,
        })
    })
    .collect()
}

/// The new events of a batch, as the ids that were not stored before.
async fn insert_events(
    connection: &mut PgConnection,
    run_id: Uuid,
    events: &[AgentEvent],
    now: DateTime<Utc>,
) -> Result<HashSet<Uuid>> {
    fn words<T: Copy>(
        events: &[AgentEvent],
        field: impl Fn(&AgentEvent) -> Option<T>,
        text: fn(T) -> &'static str,
    ) -> Vec<Option<&'static str>> {
        events.iter().map(|event| field(event).map(text)).collect()
    }
    fn texts(
        events: &[AgentEvent],
        field: impl Fn(&AgentEvent) -> &Option<String>,
    ) -> Vec<Option<String>> {
        events.iter().map(|event| field(event).clone()).collect()
    }
    fn numbers(
        events: &[AgentEvent],
        field: impl Fn(&AgentEvent) -> Option<i64>,
    ) -> Vec<Option<i64>> {
        events.iter().map(field).collect()
    }
    let states: Vec<Option<&'static str>> = events
        .iter()
        .map(|event| {
            event
                .agent_state
                .map(AgentState::as_str)
                .or(event.task_state.map(TaskState::as_str))
        })
        .collect();
    let rows = sqlx::query(
        r#"
        INSERT INTO agent_events (
            run_id, received_at, event_id, at, kind, agent_id, to_agent_id, message_kind,
            task_id, step, state, tool, call_id, outcome, model, verdict, check_method,
            challenge_id, artifact_id, artifact_kind, sha256, duration_ms, size_bytes,
            input_tokens, output_tokens
        )
        SELECT $1, $2, e.event_id, e.at, e.kind, e.agent_id, e.to_agent_id, e.message_kind,
               e.task_id, e.step, e.state, e.tool, e.call_id, e.outcome, e.model, e.verdict,
               e.check_method, e.challenge_id, e.artifact_id, e.artifact_kind, e.sha256,
               e.duration_ms, e.size_bytes, e.input_tokens, e.output_tokens
        FROM unnest(
            $3::uuid[], $4::timestamptz[], $5::text[], $6::text[], $7::text[], $8::text[],
            $9::text[], $10::text[], $11::text[], $12::text[], $13::text[], $14::text[],
            $15::text[], $16::text[], $17::text[], $18::uuid[], $19::text[], $20::text[],
            $21::text[], $22::bigint[], $23::bigint[], $24::bigint[], $25::bigint[]
        ) WITH ORDINALITY AS e(
            event_id, at, kind, agent_id, to_agent_id, message_kind, task_id, step, state,
            tool, call_id, outcome, model, verdict, check_method, challenge_id, artifact_id,
            artifact_kind, sha256, duration_ms, size_bytes, input_tokens, output_tokens, place
        )
        ORDER BY e.place
        ON CONFLICT (run_id, event_id) DO NOTHING
        RETURNING event_id
        "#,
    )
    .bind(run_id)
    .bind(now)
    .bind(
        events
            .iter()
            .map(|event| event.event_id)
            .collect::<Vec<_>>(),
    )
    .bind(events.iter().map(|event| event.at).collect::<Vec<_>>())
    .bind(words(events, |event| Some(event.kind), EventKind::as_str))
    .bind(
        events
            .iter()
            .map(|event| event.agent_id.clone())
            .collect::<Vec<_>>(),
    )
    .bind(texts(events, |event| &event.to_agent_id))
    .bind(words(
        events,
        |event| event.message_kind,
        MessageKind::as_str,
    ))
    .bind(texts(events, |event| &event.task_id))
    .bind(words(events, |event| event.step, Step::as_str))
    .bind(states)
    .bind(texts(events, |event| &event.tool))
    .bind(texts(events, |event| &event.call_id))
    .bind(words(events, |event| event.outcome, ToolOutcome::as_str))
    .bind(texts(events, |event| &event.model))
    .bind(words(events, |event| event.verdict, Verdict::as_str))
    .bind(words(events, |event| event.method, CheckMethod::as_str))
    .bind(
        events
            .iter()
            .map(|event| event.challenge_id)
            .collect::<Vec<_>>(),
    )
    .bind(texts(events, |event| &event.artifact_id))
    .bind(words(
        events,
        |event| event.artifact_kind,
        ArtifactKind::as_str,
    ))
    .bind(texts(events, |event| &event.sha256))
    .bind(numbers(events, |event| event.duration_ms))
    .bind(numbers(events, |event| event.size_bytes))
    .bind(numbers(events, |event| event.input_tokens))
    .bind(numbers(events, |event| event.output_tokens))
    .fetch_all(&mut *connection)
    .await?;
    rows.iter()
        .map(|row| Ok(row.try_get("event_id")?))
        .collect()
}

async fn store_agent(connection: &mut PgConnection, run_id: Uuid, agent: &RunAgent) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO agent_run_agents (
            run_id, agent_id, name, role, parent_agent_id, model, state, state_at,
            first_at, last_at, steps, input_tokens, output_tokens
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
        ON CONFLICT (run_id, agent_id) DO UPDATE SET
            name = EXCLUDED.name, role = EXCLUDED.role,
            parent_agent_id = EXCLUDED.parent_agent_id, model = EXCLUDED.model,
            state = EXCLUDED.state, state_at = EXCLUDED.state_at,
            first_at = EXCLUDED.first_at, last_at = EXCLUDED.last_at,
            steps = EXCLUDED.steps, input_tokens = EXCLUDED.input_tokens,
            output_tokens = EXCLUDED.output_tokens
        "#,
    )
    .bind(run_id)
    .bind(&agent.agent_id)
    .bind(&agent.name)
    .bind(agent.role.as_str())
    .bind(&agent.parent_agent_id)
    .bind(&agent.model)
    .bind(agent.state.as_str())
    .bind(agent.state_at)
    .bind(agent.first_at)
    .bind(agent.last_at)
    .bind(agent.steps)
    .bind(agent.input_tokens)
    .bind(agent.output_tokens)
    .execute(&mut *connection)
    .await?;
    Ok(())
}

async fn store_task(connection: &mut PgConnection, run_id: Uuid, task: &RunTask) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO agent_run_tasks (
            run_id, task_id, agent_id, step, state, state_at, verdict, checked_by,
            check_method, checked_at, challenge_id
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
        ON CONFLICT (run_id, task_id) DO UPDATE SET
            agent_id = EXCLUDED.agent_id, step = EXCLUDED.step, state = EXCLUDED.state,
            state_at = EXCLUDED.state_at, verdict = EXCLUDED.verdict,
            checked_by = EXCLUDED.checked_by, check_method = EXCLUDED.check_method,
            checked_at = EXCLUDED.checked_at, challenge_id = EXCLUDED.challenge_id
        "#,
    )
    .bind(run_id)
    .bind(&task.task_id)
    .bind(&task.agent_id)
    .bind(task.step.map(Step::as_str))
    .bind(task.state.as_str())
    .bind(task.state_at)
    .bind(task.verdict.map(Verdict::as_str))
    .bind(&task.checked_by)
    .bind(task.check_method.map(CheckMethod::as_str))
    .bind(task.checked_at)
    .bind(task.challenge_id)
    .execute(&mut *connection)
    .await?;
    Ok(())
}

async fn load_view(
    connection: &mut PgConnection,
    run: AgentRun,
    mut events: Vec<AgentEvent>,
) -> Result<RunView> {
    let state = load_state(connection, &run).await?;
    let routes = load_routes(connection, run.run_id).await?;
    let truncated = events.len() > SNAPSHOT_MAX_EVENTS;
    events.sort_by_key(|event| event.at);
    if truncated {
        events.drain(..events.len() - SNAPSHOT_MAX_EVENTS);
    }
    let tasks: Vec<RunTask> = state.tasks.into_values().collect();
    Ok(RunView {
        run,
        agents: state.agents.into_values().collect(),
        score: Score::of(&tasks),
        tasks,
        routes,
        events,
        truncated,
    })
}

#[async_trait]
impl AgentRunStore for PostgresRepository {
    async fn open_agent_run(&self, run: &AgentRun) -> Result<OpenRun> {
        let inserted = sqlx::query(
            r#"
            INSERT INTO agent_runs (
                run_id, label, source, mode, stoppable, work_item_id, reported_by,
                revision, started_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (run_id) DO NOTHING
            RETURNING *
            "#,
        )
        .bind(run.run_id)
        .bind(&run.label)
        .bind(&run.source)
        .bind(run.mode.as_str())
        .bind(run.stoppable)
        .bind(run.work_item_id)
        .bind(&run.reported_by)
        .bind(run.revision)
        .bind(run.started_at)
        .bind(run.updated_at)
        .fetch_optional(&self.pool)
        .await?;
        if let Some(row) = inserted {
            return Ok(OpenRun::Opened(map_run(&row)?));
        }
        sqlx::query(
            "UPDATE agent_runs SET ended_at = NULL, updated_at = $3, revision = revision + 1 \
             WHERE run_id = $1 AND reported_by = $2 AND ended_at IS NOT NULL \
               AND stop_requested_at IS NULL",
        )
        .bind(run.run_id)
        .bind(&run.reported_by)
        .bind(run.updated_at)
        .execute(&self.pool)
        .await?;
        let row = sqlx::query("SELECT * FROM agent_runs WHERE run_id = $1 AND reported_by = $2")
            .bind(run.run_id)
            .bind(&run.reported_by)
            .fetch_optional(&self.pool)
            .await?;
        Ok(match row {
            Some(row) => OpenRun::Existing(map_run(&row)?),
            None => OpenRun::NotYours,
        })
    }

    async fn record_agent_events(
        &self,
        run_id: Uuid,
        reporter: &str,
        events: &[AgentEvent],
        now: DateTime<Utc>,
    ) -> Result<RecordEvents> {
        let mut tx = self.pool.begin().await?;
        // The row lock puts the batches of one run in a line.
        let Some(row) = sqlx::query("SELECT * FROM agent_runs WHERE run_id = $1 FOR UPDATE")
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?
        else {
            return Ok(RecordEvents::NotFound);
        };
        let mut run = map_run(&row)?;
        if run.reported_by != reporter {
            return Ok(RecordEvents::NotYours);
        }
        if run.ended_at.is_some() {
            return Ok(RecordEvents::Ended);
        }
        let mut new_ids = insert_events(&mut tx, run_id, events, now).await?;
        let mut state = load_state(&mut tx, &run).await?;
        let mut changed = Changed::default();
        let mut fresh = Vec::new();
        for event in events {
            // `remove` also drops a second copy inside the same batch.
            if !new_ids.remove(&event.event_id) {
                continue;
            }
            if let Err(reason) = state.apply(event, &mut changed) {
                tx.rollback().await?;
                return Ok(RecordEvents::Refused(reason));
            }
            fresh.push(event.clone());
        }
        for id in &changed.agents {
            store_agent(&mut tx, run_id, &state.agents[id]).await?;
        }
        for id in &changed.tasks {
            store_task(&mut tx, run_id, &state.tasks[id]).await?;
        }
        if !fresh.is_empty() {
            run = map_run(
                &sqlx::query(
                    "UPDATE agent_runs SET revision = revision + 1, updated_at = $2 \
                     WHERE run_id = $1 RETURNING *",
                )
                .bind(run_id)
                .bind(now)
                .fetch_one(&mut *tx)
                .await?,
            )?;
        }
        let accepted = fresh.len();
        // Read back, so that a task whose check names a challenge already
        // carries that challenge's outcome.
        let mut update = load_view(&mut tx, run, Vec::new()).await?;
        tx.commit().await?;
        update
            .agents
            .retain(|agent| changed.agents.contains(&agent.agent_id));
        update
            .tasks
            .retain(|task| changed.tasks.contains(&task.task_id));
        update.routes.retain(|route| {
            changed
                .routes
                .contains(&(route.from.clone(), route.to.clone()))
        });
        update.events = fresh;
        Ok(RecordEvents::Stored {
            update: Box::new(update),
            accepted,
            duplicates: events.len() - accepted,
        })
    }

    async fn finish_agent_run(
        &self,
        run_id: Uuid,
        reporter: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<AgentRun>> {
        sqlx::query(
            "UPDATE agent_runs SET ended_at = $3, updated_at = $3, revision = revision + 1 \
             WHERE run_id = $1 AND reported_by = $2 AND ended_at IS NULL",
        )
        .bind(run_id)
        .bind(reporter)
        .bind(now)
        .execute(&self.pool)
        .await?;
        sqlx::query("SELECT * FROM agent_runs WHERE run_id = $1 AND reported_by = $2")
            .bind(run_id)
            .bind(reporter)
            .fetch_optional(&self.pool)
            .await?
            .map(|row| map_run(&row))
            .transpose()
    }

    async fn request_agent_stop(
        &self,
        run_id: Option<Uuid>,
        requested_by: &str,
        now: DateTime<Utc>,
    ) -> Result<Vec<AgentRun>> {
        sqlx::query(
            "UPDATE agent_runs \
             SET stop_requested_at = $3, stop_requested_by = $2, revision = revision + 1 \
             WHERE ($1::uuid IS NULL OR run_id = $1) AND stoppable \
               AND ended_at IS NULL AND stop_requested_at IS NULL \
             RETURNING *",
        )
        .bind(run_id)
        .bind(requested_by)
        .bind(now)
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(map_run)
        .collect()
    }

    async fn agent_snapshot(
        &self,
        now: DateTime<Utc>,
        window: SnapshotWindow,
    ) -> Result<Vec<RunView>> {
        let window = window.start(now);
        let mut tx = self.pool.begin().await?;
        // One point in time for all the tables below.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let runs: Vec<AgentRun> = sqlx::query(
            "SELECT * FROM agent_runs \
             WHERE (ended_at IS NULL AND updated_at >= $1) OR ended_at >= $2 \
             ORDER BY updated_at DESC, run_id DESC LIMIT $3",
        )
        .bind(now - Duration::hours(SNAPSHOT_SILENT_HOURS))
        .bind(now - Duration::seconds(SNAPSHOT_ENDED_SECONDS))
        .bind(SNAPSHOT_MAX_RUNS as i64)
        .fetch_all(&mut *tx)
        .await?
        .iter()
        .map(map_run)
        .collect::<Result<_>>()?;
        let mut views = Vec::with_capacity(runs.len());
        for run in runs {
            let limit = SNAPSHOT_MAX_EVENTS as i64 + 1;
            let mut rows = sqlx::query(
                "SELECT * FROM agent_events WHERE run_id = $1 AND at >= $2 \
                 ORDER BY at DESC, position DESC LIMIT $3",
            )
            .bind(run.run_id)
            .bind(window)
            .bind(limit)
            .fetch_all(&mut *tx)
            .await?;
            // A tool that has been running since before the window.
            rows.extend(
                sqlx::query(
                    "SELECT s.* FROM agent_events s \
                     WHERE s.run_id = $1 AND s.at < $2 AND s.kind = 'tool.started' \
                       AND NOT EXISTS (SELECT 1 FROM agent_events f \
                         WHERE f.run_id = s.run_id AND f.call_id = s.call_id \
                           AND f.kind = 'tool.finished') \
                     ORDER BY s.at DESC LIMIT $3",
                )
                .bind(run.run_id)
                .bind(window)
                .bind(limit)
                .fetch_all(&mut *tx)
                .await?,
            );
            let events = rows
                .iter()
                .map(|row| map_event(row).map(|stored| stored.event))
                .collect::<Result<_>>()?;
            views.push(load_view(&mut tx, run, events).await?);
        }
        tx.commit().await?;
        Ok(views)
    }

    async fn list_agent_runs(&self, limit: usize) -> Result<Vec<AgentRun>> {
        sqlx::query("SELECT * FROM agent_runs ORDER BY updated_at DESC, run_id DESC LIMIT $1")
            .bind(limit as i64)
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(map_run)
            .collect()
    }

    async fn agent_run(&self, run_id: Uuid) -> Result<Option<RunView>> {
        let mut connection = self.pool.acquire().await?;
        let Some(row) = sqlx::query("SELECT * FROM agent_runs WHERE run_id = $1")
            .bind(run_id)
            .fetch_optional(&mut *connection)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(
            load_view(&mut connection, map_run(&row)?, Vec::new()).await?,
        ))
    }

    async fn list_agent_events(
        &self,
        run_id: Uuid,
        after: i64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        sqlx::query(
            "SELECT * FROM agent_events WHERE run_id = $1 AND position > $2 \
             ORDER BY position LIMIT $3",
        )
        .bind(run_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(map_event)
        .collect()
    }

    async fn prune_agent_runs(&self, before: DateTime<Utc>) -> Result<u64> {
        // Small portions, as in `prune_history`: events first, so that no
        // single delete cascades over a long run.
        let mut removed = 0;
        for _ in 0..20 {
            let rows = sqlx::query(
                "DELETE FROM agent_events WHERE (run_id, event_id) IN ( \
                   SELECT e.run_id, e.event_id FROM agent_events e \
                   JOIN agent_runs r ON r.run_id = e.run_id \
                   WHERE r.updated_at < $1 LIMIT 5000)",
            )
            .bind(before)
            .execute(&self.pool)
            .await?
            .rows_affected();
            if rows == 0 {
                removed = sqlx::query(
                    "DELETE FROM agent_runs r WHERE r.updated_at < $1 \
                       AND NOT EXISTS (SELECT 1 FROM agent_events e WHERE e.run_id = r.run_id)",
                )
                .bind(before)
                .execute(&self.pool)
                .await?
                .rows_affected();
                break;
            }
        }
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    //! One set of rules, run against both stores: in memory always, in
    //! Postgres when `CONDUCTOR_TEST_DATABASE_URL` is set (see the notes in
    //! `postgres.rs`).
    use super::*;
    use crate::{
        agent_runs::{
            NewAgentRun, challenge_subject,
            tests::{at, check, event, task},
        },
        challenges::{NewChallenge, OutcomeUpdate},
        repository::ConductorRepository,
        storage::memory::MemoryRepository,
    };
    use serde_json::json;

    fn run(reporter: &str, stoppable: bool) -> AgentRun {
        NewAgentRun {
            run_id: Uuid::new_v4(),
            label: "test-run".to_string(),
            source: "test".to_string(),
            mode: RunMode::Lab,
            stoppable,
            work_item_id: None,
            started_at: Some(at(0)),
        }
        .into_run(reporter, at(0))
        .expect("run")
    }

    fn message(from: &str, to: &str, second: i64) -> AgentEvent {
        AgentEvent {
            to_agent_id: Some(to.to_string()),
            message_kind: Some(MessageKind::Message),
            size_bytes: Some(120),
            ..event(EventKind::MessageSent, from, second)
        }
    }

    fn tool(kind: EventKind, agent: &str, second: i64, call: &str) -> AgentEvent {
        AgentEvent {
            tool: Some("Read".to_string()),
            call_id: Some(call.to_string()),
            outcome: (kind == EventKind::ToolFinished).then_some(ToolOutcome::Ok),
            ..event(kind, agent, second)
        }
    }

    async fn stored(
        store: &dyn ConductorRepository,
        id: Uuid,
        events: &[AgentEvent],
        second: i64,
    ) -> (RunView, usize, usize) {
        match store
            .record_agent_events(id, "customers:one", events, at(second))
            .await
            .expect("record")
        {
            RecordEvents::Stored {
                update,
                accepted,
                duplicates,
            } => (*update, accepted, duplicates),
            other => panic!("not stored: {other:?}"),
        }
    }

    async fn store_rules(store: &dyn ConductorRepository) {
        let run = run("customers:one", true);
        let id = run.run_id;
        let open = |run: AgentRun| async move { store.open_agent_run(&run).await.expect("open") };
        assert_eq!(open(run.clone()).await, OpenRun::Opened(run.clone()));
        assert_eq!(open(run.clone()).await, OpenRun::Existing(run.clone()));
        let stranger = AgentRun {
            reported_by: "customers:two".to_string(),
            ..run.clone()
        };
        assert_eq!(open(stranger).await, OpenRun::NotYours);

        // Every field of every kind comes back as it was sent.
        let digest = "a".repeat(64);
        let batch = vec![
            tool(EventKind::ToolStarted, "a1", 1, "c1"),
            AgentEvent {
                duration_ms: Some(900),
                step: Some(Step::Search),
                ..tool(EventKind::ToolFinished, "a1", 2, "c1")
            },
            AgentEvent {
                model: Some("model-1".to_string()),
                input_tokens: Some(10),
                output_tokens: Some(5),
                ..event(EventKind::ModelFinished, "a1", 3)
            },
            message("a1", "a2", 4),
            task("a2", 5, "t1", TaskState::Working),
            AgentEvent {
                task_id: Some("t1".to_string()),
                artifact_id: Some("p1".to_string()),
                artifact_kind: Some(ArtifactKind::Patch),
                sha256: Some(digest),
                size_bytes: Some(44),
                ..event(EventKind::ArtifactRecorded, "a2", 6)
            },
            AgentEvent {
                agent_state: Some(AgentState::Idle),
                ..event(EventKind::AgentStatus, "a2", 7)
            },
        ];
        // The same event twice in one batch counts once.
        let doubled = [&batch[..], &batch[..1]].concat();
        let (update, accepted, duplicates) = stored(store, id, &doubled, 10).await;
        assert_eq!((accepted, duplicates), (7, 1));
        assert_eq!(update.run.revision, 2);
        assert_eq!(update.events, batch);
        assert_eq!(update.agents.len(), 2);
        assert_eq!(
            update.routes,
            vec![Route {
                from: "a1".to_string(),
                to: "a2".to_string(),
                count: 1
            }]
        );
        let listed = store.list_agent_events(id, 0, 100).await.expect("list");
        let listed_events: Vec<AgentEvent> =
            listed.iter().map(|stored| stored.event.clone()).collect();
        assert_eq!(listed_events, batch);
        let rest = store
            .list_agent_events(id, listed[4].position, 100)
            .await
            .expect("page");
        assert_eq!(rest, listed[5..]);

        // Sent again, whole or in part: nothing changes, not even the
        // revision.
        let (update, accepted, duplicates) = stored(store, id, &batch, 11).await;
        assert_eq!((accepted, duplicates, update.run.revision), (0, 7, 2));
        let (update, accepted, _) =
            stored(store, id, &[batch[0].clone(), message("a1", "a2", 12)], 12).await;
        assert_eq!((accepted, update.run.revision), (1, 3));
        assert_eq!(update.routes[0].count, 2, "counts are totals of the run");
        assert_eq!(update.agents.len(), 1, "only the changed agent");

        // Only the identity that opened the run reports it.
        for (reporter, run_id, expected) in [
            ("customers:two", id, RecordEvents::NotYours),
            ("admin", id, RecordEvents::NotYours),
            ("customers:one", Uuid::new_v4(), RecordEvents::NotFound),
        ] {
            assert_eq!(
                store
                    .record_agent_events(run_id, reporter, &[message("a1", "a2", 13)], at(13))
                    .await
                    .expect("record"),
                expected
            );
        }

        // One bad event refuses the whole batch and leaves no trace of it.
        let before = store.agent_run(id).await.expect("run").expect("run");
        let refused = store
            .record_agent_events(
                id,
                "customers:one",
                &[
                    message("a1", "a3", 14),
                    task("a2", 14, "t1", TaskState::Completed),
                    check("a2", 15, "t1", Verdict::Upheld),
                ],
                at(15),
            )
            .await
            .expect("record");
        assert!(matches!(refused, RecordEvents::Refused(_)), "{refused:?}");
        assert_eq!(store.agent_run(id).await.expect("run"), Some(before));
        assert_eq!(
            store
                .list_agent_events(id, 0, 100)
                .await
                .expect("list")
                .len(),
            8
        );

        // A check that names a challenge follows that challenge's outcome.
        let new_challenge = |kind: &str, subject: String, recorded_by: &str| {
            NewChallenge {
                id: None,
                subject_kind: kind.to_string(),
                subject_ref: subject,
                challenger_id: "a3".to_string(),
                challenger_version: String::new(),
                claim: "the result of the task stands".to_string(),
                verdict: Verdict::Upheld,
                evidence: json!({}),
                cost: json!({}),
                created_at: None,
            }
            .into_challenge(recorded_by)
        };
        let challenge = new_challenge("agent_task", challenge_subject(id, "t1"), "customers:two");
        store.insert_challenge(&challenge).await.expect("challenge");
        let checked = AgentEvent {
            challenge_id: Some(challenge.id),
            ..check("a3", 17, "t1", Verdict::Upheld)
        };
        let (update, ..) = stored(
            store,
            id,
            &[task("a2", 16, "t1", TaskState::Completed), checked],
            17,
        )
        .await;
        assert_eq!((update.score.accepted, update.score.checked), (1, 1));
        assert!(update.tasks[0].independent, "another identity recorded it");
        store
            .record_challenge_outcome(
                challenge.id,
                &OutcomeUpdate {
                    outcome: Outcome::Bad,
                    outcome_detail: None,
                    outcome_source: "test".to_string(),
                    outcome_at: None,
                    overwrite: false,
                },
                "test",
            )
            .await
            .expect("outcome");
        let view = store.agent_run(id).await.expect("run").expect("run");
        assert_eq!((view.score.accepted, view.score.checked), (0, 1));
        assert_eq!(view.tasks[0].outcome, Some(Outcome::Bad));

        // The reporter's own challenge is not independent, and a challenge
        // about something else says nothing about the task.
        for (task_id, kind, subject, recorded_by, independent, outcome) in [
            ("t2", "agent_task", "t2", "customers:one", false, true),
            ("t3", "agent_task", "t2", "customers:two", false, false),
            ("t4", "advisory", "t4", "customers:two", false, false),
            ("t5", "agent_task", "t5", "conductor", true, true),
        ] {
            let challenge = new_challenge(kind, challenge_subject(id, subject), recorded_by);
            store.insert_challenge(&challenge).await.expect("challenge");
            store
                .record_challenge_outcome(
                    challenge.id,
                    &OutcomeUpdate {
                        outcome: Outcome::Good,
                        outcome_detail: None,
                        outcome_source: "test".to_string(),
                        outcome_at: None,
                        overwrite: false,
                    },
                    "test",
                )
                .await
                .expect("outcome");
            let (update, ..) = stored(
                store,
                id,
                &[
                    task("a2", 20, task_id, TaskState::Working),
                    task("a2", 21, task_id, TaskState::Completed),
                    AgentEvent {
                        challenge_id: Some(challenge.id),
                        ..check("a3", 22, task_id, Verdict::Upheld)
                    },
                ],
                22,
            )
            .await;
            let found = &update.tasks[0];
            assert_eq!(found.independent, independent, "{task_id}");
            assert_eq!(found.outcome.is_some(), outcome, "{task_id}");
        }

        // A report that comes late is stored and changes no state.
        let late = task("a2", 15, "t1", TaskState::Working);
        let before = store.agent_run(id).await.expect("run").expect("run").tasks;
        let (_, accepted, _) = stored(store, id, &[late], 23).await;
        assert_eq!(accepted, 1);
        let after = store.agent_run(id).await.expect("run").expect("run").tasks;
        assert_eq!(after, before);
    }

    async fn snapshot_rules(store: &dyn ConductorRepository) {
        let (live, quiet, ended) = (
            run("customers:one", true),
            run("customers:one", true),
            run("customers:one", false),
        );
        for run in [&live, &quiet, &ended] {
            store.open_agent_run(run).await.expect("open");
        }
        let hours = |count: i64| count * 3_600;
        let now = hours(30);
        stored(store, quiet.run_id, &[message("a1", "a2", 1)], 1).await;
        let running = tool(EventKind::ToolStarted, "a1", 5, "long");
        let done = [
            tool(EventKind::ToolStarted, "a1", 6, "short"),
            tool(EventKind::ToolFinished, "a1", 7, "short"),
        ];
        let recent = message("a2", "a1", now - 60);
        stored(
            store,
            live.run_id,
            &[
                running.clone(),
                done[0].clone(),
                done[1].clone(),
                recent.clone(),
            ],
            now - 60,
        )
        .await;
        store
            .finish_agent_run(ended.run_id, "customers:one", at(now - 30))
            .await
            .expect("finish")
            .expect("own run");

        let ids = |views: &[RunView]| {
            views
                .iter()
                .map(|view| view.run.run_id)
                .collect::<Vec<Uuid>>()
        };
        let quarter = SnapshotWindow::QuarterHour;
        let views = store
            .agent_snapshot(at(now), quarter)
            .await
            .expect("snapshot");
        // Not the run that has been silent for more than a day.
        assert_eq!(ids(&views), vec![ended.run_id, live.run_id]);
        // The window, and the one tool that is still running since before it.
        assert_eq!(views[1].events, vec![running.clone(), recent.clone()]);
        assert_eq!(views[1].agents[0].steps, 1);
        let later = at(now + 1_000);
        let views = store.agent_snapshot(later, quarter).await.expect("later");
        assert_eq!(ids(&views), vec![live.run_id], "the ended run has gone");
        // The recent message has left the quarter, not the hour; the whole
        // run has everything.
        assert_eq!(views[0].events, vec![running.clone()]);
        for (window, events) in [
            (SnapshotWindow::Hour, vec![running.clone(), recent.clone()]),
            (
                SnapshotWindow::Run,
                vec![running, done[0].clone(), done[1].clone(), recent],
            ),
        ] {
            let views = store.agent_snapshot(later, window).await.expect("window");
            assert_eq!(ids(&views), vec![live.run_id], "{window:?}");
            assert_eq!(views[0].events, events, "{window:?}");
        }

        // An ended run takes no events, until its own sender opens it again.
        let refused = store
            .record_agent_events(
                ended.run_id,
                "customers:one",
                &[message("a1", "a2", now)],
                at(now),
            )
            .await
            .expect("record");
        assert_eq!(refused, RecordEvents::Ended);
        assert!(matches!(
            store.open_agent_run(&ended).await.expect("open"),
            OpenRun::Existing(run) if run.ended_at.is_none()
        ));
        assert_eq!(
            store
                .finish_agent_run(live.run_id, "customers:two", at(now))
                .await
                .expect("finish"),
            None,
            "nobody ends the run of another"
        );

        // Pruning goes by the last change.
        let removed = store.prune_agent_runs(at(hours(10))).await.expect("prune");
        assert_eq!(removed, 1 + 1, "the silent run and the reopened one");
        assert!(store.agent_run(quiet.run_id).await.expect("run").is_none());
        assert!(
            store
                .list_agent_events(quiet.run_id, 0, 10)
                .await
                .expect("list")
                .is_empty()
        );
        assert!(store.agent_run(live.run_id).await.expect("run").is_some());
    }

    async fn stop_rules(store: &dyn ConductorRepository) {
        let (first, second, observed) = (
            run("customers:one", true),
            run("customers:one", true),
            run("customers:one", false),
        );
        for run in [&first, &second, &observed] {
            store.open_agent_run(run).await.expect("open");
        }
        let asked = |runs: Vec<AgentRun>| {
            let mut ids: Vec<Uuid> = runs.iter().map(|run| run.run_id).collect();
            ids.sort();
            ids
        };
        let stop = |id: Option<Uuid>, second: i64| async move {
            store
                .request_agent_stop(id, "admin", at(second))
                .await
                .expect("stop")
        };
        assert_eq!(asked(stop(Some(first.run_id), 5).await), vec![first.run_id]);
        assert!(stop(Some(first.run_id), 6).await.is_empty());
        assert!(stop(Some(observed.run_id), 6).await.is_empty());
        assert_eq!(asked(stop(None, 7).await), vec![second.run_id]);
        let view = store
            .agent_run(first.run_id)
            .await
            .expect("run")
            .expect("run");
        assert_eq!(view.run.stop_requested_at, Some(at(5)));
        assert_eq!(view.run.stop_requested_by.as_deref(), Some("admin"));
        // Stopped is stopped: ending and opening it again changes nothing.
        store
            .finish_agent_run(first.run_id, "customers:one", at(8))
            .await
            .expect("finish");
        assert!(matches!(
            store.open_agent_run(&first).await.expect("open"),
            OpenRun::Existing(run) if run.ended_at == Some(at(8))
        ));
    }

    #[tokio::test]
    async fn memory_follows_the_store_rules() {
        store_rules(&MemoryRepository::new()).await;
        snapshot_rules(&MemoryRepository::new()).await;
        stop_rules(&MemoryRepository::new()).await;
    }

    #[tokio::test]
    async fn postgres_follows_the_store_rules() {
        let Some(store) = crate::storage::postgres::tests::repository().await else {
            return;
        };
        store_rules(&store).await;
    }

    #[tokio::test]
    async fn postgres_follows_the_snapshot_rules() {
        let Some(store) = crate::storage::postgres::tests::repository().await else {
            return;
        };
        snapshot_rules(&store).await;
    }

    #[tokio::test]
    async fn postgres_follows_the_stop_rules() {
        let Some(store) = crate::storage::postgres::tests::repository().await else {
            return;
        };
        stop_rules(&store).await;
    }

    /// The tables have no column that could take a text: every text column
    /// is one of these names, words and identifiers.
    #[tokio::test]
    async fn the_event_table_has_no_free_text_column() {
        let Some(store) = crate::storage::postgres::tests::repository().await else {
            return;
        };
        let columns: Vec<String> = sqlx::query(
            "SELECT column_name::text AS name FROM information_schema.columns \
             WHERE table_name = 'agent_events' \
               AND data_type NOT IN ('uuid', 'bigint', 'timestamp with time zone') \
             ORDER BY name",
        )
        .fetch_all(&store.pool)
        .await
        .expect("columns")
        .iter()
        .map(|row| row.get("name"))
        .collect();
        assert_eq!(
            columns,
            [
                "agent_id",
                "artifact_id",
                "artifact_kind",
                "call_id",
                "check_method",
                "kind",
                "message_kind",
                "model",
                "outcome",
                "sha256",
                "state",
                "step",
                "task_id",
                "to_agent_id",
                "tool",
                "verdict",
            ]
        );
    }

    /// Batches of one run that arrive at the same moment are stored one
    /// after the other: no step and no revision is lost.
    #[tokio::test]
    async fn postgres_keeps_every_step_of_parallel_reports() {
        let Some(store) = crate::storage::postgres::tests::repository().await else {
            return;
        };
        let run = run("customers:one", true);
        store.open_agent_run(&run).await.expect("open");
        let batches: Vec<[AgentEvent; 1]> = (0..12)
            .map(|index| {
                [tool(
                    EventKind::ToolFinished,
                    "a1",
                    index,
                    &format!("c{index}"),
                )]
            })
            .collect();
        futures::future::join_all(
            batches
                .iter()
                .map(|batch| store.record_agent_events(run.run_id, "customers:one", batch, at(20))),
        )
        .await
        .into_iter()
        .for_each(|result| assert!(matches!(result, Ok(RecordEvents::Stored { .. }))));
        let view = store
            .agent_run(run.run_id)
            .await
            .expect("run")
            .expect("run");
        assert_eq!((view.agents[0].steps, view.run.revision), (12, 13));
    }
}
