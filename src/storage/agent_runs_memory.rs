//! Agent runs in memory, for tests and local use without a database.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use uuid::Uuid;

use super::memory::MemoryRepository;
use crate::{
    agent_runs::{
        AgentEvent, AgentRun, AgentRunStore, Changed, EventKind, LedgerEntry, OpenRun,
        RecordEvents, Route, RunState, RunTask, RunView, SNAPSHOT_ENDED_SECONDS,
        SNAPSHOT_MAX_EVENTS, SNAPSHOT_MAX_RUNS, SNAPSHOT_SILENT_HOURS, Score, SnapshotWindow,
        StoredEvent,
    },
    challenges::Challenge,
};

pub struct StoredRun {
    run: AgentRun,
    state: RunState,
    events: Vec<StoredEvent>,
    ids: HashSet<Uuid>,
}

#[derive(Default)]
pub struct AgentRuns {
    runs: BTreeMap<Uuid, StoredRun>,
    position: i64,
}

impl StoredRun {
    fn routes(&self) -> Vec<Route> {
        let mut counts: BTreeMap<(String, String), i64> = BTreeMap::new();
        for stored in &self.events {
            if let Some(to) = &stored.event.to_agent_id {
                *counts
                    .entry((stored.event.agent_id.clone(), to.clone()))
                    .or_default() += 1;
            }
        }
        counts
            .into_iter()
            .map(|((from, to), count)| Route { from, to, count })
            .collect()
    }

    fn tasks(&self, challenges: &HashMap<Uuid, Challenge>) -> Vec<RunTask> {
        self.state
            .tasks
            .values()
            .cloned()
            .map(|mut task| {
                let challenge = task.challenge_id.and_then(|id| challenges.get(&id));
                task.follow(
                    &self.run,
                    challenge.map(|challenge| LedgerEntry {
                        subject_kind: &challenge.subject_kind,
                        subject_ref: &challenge.subject_ref,
                        recorded_by: &challenge.recorded_by,
                        outcome: challenge.outcome,
                    }),
                );
                task
            })
            .collect()
    }

    fn view(
        &self,
        challenges: &HashMap<Uuid, Challenge>,
        mut events: Vec<AgentEvent>,
        limit: usize,
    ) -> RunView {
        let tasks = self.tasks(challenges);
        events.sort_by_key(|event| event.at);
        let truncated = events.len() > limit;
        if truncated {
            events.drain(..events.len() - limit);
        }
        RunView {
            run: self.run.clone(),
            agents: self.state.agents.values().cloned().collect(),
            score: Score::of(&tasks),
            tasks,
            routes: self.routes(),
            events,
            truncated,
        }
    }
}

#[async_trait]
impl AgentRunStore for MemoryRepository {
    async fn open_agent_run(&self, run: &AgentRun) -> Result<OpenRun> {
        let mut store = self.agent_runs.write().await;
        let Some(stored) = store.runs.get_mut(&run.run_id) else {
            store.runs.insert(
                run.run_id,
                StoredRun {
                    run: run.clone(),
                    state: RunState::default(),
                    events: Vec::new(),
                    ids: HashSet::new(),
                },
            );
            return Ok(OpenRun::Opened(run.clone()));
        };
        if stored.run.reported_by != run.reported_by {
            return Ok(OpenRun::NotYours);
        }
        if stored.run.ended_at.is_some() && stored.run.stop_requested_at.is_none() {
            stored.run.ended_at = None;
            stored.run.updated_at = run.updated_at;
            stored.run.revision += 1;
        }
        Ok(OpenRun::Existing(stored.run.clone()))
    }

    async fn record_agent_events(
        &self,
        run_id: Uuid,
        reporter: &str,
        events: &[AgentEvent],
        now: DateTime<Utc>,
    ) -> Result<RecordEvents> {
        let challenges = self.challenges.read().await;
        let mut store = self.agent_runs.write().await;
        let mut position = store.position;
        let Some(stored) = store.runs.get_mut(&run_id) else {
            return Ok(RecordEvents::NotFound);
        };
        if stored.run.reported_by != reporter {
            return Ok(RecordEvents::NotYours);
        }
        if stored.run.ended_at.is_some() {
            return Ok(RecordEvents::Ended);
        }
        let mut state = stored.state.clone();
        let mut changed = Changed::default();
        let mut new_ids = HashSet::new();
        let mut fresh = Vec::new();
        for event in events {
            if stored.ids.contains(&event.event_id) || !new_ids.insert(event.event_id) {
                continue;
            }
            if let Err(reason) = state.apply(event, &mut changed) {
                return Ok(RecordEvents::Refused(reason));
            }
            fresh.push(event.clone());
        }
        let duplicates = events.len() - fresh.len();
        if !fresh.is_empty() {
            stored.state = state;
            stored.ids.extend(new_ids);
            for event in &fresh {
                position += 1;
                stored.events.push(StoredEvent {
                    position,
                    event: event.clone(),
                });
            }
            stored.run.revision += 1;
            stored.run.updated_at = now;
        }
        let accepted = fresh.len();
        let mut update = stored.view(&challenges, fresh, usize::MAX);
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
        store.position = position;
        Ok(RecordEvents::Stored {
            update: Box::new(update),
            accepted,
            duplicates,
        })
    }

    async fn finish_agent_run(
        &self,
        run_id: Uuid,
        reporter: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<AgentRun>> {
        let mut store = self.agent_runs.write().await;
        let Some(stored) = store
            .runs
            .get_mut(&run_id)
            .filter(|stored| stored.run.reported_by == reporter)
        else {
            return Ok(None);
        };
        if stored.run.ended_at.is_none() {
            stored.run.ended_at = Some(now);
            stored.run.updated_at = now;
            stored.run.revision += 1;
        }
        Ok(Some(stored.run.clone()))
    }

    async fn request_agent_stop(
        &self,
        run_id: Option<Uuid>,
        requested_by: &str,
        now: DateTime<Utc>,
    ) -> Result<Vec<AgentRun>> {
        let mut store = self.agent_runs.write().await;
        Ok(store
            .runs
            .values_mut()
            .map(|stored| &mut stored.run)
            .filter(|run| {
                run_id.is_none_or(|id| id == run.run_id)
                    && run.stoppable
                    && run.ended_at.is_none()
                    && run.stop_requested_at.is_none()
            })
            .map(|run| {
                run.stop_requested_at = Some(now);
                run.stop_requested_by = Some(requested_by.to_string());
                run.revision += 1;
                run.clone()
            })
            .collect())
    }

    async fn agent_snapshot(
        &self,
        now: DateTime<Utc>,
        window: SnapshotWindow,
    ) -> Result<Vec<RunView>> {
        let challenges = self.challenges.read().await;
        let store = self.agent_runs.read().await;
        let window = window.start(now);
        let just_ended = now - Duration::seconds(SNAPSHOT_ENDED_SECONDS);
        let silent = now - Duration::hours(SNAPSHOT_SILENT_HOURS);
        let mut shown: Vec<&StoredRun> = store
            .runs
            .values()
            .filter(|stored| match stored.run.ended_at {
                Some(ended) => ended >= just_ended,
                None => stored.run.updated_at >= silent,
            })
            .collect();
        shown.sort_by_key(|stored| std::cmp::Reverse((stored.run.updated_at, stored.run.run_id)));
        shown.truncate(SNAPSHOT_MAX_RUNS);
        Ok(shown
            .into_iter()
            .map(|stored| {
                let finished: BTreeSet<&str> = stored
                    .events
                    .iter()
                    .filter(|stored| stored.event.kind == EventKind::ToolFinished)
                    .filter_map(|stored| stored.event.call_id.as_deref())
                    .collect();
                let events = stored
                    .events
                    .iter()
                    .map(|stored| &stored.event)
                    .filter(|event| {
                        event.at >= window
                            || (event.kind == EventKind::ToolStarted
                                && event
                                    .call_id
                                    .as_deref()
                                    .is_some_and(|call| !finished.contains(call)))
                    })
                    .cloned()
                    .collect();
                stored.view(&challenges, events, SNAPSHOT_MAX_EVENTS)
            })
            .collect())
    }

    async fn list_agent_runs(&self, limit: usize) -> Result<Vec<AgentRun>> {
        let store = self.agent_runs.read().await;
        let mut runs: Vec<AgentRun> = store
            .runs
            .values()
            .map(|stored| stored.run.clone())
            .collect();
        runs.sort_by_key(|run| std::cmp::Reverse((run.updated_at, run.run_id)));
        runs.truncate(limit);
        Ok(runs)
    }

    async fn agent_run(&self, run_id: Uuid) -> Result<Option<RunView>> {
        let challenges = self.challenges.read().await;
        let store = self.agent_runs.read().await;
        Ok(store
            .runs
            .get(&run_id)
            .map(|stored| stored.view(&challenges, Vec::new(), 0)))
    }

    async fn list_agent_events(
        &self,
        run_id: Uuid,
        after: i64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let store = self.agent_runs.read().await;
        Ok(store
            .runs
            .get(&run_id)
            .into_iter()
            .flat_map(|stored| &stored.events)
            .filter(|stored| stored.position > after)
            .take(limit)
            .cloned()
            .collect())
    }

    async fn prune_agent_runs(&self, before: DateTime<Utc>) -> Result<u64> {
        let mut store = self.agent_runs.write().await;
        let held = store.runs.len();
        store
            .runs
            .retain(|_, stored| stored.run.updated_at >= before);
        Ok((held - store.runs.len()) as u64)
    }
}
