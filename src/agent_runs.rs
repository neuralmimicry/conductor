//! Agent runs: which agents are at work, on what step, and who sent a
//! message to whom.
//!
//! A run is opened by one identity, and only that identity may report its
//! events.  The contract is `docs/schemas/agent-events.v1.schema.json`:
//! names, kinds, sizes and times.  There is no field for the text of a
//! message, a command, a path or a tool result, unknown fields are refused,
//! and the tables have no column that could hold such text.
//!
//! Names follow A2A 1.0 (task states, messages, artifacts) and the
//! OpenTelemetry `gen_ai` conventions (agents, tools, token counts).
//!
//! Both stores share the rules in [`RunState::apply`], so a run reads the
//! same whichever store holds it.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::challenges::{AGENT_TASK_SUBJECT, Outcome, Verdict, wilson_interval};

pub const EVENT_SCHEMA: &str = "nm.agent-events/1";
pub const SNAPSHOT_SCHEMA: &str = "nm.agent-snapshot/1";
pub const MAX_EVENTS_PER_REPORT: usize = 500;
/// A run with more agents or tasks than this is a runaway, not a plan.
pub const MAX_AGENTS_PER_RUN: usize = 256;
pub const MAX_TASKS_PER_RUN: usize = 2_000;
/// How far a sender's clock may run ahead of Conductor's.
const MAX_CLOCK_LEAD_SECONDS: i64 = 300;
/// A run that ended stays on the live page for a quarter of an hour.
pub const SNAPSHOT_ENDED_SECONDS: i64 = 900;
/// A run that nobody ended and that has been silent for a day is over.
pub const SNAPSHOT_SILENT_HOURS: i64 = 24;
pub const SNAPSHOT_MAX_RUNS: usize = 20;
/// For each run; the newest stay and the view says that it is cut.
pub const SNAPSHOT_MAX_EVENTS: usize = 10_000;

/// An enum stored and sent as a fixed word.
macro_rules! word_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $word:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
        pub enum $name { $(#[serde(rename = $word)] $variant),+ }

        impl $name {
            pub const WORDS: &'static [&'static str] = &[$($word),+];

            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $word),+ }
            }

            pub fn from_db(value: &str) -> Option<Self> {
                match value { $($word => Some(Self::$variant),)+ _ => None }
            }
        }
    };
}

word_enum!(EventKind {
    AgentCreated => "agent.created",
    AgentStatus => "agent.status",
    ToolStarted => "tool.started",
    ToolFinished => "tool.finished",
    ModelFinished => "model.finished",
    MessageSent => "message.sent",
    TaskStatus => "task.status",
    ArtifactRecorded => "artifact.recorded",
    CheckRecorded => "check.recorded",
});
word_enum!(
    /// The five steps of an orchestrated piece of work.
    Step {
        Delegate => "delegate",
        Search => "search",
        Exchange => "exchange",
        Verify => "verify",
        Merge => "merge",
    }
);
word_enum!(Role {
    Coordinator => "coordinator",
    Planner => "planner",
    Researcher => "researcher",
    Executor => "executor",
    Verifier => "verifier",
    Merger => "merger",
    Other => "other",
});
word_enum!(AgentState {
    Working => "working",
    Idle => "idle",
    Finished => "finished",
    Failed => "failed",
    Canceled => "canceled",
});
word_enum!(
    /// A2A 1.0 task states.
    TaskState {
        Submitted => "submitted",
        Working => "working",
        InputRequired => "input_required",
        AuthRequired => "auth_required",
        Completed => "completed",
        Failed => "failed",
        Canceled => "canceled",
        Rejected => "rejected",
    }
);
word_enum!(ToolOutcome {
    Ok => "ok",
    Error => "error",
    Refused => "refused",
    Canceled => "canceled",
});
word_enum!(MessageKind {
    Delegation => "delegation",
    Message => "message",
    Result => "result",
});
word_enum!(ArtifactKind {
    Plan => "plan",
    Findings => "findings",
    Patch => "patch",
    TestReport => "test_report",
    PullRequest => "pull_request",
    Dataset => "dataset",
});
word_enum!(CheckMethod {
    Program => "program",
    Lookup => "lookup",
    Model => "model",
});
word_enum!(RunMode {
    Live => "live",
    Replay => "replay",
    Lab => "lab",
});

word_enum!(
    /// The time that a snapshot covers.
    SnapshotWindow {
        QuarterHour => "15min",
        Hour => "1h",
        Run => "run",
    }
);

impl SnapshotWindow {
    /// `None`: the whole run.
    pub fn seconds(self) -> Option<i64> {
        match self {
            Self::QuarterHour => Some(900),
            Self::Hour => Some(3_600),
            Self::Run => None,
        }
    }

    pub fn start(self, now: DateTime<Utc>) -> DateTime<Utc> {
        self.seconds().map_or(DateTime::UNIX_EPOCH, |seconds| {
            now - Duration::seconds(seconds)
        })
    }
}

impl TaskState {
    /// Who reports one of these is at work on the task.  Any other state can
    /// also be reported by the agent that handed the task out.
    pub fn names_worker(self) -> bool {
        matches!(
            self,
            Self::Working | Self::InputRequired | Self::AuthRequired
        )
    }

    /// A2A: a final task takes no further change.
    pub fn is_final(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Canceled | Self::Rejected
        )
    }
}

fn matches_shape(value: &str, max: usize, extra: &[char]) -> bool {
    let mut characters = value.chars();
    value.len() <= max
        && characters
            .next()
            .is_some_and(|first| first.is_ascii_alphanumeric())
        && characters
            .all(|character| character.is_ascii_alphanumeric() || extra.contains(&character))
}

fn valid_id(value: &str) -> bool {
    matches_shape(value, 64, &['_', '-'])
}

fn valid_name(value: &str) -> bool {
    matches_shape(value, 40, &['_', '.', '-'])
}

fn valid_label(value: &str) -> bool {
    matches_shape(value, 64, &['_', '.', ':', '-'])
}

/// One reported event.  Which fields a kind takes is in [`EventKind::fields`];
/// a test holds that table against the published schema.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentEvent {
    pub event_id: Uuid,
    pub at: DateTime<Utc>,
    pub kind: EventKind,
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<Step>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<Role>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_state: Option<AgentState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<ToolOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_kind: Option<MessageKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_state: Option<TaskState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_kind: Option<ArtifactKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<Verdict>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<CheckMethod>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub challenge_id: Option<Uuid>,
}

impl EventKind {
    /// The fields a kind needs, and those it may have besides.  `task_id`
    /// and `step` are allowed everywhere.
    pub fn fields(self) -> (&'static [&'static str], &'static [&'static str]) {
        match self {
            Self::AgentCreated => (&["name"], &["role", "parent_agent_id", "model"]),
            Self::AgentStatus => (&["agent_state"], &[]),
            Self::ToolStarted => (&["tool", "call_id"], &[]),
            Self::ToolFinished => (&["tool", "call_id", "outcome"], &["duration_ms"]),
            Self::ModelFinished => (
                &[],
                &["model", "input_tokens", "output_tokens", "duration_ms"],
            ),
            Self::MessageSent => (&["to_agent_id", "message_kind"], &["size_bytes"]),
            Self::TaskStatus => (&["task_id", "task_state"], &[]),
            Self::ArtifactRecorded => (
                &["task_id", "artifact_id", "artifact_kind"],
                &["size_bytes", "sha256"],
            ),
            Self::CheckRecorded => (&["task_id", "verdict", "method"], &["challenge_id"]),
        }
    }
}

impl AgentEvent {
    pub fn new(
        event_id: Uuid,
        at: DateTime<Utc>,
        kind: EventKind,
        agent_id: impl Into<String>,
    ) -> Self {
        Self {
            event_id,
            at,
            kind,
            agent_id: agent_id.into(),
            task_id: None,
            step: None,
            name: None,
            role: None,
            parent_agent_id: None,
            model: None,
            agent_state: None,
            tool: None,
            call_id: None,
            outcome: None,
            duration_ms: None,
            input_tokens: None,
            output_tokens: None,
            to_agent_id: None,
            message_kind: None,
            size_bytes: None,
            task_state: None,
            artifact_id: None,
            artifact_kind: None,
            sha256: None,
            verdict: None,
            method: None,
            challenge_id: None,
        }
    }

    fn present(&self) -> Vec<&'static str> {
        [
            ("task_id", self.task_id.is_some()),
            ("step", self.step.is_some()),
            ("name", self.name.is_some()),
            ("role", self.role.is_some()),
            ("parent_agent_id", self.parent_agent_id.is_some()),
            ("model", self.model.is_some()),
            ("agent_state", self.agent_state.is_some()),
            ("tool", self.tool.is_some()),
            ("call_id", self.call_id.is_some()),
            ("outcome", self.outcome.is_some()),
            ("duration_ms", self.duration_ms.is_some()),
            ("input_tokens", self.input_tokens.is_some()),
            ("output_tokens", self.output_tokens.is_some()),
            ("to_agent_id", self.to_agent_id.is_some()),
            ("message_kind", self.message_kind.is_some()),
            ("size_bytes", self.size_bytes.is_some()),
            ("task_state", self.task_state.is_some()),
            ("artifact_id", self.artifact_id.is_some()),
            ("artifact_kind", self.artifact_kind.is_some()),
            ("sha256", self.sha256.is_some()),
            ("verdict", self.verdict.is_some()),
            ("method", self.method.is_some()),
            ("challenge_id", self.challenge_id.is_some()),
        ]
        .into_iter()
        .filter_map(|(field, present)| present.then_some(field))
        .collect()
    }

    /// Checks the event against the contract.  A refusal names the field,
    /// never its value: a value that does not fit may be the very text that
    /// must not travel further.
    pub fn validate(&self, now: DateTime<Utc>) -> std::result::Result<(), String> {
        let kind = self.kind.as_str();
        let present = self.present();
        let (required, optional) = self.kind.fields();
        if let Some(missing) = required.iter().find(|field| !present.contains(field)) {
            return Err(format!("{kind} needs {missing}"));
        }
        if let Some(extra) = present.iter().find(|field| {
            !required.contains(field)
                && !optional.contains(field)
                && !["task_id", "step"].contains(field)
        }) {
            return Err(format!("{kind} does not take {extra}"));
        }
        for (field, value) in [
            ("agent_id", Some(&self.agent_id)),
            ("task_id", self.task_id.as_ref()),
            ("parent_agent_id", self.parent_agent_id.as_ref()),
            ("to_agent_id", self.to_agent_id.as_ref()),
            ("call_id", self.call_id.as_ref()),
            ("artifact_id", self.artifact_id.as_ref()),
        ] {
            if value.is_some_and(|value| !valid_id(value)) {
                return Err(format!("{field} is not a valid identifier"));
            }
        }
        if self.name.as_deref().is_some_and(|name| !valid_name(name)) {
            return Err("name is not a valid agent name".to_string());
        }
        for (field, value) in [("model", &self.model), ("tool", &self.tool)] {
            if value.as_deref().is_some_and(|value| !valid_label(value)) {
                return Err(format!("{field} is not a valid label"));
            }
        }
        for (field, value) in [
            ("duration_ms", self.duration_ms),
            ("input_tokens", self.input_tokens),
            ("output_tokens", self.output_tokens),
            ("size_bytes", self.size_bytes),
        ] {
            if value.is_some_and(|value| !(0..=1_000_000_000_000).contains(&value)) {
                return Err(format!("{field} is out of range"));
            }
        }
        if self.sha256.as_deref().is_some_and(|digest| {
            digest.len() != 64
                || !digest
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        }) {
            return Err("sha256 must be 64 lower-case hexadecimal digits".to_string());
        }
        if self.at > now + Duration::seconds(MAX_CLOCK_LEAD_SECONDS) {
            return Err("at lies in the future".to_string());
        }
        if self.to_agent_id.as_ref() == Some(&self.agent_id) {
            return Err("an agent does not send messages to itself".to_string());
        }
        Ok(())
    }
}

/// Body of `POST /api/v1/agent-runs/{run_id}/events`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventReport {
    pub schema: String,
    pub events: Vec<AgentEvent>,
}

impl EventReport {
    pub fn validate(&self, now: DateTime<Utc>) -> std::result::Result<(), String> {
        if self.schema != EVENT_SCHEMA {
            return Err(format!("schema must be {EVENT_SCHEMA}"));
        }
        if self.events.is_empty() || self.events.len() > MAX_EVENTS_PER_REPORT {
            return Err(format!(
                "a report holds 1 to {MAX_EVENTS_PER_REPORT} events"
            ));
        }
        for (index, event) in self.events.iter().enumerate() {
            event
                .validate(now)
                .map_err(|reason| format!("event {index}: {reason}"))?;
        }
        Ok(())
    }
}

/// Body of `POST /api/v1/agent-runs`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewAgentRun {
    /// Chosen by the sender, so that a repeated request opens one run.
    pub run_id: Uuid,
    pub label: String,
    /// The program that reports, e.g. `refiner` or `claude-code`.
    pub source: String,
    pub mode: RunMode,
    /// True only when the sender acts on `stop_requested`.
    #[serde(default)]
    pub stoppable: bool,
    #[serde(default)]
    pub work_item_id: Option<Uuid>,
    #[serde(default)]
    pub started_at: Option<DateTime<Utc>>,
}

impl NewAgentRun {
    pub fn into_run(
        self,
        reported_by: &str,
        now: DateTime<Utc>,
    ) -> std::result::Result<AgentRun, String> {
        if !valid_name(&self.label) {
            return Err("label must be a short name without spaces".to_string());
        }
        if !valid_name(&self.source) {
            return Err("source must be a short name without spaces".to_string());
        }
        let started_at = self.started_at.unwrap_or(now);
        if started_at > now + Duration::seconds(MAX_CLOCK_LEAD_SECONDS) {
            return Err("started_at lies in the future".to_string());
        }
        Ok(AgentRun {
            run_id: self.run_id,
            label: self.label,
            source: self.source,
            mode: self.mode,
            stoppable: self.stoppable,
            work_item_id: self.work_item_id,
            reported_by: reported_by.to_string(),
            revision: 1,
            started_at,
            updated_at: now,
            ended_at: None,
            stop_requested_at: None,
            stop_requested_by: None,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct AgentRun {
    pub run_id: Uuid,
    pub label: String,
    pub source: String,
    pub mode: RunMode,
    pub stoppable: bool,
    pub work_item_id: Option<Uuid>,
    pub reported_by: String,
    /// Raised by one for every stored batch and every change of the run, so
    /// a reader can tell a missed update from a repeated one.
    pub revision: i64,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    pub stop_requested_at: Option<DateTime<Utc>>,
    pub stop_requested_by: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RunAgent {
    pub agent_id: String,
    pub name: String,
    pub role: Role,
    pub parent_agent_id: Option<String>,
    pub model: Option<String>,
    pub state: AgentState,
    pub state_at: DateTime<Utc>,
    pub first_at: DateTime<Utc>,
    pub last_at: DateTime<Utc>,
    /// Finished tool calls and model replies.
    pub steps: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RunTask {
    pub task_id: String,
    /// The one agent that worked on the task.
    pub agent_id: Option<String>,
    pub step: Option<Step>,
    pub state: TaskState,
    pub state_at: DateTime<Utc>,
    pub verdict: Option<Verdict>,
    pub checked_by: Option<String>,
    pub check_method: Option<CheckMethod>,
    pub checked_at: Option<DateTime<Utc>>,
    pub challenge_id: Option<Uuid>,
    /// What really happened, from the challenge ledger.
    pub outcome: Option<Outcome>,
    /// The check is in the challenge ledger, and another identity than the
    /// reporter of this run put it there.  All events of a run come from one
    /// identity, so without this a check is only what that identity says.
    pub independent: bool,
}

/// What a task reads from the challenge that its check names.
pub struct LedgerEntry<'a> {
    pub subject_kind: &'a str,
    pub subject_ref: &'a str,
    pub recorded_by: &'a str,
    pub outcome: Option<Outcome>,
}

/// The subject of a challenge about a task of a run.
pub fn challenge_subject(run_id: Uuid, task_id: &str) -> String {
    format!("{run_id}/{task_id}")
}

impl RunTask {
    /// Takes over what the ledger says about this task's check.  A
    /// challenge about anything else says nothing about the task, even if
    /// the check names it.
    pub fn follow(&mut self, run: &AgentRun, entry: Option<LedgerEntry>) {
        let entry = entry.filter(|entry| {
            entry.subject_kind == AGENT_TASK_SUBJECT
                && entry.subject_ref == challenge_subject(run.run_id, &self.task_id)
        });
        self.outcome = entry.as_ref().and_then(|entry| entry.outcome);
        self.independent = entry.is_some_and(|entry| entry.recorded_by != run.reported_by);
    }

    /// Whether the finished task's result stands: the recorded outcome
    /// decides, before it the check.  `None` while neither says.
    pub fn accepted(&self) -> Option<bool> {
        if self.state != TaskState::Completed {
            return None;
        }
        match (self.outcome, self.verdict) {
            (Some(Outcome::Good), _) => Some(true),
            (Some(Outcome::Bad), _) => Some(false),
            (_, Some(Verdict::Upheld)) => Some(true),
            (_, Some(Verdict::Refuted)) => Some(false),
            _ => None,
        }
    }
}

/// How many messages one agent sent another in the whole run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Route {
    pub from: String,
    pub to: String,
    pub count: i64,
}

word_enum!(
    /// What the accepted share lets a reader say.
    ScoreReading {
        NoCheckedResults => "no_checked_results",
        TooFewCases => "too_few_cases",
        AboutHalf => "about_half",
        Number => "number",
    }
);

/// The accepted share of the checked results, always with its count and its
/// 95 % interval.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Score {
    pub accepted: usize,
    pub checked: usize,
    pub finished: usize,
    pub low: Option<f64>,
    pub high: Option<f64>,
    pub reading: ScoreReading,
}

impl Score {
    /// The share is shown as a number when the whole interval lies on one
    /// side of one half: the data then say whether more results are right
    /// than wrong.  An interval around one half that stays nearer to it
    /// than to "none" and "all" says "about half".  Anything wider is too
    /// few cases.  No limit here is tuned.
    pub fn of<'a>(tasks: impl IntoIterator<Item = &'a RunTask>) -> Self {
        let (mut accepted, mut checked, mut finished) = (0, 0, 0);
        for task in tasks {
            if task.state == TaskState::Completed {
                finished += 1;
            }
            if let Some(stands) = task.accepted() {
                checked += 1;
                accepted += usize::from(stands);
            }
        }
        let interval = wilson_interval(accepted, checked);
        let reading = match interval {
            None => ScoreReading::NoCheckedResults,
            Some((low, high)) if low > 0.5 || high < 0.5 => ScoreReading::Number,
            Some((low, high)) if low > 0.25 && high < 0.75 => ScoreReading::AboutHalf,
            Some(_) => ScoreReading::TooFewCases,
        };
        Self {
            accepted,
            checked,
            finished,
            low: interval.map(|(low, _)| low),
            high: interval.map(|(_, high)| high),
            reading,
        }
    }
}

/// A run as the page reads it.  In a snapshot it is complete; in an update
/// `agents`, `tasks` and `routes` hold the rows that changed, with their new
/// values, and `events` the new events.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RunView {
    pub run: AgentRun,
    pub agents: Vec<RunAgent>,
    pub tasks: Vec<RunTask>,
    pub routes: Vec<Route>,
    pub score: Score,
    pub events: Vec<AgentEvent>,
    /// True when older events of the window were left out.
    pub truncated: bool,
}

/// An event with its place in the run, for replay in pages.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct StoredEvent {
    pub position: i64,
    #[serde(flatten)]
    pub event: AgentEvent,
}

/// The agents and tasks of one run, and the rules by which events change
/// them.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RunState {
    pub agents: BTreeMap<String, RunAgent>,
    pub tasks: BTreeMap<String, RunTask>,
}

/// The rows a batch changed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Changed {
    pub agents: BTreeSet<String>,
    pub tasks: BTreeSet<String>,
    pub routes: BTreeSet<(String, String)>,
}

impl RunState {
    fn agent(&mut self, id: &str, at: DateTime<Utc>) -> std::result::Result<&mut RunAgent, String> {
        if !self.agents.contains_key(id) && self.agents.len() >= MAX_AGENTS_PER_RUN {
            return Err(format!("a run has at most {MAX_AGENTS_PER_RUN} agents"));
        }
        // An agent first seen through a step or a message: its creation was
        // not reported (or is still on its way), so it goes by its id.
        Ok(self
            .agents
            .entry(id.to_string())
            .or_insert_with(|| RunAgent {
                agent_id: id.to_string(),
                name: id.chars().take(40).collect(),
                role: Role::Other,
                parent_agent_id: None,
                model: None,
                state: AgentState::Idle,
                state_at: at,
                first_at: at,
                last_at: at,
                steps: 0,
                input_tokens: 0,
                output_tokens: 0,
            }))
    }

    /// Applies one new event.  An error refuses the whole batch.
    pub fn apply(
        &mut self,
        event: &AgentEvent,
        changed: &mut Changed,
    ) -> std::result::Result<(), String> {
        let agent = self.agent(&event.agent_id, event.at)?;
        agent.first_at = agent.first_at.min(event.at);
        agent.last_at = agent.last_at.max(event.at);
        let state = match event.kind {
            EventKind::AgentStatus => event.agent_state,
            EventKind::AgentCreated => None,
            _ => Some(AgentState::Working),
        };
        if let Some(state) = state
            && event.at >= agent.state_at
        {
            agent.state = state;
            agent.state_at = event.at;
        }
        match event.kind {
            EventKind::AgentCreated => {
                if let Some(name) = &event.name {
                    agent.name = name.clone();
                }
                agent.role = event.role.unwrap_or(agent.role);
                agent.parent_agent_id = event
                    .parent_agent_id
                    .clone()
                    .or(agent.parent_agent_id.take());
            }
            EventKind::ToolFinished => agent.steps += 1,
            EventKind::ModelFinished => {
                agent.steps += 1;
                agent.input_tokens += event.input_tokens.unwrap_or(0);
                agent.output_tokens += event.output_tokens.unwrap_or(0);
            }
            _ => {}
        }
        if event.model.is_some() {
            agent.model = event.model.clone();
        }
        changed.agents.insert(event.agent_id.clone());
        if let Some(to) = &event.to_agent_id {
            if !self.agents.contains_key(to) {
                self.agent(to, event.at)?;
                changed.agents.insert(to.clone());
            }
            changed.routes.insert((event.agent_id.clone(), to.clone()));
        }
        match event.kind {
            EventKind::TaskStatus => self.apply_task_status(event, changed),
            EventKind::CheckRecorded => self.apply_check(event, changed),
            _ => Ok(()),
        }
    }

    fn apply_task_status(
        &mut self,
        event: &AgentEvent,
        changed: &mut Changed,
    ) -> std::result::Result<(), String> {
        let (Some(task_id), Some(state)) = (&event.task_id, event.task_state) else {
            return Err("task.status needs task_id and task_state".to_string());
        };
        if let Some(task) = self.tasks.get_mut(task_id)
            && (event.at < task.state_at
                || (task.state.is_final() && event.at == task.state_at && task.state != state))
        {
            // Older than what is known: reports can arrive out of order, and
            // the order must not decide the result.  The state stays; who
            // worked on the task can still be learned.
            if task.agent_id.is_none() && state.names_worker() {
                task.agent_id = Some(event.agent_id.clone());
                changed.tasks.insert(task_id.clone());
            }
            return Ok(());
        }
        if !self.tasks.contains_key(task_id) && self.tasks.len() >= MAX_TASKS_PER_RUN {
            return Err(format!("a run has at most {MAX_TASKS_PER_RUN} tasks"));
        }
        let task = self
            .tasks
            .entry(task_id.clone())
            .or_insert_with(|| RunTask {
                task_id: task_id.clone(),
                agent_id: None,
                step: event.step,
                state,
                state_at: event.at,
                verdict: None,
                checked_by: None,
                check_method: None,
                checked_at: None,
                challenge_id: None,
                outcome: None,
                independent: false,
            });
        if task.state.is_final() && task.state != state {
            return Err(format!(
                "task {task_id} is {} and takes no further change",
                task.state.as_str()
            ));
        }
        // Who reports work on a task is its worker, once and for all, so
        // that the check has somebody to be independent of.  Who reports it
        // handed out or ended may speak for another agent: without a known
        // worker the task then has none, and cannot be checked.
        if state.names_worker() {
            match &task.agent_id {
                None => task.agent_id = Some(event.agent_id.clone()),
                Some(worker) if *worker != event.agent_id && state == TaskState::Working => {
                    return Err(format!("task {task_id} already has another worker"));
                }
                Some(_) => {}
            }
        }
        task.state = state;
        task.state_at = event.at;
        task.step = event.step.or(task.step);
        changed.tasks.insert(task_id.clone());
        Ok(())
    }

    fn apply_check(
        &mut self,
        event: &AgentEvent,
        changed: &mut Changed,
    ) -> std::result::Result<(), String> {
        let (Some(task_id), Some(verdict)) = (&event.task_id, event.verdict) else {
            return Err("check.recorded needs task_id and verdict".to_string());
        };
        let Some(task) = self.tasks.get_mut(task_id) else {
            return Err(format!("task {task_id} is not known in this run"));
        };
        if task.state != TaskState::Completed {
            return Err(format!("task {task_id} is not completed"));
        }
        match &task.agent_id {
            None => return Err(format!("nobody is recorded as the worker of {task_id}")),
            Some(worker) if *worker == event.agent_id => {
                return Err(format!("the worker of task {task_id} cannot check it"));
            }
            Some(_) => {}
        }
        // One sound refutation outweighs any number of agreements, and any
        // verdict outweighs "inconclusive".
        let stands = match task.verdict {
            Some(Verdict::Refuted) => true,
            Some(Verdict::Upheld) => verdict != Verdict::Refuted,
            Some(Verdict::Inconclusive) | None => false,
        };
        if !stands {
            task.verdict = Some(verdict);
            task.checked_by = Some(event.agent_id.clone());
            task.check_method = event.method;
            task.checked_at = Some(event.at);
            task.challenge_id = event.challenge_id;
            task.outcome = None;
            task.independent = false;
        }
        changed.tasks.insert(task_id.clone());
        Ok(())
    }
}

/// Result of opening a run.
#[derive(Clone, Debug, PartialEq)]
pub enum OpenRun {
    Opened(AgentRun),
    /// The caller opened it before; an ended run is open again unless it was
    /// stopped.
    Existing(AgentRun),
    /// Another identity holds this run.
    NotYours,
}

/// Result of a report.
#[derive(Clone, Debug, PartialEq)]
pub enum RecordEvents {
    Stored {
        update: Box<RunView>,
        accepted: usize,
        duplicates: usize,
    },
    NotFound,
    NotYours,
    Ended,
    Refused(String),
}

/// Storage of agent runs.
#[async_trait]
pub trait AgentRunStore: Send + Sync {
    async fn open_agent_run(&self, run: &AgentRun) -> Result<OpenRun>;
    /// Stores the events that are new and applies them, all or nothing.
    async fn record_agent_events(
        &self,
        run_id: Uuid,
        reporter: &str,
        events: &[AgentEvent],
        now: DateTime<Utc>,
    ) -> Result<RecordEvents>;
    /// Ends the caller's own run.  `None`: no such run of this caller.
    async fn finish_agent_run(
        &self,
        run_id: Uuid,
        reporter: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<AgentRun>>;
    /// Asks one run, or every open run that can be stopped, to stop.
    /// Returns the runs that were asked just now.
    async fn request_agent_stop(
        &self,
        run_id: Option<Uuid>,
        requested_by: &str,
        now: DateTime<Utc>,
    ) -> Result<Vec<AgentRun>>;
    /// The open and the just-ended runs, complete, with the events of the
    /// window and every tool call that has not finished.
    async fn agent_snapshot(
        &self,
        now: DateTime<Utc>,
        window: SnapshotWindow,
    ) -> Result<Vec<RunView>>;
    async fn list_agent_runs(&self, limit: usize) -> Result<Vec<AgentRun>>;
    /// One run, complete but without events.
    async fn agent_run(&self, run_id: Uuid) -> Result<Option<RunView>>;
    async fn list_agent_events(
        &self,
        run_id: Uuid,
        after: i64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>>;
    /// Removes runs whose last change is older than `before`.
    async fn prune_agent_runs(&self, before: DateTime<Utc>) -> Result<u64>;
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::{Value, json};

    pub(crate) fn at(second: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + second, 0).expect("time")
    }

    pub(crate) fn event(kind: EventKind, agent: &str, second: i64) -> AgentEvent {
        AgentEvent::new(Uuid::new_v4(), at(second), kind, agent)
    }

    pub(crate) fn task(agent: &str, second: i64, id: &str, state: TaskState) -> AgentEvent {
        AgentEvent {
            task_id: Some(id.to_string()),
            task_state: Some(state),
            ..event(EventKind::TaskStatus, agent, second)
        }
    }

    pub(crate) fn check(agent: &str, second: i64, id: &str, verdict: Verdict) -> AgentEvent {
        AgentEvent {
            task_id: Some(id.to_string()),
            verdict: Some(verdict),
            method: Some(CheckMethod::Program),
            ..event(EventKind::CheckRecorded, agent, second)
        }
    }

    fn sample(kind: EventKind) -> Value {
        let mut value = json!({
            "event_id": "0f8fad5b-d9cb-469f-a165-70867728950e",
            "at": "2027-01-01T00:00:00Z",
            "kind": kind.as_str(),
            "agent_id": "a1",
        });
        for field in kind.fields().0 {
            value[field] = sample_value(field);
        }
        value
    }

    fn sample_value(field: &str) -> Value {
        match field {
            "role" => json!("executor"),
            "step" => json!("search"),
            "agent_state" => json!("idle"),
            "task_state" => json!("working"),
            "outcome" => json!("ok"),
            "message_kind" => json!("message"),
            "artifact_kind" => json!("patch"),
            "verdict" => json!("upheld"),
            "method" => json!("program"),
            "challenge_id" => json!("0f8fad5b-d9cb-469f-a165-70867728950e"),
            "sha256" => json!("a".repeat(64)),
            "duration_ms" | "size_bytes" | "input_tokens" | "output_tokens" => json!(7),
            _ => json!("x1"),
        }
    }

    fn judge(event: Value) -> std::result::Result<(), String> {
        let report: EventReport =
            serde_json::from_value(json!({"schema": EVENT_SCHEMA, "events": [event]}))
                .map_err(|error| error.to_string())?;
        report.validate("2027-01-01T00:00:10Z".parse().expect("time"))
    }

    /// The published schema and the code describe the same contract: the
    /// same kinds, the same fields for each, the same words.
    #[test]
    fn the_published_schema_matches_the_code() {
        let schema: Value =
            serde_json::from_str(include_str!("../docs/schemas/agent-events.v1.schema.json"))
                .expect("schema");
        assert_eq!(schema["properties"]["schema"]["const"], EVENT_SCHEMA);
        assert_eq!(
            schema["properties"]["events"]["maxItems"],
            MAX_EVENTS_PER_REPORT
        );
        let kinds = schema["$defs"]["event"]["oneOf"].as_array().expect("kinds");
        assert_eq!(kinds.len(), EventKind::WORDS.len());
        for entry in kinds {
            let fields = entry["properties"].as_object().expect("properties");
            let word = fields["kind"]["const"].as_str().expect("kind");
            let kind = EventKind::from_db(word).expect(word);
            let (required, optional) = kind.fields();
            let listed: BTreeSet<&str> = entry["required"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            assert_eq!(listed, required.iter().copied().collect(), "{word}");
            // `task_id` is described once, for every kind.
            let named: BTreeSet<&str> = fields
                .keys()
                .map(String::as_str)
                .filter(|field| *field != "kind")
                .collect();
            assert_eq!(
                named,
                required
                    .iter()
                    .chain(optional)
                    .copied()
                    .filter(|field| *field != "task_id")
                    .collect(),
                "{word}"
            );
            for (field, words) in [
                ("role", Role::WORDS),
                ("agent_state", AgentState::WORDS),
                ("outcome", ToolOutcome::WORDS),
                ("message_kind", MessageKind::WORDS),
                ("task_state", TaskState::WORDS),
                ("artifact_kind", ArtifactKind::WORDS),
                ("method", CheckMethod::WORDS),
            ] {
                if let Some(found) = fields.get(field) {
                    assert_eq!(found["enum"], json!(words), "{word} {field}");
                }
            }
        }
        assert_eq!(schema["$defs"]["step"]["enum"], json!(Step::WORDS));
    }

    #[test]
    fn every_kind_takes_its_fields_and_no_other() {
        let all = [
            "name",
            "role",
            "parent_agent_id",
            "model",
            "agent_state",
            "tool",
            "call_id",
            "outcome",
            "duration_ms",
            "input_tokens",
            "output_tokens",
            "to_agent_id",
            "message_kind",
            "size_bytes",
            "task_id",
            "task_state",
            "artifact_id",
            "artifact_kind",
            "sha256",
            "verdict",
            "method",
            "challenge_id",
            "step",
        ];
        for word in EventKind::WORDS {
            let kind = EventKind::from_db(word).expect(word);
            let (required, optional) = kind.fields();
            assert_eq!(judge(sample(kind)), Ok(()), "{word}");
            for missing in required {
                let mut event = sample(kind);
                event.as_object_mut().expect("object").remove(*missing);
                assert!(judge(event).is_err(), "{word} without {missing}");
            }
            for field in all {
                let mut event = sample(kind);
                event[field] = sample_value(field);
                let taken = required.contains(&field)
                    || optional.contains(&field)
                    || ["task_id", "step"].contains(&field);
                assert_eq!(judge(event).is_ok(), taken, "{word} with {field}");
            }
        }
    }

    /// Free text has no way in: unknown fields, spaces, slashes, line
    /// breaks and over-long words are refused, and a refusal never repeats
    /// the value.
    #[test]
    fn text_is_refused_and_never_repeated() {
        for field in ["text", "message", "command", "path", "summary", "input"] {
            let mut event = sample(EventKind::ToolStarted);
            event[field] = json!("do-not-repeat");
            let refusal = judge(event).expect_err(field);
            assert!(!refusal.contains("do-not-repeat"), "{refusal}");
        }
        for (kind, field) in [
            (EventKind::AgentCreated, "name"),
            (EventKind::AgentCreated, "agent_id"),
            (EventKind::AgentCreated, "parent_agent_id"),
            (EventKind::AgentCreated, "model"),
            (EventKind::ToolStarted, "tool"),
            (EventKind::ToolStarted, "call_id"),
            (EventKind::ToolStarted, "task_id"),
            (EventKind::MessageSent, "to_agent_id"),
            (EventKind::ArtifactRecorded, "artifact_id"),
            (EventKind::ArtifactRecorded, "sha256"),
        ] {
            for value in [
                "two words",
                "/etc/passwd",
                "a\nb",
                "",
                "-rf",
                "caf\u{e9}",
                "<b>",
                &"x".repeat(65),
            ] {
                let mut event = sample(kind);
                event[field] = json!(value);
                let refusal = judge(event).expect_err(&format!("{field}={value:?}"));
                assert!(
                    value.len() < 3 || !refusal.contains(value),
                    "{field}: {refusal}"
                );
            }
        }
    }

    #[test]
    fn size_time_and_schema_limits_hold() {
        let now = at(0);
        let good = event(EventKind::ModelFinished, "a1", 0);
        let report = |events: Vec<AgentEvent>| EventReport {
            schema: EVENT_SCHEMA.to_string(),
            events,
        };
        assert_eq!(
            report(vec![good.clone(); MAX_EVENTS_PER_REPORT]).validate(now),
            Ok(())
        );
        assert!(
            report(vec![good.clone(); MAX_EVENTS_PER_REPORT + 1])
                .validate(now)
                .is_err()
        );
        assert!(report(Vec::new()).validate(now).is_err());
        assert!(
            EventReport {
                schema: "nm.agent-events/2".to_string(),
                events: vec![good.clone()],
            }
            .validate(now)
            .is_err()
        );
        let late = |second| AgentEvent {
            at: at(second),
            ..good.clone()
        };
        assert_eq!(
            report(vec![late(MAX_CLOCK_LEAD_SECONDS)]).validate(now),
            Ok(())
        );
        assert!(
            report(vec![late(MAX_CLOCK_LEAD_SECONDS + 1)])
                .validate(now)
                .is_err()
        );
        for number in [-1, 1_000_000_000_001] {
            assert!(
                report(vec![AgentEvent {
                    input_tokens: Some(number),
                    ..good.clone()
                }])
                .validate(now)
                .is_err()
            );
        }
        let to_itself = AgentEvent {
            to_agent_id: Some("a1".to_string()),
            message_kind: Some(MessageKind::Message),
            ..event(EventKind::MessageSent, "a1", 0)
        };
        assert!(report(vec![to_itself]).validate(now).is_err());
    }

    fn apply(events: &[AgentEvent]) -> std::result::Result<RunState, String> {
        let mut state = RunState::default();
        for event in events {
            state.apply(event, &mut Changed::default())?;
        }
        Ok(state)
    }

    #[test]
    fn steps_tokens_and_states_follow_the_events() {
        let mut created = event(EventKind::AgentCreated, "a1", 0);
        created.name = Some("researcher-1".to_string());
        created.role = Some(Role::Researcher);
        let mut reply = event(EventKind::ModelFinished, "a1", 5);
        reply.input_tokens = Some(100);
        reply.output_tokens = Some(20);
        let mut idle = event(EventKind::AgentStatus, "a1", 9);
        idle.agent_state = Some(AgentState::Idle);
        // Arrives after the status although it happened before it.
        let late = event(EventKind::ToolFinished, "a1", 7);
        let mut message = event(EventKind::MessageSent, "a1", 8);
        message.to_agent_id = Some("a2".to_string());
        let state = apply(&[created, reply, idle, late, message]).expect("state");
        let agent = &state.agents["a1"];
        assert_eq!(agent.name, "researcher-1");
        assert_eq!(agent.role, Role::Researcher);
        assert_eq!(
            (agent.steps, agent.input_tokens, agent.output_tokens),
            (2, 100, 20)
        );
        assert_eq!(
            agent.state,
            AgentState::Idle,
            "a late event changes no state"
        );
        assert_eq!((agent.first_at, agent.last_at), (at(0), at(9)));
        // The receiver is known by its id, and has done nothing itself.
        let receiver = &state.agents["a2"];
        assert_eq!(
            (receiver.name.as_str(), receiver.steps, receiver.state),
            ("a2", 0, AgentState::Idle)
        );
    }

    #[test]
    fn the_worker_never_checks_itself() {
        let work = [
            task("boss", 0, "t1", TaskState::Submitted),
            task("worker", 1, "t1", TaskState::Working),
            task("worker", 2, "t1", TaskState::Completed),
        ];
        let with = |extra: AgentEvent| apply(&[&work[..], &[extra]].concat());
        assert!(with(check("worker", 3, "t1", Verdict::Upheld)).is_err());
        let state = with(check("other", 3, "t1", Verdict::Upheld)).expect("another agent");
        assert_eq!(state.tasks["t1"].accepted(), Some(true));
        assert_eq!(state.tasks["t1"].agent_id.as_deref(), Some("worker"));
        // No check before the end, none of an unknown task, no second
        // worker, and no change of a final task.
        assert!(apply(&[work[1].clone(), check("other", 3, "t1", Verdict::Upheld)]).is_err());
        assert!(apply(&[check("other", 3, "t9", Verdict::Upheld)]).is_err());
        assert!(apply(&[work[1].clone(), task("other", 2, "t1", TaskState::Working)]).is_err());
        assert!(with(task("worker", 3, "t1", TaskState::Working)).is_err());
    }

    /// The one who hands a task out may report its end for a helper that is
    /// silent.  That does not make it the worker, and it cannot open the way
    /// for the helper to check its own work.
    #[test]
    fn only_work_names_the_worker() {
        for end in [TaskState::Completed, TaskState::Failed, TaskState::Canceled] {
            let state = apply(&[
                task("boss", 0, "t1", TaskState::Submitted),
                task("boss", 2, "t1", end),
            ])
            .expect("state");
            assert_eq!(state.tasks["t1"].agent_id, None, "{}", end.as_str());
        }
        let ended = [
            task("boss", 0, "t1", TaskState::Submitted),
            task("boss", 2, "t1", TaskState::Completed),
        ];
        for checker in ["helper", "boss", "other"] {
            let refusal =
                apply(&[&ended[..], &[check(checker, 3, "t1", Verdict::Upheld)]].concat())
                    .expect_err(checker);
            assert!(refusal.contains("nobody is recorded"), "{refusal}");
        }
        for state in [
            TaskState::Working,
            TaskState::InputRequired,
            TaskState::AuthRequired,
        ] {
            let known = apply(&[task("helper", 1, "t1", state)]).expect("state");
            assert_eq!(known.tasks["t1"].agent_id.as_deref(), Some("helper"));
        }
    }

    /// The same reports give the same task in whatever order they arrive.
    #[test]
    fn a_late_task_report_changes_no_state_and_refuses_nothing() {
        let submitted = task("boss", 0, "t1", TaskState::Submitted);
        let working = task("helper", 1, "t1", TaskState::Working);
        let completed = task("helper", 2, "t1", TaskState::Completed);
        let in_order = apply(&[submitted.clone(), working.clone(), completed.clone()]);
        let expected = in_order.expect("state").tasks["t1"].clone();
        assert_eq!(expected.state, TaskState::Completed);
        for order in [
            [&completed, &working, &submitted],
            [&completed, &submitted, &working],
            [&working, &completed, &submitted],
            [&submitted, &completed, &working],
        ] {
            let state = apply(&order.map(Clone::clone)).expect("nothing is refused");
            assert_eq!(state.tasks["t1"], expected);
        }
        // Late, and from somebody else: the worker stays.
        let state = apply(&[
            working.clone(),
            completed.clone(),
            task("other", 1, "t1", TaskState::Working),
        ])
        .expect("late");
        assert_eq!(state.tasks["t1"].agent_id.as_deref(), Some("helper"));
        // In the same moment the end stands.
        let same_moment = task("helper", 2, "t1", TaskState::Working);
        let state = apply(&[working.clone(), completed.clone(), same_moment]).expect("same moment");
        assert_eq!(state.tasks["t1"].state, TaskState::Completed);
        // A real change after the end is still refused.
        assert!(
            apply(&[
                working,
                completed,
                task("helper", 3, "t1", TaskState::Working)
            ])
            .is_err()
        );
    }

    #[test]
    fn one_refutation_outweighs_agreement() {
        let work = vec![
            task("worker", 1, "t1", TaskState::Working),
            task("worker", 2, "t1", TaskState::Completed),
        ];
        let verdict = |verdicts: &[Verdict]| {
            let mut events = work.clone();
            for (index, verdict) in verdicts.iter().enumerate() {
                events.push(check(&format!("c{index}"), 3, "t1", *verdict));
            }
            apply(&events).expect("state").tasks["t1"].verdict
        };
        use Verdict::{Inconclusive, Refuted, Upheld};
        for (given, expected) in [
            (vec![Upheld, Refuted], Refuted),
            (vec![Refuted, Upheld], Refuted),
            (vec![Inconclusive, Upheld], Upheld),
            (vec![Upheld, Inconclusive], Upheld),
        ] {
            assert_eq!(verdict(&given), Some(expected), "{given:?}");
        }
    }

    #[test]
    fn a_run_has_bounds() {
        let mut state = RunState::default();
        for index in 0..MAX_AGENTS_PER_RUN {
            state
                .apply(
                    &event(EventKind::ToolFinished, &format!("a{index}"), 0),
                    &mut Changed::default(),
                )
                .expect("agent");
        }
        assert!(
            state
                .apply(
                    &event(EventKind::ToolFinished, "one-too-many", 0),
                    &mut Changed::default()
                )
                .is_err()
        );
    }

    fn finished(verdict: Option<Verdict>, outcome: Option<Outcome>) -> RunTask {
        RunTask {
            task_id: "t".to_string(),
            agent_id: Some("worker".to_string()),
            step: None,
            state: TaskState::Completed,
            state_at: at(0),
            verdict,
            checked_by: verdict.map(|_| "other".to_string()),
            check_method: None,
            checked_at: None,
            challenge_id: None,
            outcome,
            independent: false,
        }
    }

    #[test]
    fn the_outcome_corrects_the_check() {
        use Verdict::{Inconclusive, Refuted, Upheld};
        for (verdict, outcome, accepted) in [
            (Some(Upheld), None, Some(true)),
            (Some(Refuted), None, Some(false)),
            (Some(Inconclusive), None, None),
            (None, None, None),
            (Some(Upheld), Some(Outcome::Bad), Some(false)),
            (Some(Refuted), Some(Outcome::Good), Some(true)),
            (Some(Upheld), Some(Outcome::Confounded), Some(true)),
        ] {
            assert_eq!(finished(verdict, outcome).accepted(), accepted);
        }
        let failed = RunTask {
            state: TaskState::Failed,
            ..finished(Some(Upheld), None)
        };
        assert_eq!(failed.accepted(), None);
    }

    #[test]
    fn the_score_says_only_what_the_cases_support() {
        let score = |accepted: usize, refused: usize| {
            let tasks: Vec<RunTask> = std::iter::repeat_n(Verdict::Upheld, accepted)
                .chain(std::iter::repeat_n(Verdict::Refuted, refused))
                .map(|verdict| finished(Some(verdict), None))
                .collect();
            Score::of(&tasks)
        };
        for (accepted, refused, reading) in [
            (0, 0, ScoreReading::NoCheckedResults),
            (1, 0, ScoreReading::TooFewCases),
            (3, 0, ScoreReading::TooFewCases),
            (4, 0, ScoreReading::Number),
            (0, 4, ScoreReading::Number),
            (2, 2, ScoreReading::TooFewCases),
            (20, 20, ScoreReading::AboutHalf),
            (80, 20, ScoreReading::Number),
        ] {
            let score = score(accepted, refused);
            assert_eq!(score.reading, reading, "{accepted} of {}", score.checked);
            // The count and the interval are there whatever the reading.
            assert_eq!(
                (score.accepted, score.checked),
                (accepted, accepted + refused)
            );
            assert_eq!(score.low.is_some(), score.checked > 0);
        }
        let unchecked = Score::of(&[finished(None, None)]);
        assert_eq!((unchecked.finished, unchecked.checked), (1, 0));
    }
}
