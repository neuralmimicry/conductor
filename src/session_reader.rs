//! Turns the transcript of a coding-agent session into agent events.
//!
//! A transcript holds everything the agents read and wrote.  This module
//! takes names, kinds, sizes and times out of it and nothing else:
//!
//! - the types below have no field for a text, a command or a path, so the
//!   parser drops those while it reads;
//! - a tool is named only from [`TOOLS`], an agent only from the name fields
//!   and only when the name is a plain short word, a model only when it
//!   looks like a model name;
//! - of a text only its size is kept, and from the two fixed notes about a
//!   command in the background its short identifier and how it ended;
//! - identifiers of the transcript are hashed before they leave.
//!
//! It reads forwards from a place near the end of each file, one line at a
//! time, and holds at most one line of [`MAX_LINE_BYTES`].

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fs::File,
    io::{BufRead, BufReader, Seek, SeekFrom},
    marker::PhantomData,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use chrono::{DateTime, Duration, Utc};
use serde::{
    Deserialize, Deserializer,
    de::{IgnoredAny, MapAccess, SeqAccess, Visitor, value::MapAccessDeserializer},
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::agent_runs::{AgentEvent, AgentState, EventKind, MessageKind, Role, Step, ToolOutcome};

/// Longer lines (pictures, large files) are passed over.
pub const MAX_LINE_BYTES: usize = 8 * 1024 * 1024;
/// How far back from its end a file is entered.
pub const MAX_TAIL_BYTES: u64 = 32 * 1024 * 1024;
/// Events that wait for Conductor; beyond this the oldest are dropped.
pub const MAX_WAITING_EVENTS: usize = 20_000;
/// An agent without a word for this long and without an open call is idle.
const SILENT_MINUTES: i64 = 15;

const MAIN: &str = "main";
/// The tool with which a helper hands in its report and ends.
const REPORT: &str = "SubagentHandback";
const COMMAND: &str = "Bash";
const STOP: &str = "TaskStop";
/// A command that goes on in the background is a call of its own: from the
/// moment it is there until the agent is told of its end or stops it.
const JOB: &str = "background_job";
/// The result of such a command begins with one of these and the job's
/// identifier.
const JOB_STARTED: [&str; 2] = [
    "Command running in background with ID: ",
    "Command was moved to the background (ID: ",
];
/// More ends than this are not read from one notice.
const MAX_ENDS: usize = 64;

/// The tools that are named, with the step of the work they stand for.
/// Everything else is `mcp` or `other`.
const TOOLS: &[(&str, Option<Step>)] = &[
    ("Agent", Some(Step::Delegate)),
    ("SendMessage", Some(Step::Exchange)),
    (REPORT, None),
    ("Read", Some(Step::Search)),
    ("Grep", Some(Step::Search)),
    ("Glob", Some(Step::Search)),
    ("WebFetch", Some(Step::Search)),
    ("WebSearch", Some(Step::Search)),
    ("ToolSearch", None),
    ("Bash", None),
    ("Edit", None),
    ("Write", None),
    ("NotebookEdit", None),
    ("Skill", None),
    ("Monitor", None),
    ("TaskStop", None),
    ("TaskOutput", None),
    ("TodoWrite", None),
];

fn tool(name: &str) -> (&'static str, Option<Step>) {
    TOOLS
        .iter()
        .find(|(known, _)| *known == name)
        .copied()
        .unwrap_or(if name.starts_with("mcp__") {
            ("mcp", None)
        } else {
            ("other", None)
        })
}

/// How many events go into the next report.  Conductor takes or refuses a
/// report as a whole: a refused one is halved until the event at fault
/// stands alone and is left out, so that it holds nothing else back.
pub struct ReportSize {
    now: usize,
    most: usize,
}

impl ReportSize {
    pub fn new(most: usize) -> Self {
        Self { now: most, most }
    }

    pub fn now(&self) -> usize {
        self.now
    }

    pub fn taken(&mut self) {
        self.now = (self.now * 2).min(self.most);
    }

    /// After the refusal of a report of `count` events.  True when that was
    /// one event, which is then to be left out.
    pub fn refused(&mut self, count: usize) -> bool {
        self.now = (count / 2).max(1);
        count <= 1
    }
}

// ---- what is read from a line ----------------------------------------------

/// A single value of any type.  A string longer than an identifier is not
/// kept, only its size.
#[derive(Clone, Debug, Default, PartialEq)]
enum Value {
    Word(String),
    Long(u64),
    Flag(bool),
    Number(i64),
    #[default]
    Nothing,
}

const MAX_WORD_BYTES: usize = 128;

impl Value {
    fn word(&self) -> Option<&str> {
        match self {
            Self::Word(word) => Some(word),
            _ => None,
        }
    }

    fn number(&self) -> i64 {
        match self {
            Self::Number(number) => (*number).max(0),
            _ => 0,
        }
    }
}

/// Reads a value of any type; `keep` says what stays of a text.
fn read_value<'de, D: Deserializer<'de>>(
    deserializer: D,
    keep: impl FnOnce(&str) -> Value,
) -> Result<Value, D::Error> {
    struct Reader<F>(F);
    impl<'de, F: FnOnce(&str) -> Value> Visitor<'de> for Reader<F> {
        type Value = Value;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a value")
        }
        fn visit_str<E>(self, text: &str) -> Result<Value, E> {
            Ok((self.0)(text))
        }
        fn visit_bool<E>(self, flag: bool) -> Result<Value, E> {
            Ok(Value::Flag(flag))
        }
        fn visit_i64<E>(self, number: i64) -> Result<Value, E> {
            Ok(Value::Number(number))
        }
        fn visit_u64<E>(self, number: u64) -> Result<Value, E> {
            Ok(Value::Number(i64::try_from(number).unwrap_or(i64::MAX)))
        }
        fn visit_f64<E>(self, _: f64) -> Result<Value, E> {
            Ok(Value::Nothing)
        }
        fn visit_unit<E>(self) -> Result<Value, E> {
            Ok(Value::Nothing)
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
            while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
            Ok(Value::Nothing)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut list: A) -> Result<Value, A::Error> {
            while list.next_element::<IgnoredAny>()?.is_some() {}
            Ok(Value::Nothing)
        }
    }
    deserializer.deserialize_any(Reader(keep))
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        read_value(deserializer, |text| {
            if text.len() <= MAX_WORD_BYTES {
                Self::Word(text.to_string())
            } else {
                Self::Long(text.len() as u64)
            }
        })
    }
}

/// The identifier of a job: one short word of letters and digits.
fn job_id(text: &str) -> Option<&str> {
    let end = text
        .find(|character: char| !character.is_ascii_alphanumeric())
        .unwrap_or(text.len());
    (1..=32).contains(&end).then(|| &text[..end])
}

/// The result of a command: only the identifier of the job that it became.
#[derive(Debug, Default)]
struct StartedJob(Option<String>);

impl<'de> Deserialize<'de> for StartedJob {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut job = None;
        read_value(deserializer, |text| {
            job = JOB_STARTED
                .iter()
                .find_map(|note| text.strip_prefix(note))
                .and_then(job_id)
                .map(str::to_string);
            Value::Nothing
        })?;
        Ok(Self(job))
    }
}

/// A notice: only which jobs have ended, and how.
#[derive(Debug, Default)]
struct EndedJobs(Vec<(String, ToolOutcome)>);

impl EndedJobs {
    fn read(text: &str) -> Self {
        /// What follows `<name>`.
        fn after<'a>(head: &'a str, name: &str) -> Option<&'a str> {
            Some(head.split_once(&format!("<{name}>"))?.1)
        }
        let notices = text.split("<task-notification>").skip(1).take(MAX_ENDS);
        Self(
            notices
                .filter_map(|notice| {
                    // From its summary on a notice holds free text.
                    let head = notice.split("<summary>").next()?;
                    let outcome = match after(head, "status")?.split('<').next()? {
                        "completed" => ToolOutcome::Ok,
                        _ => ToolOutcome::Error,
                    };
                    Some((job_id(after(head, "task-id")?)?.to_string(), outcome))
                })
                .collect(),
        )
    }
}

impl<'de> Deserialize<'de> for EndedJobs {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut ended = Self::default();
        read_value(deserializer, |text| {
            ended = Self::read(text);
            Value::Nothing
        })?;
        Ok(ended)
    }
}

/// The size of a text; the text itself is not kept, however short.
#[derive(Clone, Copy, Debug, Default)]
struct Size(Option<i64>);

impl<'de> Deserialize<'de> for Size {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self(match Value::deserialize(deserializer)? {
            Value::Word(word) => Some(word.len() as i64),
            Value::Long(size) => i64::try_from(size).ok(),
            _ => None,
        }))
    }
}

/// An object, or nothing when the transcript has something else there.
#[derive(Debug)]
struct Object<T>(Option<T>);

impl<T> Default for Object<T> {
    fn default() -> Self {
        Self(None)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Reader<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for Reader<T> {
            type Value = Object<T>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("an object")
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Object<T>, A::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(|value| Object(Some(value)))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut list: A) -> Result<Object<T>, A::Error> {
                while list.next_element::<IgnoredAny>()?.is_some() {}
                Ok(Object(None))
            }
            fn visit_str<E>(self, _: &str) -> Result<Object<T>, E> {
                Ok(Object(None))
            }
            fn visit_bool<E>(self, _: bool) -> Result<Object<T>, E> {
                Ok(Object(None))
            }
            fn visit_i64<E>(self, _: i64) -> Result<Object<T>, E> {
                Ok(Object(None))
            }
            fn visit_u64<E>(self, _: u64) -> Result<Object<T>, E> {
                Ok(Object(None))
            }
            fn visit_f64<E>(self, _: f64) -> Result<Object<T>, E> {
                Ok(Object(None))
            }
            fn visit_unit<E>(self) -> Result<Object<T>, E> {
                Ok(Object(None))
            }
        }
        deserializer.deserialize_any(Reader(PhantomData))
    }
}

/// The blocks of a message.  A message that is one plain text has none, but
/// it can be a notice.
#[derive(Debug, Default)]
struct Blocks {
    list: Vec<Block>,
    ended: EndedJobs,
}

impl<'de> Deserialize<'de> for Blocks {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Reader;
        impl<'de> Visitor<'de> for Reader {
            type Value = Blocks;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("blocks or a text")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut list: A) -> Result<Blocks, A::Error> {
                let mut blocks = Blocks::default();
                while let Some(Object(block)) = list.next_element::<Object<Block>>()? {
                    blocks.list.extend(block);
                }
                Ok(blocks)
            }
            fn visit_str<E>(self, text: &str) -> Result<Blocks, E> {
                Ok(Blocks {
                    list: Vec::new(),
                    ended: EndedJobs::read(text),
                })
            }
            fn visit_unit<E>(self) -> Result<Blocks, E> {
                Ok(Blocks::default())
            }
        }
        deserializer.deserialize_any(Reader)
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Record {
    #[serde(rename = "type")]
    kind: Value,
    timestamp: Value,
    message: Object<Message>,
    #[serde(rename = "toolUseResult")]
    result: Object<ToolResult>,
    origin: Object<Origin>,
    attachment: Object<Attachment>,
}

/// What reached an agent in the middle of its work.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Attachment {
    origin: Object<Origin>,
    prompt: EndedJobs,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Message {
    id: Value,
    model: Value,
    stop_reason: Value,
    usage: Object<Usage>,
    content: Blocks,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Usage {
    input_tokens: Value,
    cache_read_input_tokens: Value,
    cache_creation_input_tokens: Value,
    output_tokens: Value,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Block {
    #[serde(rename = "type")]
    kind: Value,
    id: Value,
    name: Value,
    tool_use_id: Value,
    is_error: Value,
    input: Object<Input>,
    content: StartedJob,
}

/// Of the arguments of a tool only the address and the size of a message,
/// and which job is to be stopped.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Input {
    to: Value,
    message: Size,
    task_id: Value,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct ToolResult {
    #[serde(rename = "agentId")]
    agent_id: Value,
    status: Value,
    pin: Object<Pin>,
}

/// The agent that a message reached.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Pin {
    id: Value,
    name: Value,
}

/// The agent from which a message came, or the kind of a notice.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Origin {
    kind: Value,
    name: Value,
    #[serde(rename = "senderTaskId")]
    sender: Value,
}

/// `agent-<id>.meta.json`, of which the free description is not read.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Meta {
    name: Value,
    #[serde(rename = "agentType")]
    agent_type: Value,
    #[serde(rename = "parentAgentId")]
    parent: Value,
}

// ---- what becomes of it -----------------------------------------------------

/// A name is shown only when it is one short plain word.
fn plain_name(value: &Value) -> Option<String> {
    let word = value.word()?;
    let mut characters = word.chars();
    (word.len() <= 24
        && characters
            .next()
            .is_some_and(|first| first.is_ascii_lowercase())
        && characters.all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == '-'
        }))
    .then(|| word.to_string())
}

fn model_name(value: &Value) -> Option<String> {
    let word = value.word()?;
    (word.starts_with("claude-")
        && word.len() <= 48
        && word.chars().all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == '-'
        }))
    .then(|| word.to_string())
}

fn digest(parts: &[&str]) -> [u8; 32] {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    hash.finalize().into()
}

fn short_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

struct Call {
    tool: &'static str,
    step: Option<Step>,
    started: DateTime<Utc>,
    to: Option<String>,
    size: Option<i64>,
    stops: Option<String>,
}

#[derive(Default)]
struct KnownAgent {
    parent: Option<String>,
    agent_type: Option<String>,
    announced: Option<String>,
    last_message: Option<String>,
    last_at: Option<DateTime<Utc>>,
    state: Option<AgentState>,
    calls: HashMap<String, Call>,
    /// The jobs in the background, with the time of their start.
    jobs: HashMap<String, DateTime<Utc>>,
}

/// The agents of one session and the events that wait to be sent.
pub struct Session {
    key: String,
    since: DateTime<Utc>,
    /// Names from the transcript, and names that the operator gave.
    names: BTreeMap<String, String>,
    given_names: BTreeMap<String, String>,
    agents: HashMap<String, KnownAgent>,
    waiting: VecDeque<AgentEvent>,
    /// Lines that could not be read, and events dropped while Conductor was
    /// away.
    pub unread_lines: u64,
    pub dropped_events: u64,
}

impl Session {
    /// `key` identifies the session; only its hash is ever sent.
    pub fn new(key: &str, since: DateTime<Utc>) -> Self {
        Self {
            key: key.to_string(),
            since,
            names: BTreeMap::new(),
            given_names: BTreeMap::new(),
            agents: HashMap::new(),
            waiting: VecDeque::new(),
            unread_lines: 0,
            dropped_events: 0,
        }
    }

    fn uuid(&self, parts: &[&str]) -> Uuid {
        let mut all = vec![self.key.as_str()];
        all.extend_from_slice(parts);
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&digest(&all)[..16]);
        uuid::Builder::from_random_bytes(bytes).into_uuid()
    }

    /// The same session is always the same run.
    pub fn run_id(&self) -> Uuid {
        self.uuid(&["run"])
    }

    fn public_id(&self, agent: &str) -> String {
        format!("a{}", short_hex(&digest(&[&self.key, "agent", agent])[..6]))
    }

    fn name(&self, agent: &str) -> String {
        if agent == MAIN {
            return MAIN.to_string();
        }
        // Without a name of its own an agent is called by its type.
        let agent_type = self
            .agents
            .get(agent)
            .and_then(|known| known.agent_type.as_ref());
        self.given_names
            .get(agent)
            .or_else(|| {
                self.names
                    .get(agent)
                    .filter(|name| Some(*name) != agent_type)
            })
            .cloned()
            .unwrap_or_else(|| {
                format!(
                    "agent-{}",
                    short_hex(&digest(&[&self.key, "agent", agent])[..2])
                )
            })
    }

    fn learn_name(&mut self, id: &Value, name: &Value) {
        if let (Some(id), Some(name)) = (id.word(), plain_name(name))
            && name != MAIN
            && name != id
        {
            self.names.insert(id.to_string(), name);
        }
    }

    /// Names an agent for which the transcript has no name.
    pub fn give_name(&mut self, agent: &str, name: &str) -> Result<()> {
        let name = plain_name(&Value::Word(name.to_string()))
            .context("a name is one short word of small letters, digits and hyphens")?;
        self.given_names.insert(agent.to_string(), name);
        Ok(())
    }

    /// Reads the small file beside an agent's transcript.
    pub fn read_meta(&mut self, agent: &str, text: &[u8]) {
        let Ok(meta) = serde_json::from_slice::<Meta>(text) else {
            self.unread_lines += 1;
            return;
        };
        self.learn_name(&Value::Word(agent.to_string()), &meta.name);
        let known = self.agents.entry(agent.to_string()).or_default();
        known.parent = meta.parent.word().map(str::to_string);
        known.agent_type = meta.agent_type.word().map(str::to_string);
    }

    fn event(
        &mut self,
        key: &[&str],
        at: DateTime<Utc>,
        kind: EventKind,
        agent: &str,
    ) -> AgentEvent {
        let mut parts = vec![kind.as_str(), agent];
        parts.extend_from_slice(key);
        AgentEvent::new(self.uuid(&parts), at, kind, self.public_id(agent))
    }

    fn push(&mut self, event: AgentEvent) {
        if self.waiting.len() == MAX_WAITING_EVENTS {
            self.waiting.pop_front();
            self.dropped_events += 1;
        }
        self.waiting.push_back(event);
    }

    /// Tells Conductor an agent's name before its first event, and again
    /// when the name becomes known later.
    fn announce(&mut self, agent: &str, at: DateTime<Utc>) {
        let name = self.name(agent);
        let known = self.agents.entry(agent.to_string()).or_default();
        if known.announced.as_ref() == Some(&name) {
            return;
        }
        known.announced = Some(name.clone());
        let parent = (agent != MAIN).then(|| known.parent.clone().unwrap_or(MAIN.to_string()));
        let event = self.event(&[&name], at, EventKind::AgentCreated, agent);
        let parent_agent_id = parent.map(|parent| self.public_id(&parent));
        self.push(AgentEvent {
            name: Some(name),
            role: Some(if agent == MAIN {
                Role::Coordinator
            } else {
                Role::Other
            }),
            parent_agent_id,
            ..event
        });
    }

    fn status(&mut self, agent: &str, at: DateTime<Utc>, state: AgentState) {
        let known = self.agents.entry(agent.to_string()).or_default();
        if known.state == Some(state) {
            return;
        }
        known.state = Some(state);
        let moment = at.to_rfc3339();
        let event = self.event(
            &[state.as_str(), &moment],
            at,
            EventKind::AgentStatus,
            agent,
        );
        self.push(AgentEvent {
            agent_state: Some(state),
            ..event
        });
    }

    /// The agent that a message is addressed to: by name, by identifier, or
    /// by name with the reference that a listing adds.
    fn addressee(&self, to: &str) -> Option<String> {
        let to = to.split(" [").next().unwrap_or(to);
        if to == MAIN || self.agents.contains_key(to) || self.names.contains_key(to) {
            return Some(to.to_string());
        }
        self.names
            .iter()
            .chain(&self.given_names)
            .filter(|(_, name)| *name == to)
            .max_by_key(|(id, _)| self.agents.get(*id).and_then(|agent| agent.last_at))
            .map(|(id, _)| id.clone())
    }

    /// Takes one line of the transcript of `agent`.
    pub fn read_line(&mut self, agent: &str, line: &[u8]) {
        let Ok(record) = serde_json::from_slice::<Record>(line) else {
            self.unread_lines += 1;
            return;
        };
        if let Object(Some(origin)) = &record.origin {
            self.learn_name(&origin.sender, &origin.name);
        }
        if let Object(Some(ToolResult {
            pin: Object(Some(pin)),
            ..
        })) = &record.result
        {
            self.learn_name(&pin.id, &pin.name);
        }
        let kind = record.kind.word().unwrap_or_default();
        let Some(at) = record
            .timestamp
            .word()
            .and_then(|text| text.parse::<DateTime<Utc>>().ok())
            .filter(|at| *at >= self.since)
        else {
            return;
        };
        let notice = |origin: &Object<Origin>| {
            let Object(Some(origin)) = origin else {
                return false;
            };
            origin.kind.word() == Some("task-notification")
        };
        if let Object(Some(attachment)) = &record.attachment
            && kind == "attachment"
            && notice(&attachment.origin)
        {
            self.end_jobs(agent, at, &attachment.prompt);
        }
        // Other kinds of record repeat messages that were counted already.
        let Object(Some(message)) = record.message else {
            return;
        };
        if !["assistant", "user"].contains(&kind) {
            return;
        }
        self.announce(agent, at);
        if let Some(known) = self.agents.get_mut(agent) {
            known.last_at = Some(at);
        }
        if kind == "assistant" {
            self.read_reply(agent, at, &message);
        } else {
            if notice(&record.origin) {
                self.end_jobs(agent, at, &message.content.ended);
            }
            self.read_results(agent, at, &message, record.result.0.as_ref());
        }
    }

    fn read_reply(&mut self, agent: &str, at: DateTime<Utc>, message: &Message) {
        // One reply is written as several lines with the same numbers.
        if let Some(id) = message.id.word() {
            let known = self.agents.entry(agent.to_string()).or_default();
            if known.last_message.as_deref() != Some(id) {
                known.last_message = Some(id.to_string());
                known.state = Some(AgentState::Working);
                let event = self.event(&[id], at, EventKind::ModelFinished, agent);
                let usage = message.usage.0.as_ref();
                self.push(AgentEvent {
                    model: model_name(&message.model),
                    input_tokens: usage.map(|usage| {
                        usage
                            .input_tokens
                            .number()
                            .saturating_add(usage.cache_read_input_tokens.number())
                            .saturating_add(usage.cache_creation_input_tokens.number())
                    }),
                    output_tokens: usage.map(|usage| usage.output_tokens.number()),
                    ..event
                });
            }
        }
        for block in &message.content.list {
            let (Some("tool_use"), Some(id), Some(name)) =
                (block.kind.word(), block.id.word(), block.name.word())
            else {
                continue;
            };
            let (tool, step) = tool(name);
            let input = block.input.0.as_ref();
            let call = Call {
                tool,
                step,
                started: at,
                to: input.and_then(|input| input.to.word()).map(str::to_string),
                size: input.and_then(|input| input.message.0),
                stops: input
                    .filter(|_| tool == STOP)
                    .and_then(|input| input.task_id.word())
                    .map(str::to_string),
            };
            let known = self.agents.entry(agent.to_string()).or_default();
            known.state = Some(AgentState::Working);
            if known.calls.insert(id.to_string(), call).is_some() {
                continue;
            }
            let event = self.event(&[id], at, EventKind::ToolStarted, agent);
            self.push(AgentEvent {
                tool: Some(tool.to_string()),
                call_id: Some(self.call_id("call", id)),
                step,
                ..event
            });
        }
        if message.stop_reason.word() == Some("end_turn") {
            self.agents
                .entry(agent.to_string())
                .or_default()
                .calls
                .clear();
            self.status(agent, at, AgentState::Idle);
        }
        if message
            .content
            .list
            .iter()
            .any(|block| block.name.word() == Some(REPORT))
        {
            self.status(agent, at, AgentState::Finished);
        }
    }

    fn call_id(&self, kind: &str, id: &str) -> String {
        format!("c{}", short_hex(&digest(&[&self.key, kind, id])[..8]))
    }

    fn start_job(&mut self, agent: &str, at: DateTime<Utc>, job: &str) {
        let known = self.agents.entry(agent.to_string()).or_default();
        if known.jobs.insert(job.to_string(), at).is_some() {
            return;
        }
        let event = self.event(&["job", job], at, EventKind::ToolStarted, agent);
        self.push(AgentEvent {
            tool: Some(JOB.to_string()),
            call_id: Some(self.call_id("job", job)),
            ..event
        });
    }

    /// The notice of an end can come twice, and a job from before the start
    /// of the reading is not known.
    fn end_jobs(&mut self, agent: &str, at: DateTime<Utc>, ended: &EndedJobs) {
        for (job, outcome) in &ended.0 {
            let known = self.agents.entry(agent.to_string()).or_default();
            let Some(started) = known.jobs.remove(job) else {
                continue;
            };
            known.state = Some(AgentState::Working);
            let event = self.event(&["job", job], at, EventKind::ToolFinished, agent);
            self.push(AgentEvent {
                tool: Some(JOB.to_string()),
                call_id: Some(self.call_id("job", job)),
                outcome: Some(*outcome),
                duration_ms: Some((at - started).num_milliseconds().max(0)),
                ..event
            });
        }
    }

    fn read_results(
        &mut self,
        agent: &str,
        at: DateTime<Utc>,
        message: &Message,
        result: Option<&ToolResult>,
    ) {
        let mut results = 0;
        for block in &message.content.list {
            let (Some("tool_result"), Some(id)) = (block.kind.word(), block.tool_use_id.word())
            else {
                continue;
            };
            results += 1;
            let known = self.agents.entry(agent.to_string()).or_default();
            // A call from before the start of the reading has no name here.
            let Some(call) = known.calls.remove(id) else {
                continue;
            };
            // As in Conductor: whoever takes a step is at work.
            known.state = Some(AgentState::Working);
            let failed = block.is_error == Value::Flag(true);
            let event = self.event(&[id], at, EventKind::ToolFinished, agent);
            self.push(AgentEvent {
                tool: Some(call.tool.to_string()),
                call_id: Some(self.call_id("call", id)),
                outcome: Some(if failed {
                    ToolOutcome::Error
                } else {
                    ToolOutcome::Ok
                }),
                duration_ms: Some((at - call.started).num_milliseconds().max(0)),
                step: call.step,
                ..event
            });
            if call.tool == REPORT {
                self.status(agent, at, AgentState::Finished);
            }
            if failed {
                continue;
            }
            if let (COMMAND, Some(job)) = (call.tool, &block.content.0) {
                self.start_job(agent, at, job);
            }
            // Of a job that is stopped no notice comes.
            if let Some(job) = call.stops {
                let stopped = EndedJobs(vec![(job, ToolOutcome::Canceled)]);
                self.end_jobs(agent, at, &stopped);
            }
            let (to, message_kind) = match call.tool {
                "SendMessage" => (
                    call.to.as_deref().and_then(|to| self.addressee(to)),
                    MessageKind::Message,
                ),
                "Agent" => (
                    result
                        .and_then(|result| result.agent_id.word())
                        .map(str::to_string),
                    MessageKind::Delegation,
                ),
                _ => continue,
            };
            let Some(to) = to.filter(|to| to != agent) else {
                continue;
            };
            self.announce(&to, at);
            if call.tool == "Agent"
                && result.and_then(|result| result.status.word()) == Some("completed")
            {
                // The caller waited: the helper has done its work.
                self.status(&to, at, AgentState::Finished);
            }
            let event = self.event(&["message", id], at, EventKind::MessageSent, agent);
            self.push(AgentEvent {
                to_agent_id: Some(self.public_id(&to)),
                message_kind: Some(message_kind),
                size_bytes: call.size,
                step: call.step,
                ..event
            });
        }
        if results == 0 {
            // Something was said to the agent: its turn begins.
            self.status(agent, at, AgentState::Working);
        }
    }

    /// Agents that stopped without saying so are idle after a while.
    pub fn settle(&mut self, now: DateTime<Utc>) {
        let silent: Vec<String> = self
            .agents
            .iter()
            .filter(|(_, agent)| {
                agent.state == Some(AgentState::Working)
                    && agent.calls.is_empty()
                    && agent
                        .last_at
                        .is_some_and(|last| now - last > Duration::minutes(SILENT_MINUTES))
            })
            .map(|(id, _)| id.clone())
            .collect();
        for agent in silent {
            self.status(&agent, now, AgentState::Idle);
        }
    }

    /// The oldest events that wait, at most `limit`; [`Session::sent`]
    /// removes them.
    pub fn next_events(&self, limit: usize) -> Vec<AgentEvent> {
        self.waiting.iter().take(limit).cloned().collect()
    }

    pub fn sent(&mut self, count: usize) {
        self.waiting.drain(..count.min(self.waiting.len()));
    }
}

// ---- files ------------------------------------------------------------------

/// Reads a growing file forwards from a place near its end.
struct Tail {
    path: PathBuf,
    position: u64,
    /// False until the first line break after the entry into the file.
    aligned: bool,
}

impl Tail {
    fn open(path: PathBuf) -> Result<Self> {
        let length = std::fs::metadata(&path)?.len();
        let position = length.saturating_sub(MAX_TAIL_BYTES);
        Ok(Self {
            path,
            position,
            aligned: position == 0,
        })
    }

    /// Hands every complete new line to `take`; returns how many were too
    /// long and passed over.
    fn read(&mut self, mut take: impl FnMut(&[u8])) -> Result<u64> {
        let mut file = File::open(&self.path)?;
        let length = file.metadata()?.len();
        if length < self.position {
            // The file was cut: go on from its new end.
            self.position = length;
            self.aligned = true;
        }
        if length == self.position {
            return Ok(0);
        }
        file.seek(SeekFrom::Start(self.position))?;
        let mut reader = BufReader::with_capacity(64 * 1024, file);
        let mut line = Vec::new();
        let mut passed_over = 0;
        loop {
            line.clear();
            let mut read = 0;
            let mut too_long = false;
            let complete = loop {
                let piece = reader.fill_buf()?;
                if piece.is_empty() {
                    break false;
                }
                let end = piece.iter().position(|byte| *byte == b'\n');
                let used = end.map_or(piece.len(), |end| end + 1);
                if line.len() + used > MAX_LINE_BYTES {
                    too_long = true;
                    line.clear();
                }
                if !too_long {
                    line.extend_from_slice(&piece[..used]);
                }
                reader.consume(used);
                read += used as u64;
                if end.is_some() {
                    break true;
                }
            };
            if !complete {
                // The rest of the line is still to be written.
                return Ok(passed_over);
            }
            self.position += read;
            if !self.aligned {
                self.aligned = true;
            } else if too_long {
                passed_over += 1;
            } else {
                take(&line);
            }
        }
    }
}

/// The files of a session: `<session>.jsonl` and, beside it,
/// `<session>/subagents/agent-<id>.jsonl`.
pub struct SessionFiles {
    main: PathBuf,
    agents: PathBuf,
    since: DateTime<Utc>,
    open: BTreeMap<String, Tail>,
}

impl SessionFiles {
    pub fn new(main: &Path, since: DateTime<Utc>) -> Result<(Self, Session)> {
        let key = main
            .file_stem()
            .and_then(|stem| stem.to_str())
            .context("the session file has no name")?;
        let mut open = BTreeMap::new();
        open.insert(
            MAIN.to_string(),
            Tail::open(main.to_path_buf()).context("the session file cannot be opened")?,
        );
        Ok((
            Self {
                main: main.to_path_buf(),
                agents: main.with_extension("").join("subagents"),
                since,
                open,
            },
            Session::new(key, since),
        ))
    }

    /// Opens the transcripts that changed since the start and are not open.
    pub fn look_for_agents(&mut self, session: &mut Session) -> Result<()> {
        let entries = match std::fs::read_dir(&self.agents) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            let entry = entry?;
            let file_name = entry.file_name();
            let Some(id) = file_name
                .to_str()
                .and_then(|name| name.strip_prefix("agent-"))
                .and_then(|name| name.strip_suffix(".jsonl"))
            else {
                continue;
            };
            if self.open.contains_key(id)
                || DateTime::<Utc>::from(entry.metadata()?.modified()?) < self.since
            {
                continue;
            }
            if let Ok(meta) = std::fs::read(self.agents.join(format!("agent-{id}.meta.json"))) {
                session.read_meta(id, &meta);
            }
            self.open.insert(id.to_string(), Tail::open(entry.path())?);
        }
        Ok(())
    }

    /// Reads what was added to the open files.
    pub fn read(&mut self, session: &mut Session) -> Result<()> {
        debug_assert!(self.open.contains_key(MAIN), "{:?}", self.main.file_name());
        for (agent, tail) in &mut self.open {
            let passed_over = tail.read(|line| session.read_line(agent, line))?;
            session.unread_lines += passed_over;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_runs::{Changed, EVENT_SCHEMA, EventReport, RunState};
    use serde_json::{Value as Json, json};
    use std::io::Write;

    /// Stands in every free text of the made-up transcript.
    const SECRET: &str = "hunter2-planted-secret";

    /// Before the files of the test are written: a file that did not change
    /// since the start of the reading is not opened.
    fn moment(second: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_700_000_000 + second, 0).expect("time")
    }

    fn time(second: i64) -> String {
        moment(second).to_rfc3339()
    }

    fn reply(second: i64, id: &str, stop: &str, content: Json) -> Json {
        json!({
            "type": "assistant", "uuid": format!("{SECRET}-{id}"), "timestamp": time(second),
            "cwd": format!("/home/{SECRET}"), "gitBranch": SECRET, "slug": SECRET,
            "message": {
                "id": id, "model": "claude-test-1", "stop_reason": stop, "content": content,
                "usage": {"input_tokens": 2, "cache_read_input_tokens": 30,
                          "cache_creation_input_tokens": 5, "output_tokens": 7},
            },
        })
    }

    fn call(id: &str, name: &str, input: Json) -> Json {
        json!({"type": "tool_use", "id": format!("{SECRET}-{id}"), "name": name, "input": input})
    }

    fn result(second: i64, id: &str, failed: bool, more: Json) -> Json {
        json!({
            "type": "user", "timestamp": time(second), "toolUseResult": more,
            "message": {"content": [{
                "type": "tool_result", "tool_use_id": format!("{SECRET}-{id}"),
                "is_error": failed, "content": format!("output {SECRET}"),
            }]},
        })
    }

    fn with_model(model: &str, mut record: Json) -> Json {
        record["message"]["model"] = json!(model);
        record
    }

    fn lines(records: &[Json]) -> String {
        records.iter().map(|record| format!("{record}\n")).collect()
    }

    /// A session with a named helper, a nameless one and a secret in every
    /// place that holds free text.
    fn write_session(folder: &Path) -> PathBuf {
        let main = folder.join(format!("{SECRET}.jsonl"));
        let agents = folder.join(SECRET).join("subagents");
        std::fs::create_dir_all(&agents).expect("folder");
        let launch = reply(
            10,
            "m1",
            "tool_use",
            json!([
                {"type": "text", "text": SECRET},
                call("t1", "Agent", json!({"prompt": SECRET, "description": SECRET})),
            ]),
        );
        std::fs::write(
            &main,
            lines(&[
                // Before the start of the reading.
                reply(-100, "m0", "tool_use", json!([call("t0", "Bash", json!({"command": SECRET}))])),
                json!({"type": "user", "timestamp": time(5), "message": {"content": SECRET}}),
                launch.clone(),
                // The same reply in a second line.
                reply(11, "m1", "tool_use", json!([{"type": "thinking", "thinking": SECRET}])),
                json!({"type": "call-started", "timestamp": time(11), "name": "Agent", "input": {"prompt": SECRET}}),
                result(12, "t1", false, json!({"agentId": "a111", "prompt": SECRET})),
                reply(13, "m2", "tool_use", json!([
                    call("t2", "SendMessage", json!({"to": "helper", "message": SECRET, "summary": SECRET})),
                    call("t3", "SendMessage", json!({"to": SECRET, "message": SECRET})),
                    call("t4", &format!("mcp__{SECRET}__run"), json!({"to": {"a": SECRET}})),
                    call("t5", SECRET, json!(SECRET)),
                    call("t6", "Bash", json!({"command": SECRET})),
                    call("t7", "SendMessage", json!({"to": "helper", "message": SECRET})),
                ])),
                result(14, "t2", false, json!({"success": true, "pin": {"id": "a111", "name": "helper", "ref": SECRET}})),
                // A later copy of an earlier reply, as requests are logged.
                json!({"type": "api-request-blob", "timestamp": time(14), "message": launch["message"]}),
                result(15, "t3", false, json!({"success": true})),
                result(15, "t4", false, json!([SECRET])),
                result(15, "t5", false, json!(SECRET)),
                result(16, "t6", true, json!({"stderr": SECRET})),
                result(16, "t7", true, json!({"success": false})),
                json!({"type": SECRET, "timestamp": SECRET, "message": [SECRET]}),
                reply(17, "m3", "end_turn", json!([{"type": "text", "text": SECRET}])),
            ]) + "not json {{{\n",
        )
        .expect("main");
        std::fs::write(
            agents.join("agent-a111.jsonl"),
            lines(&[
                json!({"type": "user", "timestamp": time(12), "message": {"content": [{"type": "text", "text": SECRET}]}}),
                reply(13, "h1", "tool_use", json!([call("u1", "Read", json!({"file_path": format!("/{SECRET}")}))])),
                result(14, "u1", false, json!({"file": {"content": SECRET}})),
                reply(15, "h2", "tool_use", json!([call("u2", "SendMessage", json!({"to": "main", "message": SECRET}))])),
                result(16, "u2", false, json!({"success": true})),
            ]),
        )
        .expect("helper");
        std::fs::write(
            agents.join("agent-a111.meta.json"),
            json!({"description": SECRET, "agentType": SECRET, "finished": false}).to_string(),
        )
        .expect("meta");
        // A name that is a sentence is free text, and is not shown.
        std::fs::write(
            agents.join("agent-a222.jsonl"),
            lines(&[with_model(
                SECRET,
                reply(
                    20,
                    "n1",
                    "tool_use",
                    json!([call("v1", "Grep", json!({"pattern": SECRET}))]),
                ),
            )]),
        )
        .expect("nameless");
        std::fs::write(
            agents.join("agent-a222.meta.json"),
            json!({"name": format!("read {SECRET} now"), "parentAgentId": "a111"}).to_string(),
        )
        .expect("meta");
        main
    }

    fn read_all(main: &Path) -> (Session, Vec<AgentEvent>) {
        let (mut files, mut session) = SessionFiles::new(main, moment(0)).expect("session");
        files.look_for_agents(&mut session).expect("agents");
        files.read(&mut session).expect("read");
        let events = session.next_events(usize::MAX);
        (session, events)
    }

    fn short(event: &AgentEvent, names: &HashMap<String, String>) -> String {
        let name = |id: &Option<String>| {
            id.as_ref()
                .map(|id| names.get(id).cloned().unwrap_or_else(|| "?".to_string()))
        };
        [
            name(&Some(event.agent_id.clone())),
            Some(event.kind.as_str().to_string()),
            event.agent_state.map(|state| state.as_str().to_string()),
            event.tool.clone(),
            event.outcome.map(|outcome| outcome.as_str().to_string()),
            event.message_kind.map(|kind| kind.as_str().to_string()),
            name(&event.to_agent_id),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ")
    }

    fn names(events: &[AgentEvent]) -> HashMap<String, String> {
        events
            .iter()
            .filter_map(|event| Some((event.agent_id.clone(), event.name.clone()?)))
            .collect()
    }

    /// The reading keeps names, kinds, sizes and times.  The planted text
    /// stands in every other place and comes out nowhere.
    #[test]
    fn no_text_of_the_transcript_reaches_an_event() {
        let folder = tempfile::tempdir().expect("folder");
        let main = write_session(folder.path());
        assert!(
            std::fs::read_to_string(&main)
                .expect("transcript")
                .matches(SECRET)
                .count()
                > 30,
            "the made-up transcript must hold the planted text"
        );
        let (session, events) = read_all(&main);
        assert_eq!(names(&events).len(), 3, "all three transcripts are read");
        let sent = serde_json::to_string(&events).expect("events")
            + &session.run_id().to_string()
            + &format!("{:?}", events);
        assert!(!sent.contains("hunter2"), "planted text in an event");
        for hidden in ["planted", "secret", "a111", "a222", "m1", "/home"] {
            assert!(!sent.contains(hidden), "{hidden} in an event");
        }
    }

    #[test]
    fn a_session_becomes_steps_and_messages() {
        let folder = tempfile::tempdir().expect("folder");
        let (session, events) = read_all(&write_session(folder.path()));
        let names = names(&events);
        let mut seen: Vec<String> = events.iter().map(|event| short(event, &names)).collect();
        let nameless = names
            .values()
            .find(|name| name.starts_with("agent-"))
            .expect("nameless")
            .clone();
        seen.iter_mut()
            .for_each(|line| *line = line.replace(&nameless, "nameless"));
        assert_eq!(
            seen,
            [
                // The transcript of the helpers is read after the main one.
                "helper agent.created",
                "helper agent.status working",
                "helper model.finished",
                "helper tool.started Read",
                "helper tool.finished Read ok",
                "helper model.finished",
                "helper tool.started SendMessage",
                "helper tool.finished SendMessage ok",
                "main agent.created",
                "helper message.sent message main",
                "nameless agent.created",
                "nameless model.finished",
                "nameless tool.started Grep",
                "main agent.status working",
                "main model.finished",
                "main tool.started Agent",
                "main tool.finished Agent ok",
                "main message.sent delegation helper",
                "main model.finished",
                "main tool.started SendMessage",
                "main tool.started SendMessage",
                "main tool.started mcp",
                "main tool.started other",
                "main tool.started Bash",
                "main tool.started SendMessage",
                "main tool.finished SendMessage ok",
                "helper agent.created",
                "main message.sent message helper",
                "main tool.finished SendMessage ok",
                "main tool.finished mcp ok",
                "main tool.finished other ok",
                "main tool.finished Bash error",
                "main tool.finished SendMessage error",
                "main model.finished",
                "main agent.status idle",
            ]
        );
        assert_eq!(session.unread_lines, 1, "the line that is no JSON");
        let first = events
            .iter()
            .find(|event| event.kind == EventKind::ModelFinished)
            .expect("reply");
        assert_eq!(
            (first.input_tokens, first.output_tokens),
            (Some(37), Some(7))
        );
        assert_eq!(first.model.as_deref(), Some("claude-test-1"));
        let message = events
            .iter()
            .find(|event| event.message_kind == Some(MessageKind::Message))
            .expect("message");
        assert_eq!(message.size_bytes, Some(SECRET.len() as i64));
    }

    #[test]
    fn events_fit_the_contract_and_repeat_with_the_same_ids() {
        let folder = tempfile::tempdir().expect("folder");
        let main = write_session(folder.path());
        let (first, events) = read_all(&main);
        for part in events.chunks(500) {
            EventReport {
                schema: EVENT_SCHEMA.to_string(),
                events: part.to_vec(),
            }
            .validate(moment(60))
            .expect("contract");
        }
        let ids: std::collections::HashSet<_> = events.iter().map(|event| event.event_id).collect();
        assert_eq!(ids.len(), events.len(), "every event has its own id");
        let (again, repeated) = read_all(&main);
        assert_eq!(first.run_id(), again.run_id());
        assert_eq!(events, repeated, "a second reader reports the same events");
    }

    #[test]
    fn a_file_is_read_forwards_from_near_its_end_and_long_lines_are_passed_over() {
        let folder = tempfile::tempdir().expect("folder");
        let path = folder.path().join("growing.jsonl");
        let mut file = File::create(&path).expect("file");
        // Longer than the part that is read: the beginning must stay unread.
        let filler = vec![b'x'; 1024 * 1024 - 1];
        for _ in 0..(MAX_TAIL_BYTES / (1024 * 1024)) + 3 {
            file.write_all(&filler).expect("filler");
            file.write_all(b"\n").expect("filler");
        }
        file.write_all(b"first\n").expect("line");
        let mut tail = Tail::open(path.clone()).expect("tail");
        let mut lines = Vec::new();
        let mut read = |tail: &mut Tail| {
            let mut taken = Vec::new();
            let passed = tail.read(|line| taken.push(line.len())).expect("read");
            lines.extend(taken.iter().copied());
            (taken, passed)
        };
        let (taken, _) = read(&mut tail);
        assert_eq!(taken.last(), Some(&6));
        assert!(
            taken.len() as u64 <= MAX_TAIL_BYTES / (1024 * 1024) + 1,
            "only the end is read"
        );

        // A line that is not finished waits; a cut line is not taken twice.
        file.write_all(b"half").expect("half");
        assert_eq!(read(&mut tail), (vec![], 0));
        file.write_all(b" line\n").expect("rest");
        assert_eq!(read(&mut tail), (vec![10], 0));

        file.write_all(&vec![b'y'; MAX_LINE_BYTES + 1])
            .expect("long");
        file.write_all(b"\nafter\n").expect("after");
        assert_eq!(read(&mut tail), (vec![6], 1));
    }

    #[test]
    fn an_identifier_or_a_type_is_no_name_and_a_given_name_wins() {
        let mut session = Session::new("s", moment(0));
        let meta = json!({"agentType": "general-purpose"}).to_string();
        session.read_meta("a1", meta.as_bytes());
        let nameless = session.name("a1");
        assert!(nameless.starts_with("agent-"));
        for name in ["a1", "general-purpose", "main", "two words", "Shout"] {
            session.learn_name(&Value::Word("a1".into()), &Value::Word(name.into()));
            assert_eq!(session.name("a1"), nameless, "{name}");
        }
        session.learn_name(&Value::Word("a1".into()), &Value::Word("helper".into()));
        assert_eq!(session.name("a1"), "helper");
        session.give_name("a1", "builder").expect("name");
        assert_eq!(session.name("a1"), "builder");
        assert_eq!(session.addressee("builder").as_deref(), Some("a1"));
        assert!(session.give_name("a1", "a sentence, perhaps").is_err());
    }

    #[test]
    fn waiting_events_are_bounded() {
        let mut session = Session::new("s", moment(0));
        for index in 0..=MAX_WAITING_EVENTS {
            let event = session.event(
                &[&index.to_string()],
                moment(1),
                EventKind::ModelFinished,
                MAIN,
            );
            session.push(event);
        }
        assert_eq!(session.next_events(usize::MAX).len(), MAX_WAITING_EVENTS);
        assert_eq!(session.dropped_events, 1);
        session.sent(5);
        assert_eq!(
            session.next_events(usize::MAX).len(),
            MAX_WAITING_EVENTS - 5
        );
    }

    #[test]
    fn a_helper_that_reported_or_was_waited_for_has_finished() {
        let mut session = Session::new("s", moment(0));
        let line = |record: Json| record.to_string().into_bytes();
        // What Conductor shows after these events.
        let state = |session: &Session, agent: &str| {
            let mut run = RunState::default();
            let mut changed = Changed::default();
            for event in session.next_events(usize::MAX) {
                run.apply(&event, &mut changed).expect("event");
            }
            run.agents[&session.public_id(agent)].state
        };
        let report = json!([call("h", REPORT, json!({"message": SECRET}))]);
        session.read_line("a1", &line(reply(1, "m1", "tool_use", report)));
        assert_eq!(state(&session, "a1"), AgentState::Finished);
        session.read_line("a1", &line(result(2, "h", false, json!({}))));
        assert_eq!(state(&session, "a1"), AgentState::Finished);

        let launch = json!([call("t", "Agent", json!({})), call("u", "Agent", json!({}))]);
        session.read_line(MAIN, &line(reply(3, "m2", "tool_use", launch)));
        let waited = json!({"agentId": "a2", "status": "completed"});
        session.read_line(MAIN, &line(result(4, "t", false, waited)));
        let started = json!({"agentId": "a3", "status": "async_launched"});
        session.read_line(MAIN, &line(result(4, "u", false, started)));
        assert_eq!(state(&session, "a2"), AgentState::Finished);
        assert_ne!(state(&session, "a3"), AgentState::Finished);
    }

    /// 1,200 waiting events of which three can never be taken: those three
    /// are left out, all others arrive once and in order, and it does not
    /// take a request for every event.
    #[test]
    fn a_refused_report_costs_only_the_event_at_fault() {
        let bad = [0, 499, 1_000];
        let mut waiting: VecDeque<usize> = (0..1_200).collect();
        let mut size = ReportSize::new(500);
        let (mut arrived, mut left_out, mut requests) = (Vec::new(), Vec::new(), 0);
        while !waiting.is_empty() {
            let report: Vec<usize> = waiting.iter().take(size.now()).copied().collect();
            requests += 1;
            assert!(requests < 200, "stuck after {} events", arrived.len());
            if !report.iter().any(|event| bad.contains(event)) {
                waiting.drain(..report.len());
                arrived.extend(report);
                size.taken();
            } else if size.refused(report.len()) {
                left_out.extend(waiting.pop_front());
            }
        }
        assert_eq!(left_out, bad);
        let good: Vec<usize> = (0..1_200).filter(|event| !bad.contains(event)).collect();
        assert_eq!(arrived, good);
        assert!(requests < 80, "{requests} requests");
    }

    /// What the harness writes when jobs have ended.
    fn notice(ended: &[(&str, &str)]) -> String {
        let one = |(job, status): &(&str, &str)| {
            format!(
                "<task-notification>\n<task-id>{job}</task-id>\n<output-file>/{SECRET}</output-file>\n\
                 <status>{status}</status>\n<summary>{SECRET} <status>killed</status></summary>\n\
                 </task-notification>"
            )
        };
        let all: String = ended.iter().map(one).collect();
        format!("[{SECRET}: not typed by a person]\n{all}")
    }

    /// The records that start a job, as one call with its result.
    fn start_job(second: i64, id: &str, text: &str) -> [Json; 2] {
        let mut started = result(second, id, false, json!(null));
        started["message"]["content"][0]["content"] = json!(format!("{text}). Output: /{SECRET}"));
        let call = call(
            id,
            COMMAND,
            json!({"command": SECRET, "run_in_background": true}),
        );
        [
            reply(second, &format!("m-{id}"), "tool_use", json!([call])),
            started,
        ]
    }

    #[test]
    fn a_job_in_the_background_lasts_until_its_agent_hears_of_its_end() {
        let told = |second: i64, kind: &str, ended: &[(&str, &str)]| {
            json!({
                "type": "user", "timestamp": time(second), "origin": {"kind": kind},
                "message": {"content": notice(ended)},
            })
        };
        let told_at_work = |second: i64, kind: &str, ended: &[(&str, &str)]| {
            json!({
                "type": "attachment", "timestamp": time(second),
                "attachment": {"type": "queued_command", "origin": {"kind": kind}, "prompt": notice(ended)},
            })
        };
        let notified = "task-notification";
        let [first, second] = JOB_STARTED;
        let mut records = Vec::new();
        records.extend(start_job(-5, "t0", &format!("{first}bold00001")));
        records.extend(start_job(10, "t1", &format!("{first}bjob00001")));
        records.extend(start_job(20, "t2", &format!("{second}bjob00002")));
        records.extend(start_job(30, "t3", &format!("{first}bjob00003")));
        records.extend(start_job(40, "t4", &format!("{first}bjob00004")));
        // A command that only prints such a line, and one that names no job.
        records.extend(start_job(50, "t5", &format!("then: {first}bnone0001")));
        records.extend(start_job(50, "t6", &format!("{first}?{SECRET}")));
        records.extend([
            reply(60, "m7", "end_turn", json!([{"type": "text", "text": SECRET}])),
            // What another agent or a person writes is no notice.
            told(61, "agent", &[("bjob00001", "completed")]),
            told_at_work(61, "human", &[("bjob00001", "completed")]),
            told(70, notified, &[("bjob00001", "completed"), ("bjob00002", "failed"), ("bold00001", "completed")]),
            // The same again, and attachments of other forms.
            told_at_work(71, notified, &[("bjob00001", "completed")]),
            told_at_work(80, notified, &[("bjob00003", "completed")]),
            json!({"type": "attachment", "timestamp": time(81), "attachment": {"origin": {"kind": notified}, "prompt": [1]}}),
            json!({"type": "attachment", "timestamp": time(81), "attachment": {"origin": 1, "prompt": {"a": SECRET}}}),
            reply(90, "m8", "tool_use", json!([call("t8", STOP, json!({"task_id": "bjob00004"}))])),
            result(91, "t8", false, json!(null)),
        ]);

        let mut session = Session::new("s", moment(0));
        for record in &records {
            session.read_line(MAIN, record.to_string().as_bytes());
        }
        assert_eq!(session.unread_lines, 0);
        let events = session.next_events(usize::MAX);
        let jobs: Vec<_> = events
            .iter()
            .filter(|event| event.tool.as_deref() == Some(JOB))
            .collect();
        let line = |event: &&AgentEvent| {
            let second = (event.at - moment(0)).num_seconds();
            (second, event.outcome, event.duration_ms)
        };
        use ToolOutcome::{Canceled, Error, Ok};
        assert_eq!(
            jobs.iter().map(line).collect::<Vec<_>>(),
            [
                (10, None, None),
                (20, None, None),
                (30, None, None),
                (40, None, None),
                (70, Some(Ok), Some(60_000)),
                (70, Some(Error), Some(50_000)),
                (80, Some(Ok), Some(50_000)),
                (91, Some(Canceled), Some(51_000)),
            ]
        );
        let calls: Vec<_> = jobs.iter().map(|event| event.call_id.clone()).collect();
        assert_eq!(calls[..4], calls[4..], "each end belongs to its start");
        let commands = events
            .iter()
            .filter(|event| event.tool.as_deref() == Some(COMMAND));
        assert!(
            commands
                .clone()
                .all(|event| !calls.contains(&event.call_id)),
            "the command has an end of its own"
        );
        assert_eq!(commands.count(), 12);

        let sent = serde_json::to_string(&events).expect("events");
        for hidden in ["hunter2", "planted", "secret", "bjob", "bold", "bnone"] {
            assert!(!sent.contains(hidden), "{hidden} in an event");
        }
        EventReport {
            schema: EVENT_SCHEMA.to_string(),
            events,
        }
        .validate(moment(100))
        .expect("contract");
    }

    #[test]
    fn an_agent_that_falls_silent_is_idle_but_a_long_call_is_work() {
        let mut session = Session::new("s", moment(0));
        let line = |record: Json| record.to_string().into_bytes();
        session.read_line("a1", &line(reply(1, "m1", "tool_use", json!([]))));
        session.read_line(
            "a2",
            &line(reply(
                1,
                "m2",
                "tool_use",
                json!([call("t", "Bash", json!({}))]),
            )),
        );
        let before = session.next_events(usize::MAX).len();
        session.settle(moment(60));
        assert_eq!(session.next_events(usize::MAX).len(), before);
        session.settle(moment(3600));
        let events = session.next_events(usize::MAX);
        assert_eq!(events.len(), before + 1);
        let last = events.last().expect("status");
        assert_eq!(last.agent_state, Some(AgentState::Idle));
        assert_eq!(last.agent_id, session.public_id("a1"));
    }
}
