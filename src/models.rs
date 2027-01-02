use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

pub fn now_utc() -> DateTime<Utc> {
    Utc::now()
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkStatus {
    #[default]
    Planned,
    Scheduled,
    InOperation,
    Success,
    Failure,
    Aborted,
    OnHold,
}

impl WorkStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::Scheduled => "scheduled",
            Self::InOperation => "in_operation",
            Self::Success => "success",
            Self::Failure => "failure",
            Self::Aborted => "aborted",
            Self::OnHold => "on_hold",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value.trim() {
            "planned" => Self::Planned,
            "scheduled" => Self::Scheduled,
            "in_operation" => Self::InOperation,
            "success" => Self::Success,
            "failure" => Self::Failure,
            "aborted" => Self::Aborted,
            "on_hold" => Self::OnHold,
            _ => Self::Planned,
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Success | Self::Failure | Self::Aborted)
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ServiceHealth {
    Healthy,
    Degraded,
    Unreachable,
    Missing,
    #[default]
    Unknown,
}

impl ServiceHealth {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Degraded => "degraded",
            Self::Unreachable => "unreachable",
            Self::Missing => "missing",
            Self::Unknown => "unknown",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value.trim() {
            "healthy" => Self::Healthy,
            "degraded" => Self::Degraded,
            "unreachable" => Self::Unreachable,
            "missing" => Self::Missing,
            _ => Self::Unknown,
        }
    }

    pub fn severity(self) -> i32 {
        match self {
            Self::Healthy => 0,
            Self::Unknown => 1,
            Self::Degraded => 2,
            Self::Unreachable => 3,
            Self::Missing => 4,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    #[default]
    Success,
    PartialFailure,
    Failed,
    Running,
}

impl RunStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::PartialFailure => "partial_failure",
            Self::Failed => "failed",
            Self::Running => "running",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value.trim() {
            "success" => Self::Success,
            "partial_failure" => Self::PartialFailure,
            "failed" => Self::Failed,
            "running" => Self::Running,
            _ => Self::Success,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum FindingSeverity {
    Info,
    Low,
    #[default]
    Medium,
    High,
    Critical,
}

impl FindingSeverity {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Critical => "critical",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value.trim() {
            "info" => Self::Info,
            "low" => Self::Low,
            "medium" => Self::Medium,
            "high" => Self::High,
            "critical" => Self::Critical,
            _ => Self::Medium,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum FindingStatus {
    #[default]
    Open,
    Accepted,
    Suppressed,
    Resolved,
}

impl FindingStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Accepted => "accepted",
            Self::Suppressed => "suppressed",
            Self::Resolved => "resolved",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value.trim() {
            "open" => Self::Open,
            "accepted" => Self::Accepted,
            "suppressed" => Self::Suppressed,
            "resolved" => Self::Resolved,
            _ => Self::Open,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStatus {
    #[default]
    Pending,
    Planning,
    Submitted,
    Running,
    Verifying,
    Success,
    Failure,
    Blocked,
    Cancelled,
}

impl ExecutionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Planning => "planning",
            Self::Submitted => "submitted",
            Self::Running => "running",
            Self::Verifying => "verifying",
            Self::Success => "success",
            Self::Failure => "failure",
            Self::Blocked => "blocked",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value.trim() {
            "pending" => Self::Pending,
            "planning" => Self::Planning,
            "submitted" => Self::Submitted,
            "running" => Self::Running,
            "verifying" => Self::Verifying,
            "success" => Self::Success,
            "failure" => Self::Failure,
            "blocked" => Self::Blocked,
            "cancelled" => Self::Cancelled,
            _ => Self::Pending,
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Success | Self::Failure | Self::Blocked | Self::Cancelled
        )
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Default)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryStage {
    #[default]
    Development,
    Testing,
    Integration,
    IntegrationTesting,
    Uat,
    Production,
}

impl DeliveryStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Development => "development",
            Self::Testing => "testing",
            Self::Integration => "integration",
            Self::IntegrationTesting => "integration_testing",
            Self::Uat => "uat",
            Self::Production => "production",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value.trim() {
            "development" | "dev" => Self::Development,
            "testing" | "test" => Self::Testing,
            "integration" | "int" => Self::Integration,
            "integration_testing" | "integration-test" | "integration_test" => {
                Self::IntegrationTesting
            }
            "uat" | "staging" | "stage" | "preprod" | "pre-production" => Self::Uat,
            "production" | "prod" => Self::Production,
            _ => Self::Development,
        }
    }

    pub fn all() -> [Self; 6] {
        [
            Self::Development,
            Self::Testing,
            Self::Integration,
            Self::IntegrationTesting,
            Self::Uat,
            Self::Production,
        ]
    }

    pub fn previous(self) -> Option<Self> {
        match self {
            Self::Development => None,
            Self::Testing => Some(Self::Development),
            Self::Integration => Some(Self::Testing),
            Self::IntegrationTesting => Some(Self::Integration),
            Self::Uat => Some(Self::IntegrationTesting),
            Self::Production => Some(Self::Uat),
        }
    }

    pub fn next(self) -> Option<Self> {
        match self {
            Self::Development => Some(Self::Testing),
            Self::Testing => Some(Self::Integration),
            Self::Integration => Some(Self::IntegrationTesting),
            Self::IntegrationTesting => Some(Self::Uat),
            Self::Uat => Some(Self::Production),
            Self::Production => None,
        }
    }

    pub fn is_release_gate(self) -> bool {
        matches!(self, Self::Uat | Self::Production)
    }

    /// Live service readiness is a rollout gate beginning with integration
    /// deployments. Development and testing work changes repository code and
    /// runs project checks without requiring a runtime HTTP endpoint.
    pub fn requires_live_readiness(self) -> bool {
        matches!(
            self,
            Self::Integration | Self::IntegrationTesting | Self::Uat | Self::Production
        )
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum RolloutStrategy {
    #[default]
    Direct,
    Canary,
    #[serde(alias = "blue_green")]
    RedGreen,
}

impl RolloutStrategy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Canary => "canary",
            Self::RedGreen => "red_green",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value.trim() {
            "direct" => Self::Direct,
            "canary" => Self::Canary,
            "red_green" | "blue_green" => Self::RedGreen,
            _ => Self::Direct,
        }
    }

    pub fn default_for_stage(stage: DeliveryStage) -> Self {
        if matches!(stage, DeliveryStage::Production) {
            Self::Canary
        } else {
            Self::Direct
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum PolicyVerdict {
    #[default]
    Allowed,
    NeedsApproval,
    Blocked,
}

impl PolicyVerdict {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Allowed => "allowed",
            Self::NeedsApproval => "needs_approval",
            Self::Blocked => "blocked",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value.trim() {
            "allowed" => Self::Allowed,
            "needs_approval" => Self::NeedsApproval,
            "blocked" => Self::Blocked,
            _ => Self::Allowed,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NewWorkItem {
    pub dedupe_key: Option<String>,
    pub title: String,
    pub summary: String,
    pub target_service: Option<String>,
    pub delivery_stage: Option<DeliveryStage>,
    #[serde(default)]
    pub validated_stages: Vec<DeliveryStage>,
    pub rollout_strategy: Option<RolloutStrategy>,
    pub status: Option<WorkStatus>,
    pub priority: Option<i32>,
    pub progress_pct: Option<i32>,
    #[serde(default)]
    pub admin_override: bool,
    #[serde(default)]
    pub execution_approved: bool,
    pub verification_required: Option<bool>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub plan: Value,
    #[serde(default)]
    pub depends_on: Vec<String>,
    pub source: Option<String>,
    pub scheduled_for: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct WorkItemPatch {
    pub title: Option<String>,
    pub summary: Option<String>,
    pub target_service: Option<String>,
    pub delivery_stage: Option<DeliveryStage>,
    pub validated_stages: Option<Vec<DeliveryStage>>,
    pub rollout_strategy: Option<RolloutStrategy>,
    pub status: Option<WorkStatus>,
    pub priority: Option<i32>,
    pub progress_pct: Option<i32>,
    pub admin_override: Option<bool>,
    pub execution_approved: Option<bool>,
    pub verification_required: Option<bool>,
    pub tags: Option<Vec<String>>,
    pub plan: Option<Value>,
    pub depends_on: Option<Vec<String>>,
    pub scheduled_for: Option<DateTime<Utc>>,
    #[serde(default)]
    pub clear_schedule: bool,
    pub note: Option<String>,
    /// Optimistic-concurrency precondition.  When set, the patch is applied
    /// only if the stored row still has this `version`; otherwise the write
    /// is refused with [`WorkItemVersionConflict`] (HTTP 409).  Clients that
    /// edit from a previously read copy should send the version they read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_version: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkItem {
    pub id: Uuid,
    pub dedupe_key: Option<String>,
    pub title: String,
    pub summary: String,
    pub target_service: Option<String>,
    pub delivery_stage: DeliveryStage,
    pub validated_stages: Vec<DeliveryStage>,
    pub rollout_strategy: RolloutStrategy,
    pub status: WorkStatus,
    pub priority: i32,
    pub progress_pct: i32,
    pub admin_override: bool,
    pub execution_approved: bool,
    pub verification_required: bool,
    pub source: String,
    pub tags: Vec<String>,
    pub plan: Value,
    pub approval_metadata: Value,
    pub depends_on: Vec<String>,
    pub notes: Vec<String>,
    pub scheduled_for: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claimed_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing, skip_deserializing)]
    pub claim_token: Option<Uuid>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub last_execution_id: Option<Uuid>,
    pub last_policy: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// Row version for optimistic concurrency.  Every stored change bumps it
    /// by one; conditional writes ([`crate::repository::ConductorRepository::save_work_item`])
    /// only succeed against the version they read.
    #[serde(default)]
    pub version: i64,
    /// The row as last read from or written to storage: the common ancestor
    /// for a three-way merge when a conditional write loses a race.  Never
    /// serialized.
    #[serde(skip)]
    pub(crate) concurrency_base: Option<ConcurrencyBase>,
}

/// Snapshot of a stored work item, kept alongside a working copy so a
/// conflicting write can be merged against what the writer originally saw.
#[derive(Clone)]
pub struct ConcurrencyBase(std::sync::Arc<WorkItem>);

impl std::fmt::Debug for ConcurrencyBase {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "ConcurrencyBase(version {})", self.0.version)
    }
}

/// A conditional work-item write found a newer stored version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkItemVersionConflict {
    pub id: Uuid,
    pub expected_version: i64,
    pub actual_version: Option<i64>,
}

impl std::fmt::Display for WorkItemVersionConflict {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.actual_version {
            Some(actual) => write!(
                formatter,
                "work item {} changed concurrently: expected version {}, stored version {}",
                self.id, self.expected_version, actual
            ),
            None => write!(
                formatter,
                "work item {} changed concurrently: expected version {}",
                self.id, self.expected_version
            ),
        }
    }
}

impl std::error::Error for WorkItemVersionConflict {}

#[derive(Clone, Debug, Default)]
pub struct WorkItemListFilter {
    pub status: Option<WorkStatus>,
    pub target_service: Option<String>,
    pub search: Option<String>,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Clone, Debug)]
pub struct WorkItemListPage {
    pub items: Vec<WorkItem>,
    pub total: usize,
}

/// Newest work-item notes kept on the row.
///
/// Notes are an operator-facing history, not the audit trail (that is
/// `conductor_events`). Planner and executor loops append status notes on
/// every pass, and without a bound one item reached 59,000 notes: every
/// work-item list then decompressed and parsed tens of megabytes of JSON.
pub const WORK_ITEM_NOTES_RETAINED: usize = 200;

/// The note text without a leading RFC 3339 timestamp, so repeats of one
/// message written at different times compare equal.
fn note_message(note: &str) -> &str {
    match note.split_once(' ') {
        Some((stamp, rest)) if DateTime::parse_from_rfc3339(stamp).is_ok() => rest,
        _ => note,
    }
}

/// Bound a note history for storage: each distinct message keeps only its
/// newest copy (in its original position), then only the newest
/// [`WORK_ITEM_NOTES_RETAINED`] notes are kept. Idempotent.
pub fn compact_work_item_notes(notes: &[String]) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut newest_first = Vec::new();
    for note in notes.iter().rev() {
        if newest_first.len() == WORK_ITEM_NOTES_RETAINED {
            break;
        }
        if seen.insert(note_message(note)) {
            newest_first.push(note.clone());
        }
    }
    newest_first.reverse();
    newest_first
}

impl WorkItem {
    pub fn from_new(input: NewWorkItem) -> Self {
        let now = now_utc();
        let delivery_stage = input.delivery_stage.unwrap_or_default();
        let validated_stages = unique_delivery_stages(input.validated_stages);
        let rollout_strategy = input
            .rollout_strategy
            .unwrap_or_else(|| RolloutStrategy::default_for_stage(delivery_stage));
        Self {
            id: Uuid::new_v4(),
            dedupe_key: input
                .dedupe_key
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            title: input.title,
            summary: input.summary,
            target_service: input.target_service,
            delivery_stage,
            validated_stages,
            rollout_strategy,
            status: input.status.unwrap_or_default(),
            priority: input.priority.unwrap_or(50),
            progress_pct: input.progress_pct.unwrap_or(0).clamp(0, 100),
            admin_override: input.admin_override,
            execution_approved: input.execution_approved,
            verification_required: input.verification_required.unwrap_or(true),
            source: input.source.unwrap_or_else(|| "manual".to_string()),
            tags: unique_strings(input.tags),
            plan: input.plan,
            approval_metadata: json!({}),
            depends_on: unique_strings(input.depends_on),
            notes: Vec::new(),
            scheduled_for: input.scheduled_for,
            claimed_by: None,
            claim_expires_at: None,
            claim_token: None,
            started_at: None,
            finished_at: None,
            last_execution_id: None,
            last_policy: json!({}),
            created_at: now,
            updated_at: now,
            version: 0,
            concurrency_base: None,
        }
    }

    /// Record the current state as the version this copy was read at.
    /// Storage calls this on every read and after every successful write.
    pub fn capture_concurrency_base(&mut self) {
        let mut snapshot = self.clone();
        snapshot.concurrency_base = None;
        self.concurrency_base = Some(ConcurrencyBase(std::sync::Arc::new(snapshot)));
    }

    /// The stored state this copy was read at, if known.
    pub fn concurrency_base(&self) -> Option<&WorkItem> {
        self.concurrency_base.as_ref().map(|base| base.0.as_ref())
    }

    /// Three-way merge of a working copy (`local`) onto the current stored
    /// row (`fresh`), using `base` (the row `local` was read at) as the
    /// common ancestor.
    ///
    /// A field changed only by one side takes that side's value.  When both
    /// sides changed a field to different values:
    /// - control and scope fields (status, approval, override, stage,
    ///   rollout, schedule, title, plan keys, ...) keep `fresh`, so an admin
    ///   hold, abort or de-approval that committed first is never undone by a
    ///   stale copy;
    /// - execution evidence (progress, start/finish times, last execution
    ///   and policy) keeps `local`, because only the executor writes it;
    /// - validated stages and notes combine both sides' additions.
    ///
    /// The result carries `fresh`'s version and has `fresh` as its base, so
    /// it can be written conditionally against the current row.
    pub fn merge_concurrent_update(
        base: &WorkItem,
        fresh: &WorkItem,
        local: &WorkItem,
    ) -> WorkItem {
        fn pick<T: PartialEq + Clone>(base: &T, fresh: &T, local: &T, local_wins: bool) -> T {
            if local == base || local == fresh {
                fresh.clone()
            } else if fresh == base || local_wins {
                local.clone()
            } else {
                fresh.clone()
            }
        }
        fn pick_json(base: &Value, fresh: &Value, local: &Value) -> Value {
            match (base, fresh, local) {
                (Value::Object(base), Value::Object(fresh), Value::Object(local)) => {
                    let keys = base
                        .keys()
                        .chain(fresh.keys())
                        .chain(local.keys())
                        .cloned()
                        .collect::<BTreeSet<_>>();
                    let mut merged = serde_json::Map::new();
                    for key in keys {
                        let value =
                            pick(&base.get(&key), &fresh.get(&key), &local.get(&key), false);
                        if let Some(value) = value {
                            merged.insert(key, value.clone());
                        }
                    }
                    Value::Object(merged)
                }
                _ => pick(base, fresh, local, false),
            }
        }

        let mut merged = fresh.clone();
        merged.dedupe_key = pick(
            &base.dedupe_key,
            &fresh.dedupe_key,
            &local.dedupe_key,
            false,
        );
        merged.title = pick(&base.title, &fresh.title, &local.title, false);
        merged.summary = pick(&base.summary, &fresh.summary, &local.summary, false);
        merged.target_service = pick(
            &base.target_service,
            &fresh.target_service,
            &local.target_service,
            false,
        );
        merged.delivery_stage = pick(
            &base.delivery_stage,
            &fresh.delivery_stage,
            &local.delivery_stage,
            false,
        );
        merged.rollout_strategy = pick(
            &base.rollout_strategy,
            &fresh.rollout_strategy,
            &local.rollout_strategy,
            false,
        );
        merged.status = pick(&base.status, &fresh.status, &local.status, false);
        merged.priority = pick(&base.priority, &fresh.priority, &local.priority, false);
        merged.admin_override = pick(
            &base.admin_override,
            &fresh.admin_override,
            &local.admin_override,
            false,
        );
        merged.execution_approved = pick(
            &base.execution_approved,
            &fresh.execution_approved,
            &local.execution_approved,
            false,
        );
        merged.verification_required = pick(
            &base.verification_required,
            &fresh.verification_required,
            &local.verification_required,
            false,
        );
        merged.source = pick(&base.source, &fresh.source, &local.source, false);
        merged.tags = pick(&base.tags, &fresh.tags, &local.tags, false);
        merged.plan = pick_json(&base.plan, &fresh.plan, &local.plan);
        merged.approval_metadata = pick_json(
            &base.approval_metadata,
            &fresh.approval_metadata,
            &local.approval_metadata,
        );
        merged.depends_on = pick(
            &base.depends_on,
            &fresh.depends_on,
            &local.depends_on,
            false,
        );
        merged.scheduled_for = pick(
            &base.scheduled_for,
            &fresh.scheduled_for,
            &local.scheduled_for,
            false,
        );
        merged.claimed_by = pick(
            &base.claimed_by,
            &fresh.claimed_by,
            &local.claimed_by,
            false,
        );
        merged.claim_expires_at = pick(
            &base.claim_expires_at,
            &fresh.claim_expires_at,
            &local.claim_expires_at,
            false,
        );
        merged.claim_token = pick(
            &base.claim_token,
            &fresh.claim_token,
            &local.claim_token,
            false,
        );
        merged.progress_pct = pick(
            &base.progress_pct,
            &fresh.progress_pct,
            &local.progress_pct,
            true,
        );
        merged.started_at = pick(&base.started_at, &fresh.started_at, &local.started_at, true);
        merged.finished_at = pick(
            &base.finished_at,
            &fresh.finished_at,
            &local.finished_at,
            true,
        );
        merged.last_execution_id = pick(
            &base.last_execution_id,
            &fresh.last_execution_id,
            &local.last_execution_id,
            true,
        );
        merged.last_policy = pick(
            &base.last_policy,
            &fresh.last_policy,
            &local.last_policy,
            true,
        );

        // Stages: apply local additions and removals to the fresh set.
        let added = local
            .validated_stages
            .iter()
            .filter(|stage| !base.validated_stages.contains(stage));
        let removed = base
            .validated_stages
            .iter()
            .filter(|stage| !local.validated_stages.contains(stage))
            .collect::<Vec<_>>();
        merged.validated_stages = unique_delivery_stages(
            fresh
                .validated_stages
                .iter()
                .chain(added)
                .filter(|stage| !removed.contains(stage))
                .copied()
                .collect(),
        );

        // Notes are append-only: keep the fresh history and append the notes
        // this copy added since its base.
        let local_additions: Vec<&String> = if local.notes.starts_with(&base.notes) {
            local.notes[base.notes.len()..].iter().collect()
        } else {
            local
                .notes
                .iter()
                .filter(|note| !base.notes.contains(note))
                .collect()
        };
        for note in local_additions {
            if !merged.notes.contains(note) {
                merged.notes.push(note.clone());
            }
        }

        merged.updated_at = fresh.updated_at.max(local.updated_at);
        merged.version = fresh.version;
        merged.concurrency_base = None;
        let mut snapshot = fresh.clone();
        snapshot.concurrency_base = None;
        merged.concurrency_base = Some(ConcurrencyBase(std::sync::Arc::new(snapshot)));
        merged
    }

    pub fn apply_patch(&mut self, patch: WorkItemPatch) {
        if let Some(title) = patch.title {
            self.title = title;
        }
        if let Some(summary) = patch.summary {
            self.summary = summary;
        }
        if let Some(target_service) = patch.target_service {
            self.target_service = Some(target_service);
        }
        if let Some(delivery_stage) = patch.delivery_stage {
            self.delivery_stage = delivery_stage;
        }
        if let Some(validated_stages) = patch.validated_stages {
            self.validated_stages = unique_delivery_stages(validated_stages);
            if self.progress_pct == 0 || self.progress_pct < self.pipeline_progress_pct() {
                self.progress_pct = self.pipeline_progress_pct();
            }
        }
        if let Some(rollout_strategy) = patch.rollout_strategy {
            self.rollout_strategy = rollout_strategy;
        }
        if let Some(status) = patch.status {
            self.status = status;
            match status {
                WorkStatus::InOperation if self.started_at.is_none() => {
                    self.started_at = Some(now_utc());
                    self.finished_at = None;
                }
                WorkStatus::Success | WorkStatus::Failure | WorkStatus::Aborted => {
                    if self.started_at.is_none() {
                        self.started_at = Some(now_utc());
                    }
                    self.finished_at = Some(now_utc());
                    if matches!(status, WorkStatus::Success) {
                        self.progress_pct = 100;
                    }
                }
                _ => {}
            }
        }
        if let Some(priority) = patch.priority {
            self.priority = priority;
        }
        if let Some(progress_pct) = patch.progress_pct {
            self.progress_pct = progress_pct.clamp(0, 100);
        }
        if let Some(admin_override) = patch.admin_override {
            self.admin_override = admin_override;
        }
        if let Some(execution_approved) = patch.execution_approved {
            self.execution_approved = execution_approved;
        }
        if let Some(verification_required) = patch.verification_required {
            self.verification_required = verification_required;
        }
        if let Some(tags) = patch.tags {
            self.tags = unique_strings(tags);
        }
        if let Some(plan) = patch.plan {
            self.plan = plan;
        }
        if let Some(depends_on) = patch.depends_on {
            self.depends_on = unique_strings(depends_on);
        }
        if patch.clear_schedule {
            self.scheduled_for = None;
        } else if let Some(scheduled_for) = patch.scheduled_for {
            self.scheduled_for = Some(scheduled_for);
        }
        if let Some(note) = patch
            .note
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
        {
            self.notes
                .push(format!("{} {}", now_utc().to_rfc3339(), note));
        }
        self.updated_at = now_utc();
    }

    pub fn touch_execution(&mut self, execution_id: Uuid, policy: Value) {
        self.last_execution_id = Some(execution_id);
        self.last_policy = policy;
        self.updated_at = now_utc();
    }

    pub fn clear_claim(&mut self) {
        self.claimed_by = None;
        self.claim_expires_at = None;
        self.claim_token = None;
        self.updated_at = now_utc();
    }

    pub fn stage_is_validated(&self, stage: DeliveryStage) -> bool {
        self.validated_stages.contains(&stage)
    }

    pub fn stage_prerequisite(&self) -> Option<DeliveryStage> {
        self.delivery_stage.previous()
    }

    pub fn mark_stage_validated(&mut self, stage: DeliveryStage) {
        let mut stages = self.validated_stages.clone();
        stages.push(stage);
        self.validated_stages = unique_delivery_stages(stages);
        self.progress_pct = self.pipeline_progress_pct();
        self.updated_at = now_utc();
    }

    pub fn pipeline_progress_pct(&self) -> i32 {
        let total = DeliveryStage::all().len().max(1) as f64;
        let completed = self.validated_stages.len() as f64;
        ((completed / total) * 100.0).round() as i32
    }

    pub fn matches_reference(&self, reference: &str) -> bool {
        let reference = reference.trim();
        !reference.is_empty()
            && (self.id.to_string() == reference
                || self
                    .dedupe_key
                    .as_deref()
                    .is_some_and(|value| value == reference))
    }
}

/// Lifecycle for a first-class research or education project.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ResearchProjectStatus {
    #[default]
    Proposed,
    Planning,
    Active,
    Review,
    Published,
    Paused,
    Blocked,
    Completed,
    Withdrawn,
}

impl ResearchProjectStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Proposed => "proposed",
            Self::Planning => "planning",
            Self::Active => "active",
            Self::Review => "review",
            Self::Published => "published",
            Self::Paused => "paused",
            Self::Blocked => "blocked",
            Self::Completed => "completed",
            Self::Withdrawn => "withdrawn",
        }
    }
}

/// Audience allowed to discover a project or an individual artifact.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ResearchVisibility {
    #[default]
    Private,
    Customer,
    Public,
}

impl ResearchVisibility {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Private => "private",
            Self::Customer => "customer",
            Self::Public => "public",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct ResearchReviewDecision {
    pub approved: bool,
    pub reviewer: Option<String>,
    pub reviewed_at: Option<DateTime<Utc>>,
    pub evidence_url: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct ResearchReviewGates {
    pub subject: ResearchReviewDecision,
    pub quality: ResearchReviewDecision,
    #[serde(default)]
    pub evidence: ResearchReviewDecision,
    pub privacy: ResearchReviewDecision,
    pub safety: ResearchReviewDecision,
    pub licensing: ResearchReviewDecision,
    pub accessibility: ResearchReviewDecision,
}

impl ResearchReviewGates {
    pub fn publication_ready(&self) -> bool {
        let decisions = [
            &self.subject,
            &self.quality,
            &self.evidence,
            &self.privacy,
            &self.safety,
            &self.licensing,
            &self.accessibility,
        ];
        let all_approved = decisions.iter().all(|decision| {
            decision.approved
                && decision
                    .reviewer
                    .as_deref()
                    .is_some_and(|reviewer| !reviewer.trim().is_empty())
                && decision.reviewed_at.is_some()
        });
        let subject_reviewer = self.subject.reviewer.as_deref().unwrap_or_default().trim();
        let quality_reviewer = self.quality.reviewer.as_deref().unwrap_or_default().trim();
        let evidence_reviewer = self.evidence.reviewer.as_deref().unwrap_or_default().trim();
        all_approved
            && !subject_reviewer.eq_ignore_ascii_case(quality_reviewer)
            && !subject_reviewer.eq_ignore_ascii_case(evidence_reviewer)
            && !quality_reviewer.eq_ignore_ascii_case(evidence_reviewer)
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ResearchArtifactAccess {
    #[default]
    Private,
    Customer,
    Public,
}

impl ResearchArtifactAccess {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Private => "private",
            Self::Customer => "customer",
            Self::Public => "public",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResearchArtifact {
    pub id: Uuid,
    pub title: String,
    pub media_type: String,
    pub url: String,
    pub access: ResearchArtifactAccess,
    pub license: Option<String>,
    pub sha256: Option<String>,
    pub provenance: String,
    pub reviewed: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResearchMilestone {
    pub id: Uuid,
    pub title: String,
    pub status: String,
    pub evidence_urls: Vec<String>,
    pub updated_at: DateTime<Utc>,
}

/// An online source used to support a factual claim in a research result.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResearchCitationSource {
    pub url: String,
    pub title: String,
    /// Publisher identity used by reviewers to distinguish independent sources.
    pub publisher: String,
    pub accessed_at: DateTime<Utc>,
}

/// Claim-by-claim evidence ledger. Publication requires at least two distinct
/// publishers and two distinct HTTPS URLs for every recorded claim.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResearchFactEvidence {
    pub claim: String,
    pub citations: Vec<ResearchCitationSource>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct ResearchSandbox {
    pub status: String,
    pub deployment_id: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
    pub resource_manifest: Value,
    pub retained_data: Vec<String>,
    pub cleanup_verified_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResearchProject {
    pub id: Uuid,
    pub slug: String,
    pub title: String,
    pub summary: String,
    pub intent: String,
    pub domain: String,
    pub owner: String,
    pub status: ResearchProjectStatus,
    pub visibility: ResearchVisibility,
    pub progress_pct: i32,
    pub next_action: Option<String>,
    /// Decimal USDT strings avoid floating-point rounding in budget records.
    pub budget_limit_usdt: Option<String>,
    pub budget_spent_usdt: Option<String>,
    pub resource_limits: Value,
    pub milestones: Vec<ResearchMilestone>,
    pub evidence_urls: Vec<String>,
    #[serde(default)]
    pub fact_evidence: Vec<ResearchFactEvidence>,
    pub artifacts: Vec<ResearchArtifact>,
    pub review_gates: ResearchReviewGates,
    pub sandbox: ResearchSandbox,
    pub solver_work_item_ids: Vec<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub published_at: Option<DateTime<Utc>>,
}

impl ResearchProject {
    pub fn from_new(input: NewResearchProject, slug: String) -> Self {
        let now = now_utc();
        Self {
            id: Uuid::new_v4(),
            slug,
            title: input.title.trim().to_string(),
            summary: input.summary.trim().to_string(),
            intent: input.intent.trim().to_string(),
            domain: input.domain.trim().to_ascii_lowercase(),
            owner: input.owner.trim().to_string(),
            status: ResearchProjectStatus::Proposed,
            visibility: ResearchVisibility::Private,
            progress_pct: 0,
            next_action: Some(
                "Review the project brief and queue a Refiner research task.".to_string(),
            ),
            budget_limit_usdt: input.budget_limit_usdt,
            budget_spent_usdt: None,
            resource_limits: input.resource_limits,
            milestones: Vec::new(),
            evidence_urls: Vec::new(),
            fact_evidence: Vec::new(),
            artifacts: Vec::new(),
            review_gates: ResearchReviewGates::default(),
            sandbox: ResearchSandbox {
                status: "not_requested".to_string(),
                ..ResearchSandbox::default()
            },
            solver_work_item_ids: Vec::new(),
            created_at: now,
            updated_at: now,
            published_at: None,
        }
    }

    pub fn public_page_ready(&self) -> bool {
        let public_artifacts = self
            .artifacts
            .iter()
            .filter(|artifact| artifact.access == ResearchArtifactAccess::Public)
            .collect::<Vec<_>>();
        self.status == ResearchProjectStatus::Published
            && self.visibility == ResearchVisibility::Public
            && self.review_gates.publication_ready()
            && self.fact_evidence_ready()
            && !public_artifacts.is_empty()
            && public_artifacts.iter().all(|artifact| {
                artifact.reviewed
                    && artifact
                        .license
                        .as_deref()
                        .is_some_and(|license| !license.trim().is_empty())
                    && is_public_https_url(&artifact.url)
            })
    }

    pub fn fact_evidence_ready(&self) -> bool {
        !self.fact_evidence.is_empty()
            && self.fact_evidence.iter().all(|fact| {
                if fact.claim.trim().is_empty() || fact.citations.len() < 2 {
                    return false;
                }
                let mut publishers = BTreeSet::new();
                let mut urls = BTreeSet::new();
                fact.citations.iter().all(|citation| {
                    let publisher = citation.publisher.trim().to_ascii_lowercase();
                    let url = citation.url.trim().to_ascii_lowercase();
                    !publisher.is_empty()
                        && !citation.title.trim().is_empty()
                        && is_online_citation_url(&citation.url)
                        && publishers.insert(publisher)
                        && urls.insert(url)
                })
            })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PublicResearchProject {
    pub slug: String,
    pub title: String,
    pub summary: String,
    pub domain: String,
    pub artifacts: Vec<ResearchArtifact>,
    pub fact_evidence: Vec<ResearchFactEvidence>,
    pub published_at: Option<DateTime<Utc>>,
}

impl From<&ResearchProject> for PublicResearchProject {
    fn from(project: &ResearchProject) -> Self {
        Self {
            slug: project.slug.clone(),
            title: project.title.clone(),
            summary: project.summary.clone(),
            domain: project.domain.clone(),
            artifacts: project
                .artifacts
                .iter()
                .filter(|artifact| {
                    artifact.access == ResearchArtifactAccess::Public
                        && artifact.reviewed
                        && artifact
                            .license
                            .as_deref()
                            .is_some_and(|license| !license.trim().is_empty())
                        && is_public_https_url(&artifact.url)
                })
                .cloned()
                .collect(),
            fact_evidence: project.fact_evidence.clone(),
            published_at: project.published_at,
        }
    }
}

fn is_public_https_url(value: &str) -> bool {
    reqwest::Url::parse(value).is_ok_and(|url| {
        url.scheme() == "https"
            && url.host_str().is_some_and(|host| !host.is_empty())
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
    })
}

fn is_online_citation_url(value: &str) -> bool {
    reqwest::Url::parse(value).is_ok_and(|url| {
        url.scheme() == "https"
            && url.host_str().is_some_and(|host| !host.is_empty())
            && url.username().is_empty()
            && url.password().is_none()
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NewResearchProject {
    pub title: String,
    pub summary: String,
    pub intent: String,
    pub domain: String,
    pub owner: String,
    pub budget_limit_usdt: Option<String>,
    #[serde(default)]
    pub resource_limits: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct ResearchProjectPatch {
    pub summary: Option<String>,
    pub intent: Option<String>,
    pub owner: Option<String>,
    pub status: Option<ResearchProjectStatus>,
    pub visibility: Option<ResearchVisibility>,
    pub progress_pct: Option<i32>,
    pub next_action: Option<String>,
    pub budget_limit_usdt: Option<String>,
    pub budget_spent_usdt: Option<String>,
    pub resource_limits: Option<Value>,
    pub milestones: Option<Vec<ResearchMilestone>>,
    pub evidence_urls: Option<Vec<String>>,
    pub fact_evidence: Option<Vec<ResearchFactEvidence>>,
    pub artifacts: Option<Vec<ResearchArtifact>>,
    pub review_gates: Option<ResearchReviewGates>,
    pub sandbox: Option<ResearchSandbox>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ServiceSnapshot {
    pub service_key: String,
    pub display_name: String,
    pub kind: String,
    pub role_name: String,
    pub playbooks: Vec<String>,
    pub host_targets: Vec<String>,
    pub hosts: Vec<String>,
    pub namespace: Option<String>,
    pub service_name: Option<String>,
    pub deployment_environment: Option<DeliveryStage>,
    pub internal_url: Option<String>,
    pub public_url: Option<String>,
    pub repo_path: Option<String>,
    pub repo_url: Option<String>,
    pub repo_branch: Option<String>,
    pub health: ServiceHealth,
    pub capabilities: Vec<String>,
    pub dependencies: Vec<String>,
    pub storage_paths: Vec<String>,
    pub raw_defaults: Value,
    pub probe: Value,
    pub discovered_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepositorySnapshot {
    pub repo_key: String,
    pub name: String,
    pub owner: Option<String>,
    pub repo_url: Option<String>,
    pub local_path: Option<String>,
    pub default_branch: Option<String>,
    pub current_branch: Option<String>,
    pub language: Option<String>,
    pub frameworks: Vec<String>,
    pub build_systems: Vec<String>,
    pub package_managers: Vec<String>,
    pub runtime_type: Option<String>,
    pub deployment_type: Option<String>,
    pub purpose: Option<String>,
    pub criticality: String,
    pub visibility: Option<String>,
    pub archived: bool,
    pub linked_services: Vec<String>,
    pub dependencies: Vec<String>,
    pub capabilities: Vec<String>,
    pub inventory_sources: Vec<String>,
    pub metadata: Value,
    pub discovered_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FindingRecord {
    pub id: Uuid,
    pub finding_key: String,
    pub title: String,
    pub summary: String,
    pub category: String,
    pub severity: FindingSeverity,
    pub status: FindingStatus,
    pub target_service: Option<String>,
    pub target_repository: Option<String>,
    pub source_run_id: Option<Uuid>,
    pub confidence_score: f64,
    pub tags: Vec<String>,
    pub details: Value,
    pub first_seen_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FindingEvidence {
    pub id: Uuid,
    pub finding_id: Uuid,
    pub evidence_type: String,
    pub source_kind: String,
    pub source_ref: String,
    pub summary: String,
    pub payload: Value,
    pub collected_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FindingProvenance {
    pub id: Uuid,
    pub finding_id: Uuid,
    pub stage: String,
    pub origin: String,
    pub component: String,
    pub detail: String,
    pub confidence_score: Option<f64>,
    pub payload: Value,
    pub recorded_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiscoveryRun {
    pub id: Uuid,
    pub status: RunStatus,
    pub services_count: usize,
    pub repositories_count: usize,
    pub issues: Vec<String>,
    pub topology: Value,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImprovementCycle {
    pub id: Uuid,
    pub status: RunStatus,
    pub summary: String,
    pub source_services: Vec<String>,
    pub recommendations: Vec<Value>,
    pub gail_response: Option<Value>,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TopologyEdge {
    pub from: String,
    pub to: String,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TopologyGraph {
    pub services: Vec<ServiceSnapshot>,
    pub edges: Vec<TopologyEdge>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DashboardSummary {
    pub generated_at: DateTime<Utc>,
    pub services_total: usize,
    pub repositories_total: usize,
    pub findings_total: usize,
    pub findings_by_severity: BTreeMap<String, usize>,
    pub services_healthy: usize,
    pub services_degraded: usize,
    pub services_unreachable: usize,
    pub work_items_total: usize,
    pub work_by_status: BTreeMap<String, usize>,
    pub delivery_stage_totals: BTreeMap<String, usize>,
    pub rollout_strategy_totals: BTreeMap<String, usize>,
    pub external_reference_totals: BTreeMap<String, usize>,
    pub cycles_total: usize,
    pub executions_total: usize,
    pub executions_running: usize,
    pub approvals_waiting: usize,
    pub dora_metrics: DoraMetricsSummary,
    pub latest_discovery: Option<DiscoveryRun>,
    pub latest_cycle: Option<ImprovementCycle>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProbeResult {
    pub endpoint: Option<String>,
    pub summary: String,
    pub metrics: Value,
    pub health: ServiceHealth,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PolicyEvaluation {
    pub verdict: PolicyVerdict,
    pub risk_level: String,
    pub delivery_stage: DeliveryStage,
    pub validated_stages: Vec<DeliveryStage>,
    pub required_previous_stage: Option<DeliveryStage>,
    pub rollout_strategy: RolloutStrategy,
    pub protected_targets: Vec<String>,
    /// Targets that require the non-bypassable safety transaction.  This is
    /// broader than the configured protected-service list: an existing repo
    /// owned by the configured GitHub organisation is sensitive even when its
    /// service snapshot was discovered under a different name.
    pub sensitive_targets: Vec<String>,
    pub external_repos: Vec<String>,
    pub required_verifications: Vec<String>,
    pub reasons: Vec<String>,
    pub generated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkExecution {
    pub id: Uuid,
    pub work_item_id: Uuid,
    pub target_service: Option<String>,
    pub delivery_stage: DeliveryStage,
    pub rollout_strategy: RolloutStrategy,
    pub status: ExecutionStatus,
    pub refiner_job_id: Option<String>,
    pub policy: Value,
    pub request_payload: Value,
    pub latest_payload: Value,
    pub verification: Value,
    pub error: Option<String>,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

impl WorkExecution {
    pub fn new(
        work_item_id: Uuid,
        target_service: Option<String>,
        delivery_stage: DeliveryStage,
        rollout_strategy: RolloutStrategy,
    ) -> Self {
        let now = now_utc();
        Self {
            id: Uuid::new_v4(),
            work_item_id,
            target_service,
            delivery_stage,
            rollout_strategy,
            status: ExecutionStatus::Pending,
            refiner_job_id: None,
            policy: json!({}),
            request_payload: json!({}),
            latest_payload: json!({}),
            verification: json!({}),
            error: None,
            started_at: now,
            updated_at: now,
            finished_at: None,
        }
    }

    /// The run ended without an error and without proof.  It is stored as
    /// `blocked`, so that an older version reads a run that has ended.
    pub fn is_not_proven(&self) -> bool {
        self.status == ExecutionStatus::Blocked
            && self
                .verification
                .get("not_proven")
                .is_some_and(serde_json::Value::is_string)
    }

    pub fn mark_status(&mut self, status: ExecutionStatus) {
        self.status = status;
        self.updated_at = now_utc();
        if status.is_terminal() {
            self.finished_at = Some(self.updated_at);
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkItemTraceability {
    pub work_item: WorkItem,
    pub finding: Option<FindingRecord>,
    pub target_service: Option<ServiceSnapshot>,
    pub target_repository: Option<RepositorySnapshot>,
    pub evidence: Vec<FindingEvidence>,
    pub provenance: Vec<FindingProvenance>,
    pub links: Vec<TraceabilityLink>,
    pub executions: Vec<WorkExecution>,
    pub latest_execution: Option<WorkExecution>,
    pub latest_verification: Value,
    pub independent_validation: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceabilityGraphNode {
    pub id: String,
    pub kind: String,
    pub label: String,
    pub summary: Option<String>,
    pub status: Option<String>,
    pub metadata: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceabilityGraphEdge {
    pub from: String,
    pub to: String,
    pub relationship: String,
    pub metadata: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceabilityGraph {
    pub generated_at: DateTime<Utc>,
    pub node_totals: BTreeMap<String, usize>,
    pub relationship_totals: BTreeMap<String, usize>,
    pub nodes: Vec<TraceabilityGraphNode>,
    pub edges: Vec<TraceabilityGraphEdge>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NewTraceabilityLink {
    pub execution_id: Option<Uuid>,
    pub finding_key: Option<String>,
    pub system: String,
    pub reference_type: String,
    pub reference_key: String,
    pub title: Option<String>,
    pub status: Option<String>,
    pub url: Option<String>,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JiraIssueLinkRequest {
    pub execution_id: Option<Uuid>,
    pub finding_key: Option<String>,
    pub issue_key: Option<String>,
    pub project_key: Option<String>,
    pub issue_type: Option<String>,
    pub reference_type: Option<String>,
    pub summary: Option<String>,
    pub description: Option<String>,
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub update_existing: bool,
    pub transition_name: Option<String>,
    #[serde(default)]
    pub fields: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConfluencePageLinkRequest {
    pub execution_id: Option<Uuid>,
    pub finding_key: Option<String>,
    pub page_id: Option<String>,
    pub space_key: Option<String>,
    pub title: Option<String>,
    pub body_storage: Option<String>,
    pub parent_page_id: Option<String>,
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub update_existing: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TraceabilitySyncRequest {
    #[serde(default)]
    pub systems: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceabilityLink {
    pub id: Uuid,
    pub link_key: String,
    pub work_item_id: Option<Uuid>,
    pub execution_id: Option<Uuid>,
    pub finding_key: Option<String>,
    pub system: String,
    pub reference_type: String,
    pub reference_key: String,
    pub title: Option<String>,
    pub status: Option<String>,
    pub url: Option<String>,
    pub metadata: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExternalLinkOperationResult {
    pub link: TraceabilityLink,
    pub upstream_action: String,
    pub upstream: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceabilitySyncResult {
    pub work_item_id: Option<Uuid>,
    pub requested_systems: Vec<String>,
    pub synced_systems: Vec<String>,
    pub unsupported_systems: Vec<String>,
    pub errors: Vec<String>,
    pub links: Vec<TraceabilityLink>,
}

impl TraceabilityLink {
    pub fn from_new(work_item_id: Option<Uuid>, input: NewTraceabilityLink) -> Self {
        let now = now_utc();
        let finding_key = input
            .finding_key
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let system = input.system.trim().to_string();
        let reference_type = input.reference_type.trim().to_string();
        let reference_key = input.reference_key.trim().to_string();
        Self {
            id: Uuid::new_v4(),
            link_key: traceability_link_key(
                work_item_id,
                input.execution_id,
                finding_key.as_deref(),
                &system,
                &reference_type,
                &reference_key,
            ),
            work_item_id,
            execution_id: input.execution_id,
            finding_key,
            system,
            reference_type,
            reference_key,
            title: input
                .title
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            status: input
                .status
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            url: input
                .url
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            metadata: input.metadata,
            created_at: now,
            updated_at: now,
        }
    }

    pub fn apply_update(&mut self, input: NewTraceabilityLink) {
        self.execution_id = input.execution_id;
        self.finding_key = input
            .finding_key
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        self.system = input.system.trim().to_string();
        self.reference_type = input.reference_type.trim().to_string();
        self.reference_key = input.reference_key.trim().to_string();
        self.title = input
            .title
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        self.status = input
            .status
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        self.url = input
            .url
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        self.metadata = input.metadata;
        self.link_key = traceability_link_key(
            self.work_item_id,
            self.execution_id,
            self.finding_key.as_deref(),
            &self.system,
            &self.reference_type,
            &self.reference_key,
        );
        self.updated_at = now_utc();
    }

    pub fn bucket(&self) -> String {
        format!("{}:{}", self.system, self.reference_type)
    }

    pub fn is_incident_signal(&self) -> bool {
        self.reference_type.eq_ignore_ascii_case("incident")
            && !reference_status_is_closed(self.status.as_deref())
    }

    pub fn is_bug_signal(&self) -> bool {
        self.reference_type.eq_ignore_ascii_case("bug")
            && !reference_status_is_closed(self.status.as_deref())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConductorEvent {
    pub id: Uuid,
    pub event_type: String,
    pub message: String,
    pub status: Option<String>,
    pub work_item_id: Option<Uuid>,
    pub execution_id: Option<Uuid>,
    pub refiner_job_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub payload: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MaintenanceObservation {
    pub chassis_id: String,
    pub observed_at: DateTime<Utc>,
    pub payload: Value,
}

impl ConductorEvent {
    pub fn new(event_type: impl Into<String>, message: impl Into<String>, payload: Value) -> Self {
        Self {
            id: Uuid::new_v4(),
            event_type: event_type.into(),
            message: message.into(),
            status: None,
            work_item_id: None,
            execution_id: None,
            refiner_job_id: None,
            created_at: now_utc(),
            payload,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ServiceMetricSample {
    pub id: Uuid,
    pub discovery_run_id: Uuid,
    pub service_key: String,
    pub metric_source: String,
    pub metrics: Value,
    pub sampled_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MetricTrend {
    pub metric_name: String,
    pub latest: f64,
    pub average: f64,
    pub slope: f64,
    pub direction: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ServiceTrendSummary {
    pub service_key: String,
    pub sample_count: usize,
    pub window_start: Option<DateTime<Utc>>,
    pub window_end: Option<DateTime<Utc>>,
    pub direction: String,
    pub headline: String,
    pub metrics: Vec<MetricTrend>,
    pub raw_latest: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PolicySummary {
    pub protected_services: Vec<String>,
    pub protected_repo_roots: Vec<String>,
    pub require_admin_approval: bool,
    pub require_verification: bool,
    pub require_refiner_strict_mode: bool,
    pub allow_external_repo_execution: bool,
    pub require_successful_github_actions_for_production: bool,
    pub github_actions_workflow_file: String,
    pub safety_enabled: bool,
    pub safety_health_check_window_seconds: u64,
    pub safety_max_rollback_attempts: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DoraMetricsSummary {
    pub window_days: i64,
    pub attempted_production_deployments: usize,
    pub successful_production_deployments: usize,
    pub deployment_frequency_per_day: f64,
    pub lead_time_hours_average: Option<f64>,
    pub lead_time_hours_median: Option<f64>,
    pub change_failure_rate_pct: f64,
    pub correlated_change_failure_rate_pct: f64,
    pub incident_linked_production_deployments: usize,
    pub bug_linked_production_deployments: usize,
    pub mean_time_to_restore_hours: Option<f64>,
}

pub fn traceability_link_key(
    work_item_id: Option<Uuid>,
    execution_id: Option<Uuid>,
    finding_key: Option<&str>,
    system: &str,
    reference_type: &str,
    reference_key: &str,
) -> String {
    format!(
        "{}|{}|{}|{}|{}|{}",
        work_item_id
            .map(|value| value.to_string())
            .unwrap_or_else(|| "-".to_string()),
        execution_id
            .map(|value| value.to_string())
            .unwrap_or_else(|| "-".to_string()),
        finding_key.unwrap_or("-").trim(),
        system.trim().to_ascii_lowercase(),
        reference_type.trim().to_ascii_lowercase(),
        reference_key.trim()
    )
}

fn reference_status_is_closed(status: Option<&str>) -> bool {
    status.is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "done" | "closed" | "resolved" | "cancelled" | "canceled" | "complete" | "completed"
        )
    })
}

pub fn unique_strings(values: Vec<String>) -> Vec<String> {
    let mut seen = BTreeSet::new();
    values
        .into_iter()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .filter(|value| seen.insert(value.clone()))
        .collect()
}

pub fn unique_delivery_stages(values: Vec<DeliveryStage>) -> Vec<DeliveryStage> {
    let mut seen = BTreeSet::new();
    values
        .into_iter()
        .filter(|stage| seen.insert(*stage))
        .collect()
}

pub fn topology_from_services(services: &[ServiceSnapshot]) -> TopologyGraph {
    let mut edges = Vec::new();
    for service in services {
        for dependency in &service.dependencies {
            edges.push(TopologyEdge {
                from: service.service_key.clone(),
                to: dependency.clone(),
                reason: "dependency".to_string(),
            });
        }
    }
    TopologyGraph {
        services: services.to_vec(),
        edges,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item() -> WorkItem {
        let mut item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("merge:fixture".to_string()),
            title: "Merge fixture".to_string(),
            summary: "Fixture".to_string(),
            target_service: Some("gail".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: Vec::new(),
            rollout_strategy: None,
            status: Some(WorkStatus::InOperation),
            priority: Some(50),
            progress_pct: Some(5),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: Vec::new(),
            plan: json!({"action": "fixture"}),
            depends_on: Vec::new(),
            source: Some("test".to_string()),
            scheduled_for: None,
        });
        item.notes.push("started".to_string());
        item.version = 4;
        item
    }

    #[test]
    fn merge_keeps_concurrent_control_changes_over_a_stale_copy() {
        let base = item();
        let mut fresh = base.clone();
        fresh.status = WorkStatus::OnHold;
        fresh.execution_approved = false;
        fresh.notes.push("admin hold".to_string());
        fresh.version = 5;

        let mut local = base.clone();
        local.status = WorkStatus::Planned;
        local.delivery_stage = DeliveryStage::Testing;
        local.validated_stages = vec![DeliveryStage::Development];
        local.progress_pct = 17;
        local.plan["release_candidate"] = json!({"commit": "abc"});
        local.notes.push("validated development".to_string());

        let merged = WorkItem::merge_concurrent_update(&base, &fresh, &local);
        assert_eq!(merged.status, WorkStatus::OnHold);
        assert!(!merged.execution_approved);
        assert_eq!(
            merged.delivery_stage,
            DeliveryStage::Testing,
            "only local changed it"
        );
        assert_eq!(merged.validated_stages, vec![DeliveryStage::Development]);
        assert_eq!(merged.progress_pct, 17);
        assert_eq!(merged.plan["release_candidate"], json!({"commit": "abc"}));
        assert_eq!(merged.plan["action"], json!("fixture"));
        assert_eq!(
            merged.notes,
            vec![
                "started".to_string(),
                "admin hold".to_string(),
                "validated development".to_string()
            ]
        );
        assert_eq!(merged.version, 5);
        assert_eq!(merged.concurrency_base().map(|base| base.version), Some(5));
    }

    #[test]
    fn merge_takes_local_changes_when_fresh_left_them_alone() {
        let base = item();
        let mut fresh = base.clone();
        fresh.title = "Refreshed by planner".to_string();
        fresh.version = 5;
        let mut local = base.clone();
        local.status = WorkStatus::Failure;
        local.finished_at = Some(now_utc());

        let merged = WorkItem::merge_concurrent_update(&base, &fresh, &local);
        assert_eq!(merged.title, "Refreshed by planner");
        assert_eq!(merged.status, WorkStatus::Failure);
        assert!(merged.finished_at.is_some());
    }

    #[test]
    fn merge_combines_validated_stage_additions_and_removals() {
        let mut base = item();
        base.validated_stages = vec![DeliveryStage::Development];
        let mut fresh = base.clone();
        fresh.validated_stages = vec![DeliveryStage::Development, DeliveryStage::Testing];
        let mut local = base.clone();
        local.validated_stages = vec![];
        let merged = WorkItem::merge_concurrent_update(&base, &fresh, &local);
        assert_eq!(merged.validated_stages, vec![DeliveryStage::Testing]);
    }

    #[test]
    fn version_and_base_are_not_part_of_the_snapshot_json_base() {
        let mut item = item();
        item.capture_concurrency_base();
        let value = serde_json::to_value(&item).expect("json");
        assert_eq!(value["version"], json!(4));
        assert!(value.get("concurrency_base").is_none());
        let decoded: WorkItem = serde_json::from_value(value).expect("decode");
        assert!(decoded.concurrency_base().is_none());
    }

    #[test]
    fn compacted_notes_keep_the_newest_copy_of_each_message() {
        let notes = vec![
            "2026-12-01T00:00:00+00:00 planner refreshed recommendation".to_string(),
            "started".to_string(),
            "2026-12-02T00:00:00+00:00 planner refreshed recommendation".to_string(),
            "automatic execution upgraded protected-target rollout from direct to canary"
                .to_string(),
            "automatic execution upgraded protected-target rollout from direct to canary"
                .to_string(),
            "2026-12-03T00:00:00.5Z execution failed: timed out".to_string(),
        ];
        let compacted = compact_work_item_notes(&notes);
        assert_eq!(
            compacted,
            vec![
                "started".to_string(),
                "2026-12-02T00:00:00+00:00 planner refreshed recommendation".to_string(),
                "automatic execution upgraded protected-target rollout from direct to canary"
                    .to_string(),
                "2026-12-03T00:00:00.5Z execution failed: timed out".to_string(),
            ]
        );
        assert_eq!(compact_work_item_notes(&compacted), compacted, "idempotent");
    }

    /// Only a real RFC 3339 timestamp is ignored when notes are compared:
    /// messages that differ only in their first word stay distinct.
    #[test]
    fn only_a_real_timestamp_is_ignored_when_notes_are_compared() {
        let notes = vec![
            "planner reopened the item".to_string(),
            "admin reopened the item".to_string(),
            "2026-12-01 reopened the item".to_string(),
            "2026-12-01T00:00:00Z reopened the item".to_string(),
            "2026-12-02T00:00:00+01:00 reopened the item".to_string(),
        ];
        assert_eq!(
            compact_work_item_notes(&notes),
            vec![
                "planner reopened the item".to_string(),
                "admin reopened the item".to_string(),
                "2026-12-01 reopened the item".to_string(),
                "2026-12-02T00:00:00+01:00 reopened the item".to_string(),
            ]
        );
    }

    #[test]
    fn compacted_notes_are_bounded_to_the_newest() {
        let notes = (0..WORK_ITEM_NOTES_RETAINED + 50)
            .map(|index| format!("2026-12-01T00:00:00+00:00 note {index}"))
            .collect::<Vec<_>>();
        let compacted = compact_work_item_notes(&notes);
        assert_eq!(compacted.len(), WORK_ITEM_NOTES_RETAINED);
        assert_eq!(compacted.first(), notes.get(50));
        assert_eq!(compacted.last(), notes.last());
    }
}
