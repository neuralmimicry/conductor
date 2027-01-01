//! The challenge ledger.
//!
//! A challenge is one adversarial check of a claim: "executing this work item
//! is worth it", "this Refiner job's change is correct", "this release
//! improved the service".  The challenger records a verdict (`refuted`,
//! `upheld` or `inconclusive`) and what the check cost.  Whoever later
//! observes what really happened records the outcome (`bad`, `good` or
//! `confounded`).  Conductor fills outcomes itself for the work items and
//! Refiner jobs it dispatched.
//!
//! Scores come only from challenges with an outcome, and never from an
//! outcome the challenger recorded about its own challenge.  A challenger
//! earns the right to block only when the lower confidence bound of its
//! precision beats both the base rate of bad outcomes and `1 - t*`; it is
//! retired when the upper bound falls below the base rate; otherwise it is
//! advisory.

use std::collections::BTreeMap;

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    failure_cause::{FailureCause, classify},
    models::{ExecutionStatus, WorkExecution, now_utc},
    repository::ConductorRepository,
};

/// A task of an agent run, as `<run_id>/<task_id>`.
pub const AGENT_TASK_SUBJECT: &str = "agent_task";

/// What a challenge may be about.
pub const SUBJECT_KINDS: &[&str] = &[
    "finding",
    "work_item",
    "execution",
    "refiner_job",
    "release",
    "dataset_manifest",
    "model_snapshot",
    "trading_gate",
    "sim_run",
    "advisory",
    "research_snapshot",
    "pull_request",
    AGENT_TASK_SUBJECT,
];

/// Cost fields a challenger may report.  All but `host` are non-negative
/// numbers.
pub const COST_FIELDS: &[&str] = &[
    "cpu_s",
    "gpu_s",
    "llm_prompt_tokens",
    "llm_output_tokens",
    "wall_s",
    "host",
];

/// Where Conductor's own outcome observations come from.
pub const CONDUCTOR_OUTCOME_SOURCE: &str = "conductor.execution_outcome";

/// The approval decision, recorded as a challenge of "executing this work
/// item is worth it".
pub const APPROVAL_CHALLENGER: &str = "conductor.approval";

/// `recorded_by` of the challenges Conductor records itself.  API callers
/// are recorded as their authenticated identity, never as this.
pub const CONDUCTOR_RECORDER: &str = "conductor";

/// Challenger ids reserved for Conductor's own decisions.
pub fn is_reserved_challenger(challenger_id: &str) -> bool {
    let id = challenger_id.trim().to_ascii_lowercase();
    id == "conductor" || id.starts_with("conductor.")
}

/// The approval rule's threshold `t* = C_FA / (C_FA + V * C_FR)` until the
/// daily analysis fits its terms: equal costs and V = 1.
pub const BOOTSTRAP_THRESHOLD: f64 = 0.5;
pub const BOOTSTRAP_THRESHOLD_SOURCE: &str = "bootstrap: equal costs, V = 1 (not fitted)";

const MAX_SUBJECT_REF: usize = 512;
const MAX_IDENTIFIER: usize = 128;
const MAX_CLAIM: usize = 4_000;
const MAX_DETAIL: usize = 4_000;
const MAX_EVIDENCE_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// The challenger found the claim false: the subject is bad.
    Refuted,
    /// The challenger checked the claim and found it true.
    Upheld,
    Inconclusive,
}

impl Verdict {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Refuted => "refuted",
            Self::Upheld => "upheld",
            Self::Inconclusive => "inconclusive",
        }
    }

    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "refuted" => Some(Self::Refuted),
            "upheld" => Some(Self::Upheld),
            "inconclusive" => Some(Self::Inconclusive),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// What the claim asserted turned out false (the work failed, the
    /// release regressed).
    Bad,
    Good,
    /// Something outside the subject decided the result (an outage, a lost
    /// execution): no evidence either way.
    Confounded,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Bad => "bad",
            Self::Good => "good",
            Self::Confounded => "confounded",
        }
    }

    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "bad" => Some(Self::Bad),
            "good" => Some(Self::Good),
            "confounded" => Some(Self::Confounded),
            _ => None,
        }
    }
}

/// A challenge as submitted.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewChallenge {
    /// Client-chosen identity for idempotent retries.
    #[serde(default)]
    pub id: Option<Uuid>,
    pub subject_kind: String,
    pub subject_ref: String,
    pub challenger_id: String,
    #[serde(default)]
    pub challenger_version: String,
    pub claim: String,
    pub verdict: Verdict,
    #[serde(default)]
    pub evidence: Value,
    #[serde(default)]
    pub cost: Value,
    #[serde(default)]
    pub created_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Challenge {
    pub id: Uuid,
    pub subject_kind: String,
    pub subject_ref: String,
    pub challenger_id: String,
    pub challenger_version: String,
    pub claim: String,
    pub verdict: Verdict,
    pub evidence: Value,
    pub cost: Value,
    pub body_sha256: String,
    pub recorded_by: String,
    pub created_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
    pub outcome: Option<Outcome>,
    pub outcome_detail: Option<String>,
    pub outcome_source: Option<String>,
    pub outcome_at: Option<DateTime<Utc>>,
    pub outcome_recorded_by: Option<String>,
}

/// An outcome as submitted.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutcomeUpdate {
    pub outcome: Outcome,
    #[serde(default)]
    pub outcome_detail: Option<String>,
    pub outcome_source: String,
    #[serde(default)]
    pub outcome_at: Option<DateTime<Utc>>,
    /// Replace an outcome already recorded.  Needs `conductor:control`.
    #[serde(default)]
    pub overwrite: bool,
}

/// Result of an insert.
#[derive(Clone, Debug, PartialEq)]
pub enum ChallengeInsert {
    Inserted(Challenge),
    /// The same body was recorded before under this id.
    Duplicate(Challenge),
    /// A different body was recorded under this id.
    Conflict(Challenge),
}

/// Result of an outcome write.
#[derive(Clone, Debug, PartialEq)]
pub enum OutcomeWrite {
    Written(Challenge),
    /// An outcome is already recorded and `overwrite` was not set.
    AlreadySet(Challenge),
    NotFound,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct ChallengeFilter {
    pub subject_kind: Option<String>,
    pub subject_ref: Option<String>,
    pub challenger_id: Option<String>,
    pub since: Option<DateTime<Utc>>,
    /// Only challenges without an outcome.
    #[serde(default)]
    pub open: bool,
    pub limit: Option<usize>,
}

impl ChallengeFilter {
    pub const DEFAULT_LIMIT: usize = 200;
    pub const MAX_LIMIT: usize = 5_000;

    pub fn limit(&self) -> usize {
        self.limit
            .unwrap_or(Self::DEFAULT_LIMIT)
            .clamp(1, Self::MAX_LIMIT)
    }

    pub fn matches(&self, challenge: &Challenge) -> bool {
        self.subject_kind
            .as_deref()
            .is_none_or(|kind| challenge.subject_kind == kind)
            && self
                .subject_ref
                .as_deref()
                .is_none_or(|subject| challenge.subject_ref == subject)
            && self
                .challenger_id
                .as_deref()
                .is_none_or(|challenger| challenge.challenger_id == challenger)
            && self.since.is_none_or(|since| challenge.created_at >= since)
            && (!self.open || challenge.outcome.is_none())
    }
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_IDENTIFIER
        && value.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-' | ':' | '/')
        })
}

fn validate_cost(cost: &Value) -> std::result::Result<(), String> {
    let Some(fields) = cost.as_object() else {
        return if cost.is_null() {
            Ok(())
        } else {
            Err("cost must be an object".to_string())
        };
    };
    for (key, value) in fields {
        if !COST_FIELDS.contains(&key.as_str()) {
            return Err(format!(
                "cost field {key} is not one of {}",
                COST_FIELDS.join(", ")
            ));
        }
        let valid = if key == "host" {
            value
                .as_str()
                .is_some_and(|host| host.len() <= MAX_IDENTIFIER)
        } else {
            value
                .as_f64()
                .is_some_and(|number| number.is_finite() && number >= 0.0)
        };
        if !valid {
            return Err(format!("cost field {key} has an invalid value"));
        }
    }
    Ok(())
}

impl NewChallenge {
    pub fn validate(&self) -> std::result::Result<(), String> {
        if !SUBJECT_KINDS.contains(&self.subject_kind.as_str()) {
            return Err(format!(
                "subject_kind must be one of {}",
                SUBJECT_KINDS.join(", ")
            ));
        }
        let subject_ref = self.subject_ref.trim();
        if subject_ref.is_empty() || subject_ref.len() > MAX_SUBJECT_REF {
            return Err(format!(
                "subject_ref must be 1 to {MAX_SUBJECT_REF} characters"
            ));
        }
        if !valid_identifier(&self.challenger_id) {
            return Err(format!(
                "challenger_id must be 1 to {MAX_IDENTIFIER} characters of letters, digits and . _ - : /"
            ));
        }
        if self.challenger_version.len() > MAX_IDENTIFIER {
            return Err(format!(
                "challenger_version must be at most {MAX_IDENTIFIER} characters"
            ));
        }
        let claim = self.claim.trim();
        if claim.is_empty() || claim.len() > MAX_CLAIM {
            return Err(format!("claim must be 1 to {MAX_CLAIM} characters"));
        }
        if !(self.evidence.is_null() || self.evidence.is_object()) {
            return Err("evidence must be an object".to_string());
        }
        if self.evidence.to_string().len() > MAX_EVIDENCE_BYTES {
            return Err(format!(
                "evidence must be at most {MAX_EVIDENCE_BYTES} bytes"
            ));
        }
        validate_cost(&self.cost)
    }

    /// SHA-256 of the canonical body.  serde_json orders object keys, so the
    /// same content always hashes the same.
    pub fn body_sha256(&self) -> String {
        let body = json!({
            "subject_kind": self.subject_kind,
            "subject_ref": self.subject_ref.trim(),
            "challenger_id": self.challenger_id,
            "challenger_version": self.challenger_version,
            "claim": self.claim.trim(),
            "verdict": self.verdict.as_str(),
            "evidence": normalised_object(&self.evidence),
            "cost": normalised_object(&self.cost),
            "created_at": self.created_at.map(|at| at.to_rfc3339()),
        });
        format!("{:x}", Sha256::digest(body.to_string().as_bytes()))
    }

    /// The record to store, for a validated challenge.
    pub fn into_challenge(self, recorded_by: &str) -> Challenge {
        let now = now_utc();
        let body_sha256 = self.body_sha256();
        Challenge {
            id: self.id.unwrap_or_else(Uuid::new_v4),
            subject_ref: self.subject_ref.trim().to_string(),
            claim: self.claim.trim().to_string(),
            evidence: normalised_object(&self.evidence),
            cost: normalised_object(&self.cost),
            created_at: self.created_at.unwrap_or(now),
            subject_kind: self.subject_kind,
            challenger_id: self.challenger_id,
            challenger_version: self.challenger_version,
            verdict: self.verdict,
            body_sha256,
            recorded_by: recorded_by.to_string(),
            recorded_at: now,
            outcome: None,
            outcome_detail: None,
            outcome_source: None,
            outcome_at: None,
            outcome_recorded_by: None,
        }
    }
}

fn normalised_object(value: &Value) -> Value {
    if value.is_null() {
        Value::Object(Map::new())
    } else {
        value.clone()
    }
}

impl OutcomeUpdate {
    pub fn validate(&self) -> std::result::Result<(), String> {
        if !valid_identifier(&self.outcome_source) {
            return Err(format!(
                "outcome_source must be 1 to {MAX_IDENTIFIER} characters of letters, digits and . _ - : /"
            ));
        }
        if self
            .outcome_detail
            .as_deref()
            .is_some_and(|detail| detail.len() > MAX_DETAIL)
        {
            return Err(format!(
                "outcome_detail must be at most {MAX_DETAIL} characters"
            ));
        }
        Ok(())
    }
}

/// Apply an outcome to a challenge in memory (the storage layers enforce
/// write-once themselves).
pub fn apply_outcome(challenge: &mut Challenge, update: &OutcomeUpdate, recorded_by: &str) {
    challenge.outcome = Some(update.outcome);
    challenge.outcome_detail = update.outcome_detail.clone();
    challenge.outcome_source = Some(update.outcome_source.clone());
    challenge.outcome_at = Some(update.outcome_at.unwrap_or_else(now_utc));
    challenge.outcome_recorded_by = Some(recorded_by.to_string());
}

// ---------------------------------------------------------------------------
// Scores

/// Two-sided 95 % Wilson score interval for `successes` of `trials`.  The
/// 95 % level is the reporting convention, not a tuned value.
pub fn wilson_interval(successes: usize, trials: usize) -> Option<(f64, f64)> {
    if trials == 0 {
        return None;
    }
    const Z: f64 = 1.959_963_984_540_054;
    let n = trials as f64;
    let p = successes as f64 / n;
    let z2 = Z * Z;
    let centre = (p + z2 / (2.0 * n)) / (1.0 + z2 / n);
    let half = Z * (p * (1.0 - p) / n + z2 / (4.0 * n * n)).sqrt() / (1.0 + z2 / n);
    // The bounds are exactly 0 and 1 at the extremes; pin them there rather
    // than leave floating-point residue.
    let low = if successes == 0 {
        0.0
    } else {
        (centre - half).max(0.0)
    };
    let high = if successes == trials {
        1.0
    } else {
        (centre + half).min(1.0)
    };
    Some((low, high))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rights {
    Blocking,
    Advisory,
    Retired,
}

impl Rights {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Blocking => "blocking",
            Self::Advisory => "advisory",
            Self::Retired => "retired",
        }
    }

    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "blocking" => Some(Self::Blocking),
            "advisory" => Some(Self::Advisory),
            "retired" => Some(Self::Retired),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Interval {
    pub estimate: Option<f64>,
    pub low: Option<f64>,
    pub high: Option<f64>,
}

impl Interval {
    fn of(successes: usize, trials: usize) -> Self {
        let bounds = wilson_interval(successes, trials);
        Self {
            estimate: (trials > 0).then(|| successes as f64 / trials as f64),
            low: bounds.map(|(low, _)| low),
            high: bounds.map(|(_, high)| high),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ChallengerScore {
    pub challenger_id: String,
    pub challenges: usize,
    /// With an outcome of good or bad, not self-graded, and a verdict that
    /// predicts one (refuted or upheld).
    pub scored: usize,
    pub self_graded_excluded: usize,
    pub confounded: usize,
    pub awaiting_outcome: usize,
    pub inconclusive: usize,
    pub true_positives: usize,
    pub false_positives: usize,
    pub false_negatives: usize,
    pub true_negatives: usize,
    pub precision: Interval,
    pub recall: Interval,
    /// Share of scored subjects that turned out bad.
    pub base_rate: Interval,
    /// precision / base rate.
    pub lift: Option<f64>,
    /// Compute spent, summed over all of the challenger's challenges.
    pub cpu_s: f64,
    pub gpu_s: f64,
    pub wall_s: f64,
    pub llm_tokens: f64,
    /// Net value in units of the cost of one executed bad change:
    /// each catch is worth 1, each false alarm costs `(1 - t*) / t*`.
    pub net_value: f64,
    /// `net_value` per compute hour (CPU + GPU seconds, or wall seconds when
    /// neither is reported).
    pub net_value_per_compute_hour: Option<f64>,
    pub threshold: f64,
    pub threshold_source: String,
    pub rights: Rights,
    pub rights_reason: String,
}

fn cost_number(cost: &Value, field: &str) -> f64 {
    cost.get(field).and_then(Value::as_f64).unwrap_or(0.0)
}

/// Score each challenger from its challenges.  `threshold` is the approval
/// rule's t*.
pub fn score_challengers(
    challenges: &[Challenge],
    threshold: f64,
    threshold_source: &str,
) -> Vec<ChallengerScore> {
    let mut by_challenger: BTreeMap<&str, Vec<&Challenge>> = BTreeMap::new();
    for challenge in challenges {
        by_challenger
            .entry(challenge.challenger_id.as_str())
            .or_default()
            .push(challenge);
    }
    by_challenger
        .into_iter()
        .map(|(challenger, items)| score_one(challenger, &items, threshold, threshold_source))
        .collect()
}

fn score_one(
    challenger: &str,
    challenges: &[&Challenge],
    threshold: f64,
    threshold_source: &str,
) -> ChallengerScore {
    let (mut tp, mut fp, mut fn_, mut tn) = (0usize, 0usize, 0usize, 0usize);
    let (mut self_graded, mut confounded, mut awaiting, mut inconclusive) =
        (0usize, 0usize, 0usize, 0usize);
    let (mut cpu_s, mut gpu_s, mut wall_s, mut llm_tokens) = (0.0, 0.0, 0.0, 0.0);
    for challenge in challenges {
        cpu_s += cost_number(&challenge.cost, "cpu_s");
        gpu_s += cost_number(&challenge.cost, "gpu_s");
        wall_s += cost_number(&challenge.cost, "wall_s");
        llm_tokens += cost_number(&challenge.cost, "llm_prompt_tokens")
            + cost_number(&challenge.cost, "llm_output_tokens");
        let Some(outcome) = challenge.outcome else {
            awaiting += 1;
            continue;
        };
        if challenge.outcome_source.as_deref() == Some(challenge.challenger_id.as_str()) {
            self_graded += 1;
            continue;
        }
        match (challenge.verdict, outcome) {
            (_, Outcome::Confounded) => confounded += 1,
            (Verdict::Inconclusive, _) => inconclusive += 1,
            (Verdict::Refuted, Outcome::Bad) => tp += 1,
            (Verdict::Refuted, Outcome::Good) => fp += 1,
            (Verdict::Upheld, Outcome::Bad) => fn_ += 1,
            (Verdict::Upheld, Outcome::Good) => tn += 1,
        }
    }
    let scored = tp + fp + fn_ + tn;
    let precision = Interval::of(tp, tp + fp);
    let recall = Interval::of(tp, tp + fn_);
    let base_rate = Interval::of(tp + fn_, scored);
    let lift = match (precision.estimate, base_rate.estimate) {
        (Some(precision), Some(base)) if base > 0.0 => Some(precision / base),
        _ => None,
    };
    let false_alarm_cost = if threshold > 0.0 {
        (1.0 - threshold) / threshold
    } else {
        f64::INFINITY
    };
    let net_value = tp as f64 - fp as f64 * false_alarm_cost;
    let compute_hours = if cpu_s + gpu_s > 0.0 {
        (cpu_s + gpu_s) / 3_600.0
    } else {
        wall_s / 3_600.0
    };
    let (rights, rights_reason) = rights_for(&precision, &base_rate, threshold);
    ChallengerScore {
        challenger_id: challenger.to_string(),
        challenges: challenges.len(),
        scored,
        self_graded_excluded: self_graded,
        confounded,
        awaiting_outcome: awaiting,
        inconclusive,
        true_positives: tp,
        false_positives: fp,
        false_negatives: fn_,
        true_negatives: tn,
        precision,
        recall,
        base_rate,
        lift,
        cpu_s,
        gpu_s,
        wall_s,
        llm_tokens,
        net_value,
        net_value_per_compute_hour: (compute_hours > 0.0).then(|| net_value / compute_hours),
        threshold,
        threshold_source: threshold_source.to_string(),
        rights,
        rights_reason,
    }
}

/// Blocking when the precision's lower bound beats both the base rate and
/// `1 - t*` (a refutation must be more likely right than an approval would
/// need to be); retired when its upper bound is below the base rate (the
/// challenger is worse than refuting at random); advisory otherwise,
/// including while there is no evidence.
fn rights_for(precision: &Interval, base_rate: &Interval, threshold: f64) -> (Rights, String) {
    let (Some(low), Some(high), Some(base)) = (precision.low, precision.high, base_rate.estimate)
    else {
        return (
            Rights::Advisory,
            "no scored refutations yet: advisory until outcomes accumulate".to_string(),
        );
    };
    let bar = base.max(1.0 - threshold);
    if low > bar {
        (
            Rights::Blocking,
            format!(
                "precision lower bound {low:.3} exceeds max(base rate {base:.3}, 1 - t* {:.3})",
                1.0 - threshold
            ),
        )
    } else if high < base {
        (
            Rights::Retired,
            format!("precision upper bound {high:.3} is below the base rate {base:.3}"),
        )
    } else {
        (
            Rights::Advisory,
            format!(
                "precision interval [{low:.3}, {high:.3}] does not clear max(base rate {base:.3}, 1 - t* {:.3})",
                1.0 - threshold
            ),
        )
    }
}

// ---------------------------------------------------------------------------
// Conductor's own challenges and outcomes

/// Record an approval decision as a challenge of "executing this work item
/// is worth it".  Approvals are verdict `upheld`; a rejection is `refuted`.
/// The subject is the work item at the version that was decided, so a
/// later outcome is matched to the decision that preceded it.
pub async fn record_approval(
    repository: &dyn ConductorRepository,
    item: &crate::models::WorkItem,
    approver: &str,
    approved: bool,
    evidence: Value,
) -> Result<()> {
    let challenge = NewChallenge {
        id: None,
        subject_kind: "work_item".to_string(),
        subject_ref: item.id.to_string(),
        challenger_id: format!("{APPROVAL_CHALLENGER}.{approver}"),
        challenger_version: env!("CARGO_PKG_VERSION").to_string(),
        claim: format!("executing work item \"{}\" is worth it", item.title),
        verdict: if approved {
            Verdict::Upheld
        } else {
            Verdict::Refuted
        },
        evidence,
        cost: json!({}),
        created_at: None,
    };
    if let Err(reason) = challenge.validate() {
        tracing::warn!(%reason, item = %item.id, "approval challenge not recorded");
        return Ok(());
    }
    repository
        .insert_challenge(&challenge.into_challenge(CONDUCTOR_RECORDER))
        .await?;
    Ok(())
}

/// The executor's policy gate, recorded as a challenge of "executing this
/// work item is worth it" each time it decides a dispatch.
pub const POLICY_GATE_CHALLENGER: &str = "conductor.policy_gate";

pub async fn record_policy_gate(
    repository: &dyn ConductorRepository,
    item: &crate::models::WorkItem,
    allowed: bool,
    policy: &Value,
) -> Result<()> {
    let evidence = json!({
        "verdict": policy.get("verdict").cloned().unwrap_or(Value::Null),
        "risk_level": policy.get("risk_level").cloned().unwrap_or(Value::Null),
        "reasons": policy.get("reasons").cloned().unwrap_or(Value::Null),
        "delivery_stage": item.delivery_stage.as_str(),
    });
    let challenge = NewChallenge {
        id: None,
        subject_kind: "work_item".to_string(),
        subject_ref: item.id.to_string(),
        challenger_id: POLICY_GATE_CHALLENGER.to_string(),
        challenger_version: env!("CARGO_PKG_VERSION").to_string(),
        claim: format!("executing work item \"{}\" is worth it", item.title),
        verdict: if allowed {
            Verdict::Upheld
        } else {
            Verdict::Refuted
        },
        evidence,
        cost: json!({}),
        created_at: None,
    };
    if let Err(reason) = challenge.validate() {
        tracing::warn!(%reason, item = %item.id, "policy gate challenge not recorded");
        return Ok(());
    }
    repository
        .insert_challenge(&challenge.into_challenge(CONDUCTOR_RECORDER))
        .await?;
    Ok(())
}

/// The outcome an execution establishes for "this work is worth executing".
pub fn execution_outcome(execution: &WorkExecution) -> Option<(Outcome, String)> {
    match execution.status {
        ExecutionStatus::Success => Some((
            Outcome::Good,
            format!("execution {} succeeded", execution.id),
        )),
        ExecutionStatus::Failure => {
            let cause = classify(execution).unwrap_or(FailureCause::Unknown);
            let outcome = if cause.is_attributable() {
                Outcome::Bad
            } else {
                Outcome::Confounded
            };
            Some((
                outcome,
                format!(
                    "execution {} failed ({}): {}",
                    execution.id,
                    cause.as_str(),
                    execution
                        .error
                        .as_deref()
                        .unwrap_or("no error recorded")
                        .chars()
                        .take(500)
                        .collect::<String>()
                ),
            ))
        }
        _ => None,
    }
}

/// Fill outcomes Conductor can observe itself: work-item challenges from the
/// item's first execution to finish after the challenge, and Refiner-job
/// challenges from the execution that followed the job.  Returns how many
/// outcomes were written.
pub async fn fill_conductor_outcomes(repository: &dyn ConductorRepository) -> Result<usize> {
    let open = repository
        .list_challenges(&ChallengeFilter {
            open: true,
            limit: Some(ChallengeFilter::MAX_LIMIT),
            ..ChallengeFilter::default()
        })
        .await?;
    let mut written = 0usize;
    for challenge in open {
        let execution = match challenge.subject_kind.as_str() {
            "work_item" => {
                let Ok(item_id) = Uuid::parse_str(&challenge.subject_ref) else {
                    continue;
                };
                let mut executions = repository
                    .list_work_executions_for_item(item_id, 1_000)
                    .await?;
                // The first execution to finish after the decision.  The
                // policy gate decides inside an execution that started just
                // before it, so finish time, not start time, is compared.
                let finished = |execution: &WorkExecution| {
                    execution.finished_at.unwrap_or(execution.updated_at)
                };
                executions.retain(|execution| {
                    finished(execution) >= challenge.created_at
                        && execution_outcome(execution).is_some()
                });
                executions.sort_by_key(finished);
                executions.into_iter().next()
            }
            "refiner_job" => {
                repository
                    .find_work_execution_by_refiner_job(&challenge.subject_ref)
                    .await?
            }
            _ => None,
        };
        let Some(execution) = execution else {
            continue;
        };
        let Some((outcome, detail)) = execution_outcome(&execution) else {
            continue;
        };
        let update = OutcomeUpdate {
            outcome,
            outcome_detail: Some(detail),
            outcome_source: CONDUCTOR_OUTCOME_SOURCE.to_string(),
            outcome_at: execution.finished_at.or(Some(execution.updated_at)),
            overwrite: false,
        };
        if matches!(
            repository
                .record_challenge_outcome(challenge.id, &update, CONDUCTOR_RECORDER)
                .await?,
            OutcomeWrite::Written(_)
        ) {
            written += 1;
        }
    }
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory::MemoryRepository;

    fn new_challenge() -> NewChallenge {
        NewChallenge {
            id: Some(Uuid::new_v4()),
            subject_kind: "refiner_job".to_string(),
            subject_ref: "job-1".to_string(),
            challenger_id: "refiner.verifier".to_string(),
            challenger_version: "0.1.9005".to_string(),
            claim: "the produced change is correct".to_string(),
            verdict: Verdict::Refuted,
            evidence: json!({"failing_test": "storage::postgres"}),
            cost: json!({"cpu_s": 12.5, "wall_s": 30, "host": "runner"}),
            created_at: None,
        }
    }

    #[test]
    fn validation_rejects_unknown_kinds_costs_and_identifiers() {
        assert!(new_challenge().validate().is_ok());
        let mut challenge = new_challenge();
        challenge.subject_kind = "anything".to_string();
        assert!(challenge.validate().is_err());
        let mut challenge = new_challenge();
        challenge.cost = json!({"dollars": 3});
        assert!(challenge.validate().is_err());
        let mut challenge = new_challenge();
        challenge.cost = json!({"cpu_s": -1});
        assert!(challenge.validate().is_err());
        let mut challenge = new_challenge();
        challenge.challenger_id = "has space".to_string();
        assert!(challenge.validate().is_err());
        let mut challenge = new_challenge();
        challenge.evidence = json!([1, 2]);
        assert!(challenge.validate().is_err());
        let mut challenge = new_challenge();
        challenge.subject_kind = "pull_request".to_string();
        challenge.subject_ref = "neuralmimicry/conductor#47@abc".to_string();
        assert!(challenge.validate().is_ok());
    }

    #[test]
    fn body_hash_ignores_key_order_but_not_content() {
        let left = new_challenge();
        let mut right = left.clone();
        right.cost = json!({"host": "runner", "wall_s": 30, "cpu_s": 12.5});
        assert_eq!(left.body_sha256(), right.body_sha256());
        right.verdict = Verdict::Upheld;
        assert_ne!(left.body_sha256(), right.body_sha256());
    }

    #[test]
    fn wilson_interval_matches_reference_values() {
        // 8 of 10 gives [0.490, 0.943].
        let (low, high) = wilson_interval(8, 10).expect("interval");
        assert!((low - 0.4902).abs() < 1e-3, "{low}");
        assert!((high - 0.9433).abs() < 1e-3, "{high}");
        assert_eq!(wilson_interval(0, 0), None);
        let (low, high) = wilson_interval(0, 3).expect("interval");
        assert_eq!(low, 0.0);
        assert!(high > 0.5 && high < 0.6, "{high}");
    }

    fn scored(verdict: Verdict, outcome: Outcome, source: &str) -> Challenge {
        let mut challenge = NewChallenge {
            verdict,
            ..new_challenge()
        }
        .into_challenge("test");
        apply_outcome(
            &mut challenge,
            &OutcomeUpdate {
                outcome,
                outcome_detail: None,
                outcome_source: source.to_string(),
                outcome_at: None,
                overwrite: false,
            },
            "test",
        );
        challenge
    }

    #[test]
    fn scores_exclude_self_grading_and_confounded_outcomes() {
        let mut challenges = Vec::new();
        for _ in 0..30 {
            challenges.push(scored(Verdict::Refuted, Outcome::Bad, "conductor"));
        }
        challenges.push(scored(Verdict::Refuted, Outcome::Good, "conductor"));
        for _ in 0..30 {
            challenges.push(scored(Verdict::Upheld, Outcome::Good, "conductor"));
        }
        challenges.push(scored(Verdict::Upheld, Outcome::Bad, "conductor"));
        // Neither counts.
        challenges.push(scored(Verdict::Refuted, Outcome::Bad, "refiner.verifier"));
        challenges.push(scored(Verdict::Refuted, Outcome::Confounded, "conductor"));

        let scores = score_challengers(&challenges, 0.5, "bootstrap");
        assert_eq!(scores.len(), 1);
        let score = &scores[0];
        assert_eq!(score.scored, 62);
        assert_eq!(score.self_graded_excluded, 1);
        assert_eq!(score.confounded, 1);
        assert_eq!((score.true_positives, score.false_positives), (30, 1));
        assert_eq!(score.rights, Rights::Blocking, "{}", score.rights_reason);
        assert!(score.lift.expect("lift") > 1.5);
        assert!((score.net_value - 29.0).abs() < 1e-9);
    }

    #[test]
    fn a_challenger_no_better_than_chance_is_retired_and_no_evidence_is_advisory() {
        let mut challenges = Vec::new();
        for _ in 0..40 {
            challenges.push(scored(Verdict::Refuted, Outcome::Good, "conductor"));
            challenges.push(scored(Verdict::Upheld, Outcome::Bad, "conductor"));
            challenges.push(scored(Verdict::Upheld, Outcome::Bad, "conductor"));
        }
        let scores = score_challengers(&challenges, 0.5, "bootstrap");
        assert_eq!(
            scores[0].rights,
            Rights::Retired,
            "{}",
            scores[0].rights_reason
        );

        let open = vec![new_challenge().into_challenge("test")];
        let scores = score_challengers(&open, 0.5, "bootstrap");
        assert_eq!(scores[0].rights, Rights::Advisory);
        assert_eq!(scores[0].awaiting_outcome, 1);
    }

    #[tokio::test]
    async fn inserts_are_idempotent_and_conflicts_are_detected() {
        let repository = MemoryRepository::new();
        let challenge = new_challenge();
        let first = repository
            .insert_challenge(&challenge.clone().into_challenge("a"))
            .await
            .expect("insert");
        assert!(matches!(first, ChallengeInsert::Inserted(_)));
        let again = repository
            .insert_challenge(&challenge.clone().into_challenge("a"))
            .await
            .expect("insert");
        assert!(matches!(again, ChallengeInsert::Duplicate(_)));
        let mut different = challenge.clone();
        different.claim = "something else".to_string();
        let conflict = repository
            .insert_challenge(&different.into_challenge("a"))
            .await
            .expect("insert");
        assert!(matches!(conflict, ChallengeInsert::Conflict(_)));
    }

    #[tokio::test]
    async fn outcomes_are_write_once_unless_overwritten() {
        let repository = MemoryRepository::new();
        let challenge = new_challenge().into_challenge("a");
        repository
            .insert_challenge(&challenge)
            .await
            .expect("insert");
        let mut update = OutcomeUpdate {
            outcome: Outcome::Bad,
            outcome_detail: None,
            outcome_source: "conductor".to_string(),
            outcome_at: None,
            overwrite: false,
        };
        assert!(matches!(
            repository
                .record_challenge_outcome(challenge.id, &update, "a")
                .await
                .expect("write"),
            OutcomeWrite::Written(_)
        ));
        update.outcome = Outcome::Good;
        assert!(matches!(
            repository
                .record_challenge_outcome(challenge.id, &update, "a")
                .await
                .expect("write"),
            OutcomeWrite::AlreadySet(_)
        ));
        update.overwrite = true;
        match repository
            .record_challenge_outcome(challenge.id, &update, "a")
            .await
            .expect("write")
        {
            OutcomeWrite::Written(stored) => assert_eq!(stored.outcome, Some(Outcome::Good)),
            other => panic!("expected overwrite, got {other:?}"),
        }
        assert_eq!(
            repository
                .record_challenge_outcome(Uuid::new_v4(), &update, "a")
                .await
                .expect("write"),
            OutcomeWrite::NotFound
        );
    }

    #[tokio::test]
    async fn conductor_fills_outcomes_from_executions() {
        let repository = MemoryRepository::new();
        let item = crate::models::WorkItem::from_new(crate::models::NewWorkItem {
            dedupe_key: Some("challenge:fill".to_string()),
            title: "Fill outcome".to_string(),
            summary: "Fixture".to_string(),
            target_service: None,
            delivery_stage: None,
            validated_stages: Vec::new(),
            rollout_strategy: None,
            status: None,
            priority: None,
            progress_pct: None,
            admin_override: false,
            execution_approved: true,
            verification_required: None,
            tags: Vec::new(),
            plan: json!({}),
            depends_on: Vec::new(),
            source: None,
            scheduled_for: None,
        });
        repository.upsert_work_item(&item).await.expect("item");
        record_approval(&repository, &item, "automatic", true, json!({}))
            .await
            .expect("approval");

        let mut refiner_challenge = new_challenge();
        refiner_challenge.subject_ref = "job-77".to_string();
        repository
            .insert_challenge(&refiner_challenge.into_challenge("refiner"))
            .await
            .expect("insert");

        // Nothing has run yet.
        assert_eq!(fill_conductor_outcomes(&repository).await.expect("fill"), 0);

        let mut execution = WorkExecution::new(
            item.id,
            None,
            crate::models::DeliveryStage::Development,
            crate::models::RolloutStrategy::Direct,
        );
        execution.refiner_job_id = Some("job-77".to_string());
        execution.error = Some("verification failed".to_string());
        execution.mark_status(ExecutionStatus::Failure);
        repository
            .upsert_work_execution(&execution)
            .await
            .expect("execution");

        assert_eq!(fill_conductor_outcomes(&repository).await.expect("fill"), 2);
        let all = repository
            .list_challenges(&ChallengeFilter::default())
            .await
            .expect("list");
        assert!(
            all.iter()
                .all(|challenge| challenge.outcome == Some(Outcome::Bad))
        );
        assert!(
            all.iter()
                .all(|challenge| challenge.outcome_source.as_deref()
                    == Some(CONDUCTOR_OUTCOME_SOURCE))
        );
        // Already filled: nothing more to write.
        assert_eq!(fill_conductor_outcomes(&repository).await.expect("fill"), 0);
    }
}
