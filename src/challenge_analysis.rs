//! Daily analysis of the challenge ledger.
//!
//! Each run that finds new outcomes:
//!
//! 1. scores every challenger and records a `challenger_scores` row, with
//!    the blocking rights the evidence supports and an event whenever those
//!    rights change;
//! 2. fits the terms of the approval threshold `t* = C_FA / (C_FA + V·C_FR)`
//!    from what really happened, each with its data window, sample size,
//!    estimate and interval, and records them in `decision_parameter_fits`;
//! 3. applies a new `t*` only when its interval excludes the value in
//!    force, and reverts an applied value when the realised net value per
//!    decision fell after it was applied.
//!
//! The terms, in execution-hours:
//!
//! - `C_FA`, the cost of approving work that fails: the hours a failed
//!   execution ran, for failures caused by the work (see
//!   [`crate::failure_cause`]).  Refiner and Gail token counts are recorded
//!   alongside but not converted, since there is no measured exchange rate.
//! - `V·C_FR`, the value lost by rejecting work that would have succeeded:
//!   the recurring cost a delivered fix avoids.  No finding yet has a
//!   recurring cost measured in execution-hours, so every class keeps its
//!   prior, the bootstrap `V·C_FR = C_FA` (V = 1, equal costs), labelled as
//!   such.  No mapping from service metrics to hours is invented.
//!
//! With the bootstrap value term, `t*` stays 0.5 whatever `C_FA` is; it
//! moves once a value term is measured.

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    challenges::{
        BOOTSTRAP_THRESHOLD, BOOTSTRAP_THRESHOLD_SOURCE, ChallengeFilter, ChallengerScore, Rights,
        score_challengers,
    },
    failure_cause::classify,
    models::{ExecutionStatus, WorkExecution, now_utc},
    repository::ConductorRepository,
};

pub const THRESHOLD_PARAMETER: &str = "approval.threshold";
pub const FALSE_APPROVAL_COST_PARAMETER: &str = "approval.false_approval_cost_hours";
pub const VALUE_PARAMETER: &str = "approval.value_of_delivery_hours";
/// V, the value of a delivered improvement relative to the cost of a
/// false approval: `V·C_FR / C_FA`.
pub const V_PARAMETER: &str = "approval.v";
pub const PARAMETERS: [&str; 4] = [
    THRESHOLD_PARAMETER,
    V_PARAMETER,
    FALSE_APPROVAL_COST_PARAMETER,
    VALUE_PARAMETER,
];

/// A query window, not a decision bound.
const EXECUTION_WINDOW: usize = 5_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FitSource {
    Bootstrap,
    Fit,
    Revert,
}

impl FitSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Bootstrap => "bootstrap",
            Self::Fit => "fit",
            Self::Revert => "revert",
        }
    }

    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "bootstrap" => Some(Self::Bootstrap),
            "fit" => Some(Self::Fit),
            "revert" => Some(Self::Revert),
            _ => None,
        }
    }
}

/// One fitted decision parameter, with its provenance.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ParameterFit {
    pub id: Uuid,
    pub parameter: String,
    pub fitted_at: DateTime<Utc>,
    pub source: FitSource,
    pub window_start: Option<DateTime<Utc>>,
    pub window_end: Option<DateTime<Utc>>,
    pub sample_size: i64,
    pub estimate: f64,
    pub interval_low: Option<f64>,
    pub interval_high: Option<f64>,
    /// Whether this row is the value in force from `fitted_at`.
    pub applied: bool,
    pub previous_value: Option<f64>,
    pub payload: Value,
}

/// One persisted score.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ScoreRecord {
    pub id: Uuid,
    pub computed_at: DateTime<Utc>,
    pub challenger_id: String,
    pub window_start: Option<DateTime<Utc>>,
    pub window_end: DateTime<Utc>,
    pub rights: Rights,
    pub previous_rights: Option<Rights>,
    pub payload: Value,
}

/// The threshold in force, with where it came from.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ThresholdInForce {
    pub value: f64,
    pub source: String,
    /// The fit that set it; `None` before the first analysis run.
    pub fit: Option<ParameterFit>,
}

/// The threshold in force: the newest applied fit, else the bootstrap.
pub async fn current_threshold(repository: &dyn ConductorRepository) -> Result<ThresholdInForce> {
    let fits = repository
        .list_parameter_fits(THRESHOLD_PARAMETER, 200)
        .await?;
    Ok(match fits.into_iter().find(|fit| fit.applied) {
        Some(fit) => ThresholdInForce {
            value: fit.estimate,
            source: if fit.source == FitSource::Bootstrap {
                BOOTSTRAP_THRESHOLD_SOURCE.to_string()
            } else {
                format!("{} at {}", fit.source.as_str(), fit.fitted_at.to_rfc3339())
            },
            fit: Some(fit),
        },
        None => ThresholdInForce {
            value: BOOTSTRAP_THRESHOLD,
            source: BOOTSTRAP_THRESHOLD_SOURCE.to_string(),
            fit: None,
        },
    })
}

/// Mean and a 95 % percentile-bootstrap interval of `samples`.  The
/// resampling is seeded from the data, so the same data give the same
/// interval.
pub fn mean_with_interval(samples: &[f64]) -> Option<(f64, f64, f64)> {
    if samples.is_empty() {
        return None;
    }
    let mean = samples.iter().sum::<f64>() / samples.len() as f64;
    if samples.len() == 1 {
        return Some((mean, mean, mean));
    }
    const RESAMPLES: usize = 2_000;
    let mut state = samples
        .iter()
        .fold(0x9E37_79B9_7F4A_7C15u64, |hash, sample| {
            (hash ^ sample.to_bits()).wrapping_mul(0x0100_0000_01B3)
        })
        | 1;
    let mut next = || {
        // xorshift64*
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        state.wrapping_mul(0x2545_F491_4F6C_DD1D)
    };
    let mut means = (0..RESAMPLES)
        .map(|_| {
            (0..samples.len())
                .map(|_| samples[(next() % samples.len() as u64) as usize])
                .sum::<f64>()
                / samples.len() as f64
        })
        .collect::<Vec<_>>();
    means.sort_by(f64::total_cmp);
    let low = means[(RESAMPLES as f64 * 0.025) as usize];
    let high = means[((RESAMPLES as f64 * 0.975) as usize).min(RESAMPLES - 1)];
    Some((mean, low, high))
}

fn hours(execution: &WorkExecution) -> Option<f64> {
    let finished = execution.finished_at?;
    let seconds = (finished - execution.started_at).num_seconds();
    (seconds >= 0).then(|| seconds as f64 / 3_600.0)
}

/// What the analysis found.
#[derive(Clone, Debug, Serialize)]
pub struct AnalysisReport {
    pub ran_at: DateTime<Utc>,
    /// False when nothing new had happened since the last run.
    pub refitted: bool,
    pub reason: String,
    pub new_outcomes: usize,
    pub scores: Vec<ChallengerScore>,
    pub rights_changes: Vec<Value>,
    pub threshold: f64,
    pub threshold_source: String,
    pub fits: Vec<ParameterFit>,
    /// Thompson sampling and selection bias: why approvals stay
    /// deterministic for now.
    pub thompson_assessment: &'static str,
}

pub const THOMPSON_ASSESSMENT: &str = "Approval by Thompson sampling (approve with the posterior probability that executing is worth it) removes the selection bias of a deterministic threshold: every bin keeps a known chance of execution, so outcomes keep arriving for bins the threshold would starve, and inverse-propensity weighting with the recorded probability gives unbiased estimates. It is not used to gate production approvals yet: with a low success rate in the ledger it would approve almost nothing and learn slowly, and on a protected target a random approval is a production change that the canary/red_green rules must still contain. Until the ledger holds enough outcomes to judge it, the posterior rule runs as a shadow challenger in this ledger, where its precision earns or withholds blocking rights; Thompson exploration is proposed for unprotected targets first, with protected targets on the deterministic posterior mean plus canary.";

/// `t* = C_FA / (C_FA + V·C_FR)` with its interval.  The interval takes the
/// extremes of the two terms' intervals, which is conservative (wider than
/// the joint interval) when the terms are measured independently.  With the
/// bootstrap value term, defined as `C_FA`, t* is exactly 1/2.
pub fn threshold_interval(cost: &ParameterFit, value: &ParameterFit) -> (f64, f64, f64) {
    let estimate = cost.estimate / (cost.estimate + value.estimate);
    if value.source == FitSource::Bootstrap {
        return (estimate, estimate, estimate);
    }
    match (
        cost.interval_low,
        cost.interval_high,
        value.interval_low,
        value.interval_high,
    ) {
        (Some(cost_low), Some(cost_high), Some(value_low), Some(value_high))
            if cost_low + value_high > 0.0 && cost_high + value_low > 0.0 =>
        {
            (
                estimate,
                cost_low / (cost_low + value_high),
                cost_high / (cost_high + value_low),
            )
        }
        _ => (estimate, estimate, estimate),
    }
}

/// A digest of every recorded outcome, to tell whether anything changed.
pub fn outcome_fingerprint(challenges: &[crate::challenges::Challenge]) -> String {
    use sha2::{Digest, Sha256};
    let mut lines = challenges
        .iter()
        .filter_map(|challenge| {
            challenge.outcome.map(|outcome| {
                format!(
                    "{}:{}:{}",
                    challenge.id,
                    outcome.as_str(),
                    challenge
                        .outcome_at
                        .map(|at| at.to_rfc3339())
                        .unwrap_or_default()
                )
            })
        })
        .collect::<Vec<_>>();
    lines.sort();
    let mut hasher = Sha256::new();
    for line in lines {
        hasher.update(line.as_bytes());
        hasher.update(b"\n");
    }
    format!("{:x}", hasher.finalize())
}

/// The challenges the decision-parameter fits may use: Conductor's own, and
/// those of recorders listed in `included_sources`.  Anything else posted to
/// the ledger is scored per challenger but cannot move t* or V, however many
/// records it posts.
pub fn decision_challenges(
    challenges: &[crate::challenges::Challenge],
    included_sources: &[String],
) -> Vec<crate::challenges::Challenge> {
    challenges
        .iter()
        .filter(|challenge| {
            challenge.recorded_by == crate::challenges::CONDUCTOR_RECORDER
                || included_sources
                    .iter()
                    .any(|source| *source == challenge.recorded_by)
        })
        .cloned()
        .collect()
}

/// Run the analysis.  `force` refits even when no outcome has changed.
/// `included_sources` is `planning.challenge_analysis_included_sources`.
pub async fn run_challenge_analysis(
    repository: &dyn ConductorRepository,
    force: bool,
    included_sources: &[String],
) -> Result<AnalysisReport> {
    let now = now_utc();
    let previous_fits = repository
        .list_parameter_fits(THRESHOLD_PARAMETER, 200)
        .await?;
    let last_run = previous_fits.first();
    let challenges = repository
        .list_challenges(&ChallengeFilter {
            limit: Some(ChallengeFilter::MAX_LIMIT),
            ..ChallengeFilter::default()
        })
        .await?;
    // "New data" is any change to the set of outcomes, compared by
    // fingerprint rather than by time, so a backdated or overwritten
    // outcome still counts.
    let fingerprint = outcome_fingerprint(&challenges);
    let outcomes = challenges
        .iter()
        .filter(|challenge| challenge.outcome.is_some())
        .count();
    let previous_outcomes = last_run
        .and_then(|fit| fit.payload.get("outcomes"))
        .and_then(Value::as_u64)
        .unwrap_or(0) as usize;
    let new_outcomes = outcomes.saturating_sub(previous_outcomes);
    let unchanged = last_run
        .and_then(|fit| fit.payload.get("outcome_fingerprint"))
        .and_then(Value::as_str)
        == Some(fingerprint.as_str());
    let in_force = current_threshold(repository).await?;
    let (threshold, threshold_source) = (in_force.value, in_force.source.clone());
    let scores = score_challengers(&challenges, threshold, &threshold_source);
    if unchanged && !force {
        return Ok(AnalysisReport {
            ran_at: now,
            refitted: false,
            reason: "no outcome has changed since the last fit".to_string(),
            new_outcomes,
            scores,
            rights_changes: Vec::new(),
            threshold,
            threshold_source,
            fits: previous_fits.into_iter().take(10).collect(),
            thompson_assessment: THOMPSON_ASSESSMENT,
        });
    }

    // 1. Scores and rights.
    let window_start = challenges
        .iter()
        .map(|challenge| challenge.created_at)
        .min();
    let mut rights_changes = Vec::new();
    for score in &scores {
        let previous = repository
            .latest_challenger_score(&score.challenger_id)
            .await?
            .map(|record| record.rights);
        repository
            .insert_challenger_score(&ScoreRecord {
                id: Uuid::new_v4(),
                computed_at: now,
                challenger_id: score.challenger_id.clone(),
                window_start,
                window_end: now,
                rights: score.rights,
                previous_rights: previous,
                payload: serde_json::to_value(score)?,
            })
            .await?;
        if previous != Some(score.rights) {
            let change = json!({
                "challenger_id": score.challenger_id,
                "from": previous.map(Rights::as_str),
                "to": score.rights.as_str(),
                "reason": score.rights_reason,
            });
            repository
                .insert_conductor_event(&crate::models::ConductorEvent::new(
                    "challenge.rights_changed",
                    format!(
                        "{} is now {} ({})",
                        score.challenger_id,
                        score.rights.as_str(),
                        score.rights_reason
                    ),
                    change.clone(),
                ))
                .await?;
            rights_changes.push(change);
        }
    }

    // 2. Cost terms.
    let executions = repository.list_work_executions(EXECUTION_WINDOW).await?;
    let failed = executions
        .iter()
        .filter(|execution| execution.status == ExecutionStatus::Failure)
        .filter(|execution| classify(execution).is_some_and(|cause| cause.is_attributable()))
        .collect::<Vec<_>>();
    let cost_samples = failed.iter().filter_map(|e| hours(e)).collect::<Vec<_>>();
    let tokens = failed
        .iter()
        .filter_map(|execution| execution.latest_payload.get("tokens"))
        .filter(|tokens| !tokens.is_null())
        .count();
    let cost_window = (
        failed.iter().map(|execution| execution.started_at).min(),
        failed
            .iter()
            .filter_map(|execution| execution.finished_at)
            .max(),
    );
    let mut fits = Vec::new();
    let cost = mean_with_interval(&cost_samples);
    let cost_fit = ParameterFit {
        id: Uuid::new_v4(),
        parameter: FALSE_APPROVAL_COST_PARAMETER.to_string(),
        fitted_at: now,
        source: if cost.is_some() {
            FitSource::Fit
        } else {
            FitSource::Bootstrap
        },
        window_start: cost_window.0,
        window_end: cost_window.1,
        sample_size: cost_samples.len() as i64,
        estimate: cost.map(|(mean, _, _)| mean).unwrap_or(1.0),
        interval_low: cost.map(|(_, low, _)| low),
        interval_high: cost.map(|(_, _, high)| high),
        applied: true,
        previous_value: None,
        payload: json!({
            "unit": "execution-hours per failed execution caused by the work",
            "includes": "the execution's wall time, which covers Refiner's run, its CI wait and any rollback inside the execution",
            "executions_with_token_reports": tokens,
            "note": if cost.is_some() {
                "token counts are recorded by Refiner but not converted to hours: no measured exchange rate"
            } else {
                "bootstrap: no failure caused by the work is on record, so the cost is one unit; t* does not depend on it while V is the bootstrap"
            },
        }),
    };
    repository.insert_parameter_fit(&cost_fit).await?;
    let value_fit = ParameterFit {
        id: Uuid::new_v4(),
        parameter: VALUE_PARAMETER.to_string(),
        fitted_at: now,
        source: FitSource::Bootstrap,
        window_start: None,
        window_end: None,
        sample_size: 0,
        estimate: cost_fit.estimate,
        interval_low: cost_fit.interval_low,
        interval_high: cost_fit.interval_high,
        applied: true,
        previous_value: None,
        payload: json!({
            "unit": "execution-hours of recurring cost avoided per delivered fix",
            "note": "class prior: no finding has a recurring cost measured in execution-hours yet, so V*C_FR = C_FA (V = 1). No mapping from service metrics to hours is invented.",
        }),
    };
    repository.insert_parameter_fit(&value_fit).await?;
    let ratio_fit = ParameterFit {
        id: Uuid::new_v4(),
        parameter: V_PARAMETER.to_string(),
        fitted_at: now,
        source: value_fit.source,
        window_start: value_fit.window_start,
        window_end: value_fit.window_end,
        sample_size: value_fit.sample_size,
        estimate: value_fit.estimate / cost_fit.estimate,
        // The bootstrap value term is defined as C_FA, so V is exactly 1.
        interval_low: None,
        interval_high: None,
        applied: true,
        previous_value: None,
        payload: json!({
            "rule": "V = V*C_FR / C_FA",
            "note": if value_fit.source == FitSource::Bootstrap {
                "bootstrap: V = 1, not fitted; equal costs until a recurring cost avoided is measured"
            } else {
                "fitted"
            },
        }),
    };
    repository.insert_parameter_fit(&ratio_fit).await?;

    // 3. The threshold, its interval, and whether to apply it.
    let (estimate, low, high) = threshold_interval(&cost_fit, &value_fit);
    let excludes_current = high < threshold || low > threshold;
    // Only a fitted value is reverted: the bootstrap has nothing before it.
    let revert = in_force
        .fit
        .as_ref()
        .filter(|fit| fit.source == FitSource::Fit)
        .is_some_and(|fit| {
            realised_value_fell(
                &decision_challenges(&challenges, included_sources),
                fit.fitted_at,
                value_fit.estimate,
                cost_fit.estimate,
            )
        });
    let (applied, source, value) = if revert {
        let previous = previous_fits
            .iter()
            .filter(|fit| fit.applied)
            .nth(1)
            .map(|fit| fit.estimate)
            .unwrap_or(BOOTSTRAP_THRESHOLD);
        (true, FitSource::Revert, previous)
    } else if value_fit.source == FitSource::Bootstrap {
        // The first run records the bootstrap as the value in force.
        (
            previous_fits.is_empty(),
            FitSource::Bootstrap,
            BOOTSTRAP_THRESHOLD,
        )
    } else {
        (excludes_current, FitSource::Fit, estimate)
    };
    let threshold_fit = ParameterFit {
        id: Uuid::new_v4(),
        parameter: THRESHOLD_PARAMETER.to_string(),
        fitted_at: now,
        source,
        window_start: cost_window.0,
        window_end: Some(now),
        sample_size: cost_samples.len() as i64,
        estimate: value,
        interval_low: Some(low),
        interval_high: Some(high),
        applied,
        previous_value: Some(threshold),
        payload: json!({
            "rule": "t* = C_FA / (C_FA + V*C_FR)",
            "outcomes": outcomes,
            "outcome_fingerprint": fingerprint,
            "false_approval_cost_fit": cost_fit.id,
            "value_fit": value_fit.id,
            "applied_because": if revert {
                "realised net value per decision fell after the last change"
            } else if applied && source == FitSource::Fit {
                "the interval excludes the value in force"
            } else if applied {
                "first run: the bootstrap is recorded as the value in force"
            } else if source == FitSource::Bootstrap {
                "not applied: the value term is still the bootstrap, so t* stays the bootstrap"
            } else {
                "not applied: the interval does not exclude the value in force"
            },
        }),
    };
    repository.insert_parameter_fit(&threshold_fit).await?;
    fits.extend([threshold_fit.clone(), ratio_fit, cost_fit, value_fit]);
    if applied && (source != FitSource::Bootstrap || previous_fits.is_empty()) {
        repository
            .insert_conductor_event(&crate::models::ConductorEvent::new(
                "challenge.threshold_applied",
                format!(
                    "approval threshold {:.3} applied ({})",
                    threshold_fit.estimate,
                    source.as_str()
                ),
                serde_json::to_value(&threshold_fit)?,
            ))
            .await?;
    }
    let history = repository
        .list_parameter_fits(THRESHOLD_PARAMETER, 30)
        .await?;
    fits.extend(history.into_iter().skip(1));
    let in_force = current_threshold(repository).await?;
    let (threshold, threshold_source) = (in_force.value, in_force.source);
    Ok(AnalysisReport {
        ran_at: now,
        refitted: true,
        reason: if last_run.is_none() {
            "first run".to_string()
        } else if unchanged {
            "forced".to_string()
        } else {
            format!("outcomes changed ({new_outcomes} more than at the last fit)")
        },
        new_outcomes,
        scores,
        rights_changes,
        threshold,
        threshold_source,
        fits,
        thompson_assessment: THOMPSON_ASSESSMENT,
    })
}

/// The parameters in force and their history, newest first, for the API
/// and the dashboard.
pub async fn analysis_view(repository: &dyn ConductorRepository) -> Result<Value> {
    const HISTORY: usize = 60;
    let threshold = current_threshold(repository).await?;
    let mut parameters = serde_json::Map::new();
    for parameter in PARAMETERS {
        let history = repository.list_parameter_fits(parameter, HISTORY).await?;
        let in_force = history.iter().find(|fit| fit.applied).cloned();
        parameters.insert(
            parameter.to_string(),
            json!({"in_force": in_force, "history": history}),
        );
    }
    Ok(json!({
        "threshold": threshold.value,
        "threshold_source": threshold.source,
        "parameters": parameters,
        "thompson_assessment": THOMPSON_ASSESSMENT,
    }))
}

/// True when approval decisions since `since` realised less net value per
/// decision than those before, beyond either period's uncertainty: the
/// upper bound after is below the lower bound before.
///
/// Per decision: an approval that succeeded is worth `good_value` (V·C_FR),
/// one that failed because of the work costs `bad_cost` (C_FA), and a
/// rejection is worth 0, so a threshold that rejects good work shows up as
/// a lower mean.  Approvals still running, and confounded ones, carry no
/// evidence either way and are left out.
pub fn realised_value_fell(
    challenges: &[crate::challenges::Challenge],
    since: DateTime<Utc>,
    good_value: f64,
    bad_cost: f64,
) -> bool {
    use crate::challenges::{APPROVAL_CHALLENGER, Outcome, Verdict};
    let value =
        |challenge: &crate::challenges::Challenge| match (challenge.verdict, challenge.outcome) {
            (Verdict::Refuted, _) => Some(0.0),
            (Verdict::Upheld, Some(Outcome::Good)) => Some(good_value),
            (Verdict::Upheld, Some(Outcome::Bad)) => Some(-bad_cost),
            _ => None,
        };
    let (mut before, mut after) = (Vec::new(), Vec::new());
    for challenge in challenges
        .iter()
        .filter(|challenge| challenge.challenger_id.starts_with(APPROVAL_CHALLENGER))
    {
        if let Some(value) = value(challenge) {
            if challenge.created_at < since {
                before.push(value);
            } else {
                after.push(value);
            }
        }
    }
    if before.len() < 2 || after.len() < 2 {
        return false;
    }
    match (mean_with_interval(&before), mean_with_interval(&after)) {
        (Some((_, before_low, _)), Some((_, _, after_high))) => after_high < before_low,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        challenges::{NewChallenge, Outcome, OutcomeUpdate, Verdict, apply_outcome},
        models::{DeliveryStage, RolloutStrategy},
        storage::memory::MemoryRepository,
    };

    #[test]
    fn bootstrap_interval_is_reproducible_and_brackets_the_mean() {
        let samples = [1.0, 2.0, 3.0, 4.0, 10.0];
        let (mean, low, high) = mean_with_interval(&samples).expect("interval");
        assert!((mean - 4.0).abs() < 1e-12);
        assert!(low <= mean && mean <= high);
        assert_eq!(mean_with_interval(&samples), Some((mean, low, high)));
        assert_eq!(mean_with_interval(&[]), None);
    }

    async fn failed_execution(repository: &MemoryRepository, hours: i64, error: &str) {
        let mut execution = WorkExecution::new(
            Uuid::new_v4(),
            None,
            DeliveryStage::Development,
            RolloutStrategy::Direct,
        );
        execution.error = Some(error.to_string());
        execution.mark_status(ExecutionStatus::Failure);
        execution.started_at = now_utc() - chrono::Duration::hours(hours);
        execution.finished_at = Some(now_utc());
        repository
            .upsert_work_execution(&execution)
            .await
            .expect("execution");
    }

    async fn outcome_challenge(repository: &MemoryRepository, verdict: Verdict, outcome: Outcome) {
        let mut challenge = NewChallenge {
            id: None,
            subject_kind: "work_item".to_string(),
            subject_ref: Uuid::new_v4().to_string(),
            challenger_id: "conductor.approval.automatic".to_string(),
            challenger_version: String::new(),
            claim: "executing is worth it".to_string(),
            verdict,
            evidence: json!({}),
            cost: json!({}),
            created_at: None,
        }
        .into_challenge("test");
        apply_outcome(
            &mut challenge,
            &OutcomeUpdate {
                outcome,
                outcome_detail: None,
                outcome_source: "conductor.execution_outcome".to_string(),
                outcome_at: None,
                overwrite: false,
            },
            "test",
        );
        repository
            .insert_challenge(&challenge)
            .await
            .expect("insert");
    }

    /// The first run records the bootstrap threshold and the fitted cost
    /// with its provenance; a second run without new outcomes does not
    /// refit; the threshold stays the labelled bootstrap while the value
    /// term is a class prior.
    #[tokio::test]
    async fn analysis_fits_with_provenance_and_refits_only_on_new_data() {
        let repository = MemoryRepository::new();
        failed_execution(&repository, 2, "verification failed").await;
        failed_execution(&repository, 6, "cargo test exited with status 101").await;
        // Confounded: not a cost of approving bad work.
        failed_execution(&repository, 30, "Refiner job 1 timed out").await;
        outcome_challenge(&repository, Verdict::Upheld, Outcome::Bad).await;
        outcome_challenge(&repository, Verdict::Upheld, Outcome::Good).await;

        let report = run_challenge_analysis(&repository, false, &[])
            .await
            .expect("analysis");
        assert!(report.refitted);
        assert!((report.threshold - 0.5).abs() < 1e-12);
        let cost = report
            .fits
            .iter()
            .find(|fit| fit.parameter == FALSE_APPROVAL_COST_PARAMETER)
            .expect("cost fit");
        assert_eq!(cost.sample_size, 2);
        assert!((cost.estimate - 4.0).abs() < 0.01, "{}", cost.estimate);
        assert_eq!(cost.source, FitSource::Fit);
        let value = report
            .fits
            .iter()
            .find(|fit| fit.parameter == VALUE_PARAMETER)
            .expect("value fit");
        assert_eq!(value.source, FitSource::Bootstrap);
        assert_eq!(report.scores.len(), 1);
        assert_eq!(report.rights_changes.len(), 1, "first rights are recorded");

        let again = run_challenge_analysis(&repository, false, &[])
            .await
            .expect("analysis");
        assert!(!again.refitted, "{}", again.reason);

        // A new outcome triggers a refit; rights unchanged, so no event.
        outcome_challenge(&repository, Verdict::Upheld, Outcome::Good).await;
        let third = run_challenge_analysis(&repository, false, &[])
            .await
            .expect("analysis");
        assert!(third.refitted);
        assert!(third.rights_changes.is_empty());
        let history = repository
            .list_parameter_fits(THRESHOLD_PARAMETER, 10)
            .await
            .expect("history");
        assert_eq!(history.len(), 2);
        assert!(history[1].applied, "the first run applies the bootstrap");
        assert!(!history[0].applied, "a bootstrap value term never moves t*");
    }

    /// Approval-shaped records from an external poster cannot move the
    /// revert decision, however many there are, unless their recorder is
    /// listed in config.
    #[test]
    fn external_records_cannot_skew_the_fits_by_volume() {
        let at = now_utc();
        let make = |offset_hours: i64, outcome: Outcome, recorder: &str| {
            let mut challenge = NewChallenge {
                id: None,
                subject_kind: "work_item".to_string(),
                subject_ref: Uuid::new_v4().to_string(),
                challenger_id: "conductor.approval.automatic".to_string(),
                challenger_version: String::new(),
                claim: "executing is worth it".to_string(),
                verdict: Verdict::Upheld,
                evidence: json!({}),
                cost: json!({}),
                created_at: Some(at + chrono::Duration::hours(offset_hours)),
            }
            .into_challenge(recorder);
            challenge.outcome = Some(outcome);
            challenge
        };
        // Conductor's own decisions: the same mix before and after.
        let mut challenges = (1..=20)
            .flat_map(|hour| {
                let outcome = if hour % 2 == 0 {
                    Outcome::Good
                } else {
                    Outcome::Bad
                };
                [
                    make(-hour, outcome, "conductor"),
                    make(hour, outcome, "conductor"),
                ]
            })
            .collect::<Vec<_>>();
        // A flood of bad outcomes after the change, from an API poster.
        challenges.extend((1..=500).map(|i| make(i % 20 + 1, Outcome::Bad, "customers:svc_x")));
        assert!(
            realised_value_fell(&challenges, at, 1.0, 1.0),
            "unfiltered, the flood would revert"
        );
        let own = decision_challenges(&challenges, &[]);
        assert_eq!(own.len(), 40);
        assert!(!realised_value_fell(&own, at, 1.0, 1.0));
        let listed = decision_challenges(&challenges, &["customers:svc_x".to_string()]);
        assert_eq!(listed.len(), 540);
    }

    #[test]
    fn threshold_interval_moves_only_with_a_measured_value_term() {
        let fit = |source, estimate, low, high| ParameterFit {
            id: Uuid::new_v4(),
            parameter: String::new(),
            fitted_at: now_utc(),
            source,
            window_start: None,
            window_end: None,
            sample_size: 10,
            estimate,
            interval_low: Some(low),
            interval_high: Some(high),
            applied: true,
            previous_value: None,
            payload: json!({}),
        };
        let cost = fit(FitSource::Fit, 2.0, 1.0, 3.0);
        // Bootstrap value term: exactly 1/2 whatever C_FA is.
        let bootstrap = fit(FitSource::Bootstrap, 2.0, 1.0, 3.0);
        assert_eq!(threshold_interval(&cost, &bootstrap), (0.5, 0.5, 0.5));
        // A measured value three times the cost: t* = 1/4 in [1/8, 3/8],
        // which excludes 1/2, so the rule would apply it.
        let value = fit(FitSource::Fit, 6.0, 5.0, 7.0);
        let (estimate, low, high) = threshold_interval(&cost, &value);
        assert!((estimate - 0.25).abs() < 1e-12);
        assert!((low - 0.125).abs() < 1e-12 && (high - 0.375).abs() < 1e-12);
        assert!(high < 0.5);
        // A value term as uncertain as the cost: the interval spans 1/2.
        let vague = fit(FitSource::Fit, 2.0, 0.5, 8.0);
        let (_, low, high) = threshold_interval(&cost, &vague);
        assert!(low < 0.5 && 0.5 < high);
    }

    #[test]
    fn realised_value_falling_triggers_a_revert_only_beyond_uncertainty() {
        let at = now_utc();
        let make = |offset_hours: i64, outcome: Outcome| {
            let mut challenge = NewChallenge {
                id: None,
                subject_kind: "work_item".to_string(),
                subject_ref: Uuid::new_v4().to_string(),
                challenger_id: "conductor.approval.automatic".to_string(),
                challenger_version: String::new(),
                claim: "executing is worth it".to_string(),
                verdict: Verdict::Upheld,
                evidence: json!({}),
                cost: json!({}),
                created_at: Some(at + chrono::Duration::hours(offset_hours)),
            }
            .into_challenge("test");
            challenge.outcome = Some(outcome);
            challenge
        };
        let mut challenges = Vec::new();
        for hour in 1..=20 {
            challenges.push(make(-hour, Outcome::Good));
            challenges.push(make(hour, Outcome::Bad));
        }
        assert!(realised_value_fell(&challenges, at, 1.0, 1.0));
        let mixed = (1..=20)
            .flat_map(|hour| {
                [
                    make(
                        -hour,
                        if hour % 2 == 0 {
                            Outcome::Good
                        } else {
                            Outcome::Bad
                        },
                    ),
                    make(
                        hour,
                        if hour % 2 == 0 {
                            Outcome::Bad
                        } else {
                            Outcome::Good
                        },
                    ),
                ]
            })
            .collect::<Vec<_>>();
        assert!(!realised_value_fell(&mixed, at, 1.0, 1.0));
    }
}
