//! Circuit breaker for the Refiner component.
//!
//! Without it, Conductor keeps dispatching work while Refiner rejects every
//! request.  The breaker asks, before claiming work, whether a dispatch is
//! worth sending to the Refiner version that is running now.
//!
//! Evidence is scoped to that build (image digest, else commit, else
//! version string; see [`refiner_version`]), because a Refiner deploy is
//! what usually fixes (or causes) a systematic rejection.  Every execution
//! dispatched under the version is one trial: Refiner handled it (it
//! accepted a job, whatever the work's own outcome) or Refiner caused the
//! failure (see [`crate::failure_cause::FailureCause::Refiner`]).  The
//! posterior over the handling rate is Beta(0.5 + handled, 0.5 + failed),
//! the Jeffreys prior.  There is no failure-count trip constant.
//!
//! Each execution slot is decided by Thompson sampling: the slot is used
//! when a draw from the posterior is at least the decision threshold, which
//! happens with probability `P(rate >= threshold)`.  A healthy version is
//! dispatched almost always, a version that keeps failing less and less
//! often.  A new version starts from the prior again.
//!
//! The posterior assumes a fixed rate, but an outage ends without a new
//! build.  After a dozen failures in one outage a draw would pass about once
//! in 27,000, so draws alone would not notice the recovery.  A run of
//! failures is therefore probed on a schedule as well: with one dispatch,
//! once as much time has passed since the last failure as the run had lasted
//! up to it.  The recovery is noticed after at most the length of the
//! outage, and an outage costs a number of probes that grows only with the
//! logarithm of its length.  The schedule has no constant to choose.
//!
//! The threshold is the approval rule's `t* = C_FA / (C_FA + V * C_FR)`.
//! Until the challenge ledger fits its terms, it is the bootstrap 0.5
//! (equal costs, V = 1) and is labelled as such in every event.

use crate::{
    failure_cause::{FailureCause, classify},
    models::{ExecutionStatus, ServiceSnapshot, WorkExecution},
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;

/// Decision threshold used until the ledger fits one.
pub const BOOTSTRAP_THRESHOLD: f64 = 0.5;
pub const BOOTSTRAP_THRESHOLD_SOURCE: &str = "bootstrap: equal costs, V = 1 (not fitted)";

/// The identity of the running Refiner build, as precise as discovery can
/// read it: the image digest, else the commit, else the version string.
///
/// The kind is part of the key, so a change of format (for example when
/// Refiner stops reporting a stale environment stamp and reports its
/// image's build file instead) starts a new arm with its own prior rather
/// than mixing evidence from two builds.
pub fn refiner_version(services: &[ServiceSnapshot]) -> Option<String> {
    let probe = &services
        .iter()
        .find(|service| service.service_key == "refiner")?
        .probe;
    let text = |pointer: &str| {
        probe
            .pointer(pointer)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| {
                !value.is_empty() && !value.eq_ignore_ascii_case("unknown") && value.len() <= 200
            })
    };
    for pointer in [
        "/metrics/version/image_digest",
        "/metrics/health/image_digest",
    ] {
        if let Some(digest) = text(pointer).filter(|digest| digest.starts_with("sha256:")) {
            return Some(format!("digest:{digest}"));
        }
    }
    for pointer in [
        "/metrics/version/commit_full",
        "/metrics/health/commit_full",
        "/metrics/version/commit",
    ] {
        if let Some(commit) = text(pointer)
            .filter(|commit| commit.len() >= 7 && commit.chars().all(|c| c.is_ascii_hexdigit()))
        {
            return Some(format!("commit:{}", commit.to_ascii_lowercase()));
        }
    }
    text("/metrics/version/version")
        .or_else(|| text("/metrics/health/version"))
        .map(|version| format!("version:{version}"))
}

/// The Refiner build recorded when an execution was dispatched.
pub fn dispatched_refiner_version(execution: &WorkExecution) -> Option<&str> {
    execution
        .policy
        .pointer("/dispatch_context/refiner_version")
        .and_then(Value::as_str)
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct BreakerAssessment {
    pub component: &'static str,
    /// None when discovery has not read a Refiner version: the breaker
    /// then has no scoped evidence and does not hold.
    pub version: Option<String>,
    pub handled: usize,
    pub failed: usize,
    pub posterior_alpha: f64,
    pub posterior_beta: f64,
    pub posterior_mean: f64,
    pub threshold: f64,
    pub threshold_source: &'static str,
    /// `P(rate >= threshold)` under the posterior: the chance each slot is
    /// used.
    pub probability_worth_dispatching: f64,
    /// When the current run of Refiner failures began: the dispatch of the
    /// first failure since Refiner last handled a job.
    pub failing_since: Option<DateTime<Utc>>,
    /// When that run is probed next.  None when Refiner is not in a run of
    /// failures, or when a dispatch made after the last failure is still
    /// running and will give the answer.
    pub probe_due_at: Option<DateTime<Utc>>,
}

impl BreakerAssessment {
    /// How many execution slots to use at `now`, given one uniform draw in
    /// [0, 1) per slot.  When no draw passes and a probe is due, one slot is
    /// used.
    pub fn slots_to_use(
        &self,
        now: DateTime<Utc>,
        uniforms: impl IntoIterator<Item = f64>,
    ) -> usize {
        let (mut capacity, mut passed) = (0, 0);
        for uniform in uniforms {
            capacity += 1;
            if self.version.is_none() || uniform < self.probability_worth_dispatching {
                passed += 1;
            }
        }
        if passed == 0 && self.probe_due_at.is_some_and(|due| due <= now) {
            return capacity.min(1);
        }
        passed
    }
}

/// Assess the Refiner version that is running now from the executions
/// dispatched under it.
pub fn assess_refiner(
    services: &[ServiceSnapshot],
    executions: &[WorkExecution],
    threshold: f64,
    threshold_source: &'static str,
) -> BreakerAssessment {
    let version = refiner_version(services);
    let mut dispatched: Vec<&WorkExecution> = version
        .as_deref()
        .map(|version| {
            executions
                .iter()
                .filter(|execution| dispatched_refiner_version(execution) == Some(version))
                .collect()
        })
        .unwrap_or_default();
    dispatched.sort_by_key(|execution| execution.started_at);
    let (mut handled, mut failed) = (0usize, 0usize);
    // The failures since Refiner last handled a job: the dispatch of the
    // first one and the end of the last one.
    let mut run: Option<(DateTime<Utc>, DateTime<Utc>)> = None;
    for execution in &dispatched {
        match refiner_trial(execution) {
            Some(true) => {
                handled += 1;
                run = None;
            }
            Some(false) => {
                failed += 1;
                let end = execution.finished_at.unwrap_or(execution.updated_at);
                run = Some(match run {
                    Some((since, until)) => (since, until.max(end)),
                    None => (execution.started_at, end),
                });
            }
            None => {}
        }
    }
    let probe_due_at = run.and_then(|(since, until)| {
        let probing = dispatched
            .iter()
            .any(|execution| !execution.status.is_terminal() && execution.started_at >= until);
        (!probing).then(|| until + (until - since))
    });
    let alpha = 0.5 + handled as f64;
    let beta = 0.5 + failed as f64;
    BreakerAssessment {
        component: "refiner",
        version,
        handled,
        failed,
        posterior_alpha: alpha,
        posterior_beta: beta,
        posterior_mean: alpha / (alpha + beta),
        threshold,
        threshold_source,
        probability_worth_dispatching: 1.0 - regularized_incomplete_beta(threshold, alpha, beta),
        failing_since: run.map(|(since, _)| since),
        probe_due_at,
    }
}

/// Whether an execution is a Refiner trial, and if so whether Refiner
/// handled it.  In-flight, blocked and cancelled executions, and finished
/// ones that never reached Refiner, are not trials.
fn refiner_trial(execution: &WorkExecution) -> Option<bool> {
    match execution.status {
        ExecutionStatus::Success => execution.refiner_job_id.as_ref().map(|_| true),
        ExecutionStatus::Failure => match classify(execution) {
            Some(FailureCause::Refiner) => Some(false),
            _ if execution.refiner_job_id.is_some() => Some(true),
            _ => None,
        },
        // Refiner did its part; the proof is missing.
        _ if execution.is_not_proven() => Some(true),
        _ => None,
    }
}

/// A uniform draw in [0, 1) from the operating system's random source,
/// taken from a fresh v4 UUID's 122 random bits.
pub fn uniform() -> f64 {
    let bits = uuid::Uuid::new_v4().as_u128() >> 75; // 53 bits
    bits as f64 / (1u64 << 53) as f64
}

/// The regularized incomplete beta function I_x(a, b), by the continued
/// fraction (Lentz's method), using the symmetry relation for convergence.
pub fn regularized_incomplete_beta(x: f64, a: f64, b: f64) -> f64 {
    if x <= 0.0 {
        return 0.0;
    }
    if x >= 1.0 {
        return 1.0;
    }
    let ln_front = ln_gamma(a + b) - ln_gamma(a) - ln_gamma(b) + a * x.ln() + b * (1.0 - x).ln();
    let front = ln_front.exp();
    if x < (a + 1.0) / (a + b + 2.0) {
        front * beta_continued_fraction(x, a, b) / a
    } else {
        1.0 - front * beta_continued_fraction(1.0 - x, b, a) / b
    }
}

fn beta_continued_fraction(x: f64, a: f64, b: f64) -> f64 {
    const TINY: f64 = 1e-300;
    let mut c = 1.0;
    let mut d = 1.0 - (a + b) * x / (a + 1.0);
    if d.abs() < TINY {
        d = TINY;
    }
    d = 1.0 / d;
    let mut h = d;
    for m in 1..10_000 {
        let m = m as f64;
        let m2 = 2.0 * m;
        let even = m * (b - m) * x / ((a + m2 - 1.0) * (a + m2));
        d = 1.0 + even * d;
        if d.abs() < TINY {
            d = TINY;
        }
        c = 1.0 + even / c;
        if c.abs() < TINY {
            c = TINY;
        }
        d = 1.0 / d;
        h *= d * c;
        let odd = -(a + m) * (a + b + m) * x / ((a + m2) * (a + m2 + 1.0));
        d = 1.0 + odd * d;
        if d.abs() < TINY {
            d = TINY;
        }
        c = 1.0 + odd / c;
        if c.abs() < TINY {
            c = TINY;
        }
        d = 1.0 / d;
        let delta = d * c;
        h *= delta;
        if (delta - 1.0).abs() < f64::EPSILON {
            break;
        }
    }
    h
}

/// ln Γ(x) for x > 0 (Lanczos approximation, g = 7, n = 9).
fn ln_gamma(x: f64) -> f64 {
    const COEFFICIENTS: [f64; 9] = [
        0.999_999_999_999_809_9,
        676.520_368_121_885_1,
        -1_259.139_216_722_402_8,
        771.323_428_777_653_1,
        -176.615_029_162_140_6,
        12.507_343_278_686_905,
        -0.138_571_095_265_720_12,
        9.984_369_578_019_572e-6,
        1.505_632_735_149_311_6e-7,
    ];
    if x < 0.5 {
        // Reflection: Γ(x)Γ(1 - x) = π / sin(πx).
        return (std::f64::consts::PI / (std::f64::consts::PI * x).sin()).ln() - ln_gamma(1.0 - x);
    }
    let x = x - 1.0;
    let mut sum = COEFFICIENTS[0];
    for (index, coefficient) in COEFFICIENTS.iter().enumerate().skip(1) {
        sum += coefficient / (x + index as f64);
    }
    let t = x + 7.5;
    0.5 * (2.0 * std::f64::consts::PI).ln() + (x + 0.5) * t.ln() - t + sum.ln()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{DeliveryStage, RolloutStrategy, ServiceHealth};
    use chrono::Duration;
    use serde_json::json;

    fn close(left: f64, right: f64) -> bool {
        (left - right).abs() < 1e-9
    }

    #[test]
    fn incomplete_beta_matches_closed_forms() {
        for x in [0.1, 0.25, 0.5, 0.8] {
            assert!(close(regularized_incomplete_beta(x, 1.0, 1.0), x));
            assert!(close(regularized_incomplete_beta(x, 3.0, 1.0), x.powi(3)));
            assert!(close(
                regularized_incomplete_beta(x, 1.0, 4.0),
                1.0 - (1.0 - x).powi(4)
            ));
        }
        for a in [0.5, 2.0, 7.5, 40.0] {
            assert!(close(regularized_incomplete_beta(0.5, a, a), 0.5));
        }
        // Jeffreys prior: I_x(1/2, 1/2) = (2/π) asin(√x).
        let x: f64 = 0.3;
        assert!(close(
            regularized_incomplete_beta(x, 0.5, 0.5),
            2.0 / std::f64::consts::PI * x.sqrt().asin()
        ));
    }

    fn refiner(version: Option<&str>) -> ServiceSnapshot {
        let now = crate::models::now_utc();
        ServiceSnapshot {
            service_key: "refiner".to_string(),
            display_name: "Refiner".to_string(),
            kind: "tenant_service".to_string(),
            role_name: String::new(),
            playbooks: Vec::new(),
            host_targets: Vec::new(),
            hosts: Vec::new(),
            namespace: None,
            service_name: None,
            deployment_environment: None,
            internal_url: None,
            public_url: None,
            repo_path: None,
            repo_url: None,
            repo_branch: None,
            health: ServiceHealth::Healthy,
            capabilities: Vec::new(),
            dependencies: Vec::new(),
            storage_paths: Vec::new(),
            raw_defaults: json!({}),
            probe: match version {
                Some(version) => json!({"metrics": {"health": {"version": version}}}),
                None => json!({}),
            },
            discovered_at: now,
            updated_at: now,
        }
    }

    fn execution(
        version: &str,
        status: ExecutionStatus,
        job: bool,
        error: Option<&str>,
    ) -> WorkExecution {
        let mut execution = WorkExecution::new(
            uuid::Uuid::new_v4(),
            None,
            DeliveryStage::Development,
            RolloutStrategy::Direct,
        );
        execution.mark_status(status);
        execution.policy = json!({"dispatch_context": {"refiner_version": version}});
        execution.refiner_job_id = job.then(|| "job".to_string());
        execution.error = error.map(ToString::to_string);
        execution
    }

    /// Refiner handled a run without proof; what is missing is the proof.
    #[test]
    fn a_run_without_proof_is_a_trial_that_refiner_handled() {
        let mut run = execution("version:1.0", ExecutionStatus::Blocked, true, None);
        assert_eq!(refiner_trial(&run), None);
        run.verification = json!({"passed": false, "not_proven": "no build started"});
        assert_eq!(refiner_trial(&run), Some(true));
    }

    const OUTAGE: &str =
        "failed to create Refiner execution plan: Refiner returned status 503 Service Unavailable";

    fn refiner_with_probe(probe: Value) -> ServiceSnapshot {
        ServiceSnapshot {
            probe,
            ..refiner(None)
        }
    }

    /// Today's probe carries only a version string from an environment
    /// stamp; after the next Refiner deploy, /api/version reports the
    /// image's commit.  Both formats are read, the more precise one wins,
    /// malformed values are ignored, and the two never share an arm.
    #[test]
    fn build_identity_prefers_digest_then_commit_then_version() {
        let stamped = refiner_with_probe(json!({"metrics": {
            "health": {"version": "0.1.9005"},
            "version": null,
        }}));
        assert_eq!(
            refiner_version(&[stamped]).as_deref(),
            Some("version:0.1.9005")
        );
        let built = refiner_with_probe(json!({"metrics": {
            "health": {"version": "0.1.9123"},
            "version": {"version": "0.1.9123", "commit": "9c0691b1", "commit_full": "9C0691B1D2E3F4A5B6C7D8E9F0A1B2C3D4E5F6A7", "source": "build_file"},
        }}));
        assert_eq!(
            refiner_version(&[built]).as_deref(),
            Some("commit:9c0691b1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7")
        );
        let digested = refiner_with_probe(json!({"metrics": {
            "version": {"commit_full": "9c0691b1d2e3", "image_digest": "sha256:abc123"},
        }}));
        assert_eq!(
            refiner_version(&[digested]).as_deref(),
            Some("digest:sha256:abc123")
        );
        for probe in [
            json!({"metrics": {"version": {"commit_full": "unknown", "version": ""}, "health": {"version": 9005}}}),
            json!({"metrics": {"version": "not an object", "health": null}}),
            json!({"metrics": {"version": {"commit_full": "not-hex!", "image_digest": "md5:x"}}}),
            json!(null),
        ] {
            assert_eq!(
                refiner_version(&[refiner_with_probe(probe.clone())]),
                None,
                "{probe}"
            );
        }

        // Evidence under the stamped version does not carry over to the
        // build identified by its commit.
        let history = (0..12)
            .map(|_| {
                execution(
                    "version:0.1.9005",
                    ExecutionStatus::Failure,
                    false,
                    Some(OUTAGE),
                )
            })
            .collect::<Vec<_>>();
        let assessment = assess_refiner(
            &[refiner_with_probe(
                json!({"metrics": {"version": {"commit_full": "9c0691b1d2e3"}}}),
            )],
            &history,
            BOOTSTRAP_THRESHOLD,
            BOOTSTRAP_THRESHOLD_SOURCE,
        );
        assert_eq!((assessment.handled, assessment.failed), (0, 0));
    }

    #[test]
    fn a_new_version_starts_from_the_prior() {
        let history = (0..20)
            .map(|_| execution("version:1.0", ExecutionStatus::Failure, false, Some(OUTAGE)))
            .collect::<Vec<_>>();
        let assessment = assess_refiner(
            &[refiner(Some("1.1"))],
            &history,
            BOOTSTRAP_THRESHOLD,
            BOOTSTRAP_THRESHOLD_SOURCE,
        );
        assert_eq!((assessment.handled, assessment.failed), (0, 0));
        assert!(close(assessment.probability_worth_dispatching, 0.5));
    }

    #[test]
    fn repeated_refiner_failures_make_probes_rare_but_possible() {
        let mut history = Vec::new();
        let mut last = 1.0;
        for _ in 0..12 {
            history.push(execution(
                "version:1.0",
                ExecutionStatus::Failure,
                false,
                Some(OUTAGE),
            ));
            let assessment = assess_refiner(
                &[refiner(Some("1.0"))],
                &history,
                BOOTSTRAP_THRESHOLD,
                BOOTSTRAP_THRESHOLD_SOURCE,
            );
            assert!(assessment.probability_worth_dispatching < last);
            assert!(assessment.probability_worth_dispatching > 0.0);
            last = assessment.probability_worth_dispatching;
        }
        assert!(last < 0.001, "{last}");
    }

    #[test]
    fn work_failures_and_successes_show_refiner_handled_the_job() {
        let history = vec![
            execution("version:1.0", ExecutionStatus::Success, true, None),
            execution(
                "version:1.0",
                ExecutionStatus::Failure,
                true,
                Some("verification failed"),
            ),
            execution(
                "version:1.0",
                ExecutionStatus::Failure,
                true,
                Some("Refiner job 9 timed out"),
            ),
            // Never reached Refiner: not a trial.
            execution("version:1.0", ExecutionStatus::Success, false, None),
            execution(
                "version:1.0",
                ExecutionStatus::Blocked,
                false,
                Some("blocked"),
            ),
            execution("version:1.0", ExecutionStatus::Failure, false, Some(OUTAGE)),
        ];
        let assessment = assess_refiner(
            &[refiner(Some("1.0"))],
            &history,
            BOOTSTRAP_THRESHOLD,
            BOOTSTRAP_THRESHOLD_SOURCE,
        );
        assert_eq!((assessment.handled, assessment.failed), (3, 1));
        assert!(assessment.probability_worth_dispatching > 0.8);
    }

    #[test]
    fn slots_follow_the_probability_and_an_unknown_version_does_not_hold() {
        let history = (0..12)
            .map(|_| execution("version:1.0", ExecutionStatus::Failure, false, Some(OUTAGE)))
            .collect::<Vec<_>>();
        let held = assess_refiner(
            &[refiner(Some("1.0"))],
            &history,
            BOOTSTRAP_THRESHOLD,
            BOOTSTRAP_THRESHOLD_SOURCE,
        );
        let before_probe = held.failing_since.expect("failing") - Duration::seconds(1);
        assert_eq!(held.slots_to_use(before_probe, [0.2, 0.6, 0.9]), 0);
        assert_eq!(held.slots_to_use(before_probe, [0.0]), 1);

        let unknown = assess_refiner(
            &[refiner(None)],
            &history,
            BOOTSTRAP_THRESHOLD,
            BOOTSTRAP_THRESHOLD_SOURCE,
        );
        assert_eq!(unknown.version, None);
        assert_eq!(unknown.slots_to_use(before_probe, [0.2, 0.6, 0.9]), 3);
    }

    fn at(minutes: i64) -> DateTime<Utc> {
        DateTime::<Utc>::UNIX_EPOCH + Duration::minutes(minutes)
    }

    /// An execution under version 1.0, dispatched at `start` and finished at
    /// `end` minutes: handled by Refiner, or failed by it.
    fn timed(start: i64, end: i64, handled: bool) -> WorkExecution {
        let mut execution = if handled {
            execution("version:1.0", ExecutionStatus::Success, true, None)
        } else {
            execution("version:1.0", ExecutionStatus::Failure, false, Some(OUTAGE))
        };
        execution.started_at = at(start);
        execution.updated_at = at(end);
        execution.finished_at = Some(at(end));
        execution
    }

    fn assess(history: &[WorkExecution]) -> BreakerAssessment {
        assess_refiner(
            &[refiner(Some("1.0"))],
            history,
            BOOTSTRAP_THRESHOLD,
            BOOTSTRAP_THRESHOLD_SOURCE,
        )
    }

    /// The cycles run every 2 minutes and no draw ever passes, so only the
    /// schedule probes.  The recovery must be noticed within the length of
    /// the outage (plus a cycle), with few probes.
    #[test]
    fn a_recovered_refiner_is_noticed_within_the_length_of_the_outage() {
        for outage in [10, 60, 24 * 60] {
            let mut history = vec![timed(-20, -5, true), timed(0, 1, false)];
            let mut probes = 0;
            let noticed = (2..)
                .step_by(2)
                .find(|&minute| {
                    let slots = assess(&history).slots_to_use(at(minute), [0.999_999]);
                    if slots == 0 {
                        return false;
                    }
                    probes += 1;
                    history.push(timed(minute, minute + 1, minute >= outage));
                    minute >= outage
                })
                .expect("noticed");
            assert!(noticed <= 2 * outage + 2, "{outage}: noticed at {noticed}");
            assert!(probes <= 12, "{outage}: {probes} probes");
            let recovered = assess(&history);
            assert_eq!(recovered.failing_since, None);
            assert_eq!(recovered.probe_due_at, None);
        }
    }

    #[test]
    fn a_running_probe_is_not_doubled() {
        let mut history = vec![timed(0, 10, false)];
        assert_eq!(assess(&history).failing_since, Some(at(0)));
        assert_eq!(assess(&history).probe_due_at, Some(at(20)));
        assert_eq!(assess(&history).slots_to_use(at(19), [0.999_999; 3]), 0);
        assert_eq!(assess(&history).slots_to_use(at(20), [0.999_999; 3]), 1);
        assert_eq!(assess(&history).slots_to_use(at(20), []), 0);

        let mut probe = timed(20, 20, false);
        probe.status = ExecutionStatus::Running;
        probe.finished_at = None;
        history.push(probe);
        assert_eq!(assess(&history).probe_due_at, None);
        assert_eq!(assess(&history).slots_to_use(at(500), [0.999_999; 3]), 0);
    }

    /// A job accepted before the outage and finished during it says nothing
    /// about Refiner now: dispatches count in the order they were made.
    #[test]
    fn a_job_accepted_before_the_outage_does_not_end_the_run() {
        let history = vec![timed(5, 6, false), timed(0, 30, true), timed(8, 9, false)];
        let assessment = assess(&history);
        assert_eq!((assessment.handled, assessment.failed), (1, 2));
        assert_eq!(assessment.failing_since, Some(at(5)));
        assert_eq!(assessment.probe_due_at, Some(at(13)));
    }

    #[test]
    fn uniform_draws_are_in_range() {
        for _ in 0..1_000 {
            let draw = uniform();
            assert!((0.0..1.0).contains(&draw));
        }
    }
}
