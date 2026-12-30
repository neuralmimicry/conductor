//! Classify why a work execution failed.
//!
//! The retry policy needs to know whether a failure says anything about the
//! work itself.  A change that failed its tests or verification is evidence
//! against retrying the same work.  A Refiner outage, a validation
//! environment that could not run, or an execution Conductor lost track of
//! says nothing about the work: counting those against the retry cap
//! exhausted items that never had a fair attempt and drained the queue.
//!
//! Classification reads the execution's status, error text and verification
//! report.  The texts come from Conductor's own failure sites and from the
//! error bodies Conductor wraps around Refiner responses, so the rules below
//! match those messages and are pinned by tests.  Anything not recognised is
//! [`FailureCause::Unknown`], which counts against the cap: an unrecognised
//! failure must never be retried without bound.

use crate::models::{ExecutionStatus, WorkExecution};
use serde::Serialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureCause {
    /// The produced change, or the plan Refiner made for this item, failed:
    /// tests, verification, regression or a rejected plan.
    Change,
    /// Refiner was unavailable, rejected the request (authentication, 5xx)
    /// or could not be followed.
    Refiner,
    /// Independent validation could not run: no checkout, no
    /// project-native validation commands, or a partial run.
    ValidationEnvironment,
    /// Conductor lost the execution (no heartbeat, restart) or stopped
    /// following it at its own deadline while the job was still running.
    Orchestration,
    /// Not recognised.  Treated as attributable.
    Unknown,
}

impl FailureCause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Change => "change",
            Self::Refiner => "refiner",
            Self::ValidationEnvironment => "validation_environment",
            Self::Orchestration => "orchestration",
            Self::Unknown => "unknown",
        }
    }

    /// True when the failure is evidence about the work item itself and so
    /// counts towards its retry cap.
    pub fn is_attributable(self) -> bool {
        matches!(self, Self::Change | Self::Unknown)
    }
}

/// Classify a failed execution.  Returns `None` for executions that did not
/// fail (success, running, blocked, cancelled).
pub fn classify(execution: &WorkExecution) -> Option<FailureCause> {
    if execution.status != ExecutionStatus::Failure {
        return None;
    }
    Some(classify_error(execution.error.as_deref().unwrap_or("")))
}

/// Classify a failure message.  Order matters: a verification report that
/// names failing tests is a change failure even when it also mentions
/// Refiner.
pub fn classify_error(error: &str) -> FailureCause {
    let message = error.to_ascii_lowercase();
    let has = |needle: &str| message.contains(needle);

    // Conductor stopped following the execution.  These come first because
    // the messages also name the Refiner job.
    if has("without a heartbeat")
        || has("interrupted by a conductor restart")
        || (has("refiner job") && has("timed out") && !has("rollback"))
        // Conductor's own database pool was exhausted.
        || has("pool timed out")
        // Refiner stopped waiting before CI gave a verdict: unproven, not
        // failed.
        || has("build gate pending")
    {
        return FailureCause::Orchestration;
    }

    // Independent validation could not run on the produced change.
    if has("no local repository path")
        || has("no executable project-native")
        || has("no project-native validation")
        || has("validation partially completed")
        || has("could not check out the produced change")
    {
        return FailureCause::ValidationEnvironment;
    }

    // The produced change or the plan failed.
    if has("verification failed")
        || has("verification problem")
        || has("build gate failed")
        // Refiner's governance refused this work; the same work would be
        // refused again.
        || has("governance_block")
        || has("exited with status")
        || has("tests failed")
        || has("test failed")
        || has("regress")
        || has("did not improve")
        || has("degrad")
        || has("low-quality execution plan")
        || has("rollback")
    {
        return FailureCause::Change;
    }

    // Refiner unavailable, rejected the call, or could not be polled.
    if has("refiner")
        && (has("status 5")
            || has("status 400")
            || has("status 401")
            || has("status 403")
            || has("status 429")
            || has("unauthori")
            || has("forbidden")
            || has("unavailable")
            || has("failed to create refiner execution plan")
            || has("failed refiner estimate gate")
            || has("failed to submit")
            || has("did not return an id")
            || has("failed to poll")
            || has("login failed")
            || has("no refiner base url")
            || has("no reachable refiner base url"))
    {
        return FailureCause::Refiner;
    }
    if has("upstream_error")
        || has("http post failed")
        || has("connection refused")
        || has("connection reset")
        || has("error sending request")
    {
        return FailureCause::Refiner;
    }

    FailureCause::Unknown
}

/// Failures since the item's last success, newest first, with their causes.
///
/// Only terminal Success and Failure executions count: blocked, cancelled
/// and in-flight executions say nothing about the outcome.
pub fn consecutive_failures(executions: &[WorkExecution]) -> Vec<(&WorkExecution, FailureCause)> {
    let mut ordered = executions.iter().collect::<Vec<_>>();
    ordered.sort_by_key(|execution| {
        std::cmp::Reverse(execution.finished_at.unwrap_or(execution.updated_at))
    });
    ordered
        .into_iter()
        .filter(|execution| {
            matches!(
                execution.status,
                ExecutionStatus::Failure | ExecutionStatus::Success
            )
        })
        .take_while(|execution| execution.status == ExecutionStatus::Failure)
        .map(|execution| {
            (
                execution,
                classify(execution).unwrap_or(FailureCause::Unknown),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn change_failures_count_against_the_item() {
        for message in [
            "verification failed",
            "cargo test exited with status 101",
            "independent validation: 3 tests failed",
            "latency regressed by 12 %",
            "Refiner returned a low-quality execution plan: missing steps",
        ] {
            let cause = classify_error(message);
            assert_eq!(cause, FailureCause::Change, "{message}");
            assert!(cause.is_attributable());
        }
    }

    #[test]
    fn refiner_outages_do_not_count_against_the_item() {
        for message in [
            "failed to create Refiner execution plan: Refiner returned status 503 Service Unavailable",
            "failed to create Refiner execution plan: status 400 Bad Request: unauthorized",
            "failed Refiner estimate gate: status 502",
            "Refiner job submission did not return an id",
            "failed to poll Refiner job abc after 3 transient retries: status 504",
            "refiner login failed: bad credentials",
            "no Refiner base URL configured or discovered",
            "upstream_error: connection refused",
        ] {
            let cause = classify_error(message);
            assert_eq!(cause, FailureCause::Refiner, "{message}");
            assert!(!cause.is_attributable());
        }
    }

    #[test]
    fn environment_and_orchestration_failures_do_not_count() {
        assert_eq!(
            classify_error("no local repository path is available for independent validation"),
            FailureCause::ValidationEnvironment
        );
        assert_eq!(
            classify_error("no executable project-native validation commands were found"),
            FailureCause::ValidationEnvironment
        );
        assert_eq!(
            classify_error("Refiner job 1234 timed out"),
            FailureCause::Orchestration
        );
        assert_eq!(
            classify_error(
                "execution 5 was reconciled as failed after 900 seconds without a heartbeat"
            ),
            FailureCause::Orchestration
        );
        assert_eq!(
            classify_error(
                "execution was interrupted by a Conductor restart and its work item has moved on"
            ),
            FailureCause::Orchestration
        );
    }

    /// The failure messages recorded in production, by count, classify as
    /// intended (numbers and identifiers vary; the shapes do not).
    #[test]
    fn recorded_failure_messages_classify_as_intended() {
        let cases = [
            (
                "failed to create Refiner execution plan: upstream_error (status 503): request failed",
                FailureCause::Refiner,
            ),
            (
                "no local repository path is available for independent validation",
                FailureCause::ValidationEnvironment,
            ),
            ("verification failed", FailureCause::Change),
            (
                "no executable project-native validation commands were discovered",
                FailureCause::ValidationEnvironment,
            ),
            (
                "failed to create Refiner execution plan: upstream_error (status 400): unauthorized",
                FailureCause::Refiner,
            ),
            (
                "cargo check exited with status 101; cargo test exited with status 101",
                FailureCause::Change,
            ),
            (
                "failed to create Refiner execution plan",
                FailureCause::Refiner,
            ),
            (
                "execution 1 was reconciled as failed after 960 seconds without a heartbeat",
                FailureCause::Orchestration,
            ),
            (
                "failed to create Refiner execution plan: upstream_error (status 502): HTTP POST failed after 3 attempts: HTTPConnectionPool(host='gail')",
                FailureCause::Refiner,
            ),
            (
                "no reachable Refiner base URL available (http://refiner:5001: health probe timed out after 5 seconds)",
                FailureCause::Refiner,
            ),
            (
                "protected target failed without a rollback commit identity",
                FailureCause::Change,
            ),
            (
                "failed to create Refiner execution plan: Refiner request /api/execution/plan failed after 1200000 ms: error sending request for url (http://refiner)",
                FailureCause::Refiner,
            ),
            (
                "independent validation partially completed: 1 passed, 2 unavailable",
                FailureCause::ValidationEnvironment,
            ),
            (
                "failed to create Refiner execution plan: upstream_error (status 403): {'code': 'governance_blocked'}",
                FailureCause::Change,
            ),
            (
                "completion_summary.unresolved_verification_failures indicates a verification problem",
                FailureCause::Change,
            ),
            (
                "pool timed out while waiting for an open connection",
                FailureCause::Orchestration,
            ),
            ("Refiner job 0d3e1c timed out", FailureCause::Orchestration),
            (
                "failed to poll Refiner job 9c after 3 transient retries: unauthorized (status 401): unauthorized",
                FailureCause::Refiner,
            ),
            (
                "GitHub Actions build gate pending: workflow ci.yml has not concluded",
                FailureCause::Orchestration,
            ),
            (
                "GitHub Actions build gate failed: workflow ci.yml concluded with failure",
                FailureCause::Change,
            ),
        ];
        for (message, expected) in cases {
            assert_eq!(classify_error(message), expected, "{message}");
        }
    }

    #[test]
    fn unrecognised_failures_count_against_the_item() {
        let cause = classify_error("something new went wrong");
        assert_eq!(cause, FailureCause::Unknown);
        assert!(cause.is_attributable());
        assert!(classify_error("").is_attributable());
    }
}
