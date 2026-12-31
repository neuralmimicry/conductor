//! A deterministic evidence refuter (challenge C2(a)), advisory.
//!
//! When Conductor approves work on a protected service, it re-checks the
//! evidence behind the work by another path and records the verdict in the
//! challenge ledger:
//!
//! - **stale**: the finding the work was planned from no longer exists, was
//!   resolved or suppressed, or was not reproduced by the latest successful
//!   discovery run;
//! - **contradicted**: the evidence says a repository has no tests, but the
//!   repository's default branch on GitHub has them (test directories, test
//!   files, runner configuration, or a CI workflow that runs tests).
//!
//! Evidence the refuter has no second path for yet is recorded as
//! inconclusive, so coverage is visible.  The refuter runs after the approval
//! and never delays or blocks it; its verdicts are scored against the
//! outcomes like any other challenger's, and only a measured precision can
//! give it blocking rights.

use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    challenges::{CONDUCTOR_RECORDER, NewChallenge, Verdict},
    config::GitHubDiscoveryConfig,
    models::{FindingRecord, FindingStatus, RunStatus, WorkItem},
    repository::ConductorRepository,
};

pub const REFUTER_CHALLENGER: &str = "conductor.evidence_refuter";
const TEST_BASELINE_ACTION: &str = "establish_repository_test_baseline";

/// One refuter verdict, before it is recorded.
#[derive(Clone, Debug, PartialEq)]
pub struct Refutation {
    pub verdict: Verdict,
    /// `stale`, `contradicted`, `reproduced` or `no_second_path`.
    pub kind: &'static str,
    pub reason: String,
    pub evidence: Value,
}

impl Refutation {
    fn new(verdict: Verdict, kind: &'static str, reason: String, evidence: Value) -> Self {
        Self {
            verdict,
            kind,
            reason,
            evidence,
        }
    }
}

/// The finding a work item was planned from, by id or key.
pub fn planned_finding<'a>(
    item: &WorkItem,
    findings: &'a [FindingRecord],
) -> Option<Result<&'a FindingRecord, String>> {
    let id = item.plan.get("finding_id").and_then(Value::as_str);
    let key = item.plan.get("finding_key").and_then(Value::as_str);
    if id.is_none() && key.is_none() {
        return None;
    }
    let found = findings.iter().find(|finding| {
        id.is_some_and(|id| finding.id.to_string() == id)
            || key.is_some_and(|key| finding.finding_key == key)
    });
    Some(found.ok_or_else(|| id.or(key).unwrap_or_default().to_string()))
}

/// Whether the finding behind `item` is stale.  `latest_discovery_start` is
/// the start of the latest successful discovery run.
pub fn stale_check(
    item: &WorkItem,
    findings: &[FindingRecord],
    latest_discovery_start: Option<chrono::DateTime<chrono::Utc>>,
) -> Option<Refutation> {
    let finding = match planned_finding(item, findings)? {
        Ok(finding) => finding,
        Err(reference) => {
            return Some(Refutation::new(
                Verdict::Refuted,
                "stale",
                format!("the finding this work was planned from ({reference}) no longer exists"),
                json!({"finding": reference}),
            ));
        }
    };
    if matches!(
        finding.status,
        FindingStatus::Resolved | FindingStatus::Suppressed
    ) {
        return Some(Refutation::new(
            Verdict::Refuted,
            "stale",
            format!(
                "finding {} is {}",
                finding.finding_key,
                finding.status.as_str()
            ),
            json!({"finding_key": finding.finding_key, "status": finding.status.as_str()}),
        ));
    }
    if let Some(started) = latest_discovery_start
        && finding.last_seen_at < started
    {
        return Some(Refutation::new(
            Verdict::Refuted,
            "stale",
            format!(
                "finding {} was not reproduced by the latest successful discovery run (last seen {}, run started {})",
                finding.finding_key,
                finding.last_seen_at.to_rfc3339(),
                started.to_rfc3339()
            ),
            json!({
                "finding_key": finding.finding_key,
                "last_seen_at": finding.last_seen_at,
                "discovery_started_at": started,
            }),
        ));
    }
    None
}

#[derive(Debug, Deserialize)]
struct GitHubRepositoryInfo {
    default_branch: String,
}

#[derive(Debug, Deserialize)]
struct GitHubTree {
    #[serde(default)]
    tree: Vec<GitHubTreeEntry>,
    #[serde(default)]
    truncated: bool,
}

#[derive(Debug, Deserialize)]
struct GitHubTreeEntry {
    path: String,
    #[serde(rename = "type")]
    kind: String,
}

/// Test evidence visible from a repository's file list, using the same
/// rules as discovery's scan of a local checkout.  Workflow files are
/// returned separately: their contents decide whether CI runs tests.
pub fn test_evidence_in_paths<'a>(
    entries: impl IntoIterator<Item = (&'a str, bool)>,
) -> (Vec<String>, Vec<String>) {
    let mut evidence = Vec::new();
    let mut workflows = Vec::new();
    for (path, is_dir) in entries {
        let mut segments = path.split('/');
        let skipped = path
            .split('/')
            .any(|segment| crate::discovery::TEST_SCAN_SKIP_DIRS.contains(&segment));
        let name = segments.next_back().unwrap_or(path);
        if path.starts_with(".github/workflows/")
            && !is_dir
            && (name.ends_with(".yml") || name.ends_with(".yaml"))
        {
            workflows.push(path.to_string());
            continue;
        }
        if skipped {
            continue;
        }
        if is_dir {
            if matches!(name, "tests" | "test" | "spec" | "__tests__") {
                evidence.push(format!("test_directory:{path}/"));
            }
        } else if let Some(kind) = crate::discovery::test_file_kind(name) {
            evidence.push(format!("{kind}:{path}"));
        } else if crate::discovery::is_test_runner_config(name) {
            evidence.push(format!("test_config:{path}"));
        }
    }
    evidence.sort();
    evidence.dedup();
    (evidence, workflows)
}

fn github_get(
    client: &Client,
    config: &GitHubDiscoveryConfig,
    url: String,
) -> reqwest::RequestBuilder {
    let mut request = client
        .get(url)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "neuralmimicry-conductor")
        .timeout(Duration::from_secs(config.timeout_seconds.max(1)));
    if let Some(token) = config
        .token
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        request = request.bearer_auth(token);
    }
    request
}

async fn github_json<T: serde::de::DeserializeOwned>(
    client: &Client,
    config: &GitHubDiscoveryConfig,
    url: String,
) -> Result<Option<T>> {
    let response = github_get(client, config, url.clone()).send().await?;
    if response.status() == StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !response.status().is_success() {
        return Err(anyhow!("GitHub returned {} for {url}", response.status()));
    }
    Ok(Some(response.json::<T>().await.context("GitHub response")?))
}

/// Re-check "this repository has no tests" against the repository's
/// default branch on GitHub.
pub async fn repository_tests_check(
    client: &Client,
    config: &GitHubDiscoveryConfig,
    repository: &str,
) -> Refutation {
    match repository_tests_check_inner(client, config, repository).await {
        Ok(refutation) => refutation,
        Err(error) => Refutation::new(
            Verdict::Inconclusive,
            "no_second_path",
            format!("GitHub could not be read for {repository}: {error}"),
            json!({"repository": repository}),
        ),
    }
}

async fn repository_tests_check_inner(
    client: &Client,
    config: &GitHubDiscoveryConfig,
    repository: &str,
) -> Result<Refutation> {
    let (owner, name) = repository
        .split_once('/')
        .filter(|(owner, name)| !owner.is_empty() && !name.is_empty() && !name.contains('/'))
        .ok_or_else(|| anyhow!("not an owner/name repository: {repository}"))?;
    let base = config.api_base_url.trim_end_matches('/');
    let Some(info) =
        github_json::<GitHubRepositoryInfo>(client, config, format!("{base}/repos/{owner}/{name}"))
            .await?
    else {
        return Err(anyhow!("repository not found"));
    };
    let branch = info.default_branch;
    let Some(tree) = github_json::<GitHubTree>(
        client,
        config,
        format!("{base}/repos/{owner}/{name}/git/trees/{branch}?recursive=1"),
    )
    .await?
    else {
        return Err(anyhow!("tree of {branch} not found"));
    };
    let (mut evidence, workflows) = test_evidence_in_paths(
        tree.tree
            .iter()
            .map(|entry| (entry.path.as_str(), entry.kind == "tree")),
    );
    let mut unread = Vec::new();
    for workflow in &workflows {
        let response = github_get(
            client,
            config,
            format!("{base}/repos/{owner}/{name}/contents/{workflow}?ref={branch}"),
        )
        .header("Accept", "application/vnd.github.raw+json")
        .send()
        .await;
        match response {
            Ok(response) if response.status().is_success() => {
                let text = response.text().await.unwrap_or_default();
                if crate::discovery::CI_TEST_COMMANDS
                    .iter()
                    .any(|command| text.contains(command))
                {
                    evidence.push(format!("ci_workflow:{workflow}"));
                }
            }
            _ => unread.push(workflow.clone()),
        }
    }
    let detail = json!({
        "repository": repository,
        "branch": branch,
        "test_evidence": evidence,
        "workflows": workflows,
        "workflows_unread": unread,
        "tree_truncated": tree.truncated,
        "path": "GitHub API: repository tree and workflow files of the default branch",
    });
    Ok(if !evidence.is_empty() {
        Refutation::new(
            Verdict::Refuted,
            "contradicted",
            format!(
                "the evidence says {repository} has no tests, but its default branch {branch} on GitHub has: {}",
                evidence
                    .iter()
                    .take(5)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            detail,
        )
    } else if tree.truncated || !unread.is_empty() {
        Refutation::new(
            Verdict::Inconclusive,
            "no_second_path",
            format!(
                "no test evidence in what GitHub returned for {repository}, but the listing was incomplete"
            ),
            detail,
        )
    } else {
        // Inline tests (for example Rust `#[cfg(test)]`) are not visible
        // from the file list, so absence here does not prove there are none;
        // the claim survives this check, no more.
        Refutation::new(
            Verdict::Upheld,
            "reproduced",
            format!(
                "GitHub's default branch {branch} of {repository} shows no test directories, test files, runner configuration or CI test step either"
            ),
            detail,
        )
    })
}

/// Run every check that applies to `item`.
pub async fn refute(
    client: &Client,
    github: &GitHubDiscoveryConfig,
    item: &WorkItem,
    findings: &[FindingRecord],
    latest_discovery_start: Option<chrono::DateTime<chrono::Utc>>,
) -> Refutation {
    if let Some(stale) = stale_check(item, findings, latest_discovery_start) {
        return stale;
    }
    let action = item.plan.get("action").and_then(Value::as_str);
    let repository = item.plan.get("repository").and_then(Value::as_str);
    if action == Some(TEST_BASELINE_ACTION)
        && let Some(repository) = repository
    {
        if !github.enabled {
            return Refutation::new(
                Verdict::Inconclusive,
                "no_second_path",
                "GitHub discovery is disabled, so the repository cannot be re-checked".to_string(),
                json!({"repository": repository}),
            );
        }
        return repository_tests_check(client, github, repository).await;
    }
    Refutation::new(
        Verdict::Inconclusive,
        "no_second_path",
        format!(
            "no second path yet for the evidence behind {}",
            action.unwrap_or("this work")
        ),
        json!({"action": action}),
    )
}

/// Re-check the evidence behind an approved item and record the verdict.
/// Advisory: errors are returned for logging, never to the approval.
pub async fn challenge_approved_item(
    repository: &dyn ConductorRepository,
    client: &Client,
    github: &GitHubDiscoveryConfig,
    item: &WorkItem,
) -> Result<Verdict> {
    let started = Instant::now();
    let findings = repository.list_findings().await?;
    let latest_discovery_start = repository
        .list_discovery_runs(50)
        .await?
        .into_iter()
        .filter(|run| run.status == RunStatus::Success)
        .map(|run| run.started_at)
        .max();
    let refutation = refute(client, github, item, &findings, latest_discovery_start).await;
    let challenge = NewChallenge {
        id: None,
        subject_kind: "work_item".to_string(),
        subject_ref: item.id.to_string(),
        challenger_id: REFUTER_CHALLENGER.to_string(),
        challenger_version: env!("CARGO_PKG_VERSION").to_string(),
        claim: format!(
            "the evidence behind work item \"{}\" still holds",
            item.title
        ),
        verdict: refutation.verdict,
        evidence: json!({
            "kind": refutation.kind,
            "reason": refutation.reason,
            "detail": refutation.evidence,
        }),
        cost: json!({"wall_s": started.elapsed().as_secs_f64()}),
        created_at: None,
    }
    .into_challenge(CONDUCTOR_RECORDER);
    repository.insert_challenge(&challenge).await?;
    Ok(refutation.verdict)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{FindingSeverity, now_utc};
    use uuid::Uuid;

    fn finding(key: &str, status: FindingStatus, hours_ago: i64) -> FindingRecord {
        let seen = now_utc() - chrono::Duration::hours(hours_ago);
        FindingRecord {
            id: Uuid::new_v4(),
            finding_key: key.to_string(),
            title: key.to_string(),
            summary: String::new(),
            category: "testability".to_string(),
            severity: FindingSeverity::Medium,
            status,
            target_service: Some("conductor".to_string()),
            target_repository: None,
            source_run_id: None,
            confidence_score: 0.84,
            tags: Vec::new(),
            details: json!({}),
            first_seen_at: seen,
            last_seen_at: seen,
            updated_at: seen,
        }
    }

    fn item(plan: Value) -> WorkItem {
        WorkItem::from_new(crate::models::NewWorkItem {
            dedupe_key: None,
            title: "Establish a test baseline".to_string(),
            summary: String::new(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: None,
            priority: None,
            progress_pct: None,
            admin_override: false,
            execution_approved: false,
            verification_required: None,
            tags: vec![],
            plan,
            depends_on: vec![],
            source: Some("planner".to_string()),
            scheduled_for: None,
        })
    }

    #[test]
    fn stale_findings_are_refuted() {
        let open = finding("repository_test_baseline:a/b", FindingStatus::Open, 2);
        let findings = vec![open.clone()];
        let planned = item(json!({"finding_key": open.finding_key}));
        // Reproduced by the latest run: not stale.
        assert!(
            stale_check(
                &planned,
                &findings,
                Some(now_utc() - chrono::Duration::hours(3))
            )
            .is_none()
        );
        // Not seen since the latest run started: stale.
        let stale = stale_check(
            &planned,
            &findings,
            Some(now_utc() - chrono::Duration::hours(1)),
        )
        .expect("stale");
        assert_eq!((stale.verdict, stale.kind), (Verdict::Refuted, "stale"));
        // Gone, or resolved.
        let gone = item(json!({"finding_id": Uuid::new_v4().to_string()}));
        assert_eq!(
            stale_check(&gone, &findings, None).map(|r| r.kind),
            Some("stale")
        );
        let resolved = vec![finding("k", FindingStatus::Resolved, 0)];
        let planned = item(json!({"finding_key": "k"}));
        assert_eq!(
            stale_check(&planned, &resolved, None).map(|r| r.verdict),
            Some(Verdict::Refuted)
        );
        // No finding named: nothing to say.
        assert!(stale_check(&item(json!({})), &findings, None).is_none());
    }

    #[test]
    fn test_evidence_is_read_from_paths_like_the_local_scan() {
        let (evidence, workflows) = test_evidence_in_paths([
            ("src", true),
            ("src/lib.rs", false),
            ("tests", true),
            ("pkg/foo_test.go", false),
            ("web/app.spec.ts", false),
            ("pytest.ini", false),
            ("node_modules/x/test", true),
            ("target/debug/test_x.py", false),
            (".github/workflows/ci.yml", false),
            (".github/workflows/README.md", false),
        ]);
        assert_eq!(
            evidence,
            vec![
                "go_test_file:pkg/foo_test.go",
                "js_test_file:web/app.spec.ts",
                "test_config:pytest.ini",
                "test_directory:tests/",
            ]
        );
        assert_eq!(workflows, vec![".github/workflows/ci.yml"]);
        let (none, _) = test_evidence_in_paths([("src/main.rs", false), ("Cargo.toml", false)]);
        assert!(none.is_empty());
    }

    /// A repository whose only tests are inline and run by CI: the file
    /// list shows none, the workflow does, so the claim is contradicted.
    #[tokio::test]
    async fn a_ci_test_step_contradicts_a_missing_test_baseline() {
        use axum::{Router, extract::Path, routing::get};
        async fn repo() -> axum::Json<Value> {
            axum::Json(json!({"default_branch": "main"}))
        }
        async fn tree() -> axum::Json<Value> {
            axum::Json(json!({"truncated": false, "tree": [
                {"path": "src", "type": "tree"},
                {"path": "src/lib.rs", "type": "blob"},
                {"path": ".github/workflows/ci.yml", "type": "blob"},
            ]}))
        }
        async fn contents(Path(path): Path<String>) -> String {
            assert_eq!(path, ".github/workflows/ci.yml");
            "jobs:\n  rust:\n    steps:\n      - run: cargo test --locked\n".to_string()
        }
        let app = Router::new()
            .route("/repos/acme/widget", get(repo))
            .route("/repos/acme/widget/git/trees/main", get(tree))
            .route("/repos/acme/widget/contents/{*path}", get(contents));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("address");
        tokio::spawn(async move { axum::serve(listener, app).await });
        let config = GitHubDiscoveryConfig {
            enabled: true,
            api_base_url: format!("http://{address}"),
            ..GitHubDiscoveryConfig::default()
        };
        let client = Client::new();
        let refutation = repository_tests_check(&client, &config, "acme/widget").await;
        assert_eq!(
            refutation.verdict,
            Verdict::Refuted,
            "{}",
            refutation.reason
        );
        assert_eq!(refutation.kind, "contradicted");
        assert_eq!(
            refutation.evidence["test_evidence"],
            json!(["ci_workflow:.github/workflows/ci.yml"])
        );
        // Unreachable GitHub: inconclusive, never an error to the caller.
        let offline = GitHubDiscoveryConfig {
            api_base_url: "http://127.0.0.1:9".to_string(),
            timeout_seconds: 1,
            ..config
        };
        let refutation = repository_tests_check(&client, &offline, "acme/widget").await;
        assert_eq!(refutation.verdict, Verdict::Inconclusive);
    }
}
