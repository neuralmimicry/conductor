//! Desired-versus-running version tracking with governed convergence.
//!
//! Every cycle Conductor compares, for each configured target:
//!
//! * what is running, read from Prometheus: kube-state-metrics
//!   `kube_pod_container_info` for Kubernetes workloads, and the
//!   `estate_package_version_info{package,version}` textfile metric for native
//!   packages on hosts;
//! * what is declared, read from a variable in the infrastructure repository of
//!   record (through the GitHub contents API, so the answer never depends on a
//!   stale local checkout);
//! * what has been published, from the GitHub releases API, including how far
//!   the default branch has moved past the newest stable release.
//!
//! Drift becomes a finding and an ordered, one-at-a-time rollout plan with its
//! gates.  In `rollout` mode, Kubernetes targets marked `auto` converge to the
//! declared image through Continuum's compare-and-swap image rollout, followed
//! by a health window and an automatic rollback on failure.  Native targets are
//! planned only: their steps name the adapter Conductor would need.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::RwLock,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use chrono::{DateTime, Timelike, Utc};
use once_cell::sync::Lazy;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    config::ConductorConfig,
    findings::{DetectedFinding, RecommendationSeed},
    integrations::continuum::ContinuumClient,
    models::{
        FindingEvidence, FindingProvenance, FindingRecord, FindingSeverity, FindingStatus,
        ServiceSnapshot, now_utc,
    },
    release::DeploymentTarget,
};

/// Version findings stay below the default auto-queue threshold: convergence
/// is owned by this module, not by a Refiner code-change work item.
const VERSION_FINDING_PRIORITY: i32 = 30;
const ROLLOUT_HISTORY_LIMIT: usize = 50;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VersionTrackingMode {
    /// Report drift and findings only.
    #[default]
    Observe,
    /// Also publish the ordered dry-run rollout plan.
    Plan,
    /// Execute automatic steps for targets marked `rollout: auto`.
    Rollout,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VersionTargetKind {
    #[default]
    KubernetesDeployment,
    NativePackage,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetRollout {
    #[default]
    Plan,
    Auto,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct VersionTrackingConfig {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub mode: VersionTrackingMode,
    /// `owner/name` of the repository that declares desired versions.
    pub desired_repository: Option<String>,
    pub desired_ref: String,
    /// Continuum cluster identity used for Kubernetes rollouts.
    pub cluster_id: String,
    pub rollout: VersionRolloutPolicy,
    pub release_lag: ReleaseLagPolicy,
    pub ai_orchestration: AiOrchestrationHealthConfig,
    pub targets: Vec<VersionTargetConfig>,
}

impl Default for VersionTrackingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval_seconds: 900,
            mode: VersionTrackingMode::Observe,
            desired_repository: None,
            desired_ref: "main".to_string(),
            cluster_id: String::new(),
            rollout: VersionRolloutPolicy::default(),
            release_lag: ReleaseLagPolicy::default(),
            ai_orchestration: AiOrchestrationHealthConfig::default(),
            targets: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct VersionRolloutPolicy {
    pub ready_timeout_seconds: u64,
    pub health_window_seconds: u64,
    pub poll_interval_seconds: u64,
    /// Minimum spacing between automatic rollouts, also applied after start-up.
    pub min_interval_seconds: u64,
    pub max_per_day: usize,
    /// UTC windows `HH:MM-HH:MM` in which no automatic rollout starts.
    pub blocked_windows_utc: Vec<String>,
}

impl Default for VersionRolloutPolicy {
    fn default() -> Self {
        Self {
            ready_timeout_seconds: 900,
            health_window_seconds: 600,
            poll_interval_seconds: 15,
            min_interval_seconds: 1_800,
            max_per_day: 6,
            blocked_windows_utc: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ReleaseLagPolicy {
    /// Report lag when the branch is this many commits past the newest stable release.
    pub max_commits_ahead: u64,
    /// Or when the newest stable release is older than this and the branch has moved.
    pub max_age_days: i64,
}

impl Default for ReleaseLagPolicy {
    fn default() -> Self {
        Self {
            max_commits_ahead: 50,
            max_age_days: 30,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct AiOrchestrationHealthConfig {
    pub enabled: bool,
    /// PromQL range, such as `6h`.
    pub window: String,
    /// Exhausted orchestrations in the window that make a finding.
    pub exhausted_threshold: f64,
}

impl Default for AiOrchestrationHealthConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            window: "6h".to_string(),
            exhausted_threshold: 3.0,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VersionTargetConfig {
    pub key: String,
    #[serde(default)]
    pub service_key: Option<String>,
    #[serde(default)]
    pub kind: VersionTargetKind,
    /// Lower values roll out first.
    #[serde(default = "default_target_order")]
    pub order: i32,
    #[serde(default)]
    pub rollout: TargetRollout,
    #[serde(default)]
    pub desired: Option<DesiredValueConfig>,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub deployment: Option<String>,
    #[serde(default)]
    pub container: Option<String>,
    /// Ask Continuum to refuse the rollout unless it is surge-safe.
    #[serde(default)]
    pub require_zero_unavailable: bool,
    #[serde(default)]
    pub package: Option<String>,
    /// Hosts expected to run a native package; empty means every reporter.
    #[serde(default)]
    pub hosts: Vec<String>,
    #[serde(default)]
    pub latest: Option<LatestReleaseConfig>,
    /// Plain-language prerequisites shown on each plan step.
    #[serde(default)]
    pub gates: Vec<String>,
}

fn default_target_order() -> i32 {
    100
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DesiredValueConfig {
    /// Repository path of a YAML file with top-level variables.
    pub file: String,
    pub var: String,
    /// Optional template; `{value}` is replaced by the variable's value.
    #[serde(default)]
    pub format: Option<String>,
    /// Overrides `desired_repository` for this target.
    #[serde(default)]
    pub repository: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LatestReleaseConfig {
    pub repository: String,
    #[serde(default)]
    pub tag_prefix: Option<String>,
    #[serde(default)]
    pub branch: Option<String>,
}

impl VersionTrackingConfig {
    pub fn normalize(&mut self) -> Result<()> {
        self.interval_seconds = self.interval_seconds.max(60);
        self.rollout.poll_interval_seconds = self.rollout.poll_interval_seconds.clamp(5, 300);
        if !self.enabled {
            return Ok(());
        }
        if self.mode == VersionTrackingMode::Rollout {
            ensure!(
                !self.cluster_id.trim().is_empty(),
                "version_tracking.cluster_id is required in rollout mode"
            );
        }
        for window in &self.rollout.blocked_windows_utc {
            parse_window(window)
                .with_context(|| format!("invalid version_tracking blocked window `{window}`"))?;
        }
        ensure!(
            valid_promql_range(&self.ai_orchestration.window),
            "version_tracking.ai_orchestration.window must look like 30m, 6h or 1d"
        );
        let mut keys = BTreeSet::new();
        for target in &self.targets {
            ensure!(
                valid_key(&target.key),
                "version_tracking target key `{}` must use [a-z0-9_.-]",
                target.key
            );
            ensure!(
                keys.insert(target.key.clone()),
                "duplicate version_tracking target `{}`",
                target.key
            );
            match target.kind {
                VersionTargetKind::KubernetesDeployment => ensure!(
                    [&target.namespace, &target.deployment, &target.container]
                        .iter()
                        .all(|value| value.as_deref().is_some_and(valid_label_value)),
                    "Kubernetes target `{}` needs namespace, deployment and container",
                    target.key
                ),
                VersionTargetKind::NativePackage => ensure!(
                    target.package.as_deref().is_some_and(valid_label_value),
                    "native target `{}` needs a package",
                    target.key
                ),
            }
            if let Some(desired) = &target.desired {
                ensure!(
                    desired.repository.is_some() || self.desired_repository.is_some(),
                    "target `{}` declares a desired value without a repository",
                    target.key
                );
                ensure!(
                    !desired.file.contains("..") && !desired.file.starts_with('/'),
                    "target `{}` desired file must be a repository-relative path",
                    target.key
                );
                if let Some(format) = &desired.format {
                    ensure!(
                        format.contains("{value}"),
                        "target `{}` desired format must contain {{value}}",
                        target.key
                    );
                }
            }
        }
        Ok(())
    }
}

fn valid_key(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 96
        && value
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '_' | '-' | '.'))
}

fn valid_label_value(value: &str) -> bool {
    !value.trim().is_empty()
        && value.len() <= 253
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '+' | '~'))
}

fn valid_promql_range(value: &str) -> bool {
    let Some(unit) = value.chars().last() else {
        return false;
    };
    let digits = &value[..value.len() - unit.len_utf8()];
    matches!(unit, 'm' | 'h' | 'd')
        && !digits.is_empty()
        && digits.chars().all(|c| c.is_ascii_digit())
}

fn parse_window(value: &str) -> Result<(u32, u32)> {
    let (start, end) = value
        .split_once('-')
        .ok_or_else(|| anyhow!("expected HH:MM-HH:MM"))?;
    Ok((parse_minute(start)?, parse_minute(end)?))
}

fn parse_minute(value: &str) -> Result<u32> {
    let (hours, minutes) = value
        .trim()
        .split_once(':')
        .ok_or_else(|| anyhow!("expected HH:MM"))?;
    let hours: u32 = hours.parse()?;
    let minutes: u32 = minutes.parse()?;
    ensure!(hours < 24 && minutes < 60, "time out of range");
    Ok(hours * 60 + minutes)
}

fn in_blocked_window(windows: &[String], now: DateTime<Utc>) -> Option<String> {
    let minute = now.hour() * 60 + now.minute();
    windows.iter().find_map(|window| {
        let (start, end) = parse_window(window).ok()?;
        let inside = if start <= end {
            minute >= start && minute < end
        } else {
            minute >= start || minute < end
        };
        inside.then(|| window.clone())
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DriftStatus {
    InSync,
    Drift,
    Unobserved,
    DesiredUnknown,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InstanceAssessment {
    pub instance: String,
    pub running: Vec<String>,
    pub status: DriftStatus,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReleaseInfo {
    pub repository: String,
    pub tag: String,
    pub published_at: Option<DateTime<Utc>>,
    pub prerelease: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TargetAssessment {
    pub key: String,
    pub service_key: Option<String>,
    pub kind: VersionTargetKind,
    pub desired: Option<String>,
    pub desired_source: Option<String>,
    pub desired_error: Option<String>,
    pub instances: Vec<InstanceAssessment>,
    pub status: DriftStatus,
    pub latest_release: Option<ReleaseInfo>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReleaseLagAssessment {
    pub repository: String,
    pub branch: String,
    pub latest_stable_tag: Option<String>,
    pub latest_stable_published_at: Option<DateTime<Utc>>,
    pub age_days: Option<i64>,
    pub commits_ahead: Option<u64>,
    pub lagging: bool,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AiOrchestrationAssessment {
    pub window: String,
    pub exhausted: f64,
    pub fallbacks: f64,
    pub slowest_failing_profiles: Vec<Value>,
    pub unhealthy: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RolloutStep {
    pub position: usize,
    pub target: String,
    pub instance: String,
    pub from: Vec<String>,
    pub to: String,
    pub executor: String,
    pub automatic: bool,
    pub gates: Vec<String>,
    pub blockers: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RolloutRecord {
    pub id: Uuid,
    pub target: String,
    pub from: String,
    pub to: String,
    pub request_id: String,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub outcome: String,
    pub detail: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VersionDriftReport {
    pub generated_at: DateTime<Utc>,
    pub mode: VersionTrackingMode,
    pub targets: Vec<TargetAssessment>,
    pub release_lag: Vec<ReleaseLagAssessment>,
    pub ai_orchestration: Option<AiOrchestrationAssessment>,
    pub plan: Vec<RolloutStep>,
    pub rollouts: Vec<RolloutRecord>,
    pub errors: Vec<String>,
}

static LATEST_REPORT: Lazy<RwLock<Option<VersionDriftReport>>> = Lazy::new(|| RwLock::new(None));
static STARTED_AT: Lazy<DateTime<Utc>> = Lazy::new(now_utc);

pub fn latest_report() -> Option<VersionDriftReport> {
    LATEST_REPORT.read().ok().and_then(|guard| guard.clone())
}

fn store_report(report: VersionDriftReport) {
    if let Ok(mut guard) = LATEST_REPORT.write() {
        *guard = Some(report);
    }
}

/// Status payload for `GET /api/v1/version-drift`.
pub fn status_payload(config: &ConductorConfig) -> Value {
    json!({
        "enabled": config.version_tracking.enabled,
        "mode": config.version_tracking.mode,
        "interval_seconds": config.version_tracking.interval_seconds,
        "report": latest_report(),
    })
}

/// Normalise package versions so Debian `~` pre-release markers and epochs
/// compare equal to the dotted versions used in configuration.
pub fn normalize_version(value: &str) -> String {
    let value = value.trim();
    let value = match value.split_once(':') {
        Some((epoch, rest)) if !epoch.is_empty() && epoch.chars().all(|c| c.is_ascii_digit()) => {
            rest
        }
        _ => value,
    };
    value.replace('~', ".")
}

fn image_digest(value: &str) -> Option<&str> {
    value
        .rsplit_once("@sha256:")
        .map(|(_, digest)| digest)
        .filter(|digest| digest.len() == 64 && digest.chars().all(|c| c.is_ascii_hexdigit()))
}

/// A running image matches the declared one when the references are equal or
/// both name the same content digest.
pub fn image_matches(running_spec: &str, running_id: &str, desired: &str) -> bool {
    if running_spec == desired {
        return true;
    }
    match image_digest(desired) {
        Some(digest) => {
            image_digest(running_spec) == Some(digest) || image_digest(running_id) == Some(digest)
        }
        None => false,
    }
}

/// Pods of Deployment `name` are `<name>-<replicaset hash>-<pod suffix>`.
pub fn pod_belongs_to_deployment(pod: &str, deployment: &str) -> bool {
    let Some(rest) = pod
        .strip_prefix(deployment)
        .and_then(|r| r.strip_prefix('-'))
    else {
        return false;
    };
    let parts = rest.split('-').collect::<Vec<_>>();
    parts.len() == 2
        && parts
            .iter()
            .all(|part| !part.is_empty() && part.chars().all(|c| c.is_ascii_alphanumeric()))
}

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

type Series = Vec<(BTreeMap<String, String>, f64)>;

async fn prometheus_vector(
    client: &Client,
    config: &ConductorConfig,
    base_url: &str,
    query: &str,
) -> Result<Series> {
    let request = client
        .get(format!("{}/api/v1/query", base_url.trim_end_matches('/')))
        .query(&[("query", query)]);
    let response =
        crate::integrations::apply_external_auth(request, &config.integrations.prometheus)
            .send()
            .await?;
    let payload = crate::integrations::decode_json(response).await?;
    ensure!(
        payload.get("status").and_then(Value::as_str) == Some("success"),
        "Prometheus query failed: {query}"
    );
    let results = payload
        .pointer("/data/result")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("Prometheus returned no result vector for {query}"))?;
    Ok(results
        .iter()
        .filter_map(|row| {
            let labels = row
                .get("metric")?
                .as_object()?
                .iter()
                .filter_map(|(key, value)| Some((key.clone(), value.as_str()?.to_string())))
                .collect::<BTreeMap<_, _>>();
            let value = row
                .pointer("/value/1")
                .and_then(Value::as_str)
                .and_then(|value| value.parse::<f64>().ok())?;
            Some((labels, value))
        })
        .collect())
}

fn prometheus_base_url(config: &ConductorConfig, services: &[ServiceSnapshot]) -> Option<String> {
    config
        .integrations
        .prometheus
        .base_url
        .clone()
        .or_else(|| {
            services
                .iter()
                .find(|service| service.service_key == "prometheus")
                .and_then(|service| {
                    service
                        .internal_url
                        .clone()
                        .or_else(|| service.public_url.clone())
                })
        })
        .map(|value| value.trim_end_matches('/').to_string())
}

fn github_request(
    client: &Client,
    config: &ConductorConfig,
    path: &str,
) -> reqwest::RequestBuilder {
    let mut request = client
        .get(format!(
            "{}/{}",
            config.discovery.github.api_base_url.trim_end_matches('/'),
            path.trim_start_matches('/')
        ))
        .header("User-Agent", "neuralmimicry-conductor");
    if let Some(token) = config
        .discovery
        .github
        .token
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        request = request.bearer_auth(token);
    }
    request
}

async fn github_json(client: &Client, config: &ConductorConfig, path: &str) -> Result<Value> {
    let response = github_request(client, config, path)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await?;
    crate::integrations::decode_json(response).await
}

async fn github_raw(
    client: &Client,
    config: &ConductorConfig,
    repository: &str,
    file: &str,
    git_ref: &str,
) -> Result<String> {
    let path = format!("repos/{repository}/contents/{file}");
    let response = github_request(client, config, &path)
        .query(&[("ref", git_ref)])
        .header("Accept", "application/vnd.github.raw")
        .send()
        .await?;
    let status = response.status();
    ensure!(
        status.is_success(),
        "GitHub returned {status} for {repository}:{file}"
    );
    Ok(response.text().await?)
}

/// Read one top-level YAML variable.  Templated values are refused: only a
/// literal declaration can be compared with what is running.
pub fn desired_from_yaml(text: &str, var: &str, format: Option<&str>) -> Result<String> {
    let document: serde_yaml::Value = serde_yaml::from_str(text)?;
    let value = document
        .get(var)
        .ok_or_else(|| anyhow!("variable `{var}` is not declared"))?;
    let raw = match value {
        serde_yaml::Value::String(text) => text.trim().to_string(),
        serde_yaml::Value::Number(number) => number.to_string(),
        _ => bail!("variable `{var}` is not a scalar"),
    };
    ensure!(!raw.is_empty(), "variable `{var}` is empty");
    ensure!(
        !raw.contains("{{") && !raw.contains("{%"),
        "variable `{var}` is templated; declare a literal value"
    );
    Ok(match format {
        Some(format) => format.replace("{value}", &raw),
        None => raw,
    })
}

async fn resolve_desired(
    client: &Client,
    config: &ConductorConfig,
    target: &VersionTargetConfig,
    files: &mut BTreeMap<(String, String), Result<String, String>>,
) -> (Option<String>, Option<String>, Option<String>) {
    let Some(desired) = &target.desired else {
        return (None, None, None);
    };
    let tracking = &config.version_tracking;
    let Some(repository) = desired
        .repository
        .clone()
        .or_else(|| tracking.desired_repository.clone())
    else {
        return (None, None, Some("no desired repository".to_string()));
    };
    let key = (repository.clone(), desired.file.clone());
    if !files.contains_key(&key) {
        let fetched = github_raw(
            client,
            config,
            &repository,
            &desired.file,
            &tracking.desired_ref,
        )
        .await
        .map_err(|error| error.to_string());
        files.insert(key.clone(), fetched);
    }
    let source = format!(
        "{repository}@{}:{}#{}",
        tracking.desired_ref, desired.file, desired.var
    );
    match files.get(&key) {
        Some(Ok(text)) => match desired_from_yaml(text, &desired.var, desired.format.as_deref()) {
            Ok(value) => (Some(value), Some(source), None),
            Err(error) => (None, Some(source), Some(error.to_string())),
        },
        Some(Err(error)) => (None, Some(source), Some(error.clone())),
        None => (
            None,
            Some(source),
            Some("desired file unavailable".to_string()),
        ),
    }
}

async fn observe_target(
    client: &Client,
    config: &ConductorConfig,
    prometheus: &str,
    target: &VersionTargetConfig,
    desired: Option<&str>,
) -> Result<Vec<InstanceAssessment>> {
    match target.kind {
        VersionTargetKind::KubernetesDeployment => {
            let namespace = target.namespace.as_deref().unwrap_or_default();
            let deployment = target.deployment.as_deref().unwrap_or_default();
            let container = target.container.as_deref().unwrap_or_default();
            let query = format!(
                "kube_pod_container_info{{namespace=\"{}\",container=\"{}\"}}",
                escape_label(namespace),
                escape_label(container)
            );
            let series = prometheus_vector(client, config, prometheus, &query).await?;
            let pods = series
                .iter()
                .filter(|(labels, _)| {
                    labels
                        .get("pod")
                        .is_some_and(|pod| pod_belongs_to_deployment(pod, deployment))
                })
                .collect::<Vec<_>>();
            let running = pods
                .iter()
                .filter_map(|(labels, _)| labels.get("image_spec").cloned())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            let status = if pods.is_empty() {
                DriftStatus::Unobserved
            } else if let Some(desired) = desired {
                if pods.iter().all(|(labels, _)| {
                    image_matches(
                        labels
                            .get("image_spec")
                            .map(String::as_str)
                            .unwrap_or_default(),
                        labels
                            .get("image_id")
                            .map(String::as_str)
                            .unwrap_or_default(),
                        desired,
                    )
                }) {
                    DriftStatus::InSync
                } else {
                    DriftStatus::Drift
                }
            } else {
                DriftStatus::DesiredUnknown
            };
            Ok(vec![InstanceAssessment {
                instance: format!("{namespace}/{deployment}"),
                running,
                status,
            }])
        }
        VersionTargetKind::NativePackage => {
            let package = target.package.as_deref().unwrap_or_default();
            let query = format!(
                "estate_package_version_info{{package=\"{}\"}}",
                escape_label(package)
            );
            let series = prometheus_vector(client, config, prometheus, &query).await?;
            let mut by_host: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
            for (labels, _) in &series {
                let host = labels
                    .get("host")
                    .or_else(|| labels.get("instance"))
                    .cloned()
                    .unwrap_or_default();
                if host.is_empty() || (!target.hosts.is_empty() && !target.hosts.contains(&host)) {
                    continue;
                }
                if let Some(version) = labels.get("version") {
                    by_host.entry(host).or_default().insert(version.clone());
                }
            }
            for host in &target.hosts {
                by_host.entry(host.clone()).or_default();
            }
            Ok(by_host
                .into_iter()
                .map(|(host, versions)| {
                    let running = versions.into_iter().collect::<Vec<_>>();
                    let status = if running.is_empty() {
                        DriftStatus::Unobserved
                    } else if let Some(desired) = desired {
                        let desired = normalize_version(desired);
                        if running.iter().all(|v| normalize_version(v) == desired) {
                            DriftStatus::InSync
                        } else {
                            DriftStatus::Drift
                        }
                    } else {
                        DriftStatus::DesiredUnknown
                    };
                    InstanceAssessment {
                        instance: host,
                        running,
                        status,
                    }
                })
                .collect())
        }
    }
}

fn aggregate_status(instances: &[InstanceAssessment], desired_known: bool) -> DriftStatus {
    if !desired_known {
        return DriftStatus::DesiredUnknown;
    }
    if instances.iter().any(|i| i.status == DriftStatus::Drift) {
        DriftStatus::Drift
    } else if instances.is_empty()
        || instances
            .iter()
            .any(|i| i.status == DriftStatus::Unobserved)
    {
        DriftStatus::Unobserved
    } else {
        DriftStatus::InSync
    }
}

async fn latest_releases(
    client: &Client,
    config: &ConductorConfig,
    latest: &LatestReleaseConfig,
) -> Result<(Option<ReleaseInfo>, Option<ReleaseInfo>)> {
    let payload = github_json(
        client,
        config,
        &format!("repos/{}/releases?per_page=50", latest.repository),
    )
    .await?;
    let prefix = latest.tag_prefix.as_deref().unwrap_or_default();
    let info = |release: &Value| -> Option<ReleaseInfo> {
        let tag = release["tag_name"].as_str()?;
        (release["draft"] != true && tag.starts_with(prefix)).then(|| ReleaseInfo {
            repository: latest.repository.clone(),
            tag: tag.to_string(),
            published_at: release["published_at"]
                .as_str()
                .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&Utc)),
            prerelease: release["prerelease"] == true,
        })
    };
    let releases = payload
        .as_array()
        .ok_or_else(|| anyhow!("GitHub releases payload is not a list"))?
        .iter()
        .filter_map(info)
        .collect::<Vec<_>>();
    let newest = releases.iter().max_by_key(|r| r.published_at).cloned();
    // Frequent build prereleases can push the newest stable release out of the
    // first page; GitHub's `releases/latest` names it directly.
    let stable = match releases
        .iter()
        .filter(|r| !r.prerelease)
        .max_by_key(|r| r.published_at)
    {
        Some(stable) => Some(stable.clone()),
        None => github_json(
            client,
            config,
            &format!("repos/{}/releases/latest", latest.repository),
        )
        .await
        .ok()
        .as_ref()
        .and_then(info)
        .filter(|release| !release.prerelease),
    };
    Ok((newest, stable))
}

async fn assess_release_lag(
    client: &Client,
    config: &ConductorConfig,
    latest: &LatestReleaseConfig,
    stable: Option<ReleaseInfo>,
) -> ReleaseLagAssessment {
    let policy = &config.version_tracking.release_lag;
    let branch = latest.branch.clone().unwrap_or_else(|| "main".to_string());
    let mut assessment = ReleaseLagAssessment {
        repository: latest.repository.clone(),
        branch: branch.clone(),
        latest_stable_tag: stable.as_ref().map(|r| r.tag.clone()),
        latest_stable_published_at: stable.as_ref().and_then(|r| r.published_at),
        age_days: stable
            .as_ref()
            .and_then(|r| r.published_at)
            .map(|at| (now_utc() - at).num_days()),
        commits_ahead: None,
        lagging: false,
        error: None,
    };
    let Some(stable) = stable else {
        assessment.lagging = true;
        return assessment;
    };
    match github_json(
        client,
        config,
        &format!(
            "repos/{}/compare/{}...{}",
            latest.repository, stable.tag, branch
        ),
    )
    .await
    {
        Ok(compare) => assessment.commits_ahead = compare["ahead_by"].as_u64(),
        Err(error) => assessment.error = Some(error.to_string()),
    }
    let ahead = assessment.commits_ahead.unwrap_or(0);
    assessment.lagging = ahead > policy.max_commits_ahead
        || (ahead > 0 && assessment.age_days.unwrap_or(0) > policy.max_age_days);
    assessment
}

async fn assess_ai_orchestration(
    client: &Client,
    config: &ConductorConfig,
    prometheus: &str,
) -> Result<AiOrchestrationAssessment> {
    let settings = &config.version_tracking.ai_orchestration;
    let window = settings.window.as_str();
    let scalar = |series: Series| series.iter().map(|(_, value)| *value).sum::<f64>();
    let exhausted = scalar(
        prometheus_vector(
            client,
            config,
            prometheus,
            &format!(
                "sum(increase(gail_api_issue_occurrences_total{{category=\"orchestration_exhausted\"}}[{window}]))"
            ),
        )
        .await?,
    );
    let fallbacks = scalar(
        prometheus_vector(
            client,
            config,
            prometheus,
            &format!(
                "sum(increase(gail_orchestration_events_total{{event=\"fallback\"}}[{window}]))"
            ),
        )
        .await?,
    );
    let slowest = prometheus_vector(
        client,
        config,
        prometheus,
        "topk(5, max by (request_profile) (gail_provider_request_profile_failure_latency_average_ms))",
    )
    .await
    .unwrap_or_default()
    .into_iter()
    .map(|(labels, value)| {
        json!({
            "request_profile": labels.get("request_profile"),
            "failure_latency_average_ms": value,
        })
    })
    .collect::<Vec<_>>();
    Ok(AiOrchestrationAssessment {
        window: window.to_string(),
        exhausted,
        fallbacks,
        slowest_failing_profiles: slowest,
        unhealthy: exhausted >= settings.exhausted_threshold,
    })
}

/// Build the ordered plan: lower `order` first, one instance per step, each
/// step gated on the previous one finishing healthy.
pub fn build_plan(
    tracking: &VersionTrackingConfig,
    assessments: &[TargetAssessment],
) -> Vec<RolloutStep> {
    let mut targets = tracking.targets.iter().collect::<Vec<_>>();
    targets.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.key.cmp(&b.key)));
    let mut steps = Vec::new();
    for target in targets {
        let Some(assessment) = assessments.iter().find(|a| a.key == target.key) else {
            continue;
        };
        let Some(desired) = assessment.desired.clone() else {
            continue;
        };
        for instance in assessment
            .instances
            .iter()
            .filter(|i| i.status == DriftStatus::Drift)
        {
            let mut gates = vec![
                "previous step finished healthy".to_string(),
                "target healthy before the change".to_string(),
                "health window passes after the change, otherwise roll back".to_string(),
            ];
            gates.extend(target.gates.iter().cloned());
            let mut blockers = Vec::new();
            let (executor, automatic) = match target.kind {
                VersionTargetKind::KubernetesDeployment => {
                    if instance.running.len() != 1 {
                        blockers.push(
                            "pods run more than one image; wait for the current rollout"
                                .to_string(),
                        );
                    }
                    if image_digest(&desired).is_none() {
                        blockers.push(
                            "declared image is not digest-pinned; automatic rollout needs a digest"
                                .to_string(),
                        );
                    }
                    if target.rollout != TargetRollout::Auto {
                        blockers.push("target is plan-only (rollout: plan)".to_string());
                    }
                    if tracking.mode != VersionTrackingMode::Rollout {
                        blockers.push("version tracking is not in rollout mode".to_string());
                    }
                    ("continuum_image_rollout", blockers.is_empty())
                }
                VersionTargetKind::NativePackage => {
                    blockers.push(
                        "no native package adapter: needs a per-host install runner with drain, owner-backup and memory-fit gates"
                            .to_string(),
                    );
                    ("native_package_install", false)
                }
            };
            steps.push(RolloutStep {
                position: steps.len() + 1,
                target: target.key.clone(),
                instance: instance.instance.clone(),
                from: instance.running.clone(),
                to: desired.clone(),
                executor: executor.to_string(),
                automatic,
                gates,
                blockers,
            });
        }
    }
    steps
}

fn rollout_budget_blocker(
    policy: &VersionRolloutPolicy,
    history: &[RolloutRecord],
    now: DateTime<Utc>,
) -> Option<String> {
    if let Some(window) = in_blocked_window(&policy.blocked_windows_utc, now) {
        return Some(format!("inside blocked window {window} UTC"));
    }
    let spacing = chrono::Duration::seconds(policy.min_interval_seconds as i64);
    if now - *STARTED_AT < spacing {
        return Some("start-up settle period".to_string());
    }
    if history.iter().any(|r| now - r.started_at < spacing) {
        return Some("minimum interval since the previous rollout".to_string());
    }
    let day = chrono::Duration::hours(24);
    if history.iter().filter(|r| now - r.started_at < day).count() >= policy.max_per_day {
        return Some("daily rollout budget used".to_string());
    }
    None
}

fn deployment_ready(status: &Value, container: &str, image: &str) -> bool {
    status["rollout_complete"] == true
        && status["ready_replicas"].as_u64().is_some_and(|n| n > 0)
        && status["ready_replicas"] == status["desired_replicas"]
        && status["containers"].as_array().is_some_and(|rows| {
            rows.iter()
                .any(|c| c["name"] == container && c["image"] == image)
        })
}

async fn deployment_status(control: &ContinuumClient, target: &DeploymentTarget) -> Result<Value> {
    crate::release::payload(
        control
            .deployment_status(&target.cluster_id, &target.namespace, &target.deployment)
            .await?,
    )
}

async fn wait_healthy(
    control: &ContinuumClient,
    policy: &VersionRolloutPolicy,
    target: &DeploymentTarget,
    image: &str,
) -> Result<()> {
    let poll = Duration::from_secs(policy.poll_interval_seconds);
    let started = Instant::now();
    loop {
        if deployment_ready(
            &deployment_status(control, target).await?,
            &target.container,
            image,
        ) {
            break;
        }
        ensure!(
            started.elapsed().as_secs() < policy.ready_timeout_seconds,
            "deployment did not become ready on {image}"
        );
        tokio::time::sleep(poll).await;
    }
    let window = Instant::now();
    while window.elapsed().as_secs() < policy.health_window_seconds {
        tokio::time::sleep(poll).await;
        ensure!(
            deployment_ready(
                &deployment_status(control, target).await?,
                &target.container,
                image
            ),
            "deployment lost readiness during the health window"
        );
    }
    Ok(())
}

async fn execute_step(
    config: &ConductorConfig,
    control: &ContinuumClient,
    target: &VersionTargetConfig,
    step: &RolloutStep,
) -> RolloutRecord {
    let started_at = now_utc();
    let id = Uuid::new_v4();
    let from = step.from.first().cloned().unwrap_or_default();
    let request_id = format!(
        "version-drift-{}-{}",
        target.key,
        &id.simple().to_string()[..12]
    );
    let deployment = DeploymentTarget {
        service_key: target
            .service_key
            .clone()
            .unwrap_or_else(|| target.key.clone()),
        cluster_id: config.version_tracking.cluster_id.clone(),
        namespace: target.namespace.clone().unwrap_or_default(),
        deployment: target.deployment.clone().unwrap_or_default(),
        container: target.container.clone().unwrap_or_default(),
        expected_image: from.clone(),
    };
    let policy = &config.version_tracking.rollout;
    let change_id = format!("version-drift-{}", target.key);
    let outcome: Result<()> = async {
        ensure!(
            deployment_ready(
                &deployment_status(control, &deployment).await?,
                &deployment.container,
                &from
            ),
            "target is not healthy on its current image; not changing it"
        );
        crate::release::payload(
            control
                .rollout_image(
                    &deployment,
                    &step.to,
                    &from,
                    &request_id,
                    &change_id,
                    target.require_zero_unavailable,
                )
                .await?,
        )?;
        wait_healthy(control, policy, &deployment, &step.to).await
    }
    .await;
    let (outcome, detail) = match outcome {
        Ok(()) => (
            "converged".to_string(),
            "healthy after the health window".to_string(),
        ),
        Err(error) => {
            let current = deployment_status(control, &deployment).await.ok();
            let changed = current.as_ref().is_some_and(|status| {
                status["containers"].as_array().is_some_and(|rows| {
                    rows.iter().any(|c| {
                        c["name"] == deployment.container.as_str() && c["image"] == step.to.as_str()
                    })
                })
            });
            if !changed {
                (
                    "refused".to_string(),
                    format!("no change was made: {error}"),
                )
            } else {
                let rollback = async {
                    crate::release::payload(
                        control
                            .rollout_image(
                                &deployment,
                                &from,
                                &step.to,
                                &format!("{request_id}-rollback"),
                                &change_id,
                                target.require_zero_unavailable,
                            )
                            .await?,
                    )?;
                    wait_healthy(control, policy, &deployment, &from).await
                }
                .await;
                match rollback {
                    Ok(()) => (
                        "rolled_back".to_string(),
                        format!("rolled back to the previous image and verified: {error}"),
                    ),
                    Err(rollback_error) => (
                        "rollback_failed".to_string(),
                        format!("{error}; rollback also failed: {rollback_error}"),
                    ),
                }
            }
        }
    };
    RolloutRecord {
        id,
        target: target.key.clone(),
        from,
        to: step.to.clone(),
        request_id,
        started_at,
        finished_at: now_utc(),
        outcome,
        detail,
    }
}

/// One full assessment cycle, optionally followed by at most one automatic step.
pub async fn run_cycle(
    client: &Client,
    config: &ConductorConfig,
    services: &[ServiceSnapshot],
) -> Result<VersionDriftReport> {
    Lazy::force(&STARTED_AT);
    let tracking = &config.version_tracking;
    let previous = latest_report();
    let mut history = previous.map(|report| report.rollouts).unwrap_or_default();
    let mut errors = Vec::new();
    let prometheus = prometheus_base_url(config, services);
    if prometheus.is_none() {
        errors.push("no Prometheus base URL; running versions are unobserved".to_string());
    }

    let mut files = BTreeMap::new();
    let mut releases: BTreeMap<String, (Option<ReleaseInfo>, Option<ReleaseInfo>)> =
        BTreeMap::new();
    let mut assessments = Vec::new();
    for target in &tracking.targets {
        let (desired, desired_source, desired_error) =
            resolve_desired(client, config, target, &mut files).await;
        let instances = match &prometheus {
            Some(base) => {
                match observe_target(client, config, base, target, desired.as_deref()).await {
                    Ok(instances) => instances,
                    Err(error) => {
                        errors.push(format!("{}: {error}", target.key));
                        Vec::new()
                    }
                }
            }
            None => Vec::new(),
        };
        let latest_release = match &target.latest {
            Some(latest) => {
                if !releases.contains_key(&latest.repository) {
                    match latest_releases(client, config, latest).await {
                        Ok(found) => {
                            releases.insert(latest.repository.clone(), found);
                        }
                        Err(error) => {
                            errors.push(format!("{}: releases: {error}", latest.repository))
                        }
                    }
                }
                releases
                    .get(&latest.repository)
                    .and_then(|(newest, _)| newest.clone())
            }
            None => None,
        };
        assessments.push(TargetAssessment {
            key: target.key.clone(),
            service_key: target.service_key.clone(),
            kind: target.kind,
            status: aggregate_status(&instances, desired.is_some()),
            desired,
            desired_source,
            desired_error,
            instances,
            latest_release,
        });
    }

    let mut release_lag = Vec::new();
    let mut seen = BTreeSet::new();
    for target in &tracking.targets {
        let Some(latest) = &target.latest else {
            continue;
        };
        if !seen.insert(latest.repository.clone()) {
            continue;
        }
        if let Some((_, stable)) = releases.get(&latest.repository) {
            release_lag.push(assess_release_lag(client, config, latest, stable.clone()).await);
        }
    }

    let ai_orchestration = match (&prometheus, tracking.ai_orchestration.enabled) {
        (Some(base), true) => match assess_ai_orchestration(client, config, base).await {
            Ok(assessment) => Some(assessment),
            Err(error) => {
                errors.push(format!("ai orchestration health: {error}"));
                None
            }
        },
        _ => None,
    };

    let mut plan = if tracking.mode == VersionTrackingMode::Observe {
        Vec::new()
    } else {
        build_plan(tracking, &assessments)
    };

    if tracking.mode == VersionTrackingMode::Rollout {
        let now = now_utc();
        let budget = rollout_budget_blocker(&tracking.rollout, &history, now);
        if let Some(position) = plan.iter().position(|step| step.automatic) {
            if let Some(reason) = budget {
                plan[position].blockers.push(format!("waiting: {reason}"));
            } else if let Some(target) = tracking
                .targets
                .iter()
                .find(|t| t.key == plan[position].target)
            {
                match ContinuumClient::from_sources(
                    &config.integrations.continuum,
                    services.iter().find(|s| s.service_key == "continuum"),
                )
                .await
                {
                    Ok(Some(control)) => {
                        let record = execute_step(config, &control, target, &plan[position]).await;
                        tracing::info!(
                            target = %record.target,
                            outcome = %record.outcome,
                            detail = %record.detail,
                            "version drift rollout step finished"
                        );
                        history.push(record);
                    }
                    Ok(None) => errors.push("Continuum integration is disabled".to_string()),
                    Err(error) => errors.push(format!("Continuum unavailable: {error}")),
                }
            }
        }
    }
    if history.len() > ROLLOUT_HISTORY_LIMIT {
        let excess = history.len() - ROLLOUT_HISTORY_LIMIT;
        history.drain(..excess);
    }

    let report = VersionDriftReport {
        generated_at: now_utc(),
        mode: tracking.mode,
        targets: assessments,
        release_lag,
        ai_orchestration,
        plan,
        rollouts: history,
        errors,
    };
    store_report(report.clone());
    Ok(report)
}

#[allow(clippy::too_many_arguments)]
fn detected(
    existing: &BTreeMap<&str, &FindingRecord>,
    key: String,
    title: String,
    summary: String,
    severity: FindingSeverity,
    target_service: Option<String>,
    tags: Vec<String>,
    details: Value,
    evidence_summary: String,
    action: &str,
) -> DetectedFinding {
    let now = now_utc();
    let previous = existing.get(key.as_str()).copied();
    let id = previous.map(|f| f.id).unwrap_or_else(Uuid::new_v4);
    let finding = FindingRecord {
        id,
        finding_key: key.clone(),
        title: title.clone(),
        summary: summary.clone(),
        category: "delivery".to_string(),
        severity,
        status: previous.map(|f| f.status).unwrap_or(FindingStatus::Open),
        target_service: target_service.clone(),
        target_repository: None,
        source_run_id: None,
        confidence_score: 0.95,
        tags: tags.clone(),
        details: details.clone(),
        first_seen_at: previous.map(|f| f.first_seen_at).unwrap_or(now),
        last_seen_at: now,
        updated_at: now,
    };
    DetectedFinding {
        evidence: vec![FindingEvidence {
            id: Uuid::new_v4(),
            finding_id: id,
            evidence_type: "version_observation".to_string(),
            source_kind: "prometheus_and_github".to_string(),
            source_ref: key.clone(),
            summary: evidence_summary,
            payload: details.clone(),
            collected_at: now,
        }],
        provenance: vec![FindingProvenance {
            id: Uuid::new_v4(),
            finding_id: id,
            stage: "analysis".to_string(),
            origin: "deterministic_rule".to_string(),
            component: "conductor.version_drift".to_string(),
            detail: action.to_string(),
            confidence_score: Some(0.95),
            payload: json!({}),
            recorded_at: now,
        }],
        recommendation: RecommendationSeed {
            dedupe_key: key,
            title,
            summary,
            target_service,
            priority: VERSION_FINDING_PRIORITY,
            tags,
            plan: json!({"kind": "version_drift", "action": action, "details": details}),
            depends_on: Vec::new(),
        },
        finding,
    }
}

/// Findings for the latest report, merged into each planning cycle so they
/// survive the planner's replacement of the finding set.
pub fn detected_findings(existing_findings: &[FindingRecord]) -> Vec<DetectedFinding> {
    let Some(report) = latest_report() else {
        return Vec::new();
    };
    let existing = existing_findings
        .iter()
        .map(|f| (f.finding_key.as_str(), f))
        .collect::<BTreeMap<_, _>>();
    let mut findings = Vec::new();
    for target in &report.targets {
        let drifted = target
            .instances
            .iter()
            .filter(|i| i.status == DriftStatus::Drift)
            .collect::<Vec<_>>();
        if drifted.is_empty() {
            continue;
        }
        let desired = target.desired.clone().unwrap_or_default();
        let step = report.plan.iter().find(|s| s.target == target.key);
        let instances = drifted
            .iter()
            .map(|i| format!("{} runs {}", i.instance, i.running.join(", ")))
            .collect::<Vec<_>>();
        findings.push(detected(
            &existing,
            format!("version_drift:{}", target.key),
            format!("{} is not running its declared version", target.key),
            format!(
                "{} of {} instance(s) differ from the declared {desired}: {}.",
                drifted.len(),
                target.instances.len(),
                instances.join("; ")
            ),
            FindingSeverity::Medium,
            target.service_key.clone(),
            vec!["delivery".into(), "version_drift".into()],
            json!({"target": target, "plan_step": step}),
            format!("{} drifted instance(s)", drifted.len()),
            if step.is_some_and(|s| s.automatic) {
                "automatic_convergence"
            } else {
                "planned_convergence"
            },
        ));
    }
    for lag in report.release_lag.iter().filter(|lag| lag.lagging) {
        let key_name = lag.repository.replace('/', "_").to_ascii_lowercase();
        findings.push(detected(
            &existing,
            format!("release_lag:{key_name}"),
            format!("{} has unreleased work", lag.repository),
            match &lag.latest_stable_tag {
                Some(tag) => format!(
                    "{} is {} commit(s) ahead of the newest stable release {tag} ({} day(s) old).",
                    lag.branch,
                    lag.commits_ahead
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| "?".into()),
                    lag.age_days.unwrap_or_default()
                ),
                None => format!("{} has no stable release.", lag.repository),
            },
            FindingSeverity::Low,
            None,
            vec!["delivery".into(), "release_lag".into()],
            json!({"release_lag": lag}),
            "release lag".to_string(),
            "publish_stable_release",
        ));
    }
    if let Some(ai) = report.ai_orchestration.as_ref().filter(|ai| ai.unhealthy) {
        findings.push(detected(
            &existing,
            "ai_orchestration_exhausted".to_string(),
            "AI orchestration is exhausting every provider".to_string(),
            format!(
                "Gail exhausted orchestration {:.0} time(s) and fell back {:.0} time(s) in {}. Callers that cap output below a reasoning model's thinking budget, or time out before the provider finishes, receive degraded fallback plans; Conductor's own planner requests carry a bounded reasoning budget and requeue degraded plans with backoff.",
                ai.exhausted, ai.fallbacks, ai.window
            ),
            FindingSeverity::High,
            Some("gail".to_string()),
            vec!["ai".into(), "reliability".into()],
            json!({"ai_orchestration": ai}),
            "orchestration exhausted".to_string(),
            "raise_caller_output_budget_and_timeout",
        ));
    }
    findings
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn package_versions_compare_across_debian_markers() {
        assert_eq!(
            normalize_version("0.1.79~dev.925.abc1234"),
            normalize_version("0.1.79.dev.925.abc1234")
        );
        assert_eq!(normalize_version("2:1.2~rc1"), "1.2.rc1");
        assert_ne!(
            normalize_version("0.1.78~dev.876.def5678"),
            normalize_version("0.1.79.dev.925.abc1234")
        );
    }

    #[test]
    fn images_match_by_reference_or_digest() {
        let digest = "a".repeat(64);
        let desired = format!("registry.example/app@sha256:{digest}");
        assert!(image_matches(&desired, "", &desired));
        assert!(image_matches(
            "registry.example/app:v1",
            &format!("registry.example/app@sha256:{digest}"),
            &desired
        ));
        assert!(!image_matches(
            &format!("registry.example/app@sha256:{}", "b".repeat(64)),
            "",
            &desired
        ));
        assert!(image_matches(
            "registry.example/app:v2",
            "",
            "registry.example/app:v2"
        ));
    }

    #[test]
    fn pods_are_attributed_to_the_exact_deployment() {
        assert!(pod_belongs_to_deployment("app-5c74d47854-bjgz8", "app"));
        assert!(!pod_belongs_to_deployment(
            "app-worker-5c74d47854-bjgz8",
            "app"
        ));
        assert!(pod_belongs_to_deployment(
            "app-worker-5c74d47854-bjgz8",
            "app-worker"
        ));
        assert!(!pod_belongs_to_deployment("other-5c74d47854-bjgz8", "app"));
    }

    #[test]
    fn desired_values_are_literal_and_formatted() {
        let text = "image: \"registry.example/app@sha256:abc\"\ncommit: 0123abc\ntemplated: \"{{ other }}\"\n";
        assert_eq!(
            desired_from_yaml(text, "image", None).unwrap(),
            "registry.example/app@sha256:abc"
        );
        assert_eq!(
            desired_from_yaml(text, "commit", Some("registry.example/app:{value}-arm64")).unwrap(),
            "registry.example/app:0123abc-arm64"
        );
        assert!(desired_from_yaml(text, "templated", None).is_err());
        assert!(desired_from_yaml(text, "missing", None).is_err());
    }

    #[test]
    fn blocked_windows_wrap_midnight() {
        let at = |h: u32, m: u32| {
            DateTime::parse_from_rfc3339(&format!("2026-01-01T{h:02}:{m:02}:00Z"))
                .unwrap()
                .with_timezone(&Utc)
        };
        let windows = vec!["23:40-00:20".to_string(), "05:40-06:20".to_string()];
        assert!(in_blocked_window(&windows, at(23, 50)).is_some());
        assert!(in_blocked_window(&windows, at(0, 10)).is_some());
        assert!(in_blocked_window(&windows, at(6, 0)).is_some());
        assert!(in_blocked_window(&windows, at(3, 0)).is_none());
        assert!(parse_window("25:00-01:00").is_err());
    }

    fn k8s_target(key: &str, order: i32, rollout: TargetRollout) -> VersionTargetConfig {
        VersionTargetConfig {
            key: key.to_string(),
            service_key: Some(key.to_string()),
            kind: VersionTargetKind::KubernetesDeployment,
            order,
            rollout,
            desired: None,
            namespace: Some(key.to_string()),
            deployment: Some(key.to_string()),
            container: Some(key.to_string()),
            require_zero_unavailable: false,
            package: None,
            hosts: Vec::new(),
            latest: None,
            gates: Vec::new(),
        }
    }

    fn drifted(
        key: &str,
        kind: VersionTargetKind,
        desired: &str,
        running: &[&str],
    ) -> TargetAssessment {
        TargetAssessment {
            key: key.to_string(),
            service_key: None,
            kind,
            desired: Some(desired.to_string()),
            desired_source: None,
            desired_error: None,
            instances: vec![InstanceAssessment {
                instance: format!("{key}-0"),
                running: running.iter().map(|s| s.to_string()).collect(),
                status: DriftStatus::Drift,
            }],
            status: DriftStatus::Drift,
            latest_release: None,
        }
    }

    #[test]
    fn plan_orders_targets_and_only_automates_safe_kubernetes_steps() {
        let digest = format!("registry.example/app@sha256:{}", "c".repeat(64));
        let mut native = k8s_target("native", 50, TargetRollout::Auto);
        native.kind = VersionTargetKind::NativePackage;
        native.package = Some("pkg".into());
        let tracking = VersionTrackingConfig {
            enabled: true,
            mode: VersionTrackingMode::Rollout,
            cluster_id: "cluster".into(),
            targets: vec![
                k8s_target("second", 20, TargetRollout::Auto),
                k8s_target("first", 10, TargetRollout::Auto),
                k8s_target("plan-only", 30, TargetRollout::Plan),
                native,
            ],
            ..VersionTrackingConfig::default()
        };
        let assessments = vec![
            drifted(
                "second",
                VersionTargetKind::KubernetesDeployment,
                &digest,
                &["old"],
            ),
            drifted(
                "first",
                VersionTargetKind::KubernetesDeployment,
                "registry.example/app:tag",
                &["old"],
            ),
            drifted(
                "plan-only",
                VersionTargetKind::KubernetesDeployment,
                &digest,
                &["old"],
            ),
            drifted(
                "native",
                VersionTargetKind::NativePackage,
                "1.2.3",
                &["1.2.2"],
            ),
        ];
        let plan = build_plan(&tracking, &assessments);
        let order = plan.iter().map(|s| s.target.as_str()).collect::<Vec<_>>();
        assert_eq!(order, ["first", "second", "plan-only", "native"]);
        assert!(!plan[0].automatic, "tag-pinned images are never automatic");
        assert!(plan[1].automatic);
        assert!(!plan[2].automatic);
        assert!(!plan[3].automatic);
        assert!(plan[3].blockers[0].contains("native package adapter"));
    }

    #[test]
    fn rollout_mode_requires_a_cluster() {
        let mut tracking = VersionTrackingConfig {
            enabled: true,
            mode: VersionTrackingMode::Rollout,
            targets: vec![k8s_target("app", 1, TargetRollout::Auto)],
            ..VersionTrackingConfig::default()
        };
        assert!(tracking.normalize().is_err());
        tracking.cluster_id = "cluster".into();
        assert!(tracking.normalize().is_ok());
        tracking.targets[0].namespace = None;
        assert!(tracking.normalize().is_err());
    }
}
