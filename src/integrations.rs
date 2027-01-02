use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::CString,
    fs,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Result, anyhow};
use chrono::{DateTime, Utc};
use futures::future;
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{Connection, Row, postgres::PgConnection};

use crate::{
    config::{
        ConductorConfig, ExternalServiceConfig, PostgresIntegrationConfig, RecoveryTargetConfig,
        SharedStorageIntegrationConfig,
    },
    host_resources::node_snapshots_from_api,
    models::{ProbeResult, ServiceHealth, ServiceSnapshot},
};

pub mod atlassian;
pub mod continuum;
pub mod refiner;
pub mod tracey;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct GitHubActionsRunEvidence {
    pub id: u64,
    pub name: Option<String>,
    pub status: Option<String>,
    pub conclusion: Option<String>,
    pub html_url: Option<String>,
    pub run_number: Option<u64>,
    pub head_sha: Option<String>,
    pub event: Option<String>,
    pub updated_at: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct GitHubActionsEvidence {
    pub workflow_file: String,
    pub owner: Option<String>,
    pub repository: Option<String>,
    pub branch: Option<String>,
    pub succeeded: bool,
    pub reason: String,
    pub run: Option<GitHubActionsRunEvidence>,
}

#[derive(Debug, Deserialize)]
struct GitHubWorkflowRunsResponse {
    #[serde(default)]
    workflow_runs: Vec<GitHubWorkflowRun>,
}

#[derive(Debug, Deserialize)]
struct GitHubWorkflowRun {
    id: u64,
    name: Option<String>,
    status: Option<String>,
    conclusion: Option<String>,
    html_url: Option<String>,
    run_number: Option<u64>,
    head_sha: Option<String>,
    event: Option<String>,
    updated_at: Option<String>,
}

#[derive(Clone, Debug, Default)]
struct PrometheusJobSummary {
    service_key: Option<String>,
    total_targets: usize,
    down_targets: usize,
    healthy_targets: usize,
    last_errors: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PrometheusDeploymentObservation {
    pub desired_replicas: u32,
    pub available_replicas: u32,
    pub observed_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
struct FilesystemProbeStats {
    bytes_total: u64,
    bytes_free: u64,
    bytes_available: u64,
    inode_total: u64,
    inode_free: u64,
    inode_available: u64,
    read_only: bool,
}

#[derive(Clone, Debug)]
struct MountInfo {
    source: String,
    target: String,
    fs_type: String,
    options: Vec<String>,
}

pub fn build_http_client(timeout_seconds: u64) -> Result<Client> {
    Ok(Client::builder()
        .use_rustls_tls()
        .timeout(Duration::from_secs(timeout_seconds.max(1)))
        .build()?)
}

pub fn github_repository_coordinate(url: &str) -> Option<(String, String)> {
    let trimmed = url.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return None;
    }

    let path = if let Some(rest) = trimmed.strip_prefix("git@") {
        rest.split_once(':')?.1
    } else if let Some(rest) = trimmed.strip_prefix("https://") {
        rest.split_once('/')?.1
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        rest.split_once('/')?.1
    } else {
        return None;
    };

    let mut parts = path.split('/');
    let owner = parts.next()?.trim();
    let repository = parts.next()?.trim().trim_end_matches(".git");
    if owner.is_empty() || repository.is_empty() {
        return None;
    }
    Some((owner.to_string(), repository.to_string()))
}

/// Whether GitHub has a workflow run of exactly this commit that has not ended.
pub async fn github_builds_unfinished(
    client: &Client,
    config: &ConductorConfig,
    owner: &str,
    repository: &str,
    commit_sha: &str,
) -> Result<bool> {
    let base_url = config.discovery.github.api_base_url.trim_end_matches('/');
    let mut request = client
        .get(format!(
            "{base_url}/repos/{owner}/{repository}/actions/runs"
        ))
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "neuralmimicry-conductor")
        .query(&[("head_sha", commit_sha), ("per_page", "100")]);
    if let Some(token) = config
        .discovery
        .github
        .token
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        request = request.bearer_auth(token);
    }
    let runs = request
        .send()
        .await?
        .error_for_status()?
        .json::<GitHubWorkflowRunsResponse>()
        .await?
        .workflow_runs;
    Ok(runs
        .iter()
        .any(|run| run.status.as_deref() != Some("completed")))
}

pub async fn fetch_latest_github_actions_evidence(
    client: &Client,
    config: &ConductorConfig,
    owner: &str,
    repository: &str,
    branch: &str,
    workflow_file: &str,
) -> Result<GitHubActionsEvidence> {
    let workflow_file = workflow_file.trim();
    let branch = branch.trim();
    let base_url = config.discovery.github.api_base_url.trim_end_matches('/');
    let url = format!(
        "{}/repos/{}/{}/actions/workflows/{}/runs",
        base_url, owner, repository, workflow_file
    );

    let mut request = client
        .get(url)
        .header("Accept", "application/vnd.github+json")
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

    let response = request
        .query(&[
            ("branch", branch),
            ("status", "completed"),
            ("per_page", "1"),
        ])
        .send()
        .await?;
    let status = response.status();

    if status == StatusCode::NOT_FOUND {
        return Ok(GitHubActionsEvidence {
            workflow_file: workflow_file.to_string(),
            owner: Some(owner.to_string()),
            repository: Some(repository.to_string()),
            branch: Some(branch.to_string()),
            succeeded: false,
            reason: format!(
                "GitHub Actions workflow {} is missing or has no completed runs for {}/{} on branch {}",
                workflow_file, owner, repository, branch
            ),
            run: None,
        });
    }

    if !status.is_success() {
        let payload = response.json::<Value>().await.unwrap_or_else(|_| json!({}));
        let message = payload
            .get("message")
            .and_then(Value::as_str)
            .or_else(|| payload.get("error").and_then(Value::as_str))
            .unwrap_or("request failed");
        return Err(anyhow!(
            "GitHub Actions query failed with {} for {}/{} on branch {}: {}",
            status,
            owner,
            repository,
            branch,
            message
        ));
    }

    let payload = response.json::<GitHubWorkflowRunsResponse>().await?;
    let run = payload.workflow_runs.into_iter().next();
    let Some(run) = run else {
        return Ok(GitHubActionsEvidence {
            workflow_file: workflow_file.to_string(),
            owner: Some(owner.to_string()),
            repository: Some(repository.to_string()),
            branch: Some(branch.to_string()),
            succeeded: false,
            reason: format!(
                "GitHub Actions workflow {} has no completed runs for {}/{} on branch {}",
                workflow_file, owner, repository, branch
            ),
            run: None,
        });
    };

    let succeeded = run
        .conclusion
        .as_deref()
        .is_some_and(|conclusion| conclusion.eq_ignore_ascii_case("success"));
    let conclusion = run
        .conclusion
        .clone()
        .unwrap_or_else(|| "unknown".to_string());
    let reason = if succeeded {
        format!(
            "GitHub Actions workflow {} succeeded for {}/{} on branch {}",
            workflow_file, owner, repository, branch
        )
    } else {
        format!(
            "GitHub Actions workflow {} concluded with {} for {}/{} on branch {}",
            workflow_file, conclusion, owner, repository, branch
        )
    };

    Ok(GitHubActionsEvidence {
        workflow_file: workflow_file.to_string(),
        owner: Some(owner.to_string()),
        repository: Some(repository.to_string()),
        branch: Some(branch.to_string()),
        succeeded,
        reason,
        run: Some(GitHubActionsRunEvidence {
            id: run.id,
            name: run.name,
            status: run.status,
            conclusion: run.conclusion,
            html_url: run.html_url,
            run_number: run.run_number,
            head_sha: run.head_sha,
            event: run.event,
            updated_at: run.updated_at,
        }),
    })
}

/// Probe one service within `discovery.probe_deadline_seconds`.
///
/// Every probe is bounded, so one slow or hung dependency cannot stall the
/// discovery loop (which planning and approvals share).  An expired deadline
/// is reported as a `timeout` error and classified as unreachable.
pub async fn probe_service(
    client: &Client,
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let deadline = Duration::from_secs(config.discovery.probe_deadline_seconds.max(1));
    match tokio::time::timeout(deadline, probe_service_unbounded(client, config, service)).await {
        Ok(result) => result,
        Err(_) => Err(anyhow!(
            "timeout: probe of {} exceeded its {}s deadline",
            service.service_key,
            deadline.as_secs()
        )),
    }
}

async fn probe_service_unbounded(
    client: &Client,
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    if crate::product_catalog::business_product(&service.service_key).is_some() {
        return probe_business_product(client, service).await;
    }
    match service.service_key.as_str() {
        "gail" => probe_gail(client, config, service).await,
        "tracey" => probe_tracey(client, config, service).await,
        "continuum" => probe_continuum(client, config, service).await,
        "refiner" => probe_refiner(client, config, service).await,
        "aarnn" => probe_aarnn(client, config, service).await,
        "ames" => probe_ames(client, config, service).await,
        "swarmhpc" => probe_swarmhpc(config, service).await,
        "ollama" => probe_ollama(client, config, service).await,
        "grafana" => probe_grafana(client, config, service).await,
        "prometheus" => probe_prometheus(client, config, service).await,
        "postgres" => probe_postgres(config, service).await,
        // This role reconciles database accounts and has no HTTP surface of
        // its own. Its operational dependency is the same PostgreSQL probe.
        "postgres_accounts" => probe_postgres(config, service).await,
        "shared-storage" => probe_shared_storage(config, service).await,
        "k3s-control-plane" | "k3s-worker" | "nemoclaw" | "pxe-control" => {
            probe_inventory_service(service)
        }
        _ => {
            probe_generic(
                client,
                resolve_http_external_config(config, service.service_key.as_str()),
                service,
            )
            .await
        }
    }
}

fn resolve_http_external_config<'a>(
    config: &'a ConductorConfig,
    service_key: &str,
) -> &'a ExternalServiceConfig {
    match service_key {
        "gail" => &config.integrations.gail,
        "tracey" => &config.integrations.tracey,
        "continuum" => &config.integrations.continuum,
        "refiner" => &config.integrations.refiner,
        "aarnn" => &config.integrations.aarnn,
        "ames" => &config.integrations.ames,
        "ollama" => &config.integrations.ollama,
        "grafana" => &config.integrations.grafana,
        "prometheus" => &config.integrations.prometheus,
        _ => &config.integrations.continuum,
    }
}

pub(crate) fn resolve_base_url(
    service: &ServiceSnapshot,
    external: &ExternalServiceConfig,
) -> Option<String> {
    external
        .base_url
        .clone()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| service.internal_url.clone())
        .or_else(|| service.public_url.clone())
        .map(|value| value.trim_end_matches('/').to_string())
}

fn base_url_candidates(service: &ServiceSnapshot, external: &ExternalServiceConfig) -> Vec<String> {
    let mut candidates = Vec::new();
    let mut seen = BTreeSet::new();
    for value in [
        external.base_url.as_deref(),
        service.internal_url.as_deref(),
        service.public_url.as_deref(),
    ] {
        let Some(candidate) = value else {
            continue;
        };
        let candidate = candidate.trim_end_matches('/').trim();
        if candidate.is_empty() {
            continue;
        }
        if seen.insert(candidate.to_string()) {
            candidates.push(candidate.to_string());
        }
    }
    candidates
}

pub(crate) fn apply_external_auth(
    mut request: reqwest::RequestBuilder,
    external: &ExternalServiceConfig,
) -> reqwest::RequestBuilder {
    if let Some(token) = external
        .bearer_token
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        request = request.bearer_auth(token);
    } else if let Some(username) = external
        .username
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        request = request.basic_auth(username, external.password.as_deref());
    }
    request
}

async fn get_json_with_auth(
    client: &Client,
    base_url: &str,
    path: &str,
    external: &ExternalServiceConfig,
) -> Result<Value> {
    let request = client.get(format!("{}{}", base_url.trim_end_matches('/'), path));
    let response = apply_external_auth(request, external).send().await?;
    decode_json(response).await
}

async fn get_json_with_auth_query<T: Serialize + ?Sized>(
    client: &Client,
    base_url: &str,
    path: &str,
    query: &T,
    external: &ExternalServiceConfig,
) -> Result<Value> {
    let request = client
        .get(format!("{}{}", base_url.trim_end_matches('/'), path))
        .query(query);
    let response = apply_external_auth(request, external).send().await?;
    decode_json(response).await
}

fn prometheus_payload_data<'a>(payload: &'a Value, path: &str) -> Result<&'a Value> {
    if payload.get("status").and_then(Value::as_str) != Some("success") {
        return Err(anyhow!("invalid Prometheus response status"));
    }
    payload
        .get("data")
        .ok_or_else(|| anyhow!("Prometheus response is missing data for {}", path))
}

async fn probe_gail(
    client: &Client,
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let external = &config.integrations.gail;
    let base_url =
        resolve_base_url(service, external).ok_or_else(|| anyhow!("no Gail base URL available"))?;
    let (health, orchestration, trading) = tokio::join!(
        get_json(
            client,
            &base_url,
            "/healthz",
            external.bearer_token.as_deref(),
        ),
        async {
            get_json(
                client,
                &base_url,
                "/v1/status/orchestration?limit=8",
                external.bearer_token.as_deref(),
            )
            .await
            .ok()
        },
        async {
            get_json(
                client,
                &base_url,
                "/v1/trading/status",
                external.bearer_token.as_deref(),
            )
            .await
            .ok()
        }
    );
    let health = health?;
    Ok(ProbeResult {
        endpoint: Some(base_url),
        summary: if orchestration.is_some() && trading.is_some() {
            "Gail health, orchestration, and trading status retrieved".to_string()
        } else if orchestration.is_some() {
            "Gail health and orchestration status retrieved".to_string()
        } else {
            "Gail health retrieved; orchestration detail unavailable".to_string()
        },
        metrics: json!({
            "health": health,
            "orchestration": orchestration,
            "trading": trading,
        }),
        health: ServiceHealth::Healthy,
    })
}

async fn probe_tracey(
    client: &Client,
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let external = &config.integrations.tracey;
    let base_url = resolve_base_url(service, external)
        .ok_or_else(|| anyhow!("no Tracey base URL available"))?;
    let (health, status, loader_status) = tokio::join!(
        async {
            match get_json(
                client,
                &base_url,
                "/health",
                external.bearer_token.as_deref(),
            )
            .await
            {
                Ok(value) => Ok(value),
                Err(_) => {
                    get_json(
                        client,
                        &base_url,
                        "/ready",
                        external.bearer_token.as_deref(),
                    )
                    .await
                }
            }
        },
        get_json(
            client,
            &base_url,
            "/status",
            external.bearer_token.as_deref(),
        ),
        async {
            get_json(
                client,
                &base_url,
                "/loader/status",
                external.bearer_token.as_deref(),
            )
            .await
            .ok()
        }
    );
    let health = health?;
    let status = status?;
    Ok(ProbeResult {
        endpoint: Some(base_url),
        summary: if loader_status.is_some() {
            "Tracey health, runtime, and loader surfaces retrieved".to_string()
        } else {
            "Tracey health and runtime surfaces retrieved".to_string()
        },
        metrics: json!({
            "health": health,
            "status": status,
            "loader_status": loader_status,
            "continuum_loop": status.get("continuum_loop").cloned(),
            "resource_forecast": status.get("resource_forecast").cloned(),
        }),
        health: ServiceHealth::Healthy,
    })
}

async fn probe_swarmhpc(
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let ansible_root = service
        .raw_defaults
        .get("ansible_root")
        .and_then(Value::as_str)
        .map(Path::new)
        .filter(|path| path.exists())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| config.discovery.ansible_root.clone());
    let config_path = ansible_root.join("ansible.cfg");
    let inventory_path = ansible_root.join("inventory").join("hosts.ini");
    let roles_path = ansible_root.join("roles");
    let secrets_path = ansible_root.join(".secrets");
    let playbook_count = fs::read_dir(&ansible_root)
        .ok()
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.ok())
        .filter(|entry| {
            entry
                .file_type()
                .ok()
                .is_some_and(|file_type| file_type.is_file())
        })
        .filter(|entry| {
            entry
                .path()
                .extension()
                .and_then(|extension| extension.to_str())
                .is_some_and(|extension| matches!(extension, "yml" | "yaml"))
        })
        .count();
    let host_resource_inventory = kubernetes_node_inventory().await;
    let host_count = host_resource_inventory
        .get("hosts")
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0);
    let inventory_status = host_resource_inventory
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unavailable");
    let healthy = config_path.exists() && inventory_path.exists() && roles_path.exists();
    Ok(ProbeResult {
        endpoint: None,
        summary: if healthy && inventory_status == "available" {
            format!(
                "SwarmHPC automation is available with {} playbook(s) and {} observed Kubernetes node(s)",
                playbook_count, host_count
            )
        } else if healthy {
            format!(
                "SwarmHPC automation is available with {} playbook(s); Kubernetes node inventory is {}",
                playbook_count, inventory_status
            )
        } else {
            "SwarmHPC deployment automation is missing one or more core Ansible paths".to_string()
        },
        metrics: json!({
            "ansible_root": ansible_root.display().to_string(),
            "ansible_config_path": config_path.display().to_string(),
            "inventory_path": inventory_path.display().to_string(),
            "roles_path": roles_path.display().to_string(),
            "secrets_path": secrets_path.display().to_string(),
            "ansible_config_exists": config_path.exists(),
            "inventory_exists": inventory_path.exists(),
            "roles_path_exists": roles_path.exists(),
            "secrets_path_exists": secrets_path.exists(),
            "playbook_count": playbook_count,
            "playbooks": service.playbooks,
            "host_resource_inventory": host_resource_inventory,
        }),
        health: if healthy {
            ServiceHealth::Healthy
        } else {
            ServiceHealth::Degraded
        },
    })
}

async fn kubernetes_node_inventory() -> Value {
    let (Ok(host), Ok(port)) = (
        std::env::var("KUBERNETES_SERVICE_HOST"),
        std::env::var("KUBERNETES_SERVICE_PORT"),
    ) else {
        return json!({
            "source": "kubernetes_nodes_api",
            "status": "unconfigured",
            "reason_code": "in_cluster_api_environment_missing",
            "hosts": [],
            "events": [],
        });
    };

    let token_path = Path::new("/var/run/secrets/kubernetes.io/serviceaccount/token");
    let ca_path = Path::new("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt");
    let Ok(token) = fs::read_to_string(token_path) else {
        return json!({
            "source": "kubernetes_nodes_api",
            "status": "unavailable",
            "reason_code": "service_account_token_unavailable",
            "hosts": [],
            "events": [],
        });
    };
    let Ok(ca_pem) = fs::read(ca_path) else {
        return json!({
            "source": "kubernetes_nodes_api",
            "status": "unavailable",
            "reason_code": "service_account_ca_unavailable",
            "hosts": [],
            "events": [],
        });
    };
    let Ok(certificate) = reqwest::Certificate::from_pem(&ca_pem) else {
        return json!({
            "source": "kubernetes_nodes_api",
            "status": "unavailable",
            "reason_code": "service_account_ca_invalid",
            "hosts": [],
            "events": [],
        });
    };
    let Ok(api_client) = Client::builder()
        .add_root_certificate(certificate)
        .timeout(Duration::from_secs(10))
        .build()
    else {
        return json!({
            "source": "kubernetes_nodes_api",
            "status": "unavailable",
            "reason_code": "kubernetes_api_client_unavailable",
            "hosts": [],
            "events": [],
        });
    };
    let api_host = if host.parse::<std::net::Ipv6Addr>().is_ok() {
        format!("[{host}]")
    } else {
        host
    };
    let url = format!("https://{api_host}:{port}/api/v1/nodes");
    let response = match api_client.get(url).bearer_auth(token.trim()).send().await {
        Ok(response) => response,
        Err(_) => {
            return json!({
                "source": "kubernetes_nodes_api",
                "status": "unavailable",
                "reason_code": "kubernetes_api_request_failed",
                "hosts": [],
                "events": [],
            });
        }
    };
    let status = response.status();
    if !status.is_success() {
        return json!({
            "source": "kubernetes_nodes_api",
            "status": "unavailable",
            "reason_code": "kubernetes_api_rejected_request",
            "http_status": status.as_u16(),
            "hosts": [],
            "events": [],
        });
    }
    let Ok(payload) = response.json::<Value>().await else {
        return json!({
            "source": "kubernetes_nodes_api",
            "status": "unavailable",
            "reason_code": "kubernetes_node_list_invalid_response",
            "hosts": [],
            "events": [],
        });
    };
    let observed_at = crate::models::now_utc();
    let Some(hosts) = node_snapshots_from_api(&payload, observed_at) else {
        return json!({
            "source": "kubernetes_nodes_api",
            "status": "unavailable",
            "reason_code": "kubernetes_node_list_missing_items",
            "hosts": [],
            "events": [],
        });
    };

    json!({
        "source": "kubernetes_nodes_api",
        "status": "available",
        "observed_at": observed_at.to_rfc3339(),
        "hosts": hosts,
        "events": [],
    })
}

async fn probe_continuum(
    client: &Client,
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let external = &config.integrations.continuum;
    let base_url = continuum::select_live_base_url(client, external, Some(service))
        .await?
        .ok_or_else(|| anyhow!("no Continuum base URL available"))?;
    let (health, adaptive, agents, fleet, analytics, assessment, clusters, refiner) = tokio::join!(
        get_json(
            client,
            &base_url,
            "/health",
            external.bearer_token.as_deref(),
        ),
        async {
            get_json(
                client,
                &base_url,
                "/tracey/adaptive",
                external.bearer_token.as_deref(),
            )
            .await
            .ok()
        },
        async {
            get_json(
                client,
                &base_url,
                "/tracey/agents",
                external.bearer_token.as_deref(),
            )
            .await
            .ok()
        },
        async {
            get_json(
                client,
                &base_url,
                "/tracey/fleet",
                external.bearer_token.as_deref(),
            )
            .await
            .ok()
        },
        async {
            get_json(
                client,
                &base_url,
                "/tracey/analytics?window_seconds=7200&bucket_seconds=120&log_limit=25",
                external.bearer_token.as_deref(),
            )
            .await
            .ok()
        },
        async {
            get_json(
                client,
                &base_url,
                "/tracey/assessment/fleet",
                external.bearer_token.as_deref(),
            )
            .await
            .ok()
        },
        async {
            get_json(
                client,
                &base_url,
                "/k8s/list",
                external.bearer_token.as_deref(),
            )
            .await
            .ok()
        },
        async {
            get_json(
                client,
                &base_url,
                "/k8s/refiner/status",
                external.bearer_token.as_deref(),
            )
            .await
            .ok()
        }
    );
    let health = health?;
    Ok(ProbeResult {
        endpoint: Some(base_url),
        summary: "Continuum control-plane surfaces retrieved".to_string(),
        metrics: json!({
            "health": health,
            "tracey_adaptive": adaptive,
            "tracey_agents": agents,
            "tracey_fleet": fleet,
            "tracey_analytics": analytics,
            "tracey_assessment_fleet": assessment,
            "k8s_clusters": clusters,
            "refiner": refiner,
        }),
        health: ServiceHealth::Healthy,
    })
}

async fn probe_refiner(
    _client: &Client,
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let external = &config.integrations.refiner;
    let refiner_client = refiner::RefinerClient::from_sources(external, Some(service))
        .await?
        .ok_or_else(|| anyhow!("no Refiner base URL available"))?;
    refiner_client.login_if_configured().await?;
    let (health, version, capabilities, orchestration) = tokio::join!(
        refiner_client.get_health(),
        async { refiner_client.get_version().await.ok() },
        async { refiner_client.get_capabilities().await.ok() },
        async { refiner_client.get_ai_orchestration(8).await.ok() },
    );
    let health = health?;
    Ok(ProbeResult {
        endpoint: Some(refiner_client.base_url().to_string()),
        summary: "Refiner control-room API retrieved".to_string(),
        metrics: json!({
            "health": health,
            // The running build's identity (commit, build number), which
            // outcome attribution keys on.
            "version": version,
            "capabilities": capabilities,
            "ai_orchestration": orchestration,
        }),
        health: ServiceHealth::Healthy,
    })
}

async fn probe_aarnn(
    client: &Client,
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let external = &config.integrations.aarnn;
    let base_url = resolve_base_url(service, external)
        .ok_or_else(|| anyhow!("no AARNN base URL available"))?;
    let (runtime_status, cluster_status, activity) = tokio::join!(
        get_json(
            client,
            &base_url,
            "/api/runtime/status",
            external.bearer_token.as_deref(),
        ),
        async {
            get_json(
                client,
                &base_url,
                "/api/status",
                external.bearer_token.as_deref(),
            )
            .await
            .ok()
        },
        async {
            get_json(
                client,
                &base_url,
                "/api/activity",
                external.bearer_token.as_deref(),
            )
            .await
            .ok()
        }
    );
    let runtime_status = runtime_status?;
    Ok(ProbeResult {
        endpoint: Some(base_url),
        summary: "AARNN runtime and cluster status retrieved".to_string(),
        metrics: json!({
            "runtime_status": runtime_status,
            "cluster_status": cluster_status,
            "activity": activity,
        }),
        health: ServiceHealth::Healthy,
    })
}

const AMES_HEALTH_PATH: &str = "/healthz";
const AMES_READINESS_PATH: &str = "/readyz";
const AMES_CAPACITY_PATH: &str = "/api/ames/v1/capacity";

/// One bounded GET against AMES.  `/healthz` and `/readyz` are
/// unauthenticated by contract, so the bearer is passed only for the
/// capacity summary.  A transport failure (refused, reset, timed out) is
/// reported as `unreachable:` so discovery's error classification maps it to
/// [`ServiceHealth::Unreachable`]; HTTP errors keep `decode_json`'s
/// `not_found:`/`unauthorized:`/`upstream_error:` prefixes.  Messages never
/// contain the token: it travels only in the Authorization header.
async fn ames_get(
    client: &Client,
    base_url: &str,
    path: &str,
    bearer_token: Option<&str>,
    timeout: Duration,
) -> Result<Value> {
    let mut request = client
        .get(format!("{}{}", base_url.trim_end_matches('/'), path))
        .timeout(timeout);
    if let Some(token) = bearer_token {
        request = request.bearer_auth(token);
    }
    match request.send().await {
        Ok(response) => decode_json(response)
            .await
            .map_err(|error| anyhow!("AMES {path}: {error}")),
        // `{:#}` keeps the cause chain (for example "Connection refused").
        Err(error) => Err(anyhow!(
            "unreachable: AMES {path}: {:#}",
            anyhow::Error::from(error.without_url())
        )),
    }
}

/// `{"ok":true}` / `{"ready":true}` / `{"status":"ok"|"ready"}`; a 2xx body
/// without any of these flags counts as positive.
fn ames_flag_is_positive(body: &Value) -> bool {
    if let Some(ok) = body.get("ok").and_then(Value::as_bool) {
        return ok;
    }
    if let Some(ready) = body.get("ready").and_then(Value::as_bool) {
        return ready;
    }
    match body.get("status").and_then(Value::as_str) {
        Some(status) => matches!(
            status.trim().to_ascii_lowercase().as_str(),
            "ok" | "ready" | "healthy"
        ),
        None => true,
    }
}

/// AMES web: liveness and readiness are read concurrently; live but not ready
/// (for example, the circuit directory has not been scanned yet) is
/// degraded.  When a bearer token is configured the FPAA capacity summary is
/// read alongside them into the metrics; that optional call never fails the
/// probe.  Every request is bounded by `integrations.ames.timeout_seconds`
/// and the whole probe by `discovery.probe_deadline_seconds`.
async fn probe_ames(
    client: &Client,
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let external = &config.integrations.ames;
    let base_url =
        resolve_base_url(service, external).ok_or_else(|| anyhow!("no AMES base URL available"))?;
    let timeout = Duration::from_secs(external.timeout_seconds.max(1));
    let token = external
        .bearer_token
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let (health, readiness, capacity) = tokio::join!(
        ames_get(client, &base_url, AMES_HEALTH_PATH, None, timeout),
        ames_get(client, &base_url, AMES_READINESS_PATH, None, timeout),
        async {
            match token {
                Some(token) => Some(
                    ames_get(client, &base_url, AMES_CAPACITY_PATH, Some(token), timeout).await,
                ),
                None => None,
            }
        }
    );
    let health = health?;
    let live = ames_flag_is_positive(&health);
    let (readiness, readiness_error) = match readiness {
        Ok(body) => (Some(body), None),
        Err(error) => (None, Some(error.to_string())),
    };
    let ready = readiness.as_ref().is_some_and(ames_flag_is_positive);
    let (capacity, capacity_state, capacity_error) = match capacity {
        None => (None, "not_configured", None),
        Some(Ok(value)) => (Some(value), "retrieved", None),
        Some(Err(error)) => (None, "unavailable", Some(error.to_string())),
    };
    let healthy = live && ready;
    let summary = match (live, ready) {
        (true, true) if capacity.is_some() => {
            "AMES is live and ready; FPAA capacity retrieved".to_string()
        }
        (true, true) => "AMES is live and ready".to_string(),
        (true, false) => {
            "AMES is live but not ready (circuit directory not yet scanned or unavailable)"
                .to_string()
        }
        (false, _) => "AMES liveness check reported a failure".to_string(),
    };
    Ok(ProbeResult {
        endpoint: Some(base_url),
        summary,
        metrics: json!({
            "health": health,
            "readiness": readiness,
            "ready": ready,
            "readiness_error": readiness_error,
            "capacity": capacity,
            "capacity_state": capacity_state,
            "capacity_error": capacity_error,
        }),
        health: if healthy {
            ServiceHealth::Healthy
        } else {
            ServiceHealth::Degraded
        },
    })
}

async fn probe_grafana(
    client: &Client,
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let external = &config.integrations.grafana;
    let candidates = base_url_candidates(service, external);
    if candidates.is_empty() {
        return Err(anyhow!("no Grafana base URL available"));
    }

    let checks = future::join_all(candidates.iter().cloned().map(|base_url| async move {
        let result: Result<ProbeResult> = async {
            let health = get_json_with_auth(client, &base_url, "/api/health", external).await?;
            if health.get("database").is_none() && health.get("version").is_none() {
                return Err(anyhow!("invalid Grafana health payload"));
            }

            let (datasources, dashboards, alerts) = tokio::join!(
                get_json_with_auth(client, &base_url, "/api/datasources", external),
                get_json_with_auth_query(
                    client,
                    &base_url,
                    "/api/search",
                    &[("type", "dash-db"), ("limit", "1000")],
                    external,
                ),
                get_json_with_auth(
                    client,
                    &base_url,
                    "/api/alertmanager/grafana/api/v2/alerts",
                    external,
                ),
            );
            let datasource_access = grafana_access_state(&datasources);
            let dashboard_access = grafana_access_state(&dashboards);
            let alert_access = grafana_access_state(&alerts);
            let (firing_alert_count, firing_alerts) = summarize_grafana_firing_alerts(&alerts);
            let coverage_known =
                datasource_access == "authorized" && dashboard_access == "authorized";
            let coverage_access_limited = [datasource_access, dashboard_access]
                .into_iter()
                .any(|state| state == "auth_limited");

            let datasource_count = datasources
                .as_ref()
                .ok()
                .and_then(Value::as_array)
                .map(|items| items.len())
                .unwrap_or(0);
            let dashboard_count = dashboards
                .as_ref()
                .ok()
                .and_then(Value::as_array)
                .map(|items| items.len())
                .unwrap_or(0);
            let datasource_sample = datasources
                .as_ref()
                .ok()
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .take(10)
                        .map(|item| {
                            json!({
                                "uid": item.get("uid"),
                                "name": item.get("name"),
                                "type": item.get("type"),
                                "is_default": item.get("isDefault"),
                            })
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let dashboard_sample = dashboards
                .as_ref()
                .ok()
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .take(10)
                        .map(|item| {
                            json!({
                                "uid": item.get("uid"),
                                "title": item.get("title"),
                                "folder": item.get("folderTitle"),
                                "type": item.get("type"),
                            })
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let database_status = health
                .get("database")
                .and_then(Value::as_str)
                .unwrap_or("unknown");

            let coverage_summary = if coverage_access_limited {
                "coverage inspection requires Grafana authentication"
            } else if !coverage_known {
                "coverage inspection was unavailable"
            } else {
                "coverage inspected"
            };

            Ok(ProbeResult {
                endpoint: Some(base_url.clone()),
                summary: format!(
                    "Grafana health retrieved; {} with {} datasource(s), {} dashboard(s), and {} visible firing alert(s)",
                    coverage_summary, datasource_count, dashboard_count, firing_alert_count
                ),
                metrics: json!({
                    "health": health,
                    "database_status": database_status,
                    "datasource_count": datasource_count,
                    "dashboard_count": dashboard_count,
                    "datasource_access": datasource_access,
                    "dashboard_access": dashboard_access,
                    "coverage_known": coverage_known,
                    "coverage_access_limited": coverage_access_limited,
                    "alerts_access": alert_access,
                    "firing_alert_count": firing_alert_count,
                    "firing_alerts": firing_alerts,
                    "datasources": datasource_sample,
                    "dashboards": dashboard_sample,
                }),
                health: if database_status.eq_ignore_ascii_case("ok") && coverage_known {
                    ServiceHealth::Healthy
                } else {
                    ServiceHealth::Degraded
                },
            })
        }
        .await;
        (base_url, result)
    }))
    .await;

    let mut attempts = Vec::new();
    for (base_url, result) in checks {
        match result {
            Ok(probe) => return Ok(probe),
            Err(error) => attempts.push(format!("{base_url}: {error}")),
        }
    }

    Err(anyhow!(
        "no Grafana base URL available ({})",
        attempts.join("; ")
    ))
}

fn grafana_access_state(result: &Result<Value>) -> &'static str {
    match result {
        Ok(_) => "authorized",
        Err(error)
            if {
                let message = error.to_string();
                message.starts_with("unauthorized:") || message.starts_with("forbidden:")
            } =>
        {
            "auth_limited"
        }
        Err(_) => "unavailable",
    }
}

fn summarize_grafana_firing_alerts(result: &Result<Value>) -> (usize, Vec<Value>) {
    let Some(payload) = result.as_ref().ok() else {
        return (0, Vec::new());
    };
    let alerts = payload
        .as_array()
        .or_else(|| payload.get("alerts").and_then(Value::as_array));
    let Some(alerts) = alerts else {
        return (0, Vec::new());
    };
    let firing = alerts
        .iter()
        .filter_map(|alert| {
            let state = alert
                .get("status")
                .and_then(|status| status.get("state").or(Some(status)))
                .and_then(Value::as_str)
                .or_else(|| alert.get("state").and_then(Value::as_str))
                .unwrap_or_default()
                .to_ascii_lowercase();
            if !matches!(state.as_str(), "active" | "firing") {
                return None;
            }
            let labels = alert.get("labels").and_then(Value::as_object);
            let selected = [
                "alertname",
                "namespace",
                "deployment",
                "service",
                "cluster",
                "severity",
            ]
            .into_iter()
            .filter_map(|key| {
                labels
                    .and_then(|labels| labels.get(key))
                    .and_then(Value::as_str)
                    .map(|value| (key, value))
            })
            .map(|(key, value)| (key.to_string(), json!(value)))
            .collect::<serde_json::Map<String, Value>>();
            Some(Value::Object(selected))
        })
        .collect::<Vec<_>>();
    let count = firing.len();
    (count, firing.into_iter().take(50).collect())
}

/// Read the desired and available replicas for one explicitly configured
/// Kubernetes deployment. The query is assembled from validated labels (never
/// arbitrary PromQL), and ambiguous, missing, stale, or future samples fail
/// closed.
pub async fn query_recovery_deployment_metrics(
    client: &Client,
    config: &ConductorConfig,
    prometheus_service: Option<&ServiceSnapshot>,
    target: &RecoveryTargetConfig,
) -> Result<PrometheusDeploymentObservation> {
    let external = &config.integrations.prometheus;
    if !external.enabled {
        return Err(anyhow!("Prometheus integration is disabled"));
    }
    let candidates = if let Some(service) = prometheus_service {
        base_url_candidates(service, external)
    } else {
        external
            .base_url
            .as_deref()
            .map(|value| vec![value.trim_end_matches('/').to_string()])
            .unwrap_or_default()
    };
    if candidates.is_empty() {
        return Err(anyhow!(
            "no Prometheus base URL available for recovery metrics"
        ));
    }

    let selector = prometheus_recovery_selector(target)?;
    let desired_query = format!("kube_deployment_spec_replicas{selector}");
    let available_query = format!("kube_deployment_status_replicas_available{selector}");
    let desired_params = [("query", desired_query.as_str())];
    let available_params = [("query", available_query.as_str())];
    let mut attempts = Vec::new();
    for base_url in candidates {
        let (desired_response, available_response) = tokio::join!(
            get_json_with_auth_query(
                client,
                &base_url,
                "/api/v1/query",
                &desired_params,
                external,
            ),
            get_json_with_auth_query(
                client,
                &base_url,
                "/api/v1/query",
                &available_params,
                external,
            ),
        );
        let result = (|| -> Result<PrometheusDeploymentObservation> {
            let desired = exact_prometheus_scalar(
                &desired_response?,
                "/api/v1/query desired replicas",
                target,
            )?;
            let available = exact_prometheus_scalar(
                &available_response?,
                "/api/v1/query available replicas",
                target,
            )?;
            let now = Utc::now();
            let maximum_age =
                chrono::Duration::seconds(config.recovery.max_metric_age_seconds as i64);
            for (_, timestamp) in [&desired, &available] {
                if *timestamp > now + chrono::Duration::seconds(5)
                    || now.signed_duration_since(*timestamp) > maximum_age
                {
                    return Err(anyhow!(
                        "Prometheus recovery metric is stale or future-dated"
                    ));
                }
            }
            if (desired.1 - available.1).num_seconds().unsigned_abs() > 30 {
                return Err(anyhow!(
                    "Prometheus replica metrics are not from a coherent sample window"
                ));
            }
            if desired.0 < 1.0
                || desired.0.fract() != 0.0
                || available.0 < 0.0
                || available.0.fract() != 0.0
                || desired.0 > u32::MAX as f64
                || available.0 > u32::MAX as f64
            {
                return Err(anyhow!(
                    "Prometheus replica metrics are outside valid bounds"
                ));
            }
            Ok(PrometheusDeploymentObservation {
                desired_replicas: desired.0 as u32,
                available_replicas: available.0 as u32,
                observed_at: std::cmp::min(desired.1, available.1),
            })
        })();
        match result {
            Ok(observation) => return Ok(observation),
            Err(error) => attempts.push(format!("{base_url}: {error}")),
        }
    }
    Err(anyhow!(
        "could not establish unambiguous fresh Prometheus recovery evidence ({})",
        attempts.join("; ")
    ))
}

fn prometheus_recovery_selector(target: &RecoveryTargetConfig) -> Result<String> {
    if !target.prometheus_labels.iter().any(|(key, value)| {
        matches!(
            key.as_str(),
            "cluster" | "cluster_id" | "cluster_name" | "kubernetes_cluster"
        ) && value == &target.cluster_id
    }) {
        return Err(anyhow!(
            "Prometheus recovery selector must identify the configured Continuum cluster"
        ));
    }
    let mut labels = BTreeMap::new();
    labels.insert("deployment".to_string(), target.deployment.as_str());
    labels.insert("namespace".to_string(), target.namespace.as_str());
    for (key, value) in &target.prometheus_labels {
        if key == "namespace" || key == "deployment" || key == "__name__" {
            return Err(anyhow!(
                "Prometheus recovery labels cannot override reserved selectors"
            ));
        }
        labels.insert(key.clone(), value.as_str());
    }
    let formatted = labels
        .into_iter()
        .map(|(key, value)| format!("{key}=\"{}\"", escape_prometheus_label_value(value)))
        .collect::<Vec<_>>()
        .join(",");
    Ok(format!("{{{formatted}}}"))
}

fn escape_prometheus_label_value(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn exact_prometheus_scalar(
    payload: &Value,
    path: &str,
    target: &RecoveryTargetConfig,
) -> Result<(f64, DateTime<Utc>)> {
    let data = prometheus_payload_data(payload, path)?;
    if data.get("resultType").and_then(Value::as_str) != Some("vector") {
        return Err(anyhow!(
            "Prometheus recovery result is not an instant vector"
        ));
    }
    let results = data
        .get("result")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("Prometheus recovery result has no series"))?;
    if results.len() != 1 {
        return Err(anyhow!(
            "Prometheus recovery result is missing or ambiguous"
        ));
    }
    let series = &results[0];
    let labels = series
        .get("metric")
        .and_then(Value::as_object)
        .ok_or_else(|| anyhow!("Prometheus recovery series is missing labels"))?;
    if labels.get("namespace").and_then(Value::as_str) != Some(target.namespace.as_str())
        || labels.get("deployment").and_then(Value::as_str) != Some(target.deployment.as_str())
        || target
            .prometheus_labels
            .iter()
            .any(|(key, value)| labels.get(key).and_then(Value::as_str) != Some(value.as_str()))
    {
        return Err(anyhow!(
            "Prometheus recovery series labels do not match the allowlisted target"
        ));
    }
    let pair = series
        .get("value")
        .and_then(Value::as_array)
        .filter(|value| value.len() == 2)
        .ok_or_else(|| anyhow!("Prometheus recovery series has no scalar sample"))?;
    let timestamp = pair[0]
        .as_f64()
        .or_else(|| pair[0].as_str().and_then(|value| value.parse::<f64>().ok()))
        .filter(|value| value.is_finite() && *value >= 0.0)
        .ok_or_else(|| anyhow!("Prometheus recovery series has an invalid timestamp"))?;
    let value = pair[1]
        .as_f64()
        .or_else(|| pair[1].as_str().and_then(|value| value.parse::<f64>().ok()))
        .filter(|value| value.is_finite())
        .ok_or_else(|| anyhow!("Prometheus recovery series has an invalid value"))?;
    let whole_seconds = timestamp.floor() as i64;
    let nanos = ((timestamp.fract() * 1_000_000_000.0).round() as u32).min(999_999_999);
    let observed_at = DateTime::from_timestamp(whole_seconds, nanos)
        .ok_or_else(|| anyhow!("Prometheus recovery timestamp is out of range"))?;
    Ok((value, observed_at))
}

async fn probe_prometheus(
    client: &Client,
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let external = &config.integrations.prometheus;
    let candidates = base_url_candidates(service, external);
    if candidates.is_empty() {
        return Err(anyhow!("no Prometheus base URL available"));
    }

    let checks = future::join_all(candidates.iter().cloned().map(|base_url| async move {
        let result: Result<ProbeResult> = async {
            let (runtime_result, targets_result) = tokio::join!(
                get_json_with_auth(client, &base_url, "/api/v1/status/runtimeinfo", external),
                get_json_with_auth_query(
                    client,
                    &base_url,
                    "/api/v1/targets",
                    &[("state", "any")],
                    external,
                ),
            );
            let runtime = runtime_result?;
            let runtime_data = prometheus_payload_data(&runtime, "/api/v1/status/runtimeinfo")?;

            let targets_payload = targets_result?;
            let targets_data = prometheus_payload_data(&targets_payload, "/api/v1/targets")?;

            let (jobs, active_targets_total, dropped_targets_total, down_targets_total) =
                summarize_prometheus_targets(targets_data);
            let jobs_with_failures = jobs.values().filter(|job| job.down_targets > 0).count();
            let job_summaries = jobs
                .into_iter()
                .map(|(job_name, summary)| {
                    let down_ratio = if summary.total_targets > 0 {
                        summary.down_targets as f64 / summary.total_targets as f64
                    } else {
                        0.0
                    };
                    json!({
                        "job": job_name,
                        "service_key": summary.service_key,
                        "total_targets": summary.total_targets,
                        "healthy_targets": summary.healthy_targets,
                        "down_targets": summary.down_targets,
                        "down_ratio": down_ratio,
                        "last_errors": summary.last_errors.into_iter().collect::<Vec<_>>(),
                    })
                })
                .collect::<Vec<_>>();

            Ok(ProbeResult {
                endpoint: Some(base_url.clone()),
                summary: format!(
                    "Prometheus runtime retrieved with {} active target(s); {} target(s) are down",
                    active_targets_total, down_targets_total
                ),
                metrics: json!({
                    "runtimeinfo": runtime_data,
                    "targets": {
                        "active_targets_total": active_targets_total,
                        "dropped_targets_total": dropped_targets_total,
                        "down_targets_total": down_targets_total,
                        "jobs_with_failures": jobs_with_failures,
                        "jobs": job_summaries,
                    }
                }),
                health: if active_targets_total == 0 {
                    ServiceHealth::Degraded
                } else {
                    ServiceHealth::Healthy
                },
            })
        }
        .await;
        (base_url, result)
    }))
    .await;

    let mut attempts = Vec::new();
    for (base_url, result) in checks {
        match result {
            Ok(probe) => return Ok(probe),
            Err(error) => attempts.push(format!("{base_url}: {error}")),
        }
    }

    Err(anyhow!(
        "no Prometheus base URL available ({})",
        attempts.join("; ")
    ))
}

async fn probe_postgres(
    config: &ConductorConfig,
    _service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let integration = &config.integrations.postgres;
    let (connection_string, connection_source) =
        resolve_postgres_connection_string(config, integration)
            .ok_or_else(|| anyhow!("no Postgres connection string available"))?;
    let timeout_seconds = integration.timeout_seconds.max(1);
    let metrics = tokio::time::timeout(Duration::from_secs(timeout_seconds), async move {
        let mut connection = PgConnection::connect(&connection_string).await?;

        let current_database: String = sqlx::query_scalar("SELECT current_database()")
            .fetch_one(&mut connection)
            .await?;
        let max_connections: i64 =
            sqlx::query_scalar("SELECT current_setting('max_connections')::bigint")
                .fetch_one(&mut connection)
                .await?;
        let size_bytes: i64 =
            sqlx::query_scalar("SELECT pg_database_size(current_database())::bigint")
                .fetch_one(&mut connection)
                .await?;

        let aggregate_row = sqlx::query(
            r#"
            SELECT
                COALESCE(SUM(stats.numbackends), 0)::bigint AS total_connections,
                COUNT(*)::bigint AS database_count,
                COALESCE(MAX(CASE WHEN stats.datname = current_database() THEN stats.numbackends END), 0)::bigint
                    AS current_database_connections
            FROM pg_stat_database AS stats
            JOIN pg_database AS databases
              ON databases.datname = stats.datname
            WHERE databases.datistemplate = false
            "#,
        )
        .fetch_one(&mut connection)
        .await;
        let aggregate_row = match aggregate_row {
            Ok(row) => row,
            Err(error) if postgres_observability_permission_error(&error) => {
                return Result::<Value>::Ok(json!({
                    "database": {
                        "current_database": current_database,
                        "connection_source": connection_source,
                        "max_connections": max_connections,
                        "size_bytes": size_bytes,
                        "observability_limited": true,
                        "observability_error": "pg_stat_database_access_denied",
                    }
                }));
            }
            Err(error) => return Err(error.into()),
        };

        let current_database_row = sqlx::query(
            r#"
            SELECT
                numbackends::bigint AS numbackends,
                xact_commit,
                xact_rollback,
                blks_read,
                blks_hit,
                deadlocks,
                temp_files,
                pg_database_size(current_database())::bigint AS size_bytes
            FROM pg_stat_database
            WHERE datname = current_database()
            "#,
        )
        .fetch_one(&mut connection)
        .await?;

        let activity_row = sqlx::query(
            r#"
            SELECT
                COUNT(*) FILTER (
                    WHERE state = 'active' AND wait_event_type IS NOT NULL
                )::bigint AS waiting_connections,
                COUNT(*) FILTER (WHERE state = 'idle in transaction')::bigint AS idle_in_transaction
            FROM pg_stat_activity
            WHERE datname = current_database()
            "#,
        )
        .fetch_optional(&mut connection)
        .await
        .ok()
        .flatten();

        let top_databases = sqlx::query(
            r#"
            SELECT stats.datname AS database_name, stats.numbackends::bigint AS numbackends
            FROM pg_stat_database AS stats
            JOIN pg_database AS databases
              ON databases.datname = stats.datname
            WHERE databases.datistemplate = false
            ORDER BY stats.numbackends DESC, stats.datname ASC
            LIMIT 8
            "#,
        )
        .fetch_all(&mut connection)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|row| {
            json!({
                "database": row.try_get::<String, _>("database_name").ok(),
                "connections": row.try_get::<i64, _>("numbackends").ok(),
            })
        })
        .collect::<Vec<_>>();

        let total_connections = aggregate_row.try_get::<i64, _>("total_connections")?;
        let current_database_connections =
            aggregate_row.try_get::<i64, _>("current_database_connections")?;
        let database_count = aggregate_row.try_get::<i64, _>("database_count")?;
        let waiting_connections = activity_row
            .as_ref()
            .and_then(|row| row.try_get::<i64, _>("waiting_connections").ok())
            .unwrap_or(0);
        let idle_in_transaction = activity_row
            .as_ref()
            .and_then(|row| row.try_get::<i64, _>("idle_in_transaction").ok())
            .unwrap_or(0);
        let blks_read = current_database_row.try_get::<i64, _>("blks_read")?;
        let blks_hit = current_database_row.try_get::<i64, _>("blks_hit")?;
        let block_requests = blks_read.saturating_add(blks_hit);
        let cache_hit_ratio = if block_requests > 0 {
            blks_hit as f64 / block_requests as f64
        } else {
            1.0
        };
        let connection_utilization = if max_connections > 0 {
            total_connections as f64 / max_connections as f64
        } else {
            0.0
        };

        Result::<Value>::Ok(json!({
            "database": {
                "current_database": current_database,
                "connection_source": connection_source,
                "max_connections": max_connections,
                "total_connections": total_connections,
                "current_database_connections": current_database_connections,
                "database_count": database_count,
                "connection_utilization": connection_utilization,
                "waiting_connections": waiting_connections,
                "idle_in_transaction": idle_in_transaction,
                "numbackends": current_database_row.try_get::<i64, _>("numbackends")?,
                "xact_commit": current_database_row.try_get::<i64, _>("xact_commit")?,
                "xact_rollback": current_database_row.try_get::<i64, _>("xact_rollback")?,
                "deadlocks": current_database_row.try_get::<i64, _>("deadlocks")?,
                "temp_files": current_database_row.try_get::<i64, _>("temp_files")?,
                "size_bytes": current_database_row.try_get::<i64, _>("size_bytes")?,
                "cache_hit_ratio": cache_hit_ratio,
                "top_databases": top_databases,
            }
        }))
    })
    .await
    .map_err(|_| anyhow!("timeout querying postgres after {}s", timeout_seconds))??;

    let database = metrics
        .get("database")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let connection_utilization = database
        .get("connection_utilization")
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    let waiting_connections = database
        .get("waiting_connections")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let idle_in_transaction = database
        .get("idle_in_transaction")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let observability_limited = database
        .get("observability_limited")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    Ok(ProbeResult {
        endpoint: None,
        summary: format!(
            "{} with {:.0}% connection utilisation and {} waiting session(s)",
            if observability_limited {
                "Postgres is reachable but connection statistics are permission-limited"
            } else {
                "Postgres queried"
            },
            connection_utilization * 100.0,
            waiting_connections
        ),
        metrics,
        health: if observability_limited
            || connection_utilization >= 0.9
            || waiting_connections > 0
            || idle_in_transaction >= 4
        {
            ServiceHealth::Degraded
        } else {
            ServiceHealth::Healthy
        },
    })
}

fn postgres_observability_permission_error(error: &sqlx::Error) -> bool {
    error
        .to_string()
        .to_ascii_lowercase()
        .contains("permission denied for view pg_stat_database")
}

/// Probe the shared-storage mount without blocking the async runtime.
///
/// The filesystem calls run on a dedicated thread under
/// `integrations.shared_storage.probe_timeout_seconds`; see
/// [`run_filesystem_probe`].
async fn probe_shared_storage(
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let mount_path =
        resolve_shared_storage_mount_path(&config.integrations.shared_storage, service)
            .ok_or_else(|| anyhow!("not_found: no shared storage mount path available"))?;
    let timeout = Duration::from_secs(
        config
            .integrations
            .shared_storage
            .probe_timeout_seconds
            .max(1),
    );
    let read_only_expected = config.integrations.shared_storage.read_only_expected;
    let expected_subdirectories = shared_storage_expected_subdirectories(service);
    run_filesystem_probe(mount_path, timeout, move |mount_path| {
        inspect_shared_storage(&mount_path, expected_subdirectories, read_only_expected)
    })
    .await
}

/// Paths whose filesystem probe has not returned yet, including probes
/// abandoned after their timeout.
fn filesystem_probes_in_flight() -> &'static std::sync::Mutex<BTreeSet<PathBuf>> {
    static IN_FLIGHT: std::sync::OnceLock<std::sync::Mutex<BTreeSet<PathBuf>>> =
        std::sync::OnceLock::new();
    IN_FLIGHT.get_or_init(Default::default)
}

/// Run blocking filesystem work for `path` on its own thread with a timeout.
///
/// A stat on a hard NFS mount whose server is unreachable can block forever
/// and cannot be cancelled.  Running it inline stalled a Tokio worker and the
/// whole discovery loop.  `spawn_blocking` would avoid stalling the worker,
/// but a thread that never returns would still hold a blocking-pool slot and
/// delay runtime shutdown, so a detached thread is used and abandoned at the
/// deadline.  At most one such thread exists per path: while an earlier probe
/// of the same path is still stuck, later probes fail fast instead of piling
/// up threads.
async fn run_filesystem_probe<T, F>(path: PathBuf, timeout: Duration, work: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce(PathBuf) -> Result<T> + Send + 'static,
{
    {
        let mut in_flight = filesystem_probes_in_flight()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !in_flight.insert(path.clone()) {
            return Err(anyhow!(
                "timeout: an earlier filesystem probe of {} has not returned; the mount is likely hung",
                path.display()
            ));
        }
    }
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let thread_path = path.clone();
    let spawned = std::thread::Builder::new()
        .name("conductor-fs-probe".to_string())
        .spawn(move || {
            let result = work(thread_path.clone());
            filesystem_probes_in_flight()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&thread_path);
            let _ = sender.send(result);
        });
    if let Err(error) = spawned {
        filesystem_probes_in_flight()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&path);
        return Err(anyhow!("cannot start filesystem probe thread: {error}"));
    }
    match tokio::time::timeout(timeout, receiver).await {
        Ok(Ok(result)) => result,
        Ok(Err(_)) => Err(anyhow!(
            "filesystem probe of {} ended without a result",
            path.display()
        )),
        Err(_) => {
            tracing::warn!(
                target: "conductor::probe",
                path = %path.display(),
                timeout_seconds = timeout.as_secs(),
                "filesystem probe timed out; the mount may be hung"
            );
            Err(anyhow!(
                "timeout: filesystem probe of {} did not return within {}s; the mount may be hung",
                path.display(),
                timeout.as_secs()
            ))
        }
    }
}

/// Blocking part of the shared-storage probe.  Runs on a probe thread.
/// Whether the probed file system is read-only although the configuration
/// expects it to be writable. Takes the `filesystem` part of the probe metrics.
pub(crate) fn unexpectedly_read_only(filesystem: &Value) -> bool {
    let flag = |name| filesystem.get(name).and_then(Value::as_bool) == Some(true);
    flag("read_only") && !flag("read_only_expected")
}

fn inspect_shared_storage(
    mount_path: &Path,
    expected_subdirectories: Vec<String>,
    read_only_expected: bool,
) -> Result<ProbeResult> {
    let metadata = fs::metadata(mount_path).map_err(|error| {
        anyhow!(
            "not_found: shared storage path {} is not accessible: {}",
            mount_path.display(),
            error
        )
    })?;
    if !metadata.is_dir() {
        return Err(anyhow!(
            "not_found: shared storage path {} is not a directory",
            mount_path.display()
        ));
    }

    let filesystem = stat_filesystem(mount_path)?;
    let subdirectories = expected_subdirectories
        .iter()
        .map(|name| {
            let path = mount_path.join(name);
            let exists = path.is_dir();
            json!({
                "name": name,
                "path": path.display().to_string(),
                "exists": exists,
            })
        })
        .collect::<Vec<_>>();
    let missing_subdirectories = subdirectories
        .iter()
        .filter(|entry| entry.get("exists").and_then(Value::as_bool) != Some(true))
        .filter_map(|entry| {
            entry
                .get("name")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
        .collect::<Vec<_>>();
    let mount_info = mount_info_for_path(mount_path);
    let usage_ratio = if filesystem.bytes_total > 0 {
        1.0 - (filesystem.bytes_available as f64 / filesystem.bytes_total as f64)
    } else {
        0.0
    };
    let inode_usage_ratio = if filesystem.inode_total > 0 {
        1.0 - (filesystem.inode_available as f64 / filesystem.inode_total as f64)
    } else {
        0.0
    };
    let expected_subdirectories_len = expected_subdirectories.len();
    let missing_subdirectories_len = missing_subdirectories.len();

    Ok(ProbeResult {
        endpoint: None,
        summary: format!(
            "Shared storage {} inspected at {:.0}% usage",
            mount_path.display(),
            usage_ratio * 100.0
        ),
        metrics: json!({
            "mount_path": mount_path.display().to_string(),
            "filesystem": {
                "bytes_total": filesystem.bytes_total,
                "bytes_free": filesystem.bytes_free,
                "bytes_available": filesystem.bytes_available,
                "usage_ratio": usage_ratio,
                "inode_total": filesystem.inode_total,
                "inode_free": filesystem.inode_free,
                "inode_available": filesystem.inode_available,
                "inode_usage_ratio": inode_usage_ratio,
                "read_only": filesystem.read_only,
                "read_only_expected": read_only_expected,
                "mount_source": mount_info.as_ref().map(|info| info.source.clone()),
                "mount_target": mount_info.as_ref().map(|info| info.target.clone()),
                "fs_type": mount_info.as_ref().map(|info| info.fs_type.clone()),
                "mount_options": mount_info
                    .as_ref()
                    .map(|info| info.options.clone())
                    .unwrap_or_default(),
            },
            "expected_subdirectories": expected_subdirectories,
            "subdirectories": subdirectories,
            "missing_subdirectories": missing_subdirectories,
        }),
        health: if (filesystem.read_only && !read_only_expected)
            || usage_ratio >= 0.95
            || inode_usage_ratio >= 0.95
            || (expected_subdirectories_len > 0
                && expected_subdirectories_len == missing_subdirectories_len)
        {
            ServiceHealth::Degraded
        } else {
            ServiceHealth::Healthy
        },
    })
}

fn probe_inventory_service(service: &ServiceSnapshot) -> Result<ProbeResult> {
    Ok(ProbeResult {
        endpoint: None,
        summary: format!(
            "{} is configured as a host-managed service; no HTTP probe surface is defined",
            service.display_name
        ),
        metrics: json!({
            "probe": "inventory_only",
            "probe_skipped": true,
            "hosts": service.hosts,
            "reason": "host-managed service has no configured HTTP base URL",
        }),
        health: ServiceHealth::Healthy,
    })
}

async fn probe_ollama(
    client: &Client,
    config: &ConductorConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let external = resolve_http_external_config(config, service.service_key.as_str());
    let base_url = resolve_base_url(service, external)
        .ok_or_else(|| anyhow!("no Ollama base URL available"))?;

    let tags = get_json(
        client,
        &base_url,
        "/api/tags",
        external.bearer_token.as_deref(),
    )
    .await?;

    let model_count = tags
        .get("models")
        .and_then(Value::as_array)
        .map(|models| models.len())
        .unwrap_or(0);

    Ok(ProbeResult {
        endpoint: Some(base_url),
        summary: format!(
            "Ollama availability confirmed via /api/tags ({} models visible)",
            model_count
        ),
        metrics: json!({
            "availability": tags,
            "model_count": model_count,
        }),
        health: ServiceHealth::Healthy,
    })
}
/// Product readiness must come from its own database-backed surface. Falling
/// back to Continuum's URL/token would report the controller as the product and
/// forward an unrelated privileged credential. Liveness alone is insufficient.
async fn probe_business_product(client: &Client, service: &ServiceSnapshot) -> Result<ProbeResult> {
    let base = service
        .internal_url
        .as_deref()
        .ok_or_else(|| anyhow!("business product has no internal URL"))?;
    let external = ExternalServiceConfig::default();
    let ready = get_json_with_auth(client, base, "/readyz", &external).await?;
    let identity_matches =
        ready.get("service").and_then(Value::as_str) == Some(service.service_key.as_str());
    let healthy = identity_matches && ready.get("status").and_then(Value::as_str) == Some("ready");
    Ok(ProbeResult {
        endpoint: Some(format!("{base}/readyz")),
        summary: format!(
            "{} database readiness; business/model qualification is separate",
            service.display_name
        ),
        metrics: json!({"readiness":ready,"path_used":"/readyz","model_qualification":"not_assessed","identity_matches":identity_matches}),
        health: if healthy {
            ServiceHealth::Healthy
        } else {
            ServiceHealth::Degraded
        },
    })
}

async fn probe_generic(
    client: &Client,
    external: &ExternalServiceConfig,
    service: &ServiceSnapshot,
) -> Result<ProbeResult> {
    let candidates = base_url_candidates(service, external);
    if candidates.is_empty() {
        return Err(anyhow!("no base URL available"));
    }

    let checks = future::join_all(candidates.iter().cloned().map(|base_url| async move {
        let result: Result<ProbeResult> = async {
            let (healthz_result, health_result, api_health_result, tags_result) = tokio::join!(
                get_json_with_auth(client, &base_url, "/healthz", external),
                get_json_with_auth(client, &base_url, "/health", external),
                get_json_with_auth(client, &base_url, "/api/health", external),
                get_json_with_auth(client, &base_url, "/api/tags", external),
            );
            let probe = match (
                healthz_result,
                health_result,
                api_health_result,
                tags_result,
            ) {
                (Ok(value), _, _, _) => Ok((value, "/healthz")),
                (Err(_), Ok(value), _, _) => Ok((value, "/health")),
                (Err(_), Err(_), Ok(value), _) => Ok((value, "/api/health")),
                (Err(_), Err(_), Err(_), Ok(value)) => Ok((value, "/api/tags")),
                (Err(error), _, _, _) => Err(error),
            }?;

            Ok(ProbeResult {
                endpoint: Some(base_url.clone()),
                summary: format!(
                    "{} health surface retrieved via {}",
                    service.display_name, probe.1
                ),
                metrics: json!({
                    "health": probe.0,
                    "path_used": probe.1,
                }),
                health: ServiceHealth::Healthy,
            })
        }
        .await;
        (base_url, result)
    }))
    .await;

    let mut attempts = Vec::new();
    for (base_url, result) in checks {
        match result {
            Ok(probe) => return Ok(probe),
            Err(error) => attempts.push(format!("{base_url}: {error}")),
        }
    }

    Err(anyhow!("no base URL available ({})", attempts.join("; ")))
}

pub async fn gail_plan_summary(
    client: &Client,
    config: &ConductorConfig,
    topology_summary: &Value,
    discovered_base_url: Option<&str>,
) -> Result<Option<Value>> {
    if !config.integrations.gail.enabled {
        return Ok(None);
    }
    let Some(base_url) = config
        .integrations
        .gail
        .base_url
        .clone()
        .or_else(|| discovered_base_url.map(ToString::to_string))
    else {
        return Ok(None);
    };
    let prompt = format!(
        "Return only valid JSON with this shape: {{\"actions\":[{{\"title\":\"...\",\"reason\":\"...\"}}]}}. Include at most three highest-leverage actions. Use only the supplied typed findings, recommendation summaries, and runtime evidence; do not invent incidents, files, or metrics. Prefer one concrete next action per finding, mention uncertainty when evidence is incomplete, and return an empty actions array when no evidence supports an action. Keep each title and reason concise. Bounded topology context ({} characters): {}",
        topology_summary.to_string().len(),
        topology_summary
    );
    let completion_prompt = prompt.clone();
    let neuromorphic_prompt = prompt;
    let (completion, neuromorphic) = tokio::join!(
        async {
            post_json_with_timeout(
                client,
                &base_url,
                "/v1/llm/complete",
                config.integrations.gail.bearer_token.as_deref(),
                &json!({
                    "workflow": config.planning.gail_workflow,
                    "role": "planner",
                    "messages": [
                        {"role": "system", "content": "You are the NeuralMimicry Conductor planner. Focus on reliability, latency, resource use, and safe self-improvement."},
                        {"role": "user", "content": completion_prompt}
                    ],
                    "include_configured": true,
                    "selection_mode": "best",
                    "max_candidates": 3,
                    // Room for reasoning and a concise JSON answer, while
                    // leaving most of the provider context for the estate
                    // summary: Gail compacts the prompt into the context
                    // left after `max_tokens` (at 16,384 only its 2,048-token
                    // floor, which halved a ~4,000-token summary).
                    "max_tokens": crate::GAIL_JSON_MAX_OUTPUT_TOKENS,
                    "temperature": 0.0,
                    "reasoning_effort": "medium",
                    "timeout_seconds": config.integrations.gail.timeout_seconds.max(30),
                    "request_category": "planner_json"
                }),
                config.integrations.gail.timeout_seconds.max(30),
            )
            .await
            .ok()
        },
        async {
            post_json(
                client,
                &base_url,
                "/v1/neuromorphic/analyze",
                config.integrations.gail.bearer_token.as_deref(),
                &json!({
                    "workflow": config.planning.gail_workflow,
                    "role": "researcher",
                    "text": neuromorphic_prompt,
                }),
            )
            .await
            .ok()
        }
    );

    if completion.is_none() && neuromorphic.is_none() {
        return Ok(None);
    }

    Ok(Some(json!({
        "completion": completion,
        "neuromorphic": neuromorphic,
    })))
}

fn summarize_prometheus_targets(
    data: &Value,
) -> (BTreeMap<String, PrometheusJobSummary>, usize, usize, usize) {
    let active_targets = data
        .get("activeTargets")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let dropped_targets_total = data
        .get("droppedTargets")
        .and_then(Value::as_array)
        .map(|items| items.len())
        .unwrap_or(0);
    let mut jobs = BTreeMap::new();
    let mut down_targets_total = 0usize;

    for target in &active_targets {
        let labels = target.get("labels").and_then(Value::as_object);
        let discovered_labels = target.get("discoveredLabels").and_then(Value::as_object);
        let job_name = labels
            .and_then(|labels| labels.get("job"))
            .and_then(Value::as_str)
            .or_else(|| {
                discovered_labels
                    .and_then(|labels| labels.get("job"))
                    .and_then(Value::as_str)
            })
            .or_else(|| target.get("scrapePool").and_then(Value::as_str))
            .unwrap_or("unknown")
            .trim()
            .to_string();

        let summary = jobs
            .entry(job_name.clone())
            .or_insert_with(|| PrometheusJobSummary {
                service_key: infer_service_key_from_observability_name(&job_name),
                ..PrometheusJobSummary::default()
            });
        summary.total_targets += 1;
        match target.get("health").and_then(Value::as_str) {
            Some("up") => summary.healthy_targets += 1,
            _ => {
                summary.down_targets += 1;
                down_targets_total += 1;
            }
        }
        if let Some(last_error) = target
            .get("lastError")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            summary.last_errors.insert(last_error.to_string());
        }
    }

    (
        jobs,
        active_targets.len(),
        dropped_targets_total,
        down_targets_total,
    )
}

fn infer_service_key_from_observability_name(name: &str) -> Option<String> {
    let lowered = name.to_ascii_lowercase();
    for (pattern, service_key) in [
        ("tracey", "tracey"),
        ("continuum", "continuum"),
        ("conductor", "conductor"),
        ("gail", "gail"),
        ("refiner", "refiner"),
        ("aarnn", "aarnn"),
        // Not a bare "ames": it is a substring of unrelated names ("games").
        ("ames-web", "ames"),
        ("ames_web", "ames"),
        ("ollama", "ollama"),
        ("customers", "customers"),
        ("billing", "billing"),
        ("nmchain", "nmchain"),
        ("postgres", "postgres"),
        ("prometheus", "prometheus"),
        ("grafana", "grafana"),
    ] {
        if lowered.contains(pattern) {
            return Some(service_key.to_string());
        }
    }
    None
}

fn resolve_postgres_connection_string(
    config: &ConductorConfig,
    integration: &PostgresIntegrationConfig,
) -> Option<(String, &'static str)> {
    if let Some(connection_string) = integration
        .connection_string
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        return Some((connection_string.to_string(), "configured"));
    }
    if !config.database.url.trim().is_empty() {
        return Some((config.database.url.clone(), "conductor_database_fallback"));
    }
    None
}

fn resolve_shared_storage_mount_path(
    integration: &SharedStorageIntegrationConfig,
    service: &ServiceSnapshot,
) -> Option<PathBuf> {
    if let Some(path) = integration.mount_path.clone() {
        return Some(path);
    }

    let mut candidates = Vec::new();
    let mut seen = BTreeSet::new();

    for value in [
        service
            .raw_defaults
            .get("qc01_shared_storage_root")
            .and_then(Value::as_str),
        service
            .raw_defaults
            .get("rk1_shared_storage_nfs_path")
            .and_then(Value::as_str),
        service
            .raw_defaults
            .get("rk1_shared_build_storage_mount_path")
            .and_then(Value::as_str),
    ] {
        let Some(value) = value else {
            continue;
        };
        let path = PathBuf::from(value.trim());
        if !path.as_os_str().is_empty() && seen.insert(path.display().to_string()) {
            candidates.push(path);
        }
    }

    for path in service
        .storage_paths
        .iter()
        .filter(|path| path.contains("shared"))
        .chain(service.storage_paths.iter())
    {
        let candidate = PathBuf::from(path.trim());
        if !candidate.as_os_str().is_empty() && seen.insert(candidate.display().to_string()) {
            candidates.push(candidate);
        }
    }

    let fallback = PathBuf::from("/home/continuum-shared-storage");
    if seen.insert(fallback.display().to_string()) {
        candidates.push(fallback);
    }

    candidates.into_iter().next()
}

fn shared_storage_expected_subdirectories(service: &ServiceSnapshot) -> Vec<String> {
    let mut seen = BTreeSet::new();
    service
        .raw_defaults
        .get("qc01_shared_storage_subdirs")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .filter(|value| seen.insert((*value).to_string()))
        .map(ToString::to_string)
        .collect()
}

fn stat_filesystem(path: &Path) -> Result<FilesystemProbeStats> {
    let raw_path = CString::new(path.as_os_str().as_bytes())?;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    let rc = unsafe { libc::statvfs(raw_path.as_ptr(), stats.as_mut_ptr()) };
    if rc != 0 {
        return Err(anyhow!(
            "statvfs failed for {}: {}",
            path.display(),
            std::io::Error::last_os_error()
        ));
    }
    let stats = unsafe { stats.assume_init() };
    let block_size = if stats.f_frsize > 0 {
        stats.f_frsize as u64
    } else {
        stats.f_bsize as u64
    };

    Ok(FilesystemProbeStats {
        bytes_total: (stats.f_blocks as u64).saturating_mul(block_size),
        bytes_free: (stats.f_bfree as u64).saturating_mul(block_size),
        bytes_available: (stats.f_bavail as u64).saturating_mul(block_size),
        inode_total: stats.f_files as u64,
        inode_free: stats.f_ffree as u64,
        inode_available: stats.f_favail as u64,
        read_only: (stats.f_flag & (libc::ST_RDONLY as libc::c_ulong)) != 0,
    })
}

fn mount_info_for_path(path: &Path) -> Option<MountInfo> {
    let path = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let path = path.to_string_lossy().to_string();
    let mounts = fs::read_to_string("/proc/mounts").ok()?;
    let mut best_match: Option<MountInfo> = None;

    for line in mounts.lines() {
        let mut parts = line.split_whitespace();
        let source = unescape_mount_field(parts.next()?);
        let target = unescape_mount_field(parts.next()?);
        let fs_type = parts.next()?.to_string();
        let options = parts
            .next()
            .unwrap_or_default()
            .split(',')
            .filter(|value| !value.is_empty())
            .map(ToString::to_string)
            .collect::<Vec<_>>();

        if !(path == target || path.starts_with(&(target.clone() + "/"))) {
            continue;
        }

        if best_match
            .as_ref()
            .is_none_or(|current| target.len() > current.target.len())
        {
            best_match = Some(MountInfo {
                source,
                target,
                fs_type,
                options,
            });
        }
    }

    best_match
}

fn unescape_mount_field(value: &str) -> String {
    value
        .replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
}

pub(crate) async fn get_json(
    client: &Client,
    base_url: &str,
    path: &str,
    bearer_token: Option<&str>,
) -> Result<Value> {
    let mut request = client.get(format!("{}{}", base_url.trim_end_matches('/'), path));
    if let Some(token) = bearer_token.filter(|value| !value.trim().is_empty()) {
        request = request.bearer_auth(token);
    }
    let response = request.send().await?;
    decode_json(response).await
}

pub(crate) async fn post_json(
    client: &Client,
    base_url: &str,
    path: &str,
    bearer_token: Option<&str>,
    body: &Value,
) -> Result<Value> {
    let mut request = client
        .post(format!("{}{}", base_url.trim_end_matches('/'), path))
        .json(body);
    if let Some(token) = bearer_token.filter(|value| !value.trim().is_empty()) {
        request = request.bearer_auth(token);
    }
    let response = request.send().await?;
    decode_json(response).await
}

/// Use a request-scoped timeout for integrations whose valid work can exceed
/// the short discovery/probe timeout used by the shared client.  The timeout
/// remains bounded by the integration's configured value and does not make
/// unrelated discovery calls wait longer.
pub(crate) async fn post_json_with_timeout(
    client: &Client,
    base_url: &str,
    path: &str,
    bearer_token: Option<&str>,
    body: &Value,
    timeout_seconds: u64,
) -> Result<Value> {
    let mut request = client
        .post(format!("{}{}", base_url.trim_end_matches('/'), path))
        .timeout(Duration::from_secs(timeout_seconds.max(1)))
        .json(body);
    if let Some(token) = bearer_token.filter(|value| !value.trim().is_empty()) {
        request = request.bearer_auth(token);
    }
    let response = request.send().await?;
    decode_json(response).await
}

pub(crate) async fn decode_json(response: reqwest::Response) -> Result<Value> {
    let status = response.status();
    let body = response.json::<Value>().await.unwrap_or_else(|_| json!({}));
    if status.is_success() {
        return Ok(body);
    }
    let message = body
        .get("message")
        .and_then(Value::as_str)
        .or_else(|| body.get("error").and_then(Value::as_str))
        .unwrap_or("request failed");
    let prefix = match status {
        StatusCode::UNAUTHORIZED => "unauthorized",
        StatusCode::FORBIDDEN => "forbidden",
        StatusCode::NOT_FOUND => "not_found",
        _ => "upstream_error",
    };
    Err(anyhow!("{}: {}", prefix, message))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router,
        extract::Query,
        http::{HeaderMap, StatusCode, header},
        response::{IntoResponse, Response},
        routing::{get, post},
    };
    use tokio::net::TcpListener;

    async fn spawn_mock_github(
        run_conclusion: &'static str,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let app = Router::new().route(
            "/repos/neuralmimicry/conductor/actions/workflows/ci.yml/runs",
            get(move || async move {
                Json(json!({
                    "workflow_runs": [
                        {
                            "id": 42,
                            "name": "CI",
                            "status": "completed",
                            "conclusion": run_conclusion,
                            "html_url": "https://github.com/neuralmimicry/conductor/actions/runs/42",
                            "run_number": 7,
                            "head_sha": "abc123",
                            "event": "push",
                            "updated_at": "2026-04-30T10:00:00Z"
                        }
                    ]
                }))
            }),
        );

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind github mock");
        let addr = listener.local_addr().expect("github mock addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve github mock");
        });
        (format!("http://{}", addr), handle)
    }

    async fn spawn_mock_recovery_prometheus() -> (String, tokio::task::JoinHandle<()>) {
        async fn query(
            headers: HeaderMap,
            Query(params): Query<BTreeMap<String, String>>,
        ) -> Response {
            if headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                != Some("Bearer recovery-secret")
            {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({"error": "unauthorized"})),
                )
                    .into_response();
            }
            let query = params.get("query").cloned().unwrap_or_default();
            if !query.contains("namespace=\"gail\"")
                || !query.contains("deployment=\"gail\"")
                || !query.contains("cluster=\"sm00\"")
            {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": "unexpected selector"})),
                )
                    .into_response();
            }
            let value = if query.starts_with("kube_deployment_spec_replicas") {
                "3"
            } else {
                "2"
            };
            Json(json!({
                "status": "success",
                "data": {
                    "resultType": "vector",
                    "result": [{
                        "metric": {"namespace": "gail", "deployment": "gail", "cluster": "sm00"},
                        "value": [chrono::Utc::now().timestamp().to_string(), value]
                    }]
                }
            }))
            .into_response()
        }
        let app = Router::new().route("/api/v1/query", get(query));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind prometheus mock");
        let addr = listener.local_addr().expect("prometheus mock addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve prometheus mock");
        });
        (format!("http://{}", addr), handle)
    }

    fn sample_refiner_service(base_url: String) -> ServiceSnapshot {
        ServiceSnapshot {
            service_key: "refiner".to_string(),
            display_name: "Refiner".to_string(),
            kind: "tenant_service".to_string(),
            role_name: "continuum_tenant_refiner".to_string(),
            playbooks: vec![],
            host_targets: vec![],
            hosts: vec![],
            namespace: None,
            service_name: None,
            deployment_environment: None,
            internal_url: None,
            public_url: Some(base_url),
            repo_path: None,
            repo_url: None,
            repo_branch: None,
            health: ServiceHealth::Unknown,
            capabilities: vec![],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({}),
            discovered_at: crate::models::now_utc(),
            updated_at: crate::models::now_utc(),
        }
    }

    fn has_refiner_session(headers: &HeaderMap) -> bool {
        headers
            .get(header::COOKIE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.contains("refiner_session=ok"))
    }

    async fn spawn_mock_refiner_control_room() -> (String, tokio::task::JoinHandle<()>) {
        async fn health() -> Json<Value> {
            Json(json!({"status": "ok"}))
        }

        async fn login() -> Response {
            (
                [(header::SET_COOKIE, "refiner_session=ok; Path=/; HttpOnly")],
                Json(json!({"status": "ok"})),
            )
                .into_response()
        }

        async fn capabilities(headers: HeaderMap) -> Response {
            if !has_refiner_session(&headers) {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({"error": "unauthorized"})),
                )
                    .into_response();
            }
            Json(json!({
                "workflows": [{"id": "project_solver"}],
                "skills_catalog": {"total": 1},
            }))
            .into_response()
        }

        async fn ai_orchestration(
            headers: HeaderMap,
            Query(params): Query<BTreeMap<String, String>>,
        ) -> Response {
            if !has_refiner_session(&headers) {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({"error": "unauthorized"})),
                )
                    .into_response();
            }
            Json(json!({
                "enabled": true,
                "provider_count": 1,
                "limit": params.get("limit").and_then(|value| value.parse::<usize>().ok()),
            }))
            .into_response()
        }

        let app = Router::new()
            .route("/api/health", get(health))
            .route("/api/login", post(login))
            .route("/api/capabilities", get(capabilities))
            .route("/api/admin/ai-orchestration", get(ai_orchestration));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind refiner mock");
        let addr = listener.local_addr().expect("refiner mock addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve refiner mock");
        });
        (format!("http://{}", addr), handle)
    }

    #[tokio::test]
    async fn fetch_latest_github_actions_evidence_reports_success() {
        let (base_url, handle) = spawn_mock_github("success").await;
        let mut config = ConductorConfig::default();
        config.discovery.github.api_base_url = base_url;

        let client = build_http_client(5).expect("client");
        let evidence = fetch_latest_github_actions_evidence(
            &client,
            &config,
            "neuralmimicry",
            "conductor",
            "main",
            "ci.yml",
        )
        .await
        .expect("github evidence");

        assert!(evidence.succeeded);
        assert_eq!(
            evidence
                .run
                .as_ref()
                .and_then(|run| run.conclusion.as_deref()),
            Some("success")
        );

        handle.abort();
    }

    #[tokio::test]
    async fn recovery_metrics_require_authenticated_exact_fresh_target_series() {
        let (base_url, handle) = spawn_mock_recovery_prometheus().await;
        let mut config = ConductorConfig::default();
        config.integrations.prometheus.enabled = true;
        config.integrations.prometheus.base_url = Some(base_url);
        config.integrations.prometheus.bearer_token = Some("recovery-secret".to_string());
        config.recovery.max_metric_age_seconds = 90;
        let target = RecoveryTargetConfig {
            service_key: "gail".to_string(),
            cluster_id: "sm00".to_string(),
            namespace: "gail".to_string(),
            deployment: "gail".to_string(),
            prometheus_labels: BTreeMap::from([("cluster".to_string(), "sm00".to_string())]),
        };

        let observation = query_recovery_deployment_metrics(
            &build_http_client(5).expect("client"),
            &config,
            None,
            &target,
        )
        .await
        .expect("fresh recovery observation");
        assert_eq!(observation.desired_replicas, 3);
        assert_eq!(observation.available_replicas, 2);

        handle.abort();
    }

    #[test]
    fn recovery_metric_parser_rejects_ambiguous_series() {
        let target = RecoveryTargetConfig {
            service_key: "gail".to_string(),
            cluster_id: "spirit".to_string(),
            namespace: "gail".to_string(),
            deployment: "gail".to_string(),
            prometheus_labels: BTreeMap::new(),
        };
        let payload = json!({
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": [
                    {"metric": {"namespace": "gail", "deployment": "gail"}, "value": [chrono::Utc::now().timestamp(), "2"]},
                    {"metric": {"namespace": "gail", "deployment": "gail", "cluster": "other"}, "value": [chrono::Utc::now().timestamp(), "2"]}
                ]
            }
        });

        assert!(exact_prometheus_scalar(&payload, "test", &target).is_err());
    }

    #[tokio::test]
    async fn refiner_probe_uses_configured_login_for_control_room_surfaces() {
        let (base_url, handle) = spawn_mock_refiner_control_room().await;
        let mut config = ConductorConfig::default();
        config.integrations.refiner.enabled = true;
        config.integrations.refiner.base_url = Some(base_url.clone());
        config.integrations.refiner.username = Some("admin".to_string());
        config.integrations.refiner.password = Some("secret".to_string());
        config.integrations.refiner.timeout_seconds = 2;

        let service = sample_refiner_service(base_url.clone());
        let client = build_http_client(2).expect("client");

        let probe = probe_service(&client, &config, &service)
            .await
            .expect("refiner probe");

        assert_eq!(probe.endpoint.as_deref(), Some(base_url.as_str()));
        assert_eq!(probe.metrics["health"]["status"].as_str(), Some("ok"));
        assert_eq!(
            probe.metrics["capabilities"]["workflows"][0]["id"].as_str(),
            Some("project_solver")
        );
        assert_eq!(
            probe.metrics["ai_orchestration"]["provider_count"].as_u64(),
            Some(1)
        );
        assert_eq!(probe.metrics["ai_orchestration"]["limit"].as_u64(), Some(8));

        handle.abort();
    }

    /// CONDUCTOR-G06: a filesystem call that never returns (a hard NFS
    /// mount with its server gone) must time out without blocking the
    /// runtime, and must not pile up probe threads.
    #[tokio::test]
    async fn filesystem_probe_times_out_and_does_not_pile_up_threads() {
        let path = PathBuf::from(format!("/conductor-test/hung-{}", uuid::Uuid::new_v4()));
        let started = std::time::Instant::now();
        let error = run_filesystem_probe(path.clone(), Duration::from_millis(200), |_| {
            std::thread::sleep(Duration::from_millis(1_500));
            Ok(())
        })
        .await
        .expect_err("hung probe times out");
        assert!(started.elapsed() < Duration::from_millis(1_000));
        assert!(error.to_string().starts_with("timeout:"), "{error}");

        // The stuck thread still owns the path: no second thread is started.
        let error = run_filesystem_probe(path.clone(), Duration::from_secs(5), |_| Ok(()))
            .await
            .expect_err("fails fast while the earlier probe is stuck");
        assert!(error.to_string().contains("has not returned"), "{error}");

        // Once the stuck call returns, probing works again.
        tokio::time::sleep(Duration::from_millis(1_600)).await;
        run_filesystem_probe(path, Duration::from_secs(5), |_| Ok(()))
            .await
            .expect("probe after recovery");
    }

    #[tokio::test]
    async fn shared_storage_probe_inspects_a_local_mount() {
        let mount = tempfile::tempdir().expect("tempdir");
        let mut config = ConductorConfig::default();
        config.integrations.shared_storage.mount_path = Some(mount.path().to_path_buf());
        config.integrations.shared_storage.read_only_expected = true;
        let mut service = sample_refiner_service("http://127.0.0.1:9".to_string());
        service.service_key = "shared-storage".to_string();
        let probe = probe_service(&build_http_client(2).unwrap(), &config, &service)
            .await
            .expect("storage probe");
        assert_eq!(
            probe.metrics["mount_path"].as_str(),
            Some(mount.path().display().to_string().as_str())
        );
        assert_eq!(probe.metrics["filesystem"]["read_only_expected"], true);
        assert!(
            probe.metrics["filesystem"]["bytes_total"]
                .as_u64()
                .unwrap_or(0)
                > 0
        );
    }

    /// Every probe has an overall deadline, even when its HTTP client would
    /// wait longer (here: a peer that accepts and never answers).
    #[tokio::test]
    async fn probe_service_enforces_an_overall_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let handle = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let mut config = ConductorConfig::default();
        config.discovery.probe_deadline_seconds = 1;
        let mut service = sample_refiner_service(format!("http://{addr}"));
        service.service_key = "webots".to_string();
        let started = std::time::Instant::now();
        let error = probe_service(&build_http_client(30).unwrap(), &config, &service)
            .await
            .expect_err("deadline");
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(error.to_string().contains("timeout"), "{error}");
        handle.abort();
    }

    #[tokio::test]
    async fn generic_probe_accepts_api_health_surface() {
        async fn api_health() -> Json<Value> {
            Json(json!({"status": "ok", "service": "webots"}))
        }

        let app = Router::new().route("/api/health", get(api_health));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind generic mock");
        let addr = listener.local_addr().expect("generic mock addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve generic mock");
        });

        let base_url = format!("http://{}", addr);
        let mut service = sample_refiner_service(base_url.clone());
        service.service_key = "webots".to_string();
        service.display_name = "Webots".to_string();
        let client = build_http_client(2).expect("client");

        let probe = probe_service(&client, &ConductorConfig::default(), &service)
            .await
            .expect("generic probe");

        assert_eq!(probe.endpoint.as_deref(), Some(base_url.as_str()));
        assert_eq!(probe.metrics["path_used"].as_str(), Some("/api/health"));
        assert_eq!(probe.health, ServiceHealth::Healthy);

        handle.abort();
    }

    #[test]
    fn resolve_base_url_prefers_internal_before_public() {
        let service = ServiceSnapshot {
            service_key: "prometheus".to_string(),
            display_name: "Prometheus".to_string(),
            kind: "observability".to_string(),
            role_name: "continuum_tenant_prometheus".to_string(),
            playbooks: vec![],
            host_targets: vec![],
            hosts: vec![],
            namespace: None,
            service_name: None,
            deployment_environment: None,
            internal_url: Some("http://prometheus.prometheus.svc.cluster.local:9090".to_string()),
            public_url: Some("https://prometheus.neuralmimicry.ai".to_string()),
            repo_path: None,
            repo_url: None,
            repo_branch: None,
            health: ServiceHealth::Unknown,
            capabilities: vec![],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({}),
            discovered_at: crate::models::now_utc(),
            updated_at: crate::models::now_utc(),
        };
        let external = ExternalServiceConfig::default();
        assert_eq!(
            resolve_base_url(&service, &external).as_deref(),
            Some("http://prometheus.prometheus.svc.cluster.local:9090")
        );
    }

    #[test]
    fn base_url_candidates_keep_external_first_then_internal_then_public() {
        let service = ServiceSnapshot {
            service_key: "prometheus".to_string(),
            display_name: "Prometheus".to_string(),
            kind: "observability".to_string(),
            role_name: "continuum_tenant_prometheus".to_string(),
            playbooks: vec![],
            host_targets: vec![],
            hosts: vec![],
            namespace: None,
            service_name: None,
            deployment_environment: None,
            internal_url: Some("http://prometheus.prometheus.svc.cluster.local:9090".to_string()),
            public_url: Some("https://prometheus.neuralmimicry.ai".to_string()),
            repo_path: None,
            repo_url: None,
            repo_branch: None,
            health: ServiceHealth::Unknown,
            capabilities: vec![],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({}),
            discovered_at: crate::models::now_utc(),
            updated_at: crate::models::now_utc(),
        };
        let mut external = ExternalServiceConfig::default();
        external.base_url = Some("http://127.0.0.1:9090".to_string());
        assert_eq!(
            base_url_candidates(&service, &external),
            vec![
                "http://127.0.0.1:9090".to_string(),
                "http://prometheus.prometheus.svc.cluster.local:9090".to_string(),
                "https://prometheus.neuralmimicry.ai".to_string(),
            ]
        );
    }

    #[test]
    fn grafana_access_state_distinguishes_auth_from_transport_failures() {
        assert_eq!(
            grafana_access_state(&Err(anyhow!("unauthorized: login required"))),
            "auth_limited"
        );
        assert_eq!(
            grafana_access_state(&Err(anyhow!("forbidden: insufficient scope"))),
            "auth_limited"
        );
        assert_eq!(
            grafana_access_state(&Err(anyhow!("request timed out"))),
            "unavailable"
        );
        assert_eq!(grafana_access_state(&Ok(json!([]))), "authorized");
    }

    #[test]
    fn postgres_observability_permission_error_matches_pg_stat_database_denial() {
        let error =
            sqlx::Error::Protocol("permission denied for view pg_stat_database".to_string());

        assert!(postgres_observability_permission_error(&error));
        assert!(!postgres_observability_permission_error(
            &sqlx::Error::Protocol("connection refused".to_string(),)
        ));
    }
}

#[cfg(test)]
mod business_product_probe_tests {
    use super::*;
    use axum::{Json, Router, http::HeaderMap, routing::get};

    #[tokio::test]
    async fn product_probe_uses_own_readiness_without_continuum_credential_or_url() {
        async fn ready(headers: HeaderMap) -> Json<Value> {
            assert!(!headers.contains_key("authorization"));
            Json(json!({"status":"ready","service":"cora"}))
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().route("/readyz", get(ready)))
                .await
                .unwrap();
        });
        let mut config = ConductorConfig::default();
        config.integrations.continuum.base_url = Some("http://127.0.0.1:1".into());
        config.integrations.continuum.bearer_token = Some("must-never-be-forwarded".into());
        let now = crate::models::now_utc();
        let mut service = ServiceSnapshot {
            service_key: "cora".into(),
            display_name: "Cora".into(),
            kind: "tenant_service".into(),
            role_name: "continuum_tenant_business_suite".into(),
            playbooks: vec![],
            host_targets: vec![],
            hosts: vec![],
            namespace: Some("cora".into()),
            service_name: Some("cora".into()),
            deployment_environment: None,
            internal_url: Some(base.clone()),
            public_url: None,
            repo_path: None,
            repo_url: None,
            repo_branch: None,
            health: ServiceHealth::Unknown,
            capabilities: vec![],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({}),
            discovered_at: now,
            updated_at: now,
        };
        let result = probe_service(&build_http_client(2).unwrap(), &config, &service)
            .await
            .unwrap();
        assert_eq!(result.health, ServiceHealth::Healthy);
        assert_eq!(result.endpoint, Some(format!("{base}/readyz")));
        assert_eq!(result.metrics["model_qualification"], "not_assessed");
        service.service_key = "foresight".into();
        let wrong_identity = probe_service(&build_http_client(2).unwrap(), &config, &service)
            .await
            .unwrap();
        assert_eq!(wrong_identity.health, ServiceHealth::Degraded);
        server.abort();
    }
}

#[cfg(test)]
mod ames_probe_tests {
    use super::*;
    use axum::{
        Json, Router,
        extract::State,
        http::{HeaderMap, StatusCode},
        response::{IntoResponse, Response},
        routing::get,
    };
    use std::sync::{Arc, Mutex};

    const OBSERVE_TOKEN: &str = "ames-observe-token";

    /// Request path and Authorization header, in arrival order.
    type RecordedRequests = Vec<(String, Option<String>)>;

    #[derive(Clone)]
    struct MockAmes {
        ready: bool,
        requests: Arc<Mutex<RecordedRequests>>,
    }

    impl MockAmes {
        fn record(&self, path: &str, headers: &HeaderMap) {
            let authorization = headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            self.requests
                .lock()
                .unwrap()
                .push((path.to_string(), authorization));
        }

        fn requests(&self) -> RecordedRequests {
            self.requests.lock().unwrap().clone()
        }
    }

    async fn healthz(State(state): State<MockAmes>, headers: HeaderMap) -> Json<Value> {
        state.record(AMES_HEALTH_PATH, &headers);
        Json(json!({"ok": true}))
    }

    async fn readyz(State(state): State<MockAmes>, headers: HeaderMap) -> Response {
        state.record(AMES_READINESS_PATH, &headers);
        if state.ready {
            Json(json!({"ok": true})).into_response()
        } else {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"ok": false, "error": "circuit directory not scanned"})),
            )
                .into_response()
        }
    }

    async fn capacity(State(state): State<MockAmes>, headers: HeaderMap) -> Response {
        state.record(AMES_CAPACITY_PATH, &headers);
        let expected = format!("Bearer {OBSERVE_TOKEN}");
        if headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            == Some(expected.as_str())
        {
            Json(json!({"slots_total": 4, "slots_in_use": 1, "demand_unmet": 0})).into_response()
        } else {
            (
                StatusCode::FORBIDDEN,
                Json(json!({"error": "ames:observe required"})),
            )
                .into_response()
        }
    }

    async fn spawn_mock_ames(ready: bool) -> (String, MockAmes, tokio::task::JoinHandle<()>) {
        let state = MockAmes {
            ready,
            requests: Arc::new(Mutex::new(Vec::new())),
        };
        let app = Router::new()
            .route(AMES_HEALTH_PATH, get(healthz))
            .route(AMES_READINESS_PATH, get(readyz))
            .route(AMES_CAPACITY_PATH, get(capacity))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (base_url, state, handle)
    }

    fn ames_service() -> ServiceSnapshot {
        let now = crate::models::now_utc();
        ServiceSnapshot {
            service_key: "ames".into(),
            display_name: "AMES".into(),
            kind: "host_service".into(),
            role_name: "ames_web".into(),
            playbooks: vec!["ames_web_site.yml".into()],
            host_targets: vec!["ames_web".into()],
            hosts: vec![],
            namespace: None,
            service_name: None,
            deployment_environment: None,
            internal_url: None,
            public_url: None,
            repo_path: None,
            repo_url: None,
            repo_branch: None,
            health: ServiceHealth::Unknown,
            capabilities: vec![],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({}),
            discovered_at: now,
            updated_at: now,
        }
    }

    fn ames_config(base_url: &str, bearer_token: Option<&str>) -> ConductorConfig {
        let mut config = ConductorConfig::default();
        config.integrations.ames.base_url = Some(base_url.to_string());
        config.integrations.ames.bearer_token = bearer_token.map(str::to_string);
        // The generic fallback is Continuum's config; AMES must never see it.
        config.integrations.continuum.bearer_token = Some("continuum-secret".into());
        config
    }

    #[tokio::test]
    async fn ames_probe_is_healthy_and_sends_the_bearer_only_for_capacity() {
        let (base_url, mock, server) = spawn_mock_ames(true).await;
        let config = ames_config(&base_url, Some(OBSERVE_TOKEN));
        assert!(std::ptr::eq(
            resolve_http_external_config(&config, "ames"),
            &config.integrations.ames
        ));

        let probe = probe_service(&build_http_client(2).unwrap(), &config, &ames_service())
            .await
            .expect("AMES probe");

        assert_eq!(probe.health, ServiceHealth::Healthy);
        assert_eq!(probe.endpoint.as_deref(), Some(base_url.as_str()));
        assert_eq!(probe.metrics["health"]["ok"], true);
        assert_eq!(probe.metrics["ready"], true);
        assert_eq!(probe.metrics["capacity_state"], "retrieved");
        assert_eq!(probe.metrics["capacity"]["slots_total"], 4);
        let requests = mock.requests();
        assert_eq!(requests.len(), 3);
        for (path, authorization) in requests {
            if path == AMES_CAPACITY_PATH {
                assert_eq!(
                    authorization.as_deref(),
                    Some(format!("Bearer {OBSERVE_TOKEN}").as_str())
                );
            } else {
                assert_eq!(authorization, None, "{path} is unauthenticated");
            }
        }
        server.abort();
    }

    #[tokio::test]
    async fn ames_probe_is_degraded_when_live_but_not_ready() {
        let (base_url, _mock, server) = spawn_mock_ames(false).await;
        let config = ames_config(&base_url, Some("rejected-token"));

        let probe = probe_service(&build_http_client(2).unwrap(), &config, &ames_service())
            .await
            .expect("a live service still yields a probe result");

        assert_eq!(probe.health, ServiceHealth::Degraded);
        assert!(probe.summary.contains("not ready"), "{}", probe.summary);
        assert_eq!(probe.metrics["ready"], false);
        let readiness_error = probe.metrics["readiness_error"].as_str().unwrap();
        assert!(
            readiness_error.contains("circuit directory not scanned"),
            "{readiness_error}"
        );
        // A refused capacity read is recorded, never fatal, and never echoes
        // the token.
        assert_eq!(probe.metrics["capacity_state"], "unavailable");
        assert_eq!(probe.metrics["capacity"], Value::Null);
        let capacity_error = probe.metrics["capacity_error"].as_str().unwrap();
        assert!(capacity_error.starts_with("AMES /api/ames/v1/capacity: forbidden"));
        assert!(!probe.metrics.to_string().contains("rejected-token"));
        server.abort();
    }

    #[tokio::test]
    async fn ames_probe_skips_capacity_without_a_bearer_token() {
        let (base_url, mock, server) = spawn_mock_ames(true).await;
        let config = ames_config(&base_url, Some("   "));

        let probe = probe_service(&build_http_client(2).unwrap(), &config, &ames_service())
            .await
            .expect("AMES probe");

        assert_eq!(probe.health, ServiceHealth::Healthy);
        assert_eq!(probe.metrics["capacity_state"], "not_configured");
        assert!(
            mock.requests()
                .iter()
                .all(|(path, authorization)| path != AMES_CAPACITY_PATH && authorization.is_none())
        );
        server.abort();
    }

    #[test]
    fn ames_web_scrape_jobs_map_to_the_ames_service() {
        for job in ["ames-web", "ames_web", "AMES-WEB-qc03"] {
            assert_eq!(
                infer_service_key_from_observability_name(job).as_deref(),
                Some("ames"),
                "{job}"
            );
        }
        assert_eq!(infer_service_key_from_observability_name("games"), None);
    }

    #[tokio::test]
    async fn ames_probe_reports_a_closed_port_as_unreachable() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let config = ames_config(&base_url, Some(OBSERVE_TOKEN));

        let error = probe_service(&build_http_client(2).unwrap(), &config, &ames_service())
            .await
            .expect_err("nothing is listening");

        let message = error.to_string();
        assert!(
            message.starts_with("unreachable: AMES /healthz"),
            "{message}"
        );
        assert!(!message.contains(OBSERVE_TOKEN));
    }
}
