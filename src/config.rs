use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

/// Returns the NeuralMimicry local repo root from `CONDUCTOR_LOCAL_REPO_ROOT`
/// (or `NM_LOCAL_REPO_ROOT`), falling back to `/opt/neuralmimicry`.
fn nm_local_repo_root() -> PathBuf {
    std::env::var("CONDUCTOR_LOCAL_REPO_ROOT")
        .or_else(|_| std::env::var("NM_LOCAL_REPO_ROOT"))
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/opt/neuralmimicry"))
}

/// Returns the SwarmHPC Ansible root from `CONDUCTOR_ANSIBLE_ROOT`
/// (or `NM_SWARMHPC_ANSIBLE_ROOT`), falling back to `/opt/swarmhpc/ansible`.
fn nm_ansible_root() -> PathBuf {
    std::env::var("CONDUCTOR_ANSIBLE_ROOT")
        .or_else(|_| std::env::var("NM_SWARMHPC_ANSIBLE_ROOT"))
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/opt/swarmhpc/ansible"))
}

use anyhow::{Context, Result, anyhow};
use regex::Regex;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ConductorConfig {
    pub server: ServerConfig,
    pub security: SecurityConfig,
    pub storage: StorageConfig,
    pub database: DatabaseConfig,
    pub discovery: DiscoveryConfig,
    pub delivery: DeliveryConfig,
    pub validation: ValidationConfig,
    pub self_test: SelfTestConfig,
    pub integrations: IntegrationsConfig,
    pub planning: PlanningConfig,
    pub execution: ExecutionConfig,
    pub policy: PolicyConfig,
    /// Controls the non-bypassable safety transaction used for sensitive
    /// own-organisation repositories.  Keeping this separate from ordinary
    /// policy makes the rollout controls visible and independently tunable.
    pub safety: SafetyConfig,
    /// Optional workload recovery coordinated through NMC Continuum.
    /// Disabled by default and requires explicit per-deployment targets.
    pub recovery: RecoveryConfig,
    /// Automatic, evidence-gated recovery for explicitly allowlisted physical
    /// hosts managed by Continuum's audited device controller.
    pub host_recovery: HostRecoveryConfig,
    /// Shared-chassis maintenance planning for paired Centriq modules.
    pub maintenance: MaintenanceConfig,
    /// Desired-versus-running version tracking, release lag and governed
    /// convergence.  Disabled by default.
    pub version_tracking: crate::version_drift::VersionTrackingConfig,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub bind_addr: String,
    pub public_base_url: Option<String>,
    pub dashboard_title: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct SecurityConfig {
    /// Holds `conductor:control`.  Compared in constant time.
    pub admin_token: Option<String>,
    /// Admits unauthenticated reads (`conductor:observe` routes).  Off in
    /// production.
    pub allow_dashboard_without_token: bool,
    /// Customers `/api/session` URL.  When set, a bearer that is neither the
    /// admin token nor an intake token is checked there, and the identity's
    /// `service_access.<customers_service_key>` level (`observe`, `use` or
    /// `control`) decides what it may do.  See `crate::auth`.
    pub customers_session_url: Option<String>,
    /// The `service_access` key Conductor reads (default `conductor`).
    pub customers_service_key: String,
    /// How long a Customers answer for a token is reused (default 30 s,
    /// at most 300 s; refusals are reused for at most 2 s).
    pub customers_cache_ttl_seconds: u64,
    /// Timeout for one Customers session check (default 5 s).
    pub customers_timeout_seconds: u64,
    /// Local development only: with no admin token and no Customers session
    /// URL, serve the API without authentication.  Without this flag such a
    /// Conductor fails closed (every authenticated route answers 503).
    pub insecure_allow_unauthenticated: bool,
    /// Least-privilege bearer tokens for services that may only file work
    /// items for a human (`POST /api/v1/work-items`), never approve, change
    /// or execute them, and never read anything.  See `IntakeToken`.
    pub intake_tokens: Vec<IntakeToken>,
    /// Customers identities (the session `user`, for example a service
    /// account's name) that may use only the challenge ledger
    /// (`/api/v1/challenges...`) at whatever level Customers grants them.
    /// Every other route refuses them with 403, so a service that records
    /// challenges cannot also read the estate or file work.
    pub challenge_ledger_only_principals: Vec<String>,
    /// Customers identities that may only open, report and finish their own
    /// agent runs (`POST /api/v1/agent-runs...`), and need `use` there.
    /// Every other route refuses them with 403, so a program that reports
    /// its agents cannot also read the estate, file work or stop a run.
    pub agent_report_only_principals: Vec<String>,
}

/// A bearer token that may only create unapproved, held work items whose
/// `dedupe_key` starts with `dedupe_key_prefix` and whose tags include every
/// `required_tags` entry.  Conductor records such items with the source
/// `intake:<client_id>`.  Every other route rejects the token.
///
/// The token value is never printed (`Debug` redacts it) and never
/// serialised.  An entry whose token is empty, for example because its
/// `${ENV}` variable is unset, is disabled.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IntakeToken {
    pub client_id: String,
    #[serde(skip_serializing)]
    pub token: String,
    pub dedupe_key_prefix: String,
    pub required_tags: Vec<String>,
}

impl std::fmt::Debug for IntakeToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IntakeToken")
            .field("client_id", &self.client_id)
            .field("token", &"[redacted]")
            .field("dedupe_key_prefix", &self.dedupe_key_prefix)
            .field("required_tags", &self.required_tags)
            .finish()
    }
}

impl IntakeToken {
    /// The `source` Conductor records on work items this client files.
    pub fn source(&self) -> String {
        format!("intake:{}", self.client_id)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    pub root_dir: PathBuf,
    pub history_retention_days: u64,
    /// Days an agent run is kept after its last change.  Unset: the same as
    /// `history_retention_days`.
    pub agent_run_retention_days: Option<u64>,
    pub maintenance_interval_seconds: u64,
}

impl StorageConfig {
    pub fn agent_run_retention_days(&self) -> u64 {
        self.agent_run_retention_days
            .unwrap_or(self.history_retention_days)
            .max(1)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct DatabaseConfig {
    pub url: String,
    pub max_connections: u32,
    pub run_migrations: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct DiscoveryConfig {
    pub ansible_root: PathBuf,
    pub local_repo_root: PathBuf,
    pub refresh_interval_seconds: u64,
    pub probe_services: bool,
    /// Timeout for each HTTP request a probe makes.
    pub service_timeout_seconds: u64,
    /// Overall deadline for one service probe, however many requests or
    /// filesystem calls it makes.  A probe that exceeds it reports the
    /// service as unreachable instead of stalling discovery.
    pub probe_deadline_seconds: u64,
    pub github: GitHubDiscoveryConfig,
    pub repo_hints: RepoHints,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct GitHubDiscoveryConfig {
    pub enabled: bool,
    pub api_base_url: String,
    pub owner: String,
    pub token: Option<String>,
    pub timeout_seconds: u64,
    pub max_repositories: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct RepoHints {
    pub conductor_repo: PathBuf,
    pub gail_repo: PathBuf,
    pub tracey_repo: PathBuf,
    pub continuum_repo: PathBuf,
    pub refiner_repo: PathBuf,
    pub aarnn_repo: PathBuf,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct IntegrationsConfig {
    pub gail: ExternalServiceConfig,
    pub tracey: ExternalServiceConfig,
    pub continuum: ExternalServiceConfig,
    pub refiner: ExternalServiceConfig,
    pub aarnn: ExternalServiceConfig,
    /// AMES web (`ames-web`): FPAA circuit provenance, SPICE/PCB views and
    /// FPAA capacity.  `/healthz` and `/readyz` are unauthenticated; the
    /// optional bearer (a Customers-issued service-account token with
    /// `ames:observe`) is sent only to `/api/ames/v1/capacity`.
    pub ames: ExternalServiceConfig,
    pub ollama: ExternalServiceConfig,
    pub grafana: ExternalServiceConfig,
    pub prometheus: ExternalServiceConfig,
    pub postgres: PostgresIntegrationConfig,
    pub shared_storage: SharedStorageIntegrationConfig,
    pub atlassian: AtlassianConfig,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct DeliveryConfig {
    /// Operator-owned release contracts; an empty map blocks automated delivery.
    pub qualified_releases: BTreeMap<String, crate::release::ReleasePolicy>,
    pub auto_advance: bool,
    pub dora_window_days: i64,
    pub require_uat_before_production: bool,
    pub production_canary_percentage: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ValidationConfig {
    pub enabled: bool,
    /// Run the project's own checks on the commit that a job produced, inside
    /// Conductor's own container.  Off: Conductor runs no code of a job, and
    /// the proof of a change is GitHub's verdict on exactly that commit.
    /// Conductor's self-test does not depend on this.
    pub run_on_changes: bool,
    pub require_success: bool,
    pub allow_missing_tooling: bool,
    /// Per-command timeout, also applied to each git step of the checkout.
    pub timeout_seconds: u64,
    pub max_output_bytes: usize,
    pub max_commands: usize,
    /// Writable directory for the per-execution checkout of the commit
    /// Refiner produced.  Validation runs there, never in the read-only
    /// estate mount; each checkout is removed afterwards.
    pub workspace_root: PathBuf,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct SelfTestConfig {
    pub enabled: bool,
    pub refresh_interval_seconds: u64,
    pub auto_queue_regression_work_item: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ExternalServiceConfig {
    pub enabled: bool,
    pub base_url: Option<String>,
    pub bearer_token: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub timeout_seconds: u64,
    pub sync_interval_seconds: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct PostgresIntegrationConfig {
    pub enabled: bool,
    pub connection_string: Option<String>,
    pub timeout_seconds: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct SharedStorageIntegrationConfig {
    pub enabled: bool,
    pub mount_path: Option<PathBuf>,
    /// Conductor may inspect a deliberately read-only diagnostic mount while
    /// the underlying shared export remains writable to its real clients.
    pub read_only_expected: bool,
    /// Deadline for the filesystem calls (stat, statvfs) on the mount.  A
    /// hard NFS mount whose server is gone blocks those calls indefinitely;
    /// past this deadline the probe reports the storage unreachable.
    pub probe_timeout_seconds: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct AtlassianConfig {
    pub enabled: bool,
    pub base_url: Option<String>,
    pub username: Option<String>,
    pub api_token: Option<String>,
    pub timeout_seconds: u64,
    pub sync_interval_seconds: u64,
    pub jira_project_key: Option<String>,
    pub jira_issue_type: String,
    pub confluence_space_key: Option<String>,
    pub confluence_parent_page_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct PlanningConfig {
    pub refresh_interval_seconds: u64,
    pub auto_queue: bool,
    /// Maximum number of consecutive failed executions for one planner work
    /// item, including the initial attempt.  Once reached, the planner stops
    /// reopening the item automatically, even when its recommendation changes;
    /// an admin reopens it (or a later success resets the count).  Zero
    /// disables automatic reopening of failed items.
    pub failed_item_retry_max_attempts: usize,
    /// Base delay between a terminal failure and its bounded planner retry.
    /// The delay doubles with each consecutive failure.
    pub failed_item_retry_backoff_seconds: u64,
    /// Upper bound for the exponential retry delay.
    pub failed_item_retry_max_backoff_seconds: u64,
    pub gail_workflow: String,
    pub minimum_priority: i32,
    /// Maximum serialized estate context sent to Gail's planning model.
    /// Keeping this below the provider context window leaves room for the
    /// planner instructions and structured response.
    pub max_prompt_chars: usize,
    /// Maximum number of repository, finding, and trend records included in
    /// the advisory context. The planner still persists the complete estate.
    pub max_repositories: usize,
    pub max_findings: usize,
    pub max_trends: usize,
    /// How often the challenge-ledger analysis may refit its decision
    /// parameters.  A run refits only when outcomes changed since the last
    /// fit.  Zero disables the scheduled run (the API can still run it).
    pub challenge_analysis_interval_seconds: u64,
    /// Recorders (`recorded_by`, for example `customers:svc_x`) whose
    /// challenges the decision-parameter fits may use besides Conductor's
    /// own.  Empty by default: challenges posted through the API are scored
    /// per challenger but never move t* or V.
    pub challenge_analysis_included_sources: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ExecutionConfig {
    pub enabled: bool,
    pub dry_run: bool,
    pub emergency_stop: bool,
    pub refresh_interval_seconds: u64,
    pub poll_interval_seconds: u64,
    pub job_timeout_seconds: u64,
    /// Maximum duration for one synchronous Refiner planning/estimate/submit
    /// request. This is separate from short discovery integration timeouts
    /// because Refiner may wait for Gail fallback waves before responding.
    pub refiner_operation_timeout_seconds: u64,
    pub claim_ttl_seconds: u64,
    pub max_concurrent_executions: usize,
    pub instance_id: Option<String>,
    pub use_local_project_root: bool,
    pub refiner_workflow: String,
    pub token_scope: String,
    pub llm_provider: Option<String>,
    pub llm_model: Option<String>,
    pub coding_agent: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct PolicyConfig {
    pub enabled: bool,
    pub require_admin_approval: bool,
    pub require_verification: bool,
    pub require_refiner_strict_mode: bool,
    pub allow_external_repo_execution: bool,
    pub require_successful_github_actions_for_production: bool,
    pub github_actions_workflow_file: String,
    pub ai_approvals_enabled: bool,
    pub ai_approval_interval_seconds: u64,
    pub ai_approval_workflow: String,
    pub ai_approval_min_confidence: f64,
    pub ai_approval_max_items_per_cycle: usize,
    pub protected_services: Vec<String>,
    pub protected_repo_roots: Vec<PathBuf>,
    pub blocked_action_keywords: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct SafetyConfig {
    /// Sensitive targets must capture a fresh readiness baseline, use a
    /// staged rollout, and remain healthy during the post-rollout window.
    pub enabled: bool,
    pub health_check_timeout_seconds: u64,
    pub health_check_window_seconds: u64,
    pub health_check_interval_seconds: u64,
    pub max_rollback_attempts: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct RecoveryConfig {
    pub enabled: bool,
    pub dry_run: bool,
    pub interval_seconds: u64,
    pub max_actions_per_cycle: usize,
    pub cooldown_seconds: u64,
    pub max_snapshot_age_seconds: u64,
    /// Maximum age for the two directly queried Prometheus replica samples.
    pub max_metric_age_seconds: u64,
    /// Require repeated under-replication observations across this window.
    pub minimum_bad_samples: usize,
    pub minimum_observation_window_seconds: u64,
    pub max_actions_per_target_24h: usize,
    pub max_actions_global_per_hour: usize,
    pub minimum_gail_confidence: f64,
    pub rollout_timeout_seconds: u64,
    pub poll_interval_seconds: u64,
    pub targets: Vec<RecoveryTargetConfig>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecoveryTargetConfig {
    pub service_key: String,
    /// Stable identity of the Kubernetes cluster configured in Continuum.
    #[serde(default)]
    pub cluster_id: String,
    pub namespace: String,
    pub deployment: String,
    /// Exact extra Prometheus labels, such as `cluster`, for this workload.
    #[serde(default)]
    pub prometheus_labels: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct HostRecoveryConfig {
    /// Owner-authorized read-only RCA and governed resolution work, including
    /// catch-up after Conductor itself was unavailable on the recovered host.
    pub automatic_restart_investigations: bool,
    pub restart_review_interval_seconds: u64,
    /// Read-only SSH evidence is separately allowlisted from recovery mutations.
    pub review_ssh: Vec<RestartReviewSshConfig>,
    pub enabled: bool,
    pub dry_run: bool,
    pub interval_seconds: u64,
    pub minimum_offline_seconds: u64,
    pub maximum_tracey_source_age_seconds: u64,
    pub cooldown_seconds: u64,
    pub max_actions_per_cycle: usize,
    pub max_actions_per_target_24h: usize,
    pub max_actions_global_per_hour: usize,
    /// Connect timeout for each host-bound TCP probe declared through
    /// `service_ports` or `dependency_ports`.
    pub port_probe_timeout_seconds: u64,
    /// Device IDs must be explicit; inventory discovery alone never grants
    /// permission to operate a physical controller.
    pub targets: Vec<HostRecoveryTargetConfig>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RestartReviewSshConfig {
    pub device_id: String,
    pub address: String,
    pub username: String,
    pub identity_file: String,
    pub known_hosts_file: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct HostRecoveryTargetConfig {
    pub device_id: String,
    /// Continuum's audited action API accepts only the explicitly selected
    /// restart semantic. Cold restart is never inferred from a failed warm one.
    pub action: String,
    /// Exact Continuum service label -> Conductor service_key mapping.
    pub service_map: BTreeMap<String, String>,
    /// Exact Continuum service label -> TCP ports of a host-native service
    /// that has no Conductor service snapshot (for example slurmd or a native
    /// model server). The ports are probed only on this exact device's own
    /// Continuum inventory addresses, so the evidence is bound to the host.
    /// The service counts as unavailable only when no address accepts a
    /// connection on any listed port. Every registered service label must be
    /// covered by exactly one of `service_map` and `service_ports`.
    pub service_ports: BTreeMap<String, Vec<u16>>,
    /// Exact dependency device_id -> Conductor service_keys used to prove it
    /// healthy. Empty dependency lists require the explicit flag below.
    pub dependency_map: BTreeMap<String, Vec<String>>,
    /// Exact dependency device_id -> TCP ports probed on that dependency's
    /// own Continuum inventory addresses (for example a switch management
    /// plane). The dependency is healthy only when a connection succeeds.
    /// Every declared dependency must be covered by exactly one of
    /// `dependency_map` and `dependency_ports`.
    pub dependency_ports: BTreeMap<String, Vec<u16>>,
    pub allow_empty_dependencies: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct MaintenanceConfig {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub minimum_notice_hours: u64,
    pub duration_minutes: u64,
    /// Weekly UTC slot, for example `Sunday 02:00`.
    pub weekly_window_utc: String,
    pub chassis: Vec<MaintenanceChassisConfig>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct MaintenanceChassisConfig {
    pub id: String,
    pub label: String,
    /// Centriq 2400 chassis contain exactly two independently managed modules.
    pub device_ids: Vec<String>,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_seconds: 60,
            minimum_notice_hours: 168,
            duration_minutes: 240,
            weekly_window_utc: "Sunday 02:00".to_string(),
            chassis: vec![
                MaintenanceChassisConfig {
                    id: "centriq-qc00-qc01".to_string(),
                    label: "Centriq 2400 chassis qc00/qc01".to_string(),
                    device_ids: vec!["qc00".to_string(), "qc01".to_string()],
                },
                MaintenanceChassisConfig {
                    id: "centriq-qc02-qc03".to_string(),
                    label: "Centriq 2400 chassis qc02/qc03".to_string(),
                    device_ids: vec!["qc02".to_string(), "qc03".to_string()],
                },
                MaintenanceChassisConfig {
                    id: "centriq-qc04-qc05".to_string(),
                    label: "Centriq 2400 chassis qc04/qc05".to_string(),
                    device_ids: vec!["qc04".to_string(), "qc05".to_string()],
                },
            ],
        }
    }
}

impl Default for MaintenanceChassisConfig {
    fn default() -> Self {
        Self {
            id: String::new(),
            label: String::new(),
            device_ids: Vec::new(),
        }
    }
}

impl Default for HostRecoveryTargetConfig {
    fn default() -> Self {
        Self {
            device_id: String::new(),
            action: "warm_restart".to_string(),
            service_map: BTreeMap::new(),
            service_ports: BTreeMap::new(),
            dependency_map: BTreeMap::new(),
            dependency_ports: BTreeMap::new(),
            allow_empty_dependencies: false,
        }
    }
}

impl Default for ConductorConfig {
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            security: SecurityConfig::default(),
            storage: StorageConfig::default(),
            database: DatabaseConfig::default(),
            discovery: DiscoveryConfig::default(),
            delivery: DeliveryConfig::default(),
            validation: ValidationConfig::default(),
            self_test: SelfTestConfig::default(),
            integrations: IntegrationsConfig::default(),
            planning: PlanningConfig::default(),
            execution: ExecutionConfig::default(),
            policy: PolicyConfig::default(),
            safety: SafetyConfig::default(),
            recovery: RecoveryConfig::default(),
            host_recovery: HostRecoveryConfig::default(),
            maintenance: MaintenanceConfig::default(),
            version_tracking: crate::version_drift::VersionTrackingConfig::default(),
        }
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: "0.0.0.0:8091".to_string(),
            public_base_url: None,
            dashboard_title: "NeuralMimicry Conductor".to_string(),
        }
    }
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            admin_token: None,
            allow_dashboard_without_token: false,
            customers_session_url: None,
            customers_service_key: "conductor".to_string(),
            customers_cache_ttl_seconds: 30,
            customers_timeout_seconds: 5,
            insecure_allow_unauthenticated: false,
            intake_tokens: Vec::new(),
            challenge_ledger_only_principals: Vec::new(),
            agent_report_only_principals: Vec::new(),
        }
    }
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            root_dir: PathBuf::from("data"),
            history_retention_days: 14,
            agent_run_retention_days: None,
            maintenance_interval_seconds: 3600,
        }
    }
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            url: "postgres://conductor:conductor@127.0.0.1:5432/conductor".to_string(),
            max_connections: 10,
            run_migrations: true,
        }
    }
}

impl Default for DiscoveryConfig {
    fn default() -> Self {
        Self {
            ansible_root: nm_ansible_root(),
            local_repo_root: nm_local_repo_root(),
            refresh_interval_seconds: 180,
            probe_services: true,
            service_timeout_seconds: 5,
            probe_deadline_seconds: 60,
            github: GitHubDiscoveryConfig::default(),
            repo_hints: RepoHints::default(),
        }
    }
}

impl Default for GitHubDiscoveryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            api_base_url: "https://api.github.com".to_string(),
            owner: "neuralmimicry".to_string(),
            token: None,
            timeout_seconds: 10,
            max_repositories: 200,
        }
    }
}

impl Default for RepoHints {
    fn default() -> Self {
        Self {
            conductor_repo: nm_local_repo_root().join("conductor"),
            gail_repo: nm_local_repo_root().join("gail"),
            tracey_repo: nm_local_repo_root().join("tracey"),
            continuum_repo: nm_local_repo_root().join("nmc"),
            refiner_repo: nm_local_repo_root().join("rag_demo"),
            aarnn_repo: nm_local_repo_root().join("aarnn_rust"),
        }
    }
}

impl Default for IntegrationsConfig {
    fn default() -> Self {
        Self {
            gail: ExternalServiceConfig::default(),
            tracey: ExternalServiceConfig::default(),
            continuum: ExternalServiceConfig::default(),
            refiner: ExternalServiceConfig::default(),
            aarnn: ExternalServiceConfig::default(),
            ames: ExternalServiceConfig::default(),
            ollama: ExternalServiceConfig::default(),
            grafana: ExternalServiceConfig::default(),
            prometheus: ExternalServiceConfig::default(),
            postgres: PostgresIntegrationConfig::default(),
            shared_storage: SharedStorageIntegrationConfig::default(),
            atlassian: AtlassianConfig::default(),
        }
    }
}

impl Default for DeliveryConfig {
    fn default() -> Self {
        Self {
            qualified_releases: BTreeMap::new(),
            auto_advance: true,
            dora_window_days: 30,
            require_uat_before_production: true,
            production_canary_percentage: 10,
        }
    }
}

impl Default for ExternalServiceConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            base_url: None,
            bearer_token: None,
            username: None,
            password: None,
            timeout_seconds: 5,
            sync_interval_seconds: 0,
        }
    }
}

impl Default for PostgresIntegrationConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            connection_string: None,
            timeout_seconds: 5,
        }
    }
}

impl Default for SharedStorageIntegrationConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            mount_path: None,
            read_only_expected: false,
            probe_timeout_seconds: 10,
        }
    }
}

impl Default for AtlassianConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            base_url: None,
            username: None,
            api_token: None,
            timeout_seconds: 15,
            sync_interval_seconds: 600,
            jira_project_key: None,
            jira_issue_type: "Task".to_string(),
            confluence_space_key: None,
            confluence_parent_page_id: None,
        }
    }
}

impl ValidationConfig {
    /// Whether Conductor itself runs the checks of a job's change.
    pub fn checks_changes_here(&self) -> bool {
        self.enabled && self.run_on_changes
    }
}

impl Default for ValidationConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            run_on_changes: false,
            require_success: true,
            allow_missing_tooling: true,
            timeout_seconds: 600,
            max_output_bytes: 4096,
            max_commands: 6,
            workspace_root: PathBuf::from("/app/data/validation-workspaces"),
        }
    }
}

impl Default for SelfTestConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            refresh_interval_seconds: 900,
            auto_queue_regression_work_item: true,
        }
    }
}

impl Default for PlanningConfig {
    fn default() -> Self {
        Self {
            refresh_interval_seconds: 240,
            auto_queue: true,
            failed_item_retry_max_attempts: 2,
            failed_item_retry_backoff_seconds: 21_600,
            failed_item_retry_max_backoff_seconds: 604_800,
            gail_workflow: "conductor_improvement_planner".to_string(),
            minimum_priority: 40,
            max_prompt_chars: 12_000,
            max_repositories: 24,
            max_findings: 24,
            max_trends: 24,
            // Daily, as the owner's programme specifies.
            challenge_analysis_interval_seconds: 86_400,
            challenge_analysis_included_sources: Vec::new(),
        }
    }
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            dry_run: false,
            emergency_stop: false,
            refresh_interval_seconds: 120,
            poll_interval_seconds: 5,
            job_timeout_seconds: 900,
            refiner_operation_timeout_seconds: 1200,
            claim_ttl_seconds: 1200,
            max_concurrent_executions: 1,
            instance_id: None,
            use_local_project_root: true,
            refiner_workflow: "project_solver".to_string(),
            token_scope: "personal".to_string(),
            llm_provider: None,
            llm_model: None,
            // Refiner's --codingagent flag accepts coding-agent backends
            // (llm/opencode/codex), not workflow identifiers such as
            // project_solver. Keep the workflow selection above separate.
            coding_agent: Some("llm".to_string()),
        }
    }
}

impl Default for PolicyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            require_admin_approval: true,
            require_verification: true,
            require_refiner_strict_mode: true,
            allow_external_repo_execution: true,
            require_successful_github_actions_for_production: true,
            github_actions_workflow_file: "ci.yml".to_string(),
            ai_approvals_enabled: true,
            ai_approval_interval_seconds: 60,
            ai_approval_workflow: "conductor_safe_approval".to_string(),
            ai_approval_min_confidence: 0.7,
            ai_approval_max_items_per_cycle: 4,
            protected_services: vec![
                "conductor".to_string(),
                "gail".to_string(),
                "refiner".to_string(),
                "aarnn".to_string(),
                "aarnn_rust".to_string(),
                "swarmhpc".to_string(),
                "ollama".to_string(),
            ],
            protected_repo_roots: Vec::new(),
            blocked_action_keywords: vec![
                "reset --hard".to_string(),
                "rm -rf".to_string(),
                "wipe".to_string(),
                "destroy".to_string(),
                "manual-procurement".to_string(),
            ],
        }
    }
}

impl Default for SafetyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            health_check_timeout_seconds: 10,
            health_check_window_seconds: 30,
            health_check_interval_seconds: 5,
            max_rollback_attempts: 1,
        }
    }
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            dry_run: true,
            interval_seconds: 60,
            max_actions_per_cycle: 1,
            cooldown_seconds: 3_600,
            max_snapshot_age_seconds: 300,
            max_metric_age_seconds: 90,
            minimum_bad_samples: 3,
            minimum_observation_window_seconds: 300,
            max_actions_per_target_24h: 1,
            max_actions_global_per_hour: 2,
            minimum_gail_confidence: 0.85,
            rollout_timeout_seconds: 300,
            poll_interval_seconds: 5,
            targets: Vec::new(),
        }
    }
}

impl Default for HostRecoveryConfig {
    fn default() -> Self {
        Self {
            automatic_restart_investigations: false,
            restart_review_interval_seconds: 300,
            review_ssh: Vec::new(),
            enabled: false,
            dry_run: true,
            interval_seconds: 60,
            minimum_offline_seconds: 3_600,
            maximum_tracey_source_age_seconds: 180,
            cooldown_seconds: 86_400,
            max_actions_per_cycle: 1,
            max_actions_per_target_24h: 1,
            max_actions_global_per_hour: 1,
            port_probe_timeout_seconds: 3,
            targets: Vec::new(),
        }
    }
}

impl ConductorConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        let rendered = interpolate_env(&raw);
        let mut config: Self = serde_yaml::from_str(&rendered)
            .with_context(|| format!("failed to parse config {}", path.display()))?;
        config.normalize()?;
        Ok(config)
    }

    pub fn normalize(&mut self) -> Result<()> {
        normalize_unique_strings(&mut self.security.challenge_ledger_only_principals);
        normalize_unique_strings(&mut self.security.agent_report_only_principals);
        normalize_unique_strings(&mut self.planning.challenge_analysis_included_sources);
        if self.server.bind_addr.trim().is_empty() {
            return Err(anyhow!("server.bind_addr must not be empty"));
        }
        if self.database.url.trim().is_empty() {
            return Err(anyhow!("database.url must not be empty"));
        }
        self.version_tracking.normalize()?;
        normalize_optional_string(&mut self.server.public_base_url);
        normalize_optional_string(&mut self.security.admin_token);
        normalize_customers_auth(&mut self.security)?;
        normalize_intake_tokens(&mut self.security)?;
        if self.discovery.refresh_interval_seconds == 0 {
            self.discovery.refresh_interval_seconds = 180;
        }
        if self.discovery.ansible_root.as_os_str().is_empty() {
            self.discovery.ansible_root = nm_ansible_root();
        }
        if self.discovery.local_repo_root.as_os_str().is_empty() {
            self.discovery.local_repo_root = nm_local_repo_root();
        }
        if self
            .discovery
            .repo_hints
            .conductor_repo
            .as_os_str()
            .is_empty()
        {
            self.discovery.repo_hints.conductor_repo =
                self.discovery.local_repo_root.join("conductor");
        }
        if self.discovery.repo_hints.gail_repo.as_os_str().is_empty() {
            self.discovery.repo_hints.gail_repo = self.discovery.local_repo_root.join("gail");
        }
        if self.discovery.repo_hints.tracey_repo.as_os_str().is_empty() {
            self.discovery.repo_hints.tracey_repo = self.discovery.local_repo_root.join("tracey");
        }
        if self
            .discovery
            .repo_hints
            .continuum_repo
            .as_os_str()
            .is_empty()
        {
            self.discovery.repo_hints.continuum_repo = self.discovery.local_repo_root.join("nmc");
        }
        if self
            .discovery
            .repo_hints
            .refiner_repo
            .as_os_str()
            .is_empty()
        {
            self.discovery.repo_hints.refiner_repo =
                self.discovery.local_repo_root.join("rag_demo");
        }
        if self.discovery.repo_hints.aarnn_repo.as_os_str().is_empty() {
            self.discovery.repo_hints.aarnn_repo =
                self.discovery.local_repo_root.join("aarnn_rust");
        }
        if self.delivery.dora_window_days <= 0 {
            self.delivery.dora_window_days = 30;
        }
        if self.delivery.production_canary_percentage == 0 {
            self.delivery.production_canary_percentage = 10;
        }
        self.delivery.production_canary_percentage =
            self.delivery.production_canary_percentage.clamp(1, 100);
        if self.validation.timeout_seconds == 0 {
            self.validation.timeout_seconds = 600;
        }
        self.validation.max_output_bytes = self.validation.max_output_bytes.clamp(256, 65_536);
        self.validation.max_commands = self.validation.max_commands.clamp(1, 20);
        if self.self_test.refresh_interval_seconds == 0 {
            self.self_test.refresh_interval_seconds = 900;
        }
        self.self_test.refresh_interval_seconds = self.self_test.refresh_interval_seconds.max(60);
        if self.planning.refresh_interval_seconds == 0 {
            self.planning.refresh_interval_seconds = 240;
        }
        if self.execution.refresh_interval_seconds == 0 {
            self.execution.refresh_interval_seconds = 120;
        }
        if self.execution.poll_interval_seconds == 0 {
            self.execution.poll_interval_seconds = 5;
        }
        if self.execution.job_timeout_seconds == 0 {
            self.execution.job_timeout_seconds = 900;
        }
        if self.execution.refiner_operation_timeout_seconds == 0 {
            self.execution.refiner_operation_timeout_seconds = 1200;
        }
        self.execution.refiner_operation_timeout_seconds = self
            .execution
            .refiner_operation_timeout_seconds
            .clamp(60, 3600);
        if self.execution.claim_ttl_seconds == 0 {
            self.execution.claim_ttl_seconds =
                self.execution.job_timeout_seconds.saturating_add(300);
        }
        self.execution.claim_ttl_seconds = self.execution.claim_ttl_seconds.max(60);
        if self.discovery.service_timeout_seconds == 0 {
            self.discovery.service_timeout_seconds = 5;
        }
        if self.discovery.probe_deadline_seconds == 0 {
            self.discovery.probe_deadline_seconds = 60;
        }
        if self.discovery.github.api_base_url.trim().is_empty() {
            self.discovery.github.api_base_url = "https://api.github.com".to_string();
        } else {
            self.discovery.github.api_base_url = self
                .discovery
                .github
                .api_base_url
                .trim_end_matches('/')
                .to_string();
        }
        self.discovery.github.owner = self.discovery.github.owner.trim().to_string();
        normalize_optional_string(&mut self.discovery.github.token);
        if self.discovery.github.timeout_seconds == 0 {
            self.discovery.github.timeout_seconds = 10;
        }
        if self.discovery.github.max_repositories == 0 {
            self.discovery.github.max_repositories = 200;
        }
        if self.execution.max_concurrent_executions == 0 {
            self.execution.max_concurrent_executions = 1;
        }
        if self.storage.root_dir.as_os_str().is_empty() {
            self.storage.root_dir = PathBuf::from("data");
        }
        if self.planning.gail_workflow.trim().is_empty() {
            self.planning.gail_workflow = "conductor_improvement_planner".to_string();
        }
        self.planning.max_prompt_chars = self.planning.max_prompt_chars.clamp(4_096, 65_536);
        self.planning.max_repositories = self.planning.max_repositories.clamp(4, 100);
        self.planning.max_findings = self.planning.max_findings.clamp(4, 100);
        self.planning.max_trends = self.planning.max_trends.clamp(4, 100);
        if self.execution.refiner_workflow.trim().is_empty() {
            self.execution.refiner_workflow = "project_solver".to_string();
        }
        if self.execution.token_scope.trim().is_empty() {
            self.execution.token_scope = "personal".to_string();
        }
        normalize_optional_string(&mut self.execution.instance_id);
        if self.execution.instance_id.is_none() {
            let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "local".to_string());
            self.execution.instance_id =
                Some(format!("conductor-{}-{}", host.trim(), std::process::id()));
        }
        normalize_optional_string(&mut self.execution.llm_provider);
        normalize_optional_string(&mut self.execution.llm_model);
        normalize_optional_string(&mut self.execution.coding_agent);
        normalize_external_service(&mut self.integrations.gail);
        normalize_external_service(&mut self.integrations.tracey);
        normalize_external_service(&mut self.integrations.continuum);
        normalize_external_service(&mut self.integrations.refiner);
        normalize_external_service(&mut self.integrations.aarnn);
        normalize_external_service(&mut self.integrations.ames);
        normalize_external_service(&mut self.integrations.ollama);
        normalize_external_service(&mut self.integrations.grafana);
        normalize_external_service(&mut self.integrations.prometheus);
        normalize_postgres_integration(&mut self.integrations.postgres);
        normalize_shared_storage_integration(&mut self.integrations.shared_storage);
        normalize_atlassian(&mut self.integrations.atlassian);
        if self.policy.ai_approval_interval_seconds == 0 {
            self.policy.ai_approval_interval_seconds = 60;
        }
        self.policy.ai_approval_interval_seconds = self.policy.ai_approval_interval_seconds.max(15);
        if self.policy.github_actions_workflow_file.trim().is_empty() {
            self.policy.github_actions_workflow_file = "ci.yml".to_string();
        } else {
            self.policy.github_actions_workflow_file =
                self.policy.github_actions_workflow_file.trim().to_string();
        }
        if self.policy.ai_approval_workflow.trim().is_empty() {
            self.policy.ai_approval_workflow = "conductor_safe_approval".to_string();
        } else {
            self.policy.ai_approval_workflow = self.policy.ai_approval_workflow.trim().to_string();
        }
        if !self.policy.ai_approval_min_confidence.is_finite() {
            self.policy.ai_approval_min_confidence = 0.7;
        }
        self.policy.ai_approval_min_confidence =
            self.policy.ai_approval_min_confidence.clamp(0.0, 1.0);
        if self.policy.ai_approval_max_items_per_cycle == 0 {
            self.policy.ai_approval_max_items_per_cycle = 4;
        }
        self.safety.health_check_timeout_seconds =
            self.safety.health_check_timeout_seconds.clamp(1, 120);
        self.safety.health_check_window_seconds =
            self.safety.health_check_window_seconds.clamp(1, 3_600);
        self.safety.health_check_interval_seconds = self
            .safety
            .health_check_interval_seconds
            .clamp(1, self.safety.health_check_window_seconds);
        self.safety.max_rollback_attempts = self.safety.max_rollback_attempts.clamp(1, 3);
        self.recovery.interval_seconds = self.recovery.interval_seconds.clamp(15, 3_600);
        self.recovery.max_actions_per_cycle = self.recovery.max_actions_per_cycle.clamp(1, 3);
        self.recovery.cooldown_seconds = self.recovery.cooldown_seconds.clamp(60, 86_400);
        self.recovery.max_snapshot_age_seconds =
            self.recovery.max_snapshot_age_seconds.clamp(30, 900);
        self.recovery.max_metric_age_seconds = self.recovery.max_metric_age_seconds.clamp(15, 900);
        self.recovery.minimum_bad_samples = self.recovery.minimum_bad_samples.clamp(2, 12);
        self.recovery.minimum_observation_window_seconds = self
            .recovery
            .minimum_observation_window_seconds
            .clamp(30, 3_600);
        self.recovery.max_actions_per_target_24h =
            self.recovery.max_actions_per_target_24h.clamp(1, 3);
        self.recovery.max_actions_global_per_hour =
            self.recovery.max_actions_global_per_hour.clamp(1, 10);
        if !self.recovery.minimum_gail_confidence.is_finite() {
            self.recovery.minimum_gail_confidence = 0.85;
        }
        self.recovery.minimum_gail_confidence =
            self.recovery.minimum_gail_confidence.clamp(0.5, 1.0);
        if self.recovery.targets.len() > 64 {
            return Err(anyhow!(
                "recovery.targets may contain at most 64 deployments"
            ));
        }
        self.recovery.rollout_timeout_seconds =
            self.recovery.rollout_timeout_seconds.clamp(15, 900);
        self.recovery.poll_interval_seconds = self
            .recovery
            .poll_interval_seconds
            .clamp(1, self.recovery.rollout_timeout_seconds);
        let mut recovery_targets = std::collections::BTreeSet::new();
        for target in &mut self.recovery.targets {
            target.service_key = target.service_key.trim().to_ascii_lowercase();
            target.cluster_id = target.cluster_id.trim().to_ascii_lowercase();
            target.namespace = target.namespace.trim().to_ascii_lowercase();
            target.deployment = target.deployment.trim().to_ascii_lowercase();
            if target.service_key.is_empty()
                || !valid_kubernetes_dns_label(&target.cluster_id)
                || !valid_kubernetes_dns_label(&target.namespace)
                || !valid_kubernetes_dns_label(&target.deployment)
            {
                return Err(anyhow!(
                    "recovery targets require a service_key and valid Continuum cluster_id, namespace and deployment DNS labels"
                ));
            }
            if !recovery_targets.insert((
                target.cluster_id.clone(),
                target.namespace.clone(),
                target.deployment.clone(),
            )) {
                return Err(anyhow!(
                    "recovery targets must not repeat the same cluster_id, namespace and deployment"
                ));
            }
            if target.prometheus_labels.len() > 16 {
                return Err(anyhow!(
                    "recovery target may have at most 16 Prometheus label selectors"
                ));
            }
            for (key, value) in &target.prometheus_labels {
                if !valid_prometheus_label_name(key)
                    || key == "namespace"
                    || key == "deployment"
                    || key == "__name__"
                    || value.is_empty()
                    || value.len() > 128
                    || !value.chars().all(|ch| ch.is_ascii_graphic() || ch == ' ')
                {
                    return Err(anyhow!(
                        "recovery target has an invalid Prometheus label selector"
                    ));
                }
            }
            if !target.prometheus_labels.iter().any(|(key, value)| {
                matches!(
                    key.as_str(),
                    "cluster" | "cluster_id" | "cluster_name" | "kubernetes_cluster"
                ) && value == &target.cluster_id
            }) {
                return Err(anyhow!(
                    "recovery target Prometheus labels must identify its Continuum cluster"
                ));
            }
        }
        if self.host_recovery.review_ssh.len() > 64 {
            return Err(anyhow!("host_recovery.review_ssh is limited to 64 devices"));
        }
        let mut review_devices = std::collections::BTreeSet::new();
        for review in &self.host_recovery.review_ssh {
            if !valid_device_identifier(&review.device_id)
                || !review_devices.insert(&review.device_id)
                || review.address.parse::<std::net::IpAddr>().is_err()
                || review.username.is_empty()
                || review.username.len() > 64
                || !review
                    .username
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
                || [&review.identity_file, &review.known_hosts_file]
                    .iter()
                    .any(|path| {
                        !std::path::Path::new(path).is_absolute()
                            || path
                                .chars()
                                .any(|c| c.is_whitespace() || matches!(c, '\0' | '%'))
                    })
            {
                return Err(anyhow!(
                    "host_recovery.review_ssh requires unique valid devices, IPs, usernames and absolute key/known-host paths"
                ));
            }
        }
        self.host_recovery.interval_seconds = self.host_recovery.interval_seconds.clamp(15, 3_600);
        self.host_recovery.minimum_offline_seconds = self
            .host_recovery
            .minimum_offline_seconds
            .clamp(300, 604_800);
        self.host_recovery.maximum_tracey_source_age_seconds = self
            .host_recovery
            .maximum_tracey_source_age_seconds
            .clamp(30, 900);
        self.host_recovery.cooldown_seconds =
            self.host_recovery.cooldown_seconds.clamp(3_600, 604_800);
        self.host_recovery.max_actions_per_cycle =
            self.host_recovery.max_actions_per_cycle.clamp(1, 1);
        self.host_recovery.max_actions_per_target_24h =
            self.host_recovery.max_actions_per_target_24h.clamp(1, 1);
        self.host_recovery.max_actions_global_per_hour =
            self.host_recovery.max_actions_global_per_hour.clamp(1, 2);
        self.host_recovery.port_probe_timeout_seconds =
            self.host_recovery.port_probe_timeout_seconds.clamp(1, 10);
        if self.host_recovery.targets.len() > 64 {
            return Err(anyhow!(
                "host_recovery.targets may contain at most 64 devices"
            ));
        }
        let mut host_recovery_targets = std::collections::BTreeSet::new();
        for target in &mut self.host_recovery.targets {
            target.device_id = target.device_id.trim().to_ascii_lowercase();
            if !valid_device_identifier(&target.device_id) {
                return Err(anyhow!(
                    "host_recovery targets require a valid Continuum device_id"
                ));
            }
            if !host_recovery_targets.insert(target.device_id.clone()) {
                return Err(anyhow!("host_recovery.targets must not repeat a device_id"));
            }
            target.action = target.action.trim().to_ascii_lowercase();
            if !matches!(target.action.as_str(), "warm_restart" | "cold_restart") {
                return Err(anyhow!(
                    "host_recovery target action must be warm_restart or cold_restart"
                ));
            }
            if target
                .service_map
                .values()
                .any(|key| !valid_device_identifier(key))
                || target
                    .dependency_map
                    .values()
                    .flatten()
                    .any(|key| !valid_device_identifier(key))
            {
                return Err(anyhow!(
                    "host_recovery service mappings must contain valid service identifiers"
                ));
            }
            if target
                .service_ports
                .keys()
                .any(|label| target.service_map.contains_key(label))
                || target
                    .dependency_ports
                    .keys()
                    .any(|id| target.dependency_map.contains_key(id))
            {
                return Err(anyhow!(
                    "host_recovery evidence must map each service or dependency exactly once"
                ));
            }
            if target
                .service_ports
                .keys()
                .any(|label| label.trim().is_empty() || label.len() > 256)
                || target
                    .dependency_ports
                    .keys()
                    .any(|id| !valid_device_identifier(id))
                || target
                    .service_ports
                    .values()
                    .chain(target.dependency_ports.values())
                    .any(|ports| !valid_probe_ports(ports))
            {
                return Err(anyhow!(
                    "host_recovery port probes require valid labels and 1-8 unique non-zero TCP ports"
                ));
            }
        }
        self.maintenance.interval_seconds = self.maintenance.interval_seconds.clamp(15, 3_600);
        self.maintenance.minimum_notice_hours =
            self.maintenance.minimum_notice_hours.clamp(24, 2_160);
        self.maintenance.duration_minutes = self.maintenance.duration_minutes.clamp(30, 1_440);
        self.maintenance.weekly_window_utc = self.maintenance.weekly_window_utc.trim().to_string();
        crate::maintenance::parse_weekly_window(&self.maintenance.weekly_window_utc)
            .map_err(|error| anyhow!("maintenance.weekly_window_utc: {error}"))?;
        if self.maintenance.chassis.len() > 32 {
            return Err(anyhow!("maintenance.chassis may contain at most 32 groups"));
        }
        let mut chassis_ids = std::collections::BTreeSet::new();
        let mut chassis_devices = std::collections::BTreeSet::new();
        for chassis in &mut self.maintenance.chassis {
            chassis.id = chassis.id.trim().to_ascii_lowercase();
            chassis.label = chassis.label.trim().to_string();
            for device_id in &mut chassis.device_ids {
                *device_id = device_id.trim().to_ascii_lowercase();
            }
            normalize_unique_strings(&mut chassis.device_ids);
            if !valid_device_identifier(&chassis.id)
                || chassis.label.is_empty()
                || chassis.device_ids.len() != 2
                || chassis
                    .device_ids
                    .iter()
                    .any(|id| !valid_device_identifier(id))
            {
                return Err(anyhow!(
                    "maintenance chassis entries require an identifier, label, and exactly two valid device IDs"
                ));
            }
            if !chassis_ids.insert(chassis.id.clone()) {
                return Err(anyhow!("maintenance chassis IDs must be unique"));
            }
            for device_id in &chassis.device_ids {
                if !chassis_devices.insert(device_id.clone()) {
                    return Err(anyhow!(
                        "a device ID may belong to only one maintenance chassis"
                    ));
                }
            }
        }
        normalize_unique_strings(&mut self.policy.protected_services);
        for mandatory in ["conductor", "refiner", "gail", "aarnn", "aarnn_rust"] {
            if !self
                .policy
                .protected_services
                .iter()
                .any(|value| value.eq_ignore_ascii_case(mandatory))
            {
                self.policy.protected_services.push(mandatory.to_string());
            }
        }
        normalize_unique_strings(&mut self.policy.protected_services);
        normalize_unique_strings(&mut self.policy.blocked_action_keywords);
        normalize_paths(&mut self.policy.protected_repo_roots);
        if self.policy.protected_repo_roots.is_empty() {
            let mut protected_roots = vec![
                self.discovery.repo_hints.conductor_repo.clone(),
                self.discovery.repo_hints.gail_repo.clone(),
                self.discovery.repo_hints.tracey_repo.clone(),
                self.discovery.repo_hints.continuum_repo.clone(),
                self.discovery.repo_hints.refiner_repo.clone(),
                self.discovery.repo_hints.aarnn_repo.clone(),
            ];
            if let Some(ansible_repo_root) = self
                .discovery
                .ansible_root
                .parent()
                .filter(|path| !path.as_os_str().is_empty())
                .map(Path::to_path_buf)
            {
                protected_roots.push(ansible_repo_root);
            }
            self.policy.protected_repo_roots = protected_roots;
            normalize_paths(&mut self.policy.protected_repo_roots);
        }
        Ok(())
    }
}

fn interpolate_env(input: &str) -> String {
    static ENV_PATTERN: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let regex = ENV_PATTERN.get_or_init(|| Regex::new(r"\$\{([A-Z0-9_]+)\}").expect("regex"));
    regex
        .replace_all(input, |caps: &regex::Captures<'_>| {
            std::env::var(&caps[1]).unwrap_or_default()
        })
        .into_owned()
}

fn valid_kubernetes_dns_label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && value
            .as_bytes()
            .last()
            .is_some_and(u8::is_ascii_alphanumeric)
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn valid_device_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.chars().all(|ch| {
            ch.is_ascii_lowercase() || ch.is_ascii_digit() || matches!(ch, '-' | '_' | '.' | ':')
        })
}

fn valid_probe_ports(ports: &[u16]) -> bool {
    let unique = ports.iter().collect::<std::collections::BTreeSet<_>>();
    !ports.is_empty() && ports.len() <= 8 && unique.len() == ports.len() && !ports.contains(&0)
}

fn valid_prometheus_label_name(value: &str) -> bool {
    let mut bytes = value.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && !value.starts_with("__")
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn normalize_external_service(config: &mut ExternalServiceConfig) {
    normalize_optional_string(&mut config.base_url);
    normalize_optional_string(&mut config.bearer_token);
    normalize_optional_string(&mut config.username);
    normalize_optional_string(&mut config.password);
    if let Some(base_url) = &mut config.base_url {
        *base_url = base_url.trim_end_matches('/').to_string();
    }
    if config.timeout_seconds == 0 {
        config.timeout_seconds = 5;
    }
    if config.sync_interval_seconds > 0 {
        config.sync_interval_seconds = config.sync_interval_seconds.max(60);
    }
}

fn normalize_atlassian(config: &mut AtlassianConfig) {
    normalize_optional_string(&mut config.base_url);
    normalize_optional_string(&mut config.username);
    normalize_optional_string(&mut config.api_token);
    normalize_optional_string(&mut config.jira_project_key);
    normalize_optional_string(&mut config.confluence_space_key);
    normalize_optional_string(&mut config.confluence_parent_page_id);
    if let Some(base_url) = &mut config.base_url {
        *base_url = base_url.trim_end_matches('/').to_string();
    }
    if config.timeout_seconds == 0 {
        config.timeout_seconds = 15;
    }
    if config.sync_interval_seconds > 0 {
        config.sync_interval_seconds = config.sync_interval_seconds.max(60);
    }
    if config.jira_issue_type.trim().is_empty() {
        config.jira_issue_type = "Task".to_string();
    } else {
        config.jira_issue_type = config.jira_issue_type.trim().to_string();
    }
}

fn normalize_postgres_integration(config: &mut PostgresIntegrationConfig) {
    normalize_optional_string(&mut config.connection_string);
    if config.timeout_seconds == 0 {
        config.timeout_seconds = 5;
    }
}

fn normalize_shared_storage_integration(config: &mut SharedStorageIntegrationConfig) {
    normalize_optional_path(&mut config.mount_path);
}

/// Trim the Customers session settings and refuse values that would widen
/// access by accident: a session URL that is not http(s), or an empty or
/// malformed service key.
fn normalize_customers_auth(security: &mut SecurityConfig) -> Result<()> {
    normalize_optional_string(&mut security.customers_session_url);
    if let Some(url) = security.customers_session_url.as_deref()
        && !(url.starts_with("http://") || url.starts_with("https://"))
    {
        return Err(anyhow!(
            "security.customers_session_url must be an http(s) URL"
        ));
    }
    security.customers_service_key = security.customers_service_key.trim().to_string();
    if security.customers_service_key.is_empty()
        || !security
            .customers_service_key
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'))
    {
        return Err(anyhow!(
            "security.customers_service_key must be a non-empty service key (ASCII letters, digits, '-', '_' and '.')"
        ));
    }
    security.customers_cache_ttl_seconds = security.customers_cache_ttl_seconds.min(300);
    if security.customers_timeout_seconds == 0 {
        security.customers_timeout_seconds = 5;
    }
    Ok(())
}

/// Trim every intake token entry, refuse an entry that cannot be scoped
/// (no client id or no dedupe-key prefix) or that would be ambiguous, and
/// drop entries whose token is empty.
fn normalize_intake_tokens(security: &mut SecurityConfig) -> Result<()> {
    let mut enabled: Vec<IntakeToken> = Vec::new();
    for mut entry in std::mem::take(&mut security.intake_tokens) {
        entry.client_id = entry.client_id.trim().to_string();
        entry.token = entry.token.trim().to_string();
        entry.dedupe_key_prefix = entry.dedupe_key_prefix.trim().to_string();
        let mut seen = std::collections::BTreeSet::new();
        entry.required_tags = entry
            .required_tags
            .drain(..)
            .map(|tag| tag.trim().to_string())
            .filter(|tag| !tag.is_empty())
            .filter(|tag| seen.insert(tag.to_ascii_lowercase()))
            .collect();
        if entry.client_id.is_empty() {
            return Err(anyhow!("security.intake_tokens entries need a client_id"));
        }
        if !entry
            .client_id
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'))
        {
            return Err(anyhow!(
                "security.intake_tokens client_id '{}' may contain only ASCII letters, digits, '-', '_' and '.'",
                entry.client_id
            ));
        }
        if entry.dedupe_key_prefix.is_empty() {
            return Err(anyhow!(
                "security.intake_tokens entry '{}' needs a dedupe_key_prefix",
                entry.client_id
            ));
        }
        if entry.token.is_empty() {
            tracing::warn!(
                client_id = %entry.client_id,
                "intake token disabled: its token is empty"
            );
            continue;
        }
        if security.admin_token.as_deref() == Some(entry.token.as_str()) {
            return Err(anyhow!(
                "security.intake_tokens entry '{}' must not reuse the admin token",
                entry.client_id
            ));
        }
        if enabled.iter().any(|other| other.token == entry.token) {
            return Err(anyhow!(
                "security.intake_tokens entry '{}' reuses another entry's token",
                entry.client_id
            ));
        }
        enabled.push(entry);
    }
    security.intake_tokens = enabled;
    Ok(())
}

fn normalize_optional_string(value: &mut Option<String>) {
    *value = value
        .take()
        .map(|item| item.trim().to_string())
        .filter(|item| !item.is_empty());
}

fn normalize_optional_path(value: &mut Option<PathBuf>) {
    *value = value.take().filter(|path| !path.as_os_str().is_empty());
}

fn normalize_unique_strings(values: &mut Vec<String>) {
    let mut seen = std::collections::BTreeSet::new();
    *values = values
        .drain(..)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .filter(|value| seen.insert(value.clone()))
        .collect();
}

fn normalize_paths(values: &mut Vec<PathBuf>) {
    let mut seen = std::collections::BTreeSet::new();
    *values = values
        .drain(..)
        .filter(|value| !value.as_os_str().is_empty())
        .filter(|value| seen.insert(value.display().to_string()))
        .collect();
}

#[cfg(test)]
mod recovery_config_tests {
    use super::*;

    #[test]
    fn recovery_targets_require_a_valid_explicit_continuum_cluster() {
        let mut missing_cluster = ConductorConfig::default();
        missing_cluster.recovery.targets.push(RecoveryTargetConfig {
            service_key: "api".to_string(),
            cluster_id: String::new(),
            namespace: "apps".to_string(),
            deployment: "api".to_string(),
            prometheus_labels: BTreeMap::new(),
        });
        assert!(missing_cluster.normalize().is_err());

        let mut valid = ConductorConfig::default();
        valid.recovery.targets.push(RecoveryTargetConfig {
            service_key: "API".to_string(),
            cluster_id: "Spirit".to_string(),
            namespace: "Apps".to_string(),
            deployment: "API".to_string(),
            prometheus_labels: BTreeMap::from([("cluster".to_string(), "spirit".to_string())]),
        });
        valid.normalize().expect("valid recovery target");
        assert_eq!(valid.recovery.targets[0].cluster_id, "spirit");
        assert_eq!(valid.recovery.targets[0].namespace, "apps");
        assert_eq!(valid.recovery.targets[0].deployment, "api");
    }

    #[test]
    fn recovery_prometheus_labels_are_bounded_and_cannot_override_target_scope() {
        let mut valid = ConductorConfig::default();
        valid.recovery.targets.push(RecoveryTargetConfig {
            service_key: "api".to_string(),
            cluster_id: "spirit".to_string(),
            namespace: "apps".to_string(),
            deployment: "api".to_string(),
            prometheus_labels: BTreeMap::from([("cluster".to_string(), "spirit".to_string())]),
        });
        valid.normalize().expect("valid Prometheus label selector");

        let mut reserved = ConductorConfig::default();
        reserved.recovery.targets.push(RecoveryTargetConfig {
            service_key: "api".to_string(),
            cluster_id: "spirit".to_string(),
            namespace: "apps".to_string(),
            deployment: "api".to_string(),
            prometheus_labels: BTreeMap::from([(
                "namespace".to_string(),
                "other-namespace".to_string(),
            )]),
        });
        assert!(reserved.normalize().is_err());
    }

    #[test]
    fn maintenance_chassis_must_have_exactly_two_unique_modules() {
        let mut valid = ConductorConfig::default();
        valid.normalize().expect("default shared-chassis mapping");

        let mut missing_peer = ConductorConfig::default();
        missing_peer.maintenance.chassis[2].device_ids.pop();
        assert!(missing_peer.normalize().is_err());

        let mut duplicate_peer = ConductorConfig::default();
        duplicate_peer.maintenance.chassis[2].device_ids[1] = "qc04".to_string();
        assert!(duplicate_peer.normalize().is_err());
    }

    fn host_recovery_target_yaml(target: &str) -> Result<ConductorConfig> {
        let mut config: ConductorConfig = serde_yaml::from_str(&format!(
            "host_recovery:\n  enabled: true\n  targets:\n{target}"
        ))?;
        config.normalize()?;
        Ok(config)
    }

    #[test]
    fn host_recovery_port_probes_parse_from_rendered_yaml() {
        let config = host_recovery_target_yaml(
            r#"    - device_id: QC04
      action: warm_restart
      service_map: {}
      service_ports:
        Slurm node: [6818]
        aarnn-node: [50051]
        native llama.cpp/Ollama: [11434, 18080]
      dependency_map: {}
      dependency_ports:
        swrack: [80]
      allow_empty_dependencies: false
"#,
        )
        .expect("valid port-probe target");
        let target = &config.host_recovery.targets[0];
        assert_eq!(target.device_id, "qc04");
        assert_eq!(
            target.service_ports.get("native llama.cpp/Ollama"),
            Some(&vec![11434, 18080])
        );
        assert_eq!(target.dependency_ports.get("swrack"), Some(&vec![80]));
        assert_eq!(config.host_recovery.port_probe_timeout_seconds, 3);
    }

    #[test]
    fn host_recovery_port_probes_fail_closed_on_ambiguous_or_invalid_entries() {
        for target in [
            // The same label may not be proven by two different sources.
            "    - device_id: qc04\n      service_map: {\"Slurm node\": tracey}\n      service_ports: {\"Slurm node\": [6818]}\n",
            "    - device_id: qc04\n      dependency_map: {swrack: [continuum]}\n      dependency_ports: {swrack: [80]}\n",
            "    - device_id: qc04\n      service_ports: {\"Slurm node\": []}\n",
            "    - device_id: qc04\n      service_ports: {\"Slurm node\": [0]}\n",
            "    - device_id: qc04\n      service_ports: {\"Slurm node\": [6818, 6818]}\n",
            "    - device_id: qc04\n      service_ports: {\"\": [6818]}\n",
            "    - device_id: qc04\n      dependency_ports: {SwRack: [80]}\n",
            "    - device_id: qc04\n      service_ports: {\"Slurm node\": [1, 2, 3, 4, 5, 6, 7, 8, 9]}\n",
        ] {
            assert!(
                host_recovery_target_yaml(target).is_err(),
                "accepted invalid target: {target}"
            );
        }
    }
}

#[cfg(test)]
mod ames_config_tests {
    use super::*;

    #[test]
    fn ames_integration_defaults_like_the_other_services() {
        let config = ConductorConfig::default();
        assert!(config.integrations.ames.enabled);
        assert_eq!(config.integrations.ames.base_url, None);
        assert_eq!(config.integrations.ames.bearer_token, None);
        assert_eq!(config.integrations.ames.timeout_seconds, 5);
    }

    /// The block swarmhpc renders: values are normalised like every other
    /// HTTP integration, and an unset variable becomes `None`, not `""`.
    #[test]
    fn ames_integration_parses_the_rendered_block() {
        let mut config: ConductorConfig = serde_yaml::from_str(
            r#"
integrations:
  ames:
    enabled: true
    base_url: " http://192.168.1.63:8096/ "
    bearer_token: "service-account-token"
    timeout_seconds: 0
"#,
        )
        .expect("parse");
        config.normalize().expect("normalize");
        let ames = &config.integrations.ames;
        assert!(ames.enabled);
        assert_eq!(ames.base_url.as_deref(), Some("http://192.168.1.63:8096"));
        assert_eq!(ames.bearer_token.as_deref(), Some("service-account-token"));
        assert_eq!(ames.timeout_seconds, 5);

        let mut unset: ConductorConfig = serde_yaml::from_str(
            "integrations:\n  ames:\n    base_url: \"\"\n    bearer_token: \"\"\n    timeout_seconds: 5\n",
        )
        .expect("parse");
        unset.normalize().expect("normalize");
        assert_eq!(unset.integrations.ames.base_url, None);
        assert_eq!(unset.integrations.ames.bearer_token, None);
    }

    #[test]
    fn shipped_config_declares_the_ames_integration() {
        let raw =
            fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("config/conductor.yaml"))
                .expect("shipped config");
        let shipped: serde_yaml::Value = serde_yaml::from_str(&raw).expect("yaml");
        let ames = &shipped["integrations"]["ames"];
        assert_eq!(ames["enabled"], serde_yaml::Value::Bool(true));
        assert_eq!(ames["base_url"].as_str(), Some("${AMES_BASE_URL}"));
        assert_eq!(ames["bearer_token"].as_str(), Some("${AMES_BEARER_TOKEN}"));
        assert_eq!(ames["timeout_seconds"].as_u64(), Some(5));
    }
}

#[cfg(test)]
mod intake_token_config_tests {
    use super::*;

    fn security_yaml(security: &str) -> Result<ConductorConfig> {
        let mut config: ConductorConfig = serde_yaml::from_str(&format!("security:\n{security}"))?;
        config.normalize()?;
        Ok(config)
    }

    #[test]
    fn intake_tokens_default_to_none() {
        assert!(ConductorConfig::default().security.intake_tokens.is_empty());
    }

    /// The block swarmhpc renders: values are trimmed, and an entry whose
    /// variable is unset (an empty token) is dropped rather than matching
    /// an empty bearer.
    #[test]
    fn intake_tokens_parse_trim_and_drop_empty_tokens() {
        let config = security_yaml(
            r#"  admin_token: "admin"
  intake_tokens:
    - client_id: " ames-discovery "
      token: " intake-value "
      dedupe_key_prefix: " ames-hil: "
      required_tags: [" human-only ", "", "HUMAN-ONLY"]
    - client_id: other
      token: ""
      dedupe_key_prefix: "other:"
"#,
        )
        .expect("valid intake tokens");
        let tokens = &config.security.intake_tokens;
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].client_id, "ames-discovery");
        assert_eq!(tokens[0].token, "intake-value");
        assert_eq!(tokens[0].dedupe_key_prefix, "ames-hil:");
        assert_eq!(tokens[0].required_tags, vec!["human-only"]);
        assert_eq!(tokens[0].source(), "intake:ames-discovery");
    }

    #[test]
    fn intake_token_value_is_never_printed_or_serialised() {
        let config = security_yaml(
            "  intake_tokens:\n    - client_id: ames-discovery\n      token: do-not-print-me\n      dedupe_key_prefix: \"ames-hil:\"\n",
        )
        .expect("valid intake token");
        assert!(!format!("{config:?}").contains("do-not-print-me"));
        assert!(format!("{:?}", config.security.intake_tokens[0]).contains("[redacted]"));
        assert!(
            !serde_json::to_string(&config)
                .expect("json")
                .contains("do-not-print-me")
        );
        assert!(
            !serde_yaml::to_string(&config)
                .expect("yaml")
                .contains("do-not-print-me")
        );
    }

    #[test]
    fn intake_tokens_that_cannot_be_scoped_or_are_ambiguous_are_refused() {
        for security in [
            // No client id, even while the token itself is unset.
            "  intake_tokens:\n    - client_id: \"\"\n      token: \"\"\n      dedupe_key_prefix: \"x:\"\n",
            "  intake_tokens:\n    - client_id: \" \"\n      token: t\n      dedupe_key_prefix: \"x:\"\n",
            // No dedupe-key prefix would let the client claim any key.
            "  intake_tokens:\n    - client_id: c\n      token: t\n      dedupe_key_prefix: \" \"\n",
            "  intake_tokens:\n    - client_id: c\n      token: t\n",
            // The client id becomes part of the recorded source.
            "  intake_tokens:\n    - client_id: \"a b\"\n      token: t\n      dedupe_key_prefix: \"x:\"\n",
            // A misspelt field must not silently drop a restriction.
            "  intake_tokens:\n    - client_id: c\n      token: t\n      dedupe_key_prefix: \"x:\"\n      required_tag: [human-only]\n",
            // An intake token equal to the admin token would be an admin token.
            "  admin_token: same\n  intake_tokens:\n    - client_id: c\n      token: same\n      dedupe_key_prefix: \"x:\"\n",
            // Two clients sharing a token could not be told apart.
            "  intake_tokens:\n    - client_id: a\n      token: t\n      dedupe_key_prefix: \"a:\"\n    - client_id: b\n      token: t\n      dedupe_key_prefix: \"b:\"\n",
        ] {
            assert!(
                security_yaml(security).is_err(),
                "accepted invalid intake tokens: {security}"
            );
        }
    }

    #[test]
    fn shipped_config_declares_the_ames_intake_token_and_blocks_human_only_items() {
        let raw =
            fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("config/conductor.yaml"))
                .expect("shipped config");
        let shipped: serde_yaml::Value = serde_yaml::from_str(&raw).expect("yaml");
        let entry = &shipped["security"]["intake_tokens"][0];
        assert_eq!(entry["client_id"].as_str(), Some("ames-discovery"));
        assert_eq!(
            entry["token"].as_str(),
            Some("${CONDUCTOR_INTAKE_TOKEN_AMES_DISCOVERY}")
        );
        assert_eq!(entry["dedupe_key_prefix"].as_str(), Some("ames-hil:"));
        assert_eq!(entry["required_tags"][0].as_str(), Some("human-only"));
        assert!(
            shipped["policy"]["blocked_action_keywords"]
                .as_sequence()
                .expect("keywords")
                .iter()
                .any(|keyword| keyword.as_str() == Some("human-only"))
        );
    }
}

#[cfg(test)]
mod customers_auth_config_tests {
    use super::*;

    fn security_yaml(security: &str) -> Result<ConductorConfig> {
        let mut config: ConductorConfig = serde_yaml::from_str(&format!("security:\n{security}"))?;
        config.normalize()?;
        Ok(config)
    }

    #[test]
    fn customers_auth_is_off_and_the_dev_flag_is_off_by_default() {
        let security = SecurityConfig::default();
        assert_eq!(security.customers_session_url, None);
        assert_eq!(security.customers_service_key, "conductor");
        assert_eq!(security.customers_cache_ttl_seconds, 30);
        assert!(!security.insecure_allow_unauthenticated);
    }

    #[test]
    fn customers_settings_are_trimmed_and_bounded() {
        let config = security_yaml(
            "  customers_session_url: \" http://customers.customers.svc.cluster.local:5010/api/session \"\n  customers_service_key: \" conductor \"\n  customers_cache_ttl_seconds: 9000\n  customers_timeout_seconds: 0\n",
        )
        .expect("valid settings");
        assert_eq!(
            config.security.customers_session_url.as_deref(),
            Some("http://customers.customers.svc.cluster.local:5010/api/session")
        );
        assert_eq!(config.security.customers_service_key, "conductor");
        assert_eq!(config.security.customers_cache_ttl_seconds, 300);
        assert_eq!(config.security.customers_timeout_seconds, 5);

        // An unset ${ENV} renders as an empty string: Customers auth stays off.
        let unset = security_yaml("  customers_session_url: \"\"\n").expect("empty url");
        assert_eq!(unset.security.customers_session_url, None);
    }

    #[test]
    fn customers_settings_that_could_widen_access_are_refused() {
        for security in [
            "  customers_session_url: \"customers:5010/api/session\"\n",
            "  customers_session_url: \"file:///etc/passwd\"\n",
            "  customers_service_key: \"\"\n",
            "  customers_service_key: \"conductor control\"\n",
            "  customers_service_key: \"*\"\n",
        ] {
            assert!(
                security_yaml(security).is_err(),
                "accepted invalid Customers settings: {security}"
            );
        }
    }

    #[test]
    fn shipped_config_keeps_the_dev_flag_off_and_reads_the_session_url_from_env() {
        let raw =
            fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("config/conductor.yaml"))
                .expect("shipped config");
        let shipped: serde_yaml::Value = serde_yaml::from_str(&raw).expect("yaml");
        let security = &shipped["security"];
        assert_eq!(
            security["insecure_allow_unauthenticated"],
            serde_yaml::Value::Bool(false)
        );
        assert_eq!(
            security["customers_session_url"].as_str(),
            Some("${CONDUCTOR_CUSTOMERS_SESSION_URL}")
        );
        assert_eq!(
            security["customers_service_key"].as_str(),
            Some("conductor")
        );
    }
}
