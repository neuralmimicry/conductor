use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use axum::http::{HeaderMap, StatusCode};
use chrono::Duration as ChronoDuration;
use futures::{StreamExt, stream};
use reqwest::Client;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{broadcast, watch};
use uuid::Uuid;

use crate::{
    approvals::{
        approval_failure_metadata, build_approval_metadata, metadata_matches_item,
        metadata_retry_due, metadata_schedule_now, metadata_verdict, request_ai_approval,
        work_item_approval_fingerprint,
    },
    auth::{AccessLevel, Caller},
    config::ConductorConfig,
    discovery::discover_and_probe,
    error::ApiError,
    executor::{
        ExecutionEventCallback, execute_prepared_work_item, execute_specific_work_item,
        prepare_specific_work_item, run_execution_cycle,
    },
    host_recovery::{
        HostRecoveryInput, continuum_data, critical_sensor_names, dhcp_has_device_lease,
        diagnostic_observation_age_seconds, diagnostic_powered, diagnostic_safety_faults,
        inventory_controller, inventory_device, inventory_is_fresh, tracey_host,
        tracey_observation_age_seconds, tracey_offline_age_seconds, trainer_jobs_for_host,
    },
    host_resources::reconcile_service_host_resources,
    integrations::{
        atlassian::AtlassianClients, continuum::ContinuumClient, probe_service,
        query_recovery_deployment_metrics, refiner::RefinerClient, tracey::TraceyClient,
    },
    maintenance::{affected_service_labels, next_window_after, parse_weekly_window, proposal_id},
    metrics::{
        record_approval_cycle, record_claimed_work_items, record_discovery_cycle,
        record_event_persistence, record_execution_cycle, record_execution_duration,
        record_planning_cycle, set_work_queue_depth,
    },
    models::{
        ConductorEvent, ConfluencePageLinkRequest, DashboardSummary, DeliveryStage, DiscoveryRun,
        DoraMetricsSummary, ExternalLinkOperationResult, FindingEvidence, FindingProvenance,
        FindingRecord, ImprovementCycle, JiraIssueLinkRequest, MaintenanceObservation,
        NewTraceabilityLink, RepositorySnapshot, ServiceMetricSample, ServiceSnapshot,
        TraceabilityGraph, TraceabilityGraphEdge, TraceabilityGraphNode, TraceabilityLink,
        TraceabilitySyncRequest, TraceabilitySyncResult, WorkExecution, WorkItem,
        WorkItemTraceability, WorkStatus, now_utc, topology_from_services, unique_strings,
    },
    planner::run_planning_cycle,
    policy::{
        evaluate_work_item, evaluate_work_item_with_repositories,
        project_native_verification_commands,
    },
    recovery::{RecoveryAssessment, assess_recovery_target},
    repository::ConductorRepository,
    trends::collect_metric_samples,
    validation::{failure_reasons, run_mounted_checkout_validation},
};

#[derive(Clone)]
pub struct ConductorService {
    pub config: Arc<ConductorConfig>,
    pub repository: Arc<dyn ConductorRepository>,
    pub http: Client,
    pub events: broadcast::Sender<ConductorEvent>,
    pub(crate) agent_feed: crate::agent_api::AgentFeed,
    shutdown: watch::Sender<bool>,
    /// Customers `service_access` checks, when `customers_session_url` is set.
    customers_auth: Option<Arc<crate::auth::CustomersSessionValidator>>,
}

/// Which identities with a confined reach a route admits.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RouteScope {
    General,
    ChallengeLedger,
    AgentReport,
}

const EXTERNAL_SYNC_CONCURRENCY: usize = 8;
const REFINER_SYNC_TERMINAL_REFRESH_SECONDS: i64 = 6 * 60 * 60;
const REFINER_SYNC_NOT_FOUND_RETRY_SECONDS: i64 = 24 * 60 * 60;
// Gail approval is an independent, fail-closed control-plane operation. Run
// Approval reviews are control-plane traffic and must remain reliable under
// single-slot native llama.cpp providers.  Running several reviews at once
// makes the ranker select the same provider for every request, causing queue
// churn, degraded fallbacks, and a scheduler-wide stall.  One review at a
// time still clears the four-item cycle quickly while preserving provider
// capacity for planning and Refiner work.
const AI_APPROVAL_CONCURRENCY: usize = 1;

impl ConductorService {
    pub fn new(
        config: ConductorConfig,
        repository: Arc<dyn ConductorRepository>,
        http: Client,
    ) -> Self {
        let (events, _) = broadcast::channel(256);
        let (shutdown, _) = watch::channel(false);
        let customers_auth =
            crate::auth::CustomersSessionValidator::from_config(&config.security).map(Arc::new);
        Self {
            config: Arc::new(config),
            repository,
            http,
            events,
            agent_feed: Default::default(),
            shutdown,
            customers_auth,
        }
    }

    pub fn publish_event(&self, event: ConductorEvent) {
        let _ = self.events.send(event.clone());
        persist_conductor_event_async(self.repository.clone(), event);
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<ConductorEvent> {
        self.events.subscribe()
    }

    pub fn begin_shutdown(&self) {
        self.shutdown.send_replace(true);
    }

    pub fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }

    fn event_callback(&self) -> ExecutionEventCallback {
        let sender = self.events.clone();
        let repository = self.repository.clone();
        Arc::new(move |event: ConductorEvent| {
            let _ = sender.send(event.clone());
            persist_conductor_event_async(repository.clone(), event);
        })
    }

    /// True when the API has a credential source: the admin token or a
    /// Customers session URL.  Without one, authenticated routes fail closed
    /// unless `security.insecure_allow_unauthenticated` is set.
    pub fn auth_configured(&self) -> bool {
        self.admin_token().is_some() || self.customers_auth.is_some()
    }

    fn admin_token(&self) -> Option<&str> {
        self.config
            .security
            .admin_token
            .as_deref()
            .filter(|value| !value.trim().is_empty())
    }

    /// `conductor:observe`.
    pub async fn authorize_read(&self, headers: &HeaderMap) -> Result<Caller, ApiError> {
        self.authorize(headers, AccessLevel::Observe).await
    }

    /// `conductor:observe`, also accepting the token from a query string
    /// (the browser `EventSource` cannot set headers).
    pub async fn authorize_read_with_token(
        &self,
        headers: &HeaderMap,
        token_override: Option<&str>,
    ) -> Result<Caller, ApiError> {
        self.authorize_with_token(headers, token_override, AccessLevel::Observe)
            .await
    }

    /// `conductor:control`.
    pub async fn authorize_admin(&self, headers: &HeaderMap) -> Result<Caller, ApiError> {
        self.authorize(headers, AccessLevel::Control).await
    }

    pub async fn authorize(
        &self,
        headers: &HeaderMap,
        required: AccessLevel,
    ) -> Result<Caller, ApiError> {
        self.authorize_with_token(headers, None, required).await
    }

    /// For the challenge-ledger routes only: also admits the identities in
    /// `security.challenge_ledger_only_principals`, which every other route
    /// refuses.
    pub async fn authorize_ledger(
        &self,
        headers: &HeaderMap,
        required: AccessLevel,
    ) -> Result<Caller, ApiError> {
        self.authorize_scoped(headers, None, required, RouteScope::ChallengeLedger)
            .await
    }

    /// `conductor:use` for the routes that report agent runs: also admits
    /// the identities in `security.agent_report_only_principals`, which
    /// every other route refuses.
    pub async fn authorize_agent_report(&self, headers: &HeaderMap) -> Result<Caller, ApiError> {
        self.authorize_scoped(headers, None, AccessLevel::Use, RouteScope::AgentReport)
            .await
    }

    /// Authenticates the caller and checks it holds `required`; see
    /// `crate::auth` for the order of the checks.
    pub async fn authorize_with_token(
        &self,
        headers: &HeaderMap,
        token_override: Option<&str>,
        required: AccessLevel,
    ) -> Result<Caller, ApiError> {
        self.authorize_scoped(headers, token_override, required, RouteScope::General)
            .await
    }

    async fn authorize_scoped(
        &self,
        headers: &HeaderMap,
        token_override: Option<&str>,
        required: AccessLevel,
        route: RouteScope,
    ) -> Result<Caller, ApiError> {
        if required == AccessLevel::Observe && self.config.security.allow_dashboard_without_token {
            return Ok(Caller::OpenRead);
        }
        if !self.auth_configured() {
            if self.config.security.insecure_allow_unauthenticated {
                return Ok(Caller::InsecureDev);
            }
            return Err(crate::auth::not_configured());
        }
        let supplied = crate::auth::bearer_token(headers).or_else(|| {
            token_override
                .map(str::trim)
                .filter(|value| !value.is_empty())
        });
        let Some(token) = supplied else {
            return Err(ApiError::unauthorized());
        };
        if let Some(expected) = self.admin_token()
            && crate::auth::constant_time_eq(expected.trim(), token)
        {
            return Ok(Caller::Admin);
        }
        // Intake tokens are accepted only by POST /api/v1/work-items, and
        // are never sent to Customers.
        if crate::intake::match_intake_token(&self.config.security.intake_tokens, Some(token))
            .is_some()
        {
            return Err(ApiError::unauthorized());
        }
        let Some(customers) = self.customers_auth.as_deref() else {
            return Err(ApiError::unauthorized());
        };
        match customers.resolve(&self.http, token).await {
            Ok(Some(principal)) => {
                if let Some(refusal) = self.confined(&principal.user, route) {
                    return Err(ApiError::forbidden(refusal));
                }
                match principal.level {
                    Some(level) if level >= required => Ok(Caller::Customers(principal)),
                    _ => Err(crate::auth::insufficient_scope(
                        customers.service_key(),
                        required,
                    )),
                }
            }
            Ok(None) => Err(ApiError::unauthorized()),
            Err(crate::auth::SessionError::Unavailable) => {
                tracing::warn!("Customers session check unavailable; refusing the request");
                Err(ApiError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "the Customers session check is unavailable",
                ))
            }
        }
    }

    /// Why an identity that is confined to certain routes may not use this
    /// one.  An identity in both lists may use both sets of routes.
    fn confined(&self, user: &str, route: RouteScope) -> Option<&'static str> {
        let security = &self.config.security;
        let listed = |names: &[String]| names.iter().any(|name| name == user);
        let ledger = listed(&security.challenge_ledger_only_principals);
        let report = listed(&security.agent_report_only_principals);
        if (ledger && route == RouteScope::ChallengeLedger)
            || (report && route == RouteScope::AgentReport)
        {
            return None;
        }
        if ledger {
            Some("this identity may use only the challenge ledger (/api/v1/challenges)")
        } else if report {
            Some("this identity may only report its own agent runs (/api/v1/agent-runs)")
        } else {
            None
        }
    }

    /// The intake client whose bearer token was supplied, if any.  Only
    /// `POST /api/v1/work-items` consults this; every other route goes
    /// through the admin and read checks, which never accept an intake
    /// token.
    pub fn intake_client(&self, headers: &HeaderMap) -> Option<&crate::config::IntakeToken> {
        crate::intake::match_intake_token(
            &self.config.security.intake_tokens,
            crate::intake::bearer_token(headers),
        )
    }

    /// `conductor:control` for private research records and controls that
    /// must fail closed when no credential source is configured, even in
    /// the insecure development mode.
    pub async fn require_configured_admin(&self, headers: &HeaderMap) -> Result<Caller, ApiError> {
        if !self.auth_configured() {
            return Err(ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "a Conductor admin token or Customers session URL must be configured before accessing private research projects",
            ));
        }
        self.authorize_admin(headers).await
    }

    pub async fn run_discovery_cycle(&self) -> Result<DiscoveryRun> {
        let started = Instant::now();
        let result = async {
            let previous_services = self.repository.list_service_snapshots().await?;
            let mut discovery = discover_and_probe(&self.config, &self.http).await?;
            reconcile_service_host_resources(&previous_services, &mut discovery.services);
            let metric_samples = collect_metric_samples(discovery.run.id, &discovery.services);
            self.repository
                .replace_service_snapshots(&discovery.services)
                .await?;
            self.repository
                .replace_repository_snapshots(&discovery.repositories)
                .await?;
            self.repository.insert_discovery_run(&discovery.run).await?;
            if !metric_samples.is_empty() {
                self.repository
                    .insert_service_metric_samples(&metric_samples)
                    .await?;
            }
            let mut event = ConductorEvent::new(
                "discovery.completed",
                format!(
                    "discovery cycle completed with {} services and {} repositories",
                    discovery.services.len(),
                    discovery.repositories.len()
                ),
                json!({
                    "discovery_run_id": discovery.run.id.to_string(),
                    "services_count": discovery.services.len(),
                    "repositories_count": discovery.repositories.len(),
                    "status": discovery.run.status.as_str(),
                }),
            );
            event.status = Some(discovery.run.status.as_str().to_string());
            self.publish_event(event);
            Ok(discovery.run)
        }
        .await;
        record_discovery_cycle(result.is_ok(), started.elapsed().as_millis() as u64);
        result
    }

    /// Evaluate only explicitly configured Kubernetes workloads. Every restart
    /// is gated by a fresh dependency graph, live Prometheus/Grafana probes,
    /// Continuum's read-only host/rollout preflight, and a durable action event.
    /// The default configuration is disabled and dry-run.
    /// Workload recovery events, newest first, and whether the read is
    /// complete (fewer than [`WORKLOAD_RECOVERY_HISTORY_LIMIT`] events).
    async fn load_workload_recovery_events(&self) -> Result<(Vec<ConductorEvent>, bool)> {
        let events = self
            .repository
            .list_conductor_events_by_types(
                &WORKLOAD_RECOVERY_EVENT_TYPES,
                WORKLOAD_RECOVERY_HISTORY_LIMIT,
            )
            .await?;
        let complete = events.len() < WORKLOAD_RECOVERY_HISTORY_LIMIT;
        Ok((events, complete))
    }

    pub async fn run_recovery_cycle(&self) -> Result<usize> {
        let policy = &self.config.recovery;
        if !policy.enabled || policy.targets.is_empty() {
            return Ok(0);
        }

        let mut services = self.repository.list_service_snapshots().await?;
        let discovery_run_id = self
            .repository
            .list_discovery_runs(1)
            .await?
            .into_iter()
            .next()
            .map(|run| run.id);
        let Some(discovery_run_id) = discovery_run_id else {
            tracing::warn!("recovery is disabled until a completed discovery run exists");
            return Ok(0);
        };
        let continuum_service = services
            .iter()
            .find(|service| service.service_key == "continuum");
        let continuum =
            ContinuumClient::from_sources(&self.config.integrations.continuum, continuum_service)
                .await?
                .ok_or_else(|| anyhow::anyhow!("Continuum recovery integration is disabled"))?;
        // Pending actions, cooldowns and rate limits depend only on workload
        // recovery events.  Reading them by type keeps unrelated high-volume
        // events (execution heartbeats, discovery) from filling the window,
        // which used to make the history look incomplete and stop every new
        // recovery action.
        let (events, event_history_complete) = self.load_workload_recovery_events().await?;
        if !event_history_complete {
            tracing::warn!(
                "recovery will reconcile pending actions but schedule no new actions because event history reached its safety limit"
            );
        }
        let pending = pending_recovery_actions(&events);
        let resumed_requests = events
            .iter()
            .filter(|event| event.event_type == "recovery.action_resume_attempted")
            .filter_map(|event| event.payload.get("request_id")?.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        let pending_targets = pending
            .iter()
            .filter_map(|event| recovery_target_id_from_payload(&event.payload))
            .collect::<std::collections::BTreeSet<_>>();
        let mut actions = 0usize;

        // A Conductor restart must resume verification or explicitly reconcile
        // an uncertain request before considering another restart of the same
        // workload. A repeated request uses the same id and is idempotent in NMC.
        for event in pending {
            if actions >= policy.max_actions_per_cycle {
                break;
            }
            let Some(request_id) = event
                .payload
                .get("request_id")
                .and_then(serde_json::Value::as_str)
            else {
                continue;
            };
            let Some(target) = configured_target_for_event(&policy.targets, &event.payload) else {
                continue;
            };
            let status = match continuum
                .deployment_recovery_status(
                    &target.cluster_id,
                    &target.namespace,
                    &target.deployment,
                )
                .await
            {
                Ok(status) => status,
                Err(error) => {
                    tracing::warn!(%error, service = %target.service_key, "pending recovery status check failed");
                    continue;
                }
            };
            let Some(data) = recovery_status_data(&status) else {
                continue;
            };
            let observed_request = data
                .get("template_recovery_request_id")
                .and_then(serde_json::Value::as_str)
                .or_else(|| {
                    data.get("recovery_request_id")
                        .and_then(serde_json::Value::as_str)
                });
            let request_applied = observed_request == Some(request_id);
            let eligible = data
                .get("eligible")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            let age = (chrono::Utc::now() - event.created_at).num_seconds().max(0) as u64;
            if request_applied && eligible {
                let affected = event
                    .payload
                    .get("affected_services")
                    .and_then(serde_json::Value::as_array)
                    .map(|values| {
                        values
                            .iter()
                            .filter_map(serde_json::Value::as_str)
                            .map(str::to_string)
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                let blockers = self
                    .probe_recovery_services(&services, &affected, &target.service_key, false)
                    .await;
                if blockers.is_empty() {
                    self.persist_recovery_event(recovery_terminal_event(
                        "recovery.action_verified",
                        "Workload recovery rollout and affected-service health were verified.",
                        target,
                        request_id,
                        &affected,
                        Vec::<String>::new(),
                    ))
                    .await?;
                    services = self.repository.list_service_snapshots().await?;
                    continue;
                }
                if age > policy.rollout_timeout_seconds {
                    self.persist_recovery_event(recovery_terminal_event(
                        "recovery.action_failed",
                        "Workload became ready, but post-recovery service verification failed.",
                        target,
                        request_id,
                        &affected,
                        blockers,
                    ))
                    .await?;
                }
                continue;
            }
            if age > policy.rollout_timeout_seconds {
                self.persist_recovery_event(recovery_terminal_event(
                    "recovery.action_reconciled",
                    "Pending recovery exceeded its verification window; no retry was made because live state did not prove the original request completed safely.",
                    target,
                    request_id,
                    &[],
                    vec!["verification window expired or request id was not observed".to_string()],
                ))
                .await?;
                continue;
            }
            if !request_applied && eligible && !resumed_requests.contains(request_id) {
                // This covers a Conductor restart after the durable intent was
                // written but before the request reached NMC. Reuse the same
                // request id; NMC serializes and deduplicates it.
                let mut resume_event = ConductorEvent::new(
                    "recovery.action_resume_attempted",
                    "Resuming one durable recovery request with its original idempotency key.",
                    serde_json::json!({
                        "service_key": target.service_key,
                        "cluster_id": target.cluster_id,
                        "namespace": target.namespace,
                        "deployment": target.deployment,
                        "request_id": request_id,
                    }),
                );
                resume_event.status = Some("single_resume_attempt".to_string());
                self.persist_recovery_event(resume_event).await?;
                if let Err(error) = continuum
                    .restart_deployment(
                        &target.cluster_id,
                        &target.namespace,
                        &target.deployment,
                        request_id,
                    )
                    .await
                {
                    tracing::warn!(%error, service = %target.service_key, "pending recovery request could not be resumed");
                }
                actions += 1;
            }
        }

        if !event_history_complete {
            return Ok(actions);
        }

        for target in &policy.targets {
            if actions >= policy.max_actions_per_cycle {
                break;
            }
            let target_id = recovery_target_id(target);
            if pending_targets.contains(&target_id) {
                continue;
            }
            if recovery_cooldown_active(&events, target, policy.cooldown_seconds) {
                continue;
            }
            let now = now_utc();
            let target_id = recovery_target_id(target);
            let global_actions_last_hour = recovery_action_count(&events, None, now, 3_600);
            let target_actions_last_day =
                recovery_action_count(&events, Some(&target_id), now, 86_400);
            if global_actions_last_hour >= policy.max_actions_global_per_hour
                || target_actions_last_day >= policy.max_actions_per_target_24h
            {
                continue;
            }

            let assessment = self
                .live_recovery_assessment(target, &services, policy.max_snapshot_age_seconds)
                .await;
            if !assessment.eligible {
                continue;
            }
            let Some(prometheus_service) = services
                .iter()
                .find(|service| service.service_key == "prometheus")
            else {
                continue;
            };
            let observation = match query_recovery_deployment_metrics(
                &self.http,
                &self.config,
                Some(prometheus_service),
                target,
            )
            .await
            {
                Ok(observation) => observation,
                Err(error) => {
                    tracing::warn!(%error, target = %target_id, "direct Prometheus recovery evidence was unavailable");
                    continue;
                }
            };
            let unhealthy = observation.available_replicas < observation.desired_replicas;
            let replica_observation = serde_json::json!({
                "desired_replicas": observation.desired_replicas,
                "available_replicas": observation.available_replicas,
                "prometheus_observed_at": observation.observed_at,
                "unhealthy": unhealthy,
            });
            let sample_key = format!("recovery-target:{target_id}");
            let sample = ServiceMetricSample {
                id: Uuid::new_v4(),
                discovery_run_id,
                service_key: sample_key.clone(),
                metric_source: "prometheus_recovery".to_string(),
                metrics: serde_json::json!({
                    "target_id": target_id.clone(),
                    "desired_replicas": replica_observation["desired_replicas"],
                    "available_replicas": replica_observation["available_replicas"],
                    "prometheus_observed_at": replica_observation["prometheus_observed_at"],
                    "unhealthy": replica_observation["unhealthy"],
                }),
                sampled_at: now_utc(),
            };
            self.repository
                .insert_service_metric_samples(&[sample])
                .await?;
            let samples = self
                .repository
                .list_service_metric_samples(
                    Some(&sample_key),
                    recovery_signal_history_limit(policy),
                )
                .await?;
            if !confirmed_recovery_signal(&samples, policy, now_utc()) {
                continue;
            }
            let status = match continuum
                .deployment_recovery_status(
                    &target.cluster_id,
                    &target.namespace,
                    &target.deployment,
                )
                .await
            {
                Ok(status) => status,
                Err(error) => {
                    tracing::warn!(%error, service = %target.service_key, "Continuum recovery preflight failed");
                    continue;
                }
            };
            let Some(data) = recovery_status_data(&status) else {
                continue;
            };
            if data.get("eligible").and_then(serde_json::Value::as_bool) != Some(true) {
                continue;
            }

            if policy.dry_run {
                if !recovery_dry_run_recent(&events, target, policy.interval_seconds) {
                    let mut event = ConductorEvent::new(
                        "recovery.dry_run",
                        "Structured recovery preflight passed; dry-run mode suppressed mutation.",
                        serde_json::json!({
                            "service_key": target.service_key,
                            "cluster_id": target.cluster_id,
                            "namespace": target.namespace,
                            "deployment": target.deployment,
                            "affected_services": assessment.affected_services,
                            "continuum_preflight": data,
                            "prometheus_replica_observation": replica_observation,
                        }),
                    );
                    event.status = Some("dry_run".to_string());
                    self.persist_recovery_event(event).await?;
                }
                continue;
            }

            let Some(target_snapshot) = services
                .iter()
                .find(|service| service.service_key == target.service_key)
            else {
                continue;
            };
            let Some(gail_advice) = self
                .request_recovery_advice(
                    target,
                    target_snapshot,
                    &assessment,
                    &replica_observation,
                    data,
                )
                .await
            else {
                // Gail may veto or be unavailable, but can never waive local
                // dependency, policy, allowlist, or Continuum safety gates.
                let mut event = ConductorEvent::new(
                    "recovery.advisory_blocked",
                    "Gail did not provide a sufficiently confident approval; no mutation was attempted.",
                    serde_json::json!({
                        "service_key": target.service_key,
                        "cluster_id": target.cluster_id,
                        "namespace": target.namespace,
                        "deployment": target.deployment,
                        "affected_services": assessment.affected_services,
                    }),
                );
                event.status = Some("suppressed".to_string());
                self.persist_recovery_event(event).await?;
                continue;
            };

            let request_id = recovery_request_id(target, policy.cooldown_seconds);
            let mut start_event =
                recovery_started_event(target, &request_id, &assessment, data, &gail_advice);
            start_event.payload["prometheus_replica_observation"] = replica_observation;
            // Durable intent must succeed before the external mutation.
            self.persist_recovery_event(start_event).await?;
            match continuum
                .restart_deployment(
                    &target.cluster_id,
                    &target.namespace,
                    &target.deployment,
                    &request_id,
                )
                .await
            {
                Ok(response)
                    if response.get("success").and_then(serde_json::Value::as_bool)
                        == Some(true) =>
                {
                    actions += 1;
                }
                Ok(response) => {
                    tracing::warn!(
                        service = %target.service_key,
                        response = %response,
                        "Continuum did not accept the recovery request; leaving it pending for reconciliation"
                    );
                    actions += 1;
                }
                Err(error) => {
                    // A transport error can occur after NMC accepted the patch.
                    // Leave the durable intent unresolved and reconcile by id.
                    tracing::warn!(%error, service = %target.service_key, "recovery request response was uncertain");
                    actions += 1;
                }
            }
        }
        Ok(actions)
    }

    /// Continuously assess only the physical hosts named in the explicit
    /// allow-list. The intent is durable before Continuum is asked to perform
    /// an audited BMC action, and an offline episode is never submitted twice.
    pub async fn run_host_recovery_cycle(&self) -> Result<usize> {
        let policy = &self.config.host_recovery;
        if !policy.enabled || policy.targets.is_empty() {
            return Ok(0);
        }

        let services = self.repository.list_service_snapshots().await?;
        let continuum_service = services.iter().find(|item| item.service_key == "continuum");
        let continuum =
            ContinuumClient::from_sources(&self.config.integrations.continuum, continuum_service)
                .await?
                .ok_or_else(|| {
                    anyhow::anyhow!("Continuum host-recovery integration is disabled")
                })?;

        let inventory = continuum.device_inventory().await?;
        let dhcp = continuum.device_dhcp().await.ok();
        let mut tracey = continuum.tracey_agents().await.ok();
        let mut tracey_response_read_at_ms = tracey.as_ref().map(|_| now_utc().timestamp_millis());
        let trainer_status = continuum.gail_trainer_status(25).await;
        // Rate limits, cooldowns and episode de-duplication depend only on
        // host-recovery action events. Reading them by type keeps unrelated
        // high-volume events from making the safety history look incomplete.
        let action_events = self
            .repository
            .list_conductor_events_by_types(
                &HOST_RECOVERY_ACTION_EVENT_TYPES,
                HOST_RECOVERY_HISTORY_LIMIT,
            )
            .await?;
        let history_complete = action_events.len() < HOST_RECOVERY_HISTORY_LIMIT;
        let assessment_events = self
            .repository
            .list_conductor_events_by_types(
                &[HOST_RECOVERY_ASSESSED_EVENT_TYPE],
                HOST_RECOVERY_HISTORY_LIMIT,
            )
            .await?;
        let port_probe_timeout = Duration::from_secs(policy.port_probe_timeout_seconds);
        let now = now_utc();
        let now_ms = now.timestamp_millis();
        let mut actions = 0usize;

        for target in &policy.targets {
            if actions >= policy.max_actions_per_cycle {
                break;
            }
            // Live probes for earlier targets take time. Refresh the Tracey
            // view before it can age past the 60 s action preflight bound.
            if tracey_response_read_at_ms.is_none_or(|observed_at| {
                now_utc().timestamp_millis().saturating_sub(observed_at)
                    > HOST_RECOVERY_TRACEY_REFRESH_MS
            }) {
                tracey = continuum.tracey_agents().await.ok();
                tracey_response_read_at_ms = tracey.as_ref().map(|_| now_utc().timestamp_millis());
            }

            let device = crate::host_recovery::inventory_device(&inventory, &target.device_id);
            let inventory_data = continuum_data(&inventory);
            let controller_id = device
                .and_then(|item| item.get("controller_id"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let device_match_count = inventory_data
                .get("devices")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter(|item| {
                            item.get("id").and_then(Value::as_str)
                                == Some(target.device_id.as_str())
                        })
                        .count()
                })
                .unwrap_or_default();
            let controller_match_count = inventory_data
                .get("controllers")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter(|item| {
                            item.get("id").and_then(Value::as_str) == Some(controller_id)
                                && item.get("manages").and_then(Value::as_array).is_some_and(
                                    |ids| {
                                        ids.iter().any(|id| {
                                            id.as_str() == Some(target.device_id.as_str())
                                        })
                                    },
                                )
                        })
                        .count()
                })
                .unwrap_or_default();
            let controller = inventory_controller(&inventory, controller_id);
            let identity_verified = device_match_count == 1
                && controller_match_count == 1
                && device.is_some_and(|item| {
                    item.get("controller_id").and_then(Value::as_str) == Some(controller_id)
                });

            let tracey_agent = tracey
                .as_ref()
                .and_then(|payload| tracey_host(payload, &target.device_id));
            let link_state = tracey_agent
                .and_then(|agent| agent.get("link_state").and_then(Value::as_str))
                .or_else(|| {
                    tracey_agent.and_then(|agent| agent.get("status").and_then(Value::as_str))
                })
                .unwrap_or_default()
                .to_ascii_lowercase();
            let agent_stale = tracey_agent
                .and_then(|agent| agent.get("stale").and_then(Value::as_bool))
                .unwrap_or(false);
            let host_offline = link_state == "offline" && agent_stale;
            let host_online = matches!(link_state.as_str(), "online" | "healthy") && !agent_stale;
            let tracey_age = tracey_agent.and_then(tracey_observation_age_seconds);
            let tracey_timestamp_present = tracey_agent
                .and_then(|agent| agent.get("last_query_epoch_ms"))
                .and_then(Value::as_i64)
                .is_some();
            let offline_age = tracey_agent.and_then(tracey_offline_age_seconds);
            let offline_last_seen_ms = tracey_agent
                .and_then(|agent| agent.get("last_seen_epoch_ms"))
                .and_then(Value::as_i64);
            let dhcp_lease = dhcp
                .as_ref()
                .and_then(|payload| dhcp_has_device_lease(payload, &target.device_id));
            let dhcp_fresh = dhcp
                .as_ref()
                .is_some_and(crate::host_recovery::dhcp_evidence_fresh);

            // BMC diagnostics run four IPMI sessions against the controller.
            // They are needed only to preflight an action, so they are read
            // only once Tracey reports the exact host offline and stale.
            let diagnostics = if identity_verified && host_offline {
                continuum.controller_diagnostics(controller_id).await.ok()
            } else {
                None
            };
            let diagnostic_data = diagnostics.as_ref().map(continuum_data);
            let diagnostic_identity = diagnostic_data.is_some_and(|data| {
                data.get("controller_id").and_then(Value::as_str) == Some(controller_id)
                    && data.get("inventory_stale").and_then(Value::as_bool) == Some(false)
            });
            let diagnostic_age = diagnostics
                .as_ref()
                .and_then(|value| diagnostic_observation_age_seconds(value, now_ms));
            let diagnostic_fresh =
                diagnostic_identity && diagnostic_age.is_some_and(|age| age <= 60);
            let mut power_faults = diagnostics
                .as_ref()
                .map(diagnostic_safety_faults)
                .unwrap_or_else(|| {
                    vec![if host_offline {
                        "fresh BMC diagnostics are unavailable".to_string()
                    } else {
                        "BMC diagnostics are read only after Tracey reports the host offline"
                            .to_string()
                    }]
                });
            if diagnostics.is_some() && !diagnostic_fresh {
                power_faults
                    .push("BMC diagnostics are stale or identify another controller".to_string());
            }
            let critical_sensors = diagnostics
                .as_ref()
                .map(critical_sensor_names)
                .unwrap_or_default();
            let chassis_powered = diagnostics.as_ref().and_then(diagnostic_powered);

            let scheduler_data = trainer_status.as_ref().ok().map(continuum_data);
            let scheduler_fresh = scheduler_data.is_some_and(|data| {
                trainer_status
                    .as_ref()
                    .ok()
                    .and_then(|body| body.get("success"))
                    .and_then(Value::as_bool)
                    == Some(true)
                    && data
                        .get("upstream_status")
                        .and_then(Value::as_u64)
                        .is_some_and(|status| (200..300).contains(&status))
                    && data.get("payload").is_some_and(Value::is_object)
            });
            let scheduler_blockers = trainer_status
                .as_ref()
                .ok()
                .filter(|_| scheduler_fresh)
                .map(|payload| trainer_jobs_for_host(payload, &target.device_id))
                .unwrap_or_default();

            let registered_services = device
                .and_then(|item| item.get("services"))
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(ToOwned::to_owned)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            // Every registered label must be covered exactly once, either by a
            // Conductor service snapshot or by a host-bound port probe.
            let map_exact = !registered_services.is_empty()
                && registered_services.iter().all(|name| {
                    target.service_map.contains_key(name) || target.service_ports.contains_key(name)
                })
                && target.service_map.len() + target.service_ports.len()
                    == registered_services.len();
            let target_addresses =
                device.and_then(crate::host_recovery::inventory_device_addresses);
            let mut hosted_services_known = map_exact;
            let mut hosted_services_unavailable = map_exact;
            let mut hosted_observations = Vec::new();
            let mut healthy_service_keys = BTreeSet::new();
            let mut healthy_port_services = BTreeSet::new();
            for service_name in &registered_services {
                if let Some(ports) = target.service_ports.get(service_name) {
                    let Some(addresses) = target_addresses.as_deref() else {
                        hosted_services_known = false;
                        hosted_services_unavailable = false;
                        hosted_observations.push(json!({
                            "service": service_name,
                            "state": "unknown",
                            "observed_at_unix_ms": now_utc().timestamp_millis(),
                            "source": "conductor_host_tcp_probe",
                            "reference": "target inventory addresses are missing or not literal local IPs",
                        }));
                        continue;
                    };
                    let probe =
                        crate::host_recovery::probe_tcp_ports(addresses, ports, port_probe_timeout)
                            .await;
                    hosted_services_unavailable &= !probe.reachable;
                    if probe.reachable {
                        healthy_port_services.insert(service_name.clone());
                    }
                    hosted_observations.push(json!({
                        "service": service_name,
                        "state": if probe.reachable { "healthy" } else { "unavailable" },
                        "observed_at_unix_ms": now_utc().timestamp_millis(),
                        "source": "conductor_host_tcp_probe",
                        "reference": probe.reference,
                    }));
                    continue;
                }
                let Some(service_key) = target.service_map.get(service_name) else {
                    hosted_services_known = false;
                    hosted_services_unavailable = false;
                    continue;
                };
                let Some(snapshot) = services
                    .iter()
                    .find(|item| item.service_key == *service_key)
                else {
                    hosted_services_known = false;
                    hosted_services_unavailable = false;
                    continue;
                };
                if !service_is_mapped_to_host(snapshot, &target.device_id) {
                    hosted_services_known = false;
                    hosted_services_unavailable = false;
                    continue;
                }
                match probe_service(&self.http, &self.config, snapshot).await {
                    Ok(probe) => {
                        let health = probe.health.as_str();
                        let unavailable = matches!(
                            probe.health,
                            crate::models::ServiceHealth::Unreachable
                                | crate::models::ServiceHealth::Missing
                        );
                        hosted_services_unavailable &= unavailable;
                        if probe.health == crate::models::ServiceHealth::Healthy {
                            healthy_service_keys.insert(service_key.clone());
                        }
                        hosted_observations.push(json!({
                            "service": service_name,
                            "state": if unavailable { "unavailable" } else { health },
                            "observed_at_unix_ms": now_utc().timestamp_millis(),
                            "source": "conductor_live_service_probe",
                            "reference": bounded_host_evidence_text(
                                &format!("service_key={service_key}; health={health}"),
                                480,
                            ),
                        }));
                    }
                    Err(_) => {
                        hosted_services_unavailable = false;
                        hosted_observations.push(json!({
                            "service": service_name,
                            "state": "unknown",
                            "observed_at_unix_ms": now_utc().timestamp_millis(),
                            "source": "conductor_live_service_probe",
                            "reference": format!("service_key={service_key}; probe failed"),
                        }));
                    }
                }
            }

            let dependency_ids = device
                .and_then(|item| item.get("depends_on"))
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(ToOwned::to_owned)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let dependency_entries = target.dependency_map.len() + target.dependency_ports.len();
            let dependency_map_exact = dependency_ids.iter().all(|id| {
                target.dependency_map.contains_key(id) || target.dependency_ports.contains_key(id)
            }) && dependency_entries == dependency_ids.len();
            // An empty inventory graph is accepted only when explicitly
            // allowed and the configuration does not expect dependencies.
            let dependency_graph_complete = if dependency_ids.is_empty() {
                target.allow_empty_dependencies && dependency_entries == 0
            } else {
                dependency_map_exact
            };
            let mut dependencies_healthy = dependency_graph_complete;
            let mut dependency_observations = Vec::new();
            for dependency_id in &dependency_ids {
                if let Some(ports) = target.dependency_ports.get(dependency_id) {
                    let addresses =
                        crate::host_recovery::unique_inventory_device(&inventory, dependency_id)
                            .and_then(crate::host_recovery::inventory_device_addresses);
                    let probe = match addresses.as_deref() {
                        Some(addresses) => Some(
                            crate::host_recovery::probe_tcp_ports(
                                addresses,
                                ports,
                                port_probe_timeout,
                            )
                            .await,
                        ),
                        None => None,
                    };
                    let healthy = probe.as_ref().is_some_and(|probe| probe.reachable);
                    dependencies_healthy &= healthy;
                    dependency_observations.push(json!({
                        "dependency_id": dependency_id,
                        "state": if healthy { "healthy" } else { "unhealthy" },
                        "observed_at_unix_ms": now_utc().timestamp_millis(),
                        "source": "conductor_dependency_tcp_probe",
                        "reference": probe.map(|probe| probe.reference).unwrap_or_else(|| {
                            "dependency is not one inventory device with literal local addresses"
                                .to_string()
                        }),
                    }));
                    continue;
                }
                let Some(keys) = target.dependency_map.get(dependency_id) else {
                    dependencies_healthy = false;
                    continue;
                };
                if keys.is_empty() {
                    dependencies_healthy = false;
                    continue;
                }
                let mut key_healthy = true;
                for service_key in keys {
                    let Some(snapshot) = services
                        .iter()
                        .find(|item| item.service_key == *service_key)
                    else {
                        key_healthy = false;
                        continue;
                    };
                    match probe_service(&self.http, &self.config, snapshot).await {
                        Ok(probe) if probe.health == crate::models::ServiceHealth::Healthy => {
                            healthy_service_keys.insert(service_key.clone());
                        }
                        _ => key_healthy = false,
                    }
                }
                dependencies_healthy &= key_healthy;
                dependency_observations.push(json!({
                    "dependency_id": dependency_id,
                    "state": if key_healthy { "healthy" } else { "unhealthy" },
                    "observed_at_unix_ms": now_utc().timestamp_millis(),
                    "source": "conductor_live_service_probe",
                    "reference": bounded_host_evidence_text(
                        &format!("service_keys={}", keys.join(",")),
                        480,
                    ),
                }));
            }

            let monitoring_state = self.probe_host_recovery_monitoring(&services).await;
            let input = HostRecoveryInput {
                device_id: target.device_id.clone(),
                controller_id: controller_id.to_string(),
                inventory_fresh: inventory_is_fresh(&inventory, now_ms),
                identity_verified,
                power_actions_enabled: crate::host_recovery::controller_power_actions_enabled(
                    controller,
                ),
                host_reported_offline: host_offline,
                offline_age_seconds: host_offline.then_some(offline_age).flatten(),
                tracey_observation_age_seconds: tracey_age,
                dhcp_fresh,
                target_has_dhcp_lease: dhcp_lease,
                chassis_powered,
                power_faults,
                critical_sensors,
                hosted_services_known,
                hosted_services_unavailable,
                dependency_graph_complete,
                dependencies_healthy,
                scheduler_status_fresh: scheduler_fresh,
                scheduler_blockers,
                monitoring_state: monitoring_state.clone(),
            };
            let mut assessment = crate::host_recovery::assess_host_recovery(
                &input,
                &target.action,
                policy.minimum_offline_seconds,
                policy.maximum_tracey_source_age_seconds,
            );
            if !device
                .and_then(|item| item.get("affected_services"))
                .and_then(Value::as_array)
                .is_some_and(|items| !items.is_empty())
            {
                assessment
                    .blockers
                    .push("affected-service inventory is empty or unknown".to_string());
            }
            if !tracey_timestamp_present {
                assessment
                    .blockers
                    .push("Tracey host evidence has no source timestamp".to_string());
            }
            assessment.blockers.sort();
            assessment.blockers.dedup();
            assessment.eligible &= assessment.blockers.is_empty();

            if tracey_response_read_at_ms.is_none_or(|observed_at| {
                now_utc().timestamp_millis().saturating_sub(observed_at) > 60_000
            }) {
                assessment.eligible = false;
                assessment.blockers.push(
                    "Continuum Tracey response is too old for a fresh BMC action preflight"
                        .to_string(),
                );
                assessment.blockers.sort();
                assessment.blockers.dedup();
            }

            let previous_action = action_events.iter().find(|event| {
                matches!(
                    event.event_type.as_str(),
                    "host_recovery.action_intent" | "host_recovery.action_result"
                ) && event.payload.get("device_id").and_then(Value::as_str)
                    == Some(target.device_id.as_str())
                    && event
                        .payload
                        .get("offline_last_seen_epoch_ms")
                        .and_then(Value::as_i64)
                        == offline_last_seen_ms
            });
            let online = host_online;
            let mut state = if online {
                "online"
            } else if host_offline {
                "blocked"
            } else {
                "evidence_uncertain"
            }
            .to_string();
            let mut action_result = None;
            if online {
                let services_recovered = hosted_services_known
                    && registered_services.iter().all(|name| {
                        healthy_port_services.contains(name)
                            || target
                                .service_map
                                .get(name)
                                .is_some_and(|key| healthy_service_keys.contains(key))
                    });
                state = if services_recovered
                    && dependencies_healthy
                    && monitoring_state.as_deref() == Some("healthy")
                {
                    "recovered".to_string()
                } else {
                    "recovery_verification_pending".to_string()
                };
            } else if previous_action.is_some() {
                state = previous_action
                    .and_then(|event| event.payload.get("state"))
                    .and_then(Value::as_str)
                    .unwrap_or("action_outcome_unknown")
                    .to_string();
                assessment.eligible = false;
                assessment.blockers.push(
                    "an action was already submitted during this offline episode; it will not be replayed".to_string(),
                );
                assessment.blockers.sort();
                assessment.blockers.dedup();
            } else if assessment.eligible && policy.dry_run {
                state = "eligible_dry_run".to_string();
            }

            if !online
                && assessment.eligible
                && !policy.dry_run
                && history_complete
                && actions < policy.max_actions_per_cycle
            {
                let target_id = format!("device:{}", target.device_id);
                let last_hour = host_recovery_action_count(&action_events, None, now, 3_600);
                let target_day =
                    host_recovery_action_count(&action_events, Some(&target_id), now, 86_400);
                let cooling = action_events.iter().any(|event| {
                    event.event_type == "host_recovery.action_intent"
                        && event.payload.get("device_id").and_then(Value::as_str)
                            == Some(target.device_id.as_str())
                        && (now
                            .signed_duration_since(event.created_at)
                            .num_seconds()
                            .max(0) as u64)
                            < policy.cooldown_seconds
                });
                if last_hour >= policy.max_actions_global_per_hour
                    || target_day >= policy.max_actions_per_target_24h
                    || cooling
                {
                    assessment.eligible = false;
                    assessment
                        .blockers
                        .push("host recovery action cooldown or rate limit is active".to_string());
                    assessment.blockers.sort();
                    assessment.blockers.dedup();
                    state = "cooldown".to_string();
                } else {
                    let Some(device) = device else {
                        continue;
                    };
                    let Some(inventory_revision) =
                        inventory_data.get("revision").and_then(Value::as_str)
                    else {
                        continue;
                    };
                    let dependency_graph_revision = inventory_data
                        .get("dependency_graph_revision")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let Some(last_seen_ms) = offline_last_seen_ms else {
                        continue;
                    };
                    let request_id = host_recovery_request_id(
                        &target.device_id,
                        inventory_revision,
                        last_seen_ms,
                        &target.action,
                    );
                    let change_id = format!("auto-{}", &request_id["host-recovery-".len()..]);
                    let observation_time = now_utc().timestamp_millis();
                    let monitoring_healthy = monitoring_state.as_deref() == Some("healthy");
                    let host_recovery_evidence = json!({
                        "outage_id": format!("offline-{}-{last_seen_ms}", target.device_id),
                        "target": {
                            "device_id": target.device_id,
                            "state": "unreachable",
                            "observed_at_unix_ms": tracey_agent
                                .and_then(|_| tracey_response_read_at_ms)
                                .unwrap_or_default(),
                            "source": "continuum_tracey_agent",
                            "reference": format!("agent=tracey-{}; link_state={link_state}", target.device_id),
                        },
                        "hosted_services": hosted_observations,
                        "dependencies": dependency_observations,
                        "monitoring": {
                            "state": monitoring_state.clone().unwrap_or_else(|| "unknown".to_string()),
                            "observed_at_unix_ms": observation_time,
                            "source": "conductor_live_monitoring_probe",
                            "reference": "Prometheus and Grafana live health probes",
                        },
                    });
                    let payload = json!({
                        "controller_id": controller_id,
                        "device_id": target.device_id,
                        "action": target.action,
                        "request_id": request_id,
                        "change_id": change_id,
                        "reason": "Automatic recovery of a persistently unreachable, explicitly allowlisted host after fresh safety preflight.",
                        "expected_inventory_revision": inventory_revision,
                        "preflight": {
                            "observed_at_unix_ms": observation_time,
                            "inventory_revision": inventory_revision,
                            "dependency_graph_revision": dependency_graph_revision,
                            "expected_power_state": "On",
                            "target_identity_verified": true,
                            "dependencies_healthy": true,
                            "dependents_known": true,
                            "affected_services_healthy": false,
                            "monitoring_healthy": monitoring_healthy,
                            "affected_services": device.get("affected_services").cloned().unwrap_or_else(|| json!([])),
                            "dependency_ids": device.get("depends_on").cloned().unwrap_or_else(|| json!([])),
                            "host_recovery": host_recovery_evidence,
                        },
                    });
                    let mut intent = ConductorEvent::new(
                        "host_recovery.action_intent",
                        format!(
                            "Submitting {0} for allowlisted host {1} through Continuum.",
                            target.action, target.device_id
                        ),
                        json!({
                            "device_id": target.device_id,
                            "controller_id": controller_id,
                            "request_id": request_id,
                            "offline_last_seen_epoch_ms": last_seen_ms,
                            "state": "action_outcome_unknown",
                            "inventory_revision": inventory_revision,
                            "action_payload_sha256": host_recovery_fingerprint(&payload),
                            "preflight": payload.get("preflight"),
                            "gail_scheduler_evidence": {
                                "source": "continuum_gail_trainer_status",
                                "fresh": scheduler_fresh,
                                "blockers": input.scheduler_blockers,
                            },
                        }),
                    );
                    intent.status = Some("intent".to_string());
                    self.persist_recovery_event(intent).await?;
                    state = "action_outcome_unknown".to_string();
                    actions += 1;
                    match continuum.controller_action(&payload).await {
                        Ok(response) => {
                            let verified =
                                response.pointer("/data/verified").and_then(Value::as_bool)
                                    == Some(true);
                            let outcome = if verified {
                                "action_submitted"
                            } else {
                                "action_uncertain"
                            };
                            let mut event = ConductorEvent::new(
                                "host_recovery.action_result",
                                if verified {
                                    "Continuum accepted the BMC action and verified the controller power state."
                                } else {
                                    "Continuum returned without verified post-action controller state; no retry will be made."
                                },
                                json!({
                                    "device_id": target.device_id,
                                    "controller_id": controller_id,
                                    "request_id": request_id,
                                    "offline_last_seen_epoch_ms": last_seen_ms,
                                    "state": outcome,
                                    "verified": verified,
                                    "response": bounded_host_recovery_response(&response),
                                }),
                            );
                            event.status = Some(outcome.to_string());
                            self.persist_recovery_event(event).await?;
                            state = outcome.to_string();
                            action_result = Some(bounded_host_recovery_response(&response));
                        }
                        Err(error) => {
                            let mut event = ConductorEvent::new(
                                "host_recovery.action_result",
                                "The Continuum action response was uncertain; this offline episode will not be replayed.",
                                json!({
                                    "device_id": target.device_id,
                                    "controller_id": controller_id,
                                    "request_id": request_id,
                                    "offline_last_seen_epoch_ms": last_seen_ms,
                                    "state": "action_outcome_unknown",
                                    "error": error.to_string(),
                                }),
                            );
                            event.status = Some("uncertain".to_string());
                            self.persist_recovery_event(event).await?;
                            assessment.eligible = false;
                            assessment.blockers.push("Continuum action outcome is uncertain; operator reconciliation is required".to_string());
                            assessment.blockers.sort();
                            assessment.blockers.dedup();
                            state = "action_outcome_unknown".to_string();
                        }
                    }
                }
            } else if !history_complete && assessment.eligible && !policy.dry_run {
                assessment.eligible = false;
                assessment.blockers.push("Conductor event history is at its safety limit; no physical action will be scheduled".to_string());
                assessment.blockers.sort();
                assessment.blockers.dedup();
                state = "history_incomplete".to_string();
            }

            let assessment_payload = json!({
                "device_id": target.device_id,
                "controller_id": controller_id,
                "state": state,
                "assessed_at_unix_ms": now_ms,
                "offline_last_seen_epoch_ms": offline_last_seen_ms,
                "eligible": assessment.eligible,
                "dry_run": policy.dry_run,
                "action": target.action,
                "blockers": assessment.blockers,
                "warnings": assessment.warnings,
                "evidence": {
                    "inventory_revision": inventory_data.get("revision"),
                    "inventory_fresh": input.inventory_fresh,
                    "tracey_link_state": link_state,
                    "tracey_observation_age_seconds": tracey_age,
                    "offline_age_seconds": offline_age,
                    "dhcp_fresh": dhcp_fresh,
                    "target_has_dhcp_lease": dhcp_lease,
                    "controller_id_verified": identity_verified,
                    "controller_actions_enabled": input.power_actions_enabled,
                    "bmc_diagnostics_fresh": diagnostic_fresh,
                    "bmc_chassis_powered": chassis_powered,
                    "critical_sensors": input.critical_sensors,
                    "gail_trainer_status_fresh": scheduler_fresh,
                    "hosted_services_known": hosted_services_known,
                    "hosted_services_unavailable": hosted_services_unavailable,
                    "dependency_graph_complete": dependency_graph_complete,
                    "dependencies_healthy": dependencies_healthy,
                    "monitoring_state": monitoring_state,
                    "hosted_services": hosted_observations,
                    "dependencies": dependency_observations,
                },
                "action_result": action_result,
            });
            let fingerprint = host_recovery_fingerprint(
                &crate::host_recovery::assessment_fingerprint_projection(
                    &assessment_payload,
                    host_offline,
                ),
            );
            let last_recorded = assessment_events.iter().find(|event| {
                event.event_type == HOST_RECOVERY_ASSESSED_EVENT_TYPE
                    && event
                        .payload
                        .pointer("/assessment/device_id")
                        .and_then(Value::as_str)
                        == Some(target.device_id.as_str())
            });
            let changed = last_recorded
                .and_then(|event| event.payload.get("fingerprint"))
                .and_then(Value::as_str)
                != Some(fingerprint.as_str());
            // Re-record an unchanged assessment periodically so the status
            // API still shows a recent observation for a steady host.
            let record_stale = last_recorded.is_none_or(|event| {
                now.signed_duration_since(event.created_at).num_seconds()
                    >= HOST_RECOVERY_ASSESSMENT_REFRESH_SECONDS
            });
            if changed || record_stale {
                let mut event = ConductorEvent::new(
                    "host_recovery.assessed",
                    format!(
                        "Host recovery assessment for {}: {}.",
                        target.device_id, state
                    ),
                    json!({"fingerprint": fingerprint, "assessment": assessment_payload}),
                );
                event.status = Some(state.clone());
                self.persist_recovery_event(event).await?;
            }
        }
        Ok(actions)
    }

    /// Startup and periodic read-only review, independent of mutation policy.
    /// Every recorded warm restart remains a recurrence investigation until its
    /// correlated logs, cause, recovery and follow-up acceptance are reviewed.
    pub async fn review_recent_warm_restarts(&self) -> Result<usize> {
        let services = self.repository.list_service_snapshots().await?;
        let Some(control) = ContinuumClient::from_sources(
            &self.config.integrations.continuum,
            services.iter().find(|s| s.service_key == "continuum"),
        )
        .await?
        else {
            return Ok(0);
        };
        let history = match control
            .recovery_history()
            .await
            .and_then(crate::release::payload)
        {
            Ok(value) if value["entries"].is_array() && value["truncated"] == false => value,
            _ => {
                self.persist_post_restart_review("audit-source-unavailable", "estate", json!({
                    "action":"restore_restart_review_evidence", "gaps":["Continuum warm-restart history is unavailable, malformed or truncated"],
                    "investigation_required":true,"review_complete":false
                }), &[], true).await?;
                return Ok(0);
            }
        };
        if let Some(mut gap) = self
            .repository
            .find_work_item_by_dedupe_key("post-restart-review:audit-source-unavailable")
            .await?
        {
            if !gap.admin_override && gap.status == WorkStatus::OnHold {
                gap.status = WorkStatus::Success;
                gap.progress_pct = 100;
                gap.finished_at = Some(now_utc());
                gap.notes.push("Continuum audit source restored; individual restart investigations remain separate work items.".into());
                self.repository.save_work_item(&mut gap).await?;
            }
        }
        let inventory = control
            .device_inventory()
            .await
            .and_then(crate::release::payload)?;
        let fleet = control
            .tracey_fleet()
            .await
            .and_then(crate::release::payload)
            .ok();
        let now_ms = now_utc().timestamp_millis();
        let mut reviewed = 0;
        let mut episodes = history["entries"].as_array().unwrap().clone();
        // Durable work survives a rotated audit or Conductor's own reboot.
        for item in self.repository.list_work_items().await? {
            if item.plan["execution_mode"] != "conductor_reset_rca" {
                continue;
            }
            if item.plan["analysis_complete"] == true {
                crate::reset_rca::reconcile(self.repository.as_ref(), item).await?;
            } else if let Some(recovery) = item.plan.get("recovery") {
                if !episodes
                    .iter()
                    .any(|e| e["request_id"] == recovery["request_id"])
                {
                    episodes.push(recovery.clone());
                }
            }
        }
        for episode in &episodes {
            if !matches!(
                episode["action"].as_str(),
                Some("warm_restart" | "cold_restart" | "reboot")
            ) {
                continue;
            }
            let Some(id) = episode["request_id"].as_str() else {
                continue;
            };
            let Some(host) = episode["device_id"].as_str() else {
                continue;
            };
            let Some(started) = episode["started_at_unix_ms"].as_i64() else {
                continue;
            };
            if started <= 0 || started > now_ms {
                continue;
            }
            if let Some(existing) = self
                .repository
                .find_work_item_by_dedupe_key(&format!("post-restart-review:{id}"))
                .await?
            {
                if self.config.host_recovery.automatic_restart_investigations
                    && existing.plan["analysis_complete"] == true
                {
                    crate::reset_rca::reconcile(self.repository.as_ref(), existing).await?;
                    continue;
                }
                let resumable = self.config.host_recovery.automatic_restart_investigations
                    && existing.plan["execution_mode"] == "conductor_reset_rca";
                if existing.status.is_terminal()
                    || existing.admin_override
                    || (!resumable
                        && (existing.execution_approved
                            || matches!(
                                existing.status,
                                WorkStatus::Scheduled | WorkStatus::InOperation
                            )))
                {
                    continue;
                }
            }
            if self.config.host_recovery.automatic_restart_investigations {
                self.persist_post_restart_review(id, host, json!({"action":"investigate_host_reset", "execution_mode":"conductor_reset_rca", "recovery":episode,
                    "analysis_complete":false,"review_complete":false,"phase":"collecting_evidence"}), &[], true).await?;
            }
            let mut gaps = Vec::new();
            let mapped: Vec<_> = services
                .iter()
                .filter(|s| {
                    service_is_mapped_to_host(s, host)
                        || self
                            .config
                            .host_recovery
                            .targets
                            .iter()
                            .filter(|t| t.device_id == host)
                            .any(|t| t.service_map.values().any(|key| key == &s.service_key))
                })
                .collect();
            let affected: Vec<_> = mapped.iter().map(|s| s.service_key.clone()).collect();
            if mapped.is_empty() {
                gaps.push("Hosted service/dependency mappings need reconciliation before recurrence work can be scoped".to_string());
            }
            let matching: Vec<_> = fleet
                .as_ref()
                .and_then(|f| f["agents"].as_array())
                .into_iter()
                .flatten()
                .filter(|agent| {
                    agent["host"]
                        .as_str()
                        .is_some_and(|h| h.eq_ignore_ascii_case(host))
                })
                .collect();
            let analysis = if matching.len() == 1 {
                if let Some(agent) = matching[0]["agent_id"].as_str() {
                    control
                        .tracey_host_logs(agent)
                        .await
                        .and_then(crate::release::payload)
                        .ok()
                } else {
                    None
                }
            } else {
                None
            };
            let logs = analysis
                .as_ref()
                .filter(|a| {
                    a["agent"]["host"]
                        .as_str()
                        .is_some_and(|h| h.eq_ignore_ascii_case(host))
                })
                .and_then(|a| a["logs"].as_array())
                .cloned()
                .unwrap_or_default();
            let findings = crate::host_recovery::post_restart_log_findings(&logs, started, now_ms);
            if findings["examined"] == 0 {
                gaps.push(
                    "No correlated host log records are available around this restart".into(),
                );
            }
            gaps.push("Previous/current boot journal, kernel, NFS/storage, PostgreSQL and authenticated user-path coverage must be explicitly verified; telemetry excerpts alone are incomplete".into());
            let mut workload_sources = Vec::new();
            for service in mapped.iter().take(8) {
                let target = self
                    .config
                    .recovery
                    .targets
                    .iter()
                    .find(|t| t.service_key == service.service_key);
                if let Some(target) = target {
                    for previous in [true, false] {
                        let result = control
                            .post_restart_workload_logs(
                                &target.namespace,
                                &target.deployment,
                                previous,
                            )
                            .await
                            .and_then(crate::release::payload);
                        // Keep source identity/hash and status; potentially sensitive raw
                        // container logs stay in their owning protected log service.
                        workload_sources.push(json!({"service":service.service_key,"namespace":target.namespace,
                            "deployment":target.deployment,"previous":previous,"available":result.is_ok(),
                            "sha256":result.as_ref().ok().map(host_recovery_fingerprint),
                            "analysis":result.as_ref().ok().filter(|data|data["namespace"]==target.namespace && data["deployment"]==target.deployment)
                                .map(|data|crate::host_recovery::restart_workload_findings(data,started,now_ms)),
                            "reference":format!("{}/k8s/workload/logs?namespace={}&deployment={}&previous={previous}",control.base_url(),target.namespace,target.deployment)}));
                    }
                }
            }
            let device = inventory["devices"]
                .as_array()
                .and_then(|rows| {
                    let matching: Vec<_> = rows.iter().filter(|d| d["id"] == host).collect();
                    if matching.len() == 1 {
                        Some(matching[0])
                    } else {
                        None
                    }
                })
                .cloned();
            let ssh_settings: Vec<_> = self
                .config
                .host_recovery
                .review_ssh
                .iter()
                .filter(|s| s.device_id == host)
                .collect();
            let (ssh_evidence, monitoring_evidence) = tokio::join!(
                crate::host_recovery::restart_ssh_evidence(
                    if ssh_settings.len() == 1 {
                        Some(ssh_settings[0])
                    } else {
                        None
                    },
                    device.as_ref(),
                    inventory_is_fresh(&inventory, now_ms),
                    started
                ),
                crate::host_recovery::restart_monitoring_evidence(
                    &self.config,
                    host,
                    started,
                    now_ms
                )
            );
            let prior = episode["previous_observed_at_unix_ms"]
                .as_i64()
                .or_else(|| episode["boot_observation"]["previous_observed_at_unix_ms"].as_i64())
                .filter(|at| *at > 0 && *at < started - 3_600_000);
            let pre_outage_review = if let Some(at) = prior {
                let (ssh, monitoring) = tokio::join!(
                    crate::host_recovery::restart_ssh_evidence(
                        ssh_settings
                            .first()
                            .filter(|_| ssh_settings.len() == 1)
                            .copied(),
                        device.as_ref(),
                        inventory_is_fresh(&inventory, now_ms),
                        at
                    ),
                    crate::host_recovery::restart_monitoring_evidence(
                        &self.config,
                        host,
                        at,
                        now_ms
                    )
                );
                json!({"last_healthy_at_unix_ms":at,"ssh":ssh,"monitoring":monitoring})
            } else {
                Value::Null
            };
            let controller_review = if let Some(controller) = episode["controller_id"].as_str() {
                control
                    .controller_diagnostics(controller)
                    .await
                    .and_then(crate::release::payload)
                    .ok()
            } else {
                None
            };
            let host_evidence_missing =
                findings["examined"] == 0 && ssh_evidence["available"] != true;
            let plan = json!({"action":"investigate_host_reset","recovery":episode,
                "execution_mode":if self.config.host_recovery.automatic_restart_investigations {"conductor_reset_rca"} else {"manual_review"},
                "affected_services":affected,"registered_host":device,"host_log_review":findings,
                "ssh_journal_review":ssh_evidence,"monitoring_review":monitoring_evidence,
                "pre_outage_review":pre_outage_review,"controller_review":controller_review,
                "workload_log_sources":workload_sources,"gaps":gaps,"review_complete":false,
                "requirements_text":"Examine the previous and current boot journals, kernel/BMC hardware events, service/container logs, NFS/storage integrity, PostgreSQL startup/pool failures and authentication/500/503 paths for the recorded warm restart. Separate observations from root cause. Identify recurrence prevention and lingering faults; record owner, priority, acceptance and recovery plan for each follow-up. Obtain missing/expired logs or add persistent bounded logging. Do not issue another reset, weaken trading/authentication gates or promote production from this investigation. Return an independently reviewable report and any scoped improvement proposals through the governed Refiner/Conductor/Continuum workflow."});
            self.persist_post_restart_review(id, host, plan, &affected, host_evidence_missing)
                .await?;
            if self.config.host_recovery.automatic_restart_investigations {
                if let Err(error) = crate::reset_rca::run(self, id, host, &services).await {
                    tracing::warn!(device_id=host, request_id=id, error=%error, "reset investigation will resume after its dependencies recover");
                }
            }
            reviewed += 1;
        }
        Ok(reviewed)
    }

    async fn persist_post_restart_review(
        &self,
        request: &str,
        host: &str,
        plan: Value,
        affected: &[String],
        missing: bool,
    ) -> Result<()> {
        let key = format!("post-restart-review:{request}");
        let automatic = self.config.host_recovery.automatic_restart_investigations
            && request != "audit-source-unavailable";
        let status = if automatic {
            WorkStatus::InOperation
        } else if missing {
            WorkStatus::OnHold
        } else {
            WorkStatus::Planned
        };
        let mut item = if let Some(existing) =
            self.repository.find_work_item_by_dedupe_key(&key).await?
        {
            let resumable = automatic && existing.plan["execution_mode"] == "conductor_reset_rca";
            if existing.status.is_terminal()
                || existing.admin_override
                || (!resumable
                    && (existing.execution_approved
                        || matches!(
                            existing.status,
                            WorkStatus::Scheduled | WorkStatus::InOperation
                        )))
            {
                return Ok(());
            }
            if existing.plan == plan {
                return Ok(());
            }
            let mut item = existing;
            item.plan = plan;
            item.status = status;
            item.execution_approved = automatic;
            item.approval_metadata = json!({"approved":automatic,"schedule_now":false,"mode":"owner_authorized_reset_investigation","executor":"conductor_internal_rca"});
            item
        } else {
            WorkItem::from_new(serde_json::from_value(json!({"dedupe_key":key,
                "title":format!("Investigate host reset and prevent recurrence on {host}"),
                "summary":"Correlate the recovery episode with host/service/dependency logs and independently qualify recurrence prevention and lingering-fault actions.",
                "target_service":affected.first().cloned(),"delivery_stage":"development",
                "status":status,"priority":100,"execution_approved":automatic,"verification_required":true,
                "tags":["post-restart-review","recurrence-prevention"],"plan":plan,
                "source":"conductor_startup_restart_review"}))?)
        };
        if automatic {
            item.approval_metadata = json!({"approved":true,"schedule_now":false,"mode":"owner_authorized_reset_investigation","executor":"conductor_internal_rca"});
            item.started_at.get_or_insert_with(now_utc);
        }
        item.updated_at = now_utc();
        self.repository.save_work_item(&mut item).await?;
        let mut event = ConductorEvent::new(
            "host_recovery.log_review",
            format!("Warm-restart follow-up recorded for {host}"),
            json!({"request_id":request,"device_id":host,"work_item_id":item.id,"affected_services":affected,
                "logs_missing":missing,"review_complete":false}),
        );
        event.work_item_id = Some(item.id);
        event.status = Some(
            if missing {
                "evidence_gap"
            } else {
                "follow_up_required"
            }
            .into(),
        );
        self.repository.insert_conductor_event(&event).await?;
        let _ = self.events.send(event);
        Ok(())
    }

    pub async fn host_recovery_status(&self) -> Result<Value> {
        let assessments = self
            .repository
            .list_conductor_events_by_types(
                &[HOST_RECOVERY_ASSESSED_EVENT_TYPE],
                HOST_RECOVERY_HISTORY_LIMIT,
            )
            .await?;
        let latest = latest_host_recovery_assessments(&assessments);
        let action_events = self
            .repository
            .list_conductor_events_by_types(
                &HOST_RECOVERY_ACTION_EVENT_TYPES,
                HOST_RECOVERY_HISTORY_LIMIT,
            )
            .await?;
        let history_complete = action_events.len() < HOST_RECOVERY_HISTORY_LIMIT;
        let recent_actions = action_events
            .iter()
            .take(100)
            .map(|event| {
                json!({
                    "event_type": event.event_type,
                    "status": event.status,
                    "created_at": event.created_at,
                    "payload": event.payload,
                })
            })
            .collect::<Vec<_>>();
        Ok(json!({
            "automatic_loop_enabled": self.config.host_recovery.enabled,
            "dry_run": self.config.host_recovery.dry_run,
            "interval_seconds": self.config.host_recovery.interval_seconds,
            "targets": self.config.host_recovery.targets.iter().map(|target| target.device_id.clone()).collect::<Vec<_>>(),
            "history_complete": history_complete,
            "hosts": latest,
            "recent_actions": recent_actions,
        }))
    }

    /// Create durable suggestions when fresh BMC evidence identifies a
    /// critical Centriq battery sensor. A suggestion includes both physical
    /// modules in the shared chassis and never initiates a shutdown.
    pub async fn run_maintenance_planning_cycle(&self) -> Result<usize> {
        let policy = &self.config.maintenance;
        if !policy.enabled {
            return Ok(0);
        }
        // Proposal de-duplication reads only maintenance-window events; see
        // load_maintenance_window_events.
        let (events, history_complete) = self.load_maintenance_window_events().await?;
        if !history_complete {
            tracing::warn!(
                "maintenance-window event history reached its limit; maintenance proposal creation is suppressed"
            );
        }
        let now = now_utc();
        let now_ms = now.timestamp_millis();
        let services = self.repository.list_service_snapshots().await?;
        let Some(continuum) = ContinuumClient::from_sources(
            &self.config.integrations.continuum,
            services.iter().find(|item| item.service_key == "continuum"),
        )
        .await?
        else {
            return Ok(0);
        };
        let inventory = continuum.device_inventory().await?;
        let inventory_fresh = inventory_is_fresh(&inventory, now_ms);
        if !inventory_fresh {
            return Ok(0);
        }
        let previous_observations = self.repository.list_maintenance_observations().await?;
        let previous_by_chassis = previous_observations
            .into_iter()
            .map(|item| (item.chassis_id.clone(), item))
            .collect::<BTreeMap<_, _>>();
        let mut created = 0usize;

        for chassis in &policy.chassis {
            let previous = previous_by_chassis.get(&chassis.id);
            let previous_members = previous
                .and_then(|item| item.payload.get("members"))
                .and_then(Value::as_object);
            let mut members = serde_json::Map::new();
            let mut current_affected_devices = Vec::new();
            let mut current_critical_sensors = BTreeSet::new();
            let mut any_member_unknown = false;
            for device_id in &chassis.device_ids {
                let device = inventory_device(&inventory, device_id);
                let inventory_data = continuum_data(&inventory);
                let controller_id = device
                    .and_then(|item| item.get("controller_id"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let controller = inventory_controller(&inventory, controller_id);
                let identity_verified = !controller_id.is_empty()
                    && inventory_data
                        .get("devices")
                        .and_then(Value::as_array)
                        .is_some_and(|items| {
                            items
                                .iter()
                                .filter(|item| {
                                    item.get("id").and_then(Value::as_str) == Some(device_id)
                                })
                                .count()
                                == 1
                        })
                    && controller.is_some_and(|item| {
                        item.get("manages")
                            .and_then(Value::as_array)
                            .is_some_and(|ids| ids.iter().any(|id| id.as_str() == Some(device_id)))
                    });
                let diagnostics = if identity_verified {
                    continuum.controller_diagnostics(controller_id).await.ok()
                } else {
                    None
                };
                let diagnostic_data = diagnostics.as_ref().map(continuum_data);
                let diagnostic_age = diagnostics
                    .as_ref()
                    .and_then(|value| diagnostic_observation_age_seconds(value, now_ms));
                let fresh = identity_verified
                    && diagnostic_data.is_some_and(|data| {
                        data.get("controller_id").and_then(Value::as_str) == Some(controller_id)
                            && data.get("inventory_stale").and_then(Value::as_bool) == Some(false)
                    })
                    && diagnostic_age.is_some_and(|age| age <= 60);
                let old_member = previous_members.and_then(|items| items.get(device_id));
                let mut sensors = if fresh {
                    diagnostics
                        .as_ref()
                        .map(critical_sensor_names)
                        .unwrap_or_default()
                } else {
                    any_member_unknown = true;
                    old_member
                        .and_then(|item| item.get("critical_sensors"))
                        .and_then(Value::as_array)
                        .map(|items| {
                            items
                                .iter()
                                .filter_map(Value::as_str)
                                .map(str::to_string)
                                .collect()
                        })
                        .unwrap_or_default()
                };
                sensors.sort();
                sensors.dedup();
                let has_battery_fault = fresh
                    && sensors
                        .iter()
                        .any(|sensor| sensor.eq_ignore_ascii_case("SYS_V3_Battery"));
                if has_battery_fault {
                    current_affected_devices.push(device_id.clone());
                    current_critical_sensors.extend(sensors.iter().cloned());
                }
                members.insert(
                    device_id.clone(),
                    json!({
                        "controller_id": if controller_id.is_empty() { Value::Null } else { json!(controller_id) },
                        "identity_verified": identity_verified,
                        "fresh": fresh,
                        "diagnostic_age_seconds": diagnostic_age,
                        "critical_sensors": sensors,
                        "services": affected_service_labels(device),
                    }),
                );
            }

            let all_members_fresh = !any_member_unknown;
            let previous_generation = previous
                .and_then(|item| item.payload.get("issue_generation"))
                .and_then(Value::as_str);
            let previous_affected = previous
                .and_then(|item| item.payload.get("affected_devices"))
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let previous_sensors = previous
                .and_then(|item| item.payload.get("critical_sensors"))
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect::<BTreeSet<_>>()
                })
                .unwrap_or_default();
            let issue_state = if !current_affected_devices.is_empty() {
                "active"
            } else if all_members_fresh {
                "clear"
            } else {
                "unknown"
            };
            let (affected_devices, critical_sensors, issue_generation) = match issue_state {
                "active" => {
                    let was_active = previous.is_some_and(|item| {
                        item.payload.get("issue_state").and_then(Value::as_str) == Some("active")
                    });
                    let same_episode = was_active
                        && (!all_members_fresh
                            || (previous_affected == current_affected_devices
                                && previous_sensors == current_critical_sensors));
                    let (affected, sensors) = if same_episode && !all_members_fresh {
                        (previous_affected.clone(), previous_sensors.clone())
                    } else {
                        (
                            current_affected_devices.clone(),
                            current_critical_sensors.clone(),
                        )
                    };
                    let generation = if same_episode {
                        previous_generation
                            .map(str::to_string)
                            .unwrap_or_else(|| Uuid::new_v4().to_string())
                    } else {
                        Uuid::new_v4().to_string()
                    };
                    (affected, sensors, Some(generation))
                }
                "unknown" => (
                    previous_affected.clone(),
                    previous_sensors.clone(),
                    previous_generation.map(str::to_string),
                ),
                _ => (Vec::new(), BTreeSet::new(), None),
            };
            let observation = MaintenanceObservation {
                chassis_id: chassis.id.clone(),
                observed_at: now,
                payload: json!({
                    "chassis_label": chassis.label,
                    "member_device_ids": chassis.device_ids,
                    "inventory_fresh": inventory_fresh,
                    "all_members_fresh": all_members_fresh,
                    "issue_state": issue_state,
                    "affected_devices": affected_devices,
                    "critical_sensors": critical_sensors,
                    "issue_generation": issue_generation,
                    "members": members,
                }),
            };
            self.repository
                .upsert_maintenance_observation(&observation)
                .await?;

            if issue_state != "active" || !history_complete {
                continue;
            }
            let (weekday, hour, minute) =
                parse_weekly_window(&policy.weekly_window_utc).map_err(anyhow::Error::msg)?;
            let suggested_start =
                next_window_after(now, weekday, hour, minute, policy.minimum_notice_hours);
            let id = proposal_id(
                &chassis.id,
                &affected_devices,
                issue_generation.as_deref().unwrap_or_default(),
                suggested_start,
            );
            if events.iter().any(|event| {
                event.event_type == "maintenance.window.proposed"
                    && event.payload.get("proposal_id").and_then(Value::as_str) == Some(id.as_str())
            }) {
                continue;
            }
            let mut blockers = vec![
                "Continuum has no configured chassis-maintenance evacuation adapter; service scaling or movement has not started".to_string(),
                "destination capacity and scheduler placement for both chassis modules are not verified".to_string(),
                "maintenance success and workload restoration cannot be automated until the Continuum maintenance operation is available".to_string(),
            ];
            if !all_members_fresh {
                blockers.push(
                    "fresh diagnostics are not available from both BMC modules in the shared chassis".to_string(),
                );
            }
            let payload = json!({
                "proposal_id": id,
                "chassis_id": chassis.id,
                "chassis_label": chassis.label,
                "member_device_ids": chassis.device_ids,
                "affected_devices": affected_devices,
                "critical_sensors": critical_sensors,
                "issue_generation": issue_generation,
                "inventory_fresh": inventory_fresh,
                "services_by_device": members.iter().map(|(device, data)| (device.clone(), data.get("services").cloned().unwrap_or(Value::Null))).collect::<serde_json::Map<_, _>>(),
                "suggested_window_start": suggested_start,
                "duration_minutes": policy.duration_minutes,
                "state": "suggested",
                "preparation_status": "blocked",
                "preparation_blockers": blockers,
            });
            let mut event = ConductorEvent::new(
                "maintenance.window.proposed",
                format!(
                    "Suggested shared-chassis maintenance for {} after a critical battery reading.",
                    chassis.label
                ),
                payload,
            );
            event.status = Some("suggested".to_string());
            self.persist_recovery_event(event).await?;
            created += 1;
        }
        Ok(created)
    }

    /// Maintenance-window proposals and decisions, newest first, and whether
    /// the read is complete.  Reading by type keeps unrelated high-volume
    /// events from pushing proposals out of the window, which used to hide
    /// proposals, allow duplicate decisions and suppress new proposals.
    async fn load_maintenance_window_events(&self) -> Result<(Vec<ConductorEvent>, bool)> {
        let events = self
            .repository
            .list_conductor_events_by_types(
                &MAINTENANCE_WINDOW_EVENT_TYPES,
                MAINTENANCE_HISTORY_LIMIT,
            )
            .await?;
        let complete = events.len() < MAINTENANCE_HISTORY_LIMIT;
        Ok((events, complete))
    }

    pub async fn maintenance_windows(&self) -> Result<Value> {
        let (events, history_complete) = self.load_maintenance_window_events().await?;
        let observations = self.repository.list_maintenance_observations().await?;
        let observations_by_chassis = observations
            .iter()
            .map(|item| (item.chassis_id.as_str(), item))
            .collect::<BTreeMap<_, _>>();
        let mut proposals = BTreeMap::<String, &ConductorEvent>::new();
        let mut decisions = BTreeMap::<String, &ConductorEvent>::new();
        for event in &events {
            let Some(id) = event.payload.get("proposal_id").and_then(Value::as_str) else {
                continue;
            };
            let target = match event.event_type.as_str() {
                "maintenance.window.proposed" => &mut proposals,
                "maintenance.window.decision" => &mut decisions,
                _ => continue,
            };
            if target
                .get(id)
                .is_none_or(|existing| event.created_at > existing.created_at)
            {
                target.insert(id.to_string(), event);
            }
        }
        let now = now_utc();
        let observation_max_age = ChronoDuration::seconds(
            self.config
                .maintenance
                .interval_seconds
                .max(60)
                .saturating_mul(3)
                .min(i64::MAX as u64) as i64,
        );
        let windows = proposals
            .into_iter()
            .map(|(id, event)| {
                let mut payload = event.payload.clone();
                let chassis_id = payload
                    .get("chassis_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let observation = observations_by_chassis.get(chassis_id);
                let observation_fresh = observation.is_some_and(|item| {
                    now.signed_duration_since(item.observed_at) <= observation_max_age
                        && item.observed_at <= now + ChronoDuration::seconds(30)
                });
                let issue_state = observation
                    .map(|item| item.payload.get("issue_state").and_then(Value::as_str))
                    .flatten()
                    .unwrap_or("unknown");
                let issue_current = observation_fresh && issue_state == "active";
                let decision = decisions.get(&id).map(|event| {
                    json!({
                        "decision": event.payload.get("decision"),
                        "decided_at": event.created_at,
                        "status": event.status,
                        "preparation_status": event.payload.get("preparation_status"),
                        "preparation_blockers": event.payload.get("preparation_blockers"),
                    })
                });
                let state = decision
                    .as_ref()
                    .and_then(|item| item.get("decision"))
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| "suggested".to_string());
                if let Some(object) = payload.as_object_mut() {
                    object.insert("proposal_id".to_string(), json!(id));
                    object.insert("state".to_string(), json!(state));
                    object.insert("current_issue".to_string(), json!(issue_current));
                    object.insert(
                        "issue_state".to_string(),
                        json!(if observation_fresh {
                            issue_state
                        } else {
                            "stale"
                        }),
                    );
                    object.insert(
                        "last_observation_at".to_string(),
                        observation
                            .map(|item| json!(item.observed_at))
                            .unwrap_or(Value::Null),
                    );
                    object.insert(
                        "decision_record".to_string(),
                        decision.unwrap_or(Value::Null),
                    );
                }
                payload
            })
            .collect::<Vec<_>>();
        let current_observations = self
            .config
            .maintenance
            .chassis
            .iter()
            .map(|chassis| {
                let observation = observations_by_chassis.get(chassis.id.as_str());
                let fresh = observation.is_some_and(|item| {
                    now.signed_duration_since(item.observed_at) <= observation_max_age
                        && item.observed_at <= now + ChronoDuration::seconds(30)
                });
                let mut payload = observation
                    .map(|item| item.payload.clone())
                    .unwrap_or_else(|| json!({}));
                if let Some(object) = payload.as_object_mut() {
                    let state = if fresh {
                        object
                            .get("issue_state")
                            .and_then(Value::as_str)
                            .unwrap_or("unknown")
                            .to_string()
                    } else {
                        "stale".to_string()
                    };
                    object.insert("chassis_id".to_string(), json!(chassis.id));
                    object.insert("chassis_label".to_string(), json!(chassis.label));
                    object.insert(
                        "observed_at".to_string(),
                        observation
                            .map(|item| json!(item.observed_at))
                            .unwrap_or(Value::Null),
                    );
                    object.insert("state".to_string(), json!(state));
                }
                payload
            })
            .collect::<Vec<_>>();
        Ok(json!({
            "enabled": self.config.maintenance.enabled,
            "weekly_window_utc": self.config.maintenance.weekly_window_utc,
            "minimum_notice_hours": self.config.maintenance.minimum_notice_hours,
            "chassis": self.config.maintenance.chassis,
            "windows": windows,
            "observations": current_observations,
            "history_complete": history_complete,
            "evacuation_automation_available": false,
            "limitation": "Conductor records paired-chassis plans and admin decisions. Continuum currently exposes no general workload evacuation, maintenance completion, or restore/rebalance operation, so accepting a window does not change service placement.",
        }))
    }

    pub async fn decide_maintenance_window(
        &self,
        proposal_id: &str,
        decision: &str,
    ) -> std::result::Result<Value, ApiError> {
        let decision = decision.trim().to_ascii_lowercase();
        if !matches!(decision.as_str(), "accept" | "reject") {
            return Err(ApiError::bad_request(
                "decision must be `accept` or `reject`",
            ));
        }
        if proposal_id.is_empty()
            || proposal_id.len() > 128
            || !proposal_id
                .chars()
                .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-')
        {
            return Err(ApiError::bad_request("maintenance proposal ID is invalid"));
        }
        let (events, history_complete) = self.load_maintenance_window_events().await?;
        if !history_complete {
            // A decision is one-shot; without the full history an earlier
            // decision for this proposal could be outside the window.
            return Err(ApiError::conflict(
                "maintenance-window history is incomplete; review stored decisions before deciding",
            ));
        }
        let proposal = events.iter().find(|event| {
            event.event_type == "maintenance.window.proposed"
                && event.payload.get("proposal_id").and_then(Value::as_str) == Some(proposal_id)
        });
        let Some(proposal) = proposal else {
            return Err(ApiError::not_found("maintenance window proposal not found"));
        };
        if decision == "accept" {
            let window_start = proposal
                .payload
                .get("suggested_window_start")
                .and_then(Value::as_str)
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&chrono::Utc));
            if window_start.is_none_or(|start| start <= now_utc()) {
                return Err(ApiError::conflict(
                    "the suggested maintenance slot has passed; wait for an updated proposal",
                ));
            }
            let chassis_id = proposal
                .payload
                .get("chassis_id")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let current_observation = self
                .repository
                .list_maintenance_observations()
                .await?
                .into_iter()
                .find(|item| item.chassis_id == chassis_id);
            let current_matches = current_observation.is_some_and(|item| {
                let age = now_utc().signed_duration_since(item.observed_at);
                age <= ChronoDuration::seconds(
                    self.config
                        .maintenance
                        .interval_seconds
                        .max(60)
                        .saturating_mul(3)
                        .min(i64::MAX as u64) as i64,
                ) && item.payload.get("issue_state").and_then(Value::as_str) == Some("active")
                    && item
                        .payload
                        .get("all_members_fresh")
                        .and_then(Value::as_bool)
                        == Some(true)
                    && item.payload.get("issue_generation").and_then(Value::as_str)
                        == proposal
                            .payload
                            .get("issue_generation")
                            .and_then(Value::as_str)
            });
            if !current_matches {
                return Err(ApiError::conflict(
                    "fresh Continuum evidence no longer confirms this maintenance issue",
                ));
            }
        }
        if events.iter().any(|event| {
            event.event_type == "maintenance.window.decision"
                && event.payload.get("proposal_id").and_then(Value::as_str) == Some(proposal_id)
        }) {
            return Err(ApiError::conflict(
                "this maintenance proposal already has an admin decision",
            ));
        }
        let mut payload = json!({
            "proposal_id": proposal_id,
            "decision": decision,
            "chassis_id": proposal.payload.get("chassis_id"),
            "suggested_window_start": proposal.payload.get("suggested_window_start"),
        });
        let state = if decision == "accept" {
            let blockers = vec![
                "Continuum has no configured chassis-maintenance evacuation adapter; service scaling or movement has not started".to_string(),
                "destination capacity and scheduler placement for both chassis modules are not verified".to_string(),
                "maintenance success and workload restoration cannot be automated until the Continuum maintenance operation is available".to_string(),
            ];
            payload["preparation_status"] = json!("blocked");
            payload["preparation_blockers"] = json!(blockers);
            "accepted_blocked"
        } else {
            "rejected"
        };
        let mut event = ConductorEvent::new(
            "maintenance.window.decision",
            format!("Admin {decision}ed maintenance proposal {proposal_id}."),
            payload,
        );
        event.status = Some(state.to_string());
        self.repository.insert_conductor_event(&event).await?;
        let _ = self.events.send(event.clone());
        Ok(json!({
            "proposal_id": proposal_id,
            "decision": decision,
            "status": state,
            "event": event,
        }))
    }

    async fn probe_host_recovery_monitoring(&self, services: &[ServiceSnapshot]) -> Option<String> {
        let mut states = Vec::new();
        for key in ["prometheus", "grafana"] {
            let snapshot = services.iter().find(|service| service.service_key == key)?;
            let probe = probe_service(&self.http, &self.config, snapshot)
                .await
                .ok()?;
            states.push(probe.health);
        }
        if states
            .iter()
            .all(|health| *health == crate::models::ServiceHealth::Healthy)
        {
            Some("healthy".to_string())
        } else if states.iter().all(|health| {
            matches!(
                health,
                crate::models::ServiceHealth::Unreachable | crate::models::ServiceHealth::Missing
            )
        }) {
            Some("unavailable".to_string())
        } else {
            Some("degraded".to_string())
        }
    }

    async fn live_recovery_assessment(
        &self,
        target: &crate::config::RecoveryTargetConfig,
        services: &[ServiceSnapshot],
        max_age_seconds: u64,
    ) -> RecoveryAssessment {
        let initial = assess_recovery_target(target, services, chrono::Utc::now(), max_age_seconds);
        if !initial.eligible {
            return initial;
        }
        let mut fresh_services = services.to_vec();
        let mut probe_keys = initial.affected_services.clone();
        probe_keys.extend(["prometheus".to_string(), "grafana".to_string()]);
        probe_keys.sort();
        probe_keys.dedup();
        for key in probe_keys {
            let Some(snapshot) = fresh_services
                .iter_mut()
                .find(|service| service.service_key == key)
            else {
                continue;
            };
            match probe_service(&self.http, &self.config, snapshot).await {
                Ok(probe) => {
                    snapshot.health = probe.health;
                    snapshot.updated_at = now_utc();
                    snapshot.probe = serde_json::json!({
                        "endpoint": probe.endpoint,
                        "summary": probe.summary,
                        "metrics": probe.metrics,
                        "health": probe.health.as_str(),
                    });
                }
                Err(error) => {
                    let mut blocked = initial.clone();
                    blocked.eligible = false;
                    blocked
                        .blockers
                        .push(format!("fresh probe for `{key}` failed: {error}"));
                    blocked.blockers.sort();
                    blocked.blockers.dedup();
                    return blocked;
                }
            }
        }
        assess_recovery_target(target, &fresh_services, chrono::Utc::now(), max_age_seconds)
    }

    async fn request_recovery_advice(
        &self,
        target: &crate::config::RecoveryTargetConfig,
        target_snapshot: &ServiceSnapshot,
        assessment: &RecoveryAssessment,
        replica_observation: &Value,
        continuum_preflight: &Value,
    ) -> Option<Value> {
        let gail_service = self
            .repository
            .list_service_snapshots()
            .await
            .ok()?
            .into_iter()
            .find(|service| service.service_key == "gail");
        let gail_base_url = gail_service.as_ref().and_then(|service| {
            service
                .internal_url
                .as_deref()
                .or(service.public_url.as_deref())
        });
        let request = crate::models::WorkItem::from_new(crate::models::NewWorkItem {
            dedupe_key: Some(format!("recovery-advisory:{}", recovery_target_id(target))),
            title: format!("Review scoped recovery for {}", target.service_key),
            summary: format!(
                "Assess whether a single workload restart is reasonable for cluster `{}` workload {}/{}, given the dependency graph, Prometheus down-target evidence, fresh health probes and Continuum host/deployment preflight. Approve only when the evidence supports this bounded action.",
                target.cluster_id, target.namespace, target.deployment
            ),
            target_service: Some(target.service_key.clone()),
            delivery_stage: Some(crate::models::DeliveryStage::Development),
            validated_stages: Vec::new(),
            rollout_strategy: Some(crate::models::RolloutStrategy::Canary),
            status: Some(WorkStatus::Planned),
            priority: Some(80),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: false,
            verification_required: Some(true),
            tags: vec!["structured-recovery-review".to_string()],
            plan: serde_json::json!({
                "recovery_target": {
                    "service_key": target.service_key,
                    "cluster_id": target.cluster_id,
                    "namespace": target.namespace,
                    "deployment": target.deployment,
                },
                "affected_services": assessment.affected_services,
                "prometheus_replica_observation": replica_observation,
                "continuum_preflight": continuum_preflight,
                "rules": [
                    "This is advisory only; local fail-closed gates remain authoritative.",
                    "Do not recommend host, node, cluster, or shared-infrastructure restart.",
                    "If any evidence is stale, ambiguous, unhealthy, or incomplete, deny."
                ]
            }),
            depends_on: assessment.affected_services.clone(),
            source: Some("conductor_structured_recovery".to_string()),
            scheduled_for: None,
        });
        let policy = evaluate_work_item(&self.config, &request, Some(target_snapshot));
        if matches!(policy.verdict, crate::models::PolicyVerdict::Blocked) {
            return None;
        }
        let decision = match request_ai_approval(
            &self.http,
            &self.config,
            &request,
            Some(target_snapshot),
            &policy,
            &[],
            gail_base_url,
        )
        .await
        {
            Ok(Some(decision)) => decision,
            Ok(None) => return None,
            Err(error) => {
                tracing::warn!(%error, service = %target.service_key, "Gail recovery advice unavailable; suppressing mutation");
                return None;
            }
        };
        if !decision.approved
            || decision.confidence
                < self
                    .config
                    .policy
                    .ai_approval_min_confidence
                    .max(self.config.recovery.minimum_gail_confidence)
            || !decision.required_actions.is_empty()
        {
            tracing::info!(
                service = %target.service_key,
                confidence = decision.confidence,
                approved = decision.approved,
                "Gail advice did not clear the bounded recovery review"
            );
            return None;
        }
        Some(serde_json::json!({
            "approved": decision.approved,
            "confidence": decision.confidence,
            "risk_level": decision.risk_level,
            "reason": decision.reason,
            "provider": decision.provider,
            "model": decision.model,
            "request_id": decision.request_id,
        }))
    }

    async fn probe_recovery_services(
        &self,
        services: &[ServiceSnapshot],
        affected: &[String],
        target_key: &str,
        expect_degraded_target: bool,
    ) -> Vec<String> {
        let mut keys = affected.to_vec();
        keys.extend(["prometheus".to_string(), "grafana".to_string()]);
        keys.sort();
        keys.dedup();
        let mut blockers = Vec::new();
        for key in keys {
            let Some(snapshot) = services.iter().find(|service| service.service_key == key) else {
                blockers.push(format!("service `{key}` disappeared during verification"));
                continue;
            };
            match probe_service(&self.http, &self.config, snapshot).await {
                Ok(probe) => {
                    let expected = if key == target_key && expect_degraded_target {
                        matches!(
                            probe.health,
                            crate::models::ServiceHealth::Degraded
                                | crate::models::ServiceHealth::Unreachable
                        )
                    } else {
                        probe.health == crate::models::ServiceHealth::Healthy
                    };
                    if !expected {
                        blockers.push(format!(
                            "fresh `{key}` probe returned `{}`",
                            probe.health.as_str()
                        ));
                    }
                    if key == "prometheus"
                        && !expect_degraded_target
                        && prometheus_reports_target_down(&probe.metrics, target_key)
                    {
                        blockers.push(format!(
                            "Prometheus still reports `{target_key}` down after rollout"
                        ));
                    }
                }
                Err(error) => blockers.push(format!("fresh probe for `{key}` failed: {error}")),
            }
        }
        blockers.sort();
        blockers.dedup();
        blockers
    }

    async fn persist_recovery_event(&self, event: ConductorEvent) -> Result<()> {
        self.repository.insert_conductor_event(&event).await?;
        let _ = self.events.send(event);
        Ok(())
    }

    pub async fn run_planning_cycle(&self) -> Result<ImprovementCycle> {
        let started = Instant::now();
        let cycle =
            match run_planning_cycle(self.repository.as_ref(), &self.http, &self.config).await {
                Ok(cycle) => cycle,
                Err(error) => {
                    record_planning_cycle(false, started.elapsed().as_millis() as u64);
                    return Err(error);
                }
            };
        let mut event = ConductorEvent::new(
            "planning.completed",
            cycle.summary.clone(),
            json!({
                "improvement_cycle_id": cycle.id.to_string(),
                "status": cycle.status.as_str(),
                "source_services": cycle.source_services.clone(),
            }),
        );
        event.status = Some(cycle.status.as_str().to_string());
        self.publish_event(event);
        record_planning_cycle(true, started.elapsed().as_millis() as u64);
        // Outcomes Conductor observes itself feed the challenge ledger.
        match crate::challenges::fill_conductor_outcomes(self.repository.as_ref()).await {
            Ok(0) => {}
            Ok(written) => tracing::info!(written, "challenge outcomes recorded"),
            Err(error) => tracing::warn!(%error, "challenge outcomes not recorded"),
        }
        if let Err(error) = self.run_challenge_analysis_if_due().await {
            tracing::warn!(%error, "challenge analysis not run");
        }
        Ok(cycle)
    }

    /// Re-check the evidence behind newly approved work on a protected
    /// service and record the verdict (challenge C2(a)).  Advisory: it runs
    /// in the background after the approval and never delays or blocks it.
    fn spawn_evidence_refuter(&self, item: &WorkItem) {
        let protected = item.target_service.as_deref().is_some_and(|target| {
            self.config
                .policy
                .protected_services
                .iter()
                .any(|service| service == target)
        });
        if !protected {
            return;
        }
        let repository = self.repository.clone();
        let http = self.http.clone();
        let config = self.config.clone();
        let item = item.clone();
        tokio::spawn(async move {
            match crate::evidence_refuter::challenge_approved_item(
                repository.as_ref(),
                &http,
                &config.discovery.github,
                &item,
            )
            .await
            {
                Ok(verdict) => {
                    tracing::info!(item = %item.id, verdict = verdict.as_str(), "evidence refuter")
                }
                Err(error) => {
                    tracing::warn!(%error, item = %item.id, "evidence refuter not recorded")
                }
            }
        });
    }

    /// Run the ledger analysis when the configured interval has passed since
    /// the last fit.  The analysis itself refits only on changed outcomes.
    async fn run_challenge_analysis_if_due(&self) -> Result<()> {
        let interval = self.config.planning.challenge_analysis_interval_seconds;
        if interval == 0 {
            return Ok(());
        }
        let last = self
            .repository
            .list_parameter_fits(crate::challenge_analysis::THRESHOLD_PARAMETER, 1)
            .await?;
        let due = last.first().is_none_or(|fit| {
            (now_utc() - fit.fitted_at).num_seconds() >= interval.min(i64::MAX as u64) as i64
        });
        if !due {
            return Ok(());
        }
        let report = crate::challenge_analysis::run_challenge_analysis(
            self.repository.as_ref(),
            false,
            &self.config.planning.challenge_analysis_included_sources,
        )
        .await?;
        if report.refitted {
            tracing::info!(
                threshold = report.threshold,
                source = %report.threshold_source,
                rights_changes = report.rights_changes.len(),
                "challenge analysis refitted"
            );
        }
        Ok(())
    }

    pub async fn run_version_tracking_cycle(&self) -> Result<()> {
        let services = self.repository.list_service_snapshots().await?;
        let previous_rollouts = crate::version_drift::latest_report()
            .map(|report| report.rollouts.len())
            .unwrap_or(0);
        let report = crate::version_drift::run_cycle(&self.http, &self.config, &services).await?;
        let drifted = report
            .targets
            .iter()
            .filter(|target| target.status == crate::version_drift::DriftStatus::Drift)
            .map(|target| target.key.clone())
            .collect::<Vec<_>>();
        let lagging = report
            .release_lag
            .iter()
            .filter(|lag| lag.lagging)
            .map(|lag| lag.repository.clone())
            .collect::<Vec<_>>();
        let new_rollouts = report
            .rollouts
            .iter()
            .skip(previous_rollouts.min(report.rollouts.len()))
            .cloned()
            .collect::<Vec<_>>();
        let mut event = ConductorEvent::new(
            "version_drift.assessed",
            format!(
                "{} of {} tracked target(s) drifted; {} repository(ies) lag their releases; {} plan step(s)",
                drifted.len(),
                report.targets.len(),
                lagging.len(),
                report.plan.len()
            ),
            json!({
                "drifted": drifted,
                "release_lag": lagging,
                "plan_steps": report.plan.len(),
                "rollouts": new_rollouts,
                "errors": report.errors,
            }),
        );
        event.status = Some(
            if drifted.is_empty() {
                "in_sync"
            } else {
                "drift"
            }
            .to_string(),
        );
        self.publish_event(event);
        Ok(())
    }

    pub async fn run_ai_approval_cycle(&self) -> Result<usize> {
        let result = self.run_ai_approval_cycle_inner().await;
        record_approval_cycle(result.is_ok());
        result
    }

    async fn run_ai_approval_cycle_inner(&self) -> Result<usize> {
        if !self.config.policy.require_admin_approval {
            let scheduled = self.schedule_ready_approved_work_items().await?;
            return Ok(scheduled);
        }
        if !self.config.policy.ai_approvals_enabled {
            return Ok(0);
        }

        let services = self.repository.list_service_snapshots().await?;
        // Review against the executor's own policy, which includes the
        // repository safety rules. A verdict on the repository-blind policy
        // approved work the scheduler and executor then refuse, so the
        // approved item never ran and nothing reported why.
        let repositories = self.repository.list_repository_snapshots().await?;
        let work_items = self.repository.list_work_items().await?;
        let gail_base_url = services
            .iter()
            .find(|service| service.service_key == "gail")
            .and_then(|service| {
                service
                    .public_url
                    .as_deref()
                    .or(service.internal_url.as_deref())
            });

        // Select reviewable work before applying the per-cycle limit.  A
        // previously denied or policy-blocked item must not consume the only
        // review slot forever (the old ordering starved every later item when
        // ai_approval_max_items_per_cycle was one).
        let review_candidates = work_items
            .iter()
            .filter(|item| work_item_requires_ai_review(item))
            .filter(|item| metadata_retry_due(&item.approval_metadata))
            .filter(|item| {
                !(metadata_verdict(&item.approval_metadata) == Some("denied")
                    && metadata_matches_item(&item.approval_metadata, item))
            })
            .filter(|item| {
                let target_service = item.target_service.as_deref().and_then(|target| {
                    services
                        .iter()
                        .find(|service| service.service_key == target)
                });
                !matches!(
                    evaluate_work_item_with_repositories(
                        &self.config,
                        item,
                        target_service,
                        &repositories,
                    )
                    .verdict,
                    crate::models::PolicyVerdict::Blocked
                )
            })
            .take(self.config.policy.ai_approval_max_items_per_cycle)
            .cloned()
            .collect::<Vec<_>>();

        let approval_results = stream::iter(review_candidates.into_iter().map(|original| {
            let service = self.clone();
            let services = services.clone();
            let repositories = repositories.clone();
            let work_items = work_items.clone();
            let gail_base_url = gail_base_url.map(ToOwned::to_owned);
            async move {
                let target_service = original.target_service.as_deref().and_then(|target| {
                    services
                        .iter()
                        .find(|service| service.service_key == target)
                });
                let policy = evaluate_work_item_with_repositories(
                    &service.config,
                    &original,
                    target_service,
                    &repositories,
                );
                if matches!(policy.verdict, crate::models::PolicyVerdict::Blocked) {
                    return None;
                }
                let dependency_blockers = approval_dependency_blockers(&original, &work_items);
                let result = request_ai_approval(
                    &service.http,
                    &service.config,
                    &original,
                    target_service,
                    &policy,
                    &dependency_blockers,
                    gail_base_url.as_deref(),
                )
                .await;
                Some((original, policy, dependency_blockers, result))
            }
        }))
        .buffer_unordered(AI_APPROVAL_CONCURRENCY)
        .filter_map(|result| async move { result })
        .collect::<Vec<_>>()
        .await;

        let mut reviewed = 0usize;
        let mut approved = 0usize;
        let mut denied = 0usize;
        let mut errors = Vec::new();
        for (original, policy, dependency_blockers, result) in approval_results {
            match result {
                Ok(Some(mut decision)) => {
                    reviewed += 1;
                    let effective_approval = decision.approved
                        && decision.confidence >= self.config.policy.ai_approval_min_confidence;
                    if decision.approved
                        && decision.confidence < self.config.policy.ai_approval_min_confidence
                    {
                        decision.reason = format!(
                            "{} Confidence {:.2} is below the configured approval threshold of {:.2}.",
                            decision.reason.trim_end_matches('.'),
                            decision.confidence,
                            self.config.policy.ai_approval_min_confidence
                        )
                        .trim()
                        .to_string();
                    }

                    // The Gail review can take minutes.  Apply its verdict to
                    // the current row, not to the copy read before the call:
                    // an admin hold, override or de-approval, or a planner
                    // refresh made in the meantime must not be overwritten.
                    let Some(mut item) = self.fresh_item_for_review_result(&original).await? else {
                        continue;
                    };
                    if effective_approval
                        && !policy.sensitive_targets.is_empty()
                        && matches!(
                            item.rollout_strategy,
                            crate::models::RolloutStrategy::Direct
                        )
                    {
                        // Approval must never turn an unsafe direct request
                        // into an executable direct rollout.  Upgrade the
                        // queued work to the smallest staged strategy; the
                        // execution gate still requires a live readiness
                        // endpoint before Refiner is called.
                        item.rollout_strategy = crate::models::RolloutStrategy::Canary;
                        item.notes.push(
                            "AI approval upgraded protected-target rollout from direct to canary"
                                .to_string(),
                        );
                    }
                    if effective_approval && crate::reset_rca::starts_on_approval(&item) {
                        decision.schedule_now = true;
                    }
                    item.execution_approved = effective_approval;
                    item.approval_metadata =
                        build_approval_metadata(&item, &policy, &decision, effective_approval);
                    item.notes.push(format!(
                        "{} AI approval {} (confidence {:.2}): {}",
                        now_utc().to_rfc3339(),
                        if effective_approval {
                            "granted"
                        } else {
                            "denied"
                        },
                        decision.confidence,
                        decision.reason
                    ));

                    let mut event = ConductorEvent::new(
                        if effective_approval {
                            "approval.granted"
                        } else {
                            "approval.denied"
                        },
                        format!(
                            "AI approval {} for {}",
                            if effective_approval {
                                "granted"
                            } else {
                                "denied"
                            },
                            item.title
                        ),
                        json!({
                            "work_item_id": item.id.to_string(),
                            "target_service": item.target_service.clone(),
                            "confidence": decision.confidence,
                            "reason": decision.reason.clone(),
                            "required_actions": decision.required_actions.clone(),
                            "dependency_blockers": dependency_blockers,
                        }),
                    );
                    event.work_item_id = Some(item.id);
                    event.status = Some(if effective_approval {
                        "approved".to_string()
                    } else {
                        "denied".to_string()
                    });

                    if effective_approval {
                        approved += 1;
                        if !dependency_blockers.is_empty() || !decision.schedule_now {
                            item.status = WorkStatus::OnHold;
                        }
                    } else {
                        denied += 1;
                        item.status = WorkStatus::OnHold;
                    }

                    self.repository.save_work_item(&mut item).await?;
                    // The review is a challenge of "executing this is worth
                    // it"; the execution that follows supplies its outcome.
                    if let Err(error) = crate::challenges::record_approval(
                        self.repository.as_ref(),
                        &item,
                        "gail_review",
                        effective_approval,
                        json!({
                            "confidence": decision.confidence,
                            "minimum_confidence": self.config.policy.ai_approval_min_confidence,
                            "reason": decision.reason.clone(),
                            "policy_verdict": policy.verdict.as_str(),
                            "risk_level": policy.risk_level.clone(),
                        }),
                    )
                    .await
                    {
                        tracing::warn!(%error, item = %item.id, "approval challenge not recorded");
                    }
                    if effective_approval {
                        self.spawn_evidence_refuter(&item);
                    }
                    self.publish_event(event);
                }
                Ok(None) => break,
                Err(error) => {
                    errors.push(format!("{}: {}", original.id, error));
                    let Some(mut failed_item) =
                        self.fresh_item_for_review_result(&original).await?
                    else {
                        continue;
                    };
                    failed_item.approval_metadata =
                        approval_failure_metadata(&original.approval_metadata, &error.to_string());
                    failed_item.notes.push(format!(
                        "{} AI approval provider failure; retry is cooled down until epoch {}",
                        now_utc().to_rfc3339(),
                        failed_item
                            .approval_metadata
                            .get("retry_not_before_epoch")
                            .and_then(Value::as_i64)
                            .unwrap_or_default()
                    ));
                    self.repository.save_work_item(&mut failed_item).await?;
                    let mut event = ConductorEvent::new(
                        "approval.failed",
                        format!("AI approval failed for {}: {}", original.title, error),
                        json!({
                            "work_item_id": original.id.to_string(),
                            "error": error.to_string(),
                        }),
                    );
                    event.work_item_id = Some(original.id);
                    event.status = Some("failure".to_string());
                    self.publish_event(event);
                }
            }
        }

        let scheduled = self.schedule_ready_approved_work_items().await?;
        if reviewed == 0 && approved == 0 && denied == 0 && scheduled == 0 && errors.is_empty() {
            return Ok(0);
        }
        let mut event = ConductorEvent::new(
            "approval.cycle.completed",
            format!(
                "approval cycle reviewed {} item(s), approved {}, denied {}, scheduled {}",
                reviewed, approved, denied, scheduled
            ),
            json!({
                "reviewed": reviewed,
                "approved": approved,
                "denied": denied,
                "scheduled": scheduled,
                "errors": errors,
            }),
        );
        event.status = Some(if errors.is_empty() {
            "success".to_string()
        } else {
            "partial_failure".to_string()
        });
        self.publish_event(event);

        Ok(approved)
    }

    /// Re-read a reviewed work item before applying the review outcome.
    ///
    /// Returns `None` (and publishes `approval.discarded`) when the item no
    /// longer awaits review, or when what was reviewed changed while Gail was
    /// deciding: a verdict on old content must not approve new content.
    async fn fresh_item_for_review_result(&self, reviewed: &WorkItem) -> Result<Option<WorkItem>> {
        let Some(fresh) = self.repository.get_work_item(reviewed.id).await? else {
            return Ok(None);
        };
        let reason = if fresh.admin_override {
            Some("an admin override was set during the review")
        } else if !work_item_requires_ai_review(&fresh) {
            Some("the item no longer awaits review (approved, held, running or finished meanwhile)")
        } else if work_item_approval_fingerprint(&fresh) != work_item_approval_fingerprint(reviewed)
        {
            Some("the reviewed scope changed during the review")
        } else {
            None
        };
        let Some(reason) = reason else {
            return Ok(Some(fresh));
        };
        let mut event = ConductorEvent::new(
            "approval.discarded",
            format!("AI review result for {} discarded: {reason}", fresh.title),
            json!({
                "work_item_id": fresh.id.to_string(),
                "reason": reason,
                "reviewed_version": reviewed.version,
                "current_version": fresh.version,
            }),
        );
        event.work_item_id = Some(fresh.id);
        event.status = Some("discarded".to_string());
        self.publish_event(event);
        Ok(None)
    }

    pub async fn run_self_test_cycle(&self) -> Result<bool> {
        if !self.config.self_test.enabled {
            return Ok(true);
        }

        let services = self.repository.list_service_snapshots().await?;
        let conductor = conductor_self_test_service(
            &self.config,
            services
                .iter()
                .find(|service| service.service_key == "conductor"),
        );
        let required_checks = project_native_verification_commands(Some(&conductor));
        // The self-test checks the deployed source tree itself, so it runs
        // in the mounted checkout (Refiner changes use the produced commit).
        let report = run_mounted_checkout_validation(
            &self.config.validation,
            Some(&conductor),
            &required_checks,
        )
        .await;
        let healthy = report.passed && report.completeness == "full";
        let payload = serde_json::to_value(&report).unwrap_or_else(|_| json!({}));

        if healthy {
            let mut event = ConductorEvent::new(
                "self_test.completed",
                "Conductor self-test cycle passed".to_string(),
                payload,
            );
            event.status = Some("success".to_string());
            self.publish_event(event);
            return Ok(true);
        }

        let work_item = if self.config.self_test.auto_queue_regression_work_item {
            Some(self.upsert_self_test_regression_work_item(&report).await?)
        } else {
            None
        };
        let mut event = ConductorEvent::new(
            "self_test.failed",
            format!(
                "Conductor self-test regression detected: {}",
                report.summary
            ),
            payload,
        );
        event.status = Some("failure".to_string());
        event.work_item_id = work_item.as_ref().map(|item| item.id);
        self.publish_event(event);
        Ok(false)
    }

    pub async fn services(&self) -> Result<Vec<crate::models::ServiceSnapshot>> {
        self.repository.list_service_snapshots().await
    }

    pub async fn repositories(&self) -> Result<Vec<RepositorySnapshot>> {
        self.repository.list_repository_snapshots().await
    }

    pub async fn findings(&self) -> Result<Vec<FindingRecord>> {
        self.repository.list_findings().await
    }

    pub async fn finding(&self, id: Uuid) -> Result<Option<FindingRecord>> {
        self.repository.get_finding(id).await
    }

    pub async fn finding_evidence(&self, id: Uuid) -> Result<Vec<FindingEvidence>> {
        self.repository.list_finding_evidence(id).await
    }

    pub async fn finding_provenance(&self, id: Uuid) -> Result<Vec<FindingProvenance>> {
        self.repository.list_finding_provenance(id).await
    }

    pub async fn work_items(&self) -> Result<Vec<WorkItem>> {
        self.repository.list_work_items().await
    }

    pub async fn work_item(&self, id: Uuid) -> Result<Option<WorkItem>> {
        self.repository.get_work_item(id).await
    }

    pub async fn executions(&self, limit: usize) -> Result<Vec<WorkExecution>> {
        self.repository.list_work_executions(limit).await
    }

    pub async fn events(&self, limit: usize) -> Result<Vec<ConductorEvent>> {
        self.repository.list_conductor_events(limit).await
    }

    pub async fn work_item_executions(
        &self,
        work_item_id: Uuid,
        limit: usize,
    ) -> Result<Vec<WorkExecution>> {
        self.repository
            .list_work_executions_for_item(work_item_id, limit)
            .await
    }

    pub async fn work_item_links(
        &self,
        work_item_id: Uuid,
        limit: usize,
    ) -> Result<Vec<TraceabilityLink>> {
        self.repository
            .list_traceability_links(Some(work_item_id), None, None, limit)
            .await
    }

    pub async fn upsert_work_item_link(
        &self,
        work_item_id: Uuid,
        mut request: NewTraceabilityLink,
    ) -> Result<TraceabilityLink> {
        let work_item = self
            .repository
            .get_work_item(work_item_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("work item {} not found", work_item_id))?;
        if request.finding_key.is_none() {
            request.finding_key = work_item
                .plan
                .get("finding_key")
                .and_then(|value| value.as_str())
                .map(ToString::to_string);
        }
        let link = TraceabilityLink::from_new(Some(work_item_id), request);
        self.repository.upsert_traceability_link(&link).await?;

        let stored = self
            .repository
            .list_traceability_links(
                Some(work_item_id),
                link.execution_id,
                link.finding_key.as_deref(),
                200,
            )
            .await?
            .into_iter()
            .find(|candidate| candidate.link_key == link.link_key)
            .unwrap_or(link);

        let mut event = ConductorEvent::new(
            "traceability.linked",
            format!(
                "linked {} {} to work item {}",
                stored.system, stored.reference_key, work_item_id
            ),
            json!({
                "work_item_id": work_item_id.to_string(),
                "link_key": stored.link_key.clone(),
                "system": stored.system.clone(),
                "reference_type": stored.reference_type.clone(),
                "reference_key": stored.reference_key.clone(),
            }),
        );
        event.work_item_id = Some(work_item_id);
        event.execution_id = stored.execution_id;
        event.status = stored.status.clone();
        self.publish_event(event);

        Ok(stored)
    }

    pub async fn link_work_item_jira(
        &self,
        work_item_id: Uuid,
        request: JiraIssueLinkRequest,
    ) -> Result<ExternalLinkOperationResult> {
        let traceability = self
            .work_item_traceability(work_item_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("work item {} not found", work_item_id))?;
        let JiraIssueLinkRequest {
            execution_id,
            finding_key,
            issue_key,
            project_key,
            issue_type,
            reference_type,
            summary,
            description,
            labels,
            update_existing,
            transition_name,
            fields,
        } = request;
        let resolved_execution_id =
            execution_id.or_else(|| traceability.latest_execution.as_ref().map(|item| item.id));
        let resolved_finding_key = resolve_finding_key(finding_key, &traceability);
        let project_key = project_key
            .or_else(|| self.config.integrations.atlassian.jira_project_key.clone())
            .ok_or_else(|| anyhow::anyhow!("atlassian jira_project_key is not configured"))?;
        let issue_type = issue_type
            .unwrap_or_else(|| self.config.integrations.atlassian.jira_issue_type.clone());
        let reference_type = reference_type.unwrap_or_else(|| jira_reference_type(&issue_type));
        let summary = summary.unwrap_or_else(|| jira_issue_summary(&traceability));
        let description = description.unwrap_or_else(|| {
            jira_issue_description(&traceability, self.config.server.public_base_url.as_deref())
        });
        let labels = build_jira_labels(&traceability, labels);
        let work_item_label = work_item_label(&traceability.work_item);
        let dedupe_jql = format!(
            "project = \"{}\" AND labels = \"{}\" ORDER BY updated DESC",
            escape_jql_literal(&project_key),
            escape_jql_literal(&work_item_label)
        );
        let clients = self.atlassian_clients()?;
        let existing_links = traceability
            .links
            .iter()
            .filter(|link| link.system.eq_ignore_ascii_case("jira"))
            .cloned()
            .collect::<Vec<_>>();

        let mut upstream_action = String::new();
        let mut issue = if let Some(issue_key) = issue_key
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            if update_existing {
                upstream_action = "updated".to_string();
                clients
                    .jira
                    .update_issue(
                        issue_key,
                        Some(&summary),
                        Some(&description),
                        Some(labels.as_slice()),
                        &fields,
                    )
                    .await?
            } else {
                upstream_action = "linked_existing".to_string();
                clients.jira.get_issue(issue_key).await?
            }
        } else {
            let mut issue = None;
            if let Some(existing_link) = existing_links
                .iter()
                .find(|link| link.reference_type.eq_ignore_ascii_case(&reference_type))
                .or_else(|| existing_links.first())
            {
                match if update_existing {
                    clients
                        .jira
                        .update_issue(
                            &existing_link.reference_key,
                            Some(&summary),
                            Some(&description),
                            Some(labels.as_slice()),
                            &fields,
                        )
                        .await
                } else {
                    clients.jira.get_issue(&existing_link.reference_key).await
                } {
                    Ok(found) => {
                        upstream_action = if update_existing {
                            "updated".to_string()
                        } else {
                            "linked_existing".to_string()
                        };
                        issue = Some(found);
                    }
                    Err(error) => {
                        tracing::warn!(
                            error = %error,
                            issue_key = %existing_link.reference_key,
                            "stored jira traceability link could not be refreshed before dedupe; continuing"
                        );
                    }
                }
            }
            if issue.is_none() {
                if let Some(found) = clients
                    .jira
                    .search_issues(&dedupe_jql, 10)
                    .await?
                    .into_iter()
                    .next()
                {
                    if update_existing {
                        upstream_action = "deduped_updated".to_string();
                        issue = Some(
                            clients
                                .jira
                                .update_issue(
                                    &found.issue_key,
                                    Some(&summary),
                                    Some(&description),
                                    Some(labels.as_slice()),
                                    &fields,
                                )
                                .await?,
                        );
                    } else {
                        upstream_action = "deduped".to_string();
                        issue = Some(found);
                    }
                }
            }
            if let Some(issue) = issue {
                issue
            } else {
                upstream_action = "created".to_string();
                clients
                    .jira
                    .create_issue(
                        &project_key,
                        &summary,
                        &issue_type,
                        Some(&description),
                        labels.as_slice(),
                        &fields,
                    )
                    .await?
            }
        };

        if let Some(transition_name) = transition_name
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            clients
                .jira
                .transition_issue(&issue.issue_key, transition_name)
                .await?;
            issue = clients.jira.get_issue(&issue.issue_key).await?;
            upstream_action = format!("{}_transitioned", upstream_action);
        }

        let link = self
            .upsert_work_item_link(
                work_item_id,
                NewTraceabilityLink {
                    execution_id: resolved_execution_id,
                    finding_key: resolved_finding_key,
                    system: "jira".to_string(),
                    reference_type: reference_type.clone(),
                    reference_key: issue.issue_key.clone(),
                    title: Some(issue.summary.clone()),
                    status: Some(issue.status.clone()),
                    url: Some(issue.url.clone()),
                    metadata: link_metadata(
                        &json!({}),
                        json!({
                            "issue_id": issue.issue_id,
                            "project_key": issue.project_key,
                            "issue_type": issue.issue_type,
                            "labels": issue.labels,
                            "work_item_label": work_item_label,
                            "upstream_action": upstream_action,
                            "synced_at": now_utc().to_rfc3339(),
                        }),
                    ),
                },
            )
            .await?;

        let mut event = ConductorEvent::new(
            "atlassian.jira.linked",
            format!(
                "jira {} for work item {} -> {}",
                upstream_action, work_item_id, issue.issue_key
            ),
            json!({
                "work_item_id": work_item_id.to_string(),
                "execution_id": resolved_execution_id.map(|value| value.to_string()),
                "finding_key": link.finding_key.clone(),
                "reference_key": issue.issue_key,
                "reference_type": reference_type,
                "upstream_action": upstream_action,
            }),
        );
        event.work_item_id = Some(work_item_id);
        event.execution_id = resolved_execution_id;
        event.status = Some(link.status.clone().unwrap_or_else(|| "linked".to_string()));
        self.publish_event(event);

        Ok(ExternalLinkOperationResult {
            link,
            upstream_action,
            upstream: json!(issue),
        })
    }

    pub async fn link_work_item_confluence(
        &self,
        work_item_id: Uuid,
        request: ConfluencePageLinkRequest,
    ) -> Result<ExternalLinkOperationResult> {
        let traceability = self
            .work_item_traceability(work_item_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("work item {} not found", work_item_id))?;
        let ConfluencePageLinkRequest {
            execution_id,
            finding_key,
            page_id,
            space_key,
            title,
            body_storage,
            parent_page_id,
            labels,
            update_existing,
        } = request;
        let resolved_execution_id =
            execution_id.or_else(|| traceability.latest_execution.as_ref().map(|item| item.id));
        let resolved_finding_key = resolve_finding_key(finding_key, &traceability);
        let space_key = space_key
            .or_else(|| {
                self.config
                    .integrations
                    .atlassian
                    .confluence_space_key
                    .clone()
            })
            .ok_or_else(|| anyhow::anyhow!("atlassian confluence_space_key is not configured"))?;
        let title = title.unwrap_or_else(|| confluence_page_title(&traceability));
        let body_storage = body_storage.unwrap_or_else(|| {
            confluence_page_body(&traceability, self.config.server.public_base_url.as_deref())
        });
        let parent_page_id = parent_page_id.or_else(|| {
            self.config
                .integrations
                .atlassian
                .confluence_parent_page_id
                .clone()
        });
        let labels = build_confluence_labels(&traceability, labels);
        let work_item_label = work_item_label(&traceability.work_item);
        let clients = self.atlassian_clients()?;
        let existing_page_link = traceability
            .links
            .iter()
            .find(|link| link.system.eq_ignore_ascii_case("confluence"))
            .cloned();
        let (upstream_action, mut page) = if let Some(page_id) = page_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            (
                "updated".to_string(),
                clients
                    .confluence
                    .update_page(
                        page_id,
                        Some(&title),
                        &body_storage,
                        parent_page_id.as_deref(),
                    )
                    .await?,
            )
        } else if let Some(existing_link) = existing_page_link {
            match clients
                .confluence
                .update_page(
                    &existing_link.reference_key,
                    Some(&title),
                    &body_storage,
                    parent_page_id.as_deref(),
                )
                .await
            {
                Ok(page) => (
                    if update_existing {
                        "updated".to_string()
                    } else {
                        "refreshed".to_string()
                    },
                    page,
                ),
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        page_id = %existing_link.reference_key,
                        "stored confluence traceability link could not be refreshed before title search; continuing"
                    );
                    if let Some(found) = clients
                        .confluence
                        .find_page_by_title(&space_key, &title)
                        .await?
                    {
                        (
                            "deduped_updated".to_string(),
                            clients
                                .confluence
                                .update_page(
                                    &found.page_id,
                                    Some(&title),
                                    &body_storage,
                                    parent_page_id.as_deref(),
                                )
                                .await?,
                        )
                    } else {
                        (
                            "created".to_string(),
                            clients
                                .confluence
                                .create_page(
                                    &space_key,
                                    &title,
                                    &body_storage,
                                    parent_page_id.as_deref(),
                                )
                                .await?,
                        )
                    }
                }
            }
        } else if let Some(found) = clients
            .confluence
            .find_page_by_title(&space_key, &title)
            .await?
        {
            (
                "deduped_updated".to_string(),
                clients
                    .confluence
                    .update_page(
                        &found.page_id,
                        Some(&title),
                        &body_storage,
                        parent_page_id.as_deref(),
                    )
                    .await?,
            )
        } else {
            (
                "created".to_string(),
                clients
                    .confluence
                    .create_page(&space_key, &title, &body_storage, parent_page_id.as_deref())
                    .await?,
            )
        };
        if !labels.is_empty() {
            clients
                .confluence
                .add_labels(&page.page_id, labels.as_slice())
                .await?;
            page = clients.confluence.get_page(&page.page_id).await?;
        }

        let link = self
            .upsert_work_item_link(
                work_item_id,
                NewTraceabilityLink {
                    execution_id: resolved_execution_id,
                    finding_key: resolved_finding_key,
                    system: "confluence".to_string(),
                    reference_type: "page".to_string(),
                    reference_key: page.page_id.clone(),
                    title: Some(page.title.clone()),
                    status: Some("current".to_string()),
                    url: Some(page.url.clone()),
                    metadata: link_metadata(
                        &json!({}),
                        json!({
                            "space_key": page.space_key,
                            "version_number": page.version_number,
                            "labels": page.labels,
                            "work_item_label": work_item_label,
                            "upstream_action": upstream_action,
                            "synced_at": now_utc().to_rfc3339(),
                        }),
                    ),
                },
            )
            .await?;

        let mut event = ConductorEvent::new(
            "atlassian.confluence.linked",
            format!(
                "confluence {} for work item {} -> {}",
                upstream_action, work_item_id, page.page_id
            ),
            json!({
                "work_item_id": work_item_id.to_string(),
                "execution_id": resolved_execution_id.map(|value| value.to_string()),
                "finding_key": link.finding_key.clone(),
                "reference_key": page.page_id,
                "reference_type": "page",
                "upstream_action": upstream_action,
            }),
        );
        event.work_item_id = Some(work_item_id);
        event.execution_id = resolved_execution_id;
        event.status = Some("current".to_string());
        self.publish_event(event);

        Ok(ExternalLinkOperationResult {
            link,
            upstream_action,
            upstream: json!(page),
        })
    }

    pub async fn sync_work_item_links(
        &self,
        work_item_id: Uuid,
        request: TraceabilitySyncRequest,
    ) -> Result<TraceabilitySyncResult> {
        self.repository
            .get_work_item(work_item_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("work item {} not found", work_item_id))?;
        self.sync_traceability_links(Some(work_item_id), request)
            .await
    }

    pub async fn sync_all_links(
        &self,
        request: TraceabilitySyncRequest,
    ) -> Result<TraceabilitySyncResult> {
        self.sync_traceability_links(None, request).await
    }

    pub async fn work_item_traceability(
        &self,
        work_item_id: Uuid,
    ) -> Result<Option<WorkItemTraceability>> {
        let Some(work_item) = self.repository.get_work_item(work_item_id).await? else {
            return Ok(None);
        };
        let services = self.repository.list_service_snapshots().await?;
        let repositories = self.repository.list_repository_snapshots().await?;
        let findings = self.repository.list_findings().await?;
        let mut executions = self
            .repository
            .list_work_executions_for_item(work_item_id, 100)
            .await?;
        executions.sort_by_key(execution_sort_key);
        executions.reverse();

        let finding = traceability_finding(&work_item, &findings);
        let evidence = if let Some(finding) = &finding {
            self.repository.list_finding_evidence(finding.id).await?
        } else {
            Vec::new()
        };
        let provenance = if let Some(finding) = &finding {
            self.repository.list_finding_provenance(finding.id).await?
        } else {
            Vec::new()
        };
        let links = self
            .repository
            .list_traceability_links(Some(work_item_id), None, None, 200)
            .await?;
        let target_service = traceability_service(&work_item, &services);
        let target_repository =
            traceability_repository(&finding, target_service.as_ref(), &repositories);
        let latest_execution = executions.first().cloned();
        let latest_verification = latest_execution
            .as_ref()
            .map(|execution| execution.verification.clone())
            .unwrap_or_else(|| json!({}));
        let independent_validation = latest_execution
            .as_ref()
            .and_then(traceability_independent_validation)
            .unwrap_or_else(|| json!({}));

        Ok(Some(WorkItemTraceability {
            work_item,
            finding,
            target_service,
            target_repository,
            evidence,
            provenance,
            links,
            executions,
            latest_execution,
            latest_verification,
            independent_validation,
        }))
    }

    pub async fn traceability_graph(&self) -> Result<TraceabilityGraph> {
        let services = self.repository.list_service_snapshots().await?;
        let repositories = self.repository.list_repository_snapshots().await?;
        let findings = self.repository.list_findings().await?;
        let work_items = self.repository.list_work_items().await?;
        let executions = self.repository.list_work_executions(5000).await?;
        let links = self
            .repository
            .list_traceability_links(None, None, None, 5000)
            .await?;
        Ok(build_traceability_graph(
            &services,
            &repositories,
            &findings,
            &work_items,
            &executions,
            &links,
        ))
    }

    fn atlassian_clients(&self) -> Result<AtlassianClients> {
        AtlassianClients::from_config(&self.config.integrations.atlassian)
    }

    async fn sync_traceability_links(
        &self,
        work_item_id: Option<Uuid>,
        request: TraceabilitySyncRequest,
    ) -> Result<TraceabilitySyncResult> {
        let limit = if work_item_id.is_some() { 200 } else { 5000 };
        let requested_systems = normalize_requested_systems(request.systems);
        let supported_systems = ["jira", "confluence", "refiner", "tracey"];
        let unsupported_systems = requested_systems
            .iter()
            .filter(|system| !supported_systems.contains(&system.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        let mut synced_systems = Vec::new();
        let mut synced_links = Vec::new();
        let mut errors = Vec::new();

        let should_sync = |system: &str| {
            requested_systems.is_empty()
                || requested_systems
                    .iter()
                    .any(|requested| requested.eq_ignore_ascii_case(system))
        };

        let sync_refiner = should_sync("refiner");
        let sync_tracey = should_sync("tracey");
        let work_item_id_for_refiner = work_item_id.clone();
        let work_item_id_for_tracey = work_item_id.clone();
        let (refiner_sync, tracey_sync) = tokio::join!(
            async {
                if sync_refiner {
                    self.sync_refiner_traceability_links(work_item_id_for_refiner)
                        .await
                        .map(Some)
                } else {
                    Ok(None)
                }
            },
            async {
                if sync_tracey {
                    self.sync_tracey_traceability_links(work_item_id_for_tracey)
                        .await
                        .map(Some)
                } else {
                    Ok(None)
                }
            }
        );

        if let Some((links, link_errors)) = refiner_sync? {
            if !links.is_empty() {
                synced_systems.push("refiner".to_string());
                synced_links.extend(links);
            }
            errors.extend(link_errors);
        }

        if let Some((links, link_errors)) = tracey_sync? {
            if !links.is_empty() {
                synced_systems.push("tracey".to_string());
                synced_links.extend(links);
            }
            errors.extend(link_errors);
        }

        if should_sync("jira") || should_sync("confluence") {
            let links = self
                .repository
                .list_traceability_links(work_item_id, None, None, limit)
                .await?;
            let links_to_sync = links
                .into_iter()
                .filter(|link| {
                    matches!(
                        link.system.to_ascii_lowercase().as_str(),
                        "jira" | "confluence"
                    ) && (requested_systems.is_empty()
                        || requested_systems
                            .iter()
                            .any(|system| system.eq_ignore_ascii_case(&link.system)))
                })
                .collect::<Vec<_>>();

            if !links_to_sync.is_empty() {
                let clients = self.atlassian_clients()?;
                let refresh_results = stream::iter(links_to_sync.into_iter())
                    .map(|link| {
                        let clients = clients.clone();
                        async move {
                            let refreshed = self.refresh_traceability_link(&link, &clients).await;
                            (link, refreshed)
                        }
                    })
                    .buffer_unordered(EXTERNAL_SYNC_CONCURRENCY)
                    .collect::<Vec<_>>()
                    .await;
                for (link, refreshed) in refresh_results {
                    match refreshed {
                        Ok(updated) => {
                            synced_systems.push(updated.system.to_ascii_lowercase());
                            synced_links.push(updated);
                        }
                        Err(error) => {
                            errors
                                .push(format!("{} {}: {}", link.system, link.reference_key, error));
                            if let Err(store_error) =
                                self.record_link_sync_error(&link, &error.to_string()).await
                            {
                                tracing::warn!(
                                    error = %store_error,
                                    system = %link.system,
                                    reference_key = %link.reference_key,
                                    "failed to record link sync error"
                                );
                            }
                        }
                    }
                }
            }
        }

        let synced_systems = unique_strings(synced_systems);
        let synced_links = unique_traceability_links(synced_links);
        if !synced_links.is_empty() || !errors.is_empty() {
            let mut event = ConductorEvent::new(
                "traceability.sync.completed",
                if errors.is_empty() {
                    format!("synced {} external link(s)", synced_links.len())
                } else {
                    format!(
                        "synced {} external link(s) with {} error(s)",
                        synced_links.len(),
                        errors.len()
                    )
                },
                json!({
                    "work_item_id": work_item_id.map(|value| value.to_string()),
                    "requested_systems": requested_systems,
                    "synced_systems": synced_systems,
                    "unsupported_systems": unsupported_systems,
                    "links_synced": synced_links.len(),
                    "errors": errors,
                }),
            );
            event.work_item_id = work_item_id;
            event.status = Some(if errors.is_empty() {
                "success".to_string()
            } else {
                "partial_failure".to_string()
            });
            self.publish_event(event);
        }

        Ok(TraceabilitySyncResult {
            work_item_id,
            requested_systems,
            synced_systems,
            unsupported_systems,
            errors,
            links: synced_links,
        })
    }

    async fn sync_refiner_traceability_links(
        &self,
        work_item_id: Option<Uuid>,
    ) -> Result<(Vec<TraceabilityLink>, Vec<String>)> {
        let executions = if let Some(work_item_id) = work_item_id {
            self.repository
                .list_work_executions_for_item(work_item_id, 100)
                .await?
        } else {
            self.repository.list_work_executions(1000).await?
        };
        let existing_job_links = self
            .repository
            .list_traceability_links(None, None, None, 5000)
            .await?
            .into_iter()
            .filter(|link| link.system == "refiner" && link.reference_type == "job")
            .filter_map(|link| link.execution_id.map(|execution_id| (execution_id, link)))
            .collect::<HashMap<_, _>>();
        let executions = executions
            .into_iter()
            .filter(|execution| {
                execution.refiner_job_id.is_some()
                    && should_sync_refiner_execution(
                        execution,
                        existing_job_links.get(&execution.id),
                    )
            })
            .collect::<Vec<_>>();
        if executions.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }

        let work_items = self.repository.list_work_items().await?;
        let work_items_by_id = work_items
            .into_iter()
            .map(|item| (item.id, item))
            .collect::<HashMap<_, _>>();
        let services = self.repository.list_service_snapshots().await?;
        let refiner_service = services
            .iter()
            .find(|service| service.service_key == "refiner");
        let mut errors = Vec::new();
        let mut refiner_client =
            match RefinerClient::from_sources(&self.config.integrations.refiner, refiner_service)
                .await
            {
                Ok(client) => client,
                Err(error) => {
                    errors.push(format!("refiner client unavailable: {}", error));
                    None
                }
            };

        if let Some(client) = refiner_client.as_ref() {
            if let Err(error) = client.login_if_configured().await {
                errors.push(format!("refiner login unavailable: {}", error));
                refiner_client = None;
            }
        }

        #[derive(Default)]
        struct RefinerSyncOutcome {
            links: Vec<TraceabilityLink>,
            errors: Vec<String>,
        }

        let work_items_by_id = Arc::new(work_items_by_id);
        let outcomes = stream::iter(executions.into_iter())
            .map(|execution| {
                let work_items_by_id = Arc::clone(&work_items_by_id);
                let refiner_client = refiner_client.clone();
                async move {
                    let Some(work_item) = work_items_by_id.get(&execution.work_item_id).cloned()
                    else {
                        return RefinerSyncOutcome::default();
                    };
                    let Some(job_id) = execution.refiner_job_id.clone() else {
                        return RefinerSyncOutcome::default();
                    };

                    let mut job_detail = None;
                    let mut requirements_progress = None;
                    let mut requirements_summary = None;
                    let mut workspace = None;
                    let mut sync_error = None;
                    let mut outcome = RefinerSyncOutcome::default();

                    if let Some(client) = refiner_client.as_ref() {
                        match client.get_job(&job_id).await {
                            Ok(detail) => {
                                job_detail = Some(detail);
                                let (progress, summary, workspace_payload) = tokio::join!(
                                    client.get_requirements_progress(&job_id),
                                    client.get_requirements_summary(&job_id),
                                    client.get_workspace(&job_id),
                                );
                                match progress {
                                    Ok(value) => requirements_progress = Some(value),
                                    Err(error) => outcome.errors.push(format!(
                                        "refiner job {} requirements progress: {}",
                                        job_id, error
                                    )),
                                }
                                match summary {
                                    Ok(value) => requirements_summary = Some(value),
                                    Err(error) => outcome.errors.push(format!(
                                        "refiner job {} requirements summary: {}",
                                        job_id, error
                                    )),
                                }
                                match workspace_payload {
                                    Ok(value) => workspace = Some(value),
                                    Err(error) => outcome.errors.push(format!(
                                        "refiner job {} workspace: {}",
                                        job_id, error
                                    )),
                                }
                            }
                            Err(error) => {
                                let message = error.to_string();
                                outcome
                                    .errors
                                    .push(format!("refiner job {}: {}", job_id, message));
                                sync_error = Some(message);
                            }
                        }
                    }

                    outcome.links = build_refiner_traceability_requests(
                        refiner_client.as_ref(),
                        &work_item,
                        &execution,
                        job_detail.as_ref(),
                        requirements_progress.as_ref(),
                        requirements_summary.as_ref(),
                        workspace.as_ref(),
                        sync_error.as_deref(),
                    )
                    .into_iter()
                    .map(|request| TraceabilityLink::from_new(Some(work_item.id), request))
                    .collect();

                    outcome
                }
            })
            .buffer_unordered(EXTERNAL_SYNC_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;

        let mut synced = Vec::new();
        for outcome in outcomes {
            errors.extend(outcome.errors);
            for link in outcome.links {
                self.repository.upsert_traceability_link(&link).await?;
                synced.push(link);
            }
        }

        Ok((unique_traceability_links(synced), unique_strings(errors)))
    }

    async fn sync_tracey_traceability_links(
        &self,
        work_item_id: Option<Uuid>,
    ) -> Result<(Vec<TraceabilityLink>, Vec<String>)> {
        let work_items = self.repository.list_work_items().await?;
        let work_items_by_id = work_items
            .iter()
            .cloned()
            .map(|item| (item.id, item))
            .collect::<HashMap<_, _>>();
        let executions = if let Some(work_item_id) = work_item_id {
            self.repository
                .list_work_executions_for_item(work_item_id, 100)
                .await?
        } else {
            self.repository.list_work_executions(1000).await?
        };
        let candidates = if let Some(work_item_id) = work_item_id {
            let work_item = work_items_by_id.get(&work_item_id).cloned();
            let execution = executions
                .into_iter()
                .max_by_key(execution_sort_key)
                .filter(|execution| targets_service("tracey", Some(execution), work_item.as_ref()));
            match (work_item, execution) {
                (Some(work_item), Some(execution)) => vec![(work_item, execution)],
                _ => Vec::new(),
            }
        } else {
            let mut latest_by_work_item = HashMap::new();
            for execution in executions {
                let Some(work_item) = work_items_by_id.get(&execution.work_item_id).cloned() else {
                    continue;
                };
                if !targets_service("tracey", Some(&execution), Some(&work_item)) {
                    continue;
                }
                let replace = latest_by_work_item
                    .get(&execution.work_item_id)
                    .map(|(_, current): &(WorkItem, WorkExecution)| {
                        execution_sort_key(&execution) > execution_sort_key(current)
                    })
                    .unwrap_or(true);
                if replace {
                    latest_by_work_item.insert(execution.work_item_id, (work_item, execution));
                }
            }
            let mut values = latest_by_work_item.into_values().collect::<Vec<_>>();
            values.sort_by(|(_, left), (_, right)| {
                execution_sort_key(right)
                    .cmp(&execution_sort_key(left))
                    .then_with(|| left.id.cmp(&right.id))
            });
            values
        };

        if candidates.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }

        let services = self.repository.list_service_snapshots().await?;
        let tracey_service = services
            .iter()
            .find(|service| service.service_key == "tracey");
        let continuum_service = services
            .iter()
            .find(|service| service.service_key == "continuum");
        let mut errors = Vec::new();
        let mut status = tracey_service
            .and_then(tracey_status_from_probe)
            .or_else(|| tracey_service.and_then(tracey_status_from_probe_root));
        let mut loader_status = tracey_service.and_then(tracey_loader_status_from_probe);
        let mut stored = Vec::new();
        let tracey_client =
            match TraceyClient::from_sources(&self.config.integrations.tracey, tracey_service) {
                Ok(client) => client,
                Err(error) => {
                    errors.push(format!("tracey client unavailable: {}", error));
                    None
                }
            };
        let mut runtime_source_kind = "probe_snapshot".to_string();
        if let Some(client) = tracey_client.as_ref() {
            let mut live_runtime = false;
            let (live_status, live_loader_status) =
                tokio::join!(client.status(), client.loader_status(),);
            match live_status {
                Ok(value) => {
                    status = Some(value);
                    live_runtime = true;
                }
                Err(error) => errors.push(format!("tracey status: {}", error)),
            }
            match live_loader_status {
                Ok(value) => {
                    if value.is_some() {
                        loader_status = value;
                        live_runtime = true;
                    }
                }
                Err(error) => errors.push(format!("tracey loader status: {}", error)),
            }
            if live_runtime {
                runtime_source_kind = "live_status".to_string();
            }
        }

        let mut continuum_snapshot = TraceyContinuumSnapshot::from_probe(continuum_service);
        let continuum_client = match ContinuumClient::from_sources(
            &self.config.integrations.continuum,
            continuum_service,
        )
        .await
        {
            Ok(client) => client,
            Err(error) => {
                errors.push(format!("continuum client unavailable: {}", error));
                None
            }
        };
        if let Some(client) = continuum_client.as_ref() {
            let mut live_continuum = false;
            continuum_snapshot.base_url = Some(client.base_url().to_string());
            let (health, agents, fleet, analytics, assessment) = tokio::join!(
                client.health(),
                client.tracey_agents(),
                client.tracey_fleet(),
                client.tracey_analytics(7200, 120, 25),
                client.tracey_assessment_fleet(),
            );
            match health {
                Ok(value) => {
                    continuum_snapshot.health = Some(value);
                    live_continuum = true;
                }
                Err(error) => errors.push(format!("continuum health: {}", error)),
            }
            match agents {
                Ok(value) => {
                    continuum_snapshot.agents = Some(value);
                    live_continuum = true;
                }
                Err(error) => errors.push(format!("continuum tracey agents: {}", error)),
            }
            match fleet {
                Ok(value) => {
                    continuum_snapshot.fleet = Some(value);
                    live_continuum = true;
                }
                Err(error) => errors.push(format!("continuum tracey fleet: {}", error)),
            }
            match analytics {
                Ok(value) => {
                    continuum_snapshot.analytics = Some(value);
                    live_continuum = true;
                }
                Err(error) => errors.push(format!("continuum tracey analytics: {}", error)),
            }
            match assessment {
                Ok(value) => {
                    continuum_snapshot.assessment = Some(value);
                    live_continuum = true;
                }
                Err(error) => errors.push(format!("continuum tracey assessment: {}", error)),
            }
            if live_continuum {
                continuum_snapshot.source_kind = "live_status".to_string();
            }
        }

        if tracey_client.is_none() {
            runtime_source_kind = "probe_snapshot".to_string();
        }

        for (work_item, execution) in candidates {
            let synced = build_tracey_traceability_requests(
                tracey_client.as_ref(),
                continuum_client.as_ref(),
                &continuum_snapshot,
                &runtime_source_kind,
                &work_item,
                &execution,
                status.as_ref(),
                loader_status.as_ref(),
                tracey_service,
            );
            for request in synced {
                let link = TraceabilityLink::from_new(Some(work_item.id), request);
                self.repository.upsert_traceability_link(&link).await?;
                stored.push(link);
            }
        }

        Ok((unique_traceability_links(stored), unique_strings(errors)))
    }

    async fn refresh_traceability_link(
        &self,
        link: &TraceabilityLink,
        clients: &AtlassianClients,
    ) -> Result<TraceabilityLink> {
        match link.system.trim().to_ascii_lowercase().as_str() {
            "jira" => {
                let issue = clients.jira.get_issue(&link.reference_key).await?;
                let metadata = link_metadata(
                    &link.metadata,
                    json!({
                        "issue_id": issue.issue_id,
                        "project_key": issue.project_key,
                        "issue_type": issue.issue_type,
                        "labels": issue.labels,
                        "upstream_action": "synced",
                        "synced_at": now_utc().to_rfc3339(),
                    }),
                );
                self.replace_traceability_link(
                    link,
                    NewTraceabilityLink {
                        execution_id: link.execution_id,
                        finding_key: link.finding_key.clone(),
                        system: link.system.clone(),
                        reference_type: link.reference_type.clone(),
                        reference_key: issue.issue_key.clone(),
                        title: Some(issue.summary.clone()),
                        status: Some(issue.status.clone()),
                        url: Some(issue.url.clone()),
                        metadata,
                    },
                )
                .await
            }
            "confluence" => {
                let page = clients.confluence.get_page(&link.reference_key).await?;
                let metadata = link_metadata(
                    &link.metadata,
                    json!({
                        "space_key": page.space_key,
                        "version_number": page.version_number,
                        "labels": page.labels,
                        "upstream_action": "synced",
                        "synced_at": now_utc().to_rfc3339(),
                    }),
                );
                self.replace_traceability_link(
                    link,
                    NewTraceabilityLink {
                        execution_id: link.execution_id,
                        finding_key: link.finding_key.clone(),
                        system: link.system.clone(),
                        reference_type: link.reference_type.clone(),
                        reference_key: page.page_id.clone(),
                        title: Some(page.title.clone()),
                        status: Some("current".to_string()),
                        url: Some(page.url.clone()),
                        metadata,
                    },
                )
                .await
            }
            system => Err(anyhow::anyhow!("unsupported sync system {}", system)),
        }
    }

    async fn replace_traceability_link(
        &self,
        existing: &TraceabilityLink,
        input: NewTraceabilityLink,
    ) -> Result<TraceabilityLink> {
        let mut updated = existing.clone();
        updated.apply_update(input);
        self.repository.upsert_traceability_link(&updated).await?;
        Ok(updated)
    }

    async fn record_link_sync_error(
        &self,
        link: &TraceabilityLink,
        error: &str,
    ) -> Result<TraceabilityLink> {
        self.replace_traceability_link(
            link,
            NewTraceabilityLink {
                execution_id: link.execution_id,
                finding_key: link.finding_key.clone(),
                system: link.system.clone(),
                reference_type: link.reference_type.clone(),
                reference_key: link.reference_key.clone(),
                title: link.title.clone(),
                status: link.status.clone(),
                url: link.url.clone(),
                metadata: sync_error_metadata(&link.metadata, error),
            },
        )
        .await
    }

    pub async fn run_execution_cycle(&self) -> Result<Vec<WorkExecution>> {
        if *self.shutdown.borrow() {
            return Ok(Vec::new());
        }
        let started = Instant::now();
        self.publish_event(ConductorEvent::new(
            "execution.cycle.started",
            "execution cycle started",
            json!({}),
        ));
        let callback = self.event_callback();
        let result =
            run_execution_cycle(self.repository.as_ref(), &self.config, Some(&callback)).await;
        match &result {
            Ok(executions) => {
                record_execution_cycle(true);
                record_claimed_work_items(executions.len());
                let mut event = ConductorEvent::new(
                    "execution.cycle.completed",
                    format!(
                        "execution cycle completed with {} execution(s)",
                        executions.len()
                    ),
                    json!({
                        "executions_started": executions.len(),
                    }),
                );
                event.status = Some("success".to_string());
                self.publish_event(event);
            }
            Err(error) => {
                record_execution_cycle(false);
                let mut event = ConductorEvent::new(
                    "execution.cycle.failed",
                    format!("execution cycle failed: {}", error),
                    json!({"error": error.to_string()}),
                );
                event.status = Some("failure".to_string());
                self.publish_event(event);
            }
        }
        record_execution_duration(started.elapsed().as_millis() as u64);
        if let Ok(items) = self.repository.list_work_items().await {
            set_work_queue_depth(
                items
                    .iter()
                    .filter(|item| !item.status.is_terminal())
                    .count(),
            );
        }
        result
    }

    pub async fn execute_work_item(
        &self,
        work_item_id: Uuid,
        force_schedule: bool,
    ) -> Result<WorkExecution> {
        self.publish_event(ConductorEvent::new(
            "execution.manual.started",
            format!("manual execution requested for work item {}", work_item_id),
            json!({
                "work_item_id": work_item_id.to_string(),
                "force_schedule": force_schedule,
            }),
        ));
        let callback = self.event_callback();
        execute_specific_work_item(
            self.repository.as_ref(),
            &self.config,
            work_item_id,
            force_schedule,
            Some(&callback),
        )
        .await
    }

    pub async fn start_work_item_execution(
        &self,
        work_item_id: Uuid,
        force_schedule: bool,
    ) -> Result<WorkExecution> {
        if self.config.execution.dry_run {
            return self.execute_work_item(work_item_id, force_schedule).await;
        }

        let callback = self.event_callback();
        let (item, execution) = prepare_specific_work_item(
            self.repository.as_ref(),
            &self.config,
            work_item_id,
            force_schedule,
            Some(&callback),
        )
        .await?;
        let response_execution = execution.clone();
        let repository = self.repository.clone();
        let config = self.config.clone();
        tokio::spawn(async move {
            if let Err(error) = execute_prepared_work_item(
                repository.as_ref(),
                &config,
                item,
                execution,
                Some(&callback),
            )
            .await
            {
                tracing::error!(%error, work_item_id = %work_item_id, "detached work-item execution failed");
            }
        });
        Ok(response_execution)
    }

    async fn schedule_ready_approved_work_items(&self) -> Result<usize> {
        let services = self.repository.list_service_snapshots().await?;
        let repositories = self.repository.list_repository_snapshots().await?;
        let mut work_items = self.repository.list_work_items().await?;

        // Automatic execution has no separate AI approval pass in deployments
        // where the administrator gate is disabled.  Apply the same protected
        // target rollout normalisation here before evaluating policy; otherwise
        // planner output defaults to direct, is rejected as unsafe, and remains
        // permanently in planned/on_hold without ever reaching Refiner.
        let normalise_protected_rollout =
            |item: &mut WorkItem, target_service: Option<&ServiceSnapshot>| {
                let policy = evaluate_work_item_with_repositories(
                    &self.config,
                    item,
                    target_service,
                    &repositories,
                );
                if !policy.sensitive_targets.is_empty()
                    && matches!(
                        item.rollout_strategy,
                        crate::models::RolloutStrategy::Direct
                    )
                {
                    item.rollout_strategy = crate::models::RolloutStrategy::Canary;
                    item.notes.push(
                    "automatic execution upgraded protected-target rollout from direct to canary"
                        .to_string(),
                );
                    return true;
                }
                false
            };

        // When the administrator gate is intentionally disabled, planner
        // output must still enter the execution queue. Historically planner
        // items were persisted with execution_approved=false while the
        // approval loop was disabled by the same flag, so the executor
        // correctly claimed zero items forever. Preserve policy safety checks,
        // but provide the missing automatic-execution transition.
        if !self.config.policy.require_admin_approval {
            for original in work_items.iter().filter(|item| {
                !item.execution_approved
                    && matches!(item.status, WorkStatus::Planned | WorkStatus::OnHold)
                    // Items filed by an intake token or a conductor:use
                    // caller wait for a conductor:control decision.
                    && !crate::intake::is_held_filer_source(&item.source)
                    && !crate::approvals::is_held_as_not_proven(item)
            }) {
                let target_service = original.target_service.as_deref().and_then(|target| {
                    services
                        .iter()
                        .find(|service| service.service_key == target)
                });
                let mut item = original.clone();
                if normalise_protected_rollout(&mut item, target_service) {
                    self.repository.save_work_item(&mut item).await?;
                }
                let policy = evaluate_work_item_with_repositories(
                    &self.config,
                    &item,
                    target_service,
                    &repositories,
                );
                if matches!(policy.verdict, crate::models::PolicyVerdict::Blocked) {
                    continue;
                }
                item.execution_approved = true;
                item.approval_metadata = json!({
                    "approved": true,
                    "schedule_now": true,
                    "mode": "automatic_execution",
                    "reason": "administrator approval gate disabled by deployment policy",
                });
                item.notes.push(format!(
                    "{} automatically approved because the administrator approval gate is disabled",
                    now_utc().to_rfc3339()
                ));
                self.repository.save_work_item(&mut item).await?;
                if let Err(error) = crate::challenges::record_approval(
                    self.repository.as_ref(),
                    &item,
                    "automatic",
                    true,
                    json!({
                        "mode": "automatic_execution",
                        "policy_verdict": policy.verdict.as_str(),
                        "risk_level": policy.risk_level.clone(),
                    }),
                )
                .await
                {
                    tracing::warn!(%error, item = %item.id, "approval challenge not recorded");
                }
                self.spawn_evidence_refuter(&item);
            }
            work_items = self.repository.list_work_items().await?;
        }
        let mut scheduled = 0usize;

        for original in work_items
            .iter()
            .filter(|item| item.execution_approved)
            .filter(|item| matches!(item.status, WorkStatus::Planned | WorkStatus::OnHold))
        {
            if !metadata_schedule_now(&original.approval_metadata) {
                continue;
            }
            let target_service = original.target_service.as_deref().and_then(|target| {
                services
                    .iter()
                    .find(|service| service.service_key == target)
            });
            let mut item = original.clone();
            if normalise_protected_rollout(&mut item, target_service) {
                self.repository.save_work_item(&mut item).await?;
            }
            let policy = evaluate_work_item_with_repositories(
                &self.config,
                &item,
                target_service,
                &repositories,
            );
            // A policy-blocked item must never be re-scheduled merely because
            // it targets a protected service.  The executor is fail-closed,
            // but scheduling such an item first consumes the execution slot
            // and then leaves it on hold, causing the approval loop to repeat
            // the same no-op cycle forever.  Protected items remain visible
            // for explicit remediation/approval, while runnable items retain
            // the only path into Refiner.
            if matches!(policy.verdict, crate::models::PolicyVerdict::Blocked) {
                continue;
            }
            // Work with no repository context cannot be delivered by Refiner
            // and the executor refuses it, so scheduling it would only loop.
            // Hold it once, visibly, for a live operation.
            if !item.delivery_stage.is_release_gate()
                && crate::executor::delivery_repository_url(
                    &self.config,
                    &item,
                    target_service,
                    &repositories,
                )
                .is_none()
            {
                if !item
                    .tags
                    .iter()
                    .any(|tag| tag == crate::executor::NEEDS_OPERATION_TAG)
                {
                    item.tags
                        .push(crate::executor::NEEDS_OPERATION_TAG.to_string());
                    item.status = WorkStatus::OnHold;
                    let message = format!(
                        "held for a live operation: no repository context for {}",
                        item.target_service
                            .as_deref()
                            .unwrap_or("an item without a target service")
                    );
                    item.notes
                        .push(format!("{} {message}", now_utc().to_rfc3339()));
                    self.repository.save_work_item(&mut item).await?;
                    let mut event = ConductorEvent::new(
                        "work_item.needs_operation",
                        message,
                        json!({"reason": "no_repository_context", "target_service": item.target_service}),
                    );
                    event.work_item_id = Some(item.id);
                    self.publish_event(event);
                }
                continue;
            }
            // The executor performs a fresh readiness probe before it calls
            // Refiner.  Avoid claiming the sole execution slot for a
            // protected target that discovery already knows is degraded: the
            // executor will fail closed on the same baseline, and the item
            // would otherwise be re-scheduled on every planning cycle.  The
            // next discovery refresh makes the item eligible again after the
            // service recovers.
            if !policy.sensitive_targets.is_empty()
                && item.delivery_stage.requires_live_readiness()
                && !target_service.is_some_and(|service| {
                    matches!(service.health, crate::models::ServiceHealth::Healthy)
                })
            {
                continue;
            }
            let dependency_blockers = approval_dependency_blockers(&item, &work_items);
            if !dependency_blockers.is_empty() {
                continue;
            }

            let scheduled_at = now_utc();
            // Discovery has since linked a repository: the hold is over.
            item.tags
                .retain(|tag| tag != crate::executor::NEEDS_OPERATION_TAG);
            item.status = WorkStatus::Scheduled;
            if item.scheduled_for.is_none() {
                item.scheduled_for = Some(scheduled_at);
            }
            item.notes.push(format!(
                "{} scheduled for execution after approval gates passed",
                scheduled_at.to_rfc3339()
            ));
            self.repository.save_work_item(&mut item).await?;
            scheduled += 1;

            let mut event = ConductorEvent::new(
                "execution.scheduled",
                format!("scheduled {} for execution", item.title),
                json!({
                    "work_item_id": item.id.to_string(),
                    "target_service": item.target_service.clone(),
                }),
            );
            event.work_item_id = Some(item.id);
            event.status = Some("scheduled".to_string());
            self.publish_event(event);
        }

        Ok(scheduled)
    }

    async fn run_history_maintenance(&self) -> Result<()> {
        let retention_days = self.config.storage.history_retention_days.max(1);
        let before = now_utc() - ChronoDuration::days(retention_days as i64);
        self.repository.prune_history(before).await?;
        let run_days = self.config.storage.agent_run_retention_days();
        let removed = self
            .repository
            .prune_agent_runs(now_utc() - ChronoDuration::days(run_days as i64))
            .await?;
        if removed > 0 {
            tracing::info!(removed, run_days, "removed old agent runs");
        }
        Ok(())
    }

    async fn upsert_self_test_regression_work_item(
        &self,
        report: &crate::validation::IndependentValidationReport,
    ) -> Result<WorkItem> {
        let dedupe_key = "conductor:self_test_regression";
        let title = "Restore Conductor self-test baseline".to_string();
        let summary = format!(
            "Conductor self-tests are failing or incomplete. Latest result: {}.",
            report.summary
        );
        let failure_details = report
            .commands
            .iter()
            .filter(|command| command.status != "passed")
            .cloned()
            .collect::<Vec<_>>();
        let note = format!(
            "{} conductor self-test regression detected: {}",
            now_utc().to_rfc3339(),
            report.summary
        );
        let plan = json!({
            "action": "restore_conductor_self_tests",
            "repository": "conductor",
            "self_test": {
                "summary": report.summary,
                "completeness": report.completeness,
                "repo_path": report.repo_path,
                "planned_commands": report.planned_commands,
                "required_checks": report.required_checks,
                "failure_reasons": failure_reasons(report),
                "commands": failure_details,
            }
        });

        if let Some(existing) = self
            .repository
            .find_work_item_by_dedupe_key(dedupe_key)
            .await?
        {
            if existing.admin_override {
                return Ok(existing);
            }

            let mut updated = existing.clone();
            updated.title = title;
            updated.summary = summary;
            updated.target_service = Some("conductor".to_string());
            updated.delivery_stage = DeliveryStage::Development;
            updated.rollout_strategy = crate::models::RolloutStrategy::Direct;
            updated.priority = 100;
            updated.progress_pct = 0;
            updated.execution_approved = false;
            updated.approval_metadata = json!({});
            updated.verification_required = true;
            updated.tags = unique_strings(vec![
                "conductor".to_string(),
                "self_test".to_string(),
                "regression".to_string(),
                "quality".to_string(),
            ]);
            updated.plan = plan;
            updated.depends_on = Vec::new();
            updated.scheduled_for = None;
            if !matches!(updated.status, WorkStatus::InOperation) {
                updated.status = WorkStatus::Planned;
            }
            updated.notes.push(note);
            updated.updated_at = now_utc();
            self.repository.save_work_item(&mut updated).await?;
            return Ok(updated);
        }

        let mut item = WorkItem::from_new(crate::models::NewWorkItem {
            dedupe_key: Some(dedupe_key.to_string()),
            title,
            summary,
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: Vec::new(),
            rollout_strategy: Some(crate::models::RolloutStrategy::Direct),
            status: Some(WorkStatus::Planned),
            priority: Some(100),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: false,
            verification_required: Some(true),
            tags: vec![
                "conductor".to_string(),
                "self_test".to_string(),
                "regression".to_string(),
                "quality".to_string(),
            ],
            plan,
            depends_on: Vec::new(),
            source: Some("self_test".to_string()),
            scheduled_for: None,
        });
        item.notes.push(note);
        self.repository.save_work_item(&mut item).await?;
        Ok(item)
    }

    pub async fn summary(&self) -> Result<DashboardSummary> {
        let services = self.repository.list_service_snapshots().await?;
        let repositories = self.repository.list_repository_snapshots().await?;
        let findings = self.repository.list_findings().await?;
        let work_items = self.repository.list_work_items().await?;
        let latest_discovery = self
            .repository
            .list_discovery_runs(1)
            .await?
            .into_iter()
            .next();
        let latest_cycle = self
            .repository
            .list_improvement_cycles(1)
            .await?
            .into_iter()
            .next();
        let cycles_total = self.repository.count_improvement_cycles().await?;
        let executions = self.repository.list_work_executions(1000).await?;
        let links = self
            .repository
            .list_traceability_links(None, None, None, 5000)
            .await?;

        let mut work_by_status = BTreeMap::new();
        for item in &work_items {
            *work_by_status
                .entry(item.status.as_str().to_string())
                .or_insert(0usize) += 1;
        }

        let mut delivery_stage_totals = BTreeMap::new();
        let mut rollout_strategy_totals = BTreeMap::new();
        for item in &work_items {
            *delivery_stage_totals
                .entry(item.delivery_stage.as_str().to_string())
                .or_insert(0usize) += 1;
            *rollout_strategy_totals
                .entry(item.rollout_strategy.as_str().to_string())
                .or_insert(0usize) += 1;
        }

        let mut findings_by_severity = BTreeMap::new();
        for finding in &findings {
            *findings_by_severity
                .entry(finding.severity.as_str().to_string())
                .or_insert(0usize) += 1;
        }

        let mut external_reference_totals = BTreeMap::new();
        for link in &links {
            *external_reference_totals
                .entry(link.bucket())
                .or_insert(0usize) += 1;
        }

        let dora_metrics = compute_dora_metrics(
            &work_items,
            &executions,
            &links,
            self.config.delivery.dora_window_days,
        );

        Ok(DashboardSummary {
            generated_at: now_utc(),
            services_total: services.len(),
            repositories_total: repositories.len(),
            findings_total: findings.len(),
            findings_by_severity,
            services_healthy: services
                .iter()
                .filter(|service| matches!(service.health, crate::models::ServiceHealth::Healthy))
                .count(),
            services_degraded: services
                .iter()
                .filter(|service| matches!(service.health, crate::models::ServiceHealth::Degraded))
                .count(),
            services_unreachable: services
                .iter()
                .filter(|service| {
                    matches!(
                        service.health,
                        crate::models::ServiceHealth::Unreachable
                            | crate::models::ServiceHealth::Missing
                    )
                })
                .count(),
            work_items_total: work_items.len(),
            work_by_status,
            delivery_stage_totals,
            rollout_strategy_totals,
            external_reference_totals,
            cycles_total,
            executions_total: executions.len(),
            executions_running: executions
                .iter()
                .filter(|execution| !execution.status.is_terminal())
                .count(),
            approvals_waiting: work_items
                .iter()
                .filter(|item| {
                    !item.execution_approved
                        && matches!(
                            item.status,
                            WorkStatus::Planned | WorkStatus::Scheduled | WorkStatus::OnHold
                        )
                })
                .count(),
            dora_metrics,
            latest_discovery,
            latest_cycle,
        })
    }

    pub async fn topology(&self) -> Result<crate::models::TopologyGraph> {
        let services = self.repository.list_service_snapshots().await?;
        Ok(topology_from_services(&services))
    }
}

fn should_sync_refiner_execution(
    execution: &WorkExecution,
    existing_job_link: Option<&TraceabilityLink>,
) -> bool {
    if !execution.status.is_terminal() {
        return true;
    }

    let Some(link) = existing_job_link else {
        return true;
    };
    if let Some(error) = link.metadata.get("last_sync_error").and_then(Value::as_str) {
        let normalized = error.to_ascii_lowercase();
        let is_not_found = normalized.contains("404")
            || normalized.contains("not_found")
            || normalized.contains("not found");
        if !is_not_found {
            return true;
        }

        return link.updated_at
            <= now_utc() - ChronoDuration::seconds(REFINER_SYNC_NOT_FOUND_RETRY_SECONDS);
    }

    let terminal_status = link.status.as_deref().is_some_and(|status| {
        matches!(
            status.trim().to_ascii_lowercase().as_str(),
            "completed" | "failed" | "cancelled" | "stopped" | "success" | "failure"
        )
    });
    !terminal_status
        || link.updated_at
            <= now_utc() - ChronoDuration::seconds(REFINER_SYNC_TERMINAL_REFRESH_SECONDS)
}

fn compute_dora_metrics(
    work_items: &[WorkItem],
    executions: &[WorkExecution],
    links: &[TraceabilityLink],
    window_days: i64,
) -> DoraMetricsSummary {
    let window_days = window_days.max(1);
    let cutoff = now_utc() - ChronoDuration::days(window_days);
    let work_items_by_id = work_items
        .iter()
        .map(|item| (item.id, item))
        .collect::<HashMap<_, _>>();
    let mut links_by_work_item: HashMap<Uuid, Vec<&TraceabilityLink>> = HashMap::new();
    let mut links_by_execution: HashMap<Uuid, Vec<&TraceabilityLink>> = HashMap::new();
    for link in links {
        if let Some(work_item_id) = link.work_item_id {
            links_by_work_item
                .entry(work_item_id)
                .or_default()
                .push(link);
        }
        if let Some(execution_id) = link.execution_id {
            links_by_execution
                .entry(execution_id)
                .or_default()
                .push(link);
        }
    }

    let mut production_executions = executions
        .iter()
        .filter(|execution| matches!(execution.delivery_stage, DeliveryStage::Production))
        .filter(|execution| execution.finished_at.unwrap_or(execution.updated_at) >= cutoff)
        .collect::<Vec<_>>();
    production_executions
        .sort_by_key(|execution| execution.finished_at.unwrap_or(execution.updated_at));

    let attempted_production_deployments = production_executions.len();
    let incident_linked_production_deployments = production_executions
        .iter()
        .filter(|execution| {
            execution_links(execution, &links_by_execution, &links_by_work_item)
                .iter()
                .any(|link| link.is_incident_signal())
        })
        .count();
    let bug_linked_production_deployments = production_executions
        .iter()
        .filter(|execution| {
            execution_links(execution, &links_by_execution, &links_by_work_item)
                .iter()
                .any(|link| link.is_bug_signal())
        })
        .count();
    let successful_executions = production_executions
        .iter()
        .copied()
        .filter(|execution| matches!(execution.status, crate::models::ExecutionStatus::Success))
        .collect::<Vec<_>>();
    let failed_executions = production_executions
        .iter()
        .copied()
        .filter(|execution| {
            matches!(
                execution.status,
                crate::models::ExecutionStatus::Failure
                    | crate::models::ExecutionStatus::Blocked
                    | crate::models::ExecutionStatus::Cancelled
            )
        })
        .collect::<Vec<_>>();
    let correlated_failure_deployments = production_executions
        .iter()
        .filter(|execution| {
            matches!(
                execution.status,
                crate::models::ExecutionStatus::Failure
                    | crate::models::ExecutionStatus::Blocked
                    | crate::models::ExecutionStatus::Cancelled
            ) || execution_links(execution, &links_by_execution, &links_by_work_item)
                .iter()
                .any(|link| link.is_bug_signal() || link.is_incident_signal())
        })
        .count();

    let mut lead_times = successful_executions
        .iter()
        .filter_map(|execution| {
            let item = work_items_by_id.get(&execution.work_item_id)?;
            let finished_at = execution.finished_at?;
            Some((finished_at - item.created_at).num_minutes() as f64 / 60.0)
        })
        .collect::<Vec<_>>();
    lead_times.sort_by(|left, right| left.partial_cmp(right).unwrap_or(std::cmp::Ordering::Equal));

    let mut mttr_values = Vec::new();
    for failed in &failed_executions {
        let failed_at = failed.finished_at.unwrap_or(failed.updated_at);
        if let Some(recovery) = successful_executions.iter().find(|candidate| {
            let candidate_finished = candidate.finished_at.unwrap_or(candidate.updated_at);
            candidate_finished > failed_at && same_recovery_scope(candidate, failed)
        }) {
            let recovered_at = recovery.finished_at.unwrap_or(recovery.updated_at);
            mttr_values.push((recovered_at - failed_at).num_minutes() as f64 / 60.0);
        }
    }

    DoraMetricsSummary {
        window_days,
        attempted_production_deployments,
        successful_production_deployments: successful_executions.len(),
        deployment_frequency_per_day: successful_executions.len() as f64 / window_days as f64,
        lead_time_hours_average: average(&lead_times),
        lead_time_hours_median: median(&lead_times),
        change_failure_rate_pct: if attempted_production_deployments == 0 {
            0.0
        } else {
            (failed_executions.len() as f64 / attempted_production_deployments as f64) * 100.0
        },
        correlated_change_failure_rate_pct: if attempted_production_deployments == 0 {
            0.0
        } else {
            (correlated_failure_deployments as f64 / attempted_production_deployments as f64)
                * 100.0
        },
        incident_linked_production_deployments,
        bug_linked_production_deployments,
        mean_time_to_restore_hours: average(&mttr_values),
    }
}

fn execution_links<'a>(
    execution: &WorkExecution,
    links_by_execution: &'a HashMap<Uuid, Vec<&'a TraceabilityLink>>,
    links_by_work_item: &'a HashMap<Uuid, Vec<&'a TraceabilityLink>>,
) -> Vec<&'a TraceabilityLink> {
    let mut links = Vec::new();
    if let Some(items) = links_by_execution.get(&execution.id) {
        links.extend(items.iter().copied());
    }
    if let Some(items) = links_by_work_item.get(&execution.work_item_id) {
        for link in items {
            if !links
                .iter()
                .any(|candidate| candidate.link_key == link.link_key)
            {
                links.push(*link);
            }
        }
    }
    links
}

fn build_traceability_graph(
    services: &[ServiceSnapshot],
    repositories: &[RepositorySnapshot],
    findings: &[FindingRecord],
    work_items: &[WorkItem],
    executions: &[WorkExecution],
    links: &[TraceabilityLink],
) -> TraceabilityGraph {
    let mut nodes = BTreeMap::new();
    let mut edges = BTreeMap::new();

    for service in services {
        let service_id = traceability_graph_node_id("service", &service.service_key);
        upsert_graph_node(
            &mut nodes,
            TraceabilityGraphNode {
                id: service_id.clone(),
                kind: "service".to_string(),
                label: service.display_name.clone(),
                summary: Some(format!("{} · {}", service.kind, service.health.as_str())),
                status: Some(service.health.as_str().to_string()),
                metadata: json!({
                    "service_key": service.service_key,
                    "role_name": service.role_name.clone(),
                    "deployment_environment": service.deployment_environment.map(|value| value.as_str()),
                    "dependencies": service.dependencies.clone(),
                    "capabilities": service.capabilities.clone(),
                    "internal_url": service.internal_url.clone(),
                    "public_url": service.public_url.clone(),
                    "repo_path": service.repo_path.clone(),
                    "repo_url": service.repo_url.clone(),
                }),
            },
        );

        for dependency in &service.dependencies {
            let dependency_id = ensure_service_graph_node(&mut nodes, dependency);
            upsert_graph_edge(
                &mut edges,
                TraceabilityGraphEdge {
                    from: service_id.clone(),
                    to: dependency_id,
                    relationship: "depends_on_service".to_string(),
                    metadata: json!({"source": "service_snapshot"}),
                },
            );
        }
    }

    for repository in repositories {
        let repository_id = traceability_graph_node_id("repository", &repository.repo_key);
        upsert_graph_node(
            &mut nodes,
            TraceabilityGraphNode {
                id: repository_id.clone(),
                kind: "repository".to_string(),
                label: repository.name.clone(),
                summary: Some(
                    repository
                        .purpose
                        .clone()
                        .or_else(|| repository.runtime_type.clone())
                        .unwrap_or_else(|| "repository inventory".to_string()),
                ),
                status: Some(if repository.archived {
                    "archived".to_string()
                } else {
                    "active".to_string()
                }),
                metadata: json!({
                    "repo_key": repository.repo_key,
                    "owner": repository.owner.clone(),
                    "repo_url": repository.repo_url.clone(),
                    "local_path": repository.local_path.clone(),
                    "language": repository.language.clone(),
                    "frameworks": repository.frameworks.clone(),
                    "build_systems": repository.build_systems.clone(),
                    "package_managers": repository.package_managers.clone(),
                    "runtime_type": repository.runtime_type.clone(),
                    "deployment_type": repository.deployment_type.clone(),
                    "criticality": repository.criticality.clone(),
                    "visibility": repository.visibility.clone(),
                    "default_branch": repository.default_branch.clone(),
                    "current_branch": repository.current_branch.clone(),
                }),
            },
        );

        for service_key in &repository.linked_services {
            let service_id = ensure_service_graph_node(&mut nodes, service_key);
            upsert_graph_edge(
                &mut edges,
                TraceabilityGraphEdge {
                    from: service_id,
                    to: repository_id.clone(),
                    relationship: "implemented_by_repository".to_string(),
                    metadata: json!({"source": "repository_snapshot"}),
                },
            );
        }

        for dependency in &repository.dependencies {
            let dependency_id = ensure_repository_graph_node(&mut nodes, dependency);
            upsert_graph_edge(
                &mut edges,
                TraceabilityGraphEdge {
                    from: repository_id.clone(),
                    to: dependency_id,
                    relationship: "depends_on_repository".to_string(),
                    metadata: json!({"source": "repository_snapshot"}),
                },
            );
        }
    }

    for finding in findings {
        let finding_id = traceability_graph_node_id("finding", &finding.finding_key);
        upsert_graph_node(
            &mut nodes,
            TraceabilityGraphNode {
                id: finding_id.clone(),
                kind: "finding".to_string(),
                label: finding.title.clone(),
                summary: Some(finding.summary.clone()),
                status: Some(finding.status.as_str().to_string()),
                metadata: json!({
                    "finding_id": finding.id,
                    "finding_key": finding.finding_key,
                    "severity": finding.severity.as_str(),
                    "category": finding.category.clone(),
                    "target_service": finding.target_service.clone(),
                    "target_repository": finding.target_repository.clone(),
                    "confidence_score": finding.confidence_score,
                    "tags": finding.tags.clone(),
                    "last_seen_at": finding.last_seen_at,
                }),
            },
        );

        if let Some(service_key) = finding.target_service.as_deref() {
            let service_id = ensure_service_graph_node(&mut nodes, service_key);
            upsert_graph_edge(
                &mut edges,
                TraceabilityGraphEdge {
                    from: finding_id.clone(),
                    to: service_id,
                    relationship: "affects_service".to_string(),
                    metadata: json!({"source": "finding"}),
                },
            );
        }

        if let Some(repository_key) = finding.target_repository.as_deref() {
            let repository_id = ensure_repository_graph_node(&mut nodes, repository_key);
            upsert_graph_edge(
                &mut edges,
                TraceabilityGraphEdge {
                    from: finding_id,
                    to: repository_id,
                    relationship: "affects_repository".to_string(),
                    metadata: json!({"source": "finding"}),
                },
            );
        }
    }

    for work_item in work_items {
        let work_item_id = traceability_graph_node_id("work_item", &work_item.id.to_string());
        upsert_graph_node(
            &mut nodes,
            TraceabilityGraphNode {
                id: work_item_id.clone(),
                kind: "work_item".to_string(),
                label: work_item.title.clone(),
                summary: Some(work_item.summary.clone()),
                status: Some(work_item.status.as_str().to_string()),
                metadata: json!({
                    "work_item_id": work_item.id,
                    "delivery_stage": work_item.delivery_stage.as_str(),
                    "rollout_strategy": work_item.rollout_strategy.as_str(),
                    "validated_stages": work_item.validated_stages.iter().map(|value| value.as_str()).collect::<Vec<_>>(),
                    "priority": work_item.priority,
                    "progress_pct": work_item.progress_pct,
                    "target_service": work_item.target_service.clone(),
                    "source": work_item.source.clone(),
                    "scheduled_for": work_item.scheduled_for.clone(),
                    "depends_on": work_item.depends_on.clone(),
                    "tags": work_item.tags.clone(),
                }),
            },
        );

        if let Some(finding) = traceability_finding(work_item, findings) {
            let finding_id = traceability_graph_node_id("finding", &finding.finding_key);
            upsert_graph_edge(
                &mut edges,
                TraceabilityGraphEdge {
                    from: work_item_id.clone(),
                    to: finding_id,
                    relationship: "addresses_finding".to_string(),
                    metadata: json!({"source": "work_item.plan"}),
                },
            );
        }

        if let Some(service_key) = work_item.target_service.as_deref() {
            let service_id = ensure_service_graph_node(&mut nodes, service_key);
            upsert_graph_edge(
                &mut edges,
                TraceabilityGraphEdge {
                    from: work_item_id.clone(),
                    to: service_id.clone(),
                    relationship: "targets_service".to_string(),
                    metadata: json!({"source": "work_item"}),
                },
            );

            if let Some(service) = services
                .iter()
                .find(|service| service.service_key == service_key)
            {
                if let Some(repository) = traceability_repository(
                    &traceability_finding(work_item, findings),
                    Some(service),
                    repositories,
                ) {
                    let repository_id =
                        traceability_graph_node_id("repository", &repository.repo_key);
                    upsert_graph_edge(
                        &mut edges,
                        TraceabilityGraphEdge {
                            from: work_item_id.clone(),
                            to: repository_id,
                            relationship: "targets_repository".to_string(),
                            metadata: json!({"source": "work_item"}),
                        },
                    );
                }
            }
        }

        for dependency in &work_item.depends_on {
            if let Some(target) = work_items
                .iter()
                .find(|item| item.matches_reference(dependency))
            {
                let dependency_id = traceability_graph_node_id("work_item", &target.id.to_string());
                upsert_graph_edge(
                    &mut edges,
                    TraceabilityGraphEdge {
                        from: work_item_id.clone(),
                        to: dependency_id,
                        relationship: "depends_on_work_item".to_string(),
                        metadata: json!({"source": "work_item.depends_on", "reference": dependency}),
                    },
                );
            }
        }
    }

    for execution in executions {
        let execution_id = traceability_graph_node_id("execution", &execution.id.to_string());
        upsert_graph_node(
            &mut nodes,
            TraceabilityGraphNode {
                id: execution_id.clone(),
                kind: "execution".to_string(),
                label: format!(
                    "{} / {}",
                    execution.delivery_stage.as_str(),
                    execution.rollout_strategy.as_str()
                ),
                summary: execution
                    .refiner_job_id
                    .as_ref()
                    .map(|job_id| format!("Refiner job {}", job_id))
                    .or_else(|| Some("Governed execution".to_string())),
                status: Some(execution.status.as_str().to_string()),
                metadata: json!({
                    "execution_id": execution.id,
                    "work_item_id": execution.work_item_id,
                    "delivery_stage": execution.delivery_stage.as_str(),
                    "rollout_strategy": execution.rollout_strategy.as_str(),
                    "target_service": execution.target_service.clone(),
                    "refiner_job_id": execution.refiner_job_id.clone(),
                    "started_at": execution.started_at,
                    "updated_at": execution.updated_at,
                    "finished_at": execution.finished_at,
                }),
            },
        );

        let work_item_id =
            traceability_graph_node_id("work_item", &execution.work_item_id.to_string());
        upsert_graph_edge(
            &mut edges,
            TraceabilityGraphEdge {
                from: work_item_id,
                to: execution_id.clone(),
                relationship: "has_execution".to_string(),
                metadata: json!({"source": "work_execution"}),
            },
        );

        if let Some(service_key) = execution.target_service.as_deref() {
            let service_id = ensure_service_graph_node(&mut nodes, service_key);
            upsert_graph_edge(
                &mut edges,
                TraceabilityGraphEdge {
                    from: execution_id,
                    to: service_id,
                    relationship: "executes_against_service".to_string(),
                    metadata: json!({"source": "work_execution"}),
                },
            );
        }
    }

    for link in links {
        let link_id = traceability_graph_node_id("link", &link.link_key);
        upsert_graph_node(
            &mut nodes,
            TraceabilityGraphNode {
                id: link_id.clone(),
                kind: "external_link".to_string(),
                label: format!(
                    "{} {} {}",
                    link.system.as_str(),
                    link.reference_type.as_str(),
                    link.reference_key.as_str()
                ),
                summary: link.title.clone(),
                status: link.status.clone(),
                metadata: json!({
                    "link_id": link.id,
                    "link_key": link.link_key,
                    "work_item_id": link.work_item_id,
                    "execution_id": link.execution_id,
                    "finding_key": link.finding_key.clone(),
                    "system": link.system.clone(),
                    "reference_type": link.reference_type.clone(),
                    "reference_key": link.reference_key.clone(),
                    "url": link.url.clone(),
                    "detail": link.metadata.clone(),
                    "updated_at": link.updated_at,
                }),
            },
        );

        if let Some(work_item_id) = link.work_item_id {
            let work_item_node_id =
                traceability_graph_node_id("work_item", &work_item_id.to_string());
            upsert_graph_edge(
                &mut edges,
                TraceabilityGraphEdge {
                    from: work_item_node_id,
                    to: link_id.clone(),
                    relationship: "references_external".to_string(),
                    metadata: json!({"source": "traceability_link"}),
                },
            );
        }

        if let Some(execution_id) = link.execution_id {
            let execution_node_id =
                traceability_graph_node_id("execution", &execution_id.to_string());
            upsert_graph_edge(
                &mut edges,
                TraceabilityGraphEdge {
                    from: execution_node_id,
                    to: link_id.clone(),
                    relationship: "emits_traceability".to_string(),
                    metadata: json!({"source": "traceability_link"}),
                },
            );
        }

        if let Some(finding_key) = link.finding_key.as_deref() {
            let finding_id = ensure_finding_graph_node(&mut nodes, finding_key);
            upsert_graph_edge(
                &mut edges,
                TraceabilityGraphEdge {
                    from: link_id.clone(),
                    to: finding_id,
                    relationship: "tracks_finding".to_string(),
                    metadata: json!({"source": "traceability_link"}),
                },
            );
        }

        if services
            .iter()
            .any(|service| service.service_key == link.system.as_str())
        {
            let service_id = traceability_graph_node_id("service", link.system.as_str());
            upsert_graph_edge(
                &mut edges,
                TraceabilityGraphEdge {
                    from: service_id,
                    to: link_id,
                    relationship: "reported_by_service".to_string(),
                    metadata: json!({"source": "traceability_link.system"}),
                },
            );
        }
    }

    let mut node_totals = BTreeMap::new();
    for node in nodes.values() {
        *node_totals.entry(node.kind.clone()).or_insert(0usize) += 1;
    }

    let mut relationship_totals = BTreeMap::new();
    for edge in edges.values() {
        *relationship_totals
            .entry(edge.relationship.clone())
            .or_insert(0usize) += 1;
    }

    TraceabilityGraph {
        generated_at: now_utc(),
        node_totals,
        relationship_totals,
        nodes: nodes.into_values().collect(),
        edges: edges.into_values().collect(),
    }
}

fn traceability_graph_node_id(kind: &str, key: &str) -> String {
    format!("{}:{}", kind.trim(), key.trim())
}

fn recovery_target_id(target: &crate::config::RecoveryTargetConfig) -> String {
    format!(
        "{}:{}:{}/{}",
        target.service_key, target.cluster_id, target.namespace, target.deployment
    )
}

fn recovery_target_id_from_payload(payload: &Value) -> Option<String> {
    Some(format!(
        "{}:{}:{}/{}",
        payload.get("service_key")?.as_str()?,
        payload.get("cluster_id")?.as_str()?,
        payload.get("namespace")?.as_str()?,
        payload.get("deployment")?.as_str()?
    ))
}

fn configured_target_for_event<'a>(
    targets: &'a [crate::config::RecoveryTargetConfig],
    payload: &Value,
) -> Option<&'a crate::config::RecoveryTargetConfig> {
    let id = recovery_target_id_from_payload(payload)?;
    targets
        .iter()
        .find(|target| recovery_target_id(target) == id)
}

fn pending_recovery_actions(events: &[ConductorEvent]) -> Vec<&ConductorEvent> {
    let terminal_ids = events
        .iter()
        .filter(|event| {
            matches!(
                event.event_type.as_str(),
                "recovery.action_verified"
                    | "recovery.action_failed"
                    | "recovery.action_reconciled"
            )
        })
        .filter_map(|event| event.payload.get("request_id")?.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    events
        .iter()
        .filter(|event| event.event_type == "recovery.action_started")
        .filter(|event| {
            event
                .payload
                .get("request_id")
                .and_then(Value::as_str)
                .is_some_and(|request_id| !terminal_ids.contains(request_id))
        })
        .collect()
}

fn recovery_cooldown_active(
    events: &[ConductorEvent],
    target: &crate::config::RecoveryTargetConfig,
    cooldown_seconds: u64,
) -> bool {
    let now = chrono::Utc::now();
    events.iter().any(|event| {
        matches!(
            event.event_type.as_str(),
            "recovery.action_started" | "recovery.advisory_blocked"
        ) && recovery_target_id_from_payload(&event.payload).as_deref()
            == Some(recovery_target_id(target).as_str())
            && (now - event.created_at).num_seconds() >= 0
            && (now - event.created_at).num_seconds() < cooldown_seconds as i64
    })
}

fn recovery_action_count(
    events: &[ConductorEvent],
    target_id: Option<&str>,
    now: chrono::DateTime<chrono::Utc>,
    window_seconds: u64,
) -> usize {
    let mut requests = BTreeSet::new();
    for event in events
        .iter()
        .filter(|event| event.event_type == "recovery.action_started")
    {
        let age = now.signed_duration_since(event.created_at).num_seconds();
        if age < 0 || age >= window_seconds.min(i64::MAX as u64) as i64 {
            continue;
        }
        if target_id.is_some_and(|expected| {
            recovery_target_id_from_payload(&event.payload).as_deref() != Some(expected)
        }) {
            continue;
        }
        let request_id = event
            .payload
            .get("request_id")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| event.id.to_string());
        requests.insert(request_id);
    }
    requests.len()
}

fn recovery_signal_sample_limit(config: &crate::config::RecoveryConfig) -> usize {
    let interval = config.interval_seconds.max(15);
    let window_samples = config
        .minimum_observation_window_seconds
        .saturating_add(interval - 1)
        / interval
        + 1;
    config
        .minimum_bad_samples
        .max(window_samples as usize)
        .clamp(1, 256)
}

fn recovery_signal_history_limit(config: &crate::config::RecoveryConfig) -> usize {
    recovery_signal_sample_limit(config)
        .saturating_mul(4)
        .clamp(1, 1_024)
}

fn confirmed_recovery_signal(
    samples: &[ServiceMetricSample],
    config: &crate::config::RecoveryConfig,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    let mut seen = BTreeSet::new();
    let mut recent = samples
        .iter()
        .filter(|sample| sample.metric_source == "prometheus_recovery")
        .filter_map(|sample| {
            let observed_at = sample
                .metrics
                .get("prometheus_observed_at")
                .and_then(Value::as_str)
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&chrono::Utc))?;
            if !seen.insert(observed_at) {
                return None;
            }
            let unhealthy = sample.metrics.get("unhealthy").and_then(Value::as_bool)?;
            Some((observed_at, unhealthy))
        })
        .collect::<Vec<_>>();
    recent.sort_by(|left, right| right.0.cmp(&left.0));
    let required_samples = config
        .minimum_bad_samples
        .max(recovery_signal_sample_limit(config));
    if recent.len() < required_samples {
        return false;
    }
    recent.truncate(required_samples);
    if recent.iter().any(|(_, unhealthy)| !unhealthy) {
        return false;
    }

    let newest = recent[0].0;
    let oldest = recent[recent.len() - 1].0;
    let newest_age = now.signed_duration_since(newest).num_seconds();
    if newest_age < 0 || newest_age > config.max_metric_age_seconds as i64 {
        return false;
    }
    let allowed_gap = ChronoDuration::seconds((config.interval_seconds.max(15) * 2) as i64);
    newest.signed_duration_since(oldest).num_seconds()
        >= config.minimum_observation_window_seconds as i64
        && recent.windows(2).all(|pair| {
            pair[0].0.signed_duration_since(pair[1].0).num_seconds() <= allowed_gap.num_seconds()
        })
}

fn recovery_dry_run_recent(
    events: &[ConductorEvent],
    target: &crate::config::RecoveryTargetConfig,
    interval_seconds: u64,
) -> bool {
    let now = chrono::Utc::now();
    let target_id = recovery_target_id(target);
    events.iter().any(|event| {
        event.event_type == "recovery.dry_run"
            && recovery_target_id_from_payload(&event.payload).as_deref() == Some(&target_id)
            && (now - event.created_at).num_seconds() >= 0
            && (now - event.created_at).num_seconds() < interval_seconds as i64
    })
}

fn recovery_request_id(
    target: &crate::config::RecoveryTargetConfig,
    cooldown_seconds: u64,
) -> String {
    let slot = chrono::Utc::now().timestamp().max(0) as u64 / cooldown_seconds.max(1);
    let digest = Sha256::digest(format!("{}:{slot}", recovery_target_id(target)).as_bytes());
    let short_hash = digest[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format!("recovery-{short_hash}")
}

fn recovery_status_data(payload: &Value) -> Option<&Value> {
    if payload.get("success").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    payload.get("data").filter(|data| data.is_object())
}

fn prometheus_reports_target_down(metrics: &Value, target_key: &str) -> bool {
    metrics
        .pointer("/targets/jobs")
        .and_then(Value::as_array)
        .is_some_and(|jobs| {
            jobs.iter().any(|job| {
                job.get("service_key").and_then(Value::as_str) == Some(target_key)
                    && job
                        .get("down_targets")
                        .and_then(Value::as_u64)
                        .is_some_and(|count| count > 0)
            })
        })
}

fn recovery_started_event(
    target: &crate::config::RecoveryTargetConfig,
    request_id: &str,
    assessment: &RecoveryAssessment,
    preflight: &Value,
    gail_advice: &Value,
) -> ConductorEvent {
    let mut event = ConductorEvent::new(
        "recovery.action_started",
        "Dependency and live infrastructure gates passed; a workload-only recovery was submitted to Continuum.",
        json!({
            "service_key": target.service_key,
            "cluster_id": target.cluster_id,
            "namespace": target.namespace,
            "deployment": target.deployment,
            "request_id": request_id,
            "affected_services": assessment.affected_services,
            "continuum_preflight": preflight,
            "gail_advice": gail_advice,
        }),
    );
    event.status = Some("pending_verification".to_string());
    event
}

fn recovery_terminal_event(
    event_type: &str,
    message: &str,
    target: &crate::config::RecoveryTargetConfig,
    request_id: &str,
    affected_services: &[String],
    blockers: Vec<String>,
) -> ConductorEvent {
    let mut event = ConductorEvent::new(
        event_type,
        message,
        json!({
            "service_key": target.service_key,
            "cluster_id": target.cluster_id,
            "namespace": target.namespace,
            "deployment": target.deployment,
            "request_id": request_id,
            "affected_services": affected_services,
            "blockers": blockers,
        }),
    );
    event.status = Some(if event_type == "recovery.action_verified" {
        "verified".to_string()
    } else if event_type == "recovery.action_failed" {
        "failed".to_string()
    } else {
        "reconciled_without_mutation".to_string()
    });
    event
}

fn persist_conductor_event_async(repository: Arc<dyn ConductorRepository>, event: ConductorEvent) {
    tokio::spawn(async move {
        let mut delay_ms = 25u64;
        for attempt in 0..6 {
            match repository.insert_conductor_event(&event).await {
                Ok(()) => {
                    record_event_persistence(true);
                    return;
                }
                Err(error) => {
                    if attempt < 5 && event_persistence_should_retry(&error) {
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                        delay_ms = (delay_ms.saturating_mul(2)).min(1000);
                        continue;
                    }
                    tracing::warn!(
                        error = %error,
                        attempts = attempt + 1,
                        event_type = %event.event_type,
                        work_item_id = ?event.work_item_id,
                        execution_id = ?event.execution_id,
                        "failed to persist conductor event"
                    );
                    record_event_persistence(false);
                    return;
                }
            }
        }
    });
}

fn event_persistence_should_retry(error: &anyhow::Error) -> bool {
    let message = error.to_string();
    message.contains("foreign key constraint")
        || message.contains("violates foreign key constraint")
}

fn upsert_graph_node(
    nodes: &mut BTreeMap<String, TraceabilityGraphNode>,
    node: TraceabilityGraphNode,
) {
    nodes.entry(node.id.clone()).or_insert(node);
}

fn upsert_graph_edge(
    edges: &mut BTreeMap<String, TraceabilityGraphEdge>,
    edge: TraceabilityGraphEdge,
) {
    let key = format!("{}|{}|{}", edge.from, edge.relationship, edge.to);
    edges.entry(key).or_insert(edge);
}

fn ensure_service_graph_node(
    nodes: &mut BTreeMap<String, TraceabilityGraphNode>,
    service_key: &str,
) -> String {
    let node_id = traceability_graph_node_id("service", service_key);
    upsert_graph_node(
        nodes,
        TraceabilityGraphNode {
            id: node_id.clone(),
            kind: "service".to_string(),
            label: service_key.to_string(),
            summary: Some("Referenced service dependency".to_string()),
            status: Some("unknown".to_string()),
            metadata: json!({"service_key": service_key, "placeholder": true}),
        },
    );
    node_id
}

fn ensure_repository_graph_node(
    nodes: &mut BTreeMap<String, TraceabilityGraphNode>,
    repository_key: &str,
) -> String {
    let node_id = traceability_graph_node_id("repository", repository_key);
    upsert_graph_node(
        nodes,
        TraceabilityGraphNode {
            id: node_id.clone(),
            kind: "repository".to_string(),
            label: repository_key.to_string(),
            summary: Some("Referenced repository dependency".to_string()),
            status: Some("unknown".to_string()),
            metadata: json!({"repo_key": repository_key, "placeholder": true}),
        },
    );
    node_id
}

fn ensure_finding_graph_node(
    nodes: &mut BTreeMap<String, TraceabilityGraphNode>,
    finding_key: &str,
) -> String {
    let node_id = traceability_graph_node_id("finding", finding_key);
    upsert_graph_node(
        nodes,
        TraceabilityGraphNode {
            id: node_id.clone(),
            kind: "finding".to_string(),
            label: finding_key.to_string(),
            summary: Some("Referenced finding link".to_string()),
            status: Some("unknown".to_string()),
            metadata: json!({"finding_key": finding_key, "placeholder": true}),
        },
    );
    node_id
}

fn same_recovery_scope(candidate: &WorkExecution, failed: &WorkExecution) -> bool {
    if candidate.work_item_id == failed.work_item_id {
        return true;
    }
    match (
        candidate.target_service.as_deref(),
        failed.target_service.as_deref(),
    ) {
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

fn average(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        None
    } else {
        Some(values.iter().sum::<f64>() / values.len() as f64)
    }
}

fn median(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mid = values.len() / 2;
    if values.len() % 2 == 0 {
        Some((values[mid - 1] + values[mid]) / 2.0)
    } else {
        Some(values[mid])
    }
}

pub fn spawn_background_loops(service: ConductorService) {
    let discovery_interval =
        Duration::from_secs(service.config.discovery.refresh_interval_seconds.max(30));
    let planning_interval =
        Duration::from_secs(service.config.planning.refresh_interval_seconds.max(30));
    let approval_interval =
        Duration::from_secs(service.config.policy.ai_approval_interval_seconds.max(15));
    let execution_interval =
        Duration::from_secs(service.config.execution.refresh_interval_seconds.max(5));
    let self_test_interval =
        Duration::from_secs(service.config.self_test.refresh_interval_seconds.max(60));
    let refiner_sync_interval = Duration::from_secs(
        service
            .config
            .integrations
            .refiner
            .sync_interval_seconds
            .max(60),
    );
    let tracey_sync_interval = Duration::from_secs(
        service
            .config
            .integrations
            .tracey
            .sync_interval_seconds
            .max(60),
    );
    let atlassian_sync_interval = Duration::from_secs(
        service
            .config
            .integrations
            .atlassian
            .sync_interval_seconds
            .max(60),
    );
    let maintenance_interval =
        Duration::from_secs(service.config.storage.maintenance_interval_seconds.max(300));

    // Always run the read-only post-restart task at startup, even when automatic
    // workload/host mutation is disabled. Retry while discovery/dependencies recover.
    let restart_review = service.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(20)).await;
        loop {
            if let Err(error) = restart_review.review_recent_warm_restarts().await {
                tracing::warn!(error = %error, "post-warm-restart log review requires evidence reconciliation");
            }
            tokio::time::sleep(Duration::from_secs(
                restart_review
                    .config
                    .host_recovery
                    .restart_review_interval_seconds
                    .clamp(30, 3600),
            ))
            .await;
        }
    });

    if service.config.version_tracking.enabled {
        let tracking_service = service.clone();
        let tracking_interval =
            Duration::from_secs(service.config.version_tracking.interval_seconds.max(60));
        tokio::spawn(async move {
            // Discovery publishes the Prometheus and Continuum snapshots first.
            tokio::time::sleep(Duration::from_secs(45)).await;
            loop {
                if let Err(error) = tracking_service.run_version_tracking_cycle().await {
                    tracing::warn!(error = %error, "version tracking cycle failed");
                }
                tokio::time::sleep(tracking_interval).await;
            }
        });
    }

    if service.config.recovery.enabled {
        let recovery_service = service.clone();
        let recovery_interval =
            Duration::from_secs(service.config.recovery.interval_seconds.max(15));
        tokio::spawn(async move {
            // Let initial service discovery populate the dependency graph before
            // the first recovery assessment.
            tokio::time::sleep(Duration::from_secs(20)).await;
            loop {
                if let Err(error) = recovery_service.run_recovery_cycle().await {
                    tracing::warn!(error = %error, "structured recovery cycle failed");
                }
                tokio::time::sleep(recovery_interval).await;
            }
        });
    }

    if service.config.host_recovery.enabled {
        let recovery_service = service.clone();
        let recovery_interval = Duration::from_secs(
            recovery_service
                .config
                .host_recovery
                .interval_seconds
                .clamp(15, 3_600),
        );
        tokio::spawn(async move {
            // Allow discovery to publish the service and dependency snapshots
            // used by the host-specific live probes.
            tokio::time::sleep(Duration::from_secs(30)).await;
            let mut interval = tokio::time::interval(recovery_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                if let Err(error) = recovery_service.run_host_recovery_cycle().await {
                    tracing::error!(error = %error, "automatic host-recovery cycle failed");
                    let mut event = ConductorEvent::new(
                        "host_recovery.cycle_failed",
                        "Automatic host-recovery assessment failed; no BMC action was submitted.",
                        json!({"error": error.to_string()}),
                    );
                    event.status = Some("failure".to_string());
                    recovery_service.publish_event(event);
                }
            }
        });
    }

    if service.config.maintenance.enabled {
        let maintenance_service = service.clone();
        let interval = Duration::from_secs(
            maintenance_service
                .config
                .maintenance
                .interval_seconds
                .clamp(15, 3_600),
        );
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(35)).await;
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                if let Err(error) = maintenance_service.run_maintenance_planning_cycle().await {
                    tracing::warn!(error = %error, "shared-chassis maintenance planning failed");
                    let mut event = ConductorEvent::new(
                        "maintenance.window.cycle_failed",
                        "Shared-chassis maintenance planning failed; no service or hardware action was submitted.",
                        json!({"error": error.to_string()}),
                    );
                    event.status = Some("failure".to_string());
                    maintenance_service.publish_event(event);
                }
            }
        });
    }

    // One scheduler owns discovery, planning, and approval so those control
    // plane stages cannot race. Execution has its own loop below: Refiner jobs
    // can take many minutes, and must not hold up discovery, planning, or
    // approval, or have those shorter cycles continually postpone dispatch.
    let control_service = service.clone();
    tokio::spawn(async move {
        let mut next_discovery = Instant::now();
        let mut next_planning = Instant::now();
        let mut next_approval = Instant::now();
        let mut discovery_available = false;
        loop {
            let now = Instant::now();
            if now >= next_discovery {
                discovery_available = match control_service.run_discovery_cycle().await {
                    Ok(_) => true,
                    Err(error) => {
                        tracing::warn!(error = %error, "discovery cycle failed");
                        let mut event = ConductorEvent::new(
                            "discovery.failed",
                            format!("discovery cycle failed: {}", error),
                            json!({"error": error.to_string()}),
                        );
                        event.status = Some("failure".to_string());
                        control_service.publish_event(event);
                        false
                    }
                };
                next_discovery = now + discovery_interval;
                // A successful discovery should be planned immediately instead
                // of waiting for a second independent timer tick.
                if discovery_available {
                    next_planning = now;
                }
            }
            if discovery_available && Instant::now() >= next_planning {
                if let Err(error) = control_service.run_planning_cycle().await {
                    tracing::warn!(error = %error, "planning cycle failed");
                    let mut event = ConductorEvent::new(
                        "planning.failed",
                        format!("planning cycle failed: {}", error),
                        json!({"error": error.to_string()}),
                    );
                    event.status = Some("failure".to_string());
                    control_service.publish_event(event);
                }
                next_planning = Instant::now() + planning_interval;
            }
            if Instant::now() >= next_approval {
                if let Err(error) = control_service.run_ai_approval_cycle().await {
                    tracing::warn!(error = %error, "approval cycle failed");
                    let mut event = ConductorEvent::new(
                        "approval.cycle.failed",
                        format!("approval cycle failed: {}", error),
                        json!({"error": error.to_string()}),
                    );
                    event.status = Some("failure".to_string());
                    control_service.publish_event(event);
                }
                next_approval = Instant::now() + approval_interval;
            }

            let next = [next_discovery, next_planning, next_approval]
                .into_iter()
                .min()
                .unwrap_or_else(Instant::now);
            let wait = next.saturating_duration_since(Instant::now());
            tokio::time::sleep(wait.min(Duration::from_secs(5))).await;
        }
    });

    let execution_service = service.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(execution_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            if let Err(error) = execution_service.run_execution_cycle().await {
                tracing::warn!(error = %error, "execution cycle failed");
            }
        }
    });

    let maintenance_service = service.clone();
    tokio::spawn(async move {
        // Start promptly so an already oversized database begins to converge,
        // then keep the retention boundary current.
        let mut interval = tokio::time::interval(maintenance_interval);
        loop {
            if let Err(error) = maintenance_service.run_history_maintenance().await {
                tracing::warn!(error = %error, "history maintenance failed");
            }
            interval.tick().await;
        }
    });

    if service.config.self_test.enabled {
        let self_test_service = service.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            if let Err(error) = self_test_service.run_self_test_cycle().await {
                tracing::warn!(error = %error, "initial self-test cycle failed");
                let mut event = ConductorEvent::new(
                    "self_test.failed",
                    format!("initial self-test cycle failed: {}", error),
                    json!({"error": error.to_string()}),
                );
                event.status = Some("failure".to_string());
                self_test_service.publish_event(event);
            }
            let mut ticker = tokio::time::interval(self_test_interval);
            loop {
                ticker.tick().await;
                if let Err(error) = self_test_service.run_self_test_cycle().await {
                    tracing::warn!(error = %error, "self-test cycle failed");
                    let mut event = ConductorEvent::new(
                        "self_test.failed",
                        format!("self-test cycle failed: {}", error),
                        json!({"error": error.to_string()}),
                    );
                    event.status = Some("failure".to_string());
                    self_test_service.publish_event(event);
                }
            }
        });
    }

    if atlassian_sync_is_configured(service.config.as_ref())
        && service.config.integrations.atlassian.sync_interval_seconds > 0
    {
        let atlassian_service = service.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(20)).await;
            if let Err(error) = atlassian_service
                .sync_all_links(TraceabilitySyncRequest {
                    systems: vec!["jira".to_string(), "confluence".to_string()],
                })
                .await
            {
                tracing::warn!(error = %error, "initial atlassian sync failed");
                let mut event = ConductorEvent::new(
                    "traceability.sync.failed",
                    format!("initial atlassian sync failed: {}", error),
                    json!({"error": error.to_string(), "systems": ["jira", "confluence"]}),
                );
                event.status = Some("failure".to_string());
                atlassian_service.publish_event(event);
            }
            let mut ticker = tokio::time::interval(atlassian_sync_interval);
            loop {
                ticker.tick().await;
                if let Err(error) = atlassian_service
                    .sync_all_links(TraceabilitySyncRequest {
                        systems: vec!["jira".to_string(), "confluence".to_string()],
                    })
                    .await
                {
                    tracing::warn!(error = %error, "atlassian sync failed");
                    let mut event = ConductorEvent::new(
                        "traceability.sync.failed",
                        format!("atlassian sync failed: {}", error),
                        json!({"error": error.to_string(), "systems": ["jira", "confluence"]}),
                    );
                    event.status = Some("failure".to_string());
                    atlassian_service.publish_event(event);
                }
            }
        });
    }

    if refiner_sync_is_enabled(service.config.as_ref()) {
        let refiner_service = service.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(15)).await;
            if let Err(error) = refiner_service
                .sync_all_links(TraceabilitySyncRequest {
                    systems: vec!["refiner".to_string()],
                })
                .await
            {
                tracing::warn!(error = %error, "initial refiner sync failed");
                let mut event = ConductorEvent::new(
                    "traceability.sync.failed",
                    format!("initial refiner sync failed: {}", error),
                    json!({"error": error.to_string(), "systems": ["refiner"]}),
                );
                event.status = Some("failure".to_string());
                refiner_service.publish_event(event);
            }
            let mut ticker = tokio::time::interval(refiner_sync_interval);
            loop {
                ticker.tick().await;
                if let Err(error) = refiner_service
                    .sync_all_links(TraceabilitySyncRequest {
                        systems: vec!["refiner".to_string()],
                    })
                    .await
                {
                    tracing::warn!(error = %error, "refiner sync failed");
                    let mut event = ConductorEvent::new(
                        "traceability.sync.failed",
                        format!("refiner sync failed: {}", error),
                        json!({"error": error.to_string(), "systems": ["refiner"]}),
                    );
                    event.status = Some("failure".to_string());
                    refiner_service.publish_event(event);
                }
            }
        });
    }

    if tracey_sync_is_enabled(service.config.as_ref()) {
        let tracey_service = service.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(25)).await;
            if let Err(error) = tracey_service
                .sync_all_links(TraceabilitySyncRequest {
                    systems: vec!["tracey".to_string()],
                })
                .await
            {
                tracing::warn!(error = %error, "initial tracey sync failed");
                let mut event = ConductorEvent::new(
                    "traceability.sync.failed",
                    format!("initial tracey sync failed: {}", error),
                    json!({"error": error.to_string(), "systems": ["tracey"]}),
                );
                event.status = Some("failure".to_string());
                tracey_service.publish_event(event);
            }
            let mut ticker = tokio::time::interval(tracey_sync_interval);
            loop {
                ticker.tick().await;
                if let Err(error) = tracey_service
                    .sync_all_links(TraceabilitySyncRequest {
                        systems: vec!["tracey".to_string()],
                    })
                    .await
                {
                    tracing::warn!(error = %error, "tracey sync failed");
                    let mut event = ConductorEvent::new(
                        "traceability.sync.failed",
                        format!("tracey sync failed: {}", error),
                        json!({"error": error.to_string(), "systems": ["tracey"]}),
                    );
                    event.status = Some("failure".to_string());
                    tracey_service.publish_event(event);
                }
            }
        });
    }
}

fn traceability_finding(work_item: &WorkItem, findings: &[FindingRecord]) -> Option<FindingRecord> {
    let finding_id = work_item
        .plan
        .get("finding_id")
        .and_then(|value| value.as_str())
        .and_then(|value| Uuid::parse_str(value).ok());
    let finding_key = work_item
        .plan
        .get("finding_key")
        .and_then(|value| value.as_str());

    findings
        .iter()
        .find(|finding| {
            finding_id.is_some_and(|id| finding.id == id)
                || finding_key.is_some_and(|key| finding.finding_key == key)
        })
        .cloned()
}

fn traceability_service(
    work_item: &WorkItem,
    services: &[ServiceSnapshot],
) -> Option<ServiceSnapshot> {
    work_item
        .target_service
        .as_deref()
        .and_then(|target| {
            services
                .iter()
                .find(|service| service.service_key == target)
        })
        .cloned()
}

fn traceability_repository(
    finding: &Option<FindingRecord>,
    service: Option<&ServiceSnapshot>,
    repositories: &[RepositorySnapshot],
) -> Option<RepositorySnapshot> {
    if let Some(repository_key) = finding
        .as_ref()
        .and_then(|finding| finding.target_repository.as_deref())
    {
        if let Some(repository) = repositories
            .iter()
            .find(|repository| repository.repo_key == repository_key)
        {
            return Some(repository.clone());
        }
    }

    let Some(service) = service else {
        return None;
    };

    if let Some(repo_path) = service.repo_path.as_deref() {
        if let Some(repository) = repositories
            .iter()
            .find(|repository| repository.local_path.as_deref() == Some(repo_path))
        {
            return Some(repository.clone());
        }
    }

    repositories
        .iter()
        .find(|repository| repository.linked_services.contains(&service.service_key))
        .cloned()
}

fn traceability_independent_validation(execution: &WorkExecution) -> Option<serde_json::Value> {
    execution
        .verification
        .get("independent_validation")
        .cloned()
        .or_else(|| {
            execution
                .latest_payload
                .get("independent_validation")
                .cloned()
        })
}

fn execution_sort_key(execution: &WorkExecution) -> chrono::DateTime<chrono::Utc> {
    execution.finished_at.unwrap_or(execution.updated_at)
}

fn resolve_finding_key(
    request_finding_key: Option<String>,
    traceability: &WorkItemTraceability,
) -> Option<String> {
    request_finding_key
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .or_else(|| {
            traceability
                .finding
                .as_ref()
                .map(|finding| finding.finding_key.clone())
        })
        .or_else(|| {
            traceability
                .work_item
                .plan
                .get("finding_key")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
}

fn jira_reference_type(issue_type: &str) -> String {
    let issue_type = issue_type.trim();
    if issue_type.eq_ignore_ascii_case("bug") {
        "bug".to_string()
    } else if issue_type.eq_ignore_ascii_case("epic") {
        "epic".to_string()
    } else if issue_type.eq_ignore_ascii_case("story") {
        "story".to_string()
    } else {
        "task".to_string()
    }
}

fn build_jira_labels(
    traceability: &WorkItemTraceability,
    extra_labels: Vec<String>,
) -> Vec<String> {
    let mut labels = vec![
        "conductor".to_string(),
        work_item_label(&traceability.work_item),
        format!(
            "stage-{}",
            sanitize_external_label(traceability.work_item.delivery_stage.as_str())
        ),
    ];
    if let Some(service) = traceability.work_item.target_service.as_deref() {
        labels.push(format!("service-{}", sanitize_external_label(service)));
    }
    if let Some(finding) = traceability.finding.as_ref() {
        labels.push(format!(
            "finding-{}",
            sanitize_external_label(&finding.finding_key)
        ));
        labels.push(format!(
            "severity-{}",
            sanitize_external_label(finding.severity.as_str())
        ));
    }
    labels.extend(
        extra_labels
            .into_iter()
            .map(|value| sanitize_external_label(&value)),
    );
    unique_strings(
        labels
            .into_iter()
            .filter(|value| !value.is_empty())
            .collect(),
    )
}

fn build_confluence_labels(
    traceability: &WorkItemTraceability,
    extra_labels: Vec<String>,
) -> Vec<String> {
    build_jira_labels(traceability, extra_labels)
}

fn work_item_label(item: &WorkItem) -> String {
    sanitize_external_label(&format!("conductor-work-item-{}", item.id))
}

fn sanitize_external_label(value: &str) -> String {
    let mut label = value
        .trim()
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect::<String>();
    while label.contains("--") {
        label = label.replace("--", "-");
    }
    label.trim_matches('-').chars().take(80).collect()
}

fn escape_jql_literal(value: &str) -> String {
    value.trim().replace('"', "\\\"")
}

fn jira_issue_summary(traceability: &WorkItemTraceability) -> String {
    let prefix = traceability
        .finding
        .as_ref()
        .map(|finding| finding.category.as_str())
        .unwrap_or("improvement");
    format!(
        "[{}] {}",
        prefix.trim(),
        traceability.work_item.title.trim()
    )
}

fn jira_issue_description(
    traceability: &WorkItemTraceability,
    public_base_url: Option<&str>,
) -> String {
    let mut lines = vec![
        format!("Work item: {}", traceability.work_item.title.trim()),
        format!("Summary: {}", traceability.work_item.summary.trim()),
        format!(
            "Delivery stage: {}",
            traceability.work_item.delivery_stage.as_str()
        ),
        format!(
            "Rollout strategy: {}",
            traceability.work_item.rollout_strategy.as_str()
        ),
        format!("Priority: {}", traceability.work_item.priority),
        format!("Progress: {}%", traceability.work_item.progress_pct),
    ];
    if let Some(service) = traceability.work_item.target_service.as_deref() {
        lines.push(format!("Target service: {}", service));
    }
    if let Some(finding) = traceability.finding.as_ref() {
        lines.push(String::new());
        lines.push(format!("Finding: {}", finding.title.trim()));
        lines.push(format!("Finding key: {}", finding.finding_key.trim()));
        lines.push(format!("Severity: {}", finding.severity.as_str()));
        lines.push(format!("Category: {}", finding.category.trim()));
        lines.push(format!("Finding summary: {}", finding.summary.trim()));
    }
    if !traceability.evidence.is_empty() {
        lines.push(String::new());
        lines.push("Evidence:".to_string());
        for evidence in traceability.evidence.iter().take(6) {
            lines.push(format!(
                "- [{}:{}] {}",
                evidence.source_kind, evidence.evidence_type, evidence.summary
            ));
        }
    }
    if !traceability.executions.is_empty() {
        lines.push(String::new());
        lines.push("Recent executions:".to_string());
        for execution in traceability.executions.iter().take(3) {
            lines.push(format!(
                "- {} {} {}",
                execution.delivery_stage.as_str(),
                execution.rollout_strategy.as_str(),
                execution.status.as_str()
            ));
        }
    }
    if let Some(summary) = traceability
        .independent_validation
        .get("summary")
        .and_then(Value::as_str)
    {
        lines.push(String::new());
        lines.push(format!("Independent validation: {}", summary.trim()));
    }
    if let Some(url) = public_base_url
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        lines.push(String::new());
        lines.push(format!(
            "Conductor traceability: {}/api/v1/work-items/{}/traceability",
            url.trim_end_matches('/'),
            traceability.work_item.id
        ));
    }
    lines.join("\n")
}

fn confluence_page_title(traceability: &WorkItemTraceability) -> String {
    format!(
        "Conductor Work Item {} {}",
        traceability.work_item.id,
        traceability.work_item.title.trim()
    )
}

fn confluence_page_body(
    traceability: &WorkItemTraceability,
    public_base_url: Option<&str>,
) -> String {
    let mut html = String::new();
    html.push_str("<h1>Conductor Work Item</h1>");
    html.push_str("<table><tbody>");
    append_table_row(&mut html, "Work item", &traceability.work_item.title);
    append_table_row(&mut html, "Summary", &traceability.work_item.summary);
    append_table_row(
        &mut html,
        "Delivery stage",
        traceability.work_item.delivery_stage.as_str(),
    );
    append_table_row(
        &mut html,
        "Rollout strategy",
        traceability.work_item.rollout_strategy.as_str(),
    );
    append_table_row(&mut html, "Status", traceability.work_item.status.as_str());
    append_table_row(
        &mut html,
        "Progress",
        &format!("{}%", traceability.work_item.progress_pct),
    );
    if let Some(service) = traceability.work_item.target_service.as_deref() {
        append_table_row(&mut html, "Target service", service);
    }
    html.push_str("</tbody></table>");

    if let Some(finding) = traceability.finding.as_ref() {
        html.push_str("<h2>Finding</h2><table><tbody>");
        append_table_row(&mut html, "Title", &finding.title);
        append_table_row(&mut html, "Key", &finding.finding_key);
        append_table_row(&mut html, "Severity", finding.severity.as_str());
        append_table_row(&mut html, "Category", &finding.category);
        append_table_row(&mut html, "Summary", &finding.summary);
        html.push_str("</tbody></table>");
    }

    if !traceability.evidence.is_empty() {
        html.push_str("<h2>Evidence</h2><ul>");
        for evidence in traceability.evidence.iter().take(10) {
            html.push_str("<li>");
            html.push_str(&escape_html(&format!(
                "[{}:{}] {}",
                evidence.source_kind, evidence.evidence_type, evidence.summary
            )));
            html.push_str("</li>");
        }
        html.push_str("</ul>");
    }

    if !traceability.executions.is_empty() {
        html.push_str("<h2>Executions</h2><ul>");
        for execution in traceability.executions.iter().take(10) {
            html.push_str("<li>");
            html.push_str(&escape_html(&format!(
                "{} / {} / {}",
                execution.delivery_stage.as_str(),
                execution.rollout_strategy.as_str(),
                execution.status.as_str()
            )));
            html.push_str("</li>");
        }
        html.push_str("</ul>");
    }

    if !traceability.links.is_empty() {
        html.push_str("<h2>Existing Links</h2><ul>");
        for link in &traceability.links {
            html.push_str("<li>");
            html.push_str(&escape_html(&format!(
                "{} {} {}",
                link.system, link.reference_type, link.reference_key
            )));
            html.push_str("</li>");
        }
        html.push_str("</ul>");
    }

    if !traceability.independent_validation.is_null()
        && traceability.independent_validation != json!({})
    {
        html.push_str("<h2>Independent Validation</h2><pre>");
        html.push_str(&escape_html(
            &serde_json::to_string_pretty(&traceability.independent_validation)
                .unwrap_or_else(|_| "{}".to_string()),
        ));
        html.push_str("</pre>");
    }

    if let Some(url) = public_base_url
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        html.push_str("<h2>Conductor Links</h2><ul>");
        html.push_str("<li>");
        html.push_str(&escape_html(&format!(
            "{}/dashboard",
            url.trim_end_matches('/')
        )));
        html.push_str("</li><li>");
        html.push_str(&escape_html(&format!(
            "{}/api/v1/work-items/{}/traceability",
            url.trim_end_matches('/'),
            traceability.work_item.id
        )));
        html.push_str("</li></ul>");
    }

    html
}

fn append_table_row(html: &mut String, label: &str, value: &str) {
    html.push_str("<tr><th>");
    html.push_str(&escape_html(label));
    html.push_str("</th><td>");
    html.push_str(&escape_html(value));
    html.push_str("</td></tr>");
}

fn escape_html(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn normalize_requested_systems(values: Vec<String>) -> Vec<String> {
    unique_strings(
        values
            .into_iter()
            .map(|value| value.trim().to_ascii_lowercase())
            .filter(|value| !value.is_empty())
            .collect(),
    )
}

fn link_metadata(existing: &Value, overlay: Value) -> Value {
    let mut metadata = existing.as_object().cloned().unwrap_or_default();
    metadata.remove("last_sync_error");
    metadata.remove("last_sync_error_at");
    if let Some(overlay) = overlay.as_object() {
        for (key, value) in overlay {
            metadata.insert(key.clone(), value.clone());
        }
    }
    Value::Object(metadata)
}

fn sync_error_metadata(existing: &Value, error: &str) -> Value {
    let mut metadata = existing.as_object().cloned().unwrap_or_default();
    metadata.insert(
        "last_sync_error".to_string(),
        Value::String(error.trim().to_string()),
    );
    metadata.insert(
        "last_sync_error_at".to_string(),
        Value::String(now_utc().to_rfc3339()),
    );
    Value::Object(metadata)
}

fn build_refiner_traceability_requests(
    client: Option<&RefinerClient>,
    work_item: &WorkItem,
    execution: &WorkExecution,
    job_detail: Option<&Value>,
    requirements_progress: Option<&Value>,
    requirements_summary: Option<&Value>,
    workspace_payload: Option<&Value>,
    sync_error: Option<&str>,
) -> Vec<NewTraceabilityLink> {
    let Some(job_id) = execution.refiner_job_id.as_deref() else {
        return Vec::new();
    };

    let project_name = json_string_at_opt(job_detail, &["project_name"])
        .or_else(|| json_string_at(&execution.request_payload, &["project_name"]))
        .unwrap_or_else(|| format!("Refiner job {}", job_id));
    let workflow = json_string_at_opt(job_detail, &["workflow"])
        .or_else(|| json_string_at(&execution.request_payload, &["workflow"]))
        .unwrap_or_else(|| "project_solver".to_string());
    let job_status = json_string_at_opt(job_detail, &["status"])
        .unwrap_or_else(|| execution.status.as_str().to_string());
    let progress = json_value_at_opt(job_detail, &["progress"])
        .cloned()
        .unwrap_or_else(|| {
            json!(
                if matches!(execution.status, crate::models::ExecutionStatus::Success) {
                    100
                } else {
                    0
                }
            )
        });
    let delivery_stage = execution
        .request_payload
        .get("delivery_stage")
        .and_then(Value::as_str)
        .unwrap_or(execution.delivery_stage.as_str());
    let rollout_strategy = execution
        .request_payload
        .get("rollout_strategy")
        .and_then(Value::as_str)
        .unwrap_or(execution.rollout_strategy.as_str());
    let validated_stages = execution
        .request_payload
        .get("validated_stages")
        .cloned()
        .unwrap_or_else(|| {
            json!(
                work_item
                    .validated_stages
                    .iter()
                    .map(|stage| stage.as_str())
                    .collect::<Vec<_>>()
            )
        });
    let canary_percentage = execution
        .request_payload
        .get("rollout")
        .and_then(|value| value.get("canary_percentage"))
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let project_root = json_string_at_opt(job_detail, &["payload", "project_root"])
        .or_else(|| json_string_at(&execution.request_payload, &["project_root"]));
    let repo_url = json_string_at_opt(job_detail, &["payload", "repo_url"])
        .or_else(|| json_string_at(&execution.request_payload, &["repo_url"]));
    let repo_branch = json_string_at_opt(job_detail, &["payload", "repo_branch"])
        .or_else(|| json_string_at(&execution.request_payload, &["repo_branch"]));
    let work_branch = json_string_at_opt(job_detail, &["payload", "work_branch"])
        .or_else(|| json_string_at(&execution.request_payload, &["work_branch"]));
    let output_paths = json_value_at_opt(job_detail, &["output_paths"])
        .cloned()
        .unwrap_or_else(|| json!({}));
    let primary_output = output_paths
        .get("primary")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let repo_info = json_value_at_opt(job_detail, &["repo_info"])
        .cloned()
        .unwrap_or_else(|| json!({}));
    let workspace_env = workspace_payload
        .and_then(|value| value.get("workspace"))
        .cloned()
        .or_else(|| json_value_at_opt(job_detail, &["workspace_env"]).cloned())
        .unwrap_or_else(|| json!({}));
    let workspace_status = json_string_at(&workspace_env, &["status"]).or_else(|| {
        if project_root.is_some() || repo_info.get("workspace").and_then(Value::as_str).is_some() {
            Some("available".to_string())
        } else {
            None
        }
    });
    let workspace_url = json_string_at(&workspace_env, &["ide_url"])
        .or_else(|| client.map(|value| value.workspace_url(job_id)));
    let requirements_status = json_string_at_opt(requirements_progress, &["status"])
        .unwrap_or_else(|| {
            if requirements_summary
                .and_then(|value| value.get("total"))
                .and_then(Value::as_u64)
                .unwrap_or_default()
                > 0
            {
                "ready".to_string()
            } else {
                "pending".to_string()
            }
        });
    let finding_key = work_item_finding_key(work_item);
    let stages = compact_refiner_stages(job_detail.and_then(|value| value.get("stages")));
    let requirements_progress_summary = compact_requirements_progress(requirements_progress);
    let requirements_summary_compact = compact_requirements_summary(requirements_summary);
    let job_url = client.map(|value| value.job_url(job_id));
    let requirements_url = client.map(|value| value.requirements_summary_url(job_id));
    let rollout_status = derive_refiner_rollout_status(&job_status, execution);

    let job_metadata = json!({
        "source": "refiner_job",
        "job_id": job_id,
        "workflow": workflow,
        "progress": progress,
        "project_root": project_root,
        "repo_url": repo_url,
        "repo_branch": repo_branch,
        "work_branch": work_branch,
        "delivery_stage": delivery_stage,
        "rollout_strategy": rollout_strategy,
        "validated_stages": validated_stages,
        "stages": stages,
        "output_paths": output_paths,
        "repo_info": compact_refiner_repo_info(&repo_info),
        "workspace": compact_refiner_workspace(&workspace_env),
        "live_detail": job_detail.is_some(),
    });
    let build_metadata = json!({
        "source": "refiner_build",
        "job_id": job_id,
        "workflow": workflow,
        "project_name": project_name,
        "primary_output": primary_output,
        "output_paths": output_paths,
        "stages": stages,
        "execution_status": execution.status.as_str(),
        "delivery_stage": delivery_stage,
        "rollout_strategy": rollout_strategy,
    });
    let requirements_metadata = json!({
        "source": "refiner_requirements",
        "job_id": job_id,
        "workflow": workflow,
        "delivery_stage": delivery_stage,
        "rollout_strategy": rollout_strategy,
        "progress": requirements_progress_summary,
        "summary": requirements_summary_compact,
    });
    let workspace_metadata = json!({
        "source": "refiner_workspace",
        "job_id": job_id,
        "project_root": project_root,
        "repo_url": repo_url,
        "repo_branch": repo_branch,
        "work_branch": work_branch,
        "repo_info": compact_refiner_repo_info(&repo_info),
        "workspace": compact_refiner_workspace(&workspace_env),
    });
    let rollout_metadata = json!({
        "source": "refiner_rollout",
        "job_id": job_id,
        "delivery_stage": delivery_stage,
        "rollout_strategy": rollout_strategy,
        "canary_percentage": canary_percentage,
        "validated_stages": validated_stages,
        "job_status": job_status,
        "execution_status": execution.status.as_str(),
        "verification_passed": execution.verification.get("passed").and_then(Value::as_bool),
        "stages": stages,
    });

    let apply_error = |metadata: Value| {
        if let Some(error) = sync_error {
            sync_error_metadata(&metadata, error)
        } else {
            metadata
        }
    };

    vec![
        NewTraceabilityLink {
            execution_id: Some(execution.id),
            finding_key: finding_key.clone(),
            system: "refiner".to_string(),
            reference_type: "job".to_string(),
            reference_key: job_id.to_string(),
            title: Some(project_name.clone()),
            status: Some(job_status.clone()),
            url: job_url.clone(),
            metadata: apply_error(job_metadata),
        },
        NewTraceabilityLink {
            execution_id: Some(execution.id),
            finding_key: finding_key.clone(),
            system: "refiner".to_string(),
            reference_type: "build".to_string(),
            reference_key: job_id.to_string(),
            title: Some(format!("Refiner build {}", project_name)),
            status: Some(job_status.clone()),
            url: job_url.clone(),
            metadata: apply_error(build_metadata),
        },
        NewTraceabilityLink {
            execution_id: Some(execution.id),
            finding_key: finding_key.clone(),
            system: "refiner".to_string(),
            reference_type: "requirements".to_string(),
            reference_key: job_id.to_string(),
            title: Some(format!("Requirements for {}", project_name)),
            status: Some(requirements_status),
            url: requirements_url,
            metadata: apply_error(requirements_metadata),
        },
        NewTraceabilityLink {
            execution_id: Some(execution.id),
            finding_key: finding_key.clone(),
            system: "refiner".to_string(),
            reference_type: "workspace".to_string(),
            reference_key: job_id.to_string(),
            title: Some(format!("Workspace for {}", project_name)),
            status: workspace_status,
            url: workspace_url,
            metadata: apply_error(workspace_metadata),
        },
        NewTraceabilityLink {
            execution_id: Some(execution.id),
            finding_key,
            system: "refiner".to_string(),
            reference_type: "rollout".to_string(),
            reference_key: job_id.to_string(),
            title: Some(format!("{} rollout for {}", rollout_strategy, project_name)),
            status: Some(rollout_status),
            url: job_url,
            metadata: apply_error(rollout_metadata),
        },
    ]
}

#[derive(Clone, Debug, Default)]
struct TraceyContinuumSnapshot {
    source_kind: String,
    base_url: Option<String>,
    health: Option<Value>,
    agents: Option<Value>,
    fleet: Option<Value>,
    analytics: Option<Value>,
    assessment: Option<Value>,
}

impl TraceyContinuumSnapshot {
    fn from_probe(service: Option<&ServiceSnapshot>) -> Self {
        Self {
            source_kind: "probe_snapshot".to_string(),
            base_url: service
                .and_then(|item| item.probe.get("endpoint").and_then(Value::as_str))
                .map(ToString::to_string)
                .or_else(|| service.and_then(|item| item.public_url.clone()))
                .or_else(|| service.and_then(|item| item.internal_url.clone())),
            health: service.and_then(continuum_health_from_probe),
            agents: service.and_then(continuum_tracey_agents_from_probe),
            fleet: service.and_then(continuum_tracey_fleet_from_probe),
            analytics: service.and_then(continuum_tracey_analytics_from_probe),
            assessment: service.and_then(continuum_tracey_assessment_from_probe),
        }
    }

    fn has_data(&self) -> bool {
        self.health.is_some()
            || self.agents.is_some()
            || self.fleet.is_some()
            || self.analytics.is_some()
            || self.assessment.is_some()
    }

    fn fleet_url(&self) -> Option<String> {
        self.base_url
            .as_ref()
            .map(|value| format!("{}/tracey/fleet", value.trim_end_matches('/')))
    }

    fn analytics_url(&self) -> Option<String> {
        self.base_url.as_ref().map(|value| {
            format!(
                "{}/tracey/analytics?window_seconds=7200&bucket_seconds=120&log_limit=25",
                value.trim_end_matches('/')
            )
        })
    }

    fn assessment_url(&self) -> Option<String> {
        self.base_url
            .as_ref()
            .map(|value| format!("{}/tracey/assessment/fleet", value.trim_end_matches('/')))
    }

    fn agent_analysis_url(&self, agent_id: &str) -> Option<String> {
        self.base_url.as_ref().map(|value| {
            format!(
                "{}/tracey/agents/{}/analysis",
                value.trim_end_matches('/'),
                agent_id.trim()
            )
        })
    }

    fn agent_deepdive_url(&self, agent_id: &str) -> Option<String> {
        self.base_url.as_ref().map(|value| {
            format!(
                "{}/tracey/agents/{}/deepdive",
                value.trim_end_matches('/'),
                agent_id.trim()
            )
        })
    }
}

fn build_tracey_traceability_requests(
    client: Option<&TraceyClient>,
    continuum_client: Option<&ContinuumClient>,
    continuum_snapshot: &TraceyContinuumSnapshot,
    runtime_source_kind: &str,
    work_item: &WorkItem,
    execution: &WorkExecution,
    status: Option<&Value>,
    loader_status: Option<&Value>,
    tracey_service: Option<&ServiceSnapshot>,
) -> Vec<NewTraceabilityLink> {
    if status.is_none()
        && loader_status.is_none()
        && tracey_service.is_none()
        && !continuum_snapshot.has_data()
    {
        return Vec::new();
    }

    let finding_key = work_item_finding_key(work_item);
    let agents = continuum_snapshot.agents.as_ref();
    let fleet = continuum_snapshot.fleet.as_ref();
    let analytics = continuum_snapshot.analytics.as_ref();
    let assessment = continuum_snapshot.assessment.as_ref();
    let agent_id = json_string_at_opt(loader_status, &["agent_id"])
        .or_else(|| json_string_at_opt(status, &["agent_id"]))
        .or_else(|| first_tracey_agent_id(agents))
        .or_else(|| tracey_service.map(|service| service.display_name.clone()))
        .unwrap_or_else(|| "tracey".to_string());
    let version = json_string_at_opt(loader_status, &["version"])
        .or_else(|| json_string_at_opt(status, &["agent_version"]));
    let channel = json_string_at_opt(loader_status, &["channel"]);
    let pending_rollback = json_bool_at_opt(loader_status, &["pending_rollback"]).unwrap_or(false);
    let distributable = json_bool_at_opt(loader_status, &["distributable"]).unwrap_or(false);
    let rollback_previous_version =
        json_string_at_opt(loader_status, &["rollback_previous_version"]);
    let blocked_provider_count = json_value_at_opt(
        loader_status,
        &["loader_threats", "summary", "blocked_provider_count"],
    )
    .or_else(|| {
        json_value_at_opt(
            status,
            &["loader_threats", "summary", "blocked_provider_count"],
        )
    })
    .and_then(Value::as_u64)
    .unwrap_or_default();
    let blocked_artifact_count = json_value_at_opt(
        loader_status,
        &["loader_threats", "summary", "blocked_artifact_count"],
    )
    .or_else(|| {
        json_value_at_opt(
            status,
            &["loader_threats", "summary", "blocked_artifact_count"],
        )
    })
    .and_then(Value::as_u64)
    .unwrap_or_default();
    let highest_provider_risk = json_value_at_opt(
        loader_status,
        &["loader_threats", "summary", "highest_provider_risk"],
    )
    .or_else(|| {
        json_value_at_opt(
            status,
            &["loader_threats", "summary", "highest_provider_risk"],
        )
    })
    .and_then(Value::as_f64)
    .unwrap_or_default();
    let highest_artifact_risk = json_value_at_opt(
        loader_status,
        &["loader_threats", "summary", "highest_artifact_risk"],
    )
    .or_else(|| {
        json_value_at_opt(
            status,
            &["loader_threats", "summary", "highest_artifact_risk"],
        )
    })
    .and_then(Value::as_f64)
    .unwrap_or_default();
    let runtime_status = json_string_at_opt(status, &["status"])
        .or_else(|| {
            tracey_service.and_then(|service| {
                service
                    .probe
                    .get("health")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
            })
        })
        .unwrap_or_else(|| "observed".to_string());
    let posture = json_string_at_opt(status, &["posture"]);
    let rollout_status = if pending_rollback {
        "rollback_pending".to_string()
    } else if distributable {
        "distributable".to_string()
    } else if loader_status.is_some() {
        "restricted".to_string()
    } else {
        execution.status.as_str().to_string()
    };
    let loader_threat_status = if blocked_provider_count > 0 || blocked_artifact_count > 0 {
        Some("blocked".to_string())
    } else if highest_provider_risk >= 0.55 || highest_artifact_risk >= 0.55 {
        Some("warning".to_string())
    } else {
        None
    };
    let runtime_url = client.map(TraceyClient::status_url);
    let loader_url = client
        .map(TraceyClient::loader_status_url)
        .or_else(|| runtime_url.clone());
    let fleet_url = continuum_client
        .map(ContinuumClient::tracey_fleet_url)
        .or_else(|| continuum_snapshot.fleet_url());
    let analytics_url = continuum_client
        .map(|value| value.tracey_analytics_url(7200, 120, 25))
        .or_else(|| continuum_snapshot.analytics_url());
    let assessment_url = continuum_client
        .map(ContinuumClient::tracey_assessment_fleet_url)
        .or_else(|| continuum_snapshot.assessment_url());
    let continuum_source_kind = if continuum_snapshot.source_kind.trim().is_empty() {
        "probe_snapshot"
    } else {
        continuum_snapshot.source_kind.as_str()
    };
    let status_excerpt = compact_tracey_status(status, tracey_service, runtime_source_kind);
    let loader_excerpt = compact_tracey_loader(loader_status);
    let threat_excerpt = compact_tracey_loader_threat_summary(status, loader_status);
    let continuum_health_excerpt = compact_continuum_health(continuum_snapshot.health.as_ref());
    let agents_excerpt = compact_tracey_agents(agents);
    let fleet_excerpt = compact_tracey_fleet(fleet);
    let analytics_excerpt = compact_tracey_analytics(analytics);
    let assessment_excerpt = compact_tracey_assessment(assessment);
    let primary_agent_excerpt = compact_tracey_agent_entry(
        tracey_agent_entry(agents, &agent_id),
        tracey_assessment_entry(assessment, &agent_id),
    );
    let fleet_status = derive_tracey_fleet_status(fleet, agents, assessment);
    let deep_dive_active = json_bool_at_opt(status, &["tracey_guard", "summary", "deep_dive"])
        .unwrap_or(false)
        || json_bool_at_opt(loader_status, &["deep_dive"]).unwrap_or(false);

    let mut requests = Vec::new();

    if continuum_snapshot.has_data() {
        requests.push(NewTraceabilityLink {
            execution_id: Some(execution.id),
            finding_key: finding_key.clone(),
            system: "tracey".to_string(),
            reference_type: "fleet".to_string(),
            reference_key: "fleet:tracey".to_string(),
            title: Some("Tracey swarm fleet".to_string()),
            status: Some(fleet_status),
            url: fleet_url.clone(),
            metadata: json!({
                "continuum_source": continuum_source_kind,
                "continuum": continuum_health_excerpt,
                "fleet": fleet_excerpt,
                "agents": agents_excerpt,
                "analytics": analytics_excerpt,
                "assessment": assessment_excerpt,
                "delivery_stage": execution.delivery_stage.as_str(),
                "rollout_strategy": execution.rollout_strategy.as_str(),
                "analytics_url": analytics_url,
                "assessment_url": assessment_url,
            }),
        });
    }

    requests.extend([
        NewTraceabilityLink {
            execution_id: Some(execution.id),
            finding_key: finding_key.clone(),
            system: "tracey".to_string(),
            reference_type: "runtime".to_string(),
            reference_key: format!("runtime:{}", agent_id),
            title: Some(format!("Tracey runtime {}", agent_id)),
            status: Some(posture.clone().unwrap_or(runtime_status.clone())),
            url: runtime_url.clone(),
            metadata: json!({
                "source": runtime_source_kind,
                "continuum_source": continuum_source_kind,
                "status": status_excerpt,
                "loader": loader_excerpt,
                "fleet": fleet_excerpt,
                "agent": primary_agent_excerpt,
                "assessment": assessment_excerpt,
                "delivery_stage": execution.delivery_stage.as_str(),
                "rollout_strategy": execution.rollout_strategy.as_str(),
            }),
        },
        NewTraceabilityLink {
            execution_id: Some(execution.id),
            finding_key: finding_key.clone(),
            system: "tracey".to_string(),
            reference_type: "rollout".to_string(),
            reference_key: format!(
                "loader:{}",
                version.clone().unwrap_or_else(|| agent_id.clone())
            ),
            title: Some(format!(
                "Tracey rollout {}",
                version.clone().unwrap_or_else(|| agent_id.clone())
            )),
            status: Some(rollout_status),
            url: loader_url.clone(),
            metadata: json!({
                "source": runtime_source_kind,
                "continuum_source": continuum_source_kind,
                "version": version,
                "channel": channel,
                "pending_rollback": pending_rollback,
                "rollback_previous_version": rollback_previous_version,
                "distributable": distributable,
                "status": status_excerpt,
                "loader": loader_excerpt,
                "loader_threats": threat_excerpt,
                "fleet": fleet_excerpt,
                "delivery_stage": execution.delivery_stage.as_str(),
                "rollout_strategy": execution.rollout_strategy.as_str(),
            }),
        },
    ]);

    if let Some(status) = loader_threat_status {
        requests.push(NewTraceabilityLink {
            execution_id: Some(execution.id),
            finding_key: finding_key.clone(),
            system: "tracey".to_string(),
            reference_type: "loader_threat".to_string(),
            reference_key: format!("loader-threat:{}", agent_id),
            title: Some("Tracey loader threat state".to_string()),
            status: Some(status),
            url: loader_url.clone(),
            metadata: json!({
                "source": runtime_source_kind,
                "continuum_source": continuum_source_kind,
                "summary": threat_excerpt,
                "status": status_excerpt,
                "fleet": fleet_excerpt,
                "delivery_stage": execution.delivery_stage.as_str(),
                "rollout_strategy": execution.rollout_strategy.as_str(),
            }),
        });
    }

    if pending_rollback {
        requests.push(NewTraceabilityLink {
            execution_id: Some(execution.id),
            finding_key: finding_key.clone(),
            system: "tracey".to_string(),
            reference_type: "rollback".to_string(),
            reference_key: format!(
                "rollback:{}",
                rollback_previous_version
                    .clone()
                    .unwrap_or_else(|| version.clone().unwrap_or_else(|| agent_id.clone()))
            ),
            title: Some(
                rollback_previous_version
                    .as_ref()
                    .map(|value| format!("Tracey rollback pending to {}", value))
                    .unwrap_or_else(|| "Tracey rollback pending".to_string()),
            ),
            status: Some("pending".to_string()),
            url: loader_url.clone(),
            metadata: json!({
                "source": runtime_source_kind,
                "version": version,
                "rollback_previous_version": rollback_previous_version,
                "loader": loader_excerpt,
                "loader_threats": threat_excerpt,
                "status": status_excerpt,
            }),
        });
    }

    if pending_rollback || blocked_provider_count > 0 || blocked_artifact_count > 0 {
        requests.push(NewTraceabilityLink {
            execution_id: Some(execution.id),
            finding_key: finding_key.clone(),
            system: "tracey".to_string(),
            reference_type: "incident".to_string(),
            reference_key: if pending_rollback {
                format!(
                    "incident:rollback:{}",
                    rollback_previous_version
                        .clone()
                        .unwrap_or_else(|| version.clone().unwrap_or_else(|| agent_id.clone()))
                )
            } else {
                format!("incident:loader-threat:{}", agent_id)
            },
            title: Some(if pending_rollback {
                "Tracey rollback incident".to_string()
            } else {
                "Tracey loader threat incident".to_string()
            }),
            status: Some("open".to_string()),
            url: loader_url,
            metadata: json!({
                "source": runtime_source_kind,
                "continuum_source": continuum_source_kind,
                "pending_rollback": pending_rollback,
                "rollback_previous_version": rollback_previous_version,
                "summary": threat_excerpt,
                "status": status_excerpt,
                "loader": loader_excerpt,
                "delivery_stage": execution.delivery_stage.as_str(),
                "rollout_strategy": execution.rollout_strategy.as_str(),
            }),
        });
    }

    for agent_ref in relevant_tracey_agent_ids(agents, assessment, Some(agent_id.as_str())) {
        let agent = tracey_agent_entry(agents, &agent_ref);
        let assessment_entry = tracey_assessment_entry(assessment, &agent_ref);
        let agent_url = continuum_client
            .map(|value| value.tracey_agent_analysis_url(&agent_ref))
            .or_else(|| continuum_snapshot.agent_analysis_url(&agent_ref));
        let compromise_url = assessment_url.clone().or_else(|| agent_url.clone());
        let deepdive_url = continuum_client
            .map(|value| value.tracey_agent_deepdive_url(&agent_ref))
            .or_else(|| continuum_snapshot.agent_deepdive_url(&agent_ref))
            .or_else(|| agent_url.clone());
        let agent_excerpt = compact_tracey_agent_entry(agent, assessment_entry);
        let agent_status = derive_tracey_agent_status(agent, assessment_entry, &runtime_status);

        requests.push(NewTraceabilityLink {
            execution_id: Some(execution.id),
            finding_key: finding_key.clone(),
            system: "tracey".to_string(),
            reference_type: "agent".to_string(),
            reference_key: format!("agent:{}", agent_ref),
            title: Some(format!("Tracey agent {}", agent_ref)),
            status: Some(agent_status),
            url: agent_url.clone(),
            metadata: json!({
                "continuum_source": continuum_source_kind,
                "agent": agent_excerpt,
                "fleet": fleet_excerpt,
                "analytics": analytics_excerpt,
                "assessment": assessment_excerpt,
                "delivery_stage": execution.delivery_stage.as_str(),
                "rollout_strategy": execution.rollout_strategy.as_str(),
            }),
        });

        if tracey_agent_requires_attention(agent, assessment_entry) {
            requests.push(NewTraceabilityLink {
                execution_id: Some(execution.id),
                finding_key: finding_key.clone(),
                system: "tracey".to_string(),
                reference_type: "incident".to_string(),
                reference_key: format!("incident:agent:{}", agent_ref),
                title: Some(format!("Tracey swarm incident {}", agent_ref)),
                status: Some("open".to_string()),
                url: agent_url.clone(),
                metadata: json!({
                    "continuum_source": continuum_source_kind,
                    "agent": agent_excerpt,
                    "fleet": fleet_excerpt,
                    "assessment": compact_tracey_assessment_agent(assessment_entry),
                    "delivery_stage": execution.delivery_stage.as_str(),
                    "rollout_strategy": execution.rollout_strategy.as_str(),
                }),
            });
        }

        if tracey_assessment_is_compromised(assessment_entry) {
            requests.push(NewTraceabilityLink {
                execution_id: Some(execution.id),
                finding_key: finding_key.clone(),
                system: "tracey".to_string(),
                reference_type: "compromise".to_string(),
                reference_key: format!("compromise:{}", agent_ref),
                title: Some(format!("Tracey compromise posture {}", agent_ref)),
                status: Some(tracey_compromise_status(assessment_entry)),
                url: compromise_url,
                metadata: json!({
                    "continuum_source": continuum_source_kind,
                    "agent": agent_excerpt,
                    "assessment": compact_tracey_assessment_agent(assessment_entry),
                    "delivery_stage": execution.delivery_stage.as_str(),
                    "rollout_strategy": execution.rollout_strategy.as_str(),
                }),
            });
        }

        if (deep_dive_active && agent_ref == agent_id) || tracey_agent_deep_dive_active(agent) {
            requests.push(NewTraceabilityLink {
                execution_id: Some(execution.id),
                finding_key: finding_key.clone(),
                system: "tracey".to_string(),
                reference_type: "deepdive".to_string(),
                reference_key: format!("deepdive:{}", agent_ref),
                title: Some(format!("Tracey deep-dive {}", agent_ref)),
                status: Some("active".to_string()),
                url: deepdive_url,
                metadata: json!({
                    "source": runtime_source_kind,
                    "continuum_source": continuum_source_kind,
                    "agent": agent_excerpt,
                    "status": status_excerpt,
                    "loader": loader_excerpt,
                    "assessment": compact_tracey_assessment_agent(assessment_entry),
                }),
            });
        }
    }

    requests
}

fn compact_refiner_workspace(value: &Value) -> Value {
    json!({
        "provider": value.get("provider"),
        "status": value.get("status"),
        "vm_id": value.get("vm_id"),
        "ide_url": value.get("ide_url"),
        "preview_url": value.get("preview_url"),
        "details": value.get("details"),
        "requested_at": value.get("requested_at"),
        "updated_at": value.get("updated_at"),
    })
}

fn compact_refiner_repo_info(value: &Value) -> Value {
    json!({
        "workspace": value.get("workspace"),
        "branch": value.get("branch"),
        "owner": value.get("owner"),
        "repo": value.get("repo"),
        "project_root": value.get("project_root"),
    })
}

fn compact_refiner_stages(stages: Option<&Value>) -> Value {
    let items = stages
        .and_then(Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .take(12)
                .map(|entry| {
                    json!({
                        "name": entry.get("name"),
                        "status": entry.get("status"),
                        "started_at": entry.get("started_at"),
                        "finished_at": entry.get("finished_at"),
                        "message": entry.get("message"),
                    })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!(items)
}

fn compact_requirements_progress(progress: Option<&Value>) -> Value {
    let Some(progress) = progress else {
        return json!({});
    };
    json!({
        "total": progress.get("total"),
        "completed": progress.get("completed"),
        "in_progress": progress.get("in_progress"),
        "remaining": progress.get("remaining"),
        "status": progress.get("status"),
        "source": progress.get("source"),
        "message": progress.get("message"),
        "updated_at": progress.get("updated_at"),
    })
}

fn compact_requirements_summary(summary: Option<&Value>) -> Value {
    let Some(summary) = summary else {
        return json!({});
    };
    let items = summary
        .get("items")
        .and_then(Value::as_array)
        .map(|entries| entries.iter().take(10).cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    json!({
        "summary": summary.get("summary"),
        "total": summary.get("total"),
        "source": summary.get("source"),
        "updated_at": summary.get("updated_at"),
        "message": summary.get("message"),
        "redacted": summary.get("redacted"),
        "items_preview": items,
    })
}

fn compact_tracey_status(
    status: Option<&Value>,
    tracey_service: Option<&ServiceSnapshot>,
    source_kind: &str,
) -> Value {
    let probe = tracey_service
        .map(|service| service.probe.clone())
        .unwrap_or_else(|| json!({}));
    json!({
        "source": source_kind,
        "ts_ms": status.and_then(|value| value.get("ts_ms")),
        "agent_id": status.and_then(|value| value.get("agent_id")),
        "agent_version": status.and_then(|value| value.get("agent_version")),
        "status": status.and_then(|value| value.get("status")),
        "posture": status.and_then(|value| value.get("posture")),
        "tracey_guard": status.and_then(|value| value.get("tracey_guard")).map(|guard| {
            json!({
                "summary": guard.get("summary").map(|summary| {
                    json!({
                        "enabled": summary.get("enabled"),
                        "deep_dive": summary.get("deep_dive"),
                        "healthy_devices": summary.get("healthy_devices"),
                        "suspect_devices": summary.get("suspect_devices"),
                        "quarantined_devices": summary.get("quarantined_devices"),
                        "condemned_devices": summary.get("condemned_devices"),
                    })
                }),
                "gpu_health": guard
                    .get("gpu_health")
                    .and_then(Value::as_array)
                    .map(|entries| entries.iter().take(4).cloned().collect::<Vec<_>>()),
            })
        }),
        "continuum_loop": status.and_then(|value| value.get("continuum_loop")).map(|loop_status| {
            json!({
                "mode": loop_status.get("mode"),
                "next_action": loop_status.get("next_action"),
                "overall_score": loop_status.get("overall_score"),
                "readiness_score": loop_status.get("readiness_score"),
                "placement_score": loop_status.get("placement_score"),
                "compromise_risk": loop_status.get("compromise_risk"),
                "fuzzy_confidence": loop_status.get("fuzzy_confidence"),
            })
        }),
        "probe_health": probe.get("health"),
        "probe_summary": probe.get("summary"),
    })
}

fn compact_tracey_loader(loader_status: Option<&Value>) -> Value {
    let Some(loader_status) = loader_status else {
        return json!({});
    };
    json!({
        "ts_ms": loader_status.get("ts_ms"),
        "agent_id": loader_status.get("agent_id"),
        "version": loader_status.get("version"),
        "channel": loader_status.get("channel"),
        "distributable": loader_status.get("distributable"),
        "transfer_addr": loader_status.get("transfer_addr"),
        "pending_rollback": loader_status.get("pending_rollback"),
        "rollback_previous_version": loader_status.get("rollback_previous_version"),
    })
}

fn compact_tracey_loader_threat_summary(
    status: Option<&Value>,
    loader_status: Option<&Value>,
) -> Value {
    let summary = json_value_at_opt(loader_status, &["loader_threats", "summary"])
        .or_else(|| json_value_at_opt(status, &["loader_threats", "summary"]));
    let Some(summary) = summary else {
        return json!({});
    };
    json!({
        "blocked_provider_count": summary.get("blocked_provider_count"),
        "blocked_artifact_count": summary.get("blocked_artifact_count"),
        "highest_provider_risk": summary.get("highest_provider_risk"),
        "highest_artifact_risk": summary.get("highest_artifact_risk"),
        "remote_reporters": summary.get("remote_reporters"),
    })
}

fn compact_continuum_health(health: Option<&Value>) -> Value {
    let Some(health) = health else {
        return json!({});
    };
    let payload = traceability_response_data(health);
    json!({
        "service": payload.get("service"),
        "status": payload.get("status"),
        "version": payload.get("version"),
        "message": health.get("message"),
        "success": health.get("success"),
    })
}

fn compact_tracey_agents(agents: Option<&Value>) -> Value {
    let Some(agents) = agents else {
        return json!({});
    };
    let payload = traceability_response_data(agents);
    let items = payload
        .get("agents")
        .and_then(Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .take(6)
                .map(|entry| compact_tracey_agent_entry(Some(entry), None))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({
        "summary": payload.get("summary"),
        "stale_after_seconds": payload.get("stale_after_seconds"),
        "probe_watch_summary": payload.get("probe_watch_summary"),
        "tracey_policy": payload.get("tracey_policy"),
        "requirement_summary": payload.get("requirement_summary"),
        "agents_preview": items,
    })
}

fn compact_tracey_fleet(fleet: Option<&Value>) -> Value {
    let Some(fleet) = fleet else {
        return json!({});
    };
    let payload = traceability_response_data(fleet);
    let zone_breakdown = payload
        .get("zone_breakdown")
        .and_then(Value::as_array)
        .map(|entries| entries.iter().take(6).cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    let rack_preview = payload
        .get("racks")
        .and_then(Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .take(6)
                .map(|entry| {
                    json!({
                        "rack": entry.get("rack"),
                        "zone": entry.get("zone"),
                        "status": entry.get("status"),
                        "agents_total": entry.get("agents_total"),
                        "healthy": entry.get("healthy"),
                        "degraded": entry.get("degraded"),
                        "offline": entry.get("offline"),
                    })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let recent_actions = payload
        .get("recent_actions")
        .and_then(Value::as_array)
        .map(|entries| entries.iter().take(8).cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    json!({
        "summary": payload.get("summary"),
        "zone_breakdown": zone_breakdown,
        "racks_preview": rack_preview,
        "recent_actions": recent_actions,
    })
}

fn compact_tracey_analytics(analytics: Option<&Value>) -> Value {
    let Some(analytics) = analytics else {
        return json!({});
    };
    let payload = traceability_response_data(analytics);
    let agent_preview = payload
        .get("agents")
        .and_then(Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .take(6)
                .map(|entry| {
                    json!({
                        "agent_id": entry.get("agent_id"),
                        "status": entry.get("status"),
                        "healthy": entry.get("healthy"),
                        "offline": entry.get("offline"),
                        "degraded": entry.get("degraded"),
                        "compromise_risk": entry.get("compromise_risk"),
                    })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({
        "summary": payload.get("summary"),
        "agents_preview": agent_preview,
        "series_points": payload
            .get("series")
            .and_then(Value::as_array)
            .map(|entries| entries.len()),
    })
}

fn compact_tracey_assessment(assessment: Option<&Value>) -> Value {
    let Some(assessment) = assessment else {
        return json!({});
    };
    let payload = traceability_response_data(assessment);
    let agents = payload
        .get("agents")
        .and_then(Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .take(6)
                .map(|entry| compact_tracey_assessment_agent(Some(entry)))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({
        "mirror": payload.get("mirror"),
        "progress": payload.get("progress"),
        "communication": payload.get("communication"),
        "agents_preview": agents,
    })
}

fn compact_tracey_agent_entry(agent: Option<&Value>, assessment: Option<&Value>) -> Value {
    let Some(agent) = agent else {
        return json!({});
    };
    json!({
        "agent_id": agent.get("agent_id"),
        "cluster": agent.get("cluster"),
        "zone": agent.get("zone"),
        "rack": agent.get("rack"),
        "host": agent.get("host"),
        "status": agent.get("status"),
        "version": agent.get("version"),
        "stale": agent.get("stale"),
        "last_seen_seconds_ago": agent.get("last_seen_seconds_ago"),
        "probe_watch": agent.get("probe_watch"),
        "metrics": agent.get("metrics"),
        "assessment": compact_tracey_assessment_agent(assessment),
    })
}

fn compact_tracey_assessment_agent(assessment: Option<&Value>) -> Value {
    let Some(assessment) = assessment else {
        return json!({});
    };
    json!({
        "agent_id": assessment.get("agent_id"),
        "status": assessment.get("status"),
        "compromise_score": assessment.get("compromise_score").or_else(|| assessment.get("risk_score")),
        "cve_count": assessment.get("cve_count").or_else(|| assessment.get("cves")),
        "kev_count": assessment.get("kev_count"),
        "expected_slices": assessment.get("expected_slices"),
        "completed_slices": assessment.get("completed_slices"),
    })
}

fn traceability_response_data(value: &Value) -> &Value {
    value.get("data").unwrap_or(value)
}

fn tracey_agent_entries<'a>(agents: Option<&'a Value>) -> Vec<&'a Value> {
    agents
        .map(traceability_response_data)
        .and_then(|payload| payload.get("agents"))
        .and_then(Value::as_array)
        .map(|entries| entries.iter().collect::<Vec<_>>())
        .unwrap_or_default()
}

fn tracey_assessment_entries<'a>(assessment: Option<&'a Value>) -> Vec<&'a Value> {
    assessment
        .map(traceability_response_data)
        .and_then(|payload| payload.get("agents"))
        .and_then(Value::as_array)
        .map(|entries| entries.iter().collect::<Vec<_>>())
        .unwrap_or_default()
}

fn first_tracey_agent_id(agents: Option<&Value>) -> Option<String> {
    tracey_agent_entries(agents)
        .into_iter()
        .find_map(|entry| json_string_at(entry, &["agent_id"]))
}

fn tracey_agent_entry<'a>(agents: Option<&'a Value>, agent_id: &str) -> Option<&'a Value> {
    let agent_id = agent_id.trim();
    if agent_id.is_empty() {
        return None;
    }
    tracey_agent_entries(agents).into_iter().find(|entry| {
        entry
            .get("agent_id")
            .and_then(Value::as_str)
            .is_some_and(|value| value.trim() == agent_id)
    })
}

fn tracey_assessment_entry<'a>(assessment: Option<&'a Value>, agent_id: &str) -> Option<&'a Value> {
    let agent_id = agent_id.trim();
    if agent_id.is_empty() {
        return None;
    }
    tracey_assessment_entries(assessment)
        .into_iter()
        .find(|entry| {
            entry
                .get("agent_id")
                .and_then(Value::as_str)
                .is_some_and(|value| value.trim() == agent_id)
        })
}

fn relevant_tracey_agent_ids(
    agents: Option<&Value>,
    assessment: Option<&Value>,
    preferred_agent_id: Option<&str>,
) -> Vec<String> {
    let mut ids = Vec::new();
    if let Some(preferred) = preferred_agent_id
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        push_unique_string(&mut ids, preferred.to_string());
    }
    for agent in tracey_agent_entries(agents) {
        let Some(agent_id) = json_string_at(agent, &["agent_id"]) else {
            continue;
        };
        if tracey_agent_requires_attention(
            Some(agent),
            tracey_assessment_entry(assessment, &agent_id),
        ) {
            push_unique_string(&mut ids, agent_id);
        }
    }
    for entry in tracey_assessment_entries(assessment) {
        let Some(agent_id) = json_string_at(entry, &["agent_id"]) else {
            continue;
        };
        if tracey_assessment_is_compromised(Some(entry)) {
            push_unique_string(&mut ids, agent_id);
        }
    }
    if ids.is_empty() {
        if let Some(first) = first_tracey_agent_id(agents) {
            push_unique_string(&mut ids, first);
        }
    }
    ids.truncate(4);
    ids
}

fn push_unique_string(values: &mut Vec<String>, candidate: String) {
    if !values.iter().any(|value| value == &candidate) {
        values.push(candidate);
    }
}

fn derive_tracey_fleet_status(
    fleet: Option<&Value>,
    agents: Option<&Value>,
    assessment: Option<&Value>,
) -> String {
    let payload = fleet.map(traceability_response_data);
    let summary = payload.and_then(|value| value.get("summary"));
    let degraded = summary
        .and_then(|value| value.get("degraded"))
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let offline = summary
        .and_then(|value| value.get("offline"))
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let stale = summary
        .and_then(|value| value.get("stale"))
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let high_alerts = summary
        .and_then(|value| value.get("probe_high_alerts"))
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let alerts = summary
        .and_then(|value| value.get("probe_alerts"))
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let highest_compromise = tracey_assessment_entries(assessment)
        .into_iter()
        .map(|entry| tracey_compromise_score(Some(entry)))
        .fold(0.0, f64::max);
    let affected_agents = tracey_agent_entries(agents)
        .into_iter()
        .filter(|entry| {
            let agent_id = json_string_at(entry, &["agent_id"]).unwrap_or_default();
            tracey_agent_requires_attention(
                Some(entry),
                tracey_assessment_entry(assessment, agent_id.as_str()),
            )
        })
        .count();

    if offline > 0 || high_alerts > 0 || highest_compromise >= 0.85 {
        "critical".to_string()
    } else if degraded > 0 || stale > 0 || alerts > 0 || affected_agents > 0 {
        "degraded".to_string()
    } else {
        "healthy".to_string()
    }
}

fn derive_tracey_agent_status(
    agent: Option<&Value>,
    assessment: Option<&Value>,
    default: &str,
) -> String {
    if tracey_assessment_is_compromised(assessment) {
        return tracey_compromise_status(assessment);
    }
    if tracey_agent_requires_attention(agent, assessment) {
        return agent
            .and_then(|value| value.get("status"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| "warning".to_string());
    }
    agent
        .and_then(|value| value.get("status"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| default.to_string())
}

fn tracey_agent_requires_attention(agent: Option<&Value>, assessment: Option<&Value>) -> bool {
    let status = agent
        .and_then(|value| value.get("status"))
        .and_then(Value::as_str)
        .map(|value| value.trim().to_ascii_lowercase())
        .unwrap_or_default();
    let stale = agent
        .and_then(|value| value.get("stale"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    stale
        || (!status.is_empty()
            && !matches!(
                status.as_str(),
                "healthy" | "ok" | "online" | "guarded" | "observed"
            ))
        || tracey_probe_watch_alert_count(agent) > 0
        || tracey_assessment_is_compromised(assessment)
}

fn tracey_probe_watch_alert_count(agent: Option<&Value>) -> u64 {
    [
        ["probe_watch", "alerts"].as_slice(),
        ["probe_watch", "alert_count"].as_slice(),
        ["probe_watch", "recent_alerts"].as_slice(),
        ["probe_watch", "high_alerts"].as_slice(),
    ]
    .into_iter()
    .filter_map(|path| json_value_at_opt(agent, path).and_then(Value::as_u64))
    .max()
    .unwrap_or_default()
}

fn tracey_assessment_is_compromised(assessment: Option<&Value>) -> bool {
    tracey_compromise_score(assessment) >= 0.55 || tracey_kev_count(assessment) > 0
}

fn tracey_compromise_score(assessment: Option<&Value>) -> f64 {
    assessment
        .and_then(|value| {
            value
                .get("compromise_score")
                .or_else(|| value.get("risk_score"))
                .or_else(|| value.get("score"))
        })
        .and_then(Value::as_f64)
        .unwrap_or_default()
}

fn tracey_kev_count(assessment: Option<&Value>) -> u64 {
    assessment
        .and_then(|value| value.get("kev_count"))
        .and_then(Value::as_u64)
        .unwrap_or_default()
}

fn tracey_compromise_status(assessment: Option<&Value>) -> String {
    let score = tracey_compromise_score(assessment);
    if score >= 0.85 {
        "critical".to_string()
    } else if score >= 0.55 || tracey_kev_count(assessment) > 0 {
        "warning".to_string()
    } else {
        "observed".to_string()
    }
}

fn tracey_agent_deep_dive_active(agent: Option<&Value>) -> bool {
    agent
        .and_then(|value| value.get("deep_dive"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || json_bool_at_opt(agent, &["probe_watch", "deep_dive"]).unwrap_or(false)
}

fn derive_refiner_rollout_status(job_status: &str, execution: &WorkExecution) -> String {
    if execution
        .verification
        .get("passed")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || matches!(execution.status, crate::models::ExecutionStatus::Success)
    {
        return "verified".to_string();
    }
    if execution.is_not_proven() {
        return "not_proven".to_string();
    }
    if matches!(
        execution.status,
        crate::models::ExecutionStatus::Failure
            | crate::models::ExecutionStatus::Blocked
            | crate::models::ExecutionStatus::Cancelled
    ) || matches!(
        job_status.trim().to_ascii_lowercase().as_str(),
        "failed" | "blocked" | "cancelled" | "stopped"
    ) {
        return "failed".to_string();
    }
    if matches!(
        execution.status,
        crate::models::ExecutionStatus::Pending
            | crate::models::ExecutionStatus::Planning
            | crate::models::ExecutionStatus::Submitted
            | crate::models::ExecutionStatus::Running
            | crate::models::ExecutionStatus::Verifying
    ) || matches!(
        job_status.trim().to_ascii_lowercase().as_str(),
        "queued" | "running" | "paused" | "submitted" | "completed"
    ) {
        return "in_progress".to_string();
    }
    job_status.trim().to_ascii_lowercase()
}

fn work_item_finding_key(work_item: &WorkItem) -> Option<String> {
    work_item
        .plan
        .get("finding_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}

fn targets_service(
    service_key: &str,
    execution: Option<&WorkExecution>,
    work_item: Option<&WorkItem>,
) -> bool {
    execution
        .and_then(|value| value.target_service.as_deref())
        .is_some_and(|value| value.eq_ignore_ascii_case(service_key))
        || work_item
            .and_then(|value| value.target_service.as_deref())
            .is_some_and(|value| value.eq_ignore_ascii_case(service_key))
}

fn json_value_at<'a>(value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    let mut current = value;
    for segment in path {
        current = current.get(*segment)?;
    }
    Some(current)
}

fn json_value_at_opt<'a>(value: Option<&'a Value>, path: &[&str]) -> Option<&'a Value> {
    value.and_then(|item| json_value_at(item, path))
}

fn json_string_at(value: &Value, path: &[&str]) -> Option<String> {
    json_value_at(value, path)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}

fn json_string_at_opt(value: Option<&Value>, path: &[&str]) -> Option<String> {
    value.and_then(|item| json_string_at(item, path))
}

fn json_bool_at_opt(value: Option<&Value>, path: &[&str]) -> Option<bool> {
    json_value_at_opt(value, path).and_then(Value::as_bool)
}

fn unique_traceability_links(links: Vec<TraceabilityLink>) -> Vec<TraceabilityLink> {
    let mut deduped = HashMap::new();
    for link in links {
        deduped.insert(link.link_key.clone(), link);
    }
    let mut values = deduped.into_values().collect::<Vec<_>>();
    values.sort_by(|left, right| {
        right
            .updated_at
            .cmp(&left.updated_at)
            .then_with(|| left.link_key.cmp(&right.link_key))
    });
    values
}

fn tracey_status_from_probe(service: &ServiceSnapshot) -> Option<Value> {
    service
        .probe
        .get("metrics")
        .and_then(|value| value.get("status"))
        .cloned()
}

fn tracey_status_from_probe_root(service: &ServiceSnapshot) -> Option<Value> {
    service.probe.get("status").cloned()
}

fn tracey_loader_status_from_probe(service: &ServiceSnapshot) -> Option<Value> {
    service
        .probe
        .get("metrics")
        .and_then(|value| value.get("loader_status"))
        .cloned()
}

fn continuum_health_from_probe(service: &ServiceSnapshot) -> Option<Value> {
    service
        .probe
        .get("metrics")
        .and_then(|value| value.get("health"))
        .cloned()
        .or_else(|| service.probe.get("health").cloned())
}

fn continuum_tracey_agents_from_probe(service: &ServiceSnapshot) -> Option<Value> {
    service
        .probe
        .get("metrics")
        .and_then(|value| value.get("tracey_agents"))
        .cloned()
}

fn continuum_tracey_fleet_from_probe(service: &ServiceSnapshot) -> Option<Value> {
    service
        .probe
        .get("metrics")
        .and_then(|value| value.get("tracey_fleet"))
        .cloned()
}

fn continuum_tracey_analytics_from_probe(service: &ServiceSnapshot) -> Option<Value> {
    service
        .probe
        .get("metrics")
        .and_then(|value| value.get("tracey_analytics"))
        .cloned()
}

fn continuum_tracey_assessment_from_probe(service: &ServiceSnapshot) -> Option<Value> {
    service
        .probe
        .get("metrics")
        .and_then(|value| value.get("tracey_assessment_fleet"))
        .cloned()
}

fn atlassian_sync_is_configured(config: &ConductorConfig) -> bool {
    config.integrations.atlassian.enabled
        && config
            .integrations
            .atlassian
            .base_url
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty())
        && config
            .integrations
            .atlassian
            .username
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty())
        && config
            .integrations
            .atlassian
            .api_token
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty())
}

fn refiner_sync_is_enabled(config: &ConductorConfig) -> bool {
    config.integrations.refiner.enabled && config.integrations.refiner.sync_interval_seconds > 0
}

fn tracey_sync_is_enabled(config: &ConductorConfig) -> bool {
    config.integrations.tracey.enabled && config.integrations.tracey.sync_interval_seconds > 0
}

fn work_item_requires_ai_review(item: &WorkItem) -> bool {
    !item.execution_approved
        // Items filed by an intake token or a conductor:use caller are never
        // approved by the AI loop: a conductor:control caller decides.
        && !crate::intake::is_held_filer_source(&item.source)
        && !crate::approvals::is_held_as_not_proven(item)
        && matches!(
            item.status,
            WorkStatus::Planned | WorkStatus::Scheduled | WorkStatus::OnHold
        )
}

fn approval_dependency_blockers(item: &WorkItem, work_items: &[WorkItem]) -> Vec<String> {
    let mut blockers = Vec::new();
    if let Some(blocker) = crate::reset_rca::generic_execution_blocker(item) {
        blockers.push(blocker);
    }
    for reference in &item.depends_on {
        let reference = reference.trim();
        if reference.is_empty() {
            continue;
        }
        if item.matches_reference(reference) {
            blockers.push(format!("{reference} (self_dependency)"));
            continue;
        }
        let Some(dependency) = work_items
            .iter()
            .find(|candidate| candidate.matches_reference(reference))
        else {
            blockers.push(format!("{reference} (missing)"));
            continue;
        };
        if !matches!(dependency.status, WorkStatus::Success) {
            let label = dependency
                .dedupe_key
                .clone()
                .unwrap_or_else(|| dependency.id.to_string());
            blockers.push(format!("{label} ({})", dependency.status.as_str()));
        }
    }
    blockers
}

fn conductor_self_test_service(
    config: &ConductorConfig,
    discovered: Option<&ServiceSnapshot>,
) -> ServiceSnapshot {
    if let Some(service) = discovered {
        let mut service = service.clone();
        if service
            .repo_path
            .as_deref()
            .is_none_or(|value| value.trim().is_empty())
        {
            service.repo_path = Some(
                config
                    .discovery
                    .repo_hints
                    .conductor_repo
                    .display()
                    .to_string(),
            );
        }
        return service;
    }

    ServiceSnapshot {
        service_key: "conductor".to_string(),
        display_name: "Conductor".to_string(),
        kind: "control_plane".to_string(),
        role_name: "conductor".to_string(),
        playbooks: Vec::new(),
        host_targets: Vec::new(),
        hosts: Vec::new(),
        namespace: None,
        service_name: Some("conductor".to_string()),
        deployment_environment: Some(DeliveryStage::Development),
        internal_url: None,
        public_url: None,
        repo_path: Some(
            config
                .discovery
                .repo_hints
                .conductor_repo
                .display()
                .to_string(),
        ),
        repo_url: None,
        repo_branch: None,
        health: crate::models::ServiceHealth::Unknown,
        capabilities: vec![
            "improvement_planning".to_string(),
            "workflow_governance".to_string(),
            "execution_control".to_string(),
            "dashboard".to_string(),
        ],
        dependencies: Vec::new(),
        storage_paths: Vec::new(),
        raw_defaults: json!({}),
        probe: json!({}),
        discovered_at: now_utc(),
        updated_at: now_utc(),
    }
}

/// Event types the Kubernetes workload recovery loop derives its pending
/// actions, cooldowns, rate limits and dry-run cadence from.
const WORKLOAD_RECOVERY_EVENT_TYPES: [&str; 7] = [
    "recovery.action_started",
    "recovery.action_verified",
    "recovery.action_failed",
    "recovery.action_reconciled",
    "recovery.action_resume_attempted",
    "recovery.advisory_blocked",
    "recovery.dry_run",
];
/// Recovery history beyond this many events is treated as incomplete, and no
/// new workload restart is scheduled until an operator reviews it.
const WORKLOAD_RECOVERY_HISTORY_LIMIT: usize = 5_000;
/// Event types maintenance-window planning and decisions read.
const MAINTENANCE_WINDOW_EVENT_TYPES: [&str; 2] =
    ["maintenance.window.proposed", "maintenance.window.decision"];
/// Maintenance history beyond this many events is treated as incomplete: no
/// new proposal is created and no decision is accepted.
const MAINTENANCE_HISTORY_LIMIT: usize = 5_000;
const HOST_RECOVERY_ACTION_EVENT_TYPES: [&str; 2] =
    ["host_recovery.action_intent", "host_recovery.action_result"];
const HOST_RECOVERY_ASSESSED_EVENT_TYPE: &str = "host_recovery.assessed";
/// Action history beyond this many events is treated as incomplete, and no
/// new physical action is scheduled until an operator reviews it.
const HOST_RECOVERY_HISTORY_LIMIT: usize = 5_000;
/// Refresh the Tracey view between targets well inside the 60 s bound that
/// the action preflight enforces.
const HOST_RECOVERY_TRACEY_REFRESH_MS: i64 = 30_000;
const HOST_RECOVERY_ASSESSMENT_REFRESH_SECONDS: i64 = 900;

fn service_is_mapped_to_host(service: &ServiceSnapshot, host: &str) -> bool {
    service
        .hosts
        .iter()
        .chain(service.host_targets.iter())
        .any(|value| value.trim().eq_ignore_ascii_case(host))
}

fn bounded_host_evidence_text(value: &str, max_bytes: usize) -> String {
    let mut output = String::new();
    for character in value.chars() {
        let character = if character.is_control() {
            ' '
        } else {
            character
        };
        if output.len() + character.len_utf8() > max_bytes {
            break;
        }
        output.push(character);
    }
    output
}

fn host_recovery_request_id(device_id: &str, revision: &str, episode: i64, action: &str) -> String {
    let digest = Sha256::digest(format!("{device_id}:{revision}:{episode}:{action}").as_bytes());
    let mut safe_device = device_id
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '-' || character == '_' {
                character.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect::<String>();
    safe_device.truncate(32);
    let digest = digest
        .iter()
        .take(12)
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format!("host-recovery-{safe_device}-{digest}")
}

fn host_recovery_fingerprint(value: &Value) -> String {
    let digest = Sha256::digest(value.to_string().as_bytes());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn bounded_host_recovery_response(value: &Value) -> Value {
    let mut response = json!({});
    for key in ["success", "message"] {
        if let Some(item) = value.get(key) {
            response[key] = item.clone();
        }
    }
    for key in [
        "verified",
        "request_id",
        "controller_power_state_before",
        "controller_power_state_after",
    ] {
        if let Some(item) = value.pointer(&format!("/data/{key}")) {
            response[key] = item.clone();
        }
    }
    if let Some(error) = value.get("error") {
        response["error"] = json!({
            "code": error.get("code"),
            "message": error.get("message").and_then(Value::as_str).map(|text| text.chars().take(512).collect::<String>()),
        });
    }
    response
}

fn host_recovery_action_count(
    events: &[ConductorEvent],
    target_id: Option<&str>,
    now: chrono::DateTime<chrono::Utc>,
    window_seconds: u64,
) -> usize {
    events
        .iter()
        .filter(|event| event.event_type == "host_recovery.action_intent")
        .filter(|event| {
            (now.signed_duration_since(event.created_at)
                .num_seconds()
                .max(0) as u64)
                < window_seconds
        })
        .filter(|event| {
            target_id.is_none_or(|target| {
                event
                    .payload
                    .get("device_id")
                    .and_then(Value::as_str)
                    .is_some_and(|device| format!("device:{device}") == target)
            })
        })
        .count()
}

fn latest_host_recovery_assessments(events: &[ConductorEvent]) -> Vec<Value> {
    let mut latest = BTreeMap::new();
    for event in events {
        if event.event_type != "host_recovery.assessed" {
            continue;
        }
        let Some(assessment) = event.payload.get("assessment") else {
            continue;
        };
        let Some(device_id) = assessment.get("device_id").and_then(Value::as_str) else {
            continue;
        };
        latest.entry(device_id.to_string()).or_insert_with(|| {
            json!({
                "last_event_at": event.created_at,
                "status": event.status,
                "assessment": assessment,
            })
        });
    }
    latest.into_values().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{
        ExecutionStatus, NewTraceabilityLink, NewWorkItem, RolloutStrategy, TraceabilityLink,
        WorkExecution, WorkItem, WorkStatus,
    };
    use crate::{
        config::ConductorConfig, integrations::build_http_client, storage::memory::MemoryRepository,
    };
    use axum::{
        Json, Router,
        extract::Path,
        routing::{get, post},
    };
    use serde_json::{Value, json};
    use std::{fs, sync::Arc};
    use tempfile::tempdir;
    use tokio::net::TcpListener;

    #[test]
    fn host_recovery_request_id_is_stable_for_one_offline_episode() {
        let first = host_recovery_request_id("qc04", "inventory-r1", 1234, "cold_restart");
        let retry = host_recovery_request_id("qc04", "inventory-r1", 1234, "cold_restart");
        let next_episode = host_recovery_request_id("qc04", "inventory-r1", 5678, "cold_restart");
        assert_eq!(first, retry);
        assert_ne!(first, next_episode);
        assert!(first.starts_with("host-recovery-qc04-"));
    }

    #[tokio::test]
    async fn host_recovery_status_reports_disabled_defaults_without_claiming_a_loop() {
        let repository = Arc::new(MemoryRepository::new());
        let service = ConductorService::new(
            ConductorConfig::default(),
            repository,
            build_http_client(2).expect("HTTP client"),
        );
        let status = service.host_recovery_status().await.expect("status");
        assert_eq!(status["automatic_loop_enabled"], json!(false));
        assert_eq!(status["dry_run"], json!(true));
        assert_eq!(status["hosts"], json!([]));
    }

    /// One mock serves the Continuum, Prometheus and Grafana surfaces used by
    /// the host-recovery cycle. The target qc04 is Tracey-offline for two
    /// hours, its native service port is closed, and its switch answers.
    async fn spawn_host_recovery_mock() -> (
        String,
        Arc<std::sync::Mutex<Vec<Value>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let actions = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
        let recorded = actions.clone();
        let now_ms = || chrono::Utc::now().timestamp_millis();
        // NMC freezes last-seen for a dead agent, so one offline episode keeps
        // a stable identity across cycles.
        let last_seen_ms = now_ms() - 7_200_000;
        let app = Router::new()
            .route(
                "/health",
                get(|| async {
                    Json(json!({"success":true,"data":{"service":"nmc_server","status":"ok"}}))
                }),
            )
            .route(
                "/devices/inventory",
                get(move || async move {
                    Json(json!({"success":true,"data":{
                        "revision":"inventory-r1",
                        "dependency_graph_revision":"graph-r1",
                        "generated_at_unix_ms": now_ms(),
                        "max_age_ms": 86_400_000,
                        "stale": false,
                        "controllers":[{"id":"qc04-bmc","manages":["qc04"],"power_actions_enabled":true,"protocol":"ipmi"}],
                        "devices":[
                            {"id":"qc04","controller_id":"qc04-bmc","addresses":["127.0.0.1"],
                             "services":["Slurm node"],"affected_services":["Slurm node"],"depends_on":["swrack"]},
                            {"id":"swrack","kind":"network_switch","addresses":["127.0.0.1"],
                             "services":[],"affected_services":[],"depends_on":[]}
                        ]
                    }}))
                }),
            )
            .route(
                "/devices/dhcp",
                get(|| async {
                    // NMC returns the DHCP servers as an array.
                    Json(json!({"success":true,"data":{"configured":true,"inventory_stale":false,
                        "servers":[{"id":"vega-dnsmasq","server_id":"vega-dnsmasq","available":true,"stale":false,"leases":[]}]}}))
                }),
            )
            .route(
                "/tracey/agents",
                get(move || async move {
                    let now = now_ms();
                    Json(json!({"success":true,"data":{"agents":[{
                        "agent_id":"tracey-qc04","host":"","link_state":"offline","status":"offline","stale":true,
                        "last_query_epoch_ms": now - 5_000,"last_query_seconds_ago":5,
                        "last_seen_epoch_ms": last_seen_ms,
                        "last_seen_seconds_ago": (now - last_seen_ms) / 1_000
                    }]}}))
                }),
            )
            .route(
                "/gail/status/training",
                get(|| async {
                    Json(json!({"success":true,"data":{"upstream_status":200,"payload":{"jobs":[]}}}))
                }),
            )
            .route(
                "/devices/controllers/diagnostics",
                get(move || async move {
                    Json(json!({"success":true,"data":{
                        "controller_id":"qc04-bmc","protocol":"ipmi","inventory_stale":false,
                        "observed_at_unix_ms": now_ms(),
                        "chassis_status":"System Power         : on\n",
                        "sensors":{"available":true,"output":"SYS_V3_Battery | 0.0 | Volts | cr | x\n"},
                        "system_event_log":{"available":true,"output":""}
                    }}))
                }),
            )
            .route(
                "/devices/controllers/actions",
                post(move |Json(body): Json<Value>| {
                    let recorded = recorded.clone();
                    async move {
                        let request_id = body["request_id"].clone();
                        recorded.lock().expect("action log").push(body);
                        Json(json!({"success":true,"data":{"verified":true,"request_id":request_id}}))
                    }
                }),
            )
            .route(
                "/api/v1/status/runtimeinfo",
                get(|| async { Json(json!({"status":"success","data":{}})) }),
            )
            .route(
                "/api/v1/targets",
                get(|| async {
                    Json(json!({"status":"success","data":{
                        "activeTargets":[{"labels":{"job":"node"},"health":"up"}],"droppedTargets":[]}}))
                }),
            )
            .route(
                "/api/health",
                get(|| async { Json(json!({"database":"ok","version":"test"})) }),
            )
            .route("/api/datasources", get(|| async { Json(json!([])) }))
            .route("/api/search", get(|| async { Json(json!([])) }))
            .route(
                "/api/alertmanager/grafana/api/v2/alerts",
                get(|| async { Json(json!([])) }),
            );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind host recovery mock");
        let base = format!("http://{}", listener.local_addr().expect("mock addr"));
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve host recovery mock");
        });
        (base, actions, handle)
    }

    fn monitoring_snapshot(service_key: &str, base: &str) -> ServiceSnapshot {
        ServiceSnapshot {
            service_key: service_key.to_string(),
            display_name: service_key.to_string(),
            kind: "tenant_service".to_string(),
            role_name: "test".to_string(),
            playbooks: vec![],
            host_targets: vec![],
            hosts: vec![],
            namespace: None,
            service_name: None,
            deployment_environment: None,
            internal_url: Some(base.to_string()),
            public_url: None,
            repo_path: None,
            repo_url: None,
            repo_branch: None,
            health: crate::models::ServiceHealth::Healthy,
            capabilities: vec![],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({}),
            discovered_at: now_utc(),
            updated_at: now_utc(),
        }
    }

    async fn host_recovery_service(
        base: &str,
        service_port: u16,
        dependency_port: u16,
    ) -> (ConductorService, Arc<MemoryRepository>) {
        let mut config = ConductorConfig::default();
        config.integrations.atlassian.enabled = false;
        config.integrations.continuum.enabled = true;
        config.integrations.continuum.base_url = Some(base.to_string());
        config.integrations.prometheus.base_url = Some(base.to_string());
        config.integrations.grafana.base_url = Some(base.to_string());
        config.host_recovery.enabled = true;
        config.host_recovery.dry_run = false;
        config.host_recovery.port_probe_timeout_seconds = 2;
        config.host_recovery.targets = vec![crate::config::HostRecoveryTargetConfig {
            device_id: "qc04".to_string(),
            action: "warm_restart".to_string(),
            service_ports: BTreeMap::from([("Slurm node".to_string(), vec![service_port])]),
            dependency_ports: BTreeMap::from([("swrack".to_string(), vec![dependency_port])]),
            ..crate::config::HostRecoveryTargetConfig::default()
        }];
        let repository = Arc::new(MemoryRepository::new());
        repository
            .replace_service_snapshots(&[
                monitoring_snapshot("grafana", base),
                monitoring_snapshot("prometheus", base),
            ])
            .await
            .expect("monitoring snapshots");
        let service = ConductorService::new(
            config,
            repository.clone(),
            build_http_client(5).expect("HTTP client"),
        );
        (service, repository)
    }

    async fn closed_local_port() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        listener.local_addr().expect("addr").port()
    }

    /// The 5 000-event window that PR #30 fixed for host recovery also
    /// starved Kubernetes workload recovery: unrelated events filled the
    /// window, the history looked incomplete and no restart was scheduled,
    /// while older pending actions dropped out of view.
    #[tokio::test]
    async fn workload_recovery_history_ignores_unrelated_event_volume() {
        let repository = Arc::new(MemoryRepository::new());
        let started = ConductorEvent::new(
            "recovery.action_started",
            "restart requested",
            json!({"request_id": "req-1", "target_id": "cluster/ns/deploy"}),
        );
        repository
            .insert_conductor_event(&started)
            .await
            .expect("recovery event");
        for _ in 0..5_001 {
            repository
                .insert_conductor_event(&ConductorEvent::new(
                    "execution.refiner_status",
                    "unrelated",
                    json!({}),
                ))
                .await
                .expect("unrelated event");
        }
        let service = ConductorService::new(
            ConductorConfig::default(),
            repository.clone(),
            build_http_client(2).expect("HTTP client"),
        );
        let (events, complete) = service
            .load_workload_recovery_events()
            .await
            .expect("history");
        assert!(complete, "unrelated events must not exhaust the window");
        assert_eq!(events.len(), 1);
        assert_eq!(
            pending_recovery_actions(&events).len(),
            1,
            "pending action still visible"
        );

        // Before the fix the loop read the newest 5 000 events of any type.
        let untyped = repository
            .list_conductor_events(5_000)
            .await
            .expect("events");
        assert_eq!(untyped.len(), 5_000);
        assert!(pending_recovery_actions(&untyped).is_empty());
    }

    #[tokio::test]
    async fn host_recovery_acts_once_for_a_dead_native_host_with_port_evidence() {
        let switch = TcpListener::bind("127.0.0.1:0").await.expect("switch port");
        let dependency_port = switch.local_addr().unwrap().port();
        let service_port = closed_local_port().await;
        let (base, actions, handle) = spawn_host_recovery_mock().await;
        let (service, repository) =
            host_recovery_service(&base, service_port, dependency_port).await;

        // Unrelated high-volume history must not make the safety history
        // look incomplete (it previously blocked every action).
        for _ in 0..5_001 {
            repository
                .insert_conductor_event(&ConductorEvent::new(
                    "discovery.completed",
                    "unrelated",
                    json!({}),
                ))
                .await
                .expect("unrelated event");
        }

        let submitted = service.run_host_recovery_cycle().await.expect("cycle");
        let status = service.host_recovery_status().await.expect("status");
        assert_eq!(submitted, 1, "{status:#}");
        {
            let posted = actions.lock().expect("action log");
            assert_eq!(posted.len(), 1);
            let action = &posted[0];
            assert_eq!(action["device_id"], "qc04");
            assert_eq!(action["controller_id"], "qc04-bmc");
            assert_eq!(action["action"], "warm_restart");
            assert_eq!(action["expected_inventory_revision"], "inventory-r1");
            let evidence = &action["preflight"]["host_recovery"];
            assert_eq!(evidence["hosted_services"][0]["service"], "Slurm node");
            assert_eq!(evidence["hosted_services"][0]["state"], "unavailable");
            assert_eq!(
                evidence["hosted_services"][0]["source"],
                "conductor_host_tcp_probe"
            );
            assert_eq!(evidence["dependencies"][0]["dependency_id"], "swrack");
            assert_eq!(evidence["dependencies"][0]["state"], "healthy");
        }
        assert_eq!(status["history_complete"], json!(true));
        assert_eq!(status["recent_actions"].as_array().map(Vec::len), Some(2));
        assert_eq!(
            status["hosts"][0]["assessment"]["state"],
            json!("action_submitted")
        );

        // The same offline episode is never replayed, and the steady blocked
        // assessment is recorded once rather than on every cycle.
        assert_eq!(service.run_host_recovery_cycle().await.expect("cycle"), 0);
        assert_eq!(service.run_host_recovery_cycle().await.expect("cycle"), 0);
        assert_eq!(actions.lock().expect("action log").len(), 1);
        let assessed = repository
            .list_conductor_events_by_types(&[HOST_RECOVERY_ASSESSED_EVENT_TYPE], 100)
            .await
            .expect("assessments");
        assert_eq!(assessed.len(), 2, "first decision plus one blocked state");
        drop(switch);
        handle.abort();
    }

    #[tokio::test]
    async fn host_recovery_does_not_act_while_a_host_bound_service_answers() {
        let switch = TcpListener::bind("127.0.0.1:0").await.expect("switch port");
        let dependency_port = switch.local_addr().unwrap().port();
        let live_service = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("service port");
        let service_port = live_service.local_addr().unwrap().port();
        let (base, actions, handle) = spawn_host_recovery_mock().await;
        let (service, _) = host_recovery_service(&base, service_port, dependency_port).await;

        assert_eq!(service.run_host_recovery_cycle().await.expect("cycle"), 0);
        assert!(actions.lock().expect("action log").is_empty());
        let status = service.host_recovery_status().await.expect("status");
        let assessment = &status["hosts"][0]["assessment"];
        assert_eq!(assessment["eligible"], json!(false));
        assert_eq!(
            assessment["evidence"]["hosted_services_unavailable"],
            json!(false)
        );
        assert!(
            assessment["blockers"]
                .as_array()
                .expect("blockers")
                .iter()
                .any(|blocker| blocker
                    .as_str()
                    .is_some_and(|text| text.contains("hosted services are still healthy")))
        );
        drop((switch, live_service));
        handle.abort();
    }

    #[tokio::test]
    async fn host_recovery_does_not_act_when_the_dependency_switch_is_silent() {
        let dependency_port = closed_local_port().await;
        let service_port = closed_local_port().await;
        let (base, actions, handle) = spawn_host_recovery_mock().await;
        let (service, _) = host_recovery_service(&base, service_port, dependency_port).await;

        assert_eq!(service.run_host_recovery_cycle().await.expect("cycle"), 0);
        assert!(actions.lock().expect("action log").is_empty());
        let status = service.host_recovery_status().await.expect("status");
        let assessment = &status["hosts"][0]["assessment"];
        assert_eq!(assessment["evidence"]["dependencies_healthy"], json!(false));
        assert_eq!(
            assessment["evidence"]["dependencies"][0]["state"],
            json!("unhealthy")
        );
        handle.abort();
    }

    #[test]
    fn recovery_defaults_are_non_mutating_and_request_ids_are_scoped() {
        let config = ConductorConfig::default();
        assert!(!config.recovery.enabled);
        assert!(config.recovery.dry_run);
        assert!(config.recovery.targets.is_empty());

        let target = crate::config::RecoveryTargetConfig {
            service_key: "api".to_string(),
            cluster_id: "spirit".to_string(),
            namespace: "apps".to_string(),
            deployment: "api".to_string(),
            prometheus_labels: BTreeMap::new(),
        };
        let request_id = recovery_request_id(&target, 1_800);
        assert_eq!(request_id.len(), 41);
        assert!(request_id.starts_with("recovery-"));
        assert!(
            request_id
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '-')
        );
        let mut other_cluster = target.clone();
        other_cluster.cluster_id = "qc01".to_string();
        assert_ne!(
            recovery_target_id(&target),
            recovery_target_id(&other_cluster),
            "recovery idempotency scope must include the Continuum cluster"
        );
    }

    fn recovery_metric_sample(
        observed_at: chrono::DateTime<chrono::Utc>,
        unhealthy: bool,
    ) -> ServiceMetricSample {
        ServiceMetricSample {
            id: Uuid::new_v4(),
            discovery_run_id: Uuid::new_v4(),
            service_key: "recovery-target:api:spirit:apps/api".to_string(),
            metric_source: "prometheus_recovery".to_string(),
            metrics: json!({
                "prometheus_observed_at": observed_at,
                "unhealthy": unhealthy,
            }),
            sampled_at: observed_at,
        }
    }

    #[test]
    fn recovery_requires_distinct_bad_samples_across_the_configured_window() {
        let config = ConductorConfig::default().recovery;
        let now = now_utc();
        let three_samples = vec![
            recovery_metric_sample(now - ChronoDuration::seconds(150), true),
            recovery_metric_sample(now - ChronoDuration::seconds(90), true),
            recovery_metric_sample(now - ChronoDuration::seconds(30), true),
        ];
        assert!(!confirmed_recovery_signal(&three_samples, &config, now));

        let six_samples = (0..6)
            .map(|index| {
                recovery_metric_sample(now - ChronoDuration::seconds(330 - index * 60), true)
            })
            .collect::<Vec<_>>();
        assert!(confirmed_recovery_signal(&six_samples, &config, now));

        let mut duplicate_observation = six_samples[..5].to_vec();
        duplicate_observation.push(recovery_metric_sample(
            now - ChronoDuration::seconds(90),
            true,
        ));
        assert!(!confirmed_recovery_signal(
            &duplicate_observation,
            &config,
            now
        ));

        let mut reset_by_healthy_sample = six_samples;
        reset_by_healthy_sample[5].metrics["unhealthy"] = json!(false);
        assert!(!confirmed_recovery_signal(
            &reset_by_healthy_sample,
            &config,
            now
        ));
    }

    #[test]
    fn recovery_rate_limits_count_unique_durable_requests_by_scope() {
        let now = now_utc();
        let mut first = ConductorEvent::new(
            "recovery.action_started",
            "started",
            json!({
                "service_key": "api",
                "cluster_id": "spirit",
                "namespace": "apps",
                "deployment": "api",
                "request_id": "recovery-1",
            }),
        );
        first.created_at = now - ChronoDuration::minutes(10);
        let mut duplicate = first.clone();
        duplicate.id = Uuid::new_v4();
        duplicate.created_at = now - ChronoDuration::minutes(9);
        let mut other = ConductorEvent::new(
            "recovery.action_started",
            "started",
            json!({
                "service_key": "worker",
                "cluster_id": "sm00",
                "namespace": "apps",
                "deployment": "worker",
                "request_id": "recovery-2",
            }),
        );
        other.created_at = now - ChronoDuration::minutes(8);
        let events = [first, duplicate, other];

        assert_eq!(recovery_action_count(&events, None, now, 3_600), 2);
        assert_eq!(
            recovery_action_count(&events, Some("api:spirit:apps/api"), now, 86_400),
            1
        );
    }

    #[test]
    fn recovery_pending_intent_closes_only_on_a_terminal_event() {
        let target = crate::config::RecoveryTargetConfig {
            service_key: "api".to_string(),
            cluster_id: "spirit".to_string(),
            namespace: "apps".to_string(),
            deployment: "api".to_string(),
            prometheus_labels: BTreeMap::new(),
        };
        let start = recovery_started_event(
            &target,
            "recovery-request-0001",
            &RecoveryAssessment {
                service_key: "api".to_string(),
                namespace: "apps".to_string(),
                deployment: "api".to_string(),
                affected_services: vec!["api".to_string()],
                blockers: Vec::new(),
                eligible: true,
            },
            &json!({"eligible": true}),
            &json!({"approved": true}),
        );
        assert_eq!(
            pending_recovery_actions(std::slice::from_ref(&start)).len(),
            1
        );

        let terminal = recovery_terminal_event(
            "recovery.action_verified",
            "verified",
            &target,
            "recovery-request-0001",
            &["api".to_string()],
            Vec::new(),
        );
        assert!(pending_recovery_actions(&[start, terminal]).is_empty());
    }

    async fn spawn_mock_refiner() -> (String, tokio::task::JoinHandle<()>) {
        async fn health() -> Json<Value> {
            Json(json!({"status": "ok"}))
        }

        async fn login() -> Json<Value> {
            Json(json!({"status": "ok"}))
        }

        async fn job_detail(Path(job_id): Path<String>) -> Json<Value> {
            Json(json!({
                "id": job_id,
                "workflow": "project_solver",
                "project_name": "Tracey rollout validation",
                "status": "completed",
                "progress": 100,
                "output_paths": {
                    "primary": "/tmp/refiner/jobs/job-123/project_solution.json"
                },
                "stages": [
                    {"name": "plan", "status": "completed"},
                    {"name": "apply", "status": "completed"},
                    {"name": "verify", "status": "completed"}
                ],
                "repo_info": {
                    "workspace": "/tmp/refiner/workspaces/job-123/tracey",
                    "branch": "conductor/tracey-rollout"
                },
                "workspace_env": {
                    "provider": "continuum",
                    "status": "ready",
                    "vm_id": "vm-123",
                    "ide_url": "https://ide.example/job-123",
                    "preview_url": "https://preview.example/job-123"
                },
                "payload": {
                    "project_root": "/repo/tracey",
                    "repo_url": "https://github.com/neuralmimicry/tracey",
                    "repo_branch": "main",
                    "work_branch": "conductor/tracey-rollout"
                }
            }))
        }

        async fn requirements_progress(Path(_job_id): Path<String>) -> Json<Value> {
            Json(json!({
                "total": 12,
                "completed": 12,
                "in_progress": 0,
                "remaining": 0,
                "status": "ready",
                "source": "register",
                "updated_at": "2026-04-23T12:00:00Z"
            }))
        }

        async fn requirements_summary(Path(_job_id): Path<String>) -> Json<Value> {
            Json(json!({
                "summary": "Delivery register satisfied.",
                "items": [
                    {"id": "REQ-001", "title": "Preserve canary governance"},
                    {"id": "REQ-002", "title": "Publish rollout evidence"}
                ],
                "total": 12,
                "source": "register",
                "updated_at": "2026-04-23T12:00:00Z"
            }))
        }

        async fn workspace(Path(_job_id): Path<String>) -> Json<Value> {
            Json(json!({
                "workspace": {
                    "provider": "continuum",
                    "status": "ready",
                    "vm_id": "vm-123",
                    "ide_url": "https://ide.example/job-123",
                    "preview_url": "https://preview.example/job-123"
                },
                "status": "ready"
            }))
        }

        let app = Router::new()
            .route("/api/health", get(health))
            .route("/api/login", post(login))
            .route(
                "/api/jobs/{job_id}/requirements/progress",
                get(requirements_progress),
            )
            .route(
                "/api/jobs/{job_id}/requirements/summary",
                get(requirements_summary),
            )
            .route("/api/jobs/{job_id}/workspace", get(workspace))
            .route("/api/jobs/{job_id}", get(job_detail));

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind refiner");
        let addr = listener.local_addr().expect("refiner local addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve refiner mock");
        });
        (format!("http://{}", addr), handle)
    }

    async fn spawn_mock_gail(approved: bool) -> (String, tokio::task::JoinHandle<()>) {
        async fn health() -> Json<Value> {
            Json(json!({"ok": true, "service": "gail"}))
        }

        let app = Router::new()
            .route("/healthz", get(health))
            .route(
                "/v1/llm/complete",
                post(move |Json(_request): Json<Value>| async move {
                    Json(json!({
                        "request_id": "approval-1",
                        "text": if approved {
                            "{\"approved\":true,\"confidence\":0.93,\"risk_level\":\"medium\",\"reason\":\"Scoped change with clear verification and no destructive actions.\",\"required_actions\":[],\"schedule_now\":true}"
                        } else {
                            "{\"approved\":false,\"confidence\":0.88,\"risk_level\":\"high\",\"reason\":\"Scope is too broad for autonomous execution.\",\"required_actions\":[\"narrow the change\"],\"schedule_now\":false}"
                        },
                        "provider": "test-provider",
                        "model": "test-model",
                        "latency_ms": 12
                    }))
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind gail");
        let addr = listener.local_addr().expect("gail local addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve gail mock");
        });
        (format!("http://{}", addr), handle)
    }

    async fn spawn_mock_continuum() -> (String, tokio::task::JoinHandle<()>) {
        async fn health() -> Json<Value> {
            Json(json!({
                "success": true,
                "message": "nmc_server is healthy.",
                "data": {
                    "service": "nmc_server",
                    "status": "ok",
                    "version": "0.1.0",
                }
            }))
        }

        async fn tracey_agents() -> Json<Value> {
            Json(json!({
                "success": true,
                "data": {
                    "summary": {
                        "total": 2,
                        "healthy": 1,
                        "degraded": 1,
                        "offline": 0,
                        "stale": 0,
                        "unknown": 0
                    },
                    "stale_after_seconds": 90,
                    "probe_watch_summary": {
                        "alerts": 2,
                        "high_alerts": 1,
                        "alerted_surfaces": 1
                    },
                    "agents": [
                        {
                            "agent_id": "tracey-node-1",
                            "cluster": "prod",
                            "zone": "zone-a",
                            "rack": "rack-1",
                            "host": "node-1",
                            "status": "healthy",
                            "version": "2026.04.23",
                            "stale": false,
                            "last_seen_seconds_ago": 5,
                            "probe_watch": {
                                "alerts": 0,
                                "high_alerts": 0
                            },
                            "metrics": {
                                "cpu_pct": 18.2,
                                "mem_pct": 41.0,
                                "queue_depth": 1
                            }
                        },
                        {
                            "agent_id": "tracey-node-2",
                            "cluster": "prod",
                            "zone": "zone-b",
                            "rack": "rack-2",
                            "host": "node-2",
                            "status": "degraded",
                            "version": "2026.04.23",
                            "stale": false,
                            "last_seen_seconds_ago": 9,
                            "probe_watch": {
                                "alerts": 2,
                                "high_alerts": 1
                            },
                            "metrics": {
                                "cpu_pct": 77.0,
                                "mem_pct": 83.0,
                                "queue_depth": 6
                            }
                        }
                    ]
                }
            }))
        }

        async fn tracey_fleet() -> Json<Value> {
            Json(json!({
                "success": true,
                "data": {
                    "summary": {
                        "healthy": 1,
                        "degraded": 1,
                        "offline": 0,
                        "stale": 0,
                        "probe_alerts": 2,
                        "probe_high_alerts": 1
                    },
                    "zone_breakdown": [
                        {"zone": "zone-a", "status": "healthy"},
                        {"zone": "zone-b", "status": "degraded"}
                    ],
                    "racks": [
                        {"rack": "rack-1", "zone": "zone-a", "status": "healthy", "agents_total": 1, "healthy": 1, "degraded": 0, "offline": 0},
                        {"rack": "rack-2", "zone": "zone-b", "status": "degraded", "agents_total": 1, "healthy": 0, "degraded": 1, "offline": 0}
                    ],
                    "recent_actions": [
                        {"action": "hold_loader_promotion", "agent_id": "tracey-node-2"}
                    ]
                }
            }))
        }

        async fn tracey_analytics() -> Json<Value> {
            Json(json!({
                "success": true,
                "data": {
                    "summary": {
                        "agents_total": 2,
                        "current_healthy": 1,
                        "current_offline": 0
                    },
                    "agents": [
                        {"agent_id": "tracey-node-1", "status": "healthy", "healthy": true, "offline": false, "degraded": false, "compromise_risk": 0.22},
                        {"agent_id": "tracey-node-2", "status": "degraded", "healthy": false, "offline": false, "degraded": true, "compromise_risk": 0.91}
                    ],
                    "series": [
                        {"ts": 1713873540000u64, "probe_alerts": 0},
                        {"ts": 1713873600000u64, "probe_alerts": 2}
                    ]
                }
            }))
        }

        async fn tracey_assessment_fleet() -> Json<Value> {
            Json(json!({
                "success": true,
                "data": {
                    "mirror": {
                        "status": "ok"
                    },
                    "progress": {
                        "completed_slices": 8,
                        "expected_slices": 8
                    },
                    "communication": {
                        "duplicates": 0
                    },
                    "agents": [
                        {
                            "agent_id": "tracey-node-2",
                            "status": "degraded",
                            "compromise_score": 0.91,
                            "kev_count": 1,
                            "cve_count": 3,
                            "completed_slices": 4,
                            "expected_slices": 4
                        },
                        {
                            "agent_id": "tracey-node-1",
                            "status": "healthy",
                            "compromise_score": 0.22,
                            "kev_count": 0,
                            "cve_count": 0,
                            "completed_slices": 4,
                            "expected_slices": 4
                        }
                    ]
                }
            }))
        }

        let app = Router::new()
            .route("/health", get(health))
            .route("/tracey/agents", get(tracey_agents))
            .route("/tracey/fleet", get(tracey_fleet))
            .route("/tracey/analytics", get(tracey_analytics))
            .route("/tracey/assessment/fleet", get(tracey_assessment_fleet));

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind continuum");
        let addr = listener.local_addr().expect("continuum local addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve continuum mock");
        });
        (format!("http://{}", addr), handle)
    }

    async fn spawn_mock_tracey() -> (String, tokio::task::JoinHandle<()>) {
        async fn status() -> Json<Value> {
            Json(json!({
                "ts_ms": 1713873600000u64,
                "agent_id": "tracey-node-1",
                "agent_version": "2026.04.23",
                "status": "ok",
                "posture": "guarded",
                "continuum_loop": {
                    "mode": "hold",
                    "next_action": "hold untrusted loader promotions",
                    "overall_score": 0.64,
                    "readiness_score": 0.58,
                    "placement_score": 0.62,
                    "compromise_risk": 0.22,
                    "fuzzy_confidence": 0.71
                },
                "loader_threats": {
                    "summary": {
                        "blocked_provider_count": 1,
                        "blocked_artifact_count": 0,
                        "highest_provider_risk": 0.91,
                        "highest_artifact_risk": 0.14,
                        "remote_reporters": 2
                    }
                }
            }))
        }

        async fn loader_status() -> Json<Value> {
            Json(json!({
                "ts_ms": 1713873600000u64,
                "agent_id": "tracey-node-1",
                "version": "2026.04.23",
                "channel": "production",
                "distributable": false,
                "pending_rollback": true,
                "rollback_previous_version": "2026.04.22",
                "loader_threats": {
                    "summary": {
                        "blocked_provider_count": 1,
                        "blocked_artifact_count": 0,
                        "highest_provider_risk": 0.91,
                        "highest_artifact_risk": 0.14,
                        "remote_reporters": 2
                    }
                }
            }))
        }

        let app = Router::new()
            .route("/status", get(status))
            .route("/loader/status", get(loader_status));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tracey");
        let addr = listener.local_addr().expect("tracey local addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve tracey mock");
        });
        (format!("http://{}", addr), handle)
    }

    #[test]
    fn dora_metrics_use_production_stage_history() {
        let mut production_item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("promote:gail".to_string()),
            title: "Promote Gail".to_string(),
            summary: "Advance Gail to production".to_string(),
            target_service: Some("gail".to_string()),
            delivery_stage: Some(DeliveryStage::Production),
            validated_stages: vec![
                DeliveryStage::Development,
                DeliveryStage::Testing,
                DeliveryStage::Integration,
                DeliveryStage::IntegrationTesting,
                DeliveryStage::Uat,
            ],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::Scheduled),
            priority: Some(80),
            progress_pct: Some(80),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        production_item.created_at = now_utc() - ChronoDuration::hours(48);

        let mut success = WorkExecution::new(
            production_item.id,
            Some("gail".to_string()),
            DeliveryStage::Production,
            RolloutStrategy::Canary,
        );
        success.status = ExecutionStatus::Success;
        success.started_at = now_utc() - ChronoDuration::hours(2);
        success.updated_at = now_utc() - ChronoDuration::hours(1);
        success.finished_at = Some(now_utc() - ChronoDuration::hours(1));

        let mut failed_item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("promote:tracey".to_string()),
            title: "Promote Tracey".to_string(),
            summary: "Advance Tracey to production".to_string(),
            target_service: Some("tracey".to_string()),
            delivery_stage: Some(DeliveryStage::Production),
            validated_stages: vec![
                DeliveryStage::Development,
                DeliveryStage::Testing,
                DeliveryStage::Integration,
                DeliveryStage::IntegrationTesting,
                DeliveryStage::Uat,
            ],
            rollout_strategy: Some(RolloutStrategy::RedGreen),
            status: Some(WorkStatus::Scheduled),
            priority: Some(80),
            progress_pct: Some(80),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        failed_item.created_at = now_utc() - ChronoDuration::hours(72);

        let mut failed = WorkExecution::new(
            failed_item.id,
            Some("tracey".to_string()),
            DeliveryStage::Production,
            RolloutStrategy::RedGreen,
        );
        failed.status = ExecutionStatus::Failure;
        failed.started_at = now_utc() - ChronoDuration::hours(10);
        failed.updated_at = now_utc() - ChronoDuration::hours(9);
        failed.finished_at = Some(now_utc() - ChronoDuration::hours(9));

        let mut recovery = WorkExecution::new(
            failed_item.id,
            Some("tracey".to_string()),
            DeliveryStage::Production,
            RolloutStrategy::Canary,
        );
        recovery.status = ExecutionStatus::Success;
        recovery.started_at = now_utc() - ChronoDuration::hours(4);
        recovery.updated_at = now_utc() - ChronoDuration::hours(3);
        recovery.finished_at = Some(now_utc() - ChronoDuration::hours(3));

        let metrics = compute_dora_metrics(
            &[production_item, failed_item],
            &[success, failed, recovery],
            &[],
            30,
        );

        assert_eq!(metrics.attempted_production_deployments, 3);
        assert_eq!(metrics.successful_production_deployments, 2);
        assert!(metrics.deployment_frequency_per_day > 0.0);
        assert!((metrics.change_failure_rate_pct - 33.33333333333333).abs() < 0.0001);
        assert!((metrics.correlated_change_failure_rate_pct - 33.33333333333333).abs() < 0.0001);
        assert_eq!(metrics.incident_linked_production_deployments, 0);
        assert_eq!(metrics.bug_linked_production_deployments, 0);
        assert_eq!(metrics.mean_time_to_restore_hours, Some(6.0));
        assert!(metrics.lead_time_hours_average.is_some());
        assert!(metrics.lead_time_hours_median.is_some());
    }

    #[test]
    fn dora_metrics_correlate_bug_and_incident_links() {
        let mut production_item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("promote:conductor".to_string()),
            title: "Promote Conductor".to_string(),
            summary: "Advance Conductor to production".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::Production),
            validated_stages: vec![
                DeliveryStage::Development,
                DeliveryStage::Testing,
                DeliveryStage::Integration,
                DeliveryStage::IntegrationTesting,
                DeliveryStage::Uat,
            ],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::Scheduled),
            priority: Some(90),
            progress_pct: Some(90),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"finding_key": "repository_test_baseline:conductor"}),
            depends_on: vec![],
            source: Some("planner".to_string()),
            scheduled_for: None,
        });
        production_item.created_at = now_utc() - ChronoDuration::hours(24);

        let mut success = WorkExecution::new(
            production_item.id,
            Some("conductor".to_string()),
            DeliveryStage::Production,
            RolloutStrategy::Canary,
        );
        success.status = ExecutionStatus::Success;
        success.started_at = now_utc() - ChronoDuration::hours(2);
        success.updated_at = now_utc() - ChronoDuration::hours(1);
        success.finished_at = Some(now_utc() - ChronoDuration::hours(1));

        let bug = TraceabilityLink::from_new(
            Some(production_item.id),
            NewTraceabilityLink {
                execution_id: Some(success.id),
                finding_key: Some("repository_test_baseline:conductor".to_string()),
                system: "jira".to_string(),
                reference_type: "bug".to_string(),
                reference_key: "KAN-5".to_string(),
                title: Some("Correlated production bug".to_string()),
                status: Some("To Do".to_string()),
                url: None,
                metadata: json!({}),
            },
        );
        let incident = TraceabilityLink::from_new(
            Some(production_item.id),
            NewTraceabilityLink {
                execution_id: Some(success.id),
                finding_key: Some("repository_test_baseline:conductor".to_string()),
                system: "atlassian".to_string(),
                reference_type: "incident".to_string(),
                reference_key: "INC-12".to_string(),
                title: Some("Production incident".to_string()),
                status: Some("Open".to_string()),
                url: None,
                metadata: json!({}),
            },
        );

        let metrics = compute_dora_metrics(&[production_item], &[success], &[bug, incident], 30);

        assert_eq!(metrics.attempted_production_deployments, 1);
        assert_eq!(metrics.successful_production_deployments, 1);
        assert_eq!(metrics.change_failure_rate_pct, 0.0);
        assert_eq!(metrics.correlated_change_failure_rate_pct, 100.0);
        assert_eq!(metrics.bug_linked_production_deployments, 1);
        assert_eq!(metrics.incident_linked_production_deployments, 1);
    }

    #[test]
    fn terminal_refiner_jobs_back_off_successful_and_missing_history_polls() {
        let work_item_id = Uuid::new_v4();
        let mut execution = WorkExecution::new(
            work_item_id,
            Some("conductor".to_string()),
            DeliveryStage::Development,
            RolloutStrategy::Direct,
        );
        execution.refiner_job_id = Some("missing-job".to_string());
        execution.status = ExecutionStatus::Failure;

        let mut link = TraceabilityLink::from_new(
            Some(work_item_id),
            NewTraceabilityLink {
                execution_id: Some(execution.id),
                finding_key: None,
                system: "refiner".to_string(),
                reference_type: "job".to_string(),
                reference_key: "missing-job".to_string(),
                title: Some("Old Refiner job".to_string()),
                status: Some("failure".to_string()),
                url: None,
                metadata: json!({"last_sync_error": "not_found (status 404): job does not exist"}),
            },
        );

        assert!(
            !should_sync_refiner_execution(&execution, Some(&link)),
            "a missing terminal job should not be polled again on every five-minute sync"
        );

        link.updated_at -= ChronoDuration::hours(25);
        assert!(
            should_sync_refiner_execution(&execution, Some(&link)),
            "missing history should remain eligible for an occasional recovery check"
        );

        link.metadata = json!({});
        link.status = Some("completed".to_string());
        link.updated_at = now_utc();
        assert!(
            !should_sync_refiner_execution(&execution, Some(&link)),
            "a recently synchronized terminal job should not need another immediate refresh"
        );

        execution.status = ExecutionStatus::Running;
        assert!(
            should_sync_refiner_execution(&execution, Some(&link)),
            "active work must keep polling regardless of the previous terminal link"
        );
    }

    #[tokio::test]
    async fn sync_all_links_correlates_refiner_and_tracey_sources() {
        let (refiner_base_url, refiner_handle) = spawn_mock_refiner().await;
        let (tracey_base_url, tracey_handle) = spawn_mock_tracey().await;
        let (continuum_base_url, continuum_handle) = spawn_mock_continuum().await;

        let mut config = ConductorConfig::default();
        config.integrations.atlassian.enabled = false;
        config.integrations.refiner.base_url = Some(refiner_base_url.clone());
        config.integrations.refiner.username = Some("admin".to_string());
        config.integrations.refiner.password = Some("secret".to_string());
        config.integrations.refiner.sync_interval_seconds = 0;
        config.integrations.tracey.base_url = Some(tracey_base_url.clone());
        config.integrations.tracey.sync_interval_seconds = 0;
        config.integrations.continuum.base_url = Some(continuum_base_url.clone());
        config.integrations.continuum.sync_interval_seconds = 0;

        let repository = Arc::new(MemoryRepository::new());
        let client = build_http_client(2).expect("http client");
        let service = ConductorService::new(config, repository.clone(), client);

        let mut work_item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("tracey:rollout".to_string()),
            title: "Promote Tracey with evidence".to_string(),
            summary: "Correlate rollout and runtime signals for Tracey".to_string(),
            target_service: Some("tracey".to_string()),
            delivery_stage: Some(DeliveryStage::Production),
            validated_stages: vec![
                DeliveryStage::Development,
                DeliveryStage::Testing,
                DeliveryStage::Integration,
                DeliveryStage::IntegrationTesting,
                DeliveryStage::Uat,
            ],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::Scheduled),
            priority: Some(95),
            progress_pct: Some(80),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec!["tracey".to_string()],
            plan: json!({"finding_key": "rollout:tracey"}),
            depends_on: vec![],
            source: Some("planner".to_string()),
            scheduled_for: None,
        });
        work_item.created_at = now_utc() - ChronoDuration::hours(36);
        repository
            .upsert_work_item(&work_item)
            .await
            .expect("insert work item");

        let mut execution = WorkExecution::new(
            work_item.id,
            Some("tracey".to_string()),
            DeliveryStage::Production,
            RolloutStrategy::Canary,
        );
        execution.refiner_job_id = Some("job-123".to_string());
        execution.status = ExecutionStatus::Success;
        execution.request_payload = json!({
            "workflow": "project_solver",
            "project_name": "Tracey rollout validation",
            "project_root": "/repo/tracey",
            "repo_url": "https://github.com/neuralmimicry/tracey",
            "repo_branch": "main",
            "work_branch": "conductor/tracey-rollout",
            "delivery_stage": "production",
            "validated_stages": ["development", "testing", "integration", "integration_testing", "uat"],
            "rollout_strategy": "canary",
            "rollout": {
                "strategy": "canary",
                "canary_percentage": 10
            }
        });
        execution.verification = json!({"passed": true});
        execution.finished_at = Some(now_utc() - ChronoDuration::minutes(30));
        execution.updated_at = now_utc() - ChronoDuration::minutes(30);
        repository
            .upsert_work_execution(&execution)
            .await
            .expect("insert execution");

        let result = service
            .sync_all_links(TraceabilitySyncRequest {
                systems: vec!["refiner".to_string(), "tracey".to_string()],
            })
            .await
            .expect("sync should succeed");

        assert!(
            result.errors.is_empty(),
            "unexpected sync errors: {:?}",
            result.errors
        );
        assert!(result.synced_systems.iter().any(|value| value == "refiner"));
        assert!(result.synced_systems.iter().any(|value| value == "tracey"));

        let job_link = result
            .links
            .iter()
            .find(|link| link.system == "refiner" && link.reference_type == "job")
            .expect("refiner job link");
        assert_eq!(job_link.reference_key, "job-123");
        assert!(
            job_link
                .url
                .as_deref()
                .is_some_and(|value| value.ends_with("/api/jobs/job-123"))
        );

        let requirements_link = result
            .links
            .iter()
            .find(|link| link.system == "refiner" && link.reference_type == "requirements")
            .expect("refiner requirements link");
        assert_eq!(
            requirements_link.metadata["progress"]["completed"],
            json!(12)
        );
        assert_eq!(requirements_link.metadata["summary"]["total"], json!(12));

        let incident_link = result
            .links
            .iter()
            .find(|link| {
                link.system == "tracey"
                    && link.reference_type == "incident"
                    && link.reference_key == "incident:agent:tracey-node-2"
            })
            .expect("tracey incident link");
        assert_eq!(incident_link.status.as_deref(), Some("open"));
        assert_eq!(incident_link.execution_id, Some(execution.id));
        assert_eq!(
            incident_link.metadata["agent"]["agent_id"],
            json!("tracey-node-2")
        );

        let rollback_link = result
            .links
            .iter()
            .find(|link| link.system == "tracey" && link.reference_type == "rollback")
            .expect("tracey rollback link");
        assert_eq!(rollback_link.status.as_deref(), Some("pending"));
        assert_eq!(
            rollback_link.metadata["rollback_previous_version"],
            json!("2026.04.22")
        );

        let fleet_link = result
            .links
            .iter()
            .find(|link| link.system == "tracey" && link.reference_type == "fleet")
            .expect("tracey fleet link");
        assert_eq!(fleet_link.status.as_deref(), Some("critical"));
        assert_eq!(
            fleet_link.metadata["agents"]["summary"]["degraded"],
            json!(1)
        );

        let compromise_link = result
            .links
            .iter()
            .find(|link| link.system == "tracey" && link.reference_type == "compromise")
            .expect("tracey compromise link");
        assert_eq!(compromise_link.reference_key, "compromise:tracey-node-2");
        assert_eq!(compromise_link.status.as_deref(), Some("critical"));

        refiner_handle.abort();
        tracey_handle.abort();
        continuum_handle.abort();
    }

    #[tokio::test]
    async fn ai_approval_cycle_approves_and_schedules_reviewed_work() {
        let (gail_base_url, gail_handle) = spawn_mock_gail(true).await;

        let mut config = ConductorConfig::default();
        config.execution.enabled = false;
        config.integrations.atlassian.enabled = false;
        config.integrations.gail.base_url = Some(gail_base_url.clone());
        config.policy.ai_approvals_enabled = true;
        config.policy.ai_approval_max_items_per_cycle = 1;

        let repository = Arc::new(MemoryRepository::new());
        let service_snapshot = ServiceSnapshot {
            service_key: "gail".to_string(),
            display_name: "Gail".to_string(),
            kind: "tenant_service".to_string(),
            role_name: "continuum_tenant_gail".to_string(),
            playbooks: vec![],
            host_targets: vec![],
            hosts: vec![],
            namespace: Some("gail".to_string()),
            service_name: Some("gail".to_string()),
            deployment_environment: Some(DeliveryStage::Development),
            internal_url: Some(gail_base_url.clone()),
            public_url: None,
            repo_path: Some("/tmp/gail".to_string()),
            repo_url: Some("https://github.com/neuralmimicry/gail".to_string()),
            repo_branch: None,
            health: crate::models::ServiceHealth::Healthy,
            capabilities: vec!["crypto_trading".to_string()],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({}),
            discovered_at: now_utc(),
            updated_at: now_utc(),
        };
        repository
            .replace_service_snapshots(&[service_snapshot])
            .await
            .expect("services");

        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("gail:trading".to_string()),
            title: "Improve Gail trading".to_string(),
            summary: "Tighten Gail's crypto trading controls".to_string(),
            target_service: Some("gail".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Direct),
            status: Some(WorkStatus::Planned),
            priority: Some(90),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: false,
            verification_required: Some(true),
            tags: vec!["gail".to_string(), "trading".to_string()],
            plan: json!({"action": "tighten_trading_controls"}),
            depends_on: vec![],
            source: Some("planner".to_string()),
            scheduled_for: None,
        });
        repository.upsert_work_item(&item).await.expect("work item");

        // A denied high-priority item must not starve the next review when
        // the configured batch size is one.
        let mut denied_item = item.clone();
        denied_item.id = Uuid::new_v4();
        denied_item.priority = 100;
        denied_item.status = WorkStatus::OnHold;
        denied_item.approval_metadata = json!({
            "verdict": "denied",
            "fingerprint": crate::approvals::work_item_approval_fingerprint(&denied_item),
        });
        repository
            .upsert_work_item(&denied_item)
            .await
            .expect("denied work item");

        let http = build_http_client(2).expect("http client");
        let service = ConductorService::new(config, repository.clone(), http);
        let approved = service
            .run_ai_approval_cycle()
            .await
            .expect("approval cycle");
        assert_eq!(approved, 1);

        let updated = repository
            .get_work_item(item.id)
            .await
            .expect("fetch")
            .expect("updated");
        assert!(updated.execution_approved);
        assert_eq!(updated.status, WorkStatus::Scheduled);
        assert_eq!(
            updated.approval_metadata["verdict"].as_str(),
            Some("approved")
        );

        gail_handle.abort();
    }

    /// CONDUCTOR-G05: the approval cycle used to write the copy it read
    /// before the (minutes-long) Gail call, undoing any change made during
    /// the review.  An admin override set mid-review must survive and the
    /// stale verdict must be discarded.
    #[tokio::test]
    async fn ai_approval_cycle_does_not_overwrite_changes_made_during_review() {
        for change in ["admin_override", "scope"] {
            let repository = Arc::new(MemoryRepository::new());
            let item = WorkItem::from_new(NewWorkItem {
                dedupe_key: Some("gail:trading".to_string()),
                title: "Improve Gail trading".to_string(),
                summary: "Tighten Gail's crypto trading controls".to_string(),
                target_service: Some("gail".to_string()),
                delivery_stage: Some(DeliveryStage::Development),
                validated_stages: vec![],
                rollout_strategy: Some(RolloutStrategy::Direct),
                status: Some(WorkStatus::Planned),
                priority: Some(90),
                progress_pct: Some(0),
                admin_override: false,
                execution_approved: false,
                verification_required: Some(true),
                tags: vec!["gail".to_string()],
                plan: json!({"action": "tighten_trading_controls"}),
                depends_on: vec![],
                source: Some("planner".to_string()),
                scheduled_for: None,
            });
            repository.upsert_work_item(&item).await.expect("work item");

            // Gail mock that changes the item while "deciding", then approves.
            let mock_repository = repository.clone();
            let item_id = item.id;
            let app = Router::new()
                .route("/healthz", get(|| async { Json(json!({"ok": true})) }))
                .route(
                "/v1/llm/complete",
                post(move |Json(_request): Json<Value>| {
                    let repository = mock_repository.clone();
                    async move {
                        let patch = if change == "admin_override" {
                            crate::models::WorkItemPatch {
                                admin_override: Some(true),
                                note: Some("admin took over".to_string()),
                                ..crate::models::WorkItemPatch::default()
                            }
                        } else {
                            crate::models::WorkItemPatch {
                                plan: Some(json!({"action": "rewrite_trading_engine"})),
                                ..crate::models::WorkItemPatch::default()
                            }
                        };
                        repository
                            .patch_work_item(item_id, patch)
                            .await
                            .expect("concurrent change");
                        Json(json!({
                            "request_id": "approval-race",
                            "text": "{\"approved\":true,\"confidence\":0.95,\"risk_level\":\"low\",\"reason\":\"ok\",\"required_actions\":[],\"schedule_now\":true}",
                            "provider": "test-provider",
                            "model": "test-model",
                            "latency_ms": 1
                        }))
                    }
                }),
            );
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind gail");
            let gail_base_url = format!("http://{}", listener.local_addr().expect("addr"));
            let gail_handle = tokio::spawn(async move {
                axum::serve(listener, app).await.expect("serve gail mock");
            });

            let mut config = ConductorConfig::default();
            config.execution.enabled = false;
            config.integrations.atlassian.enabled = false;
            config.integrations.gail.base_url = Some(gail_base_url);
            config.policy.ai_approvals_enabled = true;
            let service = ConductorService::new(
                config,
                repository.clone(),
                build_http_client(2).expect("http client"),
            );
            let approved = service
                .run_ai_approval_cycle()
                .await
                .expect("approval cycle");
            assert_eq!(approved, 0, "{change}: the stale verdict is discarded");

            let stored = repository
                .get_work_item(item.id)
                .await
                .expect("fetch")
                .expect("item");
            assert!(!stored.execution_approved, "{change}");
            assert_eq!(stored.approval_metadata, json!({}), "{change}");
            assert_eq!(stored.status, WorkStatus::Planned, "{change}");
            if change == "admin_override" {
                assert!(stored.admin_override, "the admin override survives");
            } else {
                assert_eq!(stored.plan["action"], json!("rewrite_trading_engine"));
            }
            gail_handle.abort();
        }
    }

    #[tokio::test]
    async fn ai_approval_cycle_reviews_policy_allowed_unapproved_work() {
        let (gail_base_url, gail_handle) = spawn_mock_gail(true).await;

        let mut config = ConductorConfig::default();
        config.execution.enabled = false;
        config.integrations.atlassian.enabled = false;
        config.integrations.gail.base_url = Some(gail_base_url);
        config.policy.protected_services = vec![];
        config.policy.protected_repo_roots = vec![];
        config.policy.ai_approvals_enabled = true;

        let repository = Arc::new(MemoryRepository::new());
        let service_snapshot = ServiceSnapshot {
            service_key: "conductor".to_string(),
            display_name: "Conductor".to_string(),
            kind: "tenant_service".to_string(),
            role_name: "continuum_tenant_conductor".to_string(),
            playbooks: vec![],
            host_targets: vec![],
            hosts: vec![],
            namespace: Some("conductor".to_string()),
            service_name: Some("conductor".to_string()),
            deployment_environment: Some(DeliveryStage::Development),
            internal_url: None,
            public_url: None,
            repo_path: Some(
                config
                    .discovery
                    .repo_hints
                    .conductor_repo
                    .display()
                    .to_string(),
            ),
            repo_url: Some("https://github.com/neuralmimicry/gail".to_string()),
            repo_branch: None,
            health: crate::models::ServiceHealth::Healthy,
            capabilities: vec!["self_governance".to_string()],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({}),
            discovered_at: now_utc(),
            updated_at: now_utc(),
        };
        repository
            .replace_service_snapshots(&[service_snapshot])
            .await
            .expect("services");

        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("conductor:self-test".to_string()),
            title: "Restore Conductor self-test baseline".to_string(),
            summary: "Conductor self-tests are failing or incomplete.".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Direct),
            status: Some(WorkStatus::Planned),
            priority: Some(100),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: false,
            verification_required: Some(true),
            tags: vec!["conductor".to_string(), "quality".to_string()],
            plan: json!({"action": "restore_self_test_baseline"}),
            depends_on: vec![],
            source: Some("planner".to_string()),
            scheduled_for: None,
        });
        repository.upsert_work_item(&item).await.expect("work item");

        let http = build_http_client(2).expect("http client");
        let service = ConductorService::new(config, repository.clone(), http);
        let approved = service
            .run_ai_approval_cycle()
            .await
            .expect("approval cycle");
        assert_eq!(approved, 1);

        let updated = repository
            .get_work_item(item.id)
            .await
            .expect("fetch")
            .expect("updated");
        assert!(updated.execution_approved);
        assert_eq!(updated.status, WorkStatus::Scheduled);
        assert_eq!(
            updated.approval_metadata["policy"]["verdict"].as_str(),
            Some("allowed")
        );

        gail_handle.abort();
    }

    /// The reviewer sees exactly what the executor will enforce: an item the
    /// repository safety policy blocks is not sent for approval, so it can
    /// never sit approved but unrunnable.
    #[tokio::test]
    async fn ai_approval_cycle_skips_items_the_executor_policy_blocks() {
        let (gail_base_url, gail_handle) = spawn_mock_gail(true).await;

        let mut config = ConductorConfig::default();
        config.execution.enabled = false;
        config.integrations.atlassian.enabled = false;
        config.integrations.gail.base_url = Some(gail_base_url);
        config.policy.protected_services = vec![];
        config.policy.protected_repo_roots = vec![];
        config.policy.ai_approvals_enabled = true;

        let repository = Arc::new(MemoryRepository::new());
        let service_snapshot = ServiceSnapshot {
            service_key: "conductor".to_string(),
            display_name: "Conductor".to_string(),
            kind: "tenant_service".to_string(),
            role_name: "continuum_tenant_conductor".to_string(),
            playbooks: vec![],
            host_targets: vec![],
            hosts: vec![],
            namespace: Some("conductor".to_string()),
            service_name: Some("conductor".to_string()),
            deployment_environment: Some(DeliveryStage::Integration),
            // No readiness endpoint: a protected live rollout is blocked.
            internal_url: None,
            public_url: None,
            repo_path: Some("/srv/fixture/conductor".to_string()),
            repo_url: None,
            repo_branch: None,
            health: crate::models::ServiceHealth::Healthy,
            capabilities: vec![],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({}),
            discovered_at: now_utc(),
            updated_at: now_utc(),
        };
        repository
            .replace_service_snapshots(&[service_snapshot])
            .await
            .expect("services");
        repository
            .replace_repository_snapshots(&[RepositorySnapshot {
                repo_key: "neuralmimicry/conductor".to_string(),
                name: "conductor".to_string(),
                owner: Some("neuralmimicry".to_string()),
                repo_url: Some("https://github.com/neuralmimicry/conductor".to_string()),
                local_path: Some("/srv/fixture/conductor".to_string()),
                default_branch: Some("main".to_string()),
                current_branch: None,
                language: Some("Rust".to_string()),
                frameworks: vec![],
                build_systems: vec!["cargo".to_string()],
                package_managers: vec![],
                runtime_type: Some("service".to_string()),
                deployment_type: Some("kubernetes".to_string()),
                purpose: None,
                criticality: "critical".to_string(),
                visibility: Some("public".to_string()),
                archived: false,
                linked_services: vec!["conductor".to_string()],
                dependencies: vec![],
                capabilities: vec![],
                inventory_sources: vec!["github_api".to_string()],
                metadata: json!({}),
                discovered_at: now_utc(),
                updated_at: now_utc(),
            }])
            .await
            .expect("repositories");

        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("conductor:integration-rollout".to_string()),
            title: "Roll Conductor out to integration".to_string(),
            summary: "Promote the validated change.".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::Integration),
            validated_stages: vec![DeliveryStage::Development, DeliveryStage::Testing],
            rollout_strategy: Some(RolloutStrategy::Direct),
            status: Some(WorkStatus::Planned),
            priority: Some(90),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: false,
            verification_required: Some(true),
            tags: vec!["conductor".to_string()],
            plan: json!({"action": "promote"}),
            depends_on: vec![],
            source: Some("planner".to_string()),
            scheduled_for: None,
        });
        repository.upsert_work_item(&item).await.expect("work item");

        let repositories = repository
            .list_repository_snapshots()
            .await
            .expect("repositories");
        let services = repository.list_service_snapshots().await.expect("services");
        assert!(matches!(
            evaluate_work_item_with_repositories(&config, &item, services.first(), &repositories)
                .verdict,
            crate::models::PolicyVerdict::Blocked
        ));

        let http = build_http_client(2).expect("http client");
        let service = ConductorService::new(config, repository.clone(), http);
        let approved = service
            .run_ai_approval_cycle()
            .await
            .expect("approval cycle");
        assert_eq!(approved, 0);

        let unchanged = repository
            .get_work_item(item.id)
            .await
            .expect("fetch")
            .expect("item");
        assert!(!unchanged.execution_approved);
        assert_eq!(unchanged.approval_metadata, json!({}));

        gail_handle.abort();
    }

    #[tokio::test]
    async fn self_test_cycle_queues_regression_work_item_on_failure() {
        let repo_dir = tempdir().expect("tempdir");
        fs::write(
            repo_dir.path().join("Cargo.toml"),
            "[package]\nname = \"conductor-self-test\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .expect("cargo");
        fs::create_dir_all(repo_dir.path().join("src")).expect("src");
        fs::write(
            repo_dir.path().join("src").join("main.rs"),
            "fn   main( ) { println!(\"broken formatting\"); }\n",
        )
        .expect("main");

        let mut config = ConductorConfig::default();
        config.execution.enabled = false;
        config.integrations.atlassian.enabled = false;
        config.self_test.enabled = true;
        config.self_test.auto_queue_regression_work_item = true;
        config.validation.max_commands = 1;
        config.discovery.repo_hints.conductor_repo = repo_dir.path().to_path_buf();

        let repository = Arc::new(MemoryRepository::new());
        let http = build_http_client(10).expect("http client");
        let service = ConductorService::new(config, repository.clone(), http);

        let healthy = service.run_self_test_cycle().await.expect("self test");
        assert!(!healthy);

        let work_item = repository
            .find_work_item_by_dedupe_key("conductor:self_test_regression")
            .await
            .expect("lookup")
            .expect("regression work item");
        assert_eq!(work_item.target_service.as_deref(), Some("conductor"));
        assert!(!work_item.execution_approved);
        assert_eq!(work_item.status, WorkStatus::Planned);
    }

    #[tokio::test]
    async fn approved_policy_blocked_protected_item_is_not_rescheduled() {
        let repository = Arc::new(MemoryRepository::new());
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("octobot:blocked-baseline".to_string()),
            title: "Establish a protected target baseline".to_string(),
            summary: "This item must remain held until the protected-target policy is satisfied."
                .to_string(),
            target_service: Some("octobot".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Direct),
            status: Some(WorkStatus::OnHold),
            priority: Some(100),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec!["protected".to_string()],
            plan: json!({"action": "baseline"}),
            depends_on: vec![],
            source: Some("test".to_string()),
            scheduled_for: None,
        });
        let mut item = item;
        item.approval_metadata = json!({
            "verdict": "approved",
            "schedule_now": true,
        });
        repository.upsert_work_item(&item).await.expect("work item");

        let mut config = ConductorConfig::default();
        config.policy.protected_services.push("octobot".to_string());
        let service = ConductorService::new(
            config,
            repository.clone(),
            build_http_client(2).expect("http client"),
        );
        assert_eq!(
            service.schedule_ready_approved_work_items().await.unwrap(),
            0
        );

        let current = repository
            .get_work_item(item.id)
            .await
            .expect("fetch")
            .expect("item");
        assert_eq!(current.status, WorkStatus::OnHold);
        assert!(current.execution_approved);
    }

    #[tokio::test]
    async fn development_work_for_protected_service_without_http_url_is_scheduled() {
        let repository = Arc::new(MemoryRepository::new());
        let mut item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("octobot:development-without-probe".to_string()),
            title: "Improve OctoBot tests".to_string(),
            summary: "Add a repository-level regression test.".to_string(),
            target_service: Some("octobot".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::Planned),
            priority: Some(100),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec!["octobot".to_string()],
            plan: json!({"action": "repository_test_baseline"}),
            depends_on: vec![],
            source: Some("test".to_string()),
            scheduled_for: None,
        });
        item.approval_metadata = json!({"approved": true, "schedule_now": true});
        repository.upsert_work_item(&item).await.expect("work item");
        repository
            .replace_service_snapshots(&[ServiceSnapshot {
                service_key: "octobot".to_string(),
                display_name: "OctoBot".to_string(),
                kind: "tenant_service".to_string(),
                role_name: "continuum_tenant_octobot".to_string(),
                playbooks: vec![],
                host_targets: vec![],
                hosts: vec![],
                namespace: Some("octobot".to_string()),
                service_name: Some("octobot".to_string()),
                deployment_environment: Some(DeliveryStage::Development),
                internal_url: None,
                public_url: None,
                repo_path: None,
                repo_url: Some("https://github.com/neuralmimicry/octobot".to_string()),
                repo_branch: None,
                health: crate::models::ServiceHealth::Healthy,
                capabilities: vec![],
                dependencies: vec![],
                storage_paths: vec![],
                raw_defaults: json!({}),
                probe: json!({}),
                discovered_at: now_utc(),
                updated_at: now_utc(),
            }])
            .await
            .expect("service snapshot");

        let mut config = ConductorConfig::default();
        config.policy.protected_services.push("octobot".to_string());
        let service = ConductorService::new(
            config,
            repository.clone(),
            build_http_client(2).expect("http client"),
        );

        assert_eq!(
            service.schedule_ready_approved_work_items().await.unwrap(),
            1
        );
        let current = repository
            .get_work_item(item.id)
            .await
            .expect("fetch")
            .expect("item");
        assert_eq!(current.status, WorkStatus::Scheduled);
        assert!(
            current
                .scheduled_for
                .is_some_and(|scheduled_for| { scheduled_for <= now_utc() })
        );
    }

    #[tokio::test]
    async fn automatic_scheduler_applies_repository_inventory_safety_policy() {
        let repository = Arc::new(MemoryRepository::new());
        let mut item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("aria:repository-inventory-policy".to_string()),
            title: "Improve Aria reliability tests".to_string(),
            summary: "Add a repository regression test for Aria.".to_string(),
            target_service: Some("aria".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Direct),
            status: Some(WorkStatus::Planned),
            priority: Some(100),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: false,
            verification_required: Some(true),
            tags: vec!["aria".to_string()],
            plan: json!({"action": "repository_test_baseline"}),
            depends_on: vec![],
            source: Some("planner".to_string()),
            scheduled_for: None,
        });
        item.approval_metadata = json!({"approved": true, "schedule_now": true});
        repository.upsert_work_item(&item).await.expect("work item");
        repository
            .replace_service_snapshots(&[ServiceSnapshot {
                service_key: "aria".to_string(),
                display_name: "Aria".to_string(),
                kind: "tenant_service".to_string(),
                role_name: "continuum_tenant_aria".to_string(),
                playbooks: vec![],
                host_targets: vec![],
                hosts: vec![],
                namespace: Some("aria".to_string()),
                service_name: Some("aria".to_string()),
                deployment_environment: Some(DeliveryStage::Development),
                internal_url: None,
                public_url: None,
                repo_path: None,
                repo_url: None,
                repo_branch: None,
                health: crate::models::ServiceHealth::Healthy,
                capabilities: vec![],
                dependencies: vec![],
                storage_paths: vec![],
                raw_defaults: json!({}),
                probe: json!({}),
                discovered_at: now_utc(),
                updated_at: now_utc(),
            }])
            .await
            .expect("service snapshot");
        repository
            .replace_repository_snapshots(&[RepositorySnapshot {
                repo_key: "neuralmimicry/aria".to_string(),
                name: "aria".to_string(),
                owner: Some("neuralmimicry".to_string()),
                repo_url: Some("https://github.com/neuralmimicry/aria".to_string()),
                local_path: None,
                default_branch: Some("main".to_string()),
                current_branch: Some("main".to_string()),
                language: Some("Rust".to_string()),
                frameworks: vec![],
                build_systems: vec!["cargo".to_string()],
                package_managers: vec!["cargo".to_string()],
                runtime_type: Some("native".to_string()),
                deployment_type: Some("kubernetes".to_string()),
                purpose: Some("Gail governance service".to_string()),
                criticality: "high".to_string(),
                visibility: Some("public".to_string()),
                archived: false,
                linked_services: vec!["aria".to_string()],
                dependencies: vec![],
                capabilities: vec![],
                inventory_sources: vec!["test".to_string()],
                metadata: json!({}),
                discovered_at: now_utc(),
                updated_at: now_utc(),
            }])
            .await
            .expect("repository snapshot");

        let mut config = ConductorConfig::default();
        config.policy.require_admin_approval = false;
        let service = ConductorService::new(
            config,
            repository.clone(),
            build_http_client(2).expect("http client"),
        );

        assert_eq!(
            service.schedule_ready_approved_work_items().await.unwrap(),
            1
        );
        let current = repository
            .get_work_item(item.id)
            .await
            .expect("fetch")
            .expect("item");
        assert_eq!(current.status, WorkStatus::Scheduled);
        assert!(current.execution_approved);
        assert_eq!(current.rollout_strategy, RolloutStrategy::Canary);
    }
    #[tokio::test]
    async fn reset_rca_resumes_after_conductor_restart_and_deduplicates_resolution() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let history_present = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let history = history_present.clone();
        let app = Router::new()
            .route("/health", get(|| async { Json(json!({"status":"ok","service":"nmc_server"})) }))
            .route("/devices/recovery-history", get(move || { let history=history.clone(); async move {
                Json(json!({"success":true,"data":{"truncated":false,"entries":if history.load(Ordering::SeqCst) {
                    vec![json!({"action":"reboot","request_id":"self-host-boot","device_id":"qc01","controller_id":"qc01-bmc","started_at_unix_ms":now_utc().timestamp_millis()-1000,"phase":"observed"})]
                } else {vec![]}}}))
            }}))
            .route("/devices/inventory", get(|| async {Json(json!({"success":true,"data":{"devices":[{"id":"qc01"}]}}))}))
            .route("/tracey/fleet", get(|| async {Json(json!({"success":true,"data":{"agents":[]}}))}))
            .route("/v1/llm/complete", post(move || {let counter=counter.clone(); async move {
                let n=counter.fetch_add(1,Ordering::SeqCst);
                if n==0 { return (StatusCode::SERVICE_UNAVAILABLE,Json(json!({"error":"Gail still recovering"}))); }
                (StatusCode::OK,Json(json!({"text":json!({"summary":"Abrupt outage; no crash dump. Storage fault is a hypothesis.","hypotheses":["Storage or platform failure remains unconfirmed"],"missing_evidence":["Panic trace"],"resolution_actions":[
                    {"title":"Retain bounded diagnostics","kind":"configuration","target_service":"conductor","requirements":"Add bounded persistent diagnostics and rollback","acceptance":["Replay test preserves pre-outage evidence"]},
                    {"title":"Inspect SATA path","kind":"hardware","target_service":"conductor","requirements":"Inspect cabling in maintenance window","acceptance":["SATA errors cease under observed load"]}
                ]}).to_string()})))
            }}));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let repository = Arc::new(MemoryRepository::new());
        let mut config = ConductorConfig::default();
        config.integrations.continuum.base_url = Some(base.clone());
        config.integrations.continuum.timeout_seconds = 1;
        config.integrations.gail.enabled = true;
        config.integrations.gail.base_url = Some(base);
        config.host_recovery.automatic_restart_investigations = true;
        let mut own_host = conductor_self_test_service(&config, None);
        own_host.hosts = vec!["qc01".into()];
        repository
            .replace_service_snapshots(&[own_host])
            .await
            .unwrap();
        let service = ConductorService::new(
            config.clone(),
            repository.clone(),
            build_http_client(2).unwrap(),
        );
        service.review_recent_warm_restarts().await.unwrap();
        let pending = repository
            .find_work_item_by_dedupe_key("post-restart-review:self-host-boot")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending.status, WorkStatus::InOperation);
        assert!(pending.execution_approved);
        assert_eq!(pending.plan["review_complete"], false);
        // The original audit can rotate while Conductor's host is down.
        history_present.store(false, Ordering::SeqCst);
        drop(service);
        let recovered =
            ConductorService::new(config, repository.clone(), build_http_client(2).unwrap());
        recovered.review_recent_warm_restarts().await.unwrap();
        recovered.review_recent_warm_restarts().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let items = repository.list_work_items().await.unwrap();
        assert_eq!(items.len(), 3);
        let parent = items
            .iter()
            .find(|i| i.dedupe_key.as_deref() == Some("post-restart-review:self-host-boot"))
            .unwrap();
        assert_eq!(parent.plan["analysis_complete"], true);
        assert_eq!(parent.plan["review_complete"], false);
        let hardware = items.iter().find(|i| i.plan["kind"] == "hardware").unwrap();
        assert_eq!(hardware.status, WorkStatus::OnHold);
        assert!(!hardware.execution_approved);
        assert!(!approval_dependency_blockers(hardware, &items).is_empty());
        let software = items
            .iter()
            .find(|i| i.plan["kind"] == "configuration")
            .unwrap();
        // A proposed repair waits for approval; finding a cause approves nothing.
        assert_eq!(software.status, WorkStatus::Planned);
        assert!(!software.execution_approved);
        assert!(software.scheduled_for.is_none());
        server.abort();
    }

    fn proposed_repair(kind: &str, stage: DeliveryStage) -> WorkItem {
        let mut item = crate::reset_rca::resolution_item(
            "restart-0001",
            "node-a",
            "reset-resolution:restart-0001:0123456789abcdef",
            &crate::reset_rca::Resolution {
                title: "Retain bounded diagnostics".to_string(),
                kind: kind.to_string(),
                target_service: Some("conductor".to_string()),
                requirements: "Add bounded persistent diagnostics and a way back".to_string(),
                acceptance: vec!["Replay test preserves the evidence".to_string()],
            },
            Some("conductor".to_string()),
            "Abrupt outage without a crash dump",
        )
        .unwrap();
        item.delivery_stage = stage;
        item
    }

    async fn repair_after_approval_cycle(
        answer: &str,
        kind: &str,
        stage: DeliveryStage,
        configure: impl FnOnce(&mut ConductorConfig),
    ) -> (WorkItem, usize) {
        item_after_approval_cycle(proposed_repair(kind, stage), answer, configure).await
    }

    /// An item after one approval cycle with a reviewer that gives `answer`.
    /// Returns the item and how often the reviewer was asked.
    async fn item_after_approval_cycle(
        item: WorkItem,
        answer: &str,
        configure: impl FnOnce(&mut ConductorConfig),
    ) -> (WorkItem, usize) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let asked = Arc::new(AtomicUsize::new(0));
        let counter = asked.clone();
        let text = answer.to_string();
        let app = Router::new().route(
            "/v1/llm/complete",
            post(move || {
                counter.fetch_add(1, Ordering::SeqCst);
                let text = text.clone();
                async move { Json(json!({"request_id": "review-1", "text": text})) }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let mut config = ConductorConfig::default();
        config.execution.enabled = false;
        config.integrations.atlassian.enabled = false;
        config.integrations.gail.enabled = true;
        config.integrations.gail.base_url = Some(base);
        config.policy.protected_services = vec![];
        config.policy.protected_repo_roots = vec![];
        config.policy.require_admin_approval = true;
        config.policy.ai_approvals_enabled = true;
        configure(&mut config);

        let repository = Arc::new(MemoryRepository::new());
        let mut target = conductor_self_test_service(&config, None);
        target.repo_url = Some("https://github.com/neuralmimicry/conductor".to_string());
        target.health = crate::models::ServiceHealth::Healthy;
        repository
            .replace_service_snapshots(&[target])
            .await
            .unwrap();
        repository.upsert_work_item(&item).await.unwrap();

        let service = ConductorService::new(
            config,
            repository.clone(),
            build_http_client(2).expect("http client"),
        );
        service.run_ai_approval_cycle().await.unwrap();
        server.abort();
        let item = repository.get_work_item(item.id).await.unwrap().unwrap();
        (item, asked.load(Ordering::SeqCst))
    }

    const REVIEW_YES: &str = r#"{"approved":true,"confidence":0.93,"risk_level":"low","reason":"ok","schedule_now":true}"#;
    const REVIEW_YES_LATER: &str = r#"{"approved":true,"confidence":0.93,"risk_level":"low","reason":"ok","schedule_now":false}"#;
    const REVIEW_YES_WITHOUT_TIME: &str =
        r#"{"approved":true,"confidence":0.93,"risk_level":"low","reason":"ok"}"#;
    const REVIEW_UNSURE: &str = r#"{"approved":true,"confidence":0.05,"risk_level":"low","reason":"unsure","schedule_now":false}"#;
    const REVIEW_NO: &str = r#"{"approved":false,"confidence":0.93,"risk_level":"high","reason":"too broad","schedule_now":false}"#;

    #[tokio::test]
    async fn restart_repair_starts_on_the_reviewers_approval_without_a_person() {
        for answer in [REVIEW_YES, REVIEW_YES_LATER, REVIEW_YES_WITHOUT_TIME] {
            let (item, asked) =
                repair_after_approval_cycle(answer, "code", DeliveryStage::Development, |_| {})
                    .await;
            assert_eq!(asked, 1, "{answer}");
            assert_eq!(item.status, WorkStatus::Scheduled, "{answer}");
            assert!(item.execution_approved, "{answer}");
            assert!(item.scheduled_for.is_some(), "{answer}");
            assert_eq!(item.approval_metadata["reviewed_by"], "gail", "{answer}");
        }
    }

    #[tokio::test]
    async fn restart_repair_that_the_reviewer_does_not_approve_stays_on_hold() {
        for answer in [REVIEW_NO, REVIEW_UNSURE] {
            let (item, asked) =
                repair_after_approval_cycle(answer, "code", DeliveryStage::Development, |_| {})
                    .await;
            assert_eq!(asked, 1, "{answer}");
            assert_eq!(item.status, WorkStatus::OnHold, "{answer}");
            assert!(!item.execution_approved, "{answer}");
            assert!(item.scheduled_for.is_none(), "{answer}");
            assert_eq!(item.approval_metadata["schedule_now"], false, "{answer}");
        }
    }

    #[tokio::test]
    async fn restart_repair_waits_while_reviews_are_off() {
        let (item, asked) =
            repair_after_approval_cycle(REVIEW_YES, "code", DeliveryStage::Development, |config| {
                config.policy.ai_approvals_enabled = false
            })
            .await;
        assert_eq!(asked, 0);
        assert_eq!(item.status, WorkStatus::Planned);
        assert!(!item.execution_approved);
    }

    #[tokio::test]
    async fn restart_repair_follows_automatic_execution_when_no_approval_is_required() {
        let (item, asked) =
            repair_after_approval_cycle(REVIEW_NO, "code", DeliveryStage::Development, |config| {
                config.policy.require_admin_approval = false
            })
            .await;
        assert_eq!(asked, 0);
        assert_eq!(item.status, WorkStatus::Scheduled);
        assert!(item.execution_approved);
        assert_eq!(item.approval_metadata["mode"], "automatic_execution");
    }

    /// A repeated run would end the same way, so neither the automatic
    /// approval nor the reviewer may start one.  A person may.
    #[tokio::test]
    async fn an_item_held_without_proof_waits_for_a_person() {
        let mut held = proposed_repair("code", DeliveryStage::Development);
        held.status = WorkStatus::OnHold;
        held.approval_metadata =
            json!({"mode": crate::approvals::NOT_PROVEN_MODE, "reason": "no build started"});
        for approval_required in [true, false] {
            let configure = |config: &mut ConductorConfig| {
                config.policy.require_admin_approval = approval_required
            };
            for status in [WorkStatus::OnHold, WorkStatus::Planned] {
                let mut item = held.clone();
                item.status = status;
                let (item, asked) = item_after_approval_cycle(item, REVIEW_YES, configure).await;
                assert_eq!(asked, 0, "{approval_required}");
                assert_eq!(item.status, status, "{approval_required}");
                assert!(!item.execution_approved, "{approval_required}");
            }
            let mut item = held.clone();
            item.apply_patch(crate::models::WorkItemPatch {
                execution_approved: Some(true),
                ..crate::models::WorkItemPatch::default()
            });
            assert!(!crate::approvals::is_held_as_not_proven(&item));
            if !approval_required {
                let (item, _) = item_after_approval_cycle(item, REVIEW_YES, configure).await;
                assert_eq!(item.status, WorkStatus::Scheduled);
            } else {
                let (item, asked) = item_after_approval_cycle(item, REVIEW_NO, configure).await;
                assert_eq!(asked, 0);
                assert_eq!(item.status, WorkStatus::Scheduled);
            }
        }
    }

    /// Stored as blocked, but not a failed rollout.
    #[test]
    fn a_run_without_proof_is_reported_as_not_proven() {
        let mut execution = WorkExecution::new(
            uuid::Uuid::new_v4(),
            None,
            DeliveryStage::Production,
            crate::models::RolloutStrategy::Canary,
        );
        execution.mark_status(crate::models::ExecutionStatus::Blocked);
        for (not_proven, word) in [
            (json!(null), "failed"),
            (json!("no build started"), "not_proven"),
        ] {
            execution.verification = json!({"passed": false, "not_proven": not_proven});
            assert_eq!(derive_refiner_rollout_status("completed", &execution), word);
        }
    }

    #[tokio::test]
    async fn physical_maintenance_never_starts_by_itself() {
        for approval_required in [true, false] {
            let (item, _) = repair_after_approval_cycle(
                REVIEW_YES,
                "hardware",
                DeliveryStage::Development,
                |config| config.policy.require_admin_approval = approval_required,
            )
            .await;
            assert_eq!(item.status, WorkStatus::OnHold, "{approval_required}");
            assert!(item.scheduled_for.is_none(), "{approval_required}");
        }
    }

    /// An ordinary item and a release stage keep the reviewer's "not now".
    #[test]
    fn only_repairs_before_a_release_stage_start_on_approval_alone() {
        let action = crate::reset_rca::Resolution {
            title: "Retain bounded diagnostics".to_string(),
            kind: "code".to_string(),
            target_service: None,
            requirements: "Add bounded persistent diagnostics".to_string(),
            acceptance: vec!["Replay test preserves the evidence".to_string()],
        };
        let mut item =
            crate::reset_rca::resolution_item("r", "node-a", "k", &action, None, "e").unwrap();
        assert_eq!(item.status, WorkStatus::OnHold, "no known target");
        for (stage, expected) in [
            (DeliveryStage::Development, true),
            (DeliveryStage::Integration, true),
            (DeliveryStage::Uat, false),
            (DeliveryStage::Production, false),
        ] {
            item.delivery_stage = stage;
            assert_eq!(crate::reset_rca::starts_on_approval(&item), expected);
        }
        item.delivery_stage = DeliveryStage::Development;
        item.source = "planner".to_string();
        assert!(!crate::reset_rca::starts_on_approval(&item));
    }

    #[tokio::test]
    async fn startup_restart_review_reads_host_logs_and_deduplicates_follow_up() {
        let app = Router::new()
            .route("/health", get(|| async { Json(json!({"status":"ok","service":"nmc_server"})) }))
            .route("/devices/recovery-history", get(|| async { Json(json!({"success":true,"data":{
                "truncated":false,"entries":[{"action":"warm_restart","request_id":"warm-restart-review-0001","device_id":"qc01",
                    "started_at_unix_ms":now_utc().timestamp_millis()-1000,"phase":"complete","verified":true}]
            }})) }))
            .route("/devices/inventory", get(|| async { Json(json!({"success":true,"data":{"devices":[{"id":"qc01"}]}})) }))
            .route("/tracey/fleet", get(|| async { Json(json!({"success":true,"data":{"agents":[{"host":"qc01","agent_id":"tracey-qc01"}]}})) }))
            .route("/tracey/agents/tracey-qc01/analysis", get(|| async { Json(json!({"success":true,"data":{
                "agent":{"host":"qc01"},"logs":[{"ts_ms":now_utc().timestamp_millis()-1500,
                    "level":"error","category":"journal","message":"OOM killed postgres"}]
            }})) }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let repository = Arc::new(MemoryRepository::new());
        let mut config = ConductorConfig::default();
        config.integrations.continuum.base_url = Some(base);
        config.integrations.continuum.timeout_seconds = 1;
        assert!(!config.host_recovery.enabled);
        let service =
            ConductorService::new(config, repository.clone(), build_http_client(1).unwrap());
        assert_eq!(service.review_recent_warm_restarts().await.unwrap(), 1);
        assert_eq!(service.review_recent_warm_restarts().await.unwrap(), 1);
        let items = repository.list_work_items().await.unwrap();
        assert_eq!(items.len(), 1);
        assert!(!items[0].execution_approved);
        assert_eq!(items[0].status, WorkStatus::Planned);
        assert_eq!(items[0].plan["review_complete"], false);
        assert_eq!(items[0].plan["host_log_review"]["examined"], 1);
        assert_eq!(
            items[0].plan["host_log_review"]["root_cause_confirmed"],
            false
        );
        assert!(items[0].tags.iter().any(|t| t == "recurrence-prevention"));
        let mut claimed = items[0].clone();
        claimed.status = WorkStatus::InOperation;
        claimed.execution_approved = true;
        claimed.progress_pct = 30;
        repository.upsert_work_item(&claimed).await.unwrap();
        assert_eq!(service.review_recent_warm_restarts().await.unwrap(), 0);
        let retained = repository.get_work_item(claimed.id).await.unwrap().unwrap();
        assert_eq!(retained.status, WorkStatus::InOperation);
        assert!(retained.execution_approved);
        assert_eq!(retained.progress_pct, 30);
        assert_eq!(retained.plan, claimed.plan);
        server.abort();
    }

    #[tokio::test]
    async fn missing_recovery_history_creates_a_durable_evidence_gap() {
        let app = Router::new().route(
            "/health",
            get(|| async { Json(json!({"status":"ok","service":"nmc_server"})) }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let repository = Arc::new(MemoryRepository::new());
        let mut config = ConductorConfig::default();
        config.integrations.continuum.base_url = Some(base);
        config.integrations.continuum.timeout_seconds = 1;
        let service =
            ConductorService::new(config, repository.clone(), build_http_client(1).unwrap());
        assert_eq!(service.review_recent_warm_restarts().await.unwrap(), 0);
        let items = repository.list_work_items().await.unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].status, WorkStatus::OnHold);
        assert!(!items[0].execution_approved);
        assert_eq!(items[0].plan["review_complete"], false);
        server.abort();
    }
}
