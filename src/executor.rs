use std::{
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow};
use chrono::Duration as ChronoDuration;
use futures::future;
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    config::ConductorConfig,
    integrations::{
        GitHubActionsEvidence, build_http_client, fetch_latest_github_actions_evidence,
        github_builds_unfinished, github_repository_coordinate, probe_service,
    },
    models::{
        ConductorEvent, DeliveryStage, ExecutionStatus, PolicyVerdict, RepositorySnapshot,
        RolloutStrategy, ServiceHealth, ServiceSnapshot, WorkExecution, WorkItem, WorkItemPatch,
        WorkStatus,
    },
    policy::{evaluate_work_item_with_repositories, policy_evaluation_to_value},
    recovery::deployment_dependency_blockers,
    repository::ConductorRepository,
    validation::{
        LEFT_TO_GITHUB, ProducedChange, failure_reasons, preview_independent_validation,
        run_independent_validation,
    },
};

pub type ExecutionEventCallback = Arc<dyn Fn(ConductorEvent) + Send + Sync>;

const REFINER_EXECUTION_PLAN_PATH: &str = "/api/execution/plan";

/// Output budget Conductor asks Refiner to give its execution plan.
///
/// Refiner's default is 900 tokens. The local pool runs reasoning models,
/// which spend that much before they write the plan JSON, so every provider
/// failed and Gail answered with its degraded safety fallback plan.
const EXECUTION_PLAN_MAX_OUTPUT_TOKENS: u32 = crate::GAIL_JSON_MAX_OUTPUT_TOKENS;

/// First wait before a work item whose plan came back degraded is tried
/// again; it doubles for each further degraded plan, up to the maximum.
const DEGRADED_PLAN_RETRY_BASE_SECONDS: i64 = 30 * 60;
const DEGRADED_PLAN_RETRY_MAX_SECONDS: i64 = 6 * 60 * 60;
const DEGRADED_PLAN_NOTE: &str = "execution plan was Gail's degraded safety fallback";
// Refiner's own default (900) is too small for the reasoning pool.
const _: () = assert!(EXECUTION_PLAN_MAX_OUTPUT_TOKENS >= 4_096);
const DEFAULT_REFINER_LLM_MAX_TOKENS: i64 = 16_384;
// Discovery and health integrations use a short timeout, but Refiner job
// payloads include bounded logs and metrics and can take longer to read while
// the solver is busy. Keep lifecycle polling from failing on that unrelated
// short integration timeout. The effective value is configured on the
// execution section so it can be aligned with Gail's fallback budget and
// Refiner's own upstream request timeout.
// Refiner persists terminal job metadata in more than one update.  A failed
// project run can therefore expose finished_at/exit_code before the produced
// commit is copied into repo_info.  Keep the terminal response open briefly
// so protected-target rollback has the exact commit identity it requires.
const REFINER_TERMINAL_COMMIT_REFRESH_ATTEMPTS: usize = 10;
const REFINER_TERMINAL_COMMIT_REFRESH_INTERVAL_SECONDS: u64 = 1;
const REFINER_POLL_TRANSIENT_RETRY_LIMIT: usize = 4;
const REFINER_POLL_TRANSIENT_RETRY_BASE_SECONDS: u64 = 1;
// A newly submitted Refiner job can be visible on the POST-serving worker
// before its first GET is visible through the selected edge or shared job
// index.  Give that short publication window a bounded retry grace period;
// missing jobs after the grace period remain failures.
const REFINER_POLL_NOT_FOUND_GRACE_LIMIT: usize = 4;

/// Key under which a submitted execution's [`ResumeContext`] is stored in
/// `work_executions.request_payload`.  It is written after the job was
/// submitted, so it is never sent to Refiner.
const RESUME_CONTEXT_KEY: &str = "conductor_resume";

/// What the post-job pipeline needs beyond the stored execution, persisted
/// at submission so another Conductor process can finish the execution
/// (CONDUCTOR-G07).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct ResumeContext {
    required_verifications: Vec<String>,
    requires_live_protected_readiness: bool,
    safety_contract: Value,
    safety_baseline: Value,
    /// Process that owns the execution; see [`process_instance_id`].
    process: Uuid,
}

impl ResumeContext {
    fn from_execution(execution: &WorkExecution) -> Option<Self> {
        serde_json::from_value(execution.request_payload.get(RESUME_CONTEXT_KEY)?.clone()).ok()
    }

    fn attach(&self, execution: &mut WorkExecution) {
        if let Some(object) = execution.request_payload.as_object_mut() {
            object.insert(
                RESUME_CONTEXT_KEY.to_string(),
                serde_json::to_value(self).unwrap_or_else(|_| json!({})),
            );
        }
    }
}

/// Random identity of this Conductor process.  An execution owned by another
/// process (a previous run, before a restart) can be resumed; one owned by
/// this process is never taken over by its own reconciler.
fn process_instance_id() -> Uuid {
    static PROCESS: std::sync::OnceLock<Uuid> = std::sync::OnceLock::new();
    *PROCESS.get_or_init(Uuid::new_v4)
}

/// Reconcile executions that stopped heart-beating for `claim_ttl_seconds`.
///
/// An execution whose Refiner job was submitted by another (earlier) process
/// and whose resume context was persisted is returned for resumption: the
/// job may well have finished or still be running, and failing it would skip
/// independent validation, the health window and rollback.  Everything else
/// that is stale (no job yet, a pre-upgrade execution without context, or a
/// stuck execution of this very process) is marked failed as before.
async fn reconcile_stale_executions(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    event_callback: Option<&ExecutionEventCallback>,
) -> Result<(usize, Vec<WorkExecution>)> {
    let now = crate::models::now_utc();
    let stale_after = ChronoDuration::seconds(config.execution.claim_ttl_seconds.max(60) as i64);
    let executions = repository.list_active_work_executions().await?;
    let mut reconciled = 0;
    let mut resumable = Vec::new();

    for mut execution in executions {
        if execution.status.is_terminal() || execution.updated_at + stale_after > now {
            continue;
        }
        if execution.refiner_job_id.is_some()
            && ResumeContext::from_execution(&execution)
                .is_some_and(|context| context.process != process_instance_id())
        {
            resumable.push(execution);
            continue;
        }

        let age_seconds = (now - execution.updated_at).num_seconds().max(0);
        let message = format!(
            "execution {} was reconciled as failed after {} seconds without a heartbeat",
            execution.id, age_seconds
        );
        execution.error = Some(message.clone());
        execution.mark_status(ExecutionStatus::Failure);
        repository.upsert_work_execution(&execution).await?;

        if let Some(item) = repository.get_work_item(execution.work_item_id).await?
            && item.last_execution_id == Some(execution.id)
        {
            let _ = repository
                .patch_work_item(
                    item.id,
                    WorkItemPatch {
                        status: Some(WorkStatus::Failure),
                        note: Some(message.clone()),
                        ..WorkItemPatch::default()
                    },
                )
                .await?;
        }

        emit_execution_event(
            event_callback,
            "execution.stale_reconciled",
            message.clone(),
            None,
            Some(&execution),
            Some("failure"),
            json!({
                "reason": "heartbeat_timeout",
                "age_seconds": age_seconds,
                "stale_after_seconds": stale_after.num_seconds(),
            }),
        );
        reconciled += 1;
    }

    Ok((reconciled, resumable))
}

/// Resume an execution whose job an earlier Conductor process submitted:
/// re-attach to the Refiner job (which may already be finished), then run
/// the normal post-job pipeline ([`complete_refiner_execution`]).
async fn resume_interrupted_execution(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    mut execution: WorkExecution,
    event_callback: Option<&ExecutionEventCallback>,
) -> Result<WorkExecution> {
    let (Some(refiner_job_id), Some(mut resume)) = (
        execution.refiner_job_id.clone(),
        ResumeContext::from_execution(&execution),
    ) else {
        return Err(anyhow!("execution {} is not resumable", execution.id));
    };
    let mut item = match repository.get_work_item(execution.work_item_id).await? {
        Some(item) if item.last_execution_id == Some(execution.id) => item,
        _ => {
            execution.error = Some(
                "execution was interrupted by a Conductor restart and its work item has moved on"
                    .to_string(),
            );
            execution.mark_status(ExecutionStatus::Failure);
            repository.upsert_work_execution(&execution).await?;
            return Ok(execution);
        }
    };

    // Take ownership first, so this process's reconciler leaves it alone
    // and another process sees a fresh heartbeat.
    let previous_process = resume.process;
    resume.process = process_instance_id();
    resume.attach(&mut execution);
    execution.updated_at = crate::models::now_utc();
    repository.upsert_work_execution(&execution).await?;
    item.notes.push(format!(
        "{} Conductor resumed execution {} (Refiner job {}) after a restart",
        crate::models::now_utc().to_rfc3339(),
        execution.id,
        refiner_job_id
    ));
    repository.save_work_item(&mut item).await?;
    emit_execution_event(
        event_callback,
        "execution.resumed",
        format!(
            "resumed Refiner job {} for {} after a Conductor restart",
            refiner_job_id, item.title
        ),
        Some(&item),
        Some(&execution),
        Some(execution.status.as_str()),
        json!({
            "refiner_job_id": refiner_job_id,
            "previous_process": previous_process,
        }),
    );

    let services = repository.list_service_snapshots().await?;
    let target_service = item.target_service.as_deref().and_then(|target| {
        services
            .iter()
            .find(|service| service.service_key == target)
    });
    let client = match build_refiner_client(
        config
            .integrations
            .refiner
            .timeout_seconds
            .max(config.execution.refiner_operation_timeout_seconds),
    ) {
        Ok(client) => client,
        Err(error) => {
            return finalize_execution_failure(
                repository,
                &mut item,
                &mut execution,
                event_callback,
                error.to_string(),
            )
            .await;
        }
    };
    let refiner_base_url = match refiner_base_url(&client, config, &services).await {
        Ok(value) => value,
        Err(error) => {
            return finalize_execution_failure(
                repository,
                &mut item,
                &mut execution,
                event_callback,
                error.to_string(),
            )
            .await;
        }
    };
    if let Err(error) = login_refiner_if_configured(&client, config, &refiner_base_url).await {
        return finalize_execution_failure(
            repository,
            &mut item,
            &mut execution,
            event_callback,
            error.to_string(),
        )
        .await;
    }
    let terminal = match poll_refiner_job(
        &client,
        config,
        &refiner_base_url,
        refiner_job_id.as_str(),
        &mut item,
        &mut execution,
        repository,
        event_callback,
    )
    .await
    {
        Ok(detail) => detail,
        Err(error) => {
            return finalize_execution_failure(
                repository,
                &mut item,
                &mut execution,
                event_callback,
                error.to_string(),
            )
            .await;
        }
    };
    complete_refiner_execution(
        repository,
        config,
        &mut item,
        execution,
        event_callback,
        &client,
        &refiner_base_url,
        &refiner_job_id,
        target_service,
        &resume,
        terminal,
    )
    .await
}

fn emit_event(callback: Option<&ExecutionEventCallback>, event: ConductorEvent) {
    if let Some(publish) = callback {
        publish(event);
    }
}

fn emit_execution_event(
    callback: Option<&ExecutionEventCallback>,
    event_type: &str,
    message: impl Into<String>,
    item: Option<&WorkItem>,
    execution: Option<&WorkExecution>,
    status: Option<&str>,
    payload: Value,
) {
    let mut event = ConductorEvent::new(event_type, message, payload);
    event.status = status.map(ToString::to_string);
    if let Some(item) = item {
        event.work_item_id = Some(item.id);
    }
    if let Some(execution) = execution {
        event.execution_id = Some(execution.id);
        event.refiner_job_id = execution.refiner_job_id.clone();
    }
    emit_event(callback, event);
}

pub async fn run_execution_cycle(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    event_callback: Option<&ExecutionEventCallback>,
) -> Result<Vec<WorkExecution>> {
    if !config.execution.enabled {
        return Ok(Vec::new());
    }
    if config.execution.emergency_stop {
        emit_event(
            event_callback,
            ConductorEvent::new(
                "execution.cycle.skipped",
                "execution cycle skipped because emergency_stop is enabled",
                json!({"reason": "emergency_stop"}),
            ),
        );
        return Ok(Vec::new());
    }
    if config.execution.dry_run {
        emit_event(
            event_callback,
            ConductorEvent::new(
                "execution.cycle.skipped",
                "execution cycle skipped because dry_run is enabled",
                json!({"reason": "dry_run"}),
            ),
        );
        return Ok(Vec::new());
    }

    let (_, resumable) = reconcile_stale_executions(repository, config, event_callback).await?;
    let mut executed = Vec::new();
    // Finish executions a previous Conductor process left behind before
    // claiming new work; they still count against execution capacity.
    for execution in resumable {
        executed.push(
            resume_interrupted_execution(repository, config, execution, event_callback).await?,
        );
    }

    let slots = refiner_breaker_slots(repository, config, event_callback).await?;
    if slots == 0 {
        return Ok(executed);
    }
    let work_items = repository
        .claim_scheduled_work_items(
            crate::models::now_utc(),
            execution_instance_id(config),
            slots,
            config.execution.claim_ttl_seconds,
        )
        .await?;
    for item in work_items {
        executed.push(dispatch_claimed_work_item(repository, config, item, event_callback).await?);
    }
    Ok(executed)
}

/// How many execution slots the Refiner breaker lets this cycle use (see
/// [`crate::breaker`]).  A cycle that uses none emits
/// `execution.cycle.held` with the posterior it decided on.
async fn refiner_breaker_slots(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    event_callback: Option<&ExecutionEventCallback>,
) -> Result<usize> {
    let capacity = config.execution.max_concurrent_executions;
    if capacity == 0 {
        return Ok(0);
    }
    let services = repository.list_service_snapshots().await?;
    let executions = match crate::breaker::refiner_version(&services) {
        Some(version) => repository.list_refiner_version_trials(&version).await?,
        None => Vec::new(),
    };
    let assessment = crate::breaker::assess_refiner(
        &services,
        &executions,
        crate::breaker::BOOTSTRAP_THRESHOLD,
        crate::breaker::BOOTSTRAP_THRESHOLD_SOURCE,
    );
    let slots = assessment.slots_to_use(
        crate::models::now_utc(),
        (0..capacity).map(|_| crate::breaker::uniform()),
    );
    if slots == 0 {
        emit_event(
            event_callback,
            ConductorEvent::new(
                "execution.cycle.held",
                format!(
                    "execution cycle held: Refiner {} caused {} of {} recent dispatches to fail (P(worth dispatching) {:.4})",
                    assessment.version.as_deref().unwrap_or("unknown"),
                    assessment.failed,
                    assessment.failed + assessment.handled,
                    assessment.probability_worth_dispatching
                ),
                serde_json::to_value(&assessment).unwrap_or_else(|_| json!({})),
            ),
        );
    }
    Ok(slots)
}

/// Record what the execution was dispatched against, so outcomes can be
/// attributed to the component version that produced them.
fn record_dispatch_context(execution: &mut WorkExecution, services: &[ServiceSnapshot]) {
    let context = json!({
        "refiner_version": crate::breaker::refiner_version(services),
    });
    match execution.policy.as_object_mut() {
        Some(policy) => {
            policy.insert("dispatch_context".to_string(), context);
        }
        None => {
            execution.policy = json!({
                "policy": execution.policy.clone(),
                "dispatch_context": context,
            });
        }
    }
}

pub async fn execute_specific_work_item(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    work_item_id: Uuid,
    force_schedule: bool,
    event_callback: Option<&ExecutionEventCallback>,
) -> Result<WorkExecution> {
    if config.execution.emergency_stop {
        return Err(anyhow!(
            "execution is halted because execution.emergency_stop is enabled"
        ));
    }

    let item = repository
        .get_work_item(work_item_id)
        .await?
        .ok_or_else(|| anyhow!("work item {} not found", work_item_id))?;
    if !item.execution_approved {
        return Err(anyhow!(
            "work item {} is not approved for execution",
            work_item_id
        ));
    }
    if !force_schedule
        && item
            .scheduled_for
            .is_some_and(|scheduled_for| scheduled_for > crate::models::now_utc())
    {
        return Err(anyhow!(
            "work item {} is scheduled for the future and is not yet due",
            work_item_id
        ));
    }

    if config.execution.dry_run {
        return preview_work_item_execution(
            repository,
            config,
            item,
            force_schedule,
            event_callback,
        )
        .await;
    }

    reconcile_stale_executions(repository, config, event_callback).await?;

    let claimed = repository
        .claim_work_item_for_execution(
            work_item_id,
            crate::models::now_utc(),
            execution_instance_id(config),
            config.execution.claim_ttl_seconds,
            force_schedule,
            config.execution.max_concurrent_executions,
        )
        .await?
        .ok_or_else(|| {
            anyhow!(
                "work item {} is already claimed or no execution capacity is available",
                work_item_id
            )
        })?;
    dispatch_claimed_work_item(repository, config, claimed, event_callback).await
}

/// Claim an execution and persist its identity before starting the potentially
/// long Refiner/Gail workflow.  The caller can return this durable record to
/// an HTTP client and continue the claimed work in a detached task.
pub async fn prepare_specific_work_item(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    work_item_id: Uuid,
    force_schedule: bool,
    event_callback: Option<&ExecutionEventCallback>,
) -> Result<(WorkItem, WorkExecution)> {
    if config.execution.emergency_stop {
        return Err(anyhow!(
            "execution is halted because execution.emergency_stop is enabled"
        ));
    }

    let item = repository
        .get_work_item(work_item_id)
        .await?
        .ok_or_else(|| anyhow!("work item {} not found", work_item_id))?;
    if !item.execution_approved {
        return Err(anyhow!(
            "work item {} is not approved for execution",
            work_item_id
        ));
    }
    if !force_schedule
        && item
            .scheduled_for
            .is_some_and(|scheduled_for| scheduled_for > crate::models::now_utc())
    {
        return Err(anyhow!(
            "work item {} is scheduled for the future and is not yet due",
            work_item_id
        ));
    }
    if config.execution.dry_run {
        return Err(anyhow!(
            "detached execution is unavailable while execution.dry_run is enabled"
        ));
    }

    reconcile_stale_executions(repository, config, event_callback).await?;
    let claimed = repository
        .claim_work_item_for_execution(
            work_item_id,
            crate::models::now_utc(),
            execution_instance_id(config),
            config.execution.claim_ttl_seconds,
            force_schedule,
            config.execution.max_concurrent_executions,
        )
        .await?
        .ok_or_else(|| {
            anyhow!(
                "work item {} is already claimed or no execution capacity is available",
                work_item_id
            )
        })?;

    let execution = WorkExecution::new(
        claimed.id,
        claimed.target_service.clone(),
        claimed.delivery_stage,
        claimed.rollout_strategy,
    );
    repository.upsert_work_execution(&execution).await?;
    Ok((claimed, execution))
}

/// Finish a previously prepared execution in a detached task.  Any error
/// before the normal dispatcher can finalize the record is made terminal so a
/// client never has to infer failure from an expired claim alone.
pub async fn execute_prepared_work_item(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    mut item: WorkItem,
    execution: WorkExecution,
    event_callback: Option<&ExecutionEventCallback>,
) -> Result<WorkExecution> {
    let result = dispatch_claimed_work_item_with_execution(
        repository,
        config,
        item.clone(),
        event_callback,
        Some(execution.clone()),
    )
    .await;
    match result {
        Ok(execution) => Ok(execution),
        Err(error) => {
            // The dispatcher wrapper has released the claim before returning.
            // Finalize the exact pre-created execution and item identity.
            item.clear_claim();
            let mut execution = execution;
            finalize_execution_failure(
                repository,
                &mut item,
                &mut execution,
                event_callback,
                error.to_string(),
            )
            .await
        }
    }
}

async fn dispatch_claimed_work_item(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    item: WorkItem,
    event_callback: Option<&ExecutionEventCallback>,
) -> Result<WorkExecution> {
    dispatch_claimed_work_item_with_execution(repository, config, item, event_callback, None).await
}

async fn dispatch_claimed_work_item_with_execution(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    mut item: WorkItem,
    event_callback: Option<&ExecutionEventCallback>,
    initial_execution: Option<WorkExecution>,
) -> Result<WorkExecution> {
    let claim_token = item
        .claim_token
        .ok_or_else(|| anyhow!("work item {} does not have an execution claim", item.id))?;

    let result = dispatch_claimed_work_item_inner(
        repository,
        config,
        &mut item,
        claim_token,
        event_callback,
        initial_execution,
    )
    .await;
    if item.claim_token.is_some() {
        let _ = repository
            .release_work_item_claim(item.id, claim_token)
            .await;
        item.clear_claim();
    }
    result
}

async fn dispatch_claimed_work_item_inner(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    item: &mut WorkItem,
    claim_token: Uuid,
    event_callback: Option<&ExecutionEventCallback>,
    initial_execution: Option<WorkExecution>,
) -> Result<WorkExecution> {
    let work_items = repository.list_work_items().await?;
    let services = repository.list_service_snapshots().await?;
    let target_service = item.target_service.as_deref().and_then(|target| {
        services
            .iter()
            .find(|service| service.service_key == target)
    });
    let mut dependency_blockers = dependency_blockers(item, &work_items);
    if let Some(blocker) = crate::reset_rca::generic_execution_blocker(item) {
        dependency_blockers.push(blocker);
    }
    if item.delivery_stage.requires_live_readiness() {
        if let Some(target_key) = item.target_service.as_deref() {
            dependency_blockers.extend(deployment_dependency_blockers(
                target_key,
                &services,
                crate::models::now_utc(),
                config.recovery.max_snapshot_age_seconds,
            ));
        } else {
            dependency_blockers.push(
                "live deployment has no explicit target service in the current dependency graph"
                    .to_string(),
            );
        }
    }
    dependency_blockers.sort();
    dependency_blockers.dedup();
    if !dependency_blockers.is_empty() {
        let message = format!(
            "execution blocked by dependency graph: {}",
            dependency_blockers.join("; ")
        );
        let policy = json!({
            "verdict": "blocked",
            "risk_level": "dependency_graph",
            "reasons": dependency_blockers,
        });
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        execution.policy = policy.clone();
        execution.error = Some(message.clone());
        execution.mark_status(ExecutionStatus::Blocked);
        item.status = WorkStatus::OnHold;
        item.touch_execution(execution.id, policy.clone());
        item.notes.push(format!(
            "{} {}",
            crate::models::now_utc().to_rfc3339(),
            message
        ));
        repository.upsert_work_execution(&execution).await?;
        repository.save_work_item(item).await?;
        emit_execution_event(
            event_callback,
            "execution.blocked",
            message.clone(),
            Some(item),
            Some(&execution),
            Some("blocked"),
            json!({
                "reasons": dependency_blockers,
                "policy": policy,
            }),
        );
        let _ = repository
            .release_work_item_claim(item.id, claim_token)
            .await;
        item.clear_claim();
        return Ok(execution);
    }

    if let Some(evidence) = healthy_service_revalidation(item, target_service) {
        let mut execution = initial_execution.unwrap_or_else(|| {
            WorkExecution::new(
                item.id,
                item.target_service.clone(),
                item.delivery_stage,
                item.rollout_strategy,
            )
        });
        execution.policy = json!({
            "verdict": "allowed",
            "risk_level": "low",
            "reasons": ["healthy service revalidated; no code or rollout change required"],
            "no_change": true,
        });
        execution.latest_payload = json!({"operational_revalidation": evidence.clone()});
        execution.verification = json!({
            "passed": true,
            "mode": "operational_revalidation",
            "job_status": "not_required",
            "reasons": [],
            "operational_revalidation": evidence,
        });
        execution.mark_status(ExecutionStatus::Success);
        item.status = WorkStatus::Success;
        item.progress_pct = 100;
        item.finished_at = Some(crate::models::now_utc());
        item.notes.push(format!(
            "{} service health revalidated as healthy; no Refiner change was required",
            crate::models::now_utc().to_rfc3339()
        ));
        item.touch_execution(execution.id, execution.policy.clone());
        repository.upsert_work_execution(&execution).await?;
        repository.save_work_item(item).await?;
        emit_execution_event(
            event_callback,
            "execution.verification",
            format!("{} health revalidated without a change", item.title),
            Some(item),
            Some(&execution),
            Some("success"),
            execution.verification.clone(),
        );
        let _ = repository
            .release_work_item_claim(item.id, claim_token)
            .await;
        item.clear_claim();
        return Ok(execution);
    }
    // Repository snapshots are required for every delivery stage, not only
    // production.  Refiner must receive the actual GitHub repository context
    // before it creates a workspace; otherwise a service discovered from a
    // local checkout can silently fall back to a starter project and never
    // push the requested change to its owning repository.
    let repositories = repository.list_repository_snapshots().await?;
    let mut policy =
        evaluate_work_item_with_repositories(config, item, target_service, &repositories);
    let requires_live_protected_readiness =
        !policy.sensitive_targets.is_empty() && item.delivery_stage.requires_live_readiness();
    let safety_contract = safety_contract(config, &policy, item);
    let safety_baseline = if !requires_live_protected_readiness {
        json!({"required": false})
    } else {
        capture_safety_probe(config, target_service).await
    };
    if requires_live_protected_readiness {
        apply_safety_baseline_gate(&mut policy, &safety_baseline);
    }
    let github_actions = if item.plan.get("release_candidate").is_some() {
        None
    } else {
        production_github_actions_evidence(config, item, target_service, &repositories).await
    };
    apply_github_actions_gate(&mut policy, github_actions.as_ref());

    let mut execution = initial_execution.unwrap_or_else(|| {
        WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        )
    });
    execution.policy = policy_value_with_github_actions(&policy, github_actions.as_ref());
    record_dispatch_context(&mut execution, &services);
    execution.latest_payload = json!({
        "safety": {
            "contract": safety_contract.clone(),
            "baseline": safety_baseline.clone(),
        }
    });
    item.touch_execution(execution.id, execution.policy.clone());

    // The policy gate is a challenger of "executing this is worth it": a
    // block refutes the claim, a pass upholds it.  The item's next finished
    // execution supplies the outcome.
    if let Err(error) = crate::challenges::record_policy_gate(
        repository,
        item,
        matches!(policy.verdict, PolicyVerdict::Allowed),
        &execution.policy,
    )
    .await
    {
        tracing::warn!(%error, item = %item.id, "policy gate challenge not recorded");
    }
    if !matches!(policy.verdict, PolicyVerdict::Allowed) {
        let message = policy.reasons.join("; ");
        execution.error = Some(message.clone());
        execution.mark_status(ExecutionStatus::Blocked);
        item.status = WorkStatus::OnHold;
        item.notes.push(format!(
            "{} execution blocked by policy: {}",
            crate::models::now_utc().to_rfc3339(),
            message
        ));
        repository.upsert_work_execution(&execution).await?;
        repository.save_work_item(item).await?;
        emit_execution_event(
            event_callback,
            "execution.blocked",
            message.clone(),
            Some(item),
            Some(&execution),
            Some("blocked"),
            json!({
                "policy": execution.policy.clone(),
                "reasons": policy.reasons,
            }),
        );
        let _ = repository
            .release_work_item_claim(item.id, claim_token)
            .await;
        item.clear_claim();
        return Ok(execution);
    }

    if item.delivery_stage.is_release_gate() {
        item.status = WorkStatus::InOperation;
        execution.mark_status(ExecutionStatus::Verifying);
        repository.save_work_item(item).await?;
        repository.upsert_work_execution(&execution).await?;
        let result = crate::release::execute_release_stage(
            repository,
            config,
            item,
            &mut execution,
            &services,
        )
        .await;
        match result {
            Ok(report) => {
                execution.verification = report.clone();
                execution.latest_payload = json!({"qualified_release": report});
                execution.mark_status(ExecutionStatus::Success);
                let stage = item.delivery_stage;
                item.mark_stage_validated(stage);
                if let Some(reason) = operator_interruption(item) {
                    item.notes.push(format!(
                        "{} Conductor verified {} delivery, but the item was {} during the run; its status, approval and stage are left as the operator set them",
                        crate::models::now_utc().to_rfc3339(),
                        stage.as_str(),
                        reason
                    ));
                } else if stage == DeliveryStage::Uat {
                    item.delivery_stage = DeliveryStage::Production;
                    item.rollout_strategy =
                        RolloutStrategy::default_for_stage(DeliveryStage::Production);
                    item.execution_approved = false;
                    item.status = WorkStatus::Planned;
                    item.notes.push("Conductor verified the qualified package in UAT; production promotion requires renewed authorization".into());
                } else {
                    item.status = WorkStatus::Success;
                    item.progress_pct = 100;
                    item.finished_at = Some(crate::models::now_utc());
                }
                repository.upsert_work_execution(&execution).await?;
                repository.save_work_item(item).await?;
                emit_execution_event(
                    event_callback,
                    "execution.qualified_release",
                    "Conductor verified immutable package delivery",
                    Some(item),
                    Some(&execution),
                    Some("success"),
                    execution.verification.clone(),
                );
                return Ok(execution);
            }
            Err(error) => {
                return finalize_execution_failure(
                    repository,
                    item,
                    &mut execution,
                    event_callback,
                    error.to_string(),
                )
                .await;
            }
        }
    }

    // Never send Refiner work it cannot deliver. Without a repository the
    // job used to fail, or to create a task-named starter repository, after
    // spending a planning call; the item needs a live operation instead.
    if delivery_repository_url(config, item, target_service, &repositories).is_none() {
        let message = format!(
            "no repository context for {}: this work needs a live operation or evidence, not a repository change",
            item.target_service
                .as_deref()
                .unwrap_or("an item without a target service")
        );
        execution.error = Some(message.clone());
        execution.mark_status(ExecutionStatus::Blocked);
        item.status = WorkStatus::OnHold;
        if !item.tags.iter().any(|tag| tag == NEEDS_OPERATION_TAG) {
            item.tags.push(NEEDS_OPERATION_TAG.to_string());
        }
        item.notes.push(format!(
            "{} {}",
            crate::models::now_utc().to_rfc3339(),
            message
        ));
        repository.upsert_work_execution(&execution).await?;
        repository.save_work_item(item).await?;
        emit_execution_event(
            event_callback,
            "execution.needs_operation",
            message.clone(),
            Some(item),
            Some(&execution),
            Some("blocked"),
            json!({"reason": "no_repository_context"}),
        );
        let _ = repository
            .release_work_item_claim(item.id, claim_token)
            .await;
        item.clear_claim();
        return Ok(execution);
    }

    item.status = WorkStatus::InOperation;
    item.progress_pct = 5;
    if item.started_at.is_none() {
        item.started_at = Some(crate::models::now_utc());
    }
    item.finished_at = None;
    item.notes.push(format!(
        "{} execution started through Refiner",
        crate::models::now_utc().to_rfc3339()
    ));
    // Persist the execution before emitting any event that references it.  In
    // PostgreSQL conductor_events.execution_id has a foreign-key constraint;
    // publishing first makes the event write race the execution write and can
    // leave the execution invisible and permanently consume capacity.
    execution.mark_status(ExecutionStatus::Planning);
    repository.upsert_work_execution(&execution).await?;
    repository.save_work_item(item).await?;
    emit_execution_event(
        event_callback,
        "execution.started",
        format!("execution started for {}", item.title),
        Some(item),
        Some(&execution),
        Some(item.status.as_str()),
        json!({
            "target_service": item.target_service.clone(),
            "progress_pct": item.progress_pct,
            "claimed_by": item.claimed_by.clone(),
        }),
    );

    let _ = repository
        .release_work_item_claim(item.id, claim_token)
        .await;
    item.clear_claim();

    let client = match build_refiner_client(
        config
            .integrations
            .refiner
            .timeout_seconds
            .max(config.execution.refiner_operation_timeout_seconds),
    ) {
        Ok(client) => client,
        Err(error) => {
            return finalize_execution_failure(
                repository,
                item,
                &mut execution,
                event_callback,
                error.to_string(),
            )
            .await;
        }
    };
    let refiner_base_url = match refiner_base_url(&client, config, &services).await {
        Ok(value) => value,
        Err(error) => {
            return finalize_execution_failure(
                repository,
                item,
                &mut execution,
                event_callback,
                error.to_string(),
            )
            .await;
        }
    };
    if let Err(error) = login_refiner_if_configured(&client, config, &refiner_base_url).await {
        return finalize_execution_failure(
            repository,
            item,
            &mut execution,
            event_callback,
            error.to_string(),
        )
        .await;
    }

    let prompt = format!(
        "{}\n\nRefiner may choose project_solver, research, NMIDE or a combination with AI Agent assistance via Gail. Implement and test the scoped improvement. Return exact source and a release_candidate manifest. Conductor independently verifies required CI validation/build/package jobs and published release provenance, then instructs Continuum to validate and promote the same immutable artifact. Do not mutate production from a coding-agent or delivery shell stage.",
        build_refiner_prompt(config, item, target_service, &policy)
    );
    let heartbeat_interval = execution_heartbeat_interval(config);
    let plan_response = match refiner_request_with_heartbeat(
        post_refiner_json(
            &client,
            config,
            &refiner_base_url,
            REFINER_EXECUTION_PLAN_PATH,
            &json!({
                "prompt": prompt,
                "provider": config.execution.llm_provider,
                "model": config.execution.llm_model,
                "codingagent": config.execution.coding_agent,
                "max_tokens": EXECUTION_PLAN_MAX_OUTPUT_TOKENS,
            }),
        ),
        &mut execution,
        repository,
        heartbeat_interval,
    )
    .await
    .context("failed to create Refiner execution plan")
    {
        Ok(response) => response,
        Err(error) => {
            return finalize_execution_failure(
                repository,
                item,
                &mut execution,
                event_callback,
                format!("{error:#}"),
            )
            .await;
        }
    };
    if plan_response_is_degraded_fallback(&plan_response) {
        // Every provider failed and Gail answered with its safety fallback.
        // That is a capacity or budget fault, not a fault of this work item:
        // requeue it with a backoff instead of failing it or building a job
        // from a placeholder plan.
        return defer_degraded_plan(
            repository,
            item,
            &mut execution,
            event_callback,
            &plan_response,
        )
        .await;
    }
    if let Err(error) = validate_refiner_plan_response(&plan_response) {
        return finalize_execution_failure(
            repository,
            item,
            &mut execution,
            event_callback,
            format!("Refiner returned a low-quality execution plan: {error}"),
        )
        .await;
    }
    let mut job_payload =
        match build_job_payload(config, item, target_service, &repositories, &plan_response) {
            Ok(payload) => payload,
            Err(error) => {
                return finalize_execution_failure(
                    repository,
                    item,
                    &mut execution,
                    event_callback,
                    error.to_string(),
                )
                .await;
            }
        };
    if let Some(object) = job_payload.as_object_mut() {
        object.insert("protected_rollout".to_string(), safety_contract.clone());
        if requires_live_protected_readiness {
            let requirements = object
                .get("requirements_text")
                .and_then(Value::as_str)
                .unwrap_or_default();
            object.insert(
                "requirements_text".to_string(),
                json!(format!(
                    "{requirements}\n\nProtected rollout contract (mandatory): capture a fresh readiness baseline before any change; use the selected canary or red_green strategy; verify health throughout the post-rollout window; if health or verification degrades, automatically revert the exact produced commit without rewriting history, rerun tests and GitHub Actions, and verify recovery."
                )),
            );
        }
    }
    execution.request_payload = job_payload.clone();
    execution.latest_payload = json!({"plan_response": plan_response});
    repository.upsert_work_execution(&execution).await?;

    item.progress_pct = 20;
    repository.save_work_item(item).await?;
    emit_execution_event(
        event_callback,
        "execution.planning_submitted",
        format!("planning response received for {}", item.title),
        Some(item),
        Some(&execution),
        Some(execution.status.as_str()),
        json!({
            "plan_keys": plan_response
                .as_object()
                .map(|entries| entries.keys().cloned().collect::<Vec<_>>())
                .unwrap_or_default(),
        }),
    );

    let estimate_response = match refiner_request_with_heartbeat(
        post_refiner_json(
            &client,
            config,
            &refiner_base_url,
            "/api/jobs/estimate",
            &job_payload,
        ),
        &mut execution,
        repository,
        heartbeat_interval,
    )
    .await
    .context("failed Refiner estimate gate")
    {
        Ok(response) => response,
        Err(error) => {
            return finalize_execution_failure(
                repository,
                item,
                &mut execution,
                event_callback,
                format!("{error:#}"),
            )
            .await;
        }
    };
    execution.latest_payload = json!({
        "plan_response": execution.latest_payload.get("plan_response").cloned().unwrap_or_else(|| json!({})),
        "estimate_response": estimate_response,
    });
    repository.upsert_work_execution(&execution).await?;

    let submit_response = match refiner_request_with_heartbeat(
        post_refiner_json(
            &client,
            config,
            &refiner_base_url,
            "/api/jobs",
            &job_payload,
        ),
        &mut execution,
        repository,
        heartbeat_interval,
    )
    .await
    .context("failed to submit Refiner job")
    {
        Ok(response) => response,
        Err(error) => {
            return finalize_execution_failure(
                repository,
                item,
                &mut execution,
                event_callback,
                format!("{error:#}"),
            )
            .await;
        }
    };
    let refiner_job_id = match submit_response
        .get("id")
        .and_then(Value::as_str)
        .or_else(|| submit_response.get("job_id").and_then(Value::as_str))
        .map(ToString::to_string)
    {
        Some(job_id) => job_id,
        None => {
            return finalize_execution_failure(
                repository,
                item,
                &mut execution,
                event_callback,
                "Refiner job submission did not return an id",
            )
            .await;
        }
    };
    execution.refiner_job_id = Some(refiner_job_id.clone());
    execution.mark_status(ExecutionStatus::Submitted);
    execution.latest_payload = json!({
        "plan_response": execution.latest_payload.get("plan_response").cloned().unwrap_or_else(|| json!({})),
        "estimate_response": execution.latest_payload.get("estimate_response").cloned().unwrap_or_else(|| json!({})),
        "submit_response": submit_response,
    });
    // Persist what the post-job pipeline needs, so a restarted Conductor can
    // resume validation, safety checks and rollback for this job.
    let resume = ResumeContext {
        required_verifications: policy.required_verifications.clone(),
        requires_live_protected_readiness,
        safety_contract: safety_contract.clone(),
        safety_baseline: safety_baseline.clone(),
        process: process_instance_id(),
    };
    resume.attach(&mut execution);
    repository.upsert_work_execution(&execution).await?;
    emit_execution_event(
        event_callback,
        "execution.job_submitted",
        format!("Refiner job {} submitted", refiner_job_id),
        Some(item),
        Some(&execution),
        Some(execution.status.as_str()),
        json!({
            "refiner_job_id": refiner_job_id.clone(),
            "target_service": item.target_service.clone(),
        }),
    );

    item.progress_pct = 35;
    item.notes.push(format!(
        "{} Refiner job {} accepted",
        crate::models::now_utc().to_rfc3339(),
        refiner_job_id
    ));
    repository.save_work_item(item).await?;

    let terminal = match poll_refiner_job(
        &client,
        config,
        &refiner_base_url,
        refiner_job_id.as_str(),
        item,
        &mut execution,
        repository,
        event_callback,
    )
    .await
    {
        Ok(detail) => detail,
        Err(error) => {
            return finalize_execution_failure(
                repository,
                item,
                &mut execution,
                event_callback,
                error.to_string(),
            )
            .await;
        }
    };

    complete_refiner_execution(
        repository,
        config,
        item,
        execution,
        event_callback,
        &client,
        &refiner_base_url,
        &refiner_job_id,
        target_service,
        &resume,
        terminal,
    )
    .await
}

/// Post-job pipeline for a Refiner execution: Refiner verification,
/// independent validation of the produced commit, protected-rollout health
/// window and rollback, then stage promotion or failure.
///
/// Called both by the normal dispatch path and when a restarted Conductor
/// resumes an execution whose job it had already submitted
/// ([`resume_interrupted_execution`]), so the safety contract is applied in
/// both cases.
#[allow(clippy::too_many_arguments)]
async fn complete_refiner_execution(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    item: &mut WorkItem,
    mut execution: WorkExecution,
    event_callback: Option<&ExecutionEventCallback>,
    client: &Client,
    refiner_base_url: &str,
    refiner_job_id: &str,
    target_service: Option<&ServiceSnapshot>,
    resume: &ResumeContext,
    terminal: Value,
) -> Result<WorkExecution> {
    execution.mark_status(ExecutionStatus::Verifying);
    let current_stage = item.delivery_stage;
    let current_rollout = item.rollout_strategy;
    // The development stage produces the change that later stages look at.
    let needs_change = current_stage == DeliveryStage::Development;
    let checked_here = config.validation.checks_changes_here();
    let mut verification = verify_refiner_result(&terminal, needs_change, checked_here);
    if let Some(object) = verification.as_object_mut() {
        object.insert("delivery_stage".to_string(), json!(current_stage.as_str()));
        object.insert(
            "rollout_strategy".to_string(),
            json!(current_rollout.as_str()),
        );
    }
    // Validate the change Refiner produced, not the read-only estate mount.
    let produced_change = produced_change(&terminal, &execution.request_payload);
    let independent_validation = run_independent_validation_with_heartbeat(
        &config.validation,
        target_service,
        &resume.required_verifications,
        &produced_change,
        config.discovery.github.token.as_deref(),
        &mut execution,
        repository,
    )
    .await?;
    merge_independent_validation(&mut verification, &independent_validation);
    item.notes.push(format!(
        "{} {}",
        crate::models::now_utc().to_rfc3339(),
        independent_validation.summary
    ));
    execution.verification = verification.clone();
    execution.latest_payload = attach_independent_validation_payload(
        terminal.clone(),
        serde_json::to_value(&independent_validation).unwrap_or_else(|_| json!({})),
    );
    repository.upsert_work_execution(&execution).await?;
    repository.save_work_item(item).await?;
    if independent_validation.completeness != LEFT_TO_GITHUB {
        emit_execution_event(
            event_callback,
            "execution.independent_validation",
            format!("independent validation completed for {}", item.title),
            Some(item),
            Some(&execution),
            Some(if independent_validation.passed {
                "success"
            } else {
                "failure"
            }),
            serde_json::to_value(&independent_validation).unwrap_or_else(|_| json!({})),
        );
    }

    let mut safety_post_rollout = json!({"required": false});
    let mut rollback = json!({"attempted": false});
    let refiner_completed = refiner_effective_status(&terminal) == "completed";
    if resume.requires_live_protected_readiness && refiner_completed {
        safety_post_rollout = run_safety_health_window(config, target_service).await;
        if let Some(object) = verification.as_object_mut() {
            object.insert(
                "post_rollout_health".to_string(),
                safety_post_rollout.clone(),
            );
        }
    }
    if resume.requires_live_protected_readiness {
        let rollout_evidence =
            protected_rollout_evidence(item, &execution.request_payload, &terminal);
        if let Some(object) = verification.as_object_mut() {
            object.insert("rollout_evidence".to_string(), rollout_evidence.clone());
        }
        if rollout_evidence.get("passed").and_then(Value::as_bool) == Some(false) {
            if let Some(object) = verification.as_object_mut() {
                object.insert("passed".to_string(), json!(false));
                object
                    .entry("reasons".to_string())
                    .or_insert_with(|| json!([]));
                if let Some(reasons) = object.get_mut("reasons").and_then(Value::as_array_mut) {
                    reasons.push(json!(
                        "protected-target deployment lacks successful staged rollout evidence"
                    ));
                }
            }
        }
    }
    let mut verification_passed = verification
        .get("passed")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if resume.requires_live_protected_readiness
        && safety_post_rollout.get("passed").and_then(Value::as_bool) == Some(false)
    {
        verification_passed = false;
        if let Some(object) = verification.as_object_mut() {
            object.insert("passed".to_string(), json!(false));
            object
                .entry("reasons".to_string())
                .or_insert_with(|| json!([]));
            if let Some(reasons) = object.get_mut("reasons").and_then(Value::as_array_mut) {
                reasons.push(json!("protected-target post-rollout health degraded"));
            }
        }
    }
    let not_proven = held_as_not_proven(&verification).filter(|_| !verification_passed);
    // A change without proof stays on its branch for a person to judge.
    if !verification_passed && not_proven.is_none() && resume.requires_live_protected_readiness {
        if let Some(commit_sha) = extract_commit_sha(&terminal) {
            rollback = automatic_rollback(
                &client,
                config,
                &refiner_base_url,
                item,
                &execution,
                target_service,
                &terminal,
                &commit_sha,
                &safety_post_rollout,
            )
            .await;
            if rollback.get("succeeded").and_then(Value::as_bool) != Some(true) {
                verification_passed = false;
            }
        } else if let Some(object) = verification.as_object_mut() {
            object
                .entry("reasons".to_string())
                .or_insert_with(|| json!([]));
            if let Some(reasons) = object.get_mut("reasons").and_then(Value::as_array_mut) {
                reasons.push(json!(
                    "protected target failed without a rollback commit identity"
                ));
            }
        }
    }
    if let Some(object) = verification.as_object_mut() {
        object.insert("rollback".to_string(), rollback.clone());
    }
    execution.latest_payload = json!({
        "terminal": terminal,
        "independent_validation": serde_json::to_value(&independent_validation)
            .unwrap_or_else(|_| json!({})),
        "safety": {
            "contract": resume.safety_contract.clone(),
            "baseline": resume.safety_baseline.clone(),
            "post_rollout": safety_post_rollout,
            "rollback": rollback,
        }
    });
    execution.verification = verification.clone();
    repository.upsert_work_execution(&execution).await?;
    repository.save_work_item(item).await?;
    if rollback.get("attempted").and_then(Value::as_bool) == Some(true) {
        item.notes.push(format!(
            "{} automatic protected-target rollback {}",
            crate::models::now_utc().to_rfc3339(),
            if rollback.get("succeeded").and_then(Value::as_bool) == Some(true) {
                "succeeded"
            } else {
                "failed"
            }
        ));
        emit_execution_event(
            event_callback,
            "execution.rollback",
            format!(
                "automatic rollback evaluated for Refiner job {}",
                refiner_job_id
            ),
            Some(item),
            Some(&execution),
            Some(
                if rollback.get("succeeded").and_then(Value::as_bool) == Some(true) {
                    "success"
                } else {
                    "failure"
                },
            ),
            rollback.clone(),
        );
    }
    if verification_passed {
        if let Some(manifest) = terminal
            .get("release_candidate")
            .or_else(|| terminal.pointer("/result/release_candidate"))
        {
            let candidate: crate::release::ReleaseCandidate =
                serde_json::from_value(manifest.clone())
                    .context("Refiner returned a malformed release candidate handoff")?;
            item.plan["release_candidate"] = serde_json::to_value(&candidate)?;
            item.plan["release_candidate_origin"] = json!({"refiner_job_id": refiner_job_id, "execution_id":execution.id,
                "qualification":"pending independent Conductor checks", "candidate_id":candidate.identity()?});
        }
        execution.mark_status(ExecutionStatus::Success);
        item.mark_stage_validated(current_stage);
        repository.upsert_work_execution(&execution).await?;
        repository.save_work_item(item).await?;
        emit_execution_event(
            event_callback,
            "execution.verification",
            format!("Refiner job {} passed verification", refiner_job_id),
            Some(item),
            Some(&execution),
            Some("success"),
            verification.clone(),
        );
        if let Some(reason) = operator_interruption(item) {
            item.notes.push(format!(
                "{} Refiner job {} validated {}, but the item was {} during the run; its status, approval and stage are left as the operator set them",
                crate::models::now_utc().to_rfc3339(),
                refiner_job_id,
                current_stage.as_str(),
                reason
            ));
        } else if config.delivery.auto_advance {
            if let Some(next_stage) = current_stage.next() {
                item.delivery_stage = next_stage;
                item.rollout_strategy = RolloutStrategy::default_for_stage(next_stage);
                item.status = WorkStatus::Planned;
                item.execution_approved = false;
                item.finished_at = None;
                item.notes.push(format!(
                    "{} Refiner job {} validated {} and advanced the work item to {}",
                    crate::models::now_utc().to_rfc3339(),
                    refiner_job_id,
                    current_stage.as_str(),
                    next_stage.as_str()
                ));
                repository.upsert_work_execution(&execution).await?;
                repository.save_work_item(item).await?;
                emit_execution_event(
                    event_callback,
                    "execution.stage_promoted",
                    format!(
                        "Refiner job {} promoted {} to {}",
                        refiner_job_id,
                        current_stage.as_str(),
                        next_stage.as_str()
                    ),
                    Some(item),
                    Some(&execution),
                    Some("success"),
                    json!({
                        "completed_stage": current_stage.as_str(),
                        "next_stage": next_stage.as_str(),
                        "validated_stages": item
                            .validated_stages
                            .iter()
                            .map(|stage| stage.as_str())
                            .collect::<Vec<_>>(),
                        "rollout_strategy": item.rollout_strategy.as_str(),
                    }),
                );
            } else {
                item.status = WorkStatus::Success;
                item.progress_pct = 100;
                item.finished_at = Some(crate::models::now_utc());
                item.notes.push(format!(
                    "{} Refiner job {} completed the production stage and passed verification",
                    crate::models::now_utc().to_rfc3339(),
                    refiner_job_id
                ));
            }
        } else if current_stage.next().is_some() {
            item.status = WorkStatus::OnHold;
            item.finished_at = None;
            item.notes.push(format!(
                "{} Refiner job {} validated {}. Manual promotion is required for the next stage.",
                crate::models::now_utc().to_rfc3339(),
                refiner_job_id,
                current_stage.as_str()
            ));
        } else {
            item.status = WorkStatus::Success;
            item.progress_pct = 100;
            item.finished_at = Some(crate::models::now_utc());
            item.notes.push(format!(
                "{} Refiner job {} completed the production stage and passed verification",
                crate::models::now_utc().to_rfc3339(),
                refiner_job_id
            ));
        }
    } else if let Some(reason) = not_proven {
        hold_as_not_proven(item, &mut execution, current_stage, refiner_job_id, &reason);
        repository.upsert_work_execution(&execution).await?;
        repository.save_work_item(item).await?;
        emit_execution_event(
            event_callback,
            "execution.verification",
            format!("Refiner job {} is not proven", refiner_job_id),
            Some(item),
            Some(&execution),
            Some(NOT_PROVEN),
            verification.clone(),
        );
    } else {
        let failure_reason = verification
            .get("reasons")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("; ")
            })
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "verification failed".to_string());
        execution.error = Some(failure_reason.clone());
        execution.mark_status(ExecutionStatus::Failure);
        if operator_interruption(item).is_none() {
            item.status = WorkStatus::Failure;
        }
        item.finished_at = Some(crate::models::now_utc());
        item.notes.push(format!(
            "{} Refiner job {} failed verification: {}",
            crate::models::now_utc().to_rfc3339(),
            refiner_job_id,
            failure_reason
        ));
        repository.upsert_work_execution(&execution).await?;
        repository.save_work_item(item).await?;
        emit_execution_event(
            event_callback,
            "execution.verification",
            format!("Refiner job {} failed verification", refiner_job_id),
            Some(item),
            Some(&execution),
            Some("failure"),
            verification.clone(),
        );
    }

    item.touch_execution(execution.id, execution.policy.clone());
    repository.upsert_work_execution(&execution).await?;
    repository.save_work_item(item).await?;
    Ok(execution)
}

/// End a run that is neither verified nor failed.  The stage is not validated,
/// the approval is used up, and neither the automatic approval nor the review
/// takes the item again: a repeated run would end the same way.  A person looks
/// at the branch, and then approves another run or sets the item's state.
fn hold_as_not_proven(
    item: &mut WorkItem,
    execution: &mut WorkExecution,
    stage: DeliveryStage,
    refiner_job_id: &str,
    reason: &str,
) {
    execution.error = Some(format!("not proven: {reason}"));
    execution.mark_status(ExecutionStatus::Blocked);
    if operator_interruption(item).is_none() {
        item.status = WorkStatus::OnHold;
        item.execution_approved = false;
        item.approval_metadata = json!({
            "mode": crate::approvals::NOT_PROVEN_MODE,
            "reason": reason,
            "refiner_job_id": refiner_job_id,
        });
        item.scheduled_for = None;
        item.finished_at = None;
        item.progress_pct = item.pipeline_progress_pct();
    }
    item.notes.push(format!(
        "{} Refiner job {} ended {} without proof: {}. The change stays on its branch. Approve the item to run it again, or set its state after looking at the branch.",
        crate::models::now_utc().to_rfc3339(),
        refiner_job_id,
        stage.as_str(),
        reason
    ));
}

fn safety_contract(
    config: &ConductorConfig,
    policy: &crate::models::PolicyEvaluation,
    item: &WorkItem,
) -> Value {
    json!({
        "required": !policy.sensitive_targets.is_empty()
            && item.delivery_stage.requires_live_readiness(),
        "targets": policy.sensitive_targets,
        "delivery_stage": item.delivery_stage.as_str(),
        "rollout_strategy": item.rollout_strategy.as_str(),
        "health_check_window_seconds": config.safety.health_check_window_seconds,
        "health_check_interval_seconds": config.safety.health_check_interval_seconds,
        "rollback": {
            "automatic": true,
            "max_attempts": config.safety.max_rollback_attempts,
            "trigger_conditions": [
                "post-rollout readiness degradation",
                "verification failure after a produced commit",
                "missing or failed protected-target health window"
            ],
            "procedure": "refiner_revert_exact_commit_and_verify"
        }
    })
}

pub(crate) async fn capture_safety_probe(
    config: &ConductorConfig,
    service: Option<&ServiceSnapshot>,
) -> Value {
    let Some(service) = service else {
        return json!({
            "passed": false,
            "status": "missing",
            "reason": "service snapshot is unavailable"
        });
    };
    let started = Instant::now();
    let timeout = config.safety.health_check_timeout_seconds.max(1);
    let client = match build_http_client(timeout) {
        Ok(client) => client,
        Err(error) => {
            return json!({
                "passed": false,
                "status": "client_error",
                "reason": error.to_string(),
                "service": service.service_key,
            });
        }
    };
    match probe_service(&client, config, service).await {
        Ok(probe) => {
            let passed =
                probe.health == ServiceHealth::Healthy && health_payload_is_healthy(&probe.metrics);
            json!({
                "passed": passed,
                "status": if passed { "healthy" } else { "degraded" },
                "service": service.service_key,
                "endpoint": probe.endpoint,
                "summary": probe.summary,
                "health": probe.health.as_str(),
                "metrics": probe.metrics,
                "latency_ms": started.elapsed().as_millis(),
            })
        }
        Err(error) => json!({
            "passed": false,
            "status": "unreachable",
            "service": service.service_key,
            "reason": error.to_string(),
            "latency_ms": started.elapsed().as_millis(),
        }),
    }
}

fn health_payload_is_healthy(metrics: &Value) -> bool {
    let health = metrics.get("health").unwrap_or(metrics);
    if health.get("ok").and_then(Value::as_bool) == Some(false)
        || health.get("healthy").and_then(Value::as_bool) == Some(false)
        || health.get("ready").and_then(Value::as_bool) == Some(false)
    {
        return false;
    }
    for key in ["status", "state"] {
        if let Some(value) = health.get(key).and_then(Value::as_str) {
            let value = value.to_ascii_lowercase();
            if [
                "failed",
                "failure",
                "error",
                "unhealthy",
                "degraded",
                "unready",
            ]
            .iter()
            .any(|candidate| value.contains(candidate))
            {
                return false;
            }
        }
    }
    true
}

fn apply_safety_baseline_gate(policy: &mut crate::models::PolicyEvaluation, baseline: &Value) {
    if policy.sensitive_targets.is_empty()
        || baseline.get("passed").and_then(Value::as_bool) == Some(true)
    {
        return;
    }
    let reason = "protected target readiness baseline failed; rollout is blocked".to_string();
    if !policy.reasons.contains(&reason) {
        policy.reasons.push(reason);
    }
    policy.verdict = PolicyVerdict::Blocked;
    policy.risk_level = "critical".to_string();
}

async fn run_safety_health_window(
    config: &ConductorConfig,
    service: Option<&ServiceSnapshot>,
) -> Value {
    let Some(service) = service else {
        return json!({
            "required": true,
            "passed": false,
            "status": "missing",
            "reason": "service snapshot is unavailable"
        });
    };
    let started = Instant::now();
    let window = Duration::from_secs(config.safety.health_check_window_seconds.max(1));
    let interval = Duration::from_secs(config.safety.health_check_interval_seconds.max(1));
    let mut samples = Vec::new();
    loop {
        let sample = capture_safety_probe(config, Some(service)).await;
        let passed = sample.get("passed").and_then(Value::as_bool) == Some(true);
        samples.push(sample);
        if !passed || started.elapsed() >= window {
            break;
        }
        let remaining = window.saturating_sub(started.elapsed());
        tokio::time::sleep(interval.min(remaining)).await;
    }
    let passed = samples
        .iter()
        .all(|sample| sample.get("passed").and_then(Value::as_bool) == Some(true));
    json!({
        "required": true,
        "passed": passed,
        "status": if passed { "healthy" } else { "degraded" },
        "window_seconds": started.elapsed().as_secs(),
        "sample_count": samples.len(),
        "samples": samples,
    })
}

fn extract_commit_sha(detail: &Value) -> Option<String> {
    for candidate in [
        detail.pointer("/repo_info/commit_sha"),
        detail.pointer("/repo_info/github_actions/expected_sha"),
        detail.pointer("/repo_info/github_actions/head_sha"),
        detail.pointer("/vcs/commit_sha"),
    ] {
        let Some(value) = candidate.and_then(Value::as_str) else {
            continue;
        };
        let value = value.trim();
        if value.len() >= 7
            && value.len() <= 64
            && value.chars().all(|character| character.is_ascii_hexdigit())
        {
            return Some(value.to_string());
        }
    }
    None
}

fn protected_rollout_evidence(item: &WorkItem, request_payload: &Value, terminal: &Value) -> Value {
    let action_text = format!("{} {} {}", item.title, item.summary, item.plan).to_ascii_lowercase();
    let deployment_requested = request_payload
        .get("delivery_run")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || ["deploy", "rollout", "release", "restart", "upgrade"]
            .iter()
            .any(|keyword| action_text.contains(keyword));
    if !deployment_requested {
        return json!({
            "required": false,
            "passed": true,
            "reason": "no deployment operation was requested"
        });
    }
    let staged = terminal
        .get("stages")
        .and_then(Value::as_array)
        .map(|stages| {
            stages.iter().any(|stage| {
                let name = stage
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                let kind = stage
                    .get("kind")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                let status = stage
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                (name.contains("deploy")
                    || name.contains("rollout")
                    || kind.contains("deploy")
                    || kind.contains("rollout"))
                    && matches!(status.as_str(), "completed" | "ok" | "success")
            })
        })
        .unwrap_or(false);
    json!({
        "required": true,
        "passed": staged,
        "reason": if staged { "successful staged rollout evidence recorded" } else { "no successful staged rollout stage recorded" }
    })
}

async fn automatic_rollback(
    client: &Client,
    config: &ConductorConfig,
    base_url: &str,
    item: &WorkItem,
    execution: &WorkExecution,
    service: Option<&ServiceSnapshot>,
    terminal: &Value,
    commit_sha: &str,
    degraded_health: &Value,
) -> Value {
    let repo_url = execution
        .request_payload
        .get("repo_url")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let branch = execution
        .request_payload
        .get("work_branch")
        .and_then(Value::as_str)
        .or_else(|| {
            execution
                .request_payload
                .get("repo_branch")
                .and_then(Value::as_str)
        })
        .unwrap_or("main");
    if repo_url.trim().is_empty() {
        return json!({
            "attempted": false,
            "succeeded": false,
            "reason": "rollback requires repository context"
        });
    }
    let owner = github_repository_coordinate(repo_url)
        .map(|(owner, _)| owner)
        .unwrap_or_default();
    let requirements_text = format!(
        "AUTOMATIC ROLLBACK for Conductor execution {}. Restore the last known-good state by reverting the exact commit {} on branch {} using the rollback_commit control. Do not rewrite history. Run the repository-native tests and required checks, push the revert commit to the same branch, and verify the configured GitHub Actions workflow for the resulting commit. Treat any failed check as a rollback failure. This rollback was triggered because the protected-target post-rollout health evidence was: {}.",
        execution.id, commit_sha, branch, degraded_health
    );
    let mut payload = json!({
        "workflow": config.execution.refiner_workflow,
        "project_name": format!("{} automatic rollback", item.title),
        "repo_url": repo_url,
        // Clone the delivered branch itself so the exact commit is present in
        // the shallow workspace used by Refiner's deterministic revert.
        "repo_branch": branch,
        "work_branch": branch,
        "fork_org": owner,
        "skip_fork": true,
        "rollback_commit": commit_sha,
        // Refiner must start from the exact delivered tip.  A concurrent
        // rollback or branch writer must be rejected instead of reverting a
        // different tree and later being reported as a valid recovery.
        "rollback_expected_head": commit_sha,
        "rollback_of_execution_id": execution.id,
        "rollback_reason": "protected-target degradation or verification failure",
        "requirements_text": requirements_text,
        "project_run": true,
        "github_actions_required": true,
        "github_actions_timeout_sec": config.execution.job_timeout_seconds,
        "token_scope": config.execution.token_scope,
        "llm_provider": config.execution.llm_provider,
        "llm_model": config.execution.llm_model,
        "codingagent": config.execution.coding_agent,
        "commit_message": format!("Rollback protected execution {}", execution.id),
    });
    if let Some(project_root) = execution.request_payload.get("project_root") {
        payload["project_root"] = project_root.clone();
    }

    let submit = match post_refiner_json(client, config, base_url, "/api/jobs", &payload).await {
        Ok(value) => value,
        Err(error) => {
            return json!({
                "attempted": true,
                "succeeded": false,
                "reason": format!("rollback submission failed: {}", error),
                "commit_sha": commit_sha,
            });
        }
    };
    let Some(job_id) = submit
        .get("id")
        .and_then(Value::as_str)
        .or_else(|| submit.get("job_id").and_then(Value::as_str))
    else {
        return json!({
            "attempted": true,
            "succeeded": false,
            "reason": "rollback submission did not return a job id",
            "commit_sha": commit_sha,
        });
    };
    let detail = match poll_rollback_job(client, config, base_url, job_id).await {
        Ok(value) => value,
        Err(error) => {
            return json!({
                "attempted": true,
                "succeeded": false,
                "job_id": job_id,
                "reason": error.to_string(),
                "commit_sha": commit_sha,
            });
        }
    };
    let completed = detail
        .get("status")
        .and_then(Value::as_str)
        .is_some_and(|status| status.eq_ignore_ascii_case("completed"));
    let actions_passed = detail
        .pointer("/repo_info/github_actions/succeeded")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        && unproven_change(&detail).is_none();
    let verification = verify_refiner_result(&detail, false, false);
    let verification_passed = verification.get("passed").and_then(Value::as_bool) == Some(true);
    // A successful revert commit and CI run are not sufficient proof that the
    // running service recovered. Probe the same discovered endpoint after the
    // rollback job so a stale process/container cannot be reported as safely
    // restored.
    let recovery_health = if completed && actions_passed && verification_passed {
        run_safety_health_window(config, service).await
    } else {
        json!({
            "required": true,
            "passed": false,
            "status": "not_checked",
            "reason": "rollback code or verification gates did not pass"
        })
    };
    let recovery_health_passed =
        recovery_health.get("passed").and_then(Value::as_bool) == Some(true);
    let succeeded = completed && actions_passed && verification_passed && recovery_health_passed;
    json!({
        "attempted": true,
        "succeeded": succeeded,
        "job_id": job_id,
        "commit_sha": commit_sha,
        "job_status": detail.get("status"),
        "github_actions_passed": actions_passed,
        "verification": verification,
        "recovery_health": recovery_health,
        "reason": if succeeded { "rollback completed and was verified" } else { "rollback job did not pass all recovery gates, including recovery readiness" },
        "terminal": terminal.get("status"),
    })
}

async fn poll_rollback_job(
    client: &Client,
    config: &ConductorConfig,
    base_url: &str,
    job_id: &str,
) -> Result<Value> {
    let deadline = tokio::time::Instant::now()
        + Duration::from_secs(config.execution.job_timeout_seconds.max(30));
    let poll_interval = Duration::from_secs(config.execution.poll_interval_seconds.max(1));
    loop {
        let detail = get_refiner_json(
            client,
            config,
            base_url,
            format!("/api/jobs/{}", job_id).as_str(),
        )
        .await
        .with_context(|| format!("failed to poll rollback Refiner job {}", job_id))?;
        let status = detail
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if is_refiner_end_state(status) {
            return Ok(detail);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(anyhow!("rollback Refiner job {} timed out", job_id));
        }
        tokio::time::sleep(poll_interval).await;
    }
}

async fn preview_work_item_execution(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    mut item: WorkItem,
    force_schedule: bool,
    event_callback: Option<&ExecutionEventCallback>,
) -> Result<WorkExecution> {
    if force_schedule && !matches!(item.status, WorkStatus::Scheduled) {
        item.status = WorkStatus::Scheduled;
    }

    let work_items = repository.list_work_items().await?;
    let dependency_blockers = dependency_blockers(&item, &work_items);
    if !dependency_blockers.is_empty() {
        let policy = json!({
            "verdict": "blocked",
            "risk_level": "dependency_graph",
            "reasons": dependency_blockers,
        });
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        execution.policy = policy.clone();
        execution.error = Some("dry-run preview blocked by dependency graph".to_string());
        execution.verification = json!({
            "passed": false,
            "mode": "dry_run",
            "reasons": dependency_blockers,
        });
        execution.mark_status(ExecutionStatus::Blocked);
        item.status = WorkStatus::OnHold;
        item.touch_execution(execution.id, policy);
        repository.upsert_work_execution(&execution).await?;
        repository.save_work_item(&mut item).await?;
        return Ok(execution);
    }

    let services = repository.list_service_snapshots().await?;
    let repositories = repository.list_repository_snapshots().await?;
    let target_service = item.target_service.as_deref().and_then(|target| {
        services
            .iter()
            .find(|service| service.service_key == target)
    });
    let mut policy =
        evaluate_work_item_with_repositories(config, &item, target_service, &repositories);
    // A dry run never reaches Refiner or a deployment target.  Preserve the
    // safety findings in the preview, but allow the preview itself to be
    // generated so operators can see exactly which gates would be required.
    if !policy.sensitive_targets.is_empty() && matches!(policy.verdict, PolicyVerdict::Blocked) {
        policy.verdict = PolicyVerdict::Allowed;
        policy.reasons.push(
            "dry-run only: protected-target rollout gates are previewed, not executed".to_string(),
        );
    }
    let mut execution = WorkExecution::new(
        item.id,
        item.target_service.clone(),
        item.delivery_stage,
        item.rollout_strategy,
    );
    execution.policy = policy_evaluation_to_value(&policy);
    item.touch_execution(execution.id, execution.policy.clone());

    if !matches!(policy.verdict, PolicyVerdict::Allowed) {
        execution.error = Some(policy.reasons.join("; "));
        execution.verification = json!({
            "passed": false,
            "mode": "dry_run",
            "reasons": policy.reasons,
        });
        execution.mark_status(ExecutionStatus::Blocked);
        item.status = WorkStatus::OnHold;
        repository.upsert_work_execution(&execution).await?;
        repository.save_work_item(&mut item).await?;
        return Ok(execution);
    }

    let prompt = build_refiner_prompt(config, &item, target_service, &policy);
    let preview_payload =
        build_job_payload(config, &item, target_service, &repositories, &json!({}))?;
    let independent_validation = preview_independent_validation(
        &config.validation,
        target_service,
        &policy.required_verifications,
    );
    execution.request_payload = preview_payload.clone();
    execution.latest_payload = json!({
        "mode": "dry_run",
        "prompt": prompt,
        "job_payload": preview_payload,
        "independent_validation": independent_validation,
    });
    execution.verification = json!({
        "passed": false,
        "mode": "dry_run",
        "reason": "execution.dry_run is enabled",
        "independent_validation": execution.latest_payload.get("independent_validation").cloned().unwrap_or_else(|| json!({})),
    });
    execution.mark_status(ExecutionStatus::Cancelled);
    item.notes.push(format!(
        "{} dry-run preview generated; no external execution was started",
        crate::models::now_utc().to_rfc3339()
    ));
    repository.upsert_work_execution(&execution).await?;
    repository.save_work_item(&mut item).await?;
    emit_execution_event(
        event_callback,
        "execution.dry_run",
        format!("dry-run preview generated for {}", item.title),
        Some(&item),
        Some(&execution),
        Some(execution.status.as_str()),
        execution.latest_payload.clone(),
    );
    Ok(execution)
}

async fn finalize_execution_failure(
    repository: &dyn ConductorRepository,
    item: &mut WorkItem,
    execution: &mut WorkExecution,
    event_callback: Option<&ExecutionEventCallback>,
    message: impl Into<String>,
) -> Result<WorkExecution> {
    let message = message.into();
    execution.error = Some(message.clone());
    match operator_interruption(item) {
        // An operator abort ends the execution; record it as cancelled and
        // leave the item as the operator set it.
        Some(_) if item.status == WorkStatus::Aborted => {
            execution.mark_status(ExecutionStatus::Cancelled);
        }
        Some(_) => execution.mark_status(ExecutionStatus::Failure),
        None => {
            execution.mark_status(ExecutionStatus::Failure);
            item.status = WorkStatus::Failure;
        }
    }
    if item.started_at.is_none() {
        item.started_at = Some(crate::models::now_utc());
    }
    item.finished_at = Some(crate::models::now_utc());
    item.notes.push(format!(
        "{} execution failed: {}",
        crate::models::now_utc().to_rfc3339(),
        message
    ));
    item.touch_execution(execution.id, execution.policy.clone());
    repository.upsert_work_execution(execution).await?;
    repository.save_work_item(item).await?;
    emit_execution_event(
        event_callback,
        "execution.failed",
        message,
        Some(item),
        Some(execution),
        Some("failure"),
        json!({
            "policy": execution.policy.clone(),
            "target_service": item.target_service.clone(),
        }),
    );
    Ok(execution.clone())
}

/// Why the item no longer belongs to the running execution, if it does not.
///
/// While an execution runs, the executor's copy is saved with
/// [`ConductorRepository::save_work_item`], which merges changes made by
/// others.  When an operator put the item on hold, aborted it or withdrew its
/// approval in the meantime, the executor still records its evidence
/// (validated stage, notes, last execution) but must not overwrite that
/// decision with its own status, approval or stage transition.
fn operator_interruption(item: &WorkItem) -> Option<&'static str> {
    match item.status {
        WorkStatus::OnHold => Some("put on hold"),
        WorkStatus::Aborted => Some("aborted"),
        _ if !item.execution_approved => Some("de-approved"),
        _ => None,
    }
}

fn execution_instance_id(config: &ConductorConfig) -> &str {
    config
        .execution
        .instance_id
        .as_deref()
        .unwrap_or("conductor")
}

fn dependency_blockers(item: &WorkItem, work_items: &[WorkItem]) -> Vec<String> {
    let mut blockers = Vec::new();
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

async fn refiner_base_url(
    client: &Client,
    config: &ConductorConfig,
    services: &[ServiceSnapshot],
) -> Result<String> {
    crate::integrations::refiner::select_live_base_url(
        client,
        &config.integrations.refiner,
        services
            .iter()
            .find(|service| service.service_key == "refiner"),
    )
    .await?
    .ok_or_else(|| anyhow!("no Refiner base URL configured or discovered"))
}

fn build_refiner_client(timeout_seconds: u64) -> Result<Client> {
    Ok(Client::builder()
        .use_rustls_tls()
        .cookie_store(true)
        .timeout(Duration::from_secs(timeout_seconds.max(1)))
        .build()?)
}

async fn login_refiner_if_configured(
    client: &Client,
    config: &ConductorConfig,
    base_url: &str,
) -> Result<()> {
    let username = config.integrations.refiner.username.as_deref();
    let password = config.integrations.refiner.password.as_deref();
    let (Some(username), Some(password)) = (username, password) else {
        return Ok(());
    };
    let response = client
        .post(format!("{}/api/login", base_url.trim_end_matches('/')))
        .json(&json!({"username": username, "password": password}))
        .send()
        .await?;
    let status = response.status();
    let payload = response.json::<Value>().await.unwrap_or_else(|_| json!({}));
    if status.is_success() {
        return Ok(());
    }
    let message = payload
        .get("details")
        .and_then(Value::as_str)
        .or_else(|| payload.get("error").and_then(Value::as_str))
        .unwrap_or("refiner login failed");
    Err(anyhow!("refiner login failed: {}", message))
}

fn build_refiner_prompt(
    config: &ConductorConfig,
    work_item: &WorkItem,
    service: Option<&ServiceSnapshot>,
    policy: &crate::models::PolicyEvaluation,
) -> String {
    let repo_context = service
        .and_then(|service| service.repo_path.as_deref().or(service.repo_url.as_deref()))
        .or_else(|| {
            work_item
                .plan
                .get("repository")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
        })
        .unwrap_or("no repository context discovered");
    let service_name = service
        .map(|service| service.display_name.as_str())
        .unwrap_or("target service");
    let verification = if policy.required_verifications.is_empty() {
        "project-native verification commands".to_string()
    } else {
        policy.required_verifications.join(", ")
    };
    let rollout_context = deployment_automation_context(config, service)
        .map(|context| format!("\nAnsible rollout context: {}", context))
        .unwrap_or_default();
    let validated_stages = if work_item.validated_stages.is_empty() {
        "none".to_string()
    } else {
        work_item
            .validated_stages
            .iter()
            .map(|stage| stage.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    format!(
        "Work item: {title}\nTarget: {target}\nDelivery stage: {delivery_stage}\nValidated stages: {validated_stages}\nRollout strategy: {rollout_strategy}\nSummary: {summary}\nPlan JSON: {plan}\nRepository context: {repo}{rollout_context}\n\nExecution method: inspect the current repository/runtime/job state first; state observed evidence and uncertainty; then choose the smallest safe operation. The operation may be a code change, an Ansible/job update, a progress-monitoring action, or a deliberate no-change decision when evidence is insufficient. Do not infer success from a healthy process alone.\n\nRequired plan sections: evidence and hypothesis, affected files/services/jobs, ordered implementation or operational steps, tests and live checks, rollback/recovery, and the acceptance signal that proves the gap is closed. Keep changes scoped, resilient, and secure; avoid destructive commands; leave unrelated files untouched; do not bypass staged delivery gates.\nRequired verification: {verification}\nReturn a structured project-solver plan. Include non-empty `summary` and `steps` (or a non-empty `requirements_text`), and a `job_payload` object only when it is valid. Never return prose-only, empty, or schema-echo output.",
        title = work_item.title,
        target = service_name,
        delivery_stage = work_item.delivery_stage.as_str(),
        validated_stages = validated_stages,
        rollout_strategy = work_item.rollout_strategy.as_str(),
        summary = work_item.summary,
        plan = work_item.plan,
        repo = repo_context,
        rollout_context = rollout_context,
        verification = verification,
    )
}

/// Whether Refiner relayed Gail's degraded safety fallback instead of a plan.
///
/// Gail names the fallback's model `degraded_safety`; Refiner copies the
/// provider and model of the answer into its plan response.
fn plan_response_is_degraded_fallback(response: &Value) -> bool {
    ["model", "final_model"].iter().any(|key| {
        response
            .get(*key)
            .and_then(Value::as_str)
            .is_some_and(|model| model.trim().eq_ignore_ascii_case("degraded_safety"))
    }) || response
        .pointer("/gail/status")
        .and_then(Value::as_str)
        .is_some_and(|status| status.eq_ignore_ascii_case("degraded"))
}

/// The wait before a work item whose plan was degraded `previous` times in
/// a row is planned again.
fn degraded_plan_retry_delay_seconds(previous: usize) -> i64 {
    let factor = 1_i64 << previous.min(8);
    DEGRADED_PLAN_RETRY_BASE_SECONDS
        .saturating_mul(factor)
        .min(DEGRADED_PLAN_RETRY_MAX_SECONDS)
}

/// Record a degraded plan as blocked and schedule the item again later.
///
/// The item keeps its approval and is not counted as a failure, so the
/// bounded retry policy is not spent on a fault of the AI pool.
async fn defer_degraded_plan(
    repository: &dyn ConductorRepository,
    item: &mut WorkItem,
    execution: &mut WorkExecution,
    event_callback: Option<&ExecutionEventCallback>,
    plan_response: &Value,
) -> Result<WorkExecution> {
    let previous = item
        .notes
        .iter()
        .rev()
        .take(20)
        .filter(|note| note.contains(DEGRADED_PLAN_NOTE))
        .count();
    let delay = degraded_plan_retry_delay_seconds(previous);
    let now = crate::models::now_utc();
    let retry_at = now + ChronoDuration::seconds(delay);
    let message = format!(
        "{DEGRADED_PLAN_NOTE} (every AI provider failed); retrying after {}",
        retry_at.to_rfc3339()
    );
    execution.error = Some(message.clone());
    execution.policy = json!({
        "verdict": "blocked",
        "risk_level": "ai_capacity",
        "reasons": [message.clone()],
        "retry_at": retry_at,
    });
    execution.latest_payload = json!({"plan_response": plan_response});
    execution.mark_status(ExecutionStatus::Blocked);
    if operator_interruption(item).is_none() {
        item.status = WorkStatus::Scheduled;
        item.scheduled_for = Some(retry_at);
        item.progress_pct = 0;
    }
    item.notes.push(format!("{} {}", now.to_rfc3339(), message));
    item.touch_execution(execution.id, execution.policy.clone());
    repository.upsert_work_execution(execution).await?;
    repository.save_work_item(item).await?;
    emit_execution_event(
        event_callback,
        "execution.deferred",
        message,
        Some(item),
        Some(execution),
        Some("blocked"),
        json!({
            "reason": "degraded_plan",
            "retry_at": retry_at,
            "previous_degraded_plans": previous,
            "max_output_tokens": EXECUTION_PLAN_MAX_OUTPUT_TOKENS,
        }),
    );
    Ok(execution.clone())
}

fn validate_refiner_plan_response(response: &Value) -> Result<()> {
    let object = response
        .as_object()
        .ok_or_else(|| anyhow!("response must be a JSON object"))?;
    if let Some(job_payload) = object.get("job_payload")
        && !job_payload.is_object()
    {
        return Err(anyhow!("job_payload must be a JSON object"));
    }

    let has_summary = object
        .get("summary")
        .and_then(Value::as_str)
        .is_some_and(|value| !value.trim().is_empty());
    let has_steps = object
        .get("steps")
        .and_then(Value::as_array)
        .is_some_and(|steps| {
            !steps.is_empty()
                && steps.iter().all(|step| match step {
                    Value::String(value) => !value.trim().is_empty(),
                    Value::Object(value) => ["title", "action", "description"].iter().any(|key| {
                        value
                            .get(*key)
                            .and_then(Value::as_str)
                            .is_some_and(|text| !text.trim().is_empty())
                    }),
                    _ => false,
                })
        });
    let has_requirements = object
        .get("requirements_text")
        .and_then(Value::as_str)
        .is_some_and(|value| !value.trim().is_empty());
    if !(has_requirements || (has_summary && has_steps)) {
        return Err(anyhow!(
            "response needs non-empty requirements_text or summary plus ordered steps"
        ));
    }
    Ok(())
}

/// The repository a dispatched job would change, resolved exactly as
/// [`build_job_payload`] resolves it for the job.
///
/// `None` means the work has no repository context. Refiner cannot deliver
/// it: without a repository it used to create a starter repository named
/// after the task. Such work needs a live operation or evidence instead.
pub(crate) fn delivery_repository_url(
    config: &ConductorConfig,
    item: &WorkItem,
    service: Option<&ServiceSnapshot>,
    repositories: &[RepositorySnapshot],
) -> Option<String> {
    build_job_payload(config, item, service, repositories, &json!({}))
        .ok()?
        .get("repo_url")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map(ToString::to_string)
}

/// Tag carried by work that has no repository context, so it is held for a
/// live operation instead of being sent to Refiner.
pub(crate) const NEEDS_OPERATION_TAG: &str = "needs-operation";

fn build_job_payload(
    config: &ConductorConfig,
    work_item: &WorkItem,
    service: Option<&ServiceSnapshot>,
    repositories: &[RepositorySnapshot],
    plan_response: &Value,
) -> Result<Value> {
    let mut payload = plan_response
        .get("job_payload")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    payload.insert(
        "workflow".to_string(),
        json!(config.execution.refiner_workflow.clone()),
    );
    payload.insert(
        "project_name".to_string(),
        json!(format!(
            "{} :: {}",
            service
                .map(|service| service.display_name.clone())
                .unwrap_or_else(|| "Conductor Task".to_string()),
            work_item.title
        )),
    );
    payload.insert(
        "requirements_text".to_string(),
        json!(requirements_text(config, work_item, service)),
    );
    payload.insert("project_run".to_string(), json!(true));
    // Conductor supplies an authoritative, evidence-backed requirements
    // document.  Do not let Refiner add unrelated repository-wide sequence
    // or helper-module findings to this execution; those belong to a
    // separately planned discovery task and can otherwise exhaust the local
    // solver context before the requested work starts.
    payload.insert("requirements_only".to_string(), json!(true));
    payload.insert("dry_run".to_string(), json!(config.execution.dry_run));
    payload.insert(
        "token_scope".to_string(),
        json!(config.execution.token_scope.clone()),
    );
    payload.insert(
        "commit_message".to_string(),
        json!(format!("conductor: {}", work_item.title)),
    );
    payload.insert(
        "delivery_stage".to_string(),
        json!(work_item.delivery_stage.as_str()),
    );
    payload.insert(
        "validated_stages".to_string(),
        json!(
            work_item
                .validated_stages
                .iter()
                .map(|stage| stage.as_str())
                .collect::<Vec<_>>()
        ),
    );
    payload.insert(
        "rollout_strategy".to_string(),
        json!(work_item.rollout_strategy.as_str()),
    );
    payload.insert(
        "rollout".to_string(),
        json!({
            "strategy": work_item.rollout_strategy.as_str(),
            "canary_percentage": if matches!(work_item.rollout_strategy, RolloutStrategy::Canary) {
                config.delivery.production_canary_percentage
            } else {
                0
            },
            "staggered_cutover": matches!(work_item.rollout_strategy, RolloutStrategy::RedGreen),
        }),
    );
    if config.policy.require_refiner_strict_mode {
        payload.insert("solver_command_policy_mode".to_string(), json!("strict"));
    }
    if let Some(provider) = &config.execution.llm_provider {
        payload.insert("llm_provider".to_string(), json!(provider));
    }
    if let Some(model) = &config.execution.llm_model {
        payload.insert("llm_model".to_string(), json!(model));
    }
    // Project-solver work routinely needs a full implementation and
    // verification pass.  Preserve an explicitly larger planner value, but
    // never let a missing or undersized Conductor default recreate the
    // truncation seen with the historical 256-token setting.
    let requested_tokens = payload
        .get("llm_max_tokens")
        .and_then(Value::as_i64)
        .unwrap_or_default();
    payload.insert(
        "llm_max_tokens".to_string(),
        json!(requested_tokens.max(DEFAULT_REFINER_LLM_MAX_TOKENS)),
    );
    if let Some(service) = service
        && config.execution.use_local_project_root
        && let Some(project_root) = service.repo_path.as_deref()
    {
        payload.insert("project_root".to_string(), json!(project_root));
    }
    // Prefer an explicit planner value, then resolve the work item's planned
    // repository against the discovered repository inventory and service
    // context. The repository slug remains useful when a mounted source tree
    // has no Git remote of its own.
    if !payload
        .get("repo_url")
        .and_then(Value::as_str)
        .is_some_and(|repo_url| !repo_url.trim().is_empty())
    {
        if let Some((repo_url, branches)) = rollout_repository_context(
            Some(work_item),
            service,
            repositories,
            Some(config.discovery.github.owner.as_str()),
        ) {
            payload.insert("repo_url".to_string(), json!(repo_url));
            if !payload
                .get("repo_branch")
                .and_then(Value::as_str)
                .is_some_and(|branch| !branch.trim().is_empty())
            {
                if let Some(repo_branch) = branches.first() {
                    payload.insert("repo_branch".to_string(), json!(repo_branch));
                }
            }
        }
    }
    if !payload
        .get("repo_branch")
        .and_then(Value::as_str)
        .is_some_and(|branch| !branch.trim().is_empty())
    {
        if let Some(repo_branch) = service.and_then(|service| service.repo_branch.as_deref()) {
            payload.insert("repo_branch".to_string(), json!(repo_branch));
        }
    }
    payload.insert(
        "work_branch".to_string(),
        json!(work_branch_name(work_item)),
    );

    // A work item with an explicit repository target should use that
    // repository directly when it belongs to the configured GitHub
    // organisation. Asking Refiner to fork an organisation-owned repo back
    // into the same organisation fails (usually as 404). External repositories
    // retain Refiner's normal fork behaviour.
    let is_repository_delivery = work_item
        .plan
        .get("action")
        .and_then(Value::as_str)
        .is_some_and(|action| action.eq_ignore_ascii_case("repository_delivery"));
    let has_explicit_repository_target = is_repository_delivery
        || work_item
            .plan
            .get("repository")
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
        || payload
            .get("repo_url")
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
        || service.is_some_and(|service| {
            service
                .repo_url
                .as_deref()
                .is_some_and(|value| !value.trim().is_empty())
        });
    if has_explicit_repository_target {
        if let Some(repo_url) = payload.get("repo_url").and_then(Value::as_str)
            && let Some((owner, _repository)) = github_repository_coordinate(repo_url)
        {
            let configured_owner = config.discovery.github.owner.trim();
            if !configured_owner.is_empty() && owner.eq_ignore_ascii_case(configured_owner) {
                payload.insert("fork_org".to_string(), json!(owner));
                payload.insert("skip_fork".to_string(), json!(true));
            }
        }
    }
    if let Some(deployment_automation) = deployment_automation_context(config, service) {
        payload.insert("deployment_automation".to_string(), deployment_automation);
    }
    Ok(Value::Object(payload))
}

fn requirements_text(
    config: &ConductorConfig,
    work_item: &WorkItem,
    service: Option<&ServiceSnapshot>,
) -> String {
    let target = service
        .map(|service| service.display_name.as_str())
        .unwrap_or("target service");
    let rollout_requirement = if let Some(context) = deployment_automation_context(config, service)
    {
        format!(
            "\n- REQ-013: When runtime rollout or restart work is needed, use the available Ansible automation context: {}.",
            context
        )
    } else {
        String::new()
    };
    let protected_rollout_requirements = if service.is_some()
        && work_item.delivery_stage.requires_live_readiness()
    {
        "\n- REQ-009: Capture a fresh protected-target readiness baseline before any change.\n- REQ-010: Use the selected canary or red-green rollout strategy and verify the post-rollout health window.\n- REQ-011: Automatically revert the exact produced commit without rewriting history if health or verification degrades.\n- REQ-012: Verify rollback readiness and recovery before finalising the delivery."
            .to_string()
    } else {
        String::new()
    };
    let authoritative_delivery_constraints =
        format_authoritative_delivery_constraints(&work_item.plan);
    let authoritative = format!(
        "Overview: Improve {target} through the Conductor execution loop.\n\nDelivery Context:\n- Current stage: {delivery_stage}\n- Validated stages: {validated_stages}\n- Rollout strategy: {rollout_strategy}\n\nRequirements Register:\n- REQ-001: Inspect and record current repository, runtime, or job evidence before selecting an operation.\n- REQ-002: Implement only the scoped change, job update, or progress-monitoring action supported by that evidence.\n- REQ-003: Preserve secure, resilient behaviour and avoid destructive commands.\n- REQ-004: Update or add tests covering the changed path, or provide the relevant live operational check.\n- REQ-005: Run verification commands and report the outcome.\n- REQ-006: Leave unrelated files untouched.\n- REQ-007: Record rollback/recovery steps and the acceptance signal proving the gap is closed.\n- REQ-008: Preserve staged progression and rollout governance metadata.{protected_rollout_requirements}{rollout_requirement}\n\nWork Item Summary:\n{summary}\n\nAuthoritative delivery constraints (mandatory; implement and verify these, do not merely describe them):\n{authoritative_delivery_constraints}\n\nPlan JSON:\n{plan}",
        target = target,
        delivery_stage = work_item.delivery_stage.as_str(),
        validated_stages = if work_item.validated_stages.is_empty() {
            "none".to_string()
        } else {
            work_item
                .validated_stages
                .iter()
                .map(|stage| stage.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        },
        rollout_strategy = work_item.rollout_strategy.as_str(),
        protected_rollout_requirements = protected_rollout_requirements,
        rollout_requirement = rollout_requirement,
        authoritative_delivery_constraints = authoritative_delivery_constraints,
        summary = work_item.summary,
        plan = work_item.plan,
    );

    // Planner-generated requirements can be stale or belong to another work
    // item. Keep this solver input entirely grounded in the governed item.
    authoritative
}

fn format_authoritative_delivery_constraints(plan: &Value) -> String {
    let Some(plan) = plan.as_object() else {
        return "- No structured delivery constraints were supplied; follow the work-item summary exactly.".to_string();
    };

    let mut lines = Vec::new();
    if let Some(outcomes) = plan.get("outcomes").and_then(Value::as_array) {
        for (index, outcome) in outcomes
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|outcome| !outcome.is_empty())
            .enumerate()
        {
            lines.push(format!(
                "- Required work-item outcome REQ-{:03}: {} (must be implemented and verified).",
                index + 14,
                outcome
            ));
        }
    }
    if let Some(files) = plan.get("required_files").and_then(Value::as_array) {
        for path in files
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|path| !path.is_empty())
        {
            lines.push(format!(
                "- Required file: {} (must exist in the delivered repository).",
                path
            ));
        }
    }
    for field in ["required_verifications", "validation"] {
        if let Some(commands) = plan.get(field).and_then(Value::as_array) {
            for command in commands
                .iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|command| !command.is_empty())
            {
                lines.push(format!(
                    "- Required verification command: {} (must be run and pass).",
                    command
                ));
            }
        }
    }
    if lines.is_empty() {
        lines.push("- No structured delivery constraints were supplied; follow the work-item summary exactly.".to_string());
    }
    lines.join("\n")
}

fn deployment_automation_context(
    config: &ConductorConfig,
    service: Option<&ServiceSnapshot>,
) -> Option<Value> {
    let ansible_root = &config.discovery.ansible_root;
    // A container image creates the configured workspace paths before the
    // read-only Ansible checkout is mounted.  Treat such an empty placeholder
    // as unavailable; otherwise execution plans advertise automation context
    // that cannot actually be used.
    if ansible_root.as_os_str().is_empty()
        || !ansible_root.join("ansible.cfg").is_file()
        || !ansible_root.join("inventory").join("hosts.ini").is_file()
    {
        return None;
    }
    let repo_root = ansible_root.parent().unwrap_or(ansible_root);
    Some(json!({
        "repo_root": repo_root.display().to_string(),
        "ansible_root": ansible_root.display().to_string(),
        "config_path": ansible_root.join("ansible.cfg").display().to_string(),
        "inventory_path": ansible_root.join("inventory").join("hosts.ini").display().to_string(),
        "roles_path": ansible_root.join("roles").display().to_string(),
        "secrets_root": ansible_root.join(".secrets").display().to_string(),
        "playbooks": service.map(|service| service.playbooks.clone()).unwrap_or_default(),
        "host_targets": service.map(|service| service.host_targets.clone()).unwrap_or_default(),
        "hosts": service.map(|service| service.hosts.clone()).unwrap_or_default(),
    }))
}

fn healthy_service_revalidation(
    item: &WorkItem,
    service: Option<&ServiceSnapshot>,
) -> Option<Value> {
    let service = service?;
    let action = item.plan.get("action").and_then(Value::as_str)?;
    let finding_key = item.plan.get("finding_key").and_then(Value::as_str)?;
    let has_explicit_delivery_scope =
        ["required_files", "required_verifications"]
            .iter()
            .any(|key| {
                item.plan
                    .get(*key)
                    .and_then(Value::as_array)
                    .is_some_and(|values| !values.is_empty())
            });
    if !action.eq_ignore_ascii_case("stabilize_service")
        || !finding_key.starts_with("service_health:")
        || service.health != ServiceHealth::Healthy
        || has_explicit_delivery_scope
    {
        return None;
    }

    Some(json!({
        "service_key": service.service_key,
        "health": service.health.as_str(),
        "finding_key": finding_key,
        "reason": "the previously reported service-health finding is no longer present",
    }))
}

fn work_branch_name(work_item: &WorkItem) -> String {
    let raw = work_item
        .dedupe_key
        .clone()
        .unwrap_or_else(|| work_item.id.to_string());
    let sanitized: String = raw
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '/' {
                ch
            } else {
                '-'
            }
        })
        .collect();
    format!("conductor/{}", sanitized.trim_matches('-'))
}

fn policy_value_with_github_actions(
    policy: &crate::models::PolicyEvaluation,
    github_actions: Option<&GitHubActionsEvidence>,
) -> Value {
    let mut value = policy_evaluation_to_value(policy);
    if let Some(evidence) = github_actions {
        if let Some(object) = value.as_object_mut() {
            object.insert(
                "github_actions".to_string(),
                serde_json::to_value(evidence).unwrap_or_else(|_| json!({})),
            );
        }
    }
    value
}

fn apply_github_actions_gate(
    policy: &mut crate::models::PolicyEvaluation,
    github_actions: Option<&GitHubActionsEvidence>,
) {
    let Some(evidence) = github_actions else {
        return;
    };
    if evidence.succeeded {
        return;
    }

    policy
        .reasons
        .retain(|reason| reason != "policy checks passed");
    if !policy.reasons.contains(&evidence.reason) {
        policy.reasons.push(evidence.reason.clone());
    }
    policy.verdict = PolicyVerdict::Blocked;
    policy.risk_level = "critical".to_string();
}

async fn production_github_actions_evidence(
    config: &ConductorConfig,
    item: &WorkItem,
    service: Option<&ServiceSnapshot>,
    repositories: &[RepositorySnapshot],
) -> Option<GitHubActionsEvidence> {
    if !config
        .policy
        .require_successful_github_actions_for_production
        || !matches!(item.delivery_stage, DeliveryStage::Production)
    {
        return None;
    }

    let workflow_file = config.policy.github_actions_workflow_file.clone();
    let context = rollout_repository_context(
        Some(item),
        service,
        repositories,
        Some(config.discovery.github.owner.as_str()),
    );
    let Some((repo_url, branches)) = context else {
        return Some(GitHubActionsEvidence {
            workflow_file,
            owner: None,
            repository: None,
            branch: None,
            succeeded: false,
            reason: "production rollout requires repository and branch context for GitHub Actions verification".to_string(),
            run: None,
        });
    };

    let Some((owner, repository)) = github_repository_coordinate(&repo_url) else {
        return Some(GitHubActionsEvidence {
            workflow_file,
            owner: None,
            repository: None,
            branch: branches.first().cloned(),
            succeeded: false,
            reason: format!(
                "production rollout requires a GitHub repository URL, but '{}' could not be parsed",
                repo_url
            ),
            run: None,
        });
    };

    let client = match build_http_client(config.discovery.github.timeout_seconds.max(1)) {
        Ok(client) => client,
        Err(error) => {
            return Some(GitHubActionsEvidence {
                workflow_file,
                owner: Some(owner),
                repository: Some(repository),
                branch: branches.first().cloned(),
                succeeded: false,
                reason: format!("unable to create GitHub Actions client: {}", error),
                run: None,
            });
        }
    };

    let branch_checks = future::join_all(branches.iter().cloned().map(|branch| async {
        let result = fetch_latest_github_actions_evidence(
            &client,
            config,
            &owner,
            &repository,
            &branch,
            &workflow_file,
        )
        .await;
        (branch, result)
    }))
    .await;

    let mut last_missing = None;
    for (branch, result) in branch_checks {
        match result {
            Ok(evidence) if evidence.succeeded => return Some(evidence),
            Ok(evidence) if evidence.run.is_some() => return Some(evidence),
            Ok(evidence) => last_missing = Some(evidence),
            Err(error) => {
                return Some(GitHubActionsEvidence {
                    workflow_file: workflow_file.clone(),
                    owner: Some(owner.clone()),
                    repository: Some(repository.clone()),
                    branch: Some(branch),
                    succeeded: false,
                    reason: format!(
                        "unable to verify GitHub Actions workflow {}: {}",
                        workflow_file, error
                    ),
                    run: None,
                });
            }
        }
    }

    last_missing.or_else(|| {
        Some(GitHubActionsEvidence {
            workflow_file,
            owner: Some(owner),
            repository: Some(repository),
            branch: None,
            succeeded: false,
            reason: "production rollout requires a branch to verify GitHub Actions CI".to_string(),
            run: None,
        })
    })
}

fn rollout_repository_context(
    work_item: Option<&WorkItem>,
    service: Option<&ServiceSnapshot>,
    repositories: &[RepositorySnapshot],
    default_github_owner: Option<&str>,
) -> Option<(String, Vec<String>)> {
    let planned_reference = work_item
        .and_then(|item| item.plan.get("repository"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let planned_repository = planned_reference.and_then(|reference| {
        repositories
            .iter()
            .find(|repository| repository_matches_reference(repository, reference))
    });
    let service_repository = service.and_then(|service| {
        service
            .repo_path
            .as_deref()
            .and_then(|repo_path| {
                repositories
                    .iter()
                    .find(|repository| repository.local_path.as_deref() == Some(repo_path))
            })
            .or_else(|| {
                service.repo_url.as_deref().and_then(|repo_url| {
                    repositories
                        .iter()
                        .find(|repository| repository.repo_url.as_deref() == Some(repo_url))
                })
            })
            .or_else(|| {
                repositories
                    .iter()
                    .find(|repository| repository.linked_services.contains(&service.service_key))
            })
    });
    let service_repository_has_url = service
        .and_then(|service| service.repo_url.as_deref())
        .is_some_and(|repo_url| !repo_url.trim().is_empty())
        || service_repository
            .and_then(|repository| {
                repository_snapshot_url_with_owner_fallback(repository, default_github_owner)
            })
            .is_some();
    let target_service = work_item
        .and_then(|item| item.target_service.as_deref())
        .or_else(|| service.map(|service| service.service_key.as_str()));
    let infrastructure_repository = if planned_reference.is_none() && !service_repository_has_url {
        infrastructure_service_repository(target_service, service, repositories)
    } else {
        None
    };
    let matched = planned_repository
        .or(service_repository)
        .or(infrastructure_repository);

    let repo_url = planned_repository
        .and_then(|repository| {
            repository_snapshot_url_with_owner_fallback(repository, default_github_owner)
        })
        .or_else(|| {
            planned_reference.and_then(|reference| {
                github_repository_url_with_owner_fallback(reference, default_github_owner)
            })
        })
        .or_else(|| service.and_then(|service| service.repo_url.clone()))
        .or_else(|| {
            service_repository.and_then(|repository| {
                repository_snapshot_url_with_owner_fallback(repository, default_github_owner)
            })
        })
        .or_else(|| {
            infrastructure_repository.and_then(|repository| {
                repository_snapshot_url_with_owner_fallback(repository, default_github_owner)
            })
        })?;
    let mut branches = Vec::new();
    for branch in [
        planned_repository.and_then(|repository| repository.current_branch.clone()),
        planned_repository.and_then(|repository| repository.default_branch.clone()),
        service.and_then(|service| service.repo_branch.clone()),
        matched.and_then(|repository| repository.current_branch.clone()),
        matched.and_then(|repository| repository.default_branch.clone()),
    ]
    .into_iter()
    .flatten()
    {
        let branch = branch.trim();
        if !branch.is_empty() && !branches.iter().any(|candidate| candidate == branch) {
            branches.push(branch.to_string());
        }
    }
    if branches.is_empty() && infrastructure_repository.is_some() {
        // The deployment-automation repository's verified default branch is
        // main; older discovery snapshots may not carry its branch metadata.
        branches.push("main".to_string());
    }

    Some((repo_url, branches))
}

/// The deployment-automation repository, for a platform service that has
/// no repository of its own: its change lives in the estate's Ansible tree.
///
/// Platform services are recognised by the kind discovery gives them
/// (database, storage, observability, infrastructure), not by a fixed list
/// of names. A tenant service without a discovered repository is not mapped:
/// its code may live in a repository discovery has not linked, and a change
/// made to the automation repository instead would be the wrong change.
fn infrastructure_service_repository<'a>(
    target_service: Option<&str>,
    service: Option<&ServiceSnapshot>,
    repositories: &'a [RepositorySnapshot],
) -> Option<&'a RepositorySnapshot> {
    let target_service = target_service?.trim().to_ascii_lowercase();
    let platform_kind = service.is_some_and(|service| {
        service.service_key.eq_ignore_ascii_case(&target_service)
            && matches!(
                service.kind.trim().to_ascii_lowercase().as_str(),
                "database" | "storage" | "observability" | "infrastructure"
            )
    });
    if !platform_kind
        && !matches!(
            target_service.as_str(),
            "grafana" | "node" | "postgres" | "prometheus" | "shared-storage"
        )
    {
        return None;
    }

    repositories.iter().find(|repository| {
        repository.repo_key.eq_ignore_ascii_case("swarmhpc")
            || repository.name.eq_ignore_ascii_case("swarmhpc")
    })
}

fn normalized_github_repository_reference(reference: &str) -> Option<String> {
    let reference = reference.trim().trim_end_matches('/');
    let path = reference
        .strip_prefix("https://github.com/")
        .or_else(|| reference.strip_prefix("http://github.com/"))
        .or_else(|| reference.strip_prefix("git@github.com:"))
        .unwrap_or(reference);
    let mut parts = path.split('/');
    let owner = parts.next()?.trim();
    let repository = parts.next()?.trim().trim_end_matches(".git");
    if parts.next().is_some()
        || !valid_github_repository_segment(owner)
        || !valid_github_repository_segment(repository)
    {
        return None;
    }
    Some(format!(
        "{}/{}",
        owner.to_ascii_lowercase(),
        repository.to_ascii_lowercase()
    ))
}

fn valid_github_repository_segment(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn github_repository_url(reference: &str) -> Option<String> {
    let identity = normalized_github_repository_reference(reference)?;
    Some(format!("https://github.com/{identity}.git"))
}

fn github_repository_url_with_owner_fallback(
    reference: &str,
    default_owner: Option<&str>,
) -> Option<String> {
    github_repository_url(reference).or_else(|| {
        let owner = default_owner?.trim();
        let repository = reference.trim().trim_end_matches(".git");
        if repository.contains('/')
            || repository.contains(':')
            || !valid_github_repository_segment(repository)
        {
            return None;
        }
        github_repository_url(&format!("{owner}/{repository}"))
    })
}

fn repository_matches_reference(repository: &RepositorySnapshot, reference: &str) -> bool {
    let Some(identity) = normalized_github_repository_reference(reference) else {
        return reference.trim().eq_ignore_ascii_case(&repository.name);
    };
    let repo_key_matches = normalized_github_repository_reference(&repository.repo_key)
        .is_some_and(|repo_key| repo_key == identity);
    let owner_name_matches = repository.owner.as_deref().is_some_and(|owner| {
        normalized_github_repository_reference(&format!("{owner}/{}", repository.name))
            .is_some_and(|owner_name| owner_name == identity)
    });
    let repository_name_matches = !reference.contains('/')
        && !reference.contains(':')
        && repository.name.eq_ignore_ascii_case(reference.trim());
    repo_key_matches || owner_name_matches || repository_name_matches
}

fn repository_snapshot_url(repository: &RepositorySnapshot) -> Option<String> {
    repository
        .repo_url
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .or_else(|| github_repository_url(&repository.repo_key))
        .or_else(|| {
            repository
                .owner
                .as_deref()
                .and_then(|owner| github_repository_url(&format!("{owner}/{}", repository.name)))
        })
}

fn repository_snapshot_url_with_owner_fallback(
    repository: &RepositorySnapshot,
    default_owner: Option<&str>,
) -> Option<String> {
    repository_snapshot_url(repository)
        .or_else(|| github_repository_url_with_owner_fallback(&repository.repo_key, default_owner))
        .or_else(|| github_repository_url_with_owner_fallback(&repository.name, default_owner))
}

async fn poll_refiner_job(
    client: &Client,
    config: &ConductorConfig,
    base_url: &str,
    job_id: &str,
    item: &mut WorkItem,
    execution: &mut WorkExecution,
    repository: &dyn ConductorRepository,
    event_callback: Option<&ExecutionEventCallback>,
) -> Result<Value> {
    // Follow the job for as long as it makes progress.  Only a job that has
    // shown no progress for longer than any finished Refiner run for the
    // same repository and workflow took in total is abandoned.  Queue time
    // in Refiner and a CI run still in progress are not a hang.  Refiner says
    // nothing while it waits for the builds, so GitHub is asked at the limit.
    let limit = follow_limit(repository, config, execution).await;
    let quiet_limit = Duration::from_secs(limit.seconds);
    tracing::debug!(
        target: "conductor::refiner",
        job_id,
        limit_seconds = limit.seconds,
        source = %limit.source,
        "following Refiner job"
    );
    let mut last_progress = tokio::time::Instant::now();
    let mut last_signature: Option<String> = None;
    // The builds may have ended just before GitHub is asked: Refiner then gets
    // the same time once more to say so.
    let mut asked_in_vain = false;
    let poll_interval = Duration::from_secs(config.execution.poll_interval_seconds.max(1));
    // Refiner may accept a job immediately but leave it queued while its
    // workers are busy. Keep the durable execution lease alive even when a
    // detail request itself takes longer than the normal polling interval.
    let heartbeat_interval = poll_interval.min(Duration::from_secs(30));
    let mut next_heartbeat = tokio::time::Instant::now() + heartbeat_interval;
    let mut last_status = String::new();
    let mut transient_failures = 0usize;
    let mut not_found_failures = 0usize;

    loop {
        let job_detail_path = format!("/api/jobs/{}", job_id);
        let detail_request = get_refiner_json(client, config, base_url, &job_detail_path);
        tokio::pin!(detail_request);
        let detail_result = loop {
            tokio::select! {
                result = &mut detail_request => break result,
                _ = tokio::time::sleep_until(next_heartbeat) => {
                    execution.updated_at = crate::models::now_utc();
                    repository.upsert_work_execution(execution).await?;
                    next_heartbeat = tokio::time::Instant::now() + heartbeat_interval;
                }
            }
        };
        let detail = match detail_result {
            Ok(detail) => {
                transient_failures = 0;
                not_found_failures = 0;
                detail
            }
            Err(error)
                if is_transient_refiner_poll_error(&error)
                    && transient_failures < REFINER_POLL_TRANSIENT_RETRY_LIMIT =>
            {
                transient_failures += 1;
                let backoff_seconds = REFINER_POLL_TRANSIENT_RETRY_BASE_SECONDS
                    .saturating_mul(1u64 << (transient_failures - 1));
                let backoff = Duration::from_secs(backoff_seconds);
                let remaining = quiet_limit.saturating_sub(last_progress.elapsed());
                if remaining <= backoff {
                    return Err(anyhow!(
                        "failed to poll Refiner job {} before deadline after {} transient retries: {error:#}",
                        job_id,
                        transient_failures,
                    ));
                }
                tracing::warn!(
                    target: "conductor::refiner",
                    job_id,
                    retry = transient_failures,
                    retry_limit = REFINER_POLL_TRANSIENT_RETRY_LIMIT,
                    backoff_seconds,
                    error = ?error,
                    "Transient Refiner poll failure; retrying"
                );
                tokio::time::sleep(backoff).await;
                continue;
            }
            Err(error)
                if is_refiner_job_not_found_error(&error)
                    && not_found_failures < REFINER_POLL_NOT_FOUND_GRACE_LIMIT =>
            {
                not_found_failures += 1;
                let backoff_seconds = REFINER_POLL_TRANSIENT_RETRY_BASE_SECONDS
                    .saturating_mul(1u64 << (not_found_failures - 1));
                let backoff = Duration::from_secs(backoff_seconds);
                let remaining = quiet_limit.saturating_sub(last_progress.elapsed());
                if remaining <= backoff {
                    return Err(anyhow!(
                        "Refiner job {} remained unavailable after {} publication retries: {error:#}",
                        job_id,
                        not_found_failures,
                    ));
                }
                tracing::warn!(
                    target: "conductor::refiner",
                    job_id,
                    retry = not_found_failures,
                    retry_limit = REFINER_POLL_NOT_FOUND_GRACE_LIMIT,
                    backoff_seconds,
                    error = ?error,
                    "Refiner job not visible yet; retrying publication check"
                );
                tokio::time::sleep(backoff).await;
                continue;
            }
            Err(error) => {
                return Err(anyhow!(
                    "failed to poll Refiner job {} after {} transient retries: {error:#}",
                    job_id,
                    transient_failures,
                ));
            }
        };
        let signature = refiner_progress_signature(&detail);
        if last_signature.as_deref() != Some(signature.as_str()) {
            last_progress = tokio::time::Instant::now();
            last_signature = Some(signature);
            asked_in_vain = false;
        }
        execution.latest_payload = detail.clone();
        let status = refiner_effective_status(&detail);
        let progress = detail
            .get("progress")
            .and_then(Value::as_i64)
            .map(|value| value.clamp(0, 100) as i32)
            .unwrap_or_else(|| match status.as_str() {
                "queued" => 40,
                "running" => 70,
                "completed" => 95,
                _ => item.progress_pct,
            });
        item.progress_pct = progress;
        execution.mark_status(match status.as_str() {
            "queued" => ExecutionStatus::Submitted,
            "running" | "paused" => ExecutionStatus::Running,
            "completed" | NOT_PROVEN => ExecutionStatus::Verifying,
            "cancelled" | "stopped" => ExecutionStatus::Cancelled,
            "failed" => ExecutionStatus::Failure,
            _ => execution.status,
        });
        if status != last_status {
            last_status = status.clone();
            // Keep the durable execution state ahead of its event so event
            // persistence cannot race the execution foreign-key insert, and
            // so a restart can resume from the observed Refiner state.
            repository.upsert_work_execution(execution).await?;
            repository.save_work_item(item).await?;
            emit_execution_event(
                event_callback,
                "execution.refiner_status",
                format!("Refiner job {} transitioned to {}", job_id, status),
                Some(item),
                Some(execution),
                Some(status.as_str()),
                json!({
                    "refiner_job_id": job_id,
                    "status": status,
                    "progress_pct": progress,
                }),
            );
        } else {
            repository.upsert_work_execution(execution).await?;
            repository.save_work_item(item).await?;
        }
        // save_work_item merged any concurrent change into `item`.  An abort
        // ends this execution; a hold lets the job finish but keeps the
        // operator's status (see operator_interruption).
        if item.status == WorkStatus::Aborted {
            return Err(anyhow!(
                "work item was aborted by an operator; stopped following Refiner job {}",
                job_id
            ));
        }

        if is_refiner_end_state(&status) {
            if needs_terminal_commit_refresh(&detail) {
                let mut refreshed = detail;
                for _ in 0..REFINER_TERMINAL_COMMIT_REFRESH_ATTEMPTS {
                    tokio::time::sleep(Duration::from_secs(
                        REFINER_TERMINAL_COMMIT_REFRESH_INTERVAL_SECONDS,
                    ))
                    .await;
                    let Ok(candidate) = get_refiner_json(
                        client,
                        config,
                        base_url,
                        format!("/api/jobs/{}", job_id).as_str(),
                    )
                    .await
                    else {
                        continue;
                    };
                    refreshed = candidate;
                    if extract_commit_sha(&refreshed).is_some() {
                        break;
                    }
                }
                return Ok(refreshed);
            }
            return Ok(detail);
        }
        if last_progress.elapsed() >= quiet_limit && refiner_ci_in_progress(&detail) {
            if builds_still_run(client, config, execution, &detail).await {
                last_progress = tokio::time::Instant::now();
                asked_in_vain = false;
            } else if !asked_in_vain {
                last_progress = tokio::time::Instant::now();
                asked_in_vain = true;
            }
        }
        if last_progress.elapsed() >= quiet_limit {
            return Err(anyhow!(
                "Refiner job {} timed out: no progress for {} s (limit {} s, {})",
                job_id,
                last_progress.elapsed().as_secs(),
                limit.seconds,
                limit.source
            ));
        }
        tokio::time::sleep(poll_interval).await;
    }
}

/// How long Conductor keeps following a Refiner job that shows no progress.
#[derive(Clone, Debug, PartialEq, Eq)]
struct FollowLimit {
    seconds: u64,
    /// Where the limit came from, for the audit trail.
    source: String,
}

/// A query window, not a decision bound: the newest executions hold the
/// Refiner runs that matter for the running Refiner and repository.
const FOLLOW_LIMIT_EXECUTION_WINDOW: usize = 2_000;

/// The longest run Refiner finished for the same repository and workflow,
/// from execution history.  No finished run can have gone without progress
/// for longer than it ran, so a job quiet for longer than that is unlike any
/// that finished.  Until such a run is on record, the configured job timeout
/// is used and labelled as the bootstrap.
async fn follow_limit(
    repository: &dyn ConductorRepository,
    config: &ConductorConfig,
    execution: &WorkExecution,
) -> FollowLimit {
    let key = |payload: &Value, field: &str| {
        payload
            .get(field)
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
            .to_string()
    };
    let repo_url = key(&execution.request_payload, "repo_url");
    let workflow = key(&execution.request_payload, "workflow");
    let history = repository
        .list_work_executions(FOLLOW_LIMIT_EXECUTION_WINDOW)
        .await
        .unwrap_or_default();
    let runs = history
        .iter()
        .filter(|other| other.id != execution.id)
        .filter(|other| {
            key(&other.request_payload, "repo_url") == repo_url
                && key(&other.request_payload, "workflow") == workflow
        })
        .filter_map(|other| finished_refiner_run_seconds(&other.latest_payload))
        .collect::<Vec<_>>();
    let poll_floor = config
        .execution
        .poll_interval_seconds
        .max(1)
        .saturating_mul(2);
    match runs.iter().max() {
        Some(longest) => FollowLimit {
            seconds: (*longest).max(poll_floor),
            source: format!(
                "measured: longest of {} finished Refiner run(s) for {} / {}",
                runs.len(),
                if repo_url.is_empty() { "no repository" } else { repo_url.as_str() },
                if workflow.is_empty() { "default workflow" } else { workflow.as_str() },
            ),
        },
        None => FollowLimit {
            seconds: config.execution.job_timeout_seconds.max(30),
            source: "bootstrap: configured job timeout; no finished Refiner run on record for this repository and workflow".to_string(),
        },
    }
}

/// Seconds a Refiner job ran, if Refiner itself finished it (completed or
/// failed, or without proof).  Cancelled and stopped jobs may have been stopped by Conductor
/// and are not evidence of how long a run takes.
fn finished_refiner_run_seconds(detail: &Value) -> Option<u64> {
    let status = detail.get("status").and_then(Value::as_str)?;
    if !matches!(status, "completed" | "failed" | NOT_PROVEN) {
        return None;
    }
    let started = parse_refiner_timestamp(detail.get("started_at")?.as_str()?)?;
    let finished = parse_refiner_timestamp(detail.get("finished_at")?.as_str()?)?;
    u64::try_from((finished - started).num_seconds()).ok()
}

/// Refiner writes job timestamps as `dd/mm/YYYY HH:MM:SS` (UTC); accept
/// RFC 3339 too.
fn parse_refiner_timestamp(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    let value = value.trim();
    if let Ok(parsed) = chrono::DateTime::parse_from_rfc3339(value) {
        return Some(parsed.with_timezone(&chrono::Utc));
    }
    chrono::NaiveDateTime::parse_from_str(value, "%d/%m/%Y %H:%M:%S")
        .ok()
        .map(|naive| naive.and_utc())
}

/// What changes in a job's detail while it makes progress: its status,
/// progress, stage states, last update, log tail and pushed commit.
fn refiner_progress_signature(detail: &Value) -> String {
    let stages = detail
        .get("stages")
        .and_then(Value::as_array)
        .map(|stages| {
            stages
                .iter()
                .map(|stage| {
                    format!(
                        "{}:{}",
                        stage.get("name").and_then(Value::as_str).unwrap_or(""),
                        stage.get("status").and_then(Value::as_str).unwrap_or("")
                    )
                })
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default();
    let logs = detail.get("logs").and_then(Value::as_array);
    json!({
        "status": detail.get("status"),
        "progress": detail.get("progress"),
        "stages": stages,
        "updated_at": detail.get("updated_at"),
        "log_count": logs.map(Vec::len),
        "last_log": logs.and_then(|logs| logs.last()).and_then(|line| line.get("ts")),
        "commit": detail.pointer("/repo_info/commit_sha"),
    })
    .to_string()
}

/// Whether GitHub still builds the change that a job pushed.  Without an answer
/// from GitHub nothing shows that it does.
async fn builds_still_run(
    client: &Client,
    config: &ConductorConfig,
    execution: &WorkExecution,
    detail: &Value,
) -> bool {
    let field = |key: &str| {
        detail
            .pointer(&format!("/repo_info/{key}"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    // The branch is pushed to the fork, where there is one.
    let named = field("fork_org")
        .or_else(|| field("owner"))
        .zip(field("fork_repo").or_else(|| field("repo")));
    let coordinate = named.or_else(|| {
        execution
            .request_payload
            .get("repo_url")
            .and_then(Value::as_str)
            .and_then(github_repository_coordinate)
    });
    let (Some((owner, repository)), Some(commit)) = (coordinate, field("commit_sha")) else {
        return false;
    };
    match github_builds_unfinished(client, config, &owner, &repository, &commit).await {
        Ok(unfinished) => unfinished,
        Err(error) => {
            tracing::warn!(
                target: "conductor::refiner",
                owner,
                repository,
                error = ?error,
                "GitHub did not say whether the builds of a pushed change still run"
            );
            false
        }
    }
}

/// True while Refiner has pushed the change and is waiting for its CI
/// verdict: the commit is recorded and no GitHub Actions report is yet.
fn refiner_ci_in_progress(detail: &Value) -> bool {
    let running = matches!(
        detail.get("status").and_then(Value::as_str),
        Some("running" | "queued")
    );
    let pushed = detail
        .pointer("/repo_info/commit_sha")
        .and_then(Value::as_str)
        .is_some_and(|sha| !sha.trim().is_empty());
    let reported = detail
        .pointer("/repo_info/github_actions")
        .is_some_and(|report| !report.is_null());
    running && pushed && !reported
}

/// The state of a Refiner job, or of an execution, that ended without an
/// error and without proof that the change builds.  Neither success nor
/// failure: nothing was verified, and nothing shows that the work is bad.
const NOT_PROVEN: &str = "not_proven";

fn is_refiner_end_state(status: &str) -> bool {
    matches!(
        status,
        "completed" | "failed" | "cancelled" | "stopped" | NOT_PROVEN
    )
}

/// What Conductor makes of a job's state.
///
/// Only the word `completed` means that Refiner finished the work.  A job that
/// is queued, running or paused has not ended, whatever its other fields say:
/// Refiner can set an end time and an exit code before it pushes the change and
/// waits for the builds.  Any other word, or none, never counts as finished
/// work: once such a job has an end time it has failed, if it shows an error,
/// or it is not proven.
fn refiner_effective_status(detail: &Value) -> String {
    let status = detail
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .trim()
        .to_ascii_lowercase();
    if is_refiner_end_state(&status) || matches!(status.as_str(), "queued" | "running" | "paused") {
        return status;
    }
    let ended = detail
        .get("finished_at")
        .and_then(Value::as_str)
        .is_some_and(|text| !text.trim().is_empty());
    if !ended {
        return status;
    }
    let exit_failed = detail
        .get("exit_code")
        .and_then(Value::as_i64)
        .is_some_and(|code| code != 0);
    let stage_failed = detail
        .get("stages")
        .and_then(Value::as_array)
        .is_some_and(|stages| {
            stages.iter().any(|stage| {
                stage
                    .get("status")
                    .and_then(Value::as_str)
                    .is_some_and(|stage_status| {
                        matches!(
                            stage_status.to_ascii_lowercase().as_str(),
                            "failed" | "blocked" | "cancelled"
                        )
                    })
            })
        });
    if exit_failed || stage_failed {
        "failed"
    } else {
        NOT_PROVEN
    }
    .to_string()
}

/// Whether the job pushed a change: Refiner reports the commit the change is
/// based on only then, and a build report only for a pushed change.
fn pushed_a_change(detail: &Value) -> bool {
    let commit = |key: &str| {
        detail
            .get("repo_info")
            .and_then(|repo| repo.get(key))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    detail
        .pointer("/repo_info/github_actions")
        .is_some_and(|report| !report.is_null())
        || commit("commit_sha")
            .zip(commit("base_commit_sha"))
            .is_some_and(|(commit, base)| commit != base)
}

/// Why GitHub has not proven the change that a job pushed.  `None` when it
/// has, or when the job pushed nothing.
///
/// A report may say "succeeded" although no build ran: every workflow of the
/// repository can be one that does not start for the job's branch.  So at
/// least one listed workflow must have a run, and every run must be of
/// exactly the pushed commit and have ended in success.
fn unproven_change(detail: &Value) -> Option<String> {
    if !pushed_a_change(detail) {
        return None;
    }
    let report = detail.pointer("/repo_info/github_actions");
    let Some(report) = report.filter(|value| !value.is_null()) else {
        return Some("the change was pushed without a report about its build".to_string());
    };
    if report.get("succeeded").and_then(Value::as_bool) != Some(true) {
        return Some("GitHub gave no successful verdict on the pushed change".to_string());
    }
    let runs = report
        .get("workflows")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|workflow| workflow.get("run").filter(|run| !run.is_null()))
        .collect::<Vec<_>>();
    if runs.is_empty() {
        return Some("no build started on GitHub for the pushed change".to_string());
    }
    let text = |value: Option<&Value>| {
        value
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
    };
    let pushed = text(detail.pointer("/repo_info/commit_sha"));
    if pushed.is_empty() || runs.iter().any(|run| text(run.get("head_sha")) != pushed) {
        return Some("the builds on GitHub were not of exactly the pushed commit".to_string());
    }
    runs.iter()
        .any(|run| text(run.get("conclusion")) != "success")
        .then(|| "a build on GitHub did not end in success".to_string())
}

/// Why a job that did not fail is not verified either.
fn not_proven_reason(
    status: &str,
    detail: &Value,
    needs_change: bool,
    checked_here: bool,
) -> Option<String> {
    match status {
        "completed" if needs_change && !pushed_a_change(detail) => {
            Some("the job ended without changing anything".to_string())
        }
        "completed" if !checked_here && !pushed_a_change(detail) => {
            Some("the job changed nothing, and nobody checked what it looked at".to_string())
        }
        "completed" => unproven_change(detail),
        NOT_PROVEN => Some(unproven_change(detail).unwrap_or_else(|| {
            "Refiner ended the job without proof, or in a state that Conductor does not know"
                .to_string()
        })),
        _ => None,
    }
}

/// The reason to hold a run as not proven.  `None` when it is verified, or
/// when something shows that the work itself is bad: then it has failed.
fn held_as_not_proven(verification: &Value) -> Option<String> {
    let reason = verification.get("not_proven")?.as_str()?;
    let listed = |key: &str| {
        verification
            .get(key)
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(Value::as_str).collect::<Vec<_>>())
            .unwrap_or_default()
    };
    let reasons = listed("reasons");
    let bad_work = !listed("stage_failures").is_empty()
        || (!reasons.is_empty()
            && crate::failure_cause::classify_error(&reasons.join("; ")).is_attributable());
    (!bad_work).then(|| reason.to_string())
}

fn needs_terminal_commit_refresh(detail: &Value) -> bool {
    refiner_effective_status(detail) == "failed"
        && detail.get("repo_info").is_some()
        && extract_commit_sha(detail).is_none()
}

/// Refiner's own account of a job.  With `needs_change`, a job that pushed
/// nothing has not done its work, even if it ended well.  `checked_here` says
/// that Conductor also runs the checks itself; otherwise a job that pushed
/// nothing has nothing but its own word.
fn verify_refiner_result(detail: &Value, needs_change: bool, checked_here: bool) -> Value {
    let status = refiner_effective_status(detail);
    let mut stage_failures = Vec::new();
    if let Some(stages) = detail.get("stages").and_then(Value::as_array) {
        for stage in stages {
            let name = stage.get("name").and_then(Value::as_str).unwrap_or("stage");
            let stage_status = stage
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_ascii_lowercase();
            if matches!(stage_status.as_str(), "failed" | "blocked" | "cancelled") {
                stage_failures.push(format!("{}:{}", name, stage_status));
            }
        }
    }

    let mut findings = Vec::new();
    collect_verification_findings(String::new(), detail, &mut findings);
    let not_proven = not_proven_reason(&status, detail, needs_change, checked_here);
    let passed = status == "completed"
        && not_proven.is_none()
        && stage_failures.is_empty()
        && findings.is_empty();
    json!({
        "passed": passed,
        "job_status": status,
        "not_proven": not_proven,
        "stage_failures": stage_failures,
        "reasons": findings,
    })
}

/// Keep the durable execution timestamp fresh while independent checks run.
/// Validation commands are bounded individually, but a project can have
/// several checks and the aggregate duration may exceed the stale-execution
/// threshold.  Without this heartbeat a healthy, long-running verification is
/// indistinguishable from a crashed Conductor process after a restart.
/// The commit, branch and remote of the change a Refiner job produced.
///
/// The commit comes from the terminal job detail ([`extract_commit_sha`]).
/// The branch is Refiner's reported `repo_info.branch`, else the work branch
/// Conductor requested; the remote is the reported or requested `repo_url`.
fn produced_change(terminal: &Value, request_payload: &Value) -> ProducedChange {
    let text = |value: Option<&Value>| {
        value
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string)
    };
    ProducedChange {
        commit_sha: extract_commit_sha(terminal),
        branch: text(terminal.pointer("/repo_info/branch"))
            .or_else(|| text(terminal.pointer("/repo_info/work_branch")))
            .or_else(|| text(request_payload.get("work_branch"))),
        repo_url: text(terminal.pointer("/repo_info/repo_url"))
            .or_else(|| text(request_payload.get("repo_url"))),
    }
}

async fn run_independent_validation_with_heartbeat(
    config: &crate::config::ValidationConfig,
    service: Option<&ServiceSnapshot>,
    required_checks: &[String],
    change: &ProducedChange,
    github_token: Option<&str>,
    execution: &mut WorkExecution,
    repository: &dyn ConductorRepository,
) -> Result<crate::validation::IndependentValidationReport> {
    let validation =
        run_independent_validation(config, service, required_checks, change, github_token);
    tokio::pin!(validation);
    let heartbeat_seconds = (config.timeout_seconds.max(1).min(60)).min(30).max(5);
    let heartbeat_interval = Duration::from_secs(heartbeat_seconds);

    loop {
        tokio::select! {
            report = &mut validation => return Ok(report),
            _ = tokio::time::sleep(heartbeat_interval) => {
                execution.updated_at = crate::models::now_utc();
                repository.upsert_work_execution(execution).await?;
            }
        }
    }
}

fn merge_independent_validation(
    verification: &mut Value,
    report: &crate::validation::IndependentValidationReport,
) {
    let payload = serde_json::to_value(report).unwrap_or_else(|_| json!({}));
    let failure_reasons = failure_reasons(report);
    if let Some(object) = verification.as_object_mut() {
        object.insert("independent_validation".to_string(), payload);
        object.insert(
            "independent_validation_enforced".to_string(),
            json!(report.enforced),
        );
        if report.enforced && !report.passed {
            object.insert("passed".to_string(), json!(false));
            let reasons = object
                .entry("reasons".to_string())
                .or_insert_with(|| json!([]));
            if let Some(items) = reasons.as_array_mut() {
                if failure_reasons.is_empty() {
                    items.push(json!(report.summary.clone()));
                } else {
                    for reason in failure_reasons {
                        items.push(json!(reason));
                    }
                }
            }
        }
    }
}

fn attach_independent_validation_payload(payload: Value, report: Value) -> Value {
    match payload {
        Value::Object(mut object) => {
            object.insert("independent_validation".to_string(), report);
            Value::Object(object)
        }
        other => json!({
            "refiner_result": other,
            "independent_validation": report,
        }),
    }
}

fn collect_verification_findings(prefix: String, value: &Value, findings: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                let next = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{}.{}", prefix, key)
                };
                let lowered = key.to_ascii_lowercase();
                let suspicious = lowered.contains("verification_failure")
                    || lowered.contains("verification_failures")
                    || lowered.contains("unresolved_verification_failures")
                    || lowered.contains("failed_tests")
                    || lowered.contains("failed_checks");
                if suspicious && value_is_problem(value) {
                    findings.push(format!("{} indicates a verification problem", next));
                }
                collect_verification_findings(next, value, findings);
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                collect_verification_findings(format!("{}[{}]", prefix, index), item, findings);
            }
        }
        _ => {}
    }
}

fn value_is_problem(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().map(|value| value > 0.0).unwrap_or(false),
        Value::String(text) => !text.trim().is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

async fn post_refiner_json(
    client: &Client,
    config: &ConductorConfig,
    base_url: &str,
    path: &str,
    body: &Value,
) -> Result<Value> {
    let effective_timeout_seconds = config
        .integrations
        .refiner
        .timeout_seconds
        .max(config.execution.refiner_operation_timeout_seconds)
        .max(1);
    let url = format!("{}{}", base_url.trim_end_matches('/'), path);
    let started = Instant::now();
    tracing::info!(
        target: "conductor::refiner",
        path,
        timeout_seconds = effective_timeout_seconds,
        "Refiner request started"
    );
    let mut request = client
        .post(&url)
        // Keep this request-scoped as well as client-scoped.  This makes the
        // long-running Refiner operation deadline explicit and prevents a
        // future shared-client change from silently restoring a short
        // discovery timeout.
        .timeout(Duration::from_secs(effective_timeout_seconds))
        .json(body);
    if let Some(token) = config.integrations.refiner.bearer_token.as_deref() {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.map_err(|error| {
        anyhow!(
            "Refiner request {path} failed after {} ms: {error}",
            started.elapsed().as_millis()
        )
    })?;
    let status = response.status();
    let result = decode_response(response).await;
    match &result {
        Ok(_) => tracing::info!(
            target: "conductor::refiner",
            path,
            status = status.as_u16(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "Refiner request completed"
        ),
        Err(error) => tracing::error!(
            target: "conductor::refiner",
            path,
            status = status.as_u16(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            error = ?error,
            "Refiner request returned an error"
        ),
    }
    result
}

fn execution_heartbeat_interval(config: &ConductorConfig) -> Duration {
    Duration::from_secs((config.execution.claim_ttl_seconds.max(60) / 3).clamp(1, 30))
}

/// Keep planning, estimate, and submission requests from expiring the durable
/// execution lease while Refiner is busy. The request deadline remains owned
/// by `post_refiner_json`; this only refreshes the execution record while it
/// waits for a response.
async fn refiner_request_with_heartbeat<T, F>(
    request: F,
    execution: &mut WorkExecution,
    repository: &dyn ConductorRepository,
    heartbeat_interval: Duration,
) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    let heartbeat_interval = heartbeat_interval.max(Duration::from_secs(1));
    tokio::pin!(request);
    let mut next_heartbeat = tokio::time::Instant::now() + heartbeat_interval;
    loop {
        tokio::select! {
            result = &mut request => return result,
            _ = tokio::time::sleep_until(next_heartbeat) => {
                execution.updated_at = crate::models::now_utc();
                repository.upsert_work_execution(execution).await?;
                next_heartbeat = tokio::time::Instant::now() + heartbeat_interval;
            }
        }
    }
}

async fn get_refiner_json(
    client: &Client,
    config: &ConductorConfig,
    base_url: &str,
    path: &str,
) -> Result<Value> {
    let effective_timeout_seconds = config.integrations.refiner.timeout_seconds.max(1);
    let url = format!("{}{}", base_url.trim_end_matches('/'), path);
    let started = Instant::now();
    tracing::debug!(
        target: "conductor::refiner",
        path,
        timeout_seconds = effective_timeout_seconds,
        "Refiner GET request started"
    );
    let mut request = client
        .get(url)
        .timeout(Duration::from_secs(effective_timeout_seconds));
    if let Some(token) = config.integrations.refiner.bearer_token.as_deref() {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.map_err(|error| {
        anyhow!(
            "Refiner GET request {path} failed after {} ms: {error}",
            started.elapsed().as_millis()
        )
    })?;
    let status = response.status();
    let result = decode_response(response).await;
    match &result {
        Ok(_) => tracing::debug!(
            target: "conductor::refiner",
            path,
            status = status.as_u16(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "Refiner GET request completed"
        ),
        Err(error) => tracing::warn!(
            target: "conductor::refiner",
            path,
            status = status.as_u16(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            error = ?error,
            "Refiner GET request returned an error"
        ),
    }
    result
}

fn is_transient_refiner_poll_error(error: &anyhow::Error) -> bool {
    let message = format!("{error:#}").to_ascii_lowercase();

    // Authentication and missing-job errors are deterministic. Retrying them
    // only delays the actionable failure and can never recover the execution.
    if message.contains("unauthorized")
        || message.contains("forbidden")
        || message.contains("not_found")
    {
        return false;
    }

    // decode_response includes the HTTP status so ordinary client errors
    // (bad request, validation failure, etc.) remain non-retryable while the
    // standard overload/rate-limit statuses are safely retried.
    if let Some(status_start) = message.find("status ") {
        let status = &message[status_start + "status ".len()..];
        let status_code: String = status.chars().take_while(char::is_ascii_digit).collect();
        if let Ok(status_code) = status_code.parse::<u16>() {
            return matches!(status_code, 408 | 425 | 429) || status_code >= 500;
        }
    }

    // Transport failures (timeouts, connection resets, and transient DNS or
    // connect errors) have no HTTP status and are safe to retry for polling.
    message.contains("timeout")
        || message.contains("timed out")
        || message.contains("connection")
        || message.contains("connect")
        || message.contains("reset")
        || message.contains("broken pipe")
        || message.contains("temporarily")
}

fn is_refiner_job_not_found_error(error: &anyhow::Error) -> bool {
    let message = format!("{error:#}").to_ascii_lowercase();
    message.contains("not_found")
        || message.contains("status 404")
        || message.contains("job not found")
}

async fn decode_response(response: reqwest::Response) -> Result<Value> {
    let status = response.status();
    let payload = response.json::<Value>().await.unwrap_or_else(|_| json!({}));
    if status.is_success() {
        return Ok(payload);
    }
    let message = payload
        .get("details")
        .and_then(Value::as_str)
        .or_else(|| payload.get("error").and_then(Value::as_str))
        .or_else(|| payload.get("message").and_then(Value::as_str))
        .unwrap_or("request failed");
    let prefix = match status {
        StatusCode::UNAUTHORIZED => "unauthorized",
        StatusCode::FORBIDDEN => "forbidden",
        StatusCode::NOT_FOUND => "not_found",
        _ => "upstream_error",
    };
    Err(anyhow!(
        "{} (status {}): {}",
        prefix,
        status.as_u16(),
        message
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::evaluate_work_item;
    use crate::{
        config::ConductorConfig,
        models::{DeliveryStage, NewWorkItem, ServiceHealth},
        storage::memory::MemoryRepository,
        validation::{IndependentValidationReport, ValidationCommandResult},
    };
    use axum::{
        Json, Router,
        routing::{get, post},
    };
    use chrono::Duration as ChronoDuration;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::tempdir;
    use tokio::net::TcpListener;

    fn sample_service() -> ServiceSnapshot {
        ServiceSnapshot {
            service_key: "conductor".to_string(),
            display_name: "Conductor".to_string(),
            kind: "tenant_service".to_string(),
            role_name: "continuum_tenant_conductor".to_string(),
            playbooks: vec![],
            host_targets: vec![],
            hosts: vec![],
            namespace: None,
            service_name: None,
            deployment_environment: Some(DeliveryStage::Production),
            internal_url: None,
            public_url: None,
            repo_path: Some("/tmp/conductor".to_string()),
            repo_url: Some("git@github.com:neuralmimicry/conductor.git".to_string()),
            repo_branch: Some("main".to_string()),
            health: ServiceHealth::Healthy,
            capabilities: vec![],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({}),
            discovered_at: crate::models::now_utc(),
            updated_at: crate::models::now_utc(),
        }
    }

    #[test]
    fn healthy_service_health_finding_is_revalidated_without_delivery_scope() {
        let mut item = WorkItem::from_new(NewWorkItem {
            title: "Stabilize Refiner".to_string(),
            summary: "Restore Refiner health".to_string(),
            target_service: Some("conductor".to_string()),
            dedupe_key: None,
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
            plan: json!({
                "action": "stabilize_service",
                "finding_key": "service_health:conductor",
            }),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        assert!(healthy_service_revalidation(&item, Some(&sample_service())).is_some());

        item.plan["required_files"] = json!(["src/main.rs"]);
        assert!(healthy_service_revalidation(&item, Some(&sample_service())).is_none());
    }

    #[test]
    fn unhealthy_or_non_health_items_still_require_refiner_delivery() {
        let mut service = sample_service();
        service.health = ServiceHealth::Degraded;
        let item = WorkItem::from_new(NewWorkItem {
            title: "Stabilize service".to_string(),
            summary: "Repair service".to_string(),
            target_service: Some("conductor".to_string()),
            dedupe_key: None,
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
            plan: json!({
                "action": "stabilize_service",
                "finding_key": "service_health:conductor",
            }),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        assert!(healthy_service_revalidation(&item, Some(&service)).is_none());

        let mut non_health = item;
        non_health.plan["finding_key"] = json!("repository_test_baseline:conductor");
        assert!(healthy_service_revalidation(&non_health, Some(&sample_service())).is_none());
    }

    async fn spawn_mock_github(conclusion: &'static str) -> (String, tokio::task::JoinHandle<()>) {
        let app = Router::new().route(
            "/repos/neuralmimicry/conductor/actions/workflows/ci.yml/runs",
            get(move || async move {
                Json(json!({
                    "workflow_runs": [
                        {
                            "id": 100,
                            "name": "CI",
                            "status": "completed",
                            "conclusion": conclusion,
                            "html_url": "https://github.com/neuralmimicry/conductor/actions/runs/100",
                            "run_number": 12,
                            "head_sha": "abc123",
                            "event": "push",
                            "updated_at": "2026-04-30T10:00:00Z"
                        }
                    ]
                }))
            }),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind github");
        let addr = listener.local_addr().expect("github addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve github");
        });
        (format!("http://{}", addr), handle)
    }

    async fn spawn_mock_refiner_execution_surface() -> (String, tokio::task::JoinHandle<()>) {
        async fn health() -> Json<Value> {
            Json(json!({"status": "ok"}))
        }

        async fn execution_plan() -> Json<Value> {
            Json(json!({
                "summary": "Stabilise the release gate.",
                "steps": [
                    "Audit the failing verification seam.",
                    "Extract the delivery helper.",
                    "Update the targeted tests.",
                    "Run the focused verification suite."
                ],
                "requirements_text": "Overview: Establish a test baseline for SwarmHPC.\n\nRequirements Register:\n- REQ-001: Add a minimal regression and smoke-test baseline to the SwarmHPC repository.\n",
                "project_name": "Release Stabiliser",
                "job_payload": {
                    "project_iterations": 4,
                    "project_max_steps": 12,
                    "source": "execution"
                }
            }))
        }

        async fn estimate() -> Json<Value> {
            Json(json!({"estimated_tokens": 512}))
        }

        async fn submit_job() -> Json<Value> {
            Json(json!({"job_id": "job-123"}))
        }

        async fn job_detail(_: axum::extract::Path<String>) -> Json<Value> {
            Json(json!({
                "status": "completed",
                "repo_info": proven_change(),
                "stages": [
                    {"name": "plan", "status": "completed"},
                    {"name": "apply", "status": "completed"},
                    {"name": "verify", "status": "completed"}
                ]
            }))
        }

        let app = Router::new()
            .route("/api/health", get(health))
            .route(REFINER_EXECUTION_PLAN_PATH, post(execution_plan))
            .route("/api/jobs/estimate", post(estimate))
            .route("/api/jobs", post(submit_job))
            .route("/api/jobs/{job_id}", get(job_detail));

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind refiner execution surface");
        let addr = listener.local_addr().expect("refiner execution addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve refiner execution surface");
        });
        (format!("http://{}", addr), handle)
    }

    async fn spawn_flaky_refiner_poll_surface()
    -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let attempts = Arc::new(AtomicUsize::new(0));
        let handler_attempts = Arc::clone(&attempts);
        let app = Router::new().route(
            "/api/jobs/{job_id}",
            get(move || {
                let attempts = Arc::clone(&handler_attempts);
                async move {
                    if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        (
                            axum::http::StatusCode::SERVICE_UNAVAILABLE,
                            Json(json!({"error": "Refiner temporarily overloaded"})),
                        )
                    } else {
                        (
                            axum::http::StatusCode::OK,
                            Json(json!({"status": "completed", "stages": []})),
                        )
                    }
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind flaky refiner surface");
        let addr = listener.local_addr().expect("flaky refiner addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve flaky refiner surface");
        });
        (format!("http://{}", addr), attempts, handle)
    }

    async fn spawn_slow_refiner_poll_surface() -> (String, tokio::task::JoinHandle<()>) {
        let app = Router::new().route(
            "/api/jobs/{job_id}",
            get(|| async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Json(json!({"status": "queued", "progress": 0, "stages": []}))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind slow Refiner surface");
        let addr = listener.local_addr().expect("slow Refiner addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve slow Refiner surface");
        });
        (format!("http://{}", addr), handle)
    }

    async fn spawn_mock_rollback_surface(
        successful: bool,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let mut report = proven_change()["github_actions"].clone();
        report["succeeded"] = json!(successful);
        spawn_rollback_surface_with_report(successful, report).await
    }

    async fn spawn_rollback_surface_with_report(
        successful: bool,
        report: Value,
    ) -> (String, tokio::task::JoinHandle<()>) {
        async fn submit_job() -> Json<Value> {
            Json(json!({"job_id": "rollback-job"}))
        }
        let status = if successful { "completed" } else { "failed" };
        let app = Router::new()
            .route("/api/jobs", post(submit_job))
            .route(
                "/api/jobs/{job_id}",
                get(move |_: axum::extract::Path<String>| {
                    let detail = json!({
                        "status": status,
                        "stages": [],
                        "repo_info": {"commit_sha": "abcdef1234567", "github_actions": report}
                    });
                    async move { Json(detail) }
                }),
            )
            .route("/healthz", get(|| async { Json(json!({"status": "ok"})) }));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind rollback surface");
        let addr = listener.local_addr().expect("rollback addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve rollback surface");
        });
        (format!("http://{}", addr), handle)
    }

    fn rollback_service(base_url: &str) -> ServiceSnapshot {
        let mut service = sample_service();
        service.service_key = "rollback-test".to_string();
        service.display_name = "Rollback test".to_string();
        service.internal_url = Some(base_url.to_string());
        service.repo_url = None;
        service
    }

    #[test]
    fn job_payload_inherits_repo_context_and_strict_policy() {
        let config = ConductorConfig::default();
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("stabilize:conductor".to_string()),
            title: "Stabilize Conductor".to_string(),
            summary: "Improve executor reliability".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: None,
            priority: None,
            progress_pct: None,
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "stabilize_service"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        let payload = build_job_payload(
            &config,
            &item,
            Some(&sample_service()),
            &[],
            &json!({"job_payload": {"workflow": "project_solver"}}),
        )
        .expect("payload");
        assert_eq!(
            payload.get("repo_url").and_then(Value::as_str),
            Some("git@github.com:neuralmimicry/conductor.git")
        );
        assert_eq!(
            payload
                .get("solver_command_policy_mode")
                .and_then(Value::as_str),
            Some("strict")
        );
        assert_eq!(payload.get("requirements_only"), Some(&json!(true)));
    }

    #[test]
    fn job_payload_recovers_repo_context_from_inventory_when_service_remote_is_missing() {
        let config = ConductorConfig::default();
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("inventory-context:conductor".to_string()),
            title: "Validate repository delivery".to_string(),
            summary: "Ensure the change is pushed to the owning repository".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: None,
            priority: None,
            progress_pct: None,
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "repository_delivery"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        let mut service = sample_service();
        service.repo_url = None;
        service.repo_branch = None;
        let repository = RepositorySnapshot {
            repo_key: "neuralmimicry/conductor".to_string(),
            name: "conductor".to_string(),
            owner: Some("neuralmimicry".to_string()),
            repo_url: Some("git@github.com:neuralmimicry/conductor.git".to_string()),
            local_path: Some("/tmp/conductor".to_string()),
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
            discovered_at: crate::models::now_utc(),
            updated_at: crate::models::now_utc(),
        };

        let payload = build_job_payload(
            &config,
            &item,
            Some(&service),
            &[repository],
            &json!({"job_payload": {"workflow": "project_solver"}}),
        )
        .expect("payload");

        assert_eq!(
            payload.get("repo_url").and_then(Value::as_str),
            Some("git@github.com:neuralmimicry/conductor.git")
        );
        assert_eq!(
            payload.get("repo_branch").and_then(Value::as_str),
            Some("main")
        );
        assert_eq!(
            payload.get("fork_org").and_then(Value::as_str),
            Some("neuralmimicry")
        );
        assert_eq!(
            payload.get("skip_fork").and_then(Value::as_bool),
            Some(true)
        );
    }

    #[test]
    fn infrastructure_jobs_use_swarmhpc_when_planner_repository_is_null_or_blank() {
        let config = ConductorConfig::default();
        let repository = RepositorySnapshot {
            repo_key: "swarmhpc".to_string(),
            name: "swarmhpc".to_string(),
            owner: None,
            repo_url: None,
            local_path: Some("/srv/swarmhpc".to_string()),
            default_branch: None,
            current_branch: None,
            language: Some("YAML".to_string()),
            frameworks: vec![],
            build_systems: vec!["ansible".to_string()],
            package_managers: vec![],
            runtime_type: Some("infrastructure".to_string()),
            deployment_type: Some("ansible".to_string()),
            purpose: Some("infrastructure automation".to_string()),
            criticality: "critical".to_string(),
            visibility: None,
            archived: false,
            linked_services: vec!["swarmhpc".to_string()],
            dependencies: vec![],
            capabilities: vec!["ansible".to_string()],
            inventory_sources: vec!["ansible_service".to_string()],
            metadata: json!({}),
            discovered_at: crate::models::now_utc(),
            updated_at: crate::models::now_utc(),
        };

        for target_service in [
            "postgres",
            "prometheus",
            "grafana",
            "shared-storage",
            "node",
        ] {
            let item = WorkItem::from_new(NewWorkItem {
                dedupe_key: Some(format!("infrastructure-repo:{target_service}")),
                title: format!("Review {target_service} infrastructure"),
                summary: "Apply a verified infrastructure change".to_string(),
                target_service: Some(target_service.to_string()),
                delivery_stage: None,
                validated_stages: vec![],
                rollout_strategy: None,
                status: None,
                priority: None,
                progress_pct: None,
                admin_override: false,
                execution_approved: true,
                verification_required: Some(true),
                tags: vec![],
                plan: json!({}),
                depends_on: vec![],
                source: None,
                scheduled_for: None,
            });
            let service = if target_service == "node" {
                None
            } else {
                let mut service = sample_service();
                service.service_key = target_service.to_string();
                service.display_name = target_service.to_string();
                service.repo_path = None;
                service.repo_url = None;
                service.repo_branch = None;
                Some(service)
            };
            let planner_payload = if target_service == "postgres" {
                json!({"job_payload": {"workflow": "project_solver", "repo_url": null, "repo_branch": ""}})
            } else {
                json!({"job_payload": {"workflow": "project_solver", "repo_url": "", "repo_branch": null}})
            };

            let payload = build_job_payload(
                &config,
                &item,
                service.as_ref(),
                &[repository.clone()],
                &planner_payload,
            )
            .expect("payload");

            assert_eq!(
                payload.get("repo_url").and_then(Value::as_str),
                Some("https://github.com/neuralmimicry/swarmhpc.git"),
                "target service {target_service}",
            );
            assert_eq!(
                payload.get("repo_branch").and_then(Value::as_str),
                Some("main"),
                "target service {target_service}",
            );
        }
    }

    #[test]
    fn job_payload_uses_planned_repository_when_inventory_has_no_remote() {
        let mut config = ConductorConfig::default();
        config.discovery.github.owner = "neuralmimicry".to_string();
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("repository-context:swarmhpc".to_string()),
            title: "Establish a test baseline for SwarmHPC".to_string(),
            summary: "Add a minimal regression and smoke-test baseline.".to_string(),
            target_service: Some("swarmhpc".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: None,
            priority: None,
            progress_pct: None,
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({
                "action": "establish_repository_test_baseline",
                "repository": "neuralmimicry/swarmhpc"
            }),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        let mut service = sample_service();
        service.service_key = "swarmhpc".to_string();
        service.repo_path = None;
        service.repo_url = None;
        service.repo_branch = None;
        let repository = RepositorySnapshot {
            repo_key: "neuralmimicry/swarmhpc".to_string(),
            name: "swarmhpc".to_string(),
            owner: None,
            repo_url: None,
            local_path: Some("/srv/neuralmimicry/swarmhpc".to_string()),
            default_branch: Some("main".to_string()),
            current_branch: None,
            language: Some("Ansible".to_string()),
            frameworks: vec![],
            build_systems: vec![],
            package_managers: vec![],
            runtime_type: Some("infrastructure".to_string()),
            deployment_type: Some("infrastructure".to_string()),
            purpose: None,
            criticality: "critical".to_string(),
            visibility: Some("public".to_string()),
            archived: false,
            linked_services: vec!["swarmhpc".to_string()],
            dependencies: vec![],
            capabilities: vec![],
            inventory_sources: vec!["ansible_inventory".to_string()],
            metadata: json!({}),
            discovered_at: crate::models::now_utc(),
            updated_at: crate::models::now_utc(),
        };

        let payload = build_job_payload(
            &config,
            &item,
            Some(&service),
            &[repository],
            &json!({"job_payload": {"workflow": "project_solver"}}),
        )
        .expect("payload");

        assert_eq!(
            payload.get("repo_url").and_then(Value::as_str),
            Some("https://github.com/neuralmimicry/swarmhpc.git")
        );
        assert_eq!(
            payload.get("repo_branch").and_then(Value::as_str),
            Some("main")
        );
        assert_eq!(
            payload.get("fork_org").and_then(Value::as_str),
            Some("neuralmimicry")
        );
        assert_eq!(
            payload.get("skip_fork").and_then(Value::as_bool),
            Some(true)
        );
    }

    #[test]
    fn job_payload_resolves_short_planned_repository_from_configured_github_owner() {
        let mut config = ConductorConfig::default();
        config.discovery.github.owner = "neuralmimicry".to_string();
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("repository-context:swarmhpc-short".to_string()),
            title: "Establish a test baseline for SwarmHPC".to_string(),
            summary: "Add a minimal regression and smoke-test baseline.".to_string(),
            target_service: Some("swarmhpc".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: None,
            priority: None,
            progress_pct: None,
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({
                "action": "establish_repository_test_baseline",
                "repository": "swarmhpc"
            }),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        let mut service = sample_service();
        service.service_key = "swarmhpc".to_string();
        service.repo_path = Some("/srv/neuralmimicry/swarmhpc".to_string());
        service.repo_url = None;
        service.repo_branch = None;
        let repository = RepositorySnapshot {
            repo_key: "swarmhpc".to_string(),
            name: "swarmhpc".to_string(),
            owner: None,
            repo_url: None,
            local_path: Some("/srv/neuralmimicry/swarmhpc".to_string()),
            default_branch: Some("main".to_string()),
            current_branch: None,
            language: Some("Ansible".to_string()),
            frameworks: vec![],
            build_systems: vec![],
            package_managers: vec![],
            runtime_type: Some("infrastructure".to_string()),
            deployment_type: Some("infrastructure".to_string()),
            purpose: None,
            criticality: "critical".to_string(),
            visibility: Some("public".to_string()),
            archived: false,
            linked_services: vec!["swarmhpc".to_string()],
            dependencies: vec![],
            capabilities: vec![],
            inventory_sources: vec!["ansible_inventory".to_string()],
            metadata: json!({}),
            discovered_at: crate::models::now_utc(),
            updated_at: crate::models::now_utc(),
        };

        let payload = build_job_payload(
            &config,
            &item,
            Some(&service),
            &[repository],
            &json!({"job_payload": {"workflow": "project_solver"}}),
        )
        .expect("payload");

        assert_eq!(
            payload.get("repo_url").and_then(Value::as_str),
            Some("https://github.com/neuralmimicry/swarmhpc.git")
        );
        assert_eq!(
            payload.get("repo_branch").and_then(Value::as_str),
            Some("main")
        );
        assert_eq!(
            payload.get("fork_org").and_then(Value::as_str),
            Some("neuralmimicry")
        );
        assert_eq!(
            payload.get("skip_fork").and_then(Value::as_bool),
            Some(true)
        );
    }

    #[test]
    fn job_payload_resolves_service_inventory_slug_from_configured_github_owner() {
        let mut config = ConductorConfig::default();
        config.discovery.github.owner = "neuralmimicry".to_string();
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("formal-gap:conductor-repository-context".to_string()),
            title: "Close estate discovery and resource-drift coverage".to_string(),
            summary: "Close the remaining estate discovery and resource-drift coverage gap."
                .to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: None,
            priority: None,
            progress_pct: None,
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "close_formal_gap"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        let mut service = sample_service();
        service.service_key = "conductor".to_string();
        service.repo_path = Some("/srv/neuralmimicry/conductor".to_string());
        service.repo_url = None;
        service.repo_branch = None;
        let repository = RepositorySnapshot {
            repo_key: "conductor".to_string(),
            name: "conductor".to_string(),
            owner: None,
            repo_url: None,
            local_path: Some("/srv/neuralmimicry/conductor".to_string()),
            default_branch: None,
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
            inventory_sources: vec!["ansible_inventory".to_string()],
            metadata: json!({}),
            discovered_at: crate::models::now_utc(),
            updated_at: crate::models::now_utc(),
        };

        let payload = build_job_payload(
            &config,
            &item,
            Some(&service),
            &[repository],
            &json!({"job_payload": {"workflow": "project_solver"}}),
        )
        .expect("payload");

        assert_eq!(
            payload.get("repo_url").and_then(Value::as_str),
            Some("https://github.com/neuralmimicry/conductor.git")
        );
        assert_eq!(
            payload.get("fork_org").and_then(Value::as_str),
            Some("neuralmimicry")
        );
        assert_eq!(
            payload.get("skip_fork").and_then(Value::as_bool),
            Some(true)
        );
    }

    #[test]
    fn refiner_plan_quality_gate_accepts_structured_plan() {
        validate_refiner_plan_response(&json!({
            "summary": "Inspect and repair the readiness gate",
            "steps": ["Inspect the current probe", "Add a focused test"],
            "job_payload": {"project_iterations": 2}
        }))
        .expect("structured plan");
        validate_refiner_plan_response(&json!({
            "summary": "Inspect and repair the readiness gate",
            "steps": [{"action": "Inspect the current probe"}],
        }))
        .expect("object-step plan");
    }

    #[test]
    fn refiner_plan_quality_gate_rejects_empty_or_malformed_plan() {
        assert!(validate_refiner_plan_response(&json!({})).is_err());
        assert!(
            validate_refiner_plan_response(&json!({
                "summary": "plan",
                "steps": ["inspect"],
                "job_payload": []
            }))
            .is_err()
        );
    }

    #[test]
    fn requirements_text_makes_structured_delivery_constraints_authoritative() {
        let constraints = format_authoritative_delivery_constraints(&json!({
            "outcomes": [
                "Conductor records scoped requirements for Refiner",
                "planner validation commands are enforced",
            ],
            "required_files": ["docs/refiner-supported-languages.md"],
            "required_verifications": ["cargo fmt --check", "cargo test"],
            "validation": ["cargo test --all-targets", "gh run watch"],
        }));
        assert!(constraints.contains(
            "Required work-item outcome REQ-014: Conductor records scoped requirements for Refiner (must be implemented and verified)."
        ));
        assert!(constraints.contains(
            "Required work-item outcome REQ-015: planner validation commands are enforced (must be implemented and verified)."
        ));
        assert!(constraints.contains(
            "Required file: docs/refiner-supported-languages.md (must exist in the delivered repository)."
        ));
        assert!(
            constraints
                .contains("Required verification command: cargo test (must be run and pass).")
        );
        assert!(constraints.contains(
            "Required verification command: cargo test --all-targets (must be run and pass)."
        ));
        assert!(
            constraints
                .contains("Required verification command: gh run watch (must be run and pass).")
        );
    }

    #[test]
    fn protected_rollout_contract_starts_at_integration_stage() {
        let config = ConductorConfig::default();
        let mut item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("conductor:protected-development".to_string()),
            title: "Improve Conductor tests".to_string(),
            summary: "Add a focused repository regression test.".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(crate::models::RolloutStrategy::Canary),
            status: None,
            priority: None,
            progress_pct: None,
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "repository_test_baseline"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        let service = sample_service();
        let development_policy = evaluate_work_item(&config, &item, Some(&service));
        assert!(!development_policy.sensitive_targets.is_empty());
        assert_eq!(
            safety_contract(&config, &development_policy, &item)["required"].as_bool(),
            Some(false)
        );

        item.delivery_stage = DeliveryStage::Integration;
        let integration_policy = evaluate_work_item(&config, &item, Some(&service));
        assert_eq!(
            safety_contract(&config, &integration_policy, &item)["required"].as_bool(),
            Some(true)
        );
    }

    #[test]
    fn safety_health_payload_rejects_explicit_degradation() {
        assert!(health_payload_is_healthy(
            &json!({"health": {"status": "ok"}})
        ));
        assert!(!health_payload_is_healthy(
            &json!({"health": {"status": "degraded"}})
        ));
        assert!(!health_payload_is_healthy(
            &json!({"health": {"ok": false}})
        ));
    }

    #[test]
    fn commit_extraction_accepts_only_safe_hexadecimal_ids() {
        assert_eq!(
            extract_commit_sha(&json!({"repo_info": {"commit_sha": "abcdef1234567"}})),
            Some("abcdef1234567".to_string())
        );
        assert_eq!(
            extract_commit_sha(&json!({"repo_info": {"commit_sha": "--danger"}})),
            None
        );
    }

    #[tokio::test]
    async fn automatic_rollback_reports_successful_recovery() {
        let (base_url, handle) = spawn_mock_rollback_surface(true).await;
        let mut config = ConductorConfig::default();
        config.safety.health_check_window_seconds = 1;
        config.safety.health_check_interval_seconds = 1;
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("rollback:success".to_string()),
            title: "Protected change".to_string(),
            summary: "Rollback test".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::InOperation),
            priority: Some(90),
            progress_pct: Some(50),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "change"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        execution.request_payload = json!({
            "repo_url": "https://github.com/neuralmimicry/conductor",
            "repo_branch": "main",
            "work_branch": "conductor/rollback-success"
        });
        let service = rollback_service(&base_url);
        let result = automatic_rollback(
            &build_http_client(2).expect("client"),
            &config,
            &base_url,
            &item,
            &execution,
            Some(&service),
            &json!({"status": "completed"}),
            "abcdef1234567",
            &json!({"passed": false}),
        )
        .await;
        assert_eq!(result["attempted"], json!(true));
        assert_eq!(result["succeeded"], json!(true));
        assert_eq!(result["job_id"], json!("rollback-job"));
        assert_eq!(result["recovery_health"]["passed"], json!(true));
        handle.abort();
    }

    #[tokio::test]
    async fn automatic_rollback_reports_failed_recovery_without_claiming_success() {
        let (base_url, handle) = spawn_mock_rollback_surface(false).await;
        let mut config = ConductorConfig::default();
        config.safety.health_check_window_seconds = 1;
        config.safety.health_check_interval_seconds = 1;
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("rollback:failure".to_string()),
            title: "Protected change".to_string(),
            summary: "Rollback failure test".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::InOperation),
            priority: Some(90),
            progress_pct: Some(50),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "change"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        execution.request_payload = json!({
            "repo_url": "https://github.com/neuralmimicry/conductor",
            "repo_branch": "main",
            "work_branch": "conductor/rollback-failure"
        });
        let service = rollback_service(&base_url);
        let result = automatic_rollback(
            &build_http_client(2).expect("client"),
            &config,
            &base_url,
            &item,
            &execution,
            Some(&service),
            &json!({"status": "completed"}),
            "abcdef1234567",
            &json!({"passed": false}),
        )
        .await;
        assert_eq!(result["attempted"], json!(true));
        assert_eq!(result["succeeded"], json!(false));
        handle.abort();
    }

    /// A protected target whose run ends with `status` and a report about
    /// builds of which none ran.
    async fn protected_run(
        status: &str,
        rollback_report: Value,
    ) -> (WorkItem, WorkExecution, Value) {
        let (base_url, handle) = spawn_rollback_surface_with_report(true, rollback_report).await;
        let mut config = ConductorConfig::default();
        config.safety.health_check_window_seconds = 1;
        config.safety.health_check_interval_seconds = 1;
        config.execution.poll_interval_seconds = 1;
        config.validation.enabled = false;
        config.validation.require_success = false;
        let mut item = operator_race_item();
        item.status = WorkStatus::InOperation;
        item.delivery_stage = DeliveryStage::Integration;
        item.plan = json!({"action": "change"});
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        execution.request_payload =
            json!({"repo_url": "https://example.test/r", "work_branch": "conductor/x"});
        let repository = MemoryRepository::new();
        repository.upsert_work_item(&item).await.expect("item");
        let service = rollback_service(&base_url);
        let execution = complete_refiner_execution(
            &repository,
            &config,
            &mut item,
            execution,
            None,
            &build_http_client(2).expect("client"),
            &base_url,
            "job",
            Some(&service),
            &ResumeContext {
                required_verifications: Vec::new(),
                requires_live_protected_readiness: true,
                safety_contract: json!({"required": true}),
                safety_baseline: json!({"passed": true}),
                process: Uuid::new_v4(),
            },
            json!({"status": status, "repo_info": {"commit_sha": "abcdef1234567",
                "github_actions": {"succeeded": true, "workflows": []}}}),
        )
        .await
        .expect("execution");
        handle.abort();
        let rollback = execution.latest_payload["safety"]["rollback"].clone();
        (item, execution, rollback)
    }

    /// The change is on a branch of its own and nothing shows that it is bad,
    /// so it is not reverted.  A failed run still is, and a revert without a
    /// build that ran has not succeeded.
    #[tokio::test]
    async fn a_protected_run_without_proof_is_not_rolled_back() {
        let (item, execution, rollback) =
            protected_run("completed", json!({"succeeded": true})).await;
        assert!(execution.is_not_proven());
        assert_eq!(rollback["attempted"], false);
        assert_eq!(item.status, WorkStatus::OnHold);
        assert!(!item.stage_is_validated(DeliveryStage::Integration));

        for (report, succeeded) in [
            (proven_change()["github_actions"].clone(), true),
            (json!({"succeeded": true}), false),
            (json!({"succeeded": true, "workflows": []}), false),
        ] {
            let (item, execution, rollback) = protected_run("failed", report).await;
            assert_eq!(execution.status, ExecutionStatus::Failure);
            assert_eq!(rollback["attempted"], true);
            assert_eq!(rollback["succeeded"], succeeded);
            assert_eq!(rollback["github_actions_passed"], succeeded);
            assert_eq!(item.status, WorkStatus::Failure);
        }
    }

    #[test]
    fn job_payload_uses_configured_canary_percentage() {
        let mut config = ConductorConfig::default();
        config.delivery.production_canary_percentage = 25;
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("promote:conductor".to_string()),
            title: "Promote Conductor".to_string(),
            summary: "Promote the release candidate to production".to_string(),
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
            plan: json!({"action": "promote_release"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        let payload = build_job_payload(
            &config,
            &item,
            Some(&sample_service()),
            &[],
            &json!({"job_payload": {"workflow": "project_solver"}}),
        )
        .expect("payload");
        assert_eq!(
            payload
                .get("rollout")
                .and_then(Value::as_object)
                .and_then(|rollout| rollout.get("canary_percentage"))
                .and_then(Value::as_u64),
            Some(25)
        );
        assert_eq!(
            payload.get("llm_max_tokens").and_then(Value::as_i64),
            Some(DEFAULT_REFINER_LLM_MAX_TOKENS)
        );
    }

    #[test]
    fn job_payload_includes_deployment_automation_context() {
        let temp = tempdir().expect("tempdir");
        let ansible_root = temp.path().join("ansible");
        std::fs::create_dir_all(ansible_root.join("inventory")).expect("inventory");
        std::fs::create_dir_all(ansible_root.join("roles")).expect("roles");
        std::fs::write(ansible_root.join("ansible.cfg"), "[defaults]\n").expect("cfg");
        std::fs::write(
            ansible_root.join("inventory").join("hosts.ini"),
            "[all]\nlocalhost ansible_connection=local\n",
        )
        .expect("hosts");

        let mut config = ConductorConfig::default();
        config.discovery.ansible_root = ansible_root.clone();
        let mut service = sample_service();
        service.playbooks = vec!["continuum_tenant_conductor_site.yml".to_string()];
        service.host_targets = vec!["rk1".to_string()];
        service.hosts = vec!["spirit".to_string()];

        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("rollout:conductor".to_string()),
            title: "Roll out Conductor".to_string(),
            summary: "Apply a controlled runtime restart".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::IntegrationTesting),
            validated_stages: vec![DeliveryStage::Development, DeliveryStage::Testing],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::Scheduled),
            priority: Some(80),
            progress_pct: Some(50),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "rollout_restart"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });

        let payload =
            build_job_payload(&config, &item, Some(&service), &[], &json!({})).expect("payload");
        let deployment = payload
            .get("deployment_automation")
            .and_then(Value::as_object)
            .expect("deployment automation");
        assert_eq!(
            deployment.get("ansible_root").and_then(Value::as_str),
            Some(ansible_root.to_string_lossy().as_ref())
        );
        assert_eq!(
            deployment
                .get("playbooks")
                .and_then(Value::as_array)
                .and_then(|playbooks| playbooks.first())
                .and_then(Value::as_str),
            Some("continuum_tenant_conductor_site.yml")
        );
    }

    #[test]
    fn verification_fails_when_failed_stage_exists() {
        let report = verify_refiner_result(
            &json!({
                "status": "completed",
                "stages": [
                    {"name": "plan", "status": "completed"},
                    {"name": "verify", "status": "failed"}
                ]
            }),
            false,
            true,
        );
        assert_eq!(report.get("passed").and_then(Value::as_bool), Some(false));
    }

    /// Refiner sets an end time and an exit code when its solver ends, and then
    /// pushes the change and waits for the builds.  The job still runs.
    #[test]
    fn a_running_job_has_not_ended_whatever_its_other_fields_say() {
        for status in ["running", "queued", "paused", "Running"] {
            for (exit_code, stage) in [(0, "completed"), (2, "failed")] {
                let detail = json!({
                    "status": status,
                    "progress": 100,
                    "finished_at": "01/09/2026 13:26:24",
                    "exit_code": exit_code,
                    "stages": [{"name": "execute", "status": stage}]
                });
                let word = refiner_effective_status(&detail);
                assert_eq!(word, status.to_ascii_lowercase());
                assert!(!is_refiner_end_state(&word), "{status}");
                for needs_change in [true, false] {
                    let report = verify_refiner_result(&detail, needs_change, true);
                    assert_eq!(report["passed"], false, "{status}");
                }
            }
        }
    }

    #[test]
    fn transient_refiner_poll_errors_are_retryable_but_auth_and_missing_jobs_are_not() {
        assert!(is_transient_refiner_poll_error(&anyhow!(
            "upstream_error (status 503): temporarily overloaded"
        )));
        assert!(is_transient_refiner_poll_error(&anyhow!(
            "Refiner GET request failed after 1000 ms: request timed out"
        )));
        assert!(!is_transient_refiner_poll_error(&anyhow!(
            "unauthorized (status 401): invalid token"
        )));
        assert!(!is_transient_refiner_poll_error(&anyhow!(
            "not_found (status 404): job does not exist"
        )));
        assert!(!is_transient_refiner_poll_error(&anyhow!(
            "upstream_error (status 400): invalid job id"
        )));
    }

    /// Between the end of its solver and the verdict on the pushed change, a
    /// job reports an end time and an exit code, and that it is running.
    #[tokio::test]
    async fn a_job_is_followed_until_its_state_says_that_it_ended() {
        let answers = Arc::new(std::sync::Mutex::new(vec![
            json!({"status": "failed", "finished_at": "01/01/2027 12:09:00", "exit_code": 1}),
            json!({"status": "running", "finished_at": "01/01/2027 12:00:00", "exit_code": 2,
                "stages": [{"name": "execute", "status": "failed"}]}),
            json!({"status": "running", "finished_at": "01/01/2027 12:00:00", "exit_code": 0}),
        ]));
        let left = answers.clone();
        let app = Router::new().route(
            "/api/jobs/{job_id}",
            get(move || {
                let answer = left.lock().unwrap().pop().unwrap_or_default();
                async move { Json(answer) }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base_url = format!("http://{}", listener.local_addr().expect("addr"));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
        let mut config = ConductorConfig::default();
        config.execution.poll_interval_seconds = 1;
        let repository = MemoryRepository::new();
        let mut item = operator_race_item();
        repository.upsert_work_item(&item).await.expect("item");
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        let detail = poll_refiner_job(
            &build_http_client(2).expect("client"),
            &config,
            &base_url,
            "job",
            &mut item,
            &mut execution,
            &repository,
            None,
        )
        .await
        .expect("detail");
        server.abort();
        assert_eq!(detail["status"], "failed");
        assert!(answers.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn poll_refiner_job_recovers_from_transient_upstream_failure() {
        let (base_url, attempts, handle) = spawn_flaky_refiner_poll_surface().await;
        let mut config = ConductorConfig::default();
        config.integrations.refiner.base_url = Some(base_url.clone());
        config.integrations.refiner.timeout_seconds = 2;
        config.execution.poll_interval_seconds = 1;
        config.execution.job_timeout_seconds = 30;

        let repository = Arc::new(MemoryRepository::new());
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("poll:transient-refiner".to_string()),
            title: "Poll transient Refiner failure".to_string(),
            summary: "Retry a temporary Refiner overload".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::Scheduled),
            priority: Some(80),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "poll"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        repository
            .upsert_work_item(&item)
            .await
            .expect("insert poll work item");
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );

        let detail = poll_refiner_job(
            &build_http_client(2).expect("client"),
            &config,
            &base_url,
            "flaky-job",
            &mut item.clone(),
            &mut execution,
            repository.as_ref(),
            None,
        )
        .await
        .expect("poll should recover");

        assert_eq!(
            detail.get("status").and_then(Value::as_str),
            Some("completed")
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        handle.abort();
    }

    /// A Refiner surface whose job reports progress for `progress_polls`
    /// polls and then completes; with `stuck`, it never changes at all.
    async fn spawn_progressing_refiner_surface(
        progress_polls: usize,
        stuck: bool,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let polls = Arc::new(AtomicUsize::new(0));
        let app = Router::new().route(
            "/api/jobs/{job_id}",
            get(move || {
                let polls = Arc::clone(&polls);
                async move {
                    let poll = polls.fetch_add(1, Ordering::SeqCst);
                    if stuck {
                        return Json(json!({
                            "status": "running",
                            "progress": 15,
                            "updated_at": "23/12/2026 11:22:43",
                            "stages": [{"name": "execute", "status": "running"}],
                        }));
                    }
                    if poll < progress_polls {
                        Json(json!({
                            "status": "running",
                            "progress": 15,
                            "updated_at": format!("23/12/2026 11:{:02}:00", poll),
                            "stages": [{"name": "execute", "status": "running"}],
                        }))
                    } else {
                        Json(json!({"status": "completed", "stages": []}))
                    }
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind progressing Refiner surface");
        let addr = listener.local_addr().expect("progressing Refiner addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve progressing Refiner surface");
        });
        (format!("http://{}", addr), handle)
    }

    fn finished_run(repo_url: &str, workflow: &str, seconds: i64, status: &str) -> WorkExecution {
        let mut execution = WorkExecution::new(
            Uuid::new_v4(),
            None,
            DeliveryStage::Development,
            RolloutStrategy::Direct,
        );
        execution.request_payload = json!({"repo_url": repo_url, "workflow": workflow});
        let started =
            chrono::NaiveDateTime::parse_from_str("23/12/2026 10:00:00", "%d/%m/%Y %H:%M:%S")
                .expect("time");
        let finished = started + ChronoDuration::seconds(seconds);
        execution.latest_payload = json!({
            "status": status,
            "started_at": started.format("%d/%m/%Y %H:%M:%S").to_string(),
            "finished_at": finished.format("%d/%m/%Y %H:%M:%S").to_string(),
        });
        execution.mark_status(ExecutionStatus::Success);
        execution
    }

    #[tokio::test]
    async fn follow_limit_is_the_longest_finished_run_or_the_labelled_bootstrap() {
        let repository = MemoryRepository::new();
        let mut config = ConductorConfig::default();
        config.execution.job_timeout_seconds = 1_800;
        let mut current = WorkExecution::new(
            Uuid::new_v4(),
            None,
            DeliveryStage::Development,
            RolloutStrategy::Direct,
        );
        current.request_payload = json!({
            "repo_url": "https://github.com/neuralmimicry/conductor",
            "workflow": "project_solver",
        });

        let limit = follow_limit(&repository, &config, &current).await;
        assert_eq!(limit.seconds, 1_800);
        assert!(limit.source.starts_with("bootstrap"), "{}", limit.source);

        for execution in [
            finished_run(
                "https://github.com/neuralmimicry/conductor",
                "project_solver",
                2_400,
                "completed",
            ),
            finished_run(
                "https://github.com/neuralmimicry/conductor",
                "project_solver",
                3_600,
                "failed",
            ),
            // Not evidence: stopped by someone else, another repository or
            // another workflow.
            finished_run(
                "https://github.com/neuralmimicry/conductor",
                "project_solver",
                90_000,
                "cancelled",
            ),
            finished_run(
                "https://github.com/neuralmimicry/gail",
                "project_solver",
                50_000,
                "completed",
            ),
            finished_run(
                "https://github.com/neuralmimicry/conductor",
                "rollback",
                40_000,
                "completed",
            ),
        ] {
            repository
                .upsert_work_execution(&execution)
                .await
                .expect("execution");
        }
        let limit = follow_limit(&repository, &config, &current).await;
        assert_eq!(limit.seconds, 3_600);
        assert!(
            limit.source.starts_with("measured: longest of 2"),
            "{}",
            limit.source
        );

        assert!(parse_refiner_timestamp("2026-12-23T10:00:00Z").is_some());
        assert!(parse_refiner_timestamp("23/12/2026 10:00:00").is_some());
        assert!(parse_refiner_timestamp("yesterday").is_none());
    }

    #[test]
    fn a_pushed_change_waiting_for_ci_is_in_progress() {
        let waiting = json!({"status": "running", "repo_info": {"commit_sha": "abc"}});
        assert!(refiner_ci_in_progress(&waiting));
        let reported = json!({"status": "running", "repo_info": {"commit_sha": "abc", "github_actions": {"succeeded": true}}});
        assert!(!refiner_ci_in_progress(&reported));
        let not_pushed = json!({"status": "running", "repo_info": {}});
        assert!(!refiner_ci_in_progress(&not_pushed));
    }

    async fn poll_with_history(base_url: String, limit_seconds: i64) -> Result<Value> {
        let mut config = ConductorConfig::default();
        config.integrations.refiner.base_url = Some(base_url.clone());
        config.integrations.refiner.timeout_seconds = 5;
        config.discovery.github.api_base_url = base_url.clone();
        config.execution.poll_interval_seconds = 1;
        config.execution.job_timeout_seconds = 30;
        let repository = Arc::new(MemoryRepository::new());
        repository
            .upsert_work_execution(&finished_run(
                "https://github.com/neuralmimicry/conductor",
                "project_solver",
                limit_seconds,
                "completed",
            ))
            .await
            .expect("history");
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("poll:progress".to_string()),
            title: "Follow a progressing job".to_string(),
            summary: "Fixture".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::InOperation),
            priority: Some(80),
            progress_pct: Some(40),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "poll"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        repository.upsert_work_item(&item).await.expect("item");
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        execution.request_payload = json!({
            "repo_url": "https://github.com/neuralmimicry/conductor",
            "workflow": "project_solver",
        });
        poll_refiner_job(
            &build_http_client(5).expect("client"),
            &config,
            &base_url,
            "progressing-job",
            &mut item.clone(),
            &mut execution,
            repository.as_ref(),
            None,
        )
        .await
    }

    /// The fixed deadline cancelled jobs that were still working (the last
    /// six were updated a minute before Conductor gave up).  A job that keeps
    /// making progress is followed past the limit; one that stops is not.
    #[tokio::test]
    async fn poll_follows_a_progressing_job_past_its_quiet_limit() {
        let (base_url, server) = spawn_progressing_refiner_surface(5, false).await;
        let detail = poll_with_history(base_url, 2)
            .await
            .expect("a progressing job is followed to completion");
        assert_eq!(detail["status"], "completed");
        server.abort();

        let (base_url, server) = spawn_progressing_refiner_surface(0, true).await;
        let error = poll_with_history(base_url, 2)
            .await
            .expect_err("a job without progress is abandoned");
        let message = format!("{error:#}");
        assert!(message.contains("timed out: no progress"), "{message}");
        assert!(message.contains("measured"), "{message}");
        server.abort();
    }

    /// Follows a job that pushed a change and waits for its builds.  GitHub
    /// gives one answer after the other, then the last one again.  The job
    /// ends after so many questions to GitHub.
    async fn follow_waiting_job(
        github: &'static [&'static str],
        ends_after: usize,
    ) -> (Result<Value>, usize) {
        const COMMIT: &str = "abcdef1234567890abcdef1234567890abcdef12";
        let asked = Arc::new(AtomicUsize::new(0));
        let (questions, count) = (Arc::clone(&asked), Arc::clone(&asked));
        let app = Router::new()
            .route(
                "/api/jobs/{job_id}",
                get(move || {
                    let ended = questions.load(Ordering::SeqCst) >= ends_after;
                    async move {
                        Json(json!({
                            "status": if ended { "completed" } else { "running" },
                            "finished_at": "01/01/2027 12:00:00",
                            "exit_code": 0,
                            "repo_info": {"owner": "someone", "repo": "conductor",
                                "fork_org": "neuralmimicry", "commit_sha": COMMIT},
                        }))
                    }
                }),
            )
            .route(
                "/repos/neuralmimicry/conductor/actions/runs",
                get(move |uri: axum::http::Uri| {
                    let question = count.fetch_add(1, Ordering::SeqCst);
                    let answer = github[question.min(github.len() - 1)];
                    let exact = uri
                        .query()
                        .is_some_and(|query| query.contains(&format!("head_sha={COMMIT}")));
                    async move {
                        if answer == "error" || !exact {
                            return Err(StatusCode::INTERNAL_SERVER_ERROR);
                        }
                        Ok(Json(json!({"workflow_runs": [
                            {"id": 1, "status": "completed"}, {"id": 2, "status": answer}]})))
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base_url = format!("http://{}", listener.local_addr().expect("addr"));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
        let followed =
            tokio::time::timeout(Duration::from_secs(120), poll_with_history(base_url, 2))
                .await
                .expect("no job is followed for ever");
        server.abort();
        (followed, asked.load(Ordering::SeqCst))
    }

    /// Refiner says nothing while it waits for the builds of a pushed change,
    /// and nothing either if it hangs.  GitHub knows which one it is.
    #[tokio::test]
    async fn a_silent_wait_lasts_as_long_as_github_builds() {
        let (long, just_ended, hangs, no_answer) = tokio::join!(
            follow_waiting_job(&["in_progress"], 3),
            follow_waiting_job(&["completed"], 1),
            follow_waiting_job(&["completed", "queued", "completed"], usize::MAX),
            follow_waiting_job(&["error"], usize::MAX),
        );
        for (followed, name) in [(long, "a long build"), (just_ended, "ended a moment ago")] {
            assert_eq!(followed.0.expect(name)["status"], "completed", "{name}");
        }
        for (followed, questions, name) in
            [(hangs, 4, "Refiner hangs"), (no_answer, 2, "no answer")]
        {
            let message = format!("{:#}", followed.0.expect_err(name));
            assert!(
                message.contains("timed out: no progress"),
                "{name}: {message}"
            );
            assert_eq!(followed.1, questions, "{name}");
        }
    }

    #[tokio::test]
    async fn poll_refiner_job_heartbeats_while_detail_request_is_slow() {
        let (base_url, server) = spawn_slow_refiner_poll_surface().await;
        let mut config = ConductorConfig::default();
        config.integrations.refiner.base_url = Some(base_url.clone());
        config.integrations.refiner.timeout_seconds = 15;
        config.execution.poll_interval_seconds = 1;
        config.execution.job_timeout_seconds = 30;
        config.execution.claim_ttl_seconds = 60;

        let repository = Arc::new(MemoryRepository::new());
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("poll:slow-refiner-heartbeat".to_string()),
            title: "Keep a slow Refiner poll alive".to_string(),
            summary: "A queued Refiner job can take longer than one detail request".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::InOperation),
            priority: Some(80),
            progress_pct: Some(40),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "poll"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        repository
            .upsert_work_item(&item)
            .await
            .expect("insert slow-poll work item");
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        execution.mark_status(ExecutionStatus::Running);
        execution.refiner_job_id = Some("slow-job".to_string());
        execution.updated_at = crate::models::now_utc() - ChronoDuration::seconds(120);
        repository
            .upsert_work_execution(&execution)
            .await
            .expect("insert active execution with an old heartbeat");

        let poll_repository = Arc::clone(&repository);
        let poll_config = config.clone();
        let client = build_http_client(15).expect("client");
        let poll = tokio::spawn(async move {
            let mut item = item;
            poll_refiner_job(
                &client,
                &poll_config,
                &base_url,
                "slow-job",
                &mut item,
                &mut execution,
                poll_repository.as_ref(),
                None,
            )
            .await
        });

        tokio::time::sleep(Duration::from_millis(1500)).await;
        let (reconciled, _) = reconcile_stale_executions(repository.as_ref(), &config, None)
            .await
            .expect("reconcile active executions");
        assert_eq!(
            reconciled, 0,
            "slow Refiner requests must refresh the lease"
        );
        assert_eq!(
            repository
                .list_active_work_executions()
                .await
                .expect("list active executions")
                .len(),
            1,
            "the in-flight execution must remain active"
        );

        poll.abort();
        server.abort();
    }

    #[tokio::test]
    async fn slow_pre_submit_refiner_request_keeps_execution_lease_alive() {
        let config = ConductorConfig::default();
        let repository = Arc::new(MemoryRepository::new());
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("plan:slow-refiner-heartbeat".to_string()),
            title: "Keep a slow Refiner plan alive".to_string(),
            summary: "Planning can take longer than the execution lease".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::InOperation),
            priority: Some(80),
            progress_pct: Some(5),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "plan"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        repository
            .upsert_work_item(&item)
            .await
            .expect("insert slow-plan work item");
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        execution.mark_status(ExecutionStatus::Planning);
        execution.updated_at = crate::models::now_utc() - ChronoDuration::seconds(120);
        repository
            .upsert_work_execution(&execution)
            .await
            .expect("insert active execution with an old heartbeat");

        let request_repository = Arc::clone(&repository);
        let request = tokio::spawn(async move {
            let request = async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok::<_, anyhow::Error>(json!({"planned": true}))
            };
            refiner_request_with_heartbeat(
                request,
                &mut execution,
                request_repository.as_ref(),
                Duration::from_secs(1),
            )
            .await
        });

        tokio::time::sleep(Duration::from_millis(1500)).await;
        let (reconciled, _) = reconcile_stale_executions(repository.as_ref(), &config, None)
            .await
            .expect("reconcile active executions");
        assert_eq!(
            reconciled, 0,
            "slow pre-submit Refiner requests must refresh the lease"
        );
        assert_eq!(
            repository
                .list_active_work_executions()
                .await
                .expect("list active executions")
                .len(),
            1,
            "the in-flight planning execution must remain active"
        );

        request.abort();
    }

    /// Refiner can push the work of a job that it has already called failed.
    /// Before it says so, the job is followed anyway and nothing is read again.
    #[test]
    fn failed_terminal_job_refreshes_when_commit_metadata_is_late() {
        let detail = |status: &str, repo_info: Value| {
            json!({
                "status": status,
                "finished_at": "01/09/2026 13:26:24",
                "exit_code": 2,
                "repo_info": repo_info,
            })
        };
        let no_commit = json!({"branch": "conductor/change"});
        let commit = json!({"commit_sha": "abcdef1234567"});

        assert!(needs_terminal_commit_refresh(&detail(
            "failed",
            no_commit.clone()
        )));
        assert!(!needs_terminal_commit_refresh(&detail(
            "running", no_commit
        )));
        assert!(!needs_terminal_commit_refresh(&detail("failed", commit)));
    }

    /// Refiner notes the end and the exit code of its solver, then commits,
    /// pushes and waits for the builds, and only then sets the state.
    #[test]
    fn finished_refiner_metadata_without_failures_is_completed_once_refiner_says_so() {
        let mut detail = json!({
            "status": "running",
            "progress": 100,
            "finished_at": "01/09/2026 13:26:24",
            "exit_code": 0,
            "stages": [{"name": "execute", "status": "completed"}]
        });

        assert_eq!(refiner_effective_status(&detail), "running");
        detail["status"] = json!("completed");
        assert_eq!(refiner_effective_status(&detail), "completed");
    }

    #[test]
    fn merge_independent_validation_marks_verification_failed_when_enforced() {
        let mut verification = json!({
            "passed": true,
            "reasons": [],
        });
        let report = IndependentValidationReport {
            enabled: true,
            enforced: true,
            passed: false,
            completeness: "full".to_string(),
            repo_path: Some("/tmp/conductor".to_string()),
            required_checks: vec!["cargo test".to_string()],
            planned_commands: vec!["cargo test".to_string()],
            commands: vec![ValidationCommandResult {
                command: "cargo test".to_string(),
                status: "failed".to_string(),
                exit_code: Some(1),
                duration_ms: 42,
                stdout_excerpt: None,
                stderr_excerpt: Some("failure".to_string()),
                reason: Some("cargo test exited with status 1".to_string()),
            }],
            summary: "independent validation failed".to_string(),
            validated_commit: None,
            validated_ref: None,
            checkout_source: None,
        };

        merge_independent_validation(&mut verification, &report);

        assert_eq!(
            verification.get("passed").and_then(Value::as_bool),
            Some(false)
        );
        assert_eq!(
            verification
                .get("independent_validation_enforced")
                .and_then(Value::as_bool),
            Some(true)
        );
        assert!(
            verification
                .get("reasons")
                .and_then(Value::as_array)
                .is_some_and(|items| items
                    .iter()
                    .any(|item| item == "cargo test exited with status 1"))
        );
    }

    fn automation_repository() -> RepositorySnapshot {
        RepositorySnapshot {
            repo_key: "swarmhpc".to_string(),
            name: "swarmhpc".to_string(),
            owner: Some("neuralmimicry".to_string()),
            repo_url: Some("https://github.com/neuralmimicry/swarmhpc".to_string()),
            local_path: Some("/srv/fixture/swarmhpc".to_string()),
            default_branch: Some("main".to_string()),
            current_branch: None,
            language: None,
            frameworks: vec![],
            build_systems: vec![],
            package_managers: vec![],
            runtime_type: None,
            deployment_type: Some("ansible".to_string()),
            purpose: None,
            criticality: "critical".to_string(),
            visibility: Some("private".to_string()),
            archived: false,
            linked_services: vec![],
            dependencies: vec![],
            capabilities: vec![],
            inventory_sources: vec![],
            metadata: json!({}),
            discovered_at: crate::models::now_utc(),
            updated_at: crate::models::now_utc(),
        }
    }

    fn unrepositoried_item(target: &str) -> WorkItem {
        WorkItem::from_new(NewWorkItem {
            dedupe_key: Some(format!("stabilize:{target}")),
            title: format!("Stabilize {target}"),
            summary: "Restore health".to_string(),
            target_service: Some(target.to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: None,
            status: Some(WorkStatus::Scheduled),
            priority: Some(90),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "stabilize_service"}),
            depends_on: vec![],
            source: Some("planner".to_string()),
            scheduled_for: None,
        })
    }

    /// A platform service with no repository of its own is changed in the
    /// deployment-automation repository; a tenant service without a
    /// discovered repository is not guessed into it.
    #[test]
    fn platform_services_without_a_repository_map_to_the_automation_repository() {
        let config = ConductorConfig::default();
        let repositories = vec![automation_repository()];
        let mut service = sample_service();
        service.repo_path = None;
        service.repo_url = None;
        service.repo_branch = None;

        service.service_key = "pxe-control".to_string();
        service.kind = "infrastructure".to_string();
        let item = unrepositoried_item("pxe-control");
        assert_eq!(
            delivery_repository_url(&config, &item, Some(&service), &repositories).as_deref(),
            Some("https://github.com/neuralmimicry/swarmhpc")
        );

        service.service_key = "aria".to_string();
        service.kind = "tenant_service".to_string();
        let item = unrepositoried_item("aria");
        assert_eq!(
            delivery_repository_url(&config, &item, Some(&service), &repositories),
            None
        );
    }

    /// Work without a repository is held for a live operation before any
    /// Refiner call, instead of failing or creating a starter repository.
    #[tokio::test]
    async fn execution_cycle_holds_work_without_a_repository_for_an_operation() {
        let config = ConductorConfig::default();
        let repository = Arc::new(MemoryRepository::new());
        let mut service = sample_service();
        service.service_key = "aria".to_string();
        service.repo_path = None;
        service.repo_url = None;
        service.repo_branch = None;
        repository
            .replace_service_snapshots(&[service])
            .await
            .expect("services");
        let item = unrepositoried_item("aria");
        repository.upsert_work_item(&item).await.expect("item");

        let executed = run_execution_cycle(repository.as_ref(), &config, None)
            .await
            .expect("execution cycle");

        assert_eq!(executed.len(), 1);
        assert_eq!(executed[0].status, ExecutionStatus::Blocked);
        assert!(
            executed[0]
                .error
                .as_deref()
                .is_some_and(|error| error.starts_with("no repository context for aria")),
            "{:?}",
            executed[0].error
        );
        let held = repository
            .get_work_item(item.id)
            .await
            .expect("fetch")
            .expect("item");
        assert_eq!(held.status, WorkStatus::OnHold);
        assert!(held.tags.iter().any(|tag| tag == NEEDS_OPERATION_TAG));
    }

    #[tokio::test]
    async fn execution_cycle_skips_items_with_unsatisfied_dependencies() {
        let config = ConductorConfig::default();
        let repository = Arc::new(MemoryRepository::new());

        let dependency = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("stabilize:dependency".to_string()),
            title: "Stabilize Dependency".to_string(),
            summary: "Resolve dependency first".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: Some(WorkStatus::Planned),
            priority: Some(90),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "stabilize_service"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        let blocked = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("followup:dependency".to_string()),
            title: "Follow-up".to_string(),
            summary: "Run after stabilization".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: Some(WorkStatus::Scheduled),
            priority: Some(80),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "follow_up"}),
            depends_on: vec!["stabilize:dependency".to_string()],
            source: None,
            scheduled_for: None,
        });

        repository
            .upsert_work_item(&dependency)
            .await
            .expect("dependency");
        repository
            .upsert_work_item(&blocked)
            .await
            .expect("blocked item");

        let executed = run_execution_cycle(repository.as_ref(), &config, None)
            .await
            .expect("execution cycle");

        assert_eq!(executed.len(), 1);
        assert_eq!(executed[0].status, ExecutionStatus::Blocked);
    }

    #[tokio::test]
    async fn execute_specific_work_item_uses_execution_plan_surface() {
        let (refiner_url, refiner_handle) = spawn_mock_refiner_execution_surface().await;
        let mut config = ConductorConfig::default();
        config.integrations.refiner.base_url = Some(refiner_url);
        config.integrations.refiner.timeout_seconds = 2;
        config.validation.enabled = false;
        config.validation.require_success = false; // This mock tests handoff, not validation execution.

        let repository = Arc::new(MemoryRepository::new());
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("stabilize:release-gate".to_string()),
            title: "Stabilise release gate".to_string(),
            summary: "Fix the failing verification seam".to_string(),
            target_service: None,
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::Scheduled),
            priority: Some(90),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "stabilize_release_gate", "repository": "neuralmimicry/conductor"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        repository
            .upsert_work_item(&item)
            .await
            .expect("insert work item");

        let execution =
            execute_specific_work_item(repository.as_ref(), &config, item.id, false, None)
                .await
                .expect("execution");

        assert_eq!(execution.status, ExecutionStatus::Success);
        let requirements = execution
            .request_payload
            .get("requirements_text")
            .and_then(Value::as_str)
            .expect("authoritative requirements text");
        assert!(requirements.contains("Work Item Summary:\nFix the failing verification seam"));
        assert!(!requirements.contains("Establish a test baseline for SwarmHPC"));
        assert!(!requirements.contains("minimal regression and smoke-test baseline"));
        assert_eq!(
            execution
                .request_payload
                .get("source")
                .and_then(Value::as_str),
            Some("execution")
        );
        assert_eq!(
            execution
                .request_payload
                .get("project_iterations")
                .and_then(Value::as_u64),
            Some(4)
        );

        refiner_handle.abort();
    }

    /// Refiner surface whose job-detail endpoint applies an operator patch to
    /// the work item the first time it is polled, then reports completion.
    async fn spawn_refiner_surface_with_operator_patch(
        repository: Arc<MemoryRepository>,
        item_id: Uuid,
        patch: WorkItemPatch,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let detail = json!({"status": "completed", "repo_info": proven_change()});
        spawn_refiner_surface_ending_with(repository, item_id, Some(patch), detail).await
    }

    /// What Refiner reports about a change that it pushed and GitHub built.
    fn proven_change() -> Value {
        json!({
            "commit_sha": "abcdef1234567",
            "base_commit_sha": "1234567abcdef",
            "github_actions": {"enabled": true, "checked": true, "succeeded": true, "workflows": [
                {"workflow_file": "ci.yml", "succeeded": true,
                    "run": {"status": "completed", "conclusion": "success", "head_sha": "abcdef1234567"}}
            ]}
        })
    }

    /// Refiner surface whose job ends with `detail`.  A patch is applied to
    /// the work item before the first answer.
    async fn spawn_refiner_surface_ending_with(
        repository: Arc<MemoryRepository>,
        item_id: Uuid,
        patch: Option<WorkItemPatch>,
        detail: Value,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let patch = Arc::new(tokio::sync::Mutex::new(patch));
        let app = Router::new()
            .route(
                "/api/health",
                get(|| async { Json(json!({"status": "ok"})) }),
            )
            .route(
                REFINER_EXECUTION_PLAN_PATH,
                post(|| async {
                    Json(json!({
                        "summary": "Stabilise the release gate.",
                        "steps": [
                            "Audit the failing verification seam.",
                            "Extract the delivery helper.",
                            "Update the targeted tests.",
                            "Run the focused verification suite."
                        ],
                        "requirements_text": "Overview: fixture.\n",
                        "project_name": "Release Stabiliser",
                        "job_payload": {"source": "execution"}
                    }))
                }),
            )
            .route(
                "/api/jobs/estimate",
                post(|| async { Json(json!({"estimated_tokens": 512})) }),
            )
            .route(
                "/api/jobs",
                post(|| async { Json(json!({"job_id": "job-op"})) }),
            )
            .route(
                "/api/jobs/{job_id}",
                get(move |_: axum::extract::Path<String>| {
                    let repository = repository.clone();
                    let patch = patch.clone();
                    let detail = detail.clone();
                    async move {
                        if let Some(patch) = patch.lock().await.take() {
                            repository
                                .patch_work_item(item_id, patch)
                                .await
                                .expect("operator patch");
                        }
                        Json(detail)
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind refiner");
        let addr = listener.local_addr().expect("refiner addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve refiner");
        });
        (format!("http://{}", addr), handle)
    }

    fn operator_race_item() -> WorkItem {
        WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("operator:race".to_string()),
            title: "Operator race".to_string(),
            summary: "Fixture".to_string(),
            target_service: None,
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: vec![],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::Scheduled),
            priority: Some(90),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "stabilize_release_gate", "repository": "neuralmimicry/conductor"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        })
    }

    /// CONDUCTOR-G05: the executor rewrote its claim-time copy, so an admin
    /// hold made during the run was undone by the auto-advance.  The hold
    /// must survive; the validated stage is still recorded as evidence.
    #[test]
    fn produced_change_prefers_refiner_reported_identity() {
        let change = produced_change(
            &json!({"repo_info": {
                "commit_sha": "abcdef1234567",
                "branch": "conductor/reported",
                "repo_url": "https://github.com/neuralmimicry/gail"
            }}),
            &json!({"work_branch": "conductor/requested", "repo_url": "https://github.com/neuralmimicry/other"}),
        );
        assert_eq!(change.commit_sha.as_deref(), Some("abcdef1234567"));
        assert_eq!(change.branch.as_deref(), Some("conductor/reported"));
        assert_eq!(
            change.repo_url.as_deref(),
            Some("https://github.com/neuralmimicry/gail")
        );

        let fallback = produced_change(
            &json!({"status": "completed"}),
            &json!({"work_branch": "conductor/requested", "repo_url": "https://github.com/neuralmimicry/gail"}),
        );
        assert_eq!(fallback.commit_sha, None);
        assert_eq!(fallback.branch.as_deref(), Some("conductor/requested"));
        assert!(fallback.has_identity());
        assert!(!produced_change(&json!({}), &json!({})).has_identity());
    }

    /// An execution left behind by an earlier Conductor process: item in
    /// operation, Refiner job submitted, heartbeat older than the claim TTL.
    async fn interrupted_execution(
        repository: &MemoryRepository,
        resume_context: bool,
        process: Uuid,
    ) -> (WorkItem, WorkExecution) {
        let mut item = operator_race_item();
        item.status = WorkStatus::InOperation;
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        execution.refiner_job_id = Some("job-123".to_string());
        execution.mark_status(ExecutionStatus::Running);
        execution.request_payload = json!({"work_branch": "conductor/stabilize-release-gate"});
        if resume_context {
            ResumeContext {
                required_verifications: Vec::new(),
                requires_live_protected_readiness: false,
                safety_contract: json!({"required": false}),
                safety_baseline: json!({"required": false}),
                process,
            }
            .attach(&mut execution);
        }
        execution.updated_at = crate::models::now_utc() - ChronoDuration::hours(2);
        item.touch_execution(execution.id, json!({}));
        repository.upsert_work_item(&item).await.expect("item");
        repository
            .upsert_work_execution(&execution)
            .await
            .expect("execution");
        (item, execution)
    }

    /// CONDUCTOR-G07: after a restart, an execution whose job was submitted
    /// used to be marked failed without asking Refiner, skipping validation
    /// and promotion.  It is now resumed and finished.
    #[tokio::test]
    async fn execution_cycle_resumes_an_execution_interrupted_by_a_restart() {
        let (refiner_url, handle) = spawn_mock_refiner_execution_surface().await;
        let repository = Arc::new(MemoryRepository::new());
        let (item, execution) = interrupted_execution(&repository, true, Uuid::new_v4()).await;
        let mut config = ConductorConfig::default();
        config.integrations.refiner.base_url = Some(refiner_url);
        config.integrations.refiner.timeout_seconds = 2;
        config.validation.enabled = false;
        config.validation.require_success = false;

        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = events.clone();
        let callback: ExecutionEventCallback =
            Arc::new(move |event| sink.lock().unwrap().push(event.event_type));
        let executed = run_execution_cycle(repository.as_ref(), &config, Some(&callback))
            .await
            .expect("cycle");
        assert_eq!(executed.len(), 1);
        assert_eq!(executed[0].id, execution.id);
        assert_eq!(executed[0].status, ExecutionStatus::Success);

        let stored = repository.get_work_item(item.id).await.unwrap().unwrap();
        assert!(stored.stage_is_validated(DeliveryStage::Development));
        assert_eq!(stored.delivery_stage, DeliveryStage::Testing);
        assert!(
            stored
                .notes
                .iter()
                .any(|note| note.contains("resumed execution"))
        );
        let recorded = events.lock().unwrap().clone();
        assert!(recorded.iter().any(|event| event == "execution.resumed"));
        assert!(
            !recorded
                .iter()
                .any(|event| event == "execution.stale_reconciled")
        );
        let stored_execution = repository
            .list_work_executions_for_item(item.id, 10)
            .await
            .unwrap();
        assert_eq!(stored_execution[0].status, ExecutionStatus::Success);
        assert_eq!(
            ResumeContext::from_execution(&stored_execution[0]).map(|context| context.process),
            Some(process_instance_id())
        );
        handle.abort();
    }

    /// Executions without a resume context (submitted before this change)
    /// and stuck executions of this very process keep the old behaviour.
    #[tokio::test]
    async fn stale_execution_without_resume_context_is_still_failed() {
        for (resume_context, process) in [(false, Uuid::new_v4()), (true, process_instance_id())] {
            let repository = Arc::new(MemoryRepository::new());
            let (item, execution) =
                interrupted_execution(&repository, resume_context, process).await;
            let config = ConductorConfig::default();
            let (reconciled, resumable) =
                reconcile_stale_executions(repository.as_ref(), &config, None)
                    .await
                    .expect("reconcile");
            assert_eq!(reconciled, 1);
            assert!(resumable.is_empty());
            let stored = repository.get_work_item(item.id).await.unwrap().unwrap();
            assert_eq!(stored.status, WorkStatus::Failure);
            let executions = repository
                .list_work_executions_for_item(item.id, 10)
                .await
                .unwrap();
            assert_eq!(executions[0].id, execution.id);
            assert_eq!(executions[0].status, ExecutionStatus::Failure);
        }
    }

    #[tokio::test]
    async fn admin_hold_during_execution_is_not_overwritten() {
        let repository = Arc::new(MemoryRepository::new());
        let item = operator_race_item();
        repository.upsert_work_item(&item).await.expect("item");
        let (refiner_url, handle) = spawn_refiner_surface_with_operator_patch(
            repository.clone(),
            item.id,
            WorkItemPatch {
                status: Some(WorkStatus::OnHold),
                note: Some("operator hold".to_string()),
                ..WorkItemPatch::default()
            },
        )
        .await;
        let mut config = ConductorConfig::default();
        config.integrations.refiner.base_url = Some(refiner_url);
        config.integrations.refiner.timeout_seconds = 2;
        config.execution.poll_interval_seconds = 1;
        config.validation.enabled = false;
        config.validation.require_success = false;

        let execution =
            execute_specific_work_item(repository.as_ref(), &config, item.id, false, None)
                .await
                .expect("execution");
        assert_eq!(execution.status, ExecutionStatus::Success);

        let stored = repository.get_work_item(item.id).await.unwrap().unwrap();
        assert_eq!(stored.status, WorkStatus::OnHold, "operator hold kept");
        assert!(stored.execution_approved);
        assert_eq!(
            stored.delivery_stage,
            DeliveryStage::Development,
            "not advanced"
        );
        assert!(stored.stage_is_validated(DeliveryStage::Development));
        assert!(
            stored
                .notes
                .iter()
                .any(|note| note.ends_with("operator hold"))
        );
        assert!(
            stored
                .notes
                .iter()
                .any(|note| note.contains("left as the operator set them"))
        );
        handle.abort();
    }

    /// A word for the end of a job that Conductor does not know must never
    /// pass as verified, whatever else the answer says.
    #[test]
    fn only_the_word_completed_can_pass() {
        let ended = |status: Value, exit_code: i64| {
            json!({"status": status, "finished_at": "01/01/2027 12:00:00", "exit_code": exit_code,
                "stages": [{"name": "execute", "status": "completed"}],
                "repo_info": proven_change()})
        };
        for status in ["completed", "Completed"] {
            let verification = verify_refiner_result(&ended(json!(status), 0), true, false);
            assert_eq!(verification["passed"], true, "{status}");
            assert_eq!(verification["not_proven"], Value::Null, "{status}");
        }
        for status in [
            json!("not_proven"),
            json!("NOT_PROVEN"),
            json!(" not_proven "),
            json!("not proven"),
            json!("unproven"),
            json!("success"),
            json!("succeeded"),
            json!("verified"),
            json!("done"),
            json!("ok"),
            json!("completed_with_warnings"),
            json!("blocked"),
            json!("error"),
            json!(""),
            json!(0),
            Value::Null,
        ] {
            for needs_change in [true, false] {
                let verification =
                    verify_refiner_result(&ended(status.clone(), 0), needs_change, true);
                assert_eq!(verification["passed"], false, "{status}");
                assert_eq!(verification["job_status"], NOT_PROVEN, "{status}");
                assert!(held_as_not_proven(&verification).is_some(), "{status}");
            }
        }
        // The word itself ends the job, also without an end time.  Its exit
        // code is for older readers.  With an unknown word it is a failure.
        let word = |detail: Value| refiner_effective_status(&detail);
        assert_eq!(word(json!({"status": "not_proven"})), NOT_PROVEN);
        assert_eq!(word(ended(json!("not_proven"), 3)), NOT_PROVEN);
        assert_eq!(word(ended(json!("kaputt"), 3)), "failed");
    }

    #[test]
    fn a_pushed_change_needs_a_build_that_ran() {
        let skipped = json!({"workflow_file": "release.yml", "succeeded": true, "run": null,
            "reason": "workflow does not trigger on push to branch conductor/x"});
        let run = |conclusion: &str, commit: &str| {
            json!({"workflow_file": "ci.yml", "succeeded": conclusion == "success",
                "run": {"status": "completed", "conclusion": conclusion, "head_sha": commit}})
        };
        let ran = run("success", "abcdef1");
        let broken = run("failure", "abcdef1");
        let other = run("success", "1234567");
        let unnamed = json!({"workflow_file": "ci.yml", "succeeded": true,
            "run": {"status": "completed", "conclusion": "success"}});
        let report = |succeeded: Value, workflows: Value| {
            json!({"repo_info": {"commit_sha": "abcdef1",
                "github_actions": {"succeeded": succeeded, "workflows": workflows}}})
        };
        let commits = |commit: &str, base: &str| json!({"repo_info": {"commit_sha": commit, "base_commit_sha": base}});
        // (answer, a change was pushed, passes)
        for (detail, pushed, passes) in [
            (json!({}), false, false),
            (
                json!({"repo_info": {"commit_sha": "abcdef1"}}),
                false,
                false,
            ),
            (commits("abcdef1", ""), false, false),
            (commits("abcdef1", "abcdef1"), false, false),
            (commits("abcdef1", "1234567"), true, false),
            (json!({"repo_info": {"github_actions": null}}), false, false),
            (
                json!({"repo_info": {"github_actions": {"succeeded": true}}}),
                true,
                false,
            ),
            (
                json!({"repo_info": {"github_actions": {"succeeded": true, "workflows": [ran]}}}),
                true,
                false,
            ),
            (
                json!({"repo_info": {"github_actions": {"succeeded": true, "workflows": [unnamed]}}}),
                true,
                false,
            ),
            (report(json!(true), json!([ran])), true, true),
            (report(json!(true), json!([skipped, ran])), true, true),
            (report(json!(true), json!([skipped])), true, false),
            (report(json!(true), json!([broken])), true, false),
            (report(json!(true), json!([ran, broken])), true, false),
            // A verdict on another commit says nothing about this one.
            (report(json!(true), json!([other])), true, false),
            (report(json!(true), json!([ran, other])), true, false),
            (report(json!(true), json!([unnamed])), true, false),
            (
                report(json!(true), json!([run("success", "ABCDEF1")])),
                true,
                true,
            ),
            (report(json!(true), json!([])), true, false),
            (report(json!(null), json!([ran])), true, false),
            (report(json!(false), json!([ran])), true, false),
            (report(json!("true"), json!([ran])), true, false),
        ] {
            assert_eq!(pushed_a_change(&detail), pushed, "{detail}");
            let mut completed = detail.clone();
            completed["status"] = json!("completed");
            let verification = verify_refiner_result(&completed, true, true);
            assert_eq!(verification["passed"], passes, "{detail}");
            assert_eq!(
                held_as_not_proven(&verification).is_none(),
                passes,
                "{detail}"
            );
            // A later stage looks at a change that is there already.  If it
            // pushes nothing, somebody else must have checked that change.
            let later = verify_refiner_result(&completed, false, true);
            assert_eq!(later["passed"], passes || !pushed, "{detail}");
            let unchecked = verify_refiner_result(&completed, false, false);
            assert_eq!(unchecked["passed"], passes, "{detail}");
            assert_eq!(held_as_not_proven(&unchecked).is_none(), passes);
        }
    }

    #[test]
    fn bad_work_is_a_failure_even_without_proof() {
        for (reasons, stage_failures, held) in [
            (json!([]), json!([]), true),
            (
                json!(["no project-native validation command found"]),
                json!([]),
                true,
            ),
            (
                json!(["failed_tests indicates a verification problem"]),
                json!([]),
                false,
            ),
            (
                json!(["protected-target post-rollout health degraded"]),
                json!([]),
                false,
            ),
            (json!([]), json!(["verify:failed"]), false),
        ] {
            let verification = json!({"passed": false, "not_proven": "no build started",
                "reasons": reasons, "stage_failures": stage_failures});
            assert_eq!(
                held_as_not_proven(&verification).is_some(),
                held,
                "{verification}"
            );
        }
    }

    /// Runs one item against a Refiner whose job ends with `detail`.
    async fn run_ending_with(
        detail: Value,
        stage: DeliveryStage,
        patch: Option<WorkItemPatch>,
        auto_advance: bool,
    ) -> (WorkItem, WorkExecution, Vec<Option<String>>) {
        let config = ConductorConfig::default();
        run_with_config_ending_with(config, detail, stage, patch, auto_advance).await
    }

    async fn run_with_config_ending_with(
        mut config: ConductorConfig,
        detail: Value,
        stage: DeliveryStage,
        patch: Option<WorkItemPatch>,
        auto_advance: bool,
    ) -> (WorkItem, WorkExecution, Vec<Option<String>>) {
        let repository = Arc::new(MemoryRepository::new());
        let mut item = operator_race_item();
        item.delivery_stage = stage;
        if stage == DeliveryStage::Testing {
            item.validated_stages = vec![DeliveryStage::Development];
        }
        repository.upsert_work_item(&item).await.expect("item");
        let (refiner_url, handle) =
            spawn_refiner_surface_ending_with(repository.clone(), item.id, patch, detail).await;
        config.integrations.refiner.base_url = Some(refiner_url);
        config.integrations.refiner.timeout_seconds = 2;
        config.execution.poll_interval_seconds = 1;
        config.delivery.auto_advance = auto_advance;
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = events.clone();
        let callback: ExecutionEventCallback = Arc::new(move |event| {
            if event.event_type == "execution.verification" {
                sink.lock().unwrap().push(event.status);
            }
        });
        let execution = execute_specific_work_item(
            repository.as_ref(),
            &config,
            item.id,
            false,
            Some(&callback),
        )
        .await
        .expect("execution");
        handle.abort();
        let item = repository.get_work_item(item.id).await.unwrap().unwrap();
        let events = events.lock().unwrap().clone();
        (item, execution, events)
    }

    #[tokio::test]
    async fn a_run_without_proof_is_held_and_validates_no_stage() {
        for detail in [
            // Refiner says so; the exit code is for older readers.
            json!({"status": "not_proven", "exit_code": 3, "finished_at": "01/01/2027 12:00:00",
                "repo_info": {"commit_sha": "abcdef1234567", "base_commit_sha": "1234567abcdef",
                    "github_actions": {"succeeded": null, "workflows": []}}}),
            json!({"status": "some_new_word", "finished_at": "01/01/2027 12:00:00",
                "repo_info": proven_change()}),
            // An older Refiner says "succeeded" although nothing ran.
            json!({"status": "completed", "repo_info": {"commit_sha": "abcdef1234567",
                "github_actions": {"succeeded": true, "workflows": [
                    {"workflow_file": "release.yml", "succeeded": true, "run": null}]}}}),
            // Nothing was changed.
            json!({"status": "completed", "repo_info": {"commit_sha": "abcdef1234567"}}),
            json!({"status": "completed"}),
        ] {
            for auto_advance in [true, false] {
                let (item, execution, events) = run_ending_with(
                    detail.clone(),
                    DeliveryStage::Development,
                    None,
                    auto_advance,
                )
                .await;
                assert_eq!(execution.status, ExecutionStatus::Blocked, "{detail}");
                assert!(execution.is_not_proven(), "{detail}");
                assert_eq!(execution.verification["passed"], false, "{detail}");
                assert!(execution.finished_at.is_some());
                let error = execution.error.clone().unwrap_or_default();
                assert!(error.starts_with("not proven: "), "{error}");
                assert_eq!(item.status, WorkStatus::OnHold, "{detail}");
                assert!(!item.execution_approved, "{detail}");
                assert!(item.validated_stages.is_empty(), "{detail}");
                assert_eq!(item.delivery_stage, DeliveryStage::Development, "{detail}");
                assert_eq!(item.progress_pct, 0, "{detail}");
                assert!(crate::approvals::is_held_as_not_proven(&item), "{detail}");
                assert_eq!(events, [Some(NOT_PROVEN.to_string())], "{detail}");
                // Nothing is learned about the work, and no try is used up.
                assert!(crate::challenges::execution_outcome(&execution).is_none());
                assert!(crate::failure_cause::classify(&execution).is_none());
                assert!(crate::failure_cause::consecutive_failures(&[execution]).is_empty());
            }
        }
    }

    #[tokio::test]
    async fn a_later_stage_needs_proof_like_the_first_one() {
        let (item, execution, _) = run_ending_with(
            json!({"status": "completed", "repo_info": proven_change()}),
            DeliveryStage::Testing,
            None,
            true,
        )
        .await;
        assert_eq!(execution.status, ExecutionStatus::Success);
        assert!(item.stage_is_validated(DeliveryStage::Testing));

        for repo_info in [
            // Nothing was pushed, and Conductor checked nothing itself.
            json!({"commit_sha": "abcdef1234567"}),
            json!({"commit_sha": "abcdef1234567",
                "github_actions": {"succeeded": true, "workflows": []}}),
        ] {
            let (item, execution, _) = run_ending_with(
                json!({"status": "completed", "repo_info": repo_info}),
                DeliveryStage::Testing,
                None,
                true,
            )
            .await;
            assert!(execution.is_not_proven());
            assert_eq!(item.delivery_stage, DeliveryStage::Testing);
            assert!(!item.stage_is_validated(DeliveryStage::Testing));
            assert!(item.stage_is_validated(DeliveryStage::Development));
        }
    }

    /// Where Conductor checks a change itself, only the first stage has to
    /// make one: a later stage looks at the change that is there.
    #[tokio::test]
    async fn a_later_stage_needs_no_change_where_conductor_checks() {
        for (stage, status) in [
            (DeliveryStage::Testing, ExecutionStatus::Success),
            (DeliveryStage::Development, ExecutionStatus::Blocked),
        ] {
            let mut config = ConductorConfig::default();
            config.validation.run_on_changes = true;
            // No checkout can be made below a file, so nothing is fetched.  A
            // check that could not run must not decide here.
            config.validation.workspace_root = "/dev/null/none".into();
            config.validation.require_success = false;
            let (item, execution, _) = run_with_config_ending_with(
                config,
                json!({"status": "completed"}),
                stage,
                None,
                true,
            )
            .await;
            let verification = &execution.verification;
            assert_eq!(
                verification["independent_validation"]["completeness"], "checkout_failed",
                "{verification}"
            );
            let verified = status == ExecutionStatus::Success;
            assert_eq!(execution.status, status, "{verification}");
            assert_eq!(item.stage_is_validated(stage), verified);
        }
    }

    #[tokio::test]
    async fn an_operators_hold_during_a_run_without_proof_is_kept() {
        let hold = WorkItemPatch {
            status: Some(WorkStatus::OnHold),
            ..WorkItemPatch::default()
        };
        let (item, execution, _) = run_ending_with(
            json!({"status": "not_proven"}),
            DeliveryStage::Development,
            Some(hold),
            true,
        )
        .await;
        assert!(execution.is_not_proven());
        assert_eq!(item.status, WorkStatus::OnHold);
        assert!(item.execution_approved, "left as the operator set it");
        assert!(item.validated_stages.is_empty());
    }

    /// An operator abort stops following the Refiner job and is recorded as
    /// a cancelled execution; the item stays aborted.
    #[tokio::test]
    async fn operator_abort_during_execution_cancels_it() {
        let repository = Arc::new(MemoryRepository::new());
        let item = operator_race_item();
        repository.upsert_work_item(&item).await.expect("item");
        let (refiner_url, handle) = spawn_refiner_surface_with_operator_patch(
            repository.clone(),
            item.id,
            WorkItemPatch {
                status: Some(WorkStatus::Aborted),
                ..WorkItemPatch::default()
            },
        )
        .await;
        let mut config = ConductorConfig::default();
        config.integrations.refiner.base_url = Some(refiner_url);
        config.integrations.refiner.timeout_seconds = 2;
        config.execution.poll_interval_seconds = 1;
        config.validation.enabled = false;
        config.validation.require_success = false;

        let execution =
            execute_specific_work_item(repository.as_ref(), &config, item.id, false, None)
                .await
                .expect("execution");
        assert_eq!(execution.status, ExecutionStatus::Cancelled);
        let stored = repository.get_work_item(item.id).await.unwrap().unwrap();
        assert_eq!(stored.status, WorkStatus::Aborted);
        assert!(!stored.stage_is_validated(DeliveryStage::Development));
        handle.abort();
    }

    #[tokio::test]
    async fn execute_specific_work_item_blocks_when_dependencies_are_not_satisfied() {
        let config = ConductorConfig::default();
        let repository = Arc::new(MemoryRepository::new());

        let dependency = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("stabilize:dependency".to_string()),
            title: "Stabilize Dependency".to_string(),
            summary: "Resolve dependency first".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: Some(WorkStatus::Planned),
            priority: Some(90),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "stabilize_service"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        let blocked = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("followup:dependency".to_string()),
            title: "Follow-up".to_string(),
            summary: "Run after stabilization".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: Some(WorkStatus::Scheduled),
            priority: Some(80),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "follow_up"}),
            depends_on: vec!["stabilize:dependency".to_string()],
            source: None,
            scheduled_for: None,
        });

        repository
            .upsert_work_item(&dependency)
            .await
            .expect("dependency");
        repository
            .upsert_work_item(&blocked)
            .await
            .expect("blocked item");

        let execution =
            execute_specific_work_item(repository.as_ref(), &config, blocked.id, false, None)
                .await
                .expect("execution");
        assert_eq!(execution.status, ExecutionStatus::Blocked);
        assert!(
            execution
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("dependency graph")
        );

        let refreshed = repository
            .get_work_item(blocked.id)
            .await
            .expect("refreshed item")
            .expect("stored item");
        assert_eq!(refreshed.status, WorkStatus::OnHold);
        assert_eq!(refreshed.last_execution_id, Some(execution.id));
    }

    #[tokio::test]
    async fn execution_cycle_respects_future_schedule() {
        let config = ConductorConfig::default();
        let repository = Arc::new(MemoryRepository::new());

        let scheduled = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("future:scheduled".to_string()),
            title: "Future".to_string(),
            summary: "Do not run yet".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: Some(WorkStatus::Scheduled),
            priority: Some(80),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "wait"}),
            depends_on: vec![],
            source: None,
            scheduled_for: Some(crate::models::now_utc() + ChronoDuration::hours(2)),
        });
        repository
            .upsert_work_item(&scheduled)
            .await
            .expect("scheduled item");

        let executed = run_execution_cycle(repository.as_ref(), &config, None)
            .await
            .expect("execution cycle");

        assert!(executed.is_empty());
        let stored = repository
            .get_work_item(scheduled.id)
            .await
            .expect("stored")
            .expect("item");
        assert_eq!(stored.status, WorkStatus::Scheduled);
        assert!(stored.claim_token.is_none());
    }

    #[tokio::test]
    async fn execution_claim_order_uses_enqueue_time_after_item_refreshes() {
        let repository = MemoryRepository::new();
        let now = crate::models::now_utc();
        let mut older = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("queue:older".to_string()),
            title: "Older queued item".to_string(),
            summary: "This item entered the queue first".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: Some(WorkStatus::Scheduled),
            priority: Some(20),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({}),
            depends_on: vec![],
            source: None,
            scheduled_for: Some(now - ChronoDuration::minutes(10)),
        });
        older.updated_at = now;
        let mut newer = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("queue:newer".to_string()),
            title: "Newer queued item".to_string(),
            summary: "This item entered the queue later".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: Some(WorkStatus::Scheduled),
            priority: Some(100),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({}),
            depends_on: vec![],
            source: None,
            scheduled_for: Some(now - ChronoDuration::minutes(5)),
        });
        newer.updated_at = now - ChronoDuration::hours(1);
        repository
            .upsert_work_item(&older)
            .await
            .expect("older item");
        repository
            .upsert_work_item(&newer)
            .await
            .expect("newer item");

        let claimed = repository
            .claim_scheduled_work_items(now, "test", 1, 60)
            .await
            .expect("claim scheduled work");

        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, older.id);
        assert_eq!(claimed[0].scheduled_for, older.scheduled_for);
    }

    #[tokio::test]
    async fn execution_cycle_reconciles_stale_execution_and_releases_capacity() {
        let repository = Arc::new(MemoryRepository::new());
        let mut config = ConductorConfig::default();
        config.execution.enabled = true;
        config.execution.dry_run = false;
        config.execution.claim_ttl_seconds = 60;

        let mut item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("stale:execution".to_string()),
            title: "Stale execution".to_string(),
            summary: "Recover an execution left behind by a stopped process".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: Some(WorkStatus::InOperation),
            priority: Some(50),
            progress_pct: Some(20),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        let stale_execution_id = execution.id;
        let stale_at = crate::models::now_utc() - ChronoDuration::seconds(120);
        execution.started_at = stale_at;
        execution.updated_at = stale_at;
        item.last_execution_id = Some(execution.id);

        let mut terminal_execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        terminal_execution.mark_status(ExecutionStatus::Success);
        terminal_execution.started_at = stale_at;
        terminal_execution.updated_at = stale_at;
        terminal_execution.finished_at = Some(stale_at);

        repository.upsert_work_item(&item).await.expect("work item");
        repository
            .upsert_work_execution(&execution)
            .await
            .expect("execution");
        repository
            .upsert_work_execution(&terminal_execution)
            .await
            .expect("terminal execution");

        let executed = run_execution_cycle(repository.as_ref(), &config, None)
            .await
            .expect("execution cycle");

        assert!(executed.is_empty());
        let recovered = repository
            .list_work_executions(10)
            .await
            .expect("execution list")
            .into_iter()
            .find(|candidate| candidate.id == stale_execution_id)
            .expect("recovered execution");
        assert_eq!(recovered.status, ExecutionStatus::Failure);
        assert!(
            recovered
                .error
                .as_deref()
                .is_some_and(|error| error.contains("without a heartbeat"))
        );
        let terminal = repository
            .list_work_executions(10)
            .await
            .expect("execution history")
            .into_iter()
            .find(|execution| execution.id == terminal_execution.id)
            .expect("terminal execution remains in history");
        assert_eq!(terminal.status, ExecutionStatus::Success);
        let recovered_item = repository
            .get_work_item(item.id)
            .await
            .expect("work item lookup")
            .expect("recovered work item");
        assert_eq!(recovered_item.status, WorkStatus::Failure);
    }

    #[tokio::test]
    async fn manual_execution_returns_dry_run_preview_when_enabled() {
        let mut config = ConductorConfig::default();
        config.execution.dry_run = true;
        let repository = Arc::new(MemoryRepository::new());

        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("dryrun:preview".to_string()),
            title: "Preview".to_string(),
            summary: "Generate a dry-run payload".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: Some(WorkStatus::Scheduled),
            priority: Some(70),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "preview"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        repository.upsert_work_item(&item).await.expect("item");
        repository
            .replace_service_snapshots(&[sample_service()])
            .await
            .expect("services");

        let execution =
            execute_specific_work_item(repository.as_ref(), &config, item.id, false, None)
                .await
                .expect("dry-run execution");

        assert_eq!(execution.status, ExecutionStatus::Cancelled);
        assert_eq!(
            execution.latest_payload.get("mode").and_then(Value::as_str),
            Some("dry_run")
        );
        assert_eq!(
            execution
                .request_payload
                .get("dry_run")
                .and_then(Value::as_bool),
            Some(true)
        );
        assert!(
            execution
                .latest_payload
                .get("independent_validation")
                .is_some()
        );
        assert!(
            execution
                .verification
                .get("independent_validation")
                .is_some()
        );
    }

    #[tokio::test]
    async fn execution_cycle_skips_when_emergency_stop_is_enabled() {
        let mut config = ConductorConfig::default();
        config.execution.emergency_stop = true;
        let repository = Arc::new(MemoryRepository::new());

        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("emergency:stop".to_string()),
            title: "Stop".to_string(),
            summary: "Should not run".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: Some(WorkStatus::Scheduled),
            priority: Some(90),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "noop"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        repository.upsert_work_item(&item).await.expect("item");

        let executed = run_execution_cycle(repository.as_ref(), &config, None)
            .await
            .expect("execution cycle");

        assert!(executed.is_empty());
        assert!(
            repository
                .list_work_executions(10)
                .await
                .expect("executions")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn production_execution_blocks_when_github_actions_ci_failed() {
        let (github_base_url, github_handle) = spawn_mock_github("failure").await;
        let mut config = ConductorConfig::default();
        config.discovery.github.api_base_url = github_base_url;

        let repository = Arc::new(MemoryRepository::new());
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("promote:conductor".to_string()),
            title: "Promote Conductor".to_string(),
            summary: "Promote the candidate to production".to_string(),
            target_service: Some("conductor".to_string()),
            delivery_stage: Some(DeliveryStage::Production),
            validated_stages: vec![DeliveryStage::Uat],
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::Scheduled),
            priority: Some(95),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec![],
            plan: json!({"action": "promote_release"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });

        repository.upsert_work_item(&item).await.expect("item");
        let mut conductor = sample_service();
        conductor.hosts = vec!["qc01".to_string()];
        let mut prometheus = sample_service();
        prometheus.service_key = "prometheus".to_string();
        prometheus.display_name = "Prometheus".to_string();
        prometheus.role_name = "continuum_tenant_prometheus".to_string();
        prometheus.hosts = vec!["qc01".to_string()];
        let mut grafana = sample_service();
        grafana.service_key = "grafana".to_string();
        grafana.display_name = "Grafana".to_string();
        grafana.role_name = "continuum_tenant_grafana".to_string();
        grafana.hosts = vec!["qc01".to_string()];
        repository
            .replace_service_snapshots(&[conductor, prometheus, grafana])
            .await
            .expect("services");

        let execution =
            execute_specific_work_item(repository.as_ref(), &config, item.id, false, None)
                .await
                .expect("execution");

        assert_eq!(execution.status, ExecutionStatus::Blocked);
        assert!(
            execution
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("GitHub Actions workflow ci.yml concluded with failure")
        );
        assert_eq!(
            execution
                .policy
                .get("github_actions")
                .and_then(|value| value.get("succeeded"))
                .and_then(Value::as_bool),
            Some(false)
        );

        github_handle.abort();
    }

    #[test]
    fn degraded_fallback_plans_are_recognised() {
        assert!(plan_response_is_degraded_fallback(
            &json!({"summary": "s", "steps": ["a"], "provider": "gail", "model": "degraded_safety"})
        ));
        assert!(plan_response_is_degraded_fallback(
            &json!({"requirements_text": "r", "gail": {"status": "degraded"}})
        ));
        assert!(!plan_response_is_degraded_fallback(
            &json!({"summary": "s", "steps": ["a"], "provider": "openai", "model": "qwen4:35b-a3b"})
        ));
    }

    /// A degraded plan is retried after the backoff delay, never before:
    /// the work item is scheduled at now + delay and the execution's policy
    /// records the same retry time.
    #[tokio::test]
    async fn degraded_plan_is_retried_after_the_backoff() {
        let repository = MemoryRepository::new();
        let mut item = WorkItem::from_new(NewWorkItem {
            title: "Bound work-item notes".to_string(),
            summary: "Keep the newest notes".to_string(),
            target_service: Some("conductor".to_string()),
            dedupe_key: None,
            delivery_stage: None,
            validated_stages: vec![],
            rollout_strategy: None,
            status: None,
            priority: None,
            progress_pct: None,
            admin_override: false,
            execution_approved: true,
            verification_required: None,
            tags: vec![],
            plan: json!({"repository": "neuralmimicry/conductor"}),
            depends_on: vec![],
            source: None,
            scheduled_for: None,
        });
        repository.upsert_work_item(&item).await.expect("item");
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            DeliveryStage::Development,
            RolloutStrategy::Direct,
        );
        let delay = ChronoDuration::seconds(degraded_plan_retry_delay_seconds(0));
        let before = crate::models::now_utc();
        defer_degraded_plan(
            &repository,
            &mut item,
            &mut execution,
            None,
            &json!({"summary": "fallback", "degraded": true}),
        )
        .await
        .expect("deferred");
        let after = crate::models::now_utc();

        let scheduled = item.scheduled_for.expect("scheduled");
        assert!(
            scheduled >= before + delay && scheduled <= after + delay,
            "retry at {scheduled}, expected {} .. {}",
            before + delay,
            after + delay
        );
        assert_eq!(item.status, WorkStatus::Scheduled);
        assert_eq!(execution.status, ExecutionStatus::Blocked);
        let retry_at: chrono::DateTime<chrono::Utc> =
            serde_json::from_value(execution.policy["retry_at"].clone()).expect("retry_at");
        assert_eq!(retry_at, scheduled);
    }

    #[test]
    fn degraded_plan_retries_back_off_to_a_bound() {
        assert_eq!(degraded_plan_retry_delay_seconds(0), 30 * 60);
        assert_eq!(degraded_plan_retry_delay_seconds(1), 60 * 60);
        assert_eq!(degraded_plan_retry_delay_seconds(3), 4 * 60 * 60);
        assert_eq!(degraded_plan_retry_delay_seconds(4), 6 * 60 * 60);
        assert_eq!(degraded_plan_retry_delay_seconds(50), 6 * 60 * 60);
    }
}
