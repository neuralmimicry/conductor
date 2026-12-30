use std::collections::BTreeSet;

use anyhow::Result;
use serde_json::{Map, Value, json};

use crate::{
    approvals::metadata_schedule_now,
    findings::{DetectedFinding, detect_findings},
    improvement_catalog::{ImprovementGap, KNOWN_GAPS},
    integrations::gail_plan_summary,
    models::{
        DeliveryStage, FindingSeverity, ImprovementCycle, NewWorkItem, RepositorySnapshot,
        RolloutStrategy, RunStatus, ServiceSnapshot, ServiceTrendSummary, WorkItem, WorkStatus,
        now_utc,
    },
    repository::ConductorRepository,
    trends::summarize_trends,
};

#[derive(Clone, Debug)]
pub struct ImprovementRecommendation {
    pub finding_id: uuid::Uuid,
    pub finding_key: String,
    pub dedupe_key: String,
    pub title: String,
    pub summary: String,
    pub target_service: Option<String>,
    pub delivery_stage: DeliveryStage,
    pub rollout_strategy: RolloutStrategy,
    pub priority: i32,
    pub tags: Vec<String>,
    pub plan: Value,
    pub depends_on: Vec<String>,
}

pub async fn run_planning_cycle(
    repository: &dyn ConductorRepository,
    client: &reqwest::Client,
    config: &crate::config::ConductorConfig,
) -> Result<ImprovementCycle> {
    let started_at = now_utc();
    let services = repository.list_service_snapshots().await?;
    let repositories = repository.list_repository_snapshots().await?;
    let existing_findings = repository.list_findings().await?;
    let latest_discovery = repository.list_discovery_runs(1).await?.into_iter().next();
    let metric_samples = repository
        .list_service_metric_samples(None, services.len().saturating_mul(24).max(64))
        .await?;
    let trends = summarize_trends(&metric_samples);
    let mut detected_findings = detect_findings(
        &services,
        &repositories,
        &trends,
        latest_discovery.as_ref().map(|run| run.id),
        &existing_findings,
    );
    // Version drift, release lag and AI orchestration health come from the
    // version-tracking loop; merge them so finding replacement keeps them.
    detected_findings.extend(crate::version_drift::detected_findings(&existing_findings));
    let findings = detected_findings
        .iter()
        .map(|item| item.finding.clone())
        .collect::<Vec<_>>();
    let evidence = detected_findings
        .iter()
        .flat_map(|item| item.evidence.clone())
        .collect::<Vec<_>>();
    let provenance = detected_findings
        .iter()
        .flat_map(|item| item.provenance.clone())
        .collect::<Vec<_>>();
    repository
        .replace_findings(&findings, &evidence, &provenance)
        .await?;
    let recommendations =
        derive_recommendations(&detected_findings, config.planning.minimum_priority);
    let mut queued_recommendations = 0usize;

    // Formal gaps are the durable programme backlog and must remain visible
    // even when operators temporarily disable dynamic finding auto-queueing.
    for gap in KNOWN_GAPS {
        upsert_catalogue_gap(repository, gap).await?;
    }
    if config.planning.auto_queue {
        for recommendation in &recommendations {
            if upsert_recommendation(repository, recommendation, &config.planning).await? {
                queued_recommendations += 1;
            }
        }
        requeue_failures_caused_elsewhere(repository, &config.planning).await?;
    }
    let queue = summarize_queue(repository, &recommendations, &config.planning).await?;
    record_queue_transition(repository, &queue).await?;

    let topology_summary = build_planner_context(
        &services,
        &repositories,
        &detected_findings,
        recommendations.len(),
        &trends,
        config,
    );

    let gail_base_url = services
        .iter()
        .find(|service| service.service_key == "gail")
        .and_then(|service| {
            service
                .public_url
                .as_deref()
                .or(service.internal_url.as_deref())
        });
    let gail_response = gail_plan_summary(client, config, &topology_summary, gail_base_url).await?;
    let cycle = ImprovementCycle {
        id: uuid::Uuid::new_v4(),
        status: RunStatus::Success,
        summary: if recommendations.is_empty() {
            format!(
                "Reconciled {} known platform gaps; {} evidence-backed findings remain visible for review.",
                KNOWN_GAPS.len(),
                findings.len()
            )
        } else if !config.planning.auto_queue {
            format!(
                "Identified {} improvement items from {} findings across {} services; auto-queue is disabled.",
                recommendations.len(),
                findings.len(),
                unique_service_targets(&recommendations).len()
            )
        } else {
            format!(
                "Reconciled {} known platform gaps and queued {} of {} finding-driven recommendations from {} findings across {} services.",
                KNOWN_GAPS.len(),
                queued_recommendations,
                recommendations.len(),
                findings.len(),
                unique_service_targets(&recommendations).len()
            )
        },
        source_services: unique_service_targets(&recommendations),
        recommendations: recommendations
            .iter()
            .map(recommendation_to_value)
            .collect(),
        gail_response,
        started_at,
        finished_at: now_utc(),
    };

    repository.insert_improvement_cycle(&cycle).await?;
    Ok(cycle)
}

/// Build a bounded, evidence-first view for Gail. The complete snapshots stay
/// in Postgres for the dashboard and audit trail; a small local model receives
/// only the records it can usefully reason over. Findings retain their
/// recommendation and evidence summaries so Gail does not have to infer the
/// actual action from opaque IDs alone.
fn build_planner_context(
    services: &[ServiceSnapshot],
    repositories: &[RepositorySnapshot],
    detected_findings: &[DetectedFinding],
    recommendation_count: usize,
    trends: &[ServiceTrendSummary],
    config: &crate::config::ConductorConfig,
) -> Value {
    let mut relevant_repositories = repositories
        .iter()
        .filter(|repository| {
            !repository.linked_services.is_empty()
                || matches!(repository.criticality.as_str(), "critical" | "high")
                || matches!(
                    repository.repo_key.as_str(),
                    "conductor" | "swarmhpc" | "gail"
                )
        })
        .collect::<Vec<_>>();
    relevant_repositories.sort_by(|left, right| {
        repository_rank(right)
            .cmp(&repository_rank(left))
            .then_with(|| left.repo_key.cmp(&right.repo_key))
    });

    let mut ordered_findings = detected_findings.iter().collect::<Vec<_>>();
    ordered_findings.sort_by(|left, right| {
        severity_rank(right.finding.severity)
            .cmp(&severity_rank(left.finding.severity))
            .then_with(|| {
                right
                    .finding
                    .confidence_score
                    .partial_cmp(&left.finding.confidence_score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| left.finding.finding_key.cmp(&right.finding.finding_key))
    });

    let context = json!({
        "services": services.iter().map(|service| json!({
            "service_key": service.service_key,
            "health": service.health.as_str(),
            "dependencies": service.dependencies,
            "capabilities": service.capabilities,
            // Probes can contain Prometheus payloads or logs. Preserve a
            // shape/sample only; the typed finding evidence is authoritative.
            "probe": compact_prompt_value(&service.probe, 0),
        })).collect::<Vec<_>>(),
        "repositories": relevant_repositories
            .into_iter()
            .take(config.planning.max_repositories)
            .map(|repository| json!({
                "repo_key": repository.repo_key,
                "linked_services": repository.linked_services,
                "criticality": repository.criticality,
                "capabilities": repository.capabilities,
                "archived": repository.archived,
            }))
            .collect::<Vec<_>>(),
        "findings": ordered_findings
            .into_iter()
            .take(config.planning.max_findings)
            .map(|item| json!({
                "finding_key": item.finding.finding_key,
                "title": planner_text(&item.finding.title),
                "summary": planner_text(&item.finding.summary),
                "category": item.finding.category,
                "severity": item.finding.severity.as_str(),
                "target_service": item.finding.target_service,
                "target_repository": item.finding.target_repository,
                "confidence_score": item.finding.confidence_score,
                "recommendation": {
                    "title": planner_text(&item.recommendation.title),
                    "summary": planner_text(&item.recommendation.summary),
                    "priority": item.recommendation.priority,
                    "depends_on": item.recommendation.depends_on,
                },
                "evidence": item.evidence.iter().take(3).map(|evidence| json!({
                    "type": evidence.evidence_type,
                    "source": evidence.source_ref,
                    "summary": planner_text(&evidence.summary),
                })).collect::<Vec<_>>(),
            }))
            .collect::<Vec<_>>(),
        "trends": trends.iter().take(config.planning.max_trends).map(|trend| json!({
            "service_key": trend.service_key,
            "direction": trend.direction,
            "sample_count": trend.sample_count,
            "headline": planner_text(&trend.headline),
            "metrics": trend
                .metrics
                .iter()
                .take(8)
                .map(|metric| json!({
                    "name": metric.metric_name,
                    "latest": metric.latest,
                    "average": metric.average,
                    "slope": metric.slope,
                    "direction": metric.direction,
                }))
                .collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
        "finding_count": detected_findings.len(),
        "recommendation_count": recommendation_count,
        "catalogue_gap_count": KNOWN_GAPS.len(),
    });

    fit_planner_context(context, config.planning.max_prompt_chars)
}

fn planner_text(text: &str) -> String {
    const MAX_CHARS: usize = 320;
    let truncated = text.chars().take(MAX_CHARS).collect::<String>();
    if text.chars().count() > MAX_CHARS {
        format!("{truncated}…")
    } else {
        truncated
    }
}

fn repository_rank(repository: &RepositorySnapshot) -> u8 {
    if repository.criticality == "critical" {
        3
    } else if repository.criticality == "high" {
        2
    } else if !repository.linked_services.is_empty() {
        1
    } else {
        0
    }
}

fn severity_rank(severity: FindingSeverity) -> u8 {
    match severity {
        FindingSeverity::Critical => 5,
        FindingSeverity::High => 4,
        FindingSeverity::Medium => 3,
        FindingSeverity::Low => 2,
        FindingSeverity::Info => 1,
    }
}

/// Reduce optional breadth until the serialized JSON fits the configured
/// budget. This is deliberately deterministic: the most important findings
/// survive, while low-value repository/trend breadth is removed first.
fn fit_planner_context(mut context: Value, max_chars: usize) -> Value {
    let serialized_len = |value: &Value| {
        serde_json::to_string(value)
            .map(|text| text.len())
            .unwrap_or(usize::MAX)
    };
    if serialized_len(&context) <= max_chars {
        return context;
    }

    if let Some(services) = context.get_mut("services").and_then(Value::as_array_mut) {
        for service in services {
            if let Some(object) = service.as_object_mut() {
                object.remove("probe");
            }
        }
    }

    for key in ["repositories", "trends", "services", "findings"] {
        loop {
            if serialized_len(&context) <= max_chars {
                return context;
            }
            let removed = context
                .get_mut(key)
                .and_then(Value::as_array_mut)
                .and_then(|items| if items.len() > 1 { items.pop() } else { None });
            if removed.is_none() {
                break;
            }
        }
    }

    // A very small configured budget should still produce valid, explainable
    // JSON rather than slicing a JSON string in the middle of a token.
    json!({
        "services": context.get("services").cloned().unwrap_or_else(|| json!([])),
        "findings": context.get("findings").cloned().unwrap_or_else(|| json!([])),
        "finding_count": context.get("finding_count").cloned().unwrap_or_else(|| json!(0)),
        "catalogue_gap_count": context.get("catalogue_gap_count").cloned().unwrap_or_else(|| json!(0)),
    })
}

/// Keep planner context bounded even when a service probe contains an
/// accidentally unbounded response body. Findings and trend summaries carry
/// the evidence needed for planning; this view only preserves the shape and a
/// small sample of the probe for context.
fn compact_prompt_value(value: &Value, depth: usize) -> Value {
    const MAX_OBJECT_ENTRIES: usize = 24;
    const MAX_ARRAY_ITEMS: usize = 6;
    const MAX_STRING_CHARS: usize = 320;

    match value {
        Value::Object(object) if depth < 2 => {
            let mut compact = Map::new();
            for (key, child) in object.iter().take(MAX_OBJECT_ENTRIES) {
                compact.insert(key.clone(), compact_prompt_value(child, depth + 1));
            }
            if object.len() > MAX_OBJECT_ENTRIES {
                compact.insert(
                    "_omitted_keys".to_string(),
                    json!(object.len() - MAX_OBJECT_ENTRIES),
                );
            }
            Value::Object(compact)
        }
        Value::Object(object) => json!({
            "_kind": "object",
            "_keys": object.len(),
        }),
        Value::Array(items) if depth < 2 => {
            let compact = items
                .iter()
                .take(MAX_ARRAY_ITEMS)
                .map(|child| compact_prompt_value(child, depth + 1))
                .collect::<Vec<_>>();
            if items.len() > MAX_ARRAY_ITEMS {
                json!({
                    "_kind": "array",
                    "_length": items.len(),
                    "_sample": compact,
                })
            } else {
                Value::Array(compact)
            }
        }
        Value::Array(items) => json!({
            "_kind": "array",
            "_length": items.len(),
        }),
        Value::String(text) => {
            let truncated = text.chars().take(MAX_STRING_CHARS).collect::<String>();
            if text.chars().count() > MAX_STRING_CHARS {
                json!(format!("{truncated}…"))
            } else {
                Value::String(truncated)
            }
        }
        other => other.clone(),
    }
}

fn derive_recommendations(
    detected_findings: &[DetectedFinding],
    minimum_priority: i32,
) -> Vec<ImprovementRecommendation> {
    let mut recommendations = detected_findings
        .iter()
        .map(|item| {
            let mut plan = item.recommendation.plan.clone();
            if let Some(object) = plan.as_object_mut() {
                object.insert(
                    "finding_id".to_string(),
                    Value::String(item.finding.id.to_string()),
                );
                object.insert(
                    "finding_key".to_string(),
                    Value::String(item.finding.finding_key.clone()),
                );
            }

            ImprovementRecommendation {
                finding_id: item.finding.id,
                finding_key: item.finding.finding_key.clone(),
                dedupe_key: item.recommendation.dedupe_key.clone(),
                title: item.recommendation.title.clone(),
                summary: item.recommendation.summary.clone(),
                target_service: item.recommendation.target_service.clone(),
                delivery_stage: DeliveryStage::Development,
                rollout_strategy: RolloutStrategy::default_for_stage(DeliveryStage::Development),
                priority: item.recommendation.priority,
                tags: item.recommendation.tags.clone(),
                plan,
                depends_on: item.recommendation.depends_on.clone(),
            }
        })
        .collect::<Vec<_>>();

    let stabilization_keys = recommendations
        .iter()
        .filter(|recommendation| recommendation.dedupe_key.starts_with("stabilize:"))
        .map(|recommendation| recommendation.dedupe_key.clone())
        .collect::<BTreeSet<_>>();
    for recommendation in &mut recommendations {
        let Some(service) = recommendation.target_service.as_deref() else {
            continue;
        };
        let stabilize_key = format!("stabilize:{}", service);
        if recommendation.dedupe_key != stabilize_key && stabilization_keys.contains(&stabilize_key)
        {
            recommendation.depends_on = vec![stabilize_key];
        }
    }

    recommendations.retain(|item| item.priority >= minimum_priority);
    recommendations.sort_by(|left, right| {
        right
            .priority
            .cmp(&left.priority)
            .then_with(|| left.dedupe_key.cmp(&right.dedupe_key))
    });
    recommendations
}

fn catalogue_gap_plan(gap: &ImprovementGap) -> Value {
    json!({
        "kind": "formal_gap",
        "gap_id": gap.id,
        "repositories": gap.repositories,
        "outcomes": gap.outcomes,
        "validation": gap.validation,
    })
}

async fn upsert_catalogue_gap(
    repository: &dyn ConductorRepository,
    gap: &ImprovementGap,
) -> Result<()> {
    let dedupe_key = format!("formal-gap:{}", gap.id);
    let tags = gap
        .tags
        .iter()
        .map(|tag| (*tag).to_string())
        .collect::<Vec<_>>();
    let dependencies = gap
        .depends_on
        .iter()
        .map(|key| format!("formal-gap:{key}"))
        .collect::<Vec<_>>();
    let plan = catalogue_gap_plan(gap);

    if let Some(existing) = repository.find_work_item_by_dedupe_key(&dedupe_key).await? {
        if existing.admin_override {
            return Ok(());
        }
        let changed = existing.title != gap.title
            || existing.summary != gap.summary
            || existing.target_service.as_deref() != Some(gap.target_service)
            || existing.priority != gap.priority
            || existing.tags != tags
            || existing.plan != plan
            || existing.depends_on != dependencies;
        if !changed {
            return Ok(());
        }
        let mut updated = existing;
        updated.title = gap.title.to_string();
        updated.summary = gap.summary.to_string();
        updated.target_service = Some(gap.target_service.to_string());
        updated.priority = gap.priority;
        updated.tags = tags;
        updated.plan = plan;
        updated.depends_on = dependencies;
        updated.updated_at = now_utc();
        updated.notes.push(format!(
            "{} reconciled formal gap catalogue entry {}",
            now_utc().to_rfc3339(),
            gap.id
        ));
        // A failed catalogue item otherwise remains terminal forever even
        // after its plan is corrected. Reopen it only when the formal plan
        // changes; unchanged failures are never retried on every planning
        // cycle, and execution approval/dependency gates still apply.
        if changed
            && updated.source == "formal_gap_catalogue"
            && updated.status == WorkStatus::Failure
        {
            updated.status = WorkStatus::Planned;
            updated.progress_pct = 0;
            updated.started_at = None;
            updated.finished_at = None;
            if updated.execution_approved && metadata_schedule_now(&updated.approval_metadata) {
                updated.scheduled_for = Some(now_utc());
            }
            updated.notes.push(format!(
                "{} reopened failed formal gap {} after its catalogue plan changed",
                now_utc().to_rfc3339(),
                gap.id
            ));
        }
        repository.save_work_item(&mut updated).await?;
        return Ok(());
    }

    let item = WorkItem::from_new(NewWorkItem {
        dedupe_key: Some(dedupe_key),
        title: gap.title.to_string(),
        summary: gap.summary.to_string(),
        target_service: Some(gap.target_service.to_string()),
        delivery_stage: Some(DeliveryStage::Development),
        validated_stages: Vec::new(),
        rollout_strategy: Some(RolloutStrategy::default_for_stage(
            DeliveryStage::Development,
        )),
        status: Some(WorkStatus::Planned),
        priority: Some(gap.priority),
        progress_pct: Some(0),
        admin_override: false,
        execution_approved: false,
        verification_required: Some(true),
        tags,
        plan,
        depends_on: dependencies,
        source: Some("formal_gap_catalogue".to_string()),
        scheduled_for: None,
    });
    repository.upsert_work_item(&item).await
}

/// Plan keys written by the executor after a validated run.  The planner
/// never owns them, so they are excluded from change detection and carried
/// across a refresh instead of being dropped.
const EXECUTOR_OWNED_PLAN_KEYS: &[&str] = &["release_candidate", "release_candidate_origin"];

/// Plan keys that hold live measurements rather than the requested change.
/// Findings copy the latest probe values into the plan (for example Postgres
/// utilisation or a Tracey trend headline); those values move on every
/// discovery cycle and must not count as a changed recommendation.
const VOLATILE_PLAN_KEYS: &[&str] = &["headline", "metrics", "sample_count"];

/// Reduce a plan to the part that describes *what* should change.
///
/// Executor-owned and measurement keys are removed and every number is
/// replaced with `null`, because numeric plan values are evidence snapshots
/// (utilisation, counts, scores) and not scope.  Two plans with the same scope
/// therefore compare equal even when their evidence drifted.
fn recommendation_plan_scope(plan: &Value) -> Value {
    fn strip(value: &Value, top_level: bool) -> Value {
        match value {
            Value::Object(entries) => Value::Object(
                entries
                    .iter()
                    .filter(|(key, _)| {
                        !(top_level
                            && (EXECUTOR_OWNED_PLAN_KEYS.contains(&key.as_str())
                                || VOLATILE_PLAN_KEYS.contains(&key.as_str())))
                    })
                    .map(|(key, value)| (key.clone(), strip(value, false)))
                    .collect::<Map<_, _>>(),
            ),
            Value::Array(items) => {
                Value::Array(items.iter().map(|item| strip(item, false)).collect())
            }
            Value::Number(_) => Value::Null,
            other => other.clone(),
        }
    }
    strip(plan, true)
}

/// Apply a refreshed planner plan while keeping the executor-owned keys of
/// the existing plan (release-candidate handoff and its origin).
fn refreshed_plan(recommendation_plan: &Value, existing_plan: &Value) -> Value {
    let mut plan = recommendation_plan.clone();
    if let (Some(target), Some(existing)) = (plan.as_object_mut(), existing_plan.as_object()) {
        for key in EXECUTOR_OWNED_PLAN_KEYS {
            if let Some(value) = existing.get(*key) {
                target.insert((*key).to_string(), value.clone());
            }
        }
    }
    plan
}

/// True when the recommendation asks for different work than the item holds.
///
/// Only the scope counts: title, target, dependencies and the plan scope (see
/// [`recommendation_plan_scope`]).  The summary, priority and tags are
/// descriptive, and several findings embed live measurements in them; treating
/// those as a change reset the approval of the same work on every planning
/// cycle and re-submitted it to Gail and Refiner.  Delivery stage, rollout
/// strategy and validated stages are executor-owned and never compared: the
/// recommendation always proposes `development`, while a promoted item has
/// legitimately moved on.
fn recommendation_changes_scope(
    existing: &WorkItem,
    recommendation: &ImprovementRecommendation,
) -> bool {
    existing.title != recommendation.title
        || existing.target_service != recommendation.target_service
        || existing.depends_on != recommendation.depends_on
        || recommendation_plan_scope(&existing.plan)
            != recommendation_plan_scope(&recommendation.plan)
}

async fn upsert_recommendation(
    repository: &dyn ConductorRepository,
    recommendation: &ImprovementRecommendation,
    planning: &crate::config::PlanningConfig,
) -> Result<bool> {
    let Some(existing) = repository
        .find_work_item_by_dedupe_key(&recommendation.dedupe_key)
        .await?
    else {
        let item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some(recommendation.dedupe_key.clone()),
            title: recommendation.title.clone(),
            summary: recommendation.summary.clone(),
            target_service: recommendation.target_service.clone(),
            delivery_stage: Some(recommendation.delivery_stage),
            validated_stages: Vec::new(),
            rollout_strategy: Some(recommendation.rollout_strategy),
            status: Some(WorkStatus::Planned),
            priority: Some(recommendation.priority),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: false,
            verification_required: Some(true),
            tags: recommendation.tags.clone(),
            plan: recommendation.plan.clone(),
            depends_on: recommendation.depends_on.clone(),
            source: Some("planner".to_string()),
            scheduled_for: None,
        });
        repository.upsert_work_item(&item).await?;
        return Ok(true);
    };

    if existing.admin_override {
        return Ok(false);
    }
    // A running execution owns the item until it finishes.  Refreshing it now
    // would race the executor's own state transitions; the next planning
    // cycle sees the finished item and applies any real change then.
    if existing.status == WorkStatus::InOperation {
        return Ok(false);
    }

    let mut updated = existing.clone();
    let mut changed = false;
    if recommendation_changes_scope(&existing, recommendation) {
        apply_recommendation_scope_change(repository, &mut updated, recommendation, planning)
            .await?;
        changed = true;
    } else if updated.status == WorkStatus::Failure {
        match failed_item_retry_decision(repository, &updated, planning).await? {
            RetryDecision::Allowed { keep_approval } => {
                reopen_failed_item(&mut updated, keep_approval);
                updated.notes.push(format!(
                    "{} planner queued a bounded retry for the still-active recommendation{}",
                    now_utc().to_rfc3339(),
                    if keep_approval {
                        "; its failures were not caused by the work, so the approval stands"
                    } else {
                        ""
                    }
                ));
                changed = true;
            }
            RetryDecision::CoolingDown { .. } | RetryDecision::Exhausted { .. } => {}
        }
    }
    // An unchanged recommendation is not written at all.  Writing it on
    // every cycle used to append a "confirmed" note each time (unbounded
    // growth) and bumped the row version under concurrent writers.
    if !changed {
        return Ok(false);
    }

    let queued = matches!(
        updated.status,
        WorkStatus::Planned | WorkStatus::Scheduled | WorkStatus::OnHold
    );
    repository.save_work_item(&mut updated).await?;
    Ok(queued)
}

/// Refresh an item whose recommended scope changed.
///
/// The approval is cleared because it covered different work.  An item that
/// had already been validated past `development` restarts there, since the
/// earlier validation evidence is for the old scope.  A failed item reopens
/// only when the bounded retry policy allows it; otherwise it keeps its
/// failure and the refreshed scope until the cooldown ends or an admin
/// reopens it.
async fn apply_recommendation_scope_change(
    repository: &dyn ConductorRepository,
    updated: &mut WorkItem,
    recommendation: &ImprovementRecommendation,
    planning: &crate::config::PlanningConfig,
) -> Result<()> {
    let now = now_utc();
    updated.title = recommendation.title.clone();
    updated.summary = recommendation.summary.clone();
    updated.target_service = recommendation.target_service.clone();
    updated.priority = recommendation.priority;
    updated.tags = recommendation.tags.clone();
    updated.plan = refreshed_plan(&recommendation.plan, &updated.plan);
    updated.depends_on = recommendation.depends_on.clone();
    updated.updated_at = now;
    updated.notes.push(format!(
        "{} planner refreshed recommendation",
        now.to_rfc3339()
    ));

    let had_approval = updated.execution_approved || updated.approval_metadata != json!({});
    if had_approval {
        updated.execution_approved = false;
        updated.approval_metadata = json!({});
        if matches!(
            updated.status,
            WorkStatus::Planned | WorkStatus::Scheduled | WorkStatus::OnHold
        ) {
            updated.status = WorkStatus::Planned;
        }
        updated.notes.push(format!(
            "{} planner reset approval because the recommended change changed",
            now.to_rfc3339()
        ));
    }

    let progressed = !updated.validated_stages.is_empty()
        || updated.delivery_stage != recommendation.delivery_stage;
    if progressed && !matches!(updated.status, WorkStatus::Success | WorkStatus::Aborted) {
        updated.delivery_stage = recommendation.delivery_stage;
        updated.rollout_strategy = recommendation.rollout_strategy;
        updated.validated_stages.clear();
        updated.progress_pct = 0;
        updated.notes.push(format!(
            "{} planner restarted delivery at {} because earlier stage validation covered the previous scope",
            now.to_rfc3339(),
            recommendation.delivery_stage.as_str()
        ));
    }

    if updated.status == WorkStatus::Failure {
        match failed_item_retry_decision(repository, updated, planning).await? {
            // The scope changed, so the earlier approval no longer covers
            // this work whatever caused the failure.
            RetryDecision::Allowed { .. } => {
                reopen_failed_item(updated, false);
                updated.notes.push(format!(
                    "{} planner reopened failed work after a material recommendation change",
                    now.to_rfc3339()
                ));
            }
            RetryDecision::CoolingDown { until, failures } => {
                updated.notes.push(format!(
                    "{} planner kept the failed item closed after {} consecutive failure(s); a retry is allowed after {}",
                    now.to_rfc3339(),
                    failures,
                    until.to_rfc3339()
                ));
            }
            RetryDecision::Exhausted { failures } => {
                updated.notes.push(format!(
                    "{} planner kept the failed item closed: {} consecutive failure(s) caused by the work reached the retry limit; an admin must reopen it",
                    now.to_rfc3339(),
                    failures
                ));
            }
        }
    }
    Ok(())
}

/// Reopen a failed item for another attempt.
///
/// `keep_approval` is set when none of the failures since the last success
/// were caused by the work (see [`crate::failure_cause`]): the approval was
/// for this exact work and the failures say nothing against it.  Otherwise
/// the approval is cleared and the item is decided again.
pub(crate) fn reopen_failed_item(item: &mut WorkItem, keep_approval: bool) {
    item.status = WorkStatus::Planned;
    item.progress_pct = 0;
    if !keep_approval {
        item.execution_approved = false;
        item.approval_metadata = json!({});
    }
    item.scheduled_for = None;
    item.started_at = None;
    item.finished_at = None;
    item.updated_at = now_utc();
}

/// Outcome of the bounded retry policy for a failed work item.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RetryDecision {
    /// The item may be reopened now.  `keep_approval` is true when every
    /// failure since the last success was caused outside the work.
    Allowed { keep_approval: bool },
    /// The exponential backoff after the last failure has not elapsed yet.
    CoolingDown {
        until: chrono::DateTime<chrono::Utc>,
        failures: usize,
    },
    /// The work itself failed `failed_item_retry_max_attempts` times in a
    /// row; only an admin (or a later success) reopens it.
    Exhausted { failures: usize },
}

/// Failures of one item since its last success.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FailureHistory {
    /// All failed executions since the last success.
    pub failures: usize,
    /// Those caused by the work itself (or not recognised).
    pub attributable: usize,
    pub last_failure_at: Option<chrono::DateTime<chrono::Utc>>,
}

pub(crate) async fn failure_history(
    repository: &dyn ConductorRepository,
    item: &WorkItem,
) -> Result<FailureHistory> {
    let executions = repository
        .list_work_executions_for_item(item.id, 1_000)
        .await?;
    let consecutive = crate::failure_cause::consecutive_failures(&executions);
    Ok(FailureHistory {
        failures: consecutive.len(),
        attributable: consecutive
            .iter()
            .filter(|(_, cause)| cause.is_attributable())
            .count(),
        last_failure_at: consecutive
            .iter()
            .map(|(execution, _)| execution.finished_at.unwrap_or(execution.updated_at))
            .max()
            .or(item.finished_at),
    })
}

/// Decide whether a failed item may be reopened automatically.
///
/// The cap counts only the *consecutive* failures (since the item's last
/// successful execution) that the work itself caused: a failed test or
/// verification, a rejected plan, or an unrecognised failure.  A Refiner
/// outage, a validation environment that could not run, or an execution
/// Conductor lost is no evidence against the work and never exhausts it.
/// Once the attributable count reaches `failed_item_retry_max_attempts` the
/// item stays failed.
///
/// The backoff still counts every consecutive failure, whatever its cause:
/// each retry waits `failed_item_retry_backoff_seconds * 2^(failures - 1)`,
/// capped at `failed_item_retry_max_backoff_seconds`, after the last
/// failure.  That bounds what a persistent outage can cost.  An item marked
/// failed without any failed execution on record (for example by an admin)
/// carries no failure evidence and is allowed immediately.
pub(crate) async fn failed_item_retry_decision(
    repository: &dyn ConductorRepository,
    item: &WorkItem,
    planning: &crate::config::PlanningConfig,
) -> Result<RetryDecision> {
    Ok(retry_decision(
        &failure_history(repository, item).await?,
        planning,
        now_utc(),
    ))
}

pub(crate) fn retry_decision(
    history: &FailureHistory,
    planning: &crate::config::PlanningConfig,
    now: chrono::DateTime<chrono::Utc>,
) -> RetryDecision {
    if history.failures == 0 {
        return RetryDecision::Allowed {
            keep_approval: false,
        };
    }
    if history.attributable >= planning.failed_item_retry_max_attempts {
        return RetryDecision::Exhausted {
            failures: history.attributable,
        };
    }
    let allowed = RetryDecision::Allowed {
        keep_approval: history.attributable == 0,
    };
    let Some(last_failure_at) = history.last_failure_at else {
        return allowed;
    };
    let base = planning.failed_item_retry_backoff_seconds;
    let ceiling = planning.failed_item_retry_max_backoff_seconds.max(base);
    let exponent = u32::try_from(history.failures - 1)
        .unwrap_or(u32::MAX)
        .min(32);
    let backoff_seconds = base.saturating_mul(1u64 << exponent).min(ceiling);
    let until = last_failure_at
        + chrono::Duration::seconds(i64::try_from(backoff_seconds).unwrap_or(i64::MAX / 1_000));
    if now < until {
        RetryDecision::CoolingDown {
            until,
            failures: history.failures,
        }
    } else {
        allowed
    }
}

/// Reopen failed work that never had a fair attempt.
///
/// The planner reopens its own items while their recommendation is still
/// produced (see [`upsert_recommendation`]).  Work from every other source
/// (post-reset resolutions, intake, operators) had no retry path at all, so
/// a single Refiner outage or timeout closed it for good.  This reopens such
/// an item when every failure since its last success was caused outside the
/// work and the backoff has elapsed.  The approval is kept: it was given for
/// this exact work, and nothing about the work has been learned since.
/// Items with any failure caused by the work stay closed for an operator.
async fn requeue_failures_caused_elsewhere(
    repository: &dyn ConductorRepository,
    planning: &crate::config::PlanningConfig,
) -> Result<usize> {
    let mut reopened = 0usize;
    for item in repository.list_work_items().await? {
        if item.status != WorkStatus::Failure
            || item.source == "planner"
            || item.admin_override
            || crate::reset_rca::generic_execution_blocker(&item).is_some()
        {
            continue;
        }
        let history = failure_history(repository, &item).await?;
        if history.failures == 0 || history.attributable > 0 {
            continue;
        }
        if retry_decision(&history, planning, now_utc())
            != (RetryDecision::Allowed {
                keep_approval: true,
            })
        {
            continue;
        }
        let mut updated = item.clone();
        reopen_failed_item(&mut updated, true);
        if updated.execution_approved && metadata_schedule_now(&updated.approval_metadata) {
            updated.scheduled_for = Some(now_utc());
        }
        updated.notes.push(format!(
            "{} reopened after {} failure(s) that were not caused by the work; the approval stands",
            now_utc().to_rfc3339(),
            history.failures
        ));
        repository.save_work_item(&mut updated).await?;
        reopened += 1;
    }
    Ok(reopened)
}

/// Where the work queue stands after a planning cycle.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub(crate) struct QueueSummary {
    /// Approved and waiting, scheduled, or running.
    pub runnable: usize,
    /// Planned or on hold, waiting for an approval decision.
    pub awaiting_approval: usize,
    /// Held for a live operation or another operator decision.
    pub on_hold: usize,
    /// Failed; a retry is allowed after the backoff.
    pub cooling_down: usize,
    /// Failed; the work itself reached the retry limit.
    pub exhausted: usize,
    /// Failed planner items whose recommendation is no longer produced:
    /// the finding behind them is no longer detected.
    pub superseded: usize,
    /// Failed items from other sources with a failure caused by the work.
    pub closed_after_work_failure: usize,
}

impl QueueSummary {
    pub fn is_drained(&self) -> bool {
        self.runnable == 0
    }
}

async fn summarize_queue(
    repository: &dyn ConductorRepository,
    recommendations: &[ImprovementRecommendation],
    planning: &crate::config::PlanningConfig,
) -> Result<QueueSummary> {
    let active = recommendations
        .iter()
        .map(|recommendation| recommendation.dedupe_key.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    let now = now_utc();
    let mut summary = QueueSummary::default();
    for item in repository.list_work_items().await? {
        match item.status {
            WorkStatus::Scheduled | WorkStatus::InOperation => summary.runnable += 1,
            WorkStatus::Planned | WorkStatus::OnHold if item.execution_approved => {
                summary.runnable += 1
            }
            WorkStatus::Planned => summary.awaiting_approval += 1,
            WorkStatus::OnHold => summary.on_hold += 1,
            WorkStatus::Failure => {
                if item.source == "planner"
                    && !item
                        .dedupe_key
                        .as_deref()
                        .is_some_and(|key| active.contains(key))
                {
                    summary.superseded += 1;
                    continue;
                }
                let history = failure_history(repository, &item).await?;
                match retry_decision(&history, planning, now) {
                    RetryDecision::Exhausted { .. } => summary.exhausted += 1,
                    RetryDecision::CoolingDown { .. } => summary.cooling_down += 1,
                    RetryDecision::Allowed { .. } if item.source != "planner" => {
                        summary.closed_after_work_failure += 1
                    }
                    // Reopened by the next planning cycle.
                    RetryDecision::Allowed { .. } => summary.cooling_down += 1,
                }
            }
            WorkStatus::Success | WorkStatus::Aborted => {}
        }
    }
    Ok(summary)
}

/// Emit an event when the queue drains or starts flowing again, so a drained
/// queue is never silent.  Only transitions are recorded.
async fn record_queue_transition(
    repository: &dyn ConductorRepository,
    queue: &QueueSummary,
) -> Result<()> {
    const DRAINED: &str = "work_queue.drained";
    const FLOWING: &str = "work_queue.flowing";
    let previous = repository
        .list_conductor_events_by_types(&[DRAINED, FLOWING], 1)
        .await?
        .into_iter()
        .next();
    let was_drained = previous.is_some_and(|event| event.event_type == DRAINED);
    if queue.is_drained() == was_drained {
        return Ok(());
    }
    let (event_type, message) = if queue.is_drained() {
        (
            DRAINED,
            format!(
                "Work queue drained: nothing is runnable ({} exhausted, {} cooling down, {} superseded, {} on hold, {} awaiting approval, {} closed after a work failure)",
                queue.exhausted,
                queue.cooling_down,
                queue.superseded,
                queue.on_hold,
                queue.awaiting_approval,
                queue.closed_after_work_failure
            ),
        )
    } else {
        (
            FLOWING,
            format!(
                "Work queue flowing again: {} runnable item(s)",
                queue.runnable
            ),
        )
    };
    repository
        .insert_conductor_event(&crate::models::ConductorEvent::new(
            event_type,
            message,
            serde_json::to_value(queue)?,
        ))
        .await
}

fn recommendation_to_value(recommendation: &ImprovementRecommendation) -> Value {
    json!({
        "finding_id": recommendation.finding_id,
        "finding_key": recommendation.finding_key,
        "dedupe_key": recommendation.dedupe_key,
        "title": recommendation.title,
        "summary": recommendation.summary,
        "target_service": recommendation.target_service,
        "delivery_stage": recommendation.delivery_stage.as_str(),
        "rollout_strategy": recommendation.rollout_strategy.as_str(),
        "priority": recommendation.priority,
        "tags": recommendation.tags,
        "plan": recommendation.plan,
        "depends_on": recommendation.depends_on,
    })
}

fn unique_service_targets(recommendations: &[ImprovementRecommendation]) -> Vec<String> {
    let mut set = BTreeSet::new();
    for recommendation in recommendations {
        if let Some(service) = &recommendation.target_service {
            set.insert(service.clone());
        }
    }
    set.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        findings::detect_findings,
        models::{
            DeliveryStage, ExecutionStatus, NewWorkItem, RolloutStrategy, ServiceHealth,
            ServiceSnapshot, ServiceTrendSummary, WorkExecution, WorkStatus,
        },
        storage::memory::MemoryRepository,
    };
    use std::sync::Arc;

    #[test]
    fn planner_flags_degraded_services() {
        let service = ServiceSnapshot {
            service_key: "gail".to_string(),
            display_name: "Gail".to_string(),
            kind: "tenant_service".to_string(),
            role_name: "continuum_tenant_gail".to_string(),
            playbooks: vec!["continuum_tenant_gail_site.yml".to_string()],
            host_targets: vec!["rk1".to_string()],
            hosts: vec!["rk1".to_string()],
            namespace: Some("gail".to_string()),
            service_name: Some("gail".to_string()),
            deployment_environment: Some(DeliveryStage::Production),
            internal_url: Some("http://gail.gail.svc.cluster.local:8080".to_string()),
            public_url: Some("https://gail.neuralmimicry.ai".to_string()),
            repo_path: Some("/tmp/gail".to_string()),
            repo_url: None,
            repo_branch: None,
            health: ServiceHealth::Degraded,
            capabilities: vec!["ai_gateway".to_string()],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({"error": "timeout"}),
            discovered_at: now_utc(),
            updated_at: now_utc(),
        };

        let detected = detect_findings(&[service], &[], &[], None, &[]);
        let recommendations = derive_recommendations(&detected, 0);
        assert!(
            recommendations
                .iter()
                .any(|item| item.dedupe_key == "stabilize:gail")
        );
    }

    #[test]
    fn planner_adds_dependency_edges_for_follow_up_work_on_degraded_services() {
        let service = ServiceSnapshot {
            service_key: "gail".to_string(),
            display_name: "Gail".to_string(),
            kind: "tenant_service".to_string(),
            role_name: "continuum_tenant_gail".to_string(),
            playbooks: vec!["continuum_tenant_gail_site.yml".to_string()],
            host_targets: vec!["rk1".to_string()],
            hosts: vec!["rk1".to_string()],
            namespace: Some("gail".to_string()),
            service_name: Some("gail".to_string()),
            deployment_environment: Some(DeliveryStage::Production),
            internal_url: Some("http://gail.gail.svc.cluster.local:8080".to_string()),
            public_url: Some("https://gail.neuralmimicry.ai".to_string()),
            repo_path: None,
            repo_url: None,
            repo_branch: None,
            health: ServiceHealth::Degraded,
            capabilities: vec!["ai_gateway".to_string()],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({"error": "timeout"}),
            discovered_at: now_utc(),
            updated_at: now_utc(),
        };

        let detected = detect_findings(&[service], &[], &[], None, &[]);
        let recommendations = derive_recommendations(&detected, 0);
        let repo_visibility = recommendations
            .iter()
            .find(|item| item.dedupe_key == "gail:repo_visibility")
            .expect("repo visibility follow-up");
        assert_eq!(
            repo_visibility.depends_on,
            vec!["stabilize:gail".to_string()]
        );
    }

    #[tokio::test]
    async fn formal_gap_catalogue_is_persisted_once_and_reconciled() {
        let repository = crate::storage::memory::MemoryRepository::new();
        for gap in KNOWN_GAPS {
            upsert_catalogue_gap(&repository, gap)
                .await
                .expect("initial gap upsert");
        }
        for gap in KNOWN_GAPS {
            upsert_catalogue_gap(&repository, gap)
                .await
                .expect("repeat gap reconciliation");
        }
        let items = repository.list_work_items().await.expect("work items");
        assert_eq!(items.len(), KNOWN_GAPS.len());
        assert!(
            items
                .iter()
                .all(|item| item.source == "formal_gap_catalogue")
        );
        assert!(items.iter().all(|item| {
            item.dedupe_key
                .as_deref()
                .is_some_and(|key| key.starts_with("formal-gap:"))
        }));
    }

    #[tokio::test]
    async fn revised_approved_formal_gap_reopens_once_and_preserves_approval_gates() {
        let repository = crate::storage::memory::MemoryRepository::new();
        let gap = KNOWN_GAPS
            .iter()
            .find(|gap| gap.id == "estate-discovery-resource-drift")
            .expect("estate discovery gap");
        let mut failed = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("formal-gap:estate-discovery-resource-drift".to_string()),
            title: gap.title.to_string(),
            summary: gap.summary.to_string(),
            target_service: Some(gap.target_service.to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: Vec::new(),
            rollout_strategy: Some(RolloutStrategy::Direct),
            status: Some(WorkStatus::Failure),
            priority: Some(gap.priority),
            progress_pct: Some(100),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: gap.tags.iter().map(|tag| (*tag).to_string()).collect(),
            plan: json!({
                "kind": "formal_gap",
                "gap_id": gap.id,
                "repositories": ["conductor", "swarmhpc"],
                "outcomes": gap.outcomes,
                "validation": ["cargo test --lib", "ansible-playbook --syntax-check"],
            }),
            depends_on: Vec::new(),
            source: Some("formal_gap_catalogue".to_string()),
            scheduled_for: None,
        });
        failed.approval_metadata = json!({"approved": true, "schedule_now": true});
        failed.started_at = Some(now_utc());
        failed.finished_at = Some(now_utc());
        repository
            .upsert_work_item(&failed)
            .await
            .expect("seed failed formal gap");

        upsert_catalogue_gap(&repository, gap)
            .await
            .expect("reconcile revised formal gap");
        let reopened = repository
            .find_work_item_by_dedupe_key("formal-gap:estate-discovery-resource-drift")
            .await
            .expect("read revised item")
            .expect("revised formal gap");
        assert_eq!(reopened.status, WorkStatus::Planned);
        assert_eq!(reopened.progress_pct, 0);
        assert!(reopened.started_at.is_none());
        assert!(reopened.finished_at.is_none());
        assert!(reopened.scheduled_for.is_some());
        assert!(reopened.execution_approved);
        assert_eq!(reopened.depends_on, Vec::<String>::new());
        assert_eq!(reopened.plan["repositories"], json!(["conductor"]));

        upsert_catalogue_gap(&repository, gap)
            .await
            .expect("repeat unchanged catalogue reconciliation");
        let unchanged = repository
            .find_work_item_by_dedupe_key("formal-gap:estate-discovery-resource-drift")
            .await
            .expect("read item after repeat")
            .expect("formal gap remains present");
        assert_eq!(unchanged.status, WorkStatus::Planned);
    }

    #[tokio::test]
    async fn revised_unapproved_formal_gap_reopens_without_being_scheduled() {
        let repository = crate::storage::memory::MemoryRepository::new();
        let gap = KNOWN_GAPS
            .iter()
            .find(|gap| gap.id == "estate-discovery-resource-drift")
            .expect("estate discovery gap");
        let mut failed = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("formal-gap:estate-discovery-resource-drift".to_string()),
            title: gap.title.to_string(),
            summary: gap.summary.to_string(),
            target_service: Some(gap.target_service.to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: Vec::new(),
            rollout_strategy: Some(RolloutStrategy::Direct),
            status: Some(WorkStatus::Failure),
            priority: Some(gap.priority),
            progress_pct: Some(100),
            admin_override: false,
            execution_approved: false,
            verification_required: Some(true),
            tags: gap.tags.iter().map(|tag| (*tag).to_string()).collect(),
            plan: json!({
                "kind": "formal_gap",
                "gap_id": gap.id,
                "repositories": ["conductor", "swarmhpc"],
                "outcomes": gap.outcomes,
                "validation": ["cargo test --lib", "ansible-playbook --syntax-check"],
            }),
            depends_on: Vec::new(),
            source: Some("formal_gap_catalogue".to_string()),
            scheduled_for: None,
        });
        failed.approval_metadata = json!({"approved": false, "schedule_now": false});
        failed.finished_at = Some(now_utc());
        repository
            .upsert_work_item(&failed)
            .await
            .expect("seed unapproved failed formal gap");

        upsert_catalogue_gap(&repository, gap)
            .await
            .expect("reconcile revised formal gap");
        let reopened = repository
            .find_work_item_by_dedupe_key("formal-gap:estate-discovery-resource-drift")
            .await
            .expect("read revised item")
            .expect("revised formal gap");
        assert_eq!(reopened.status, WorkStatus::Planned);
        assert!(!reopened.execution_approved);
        assert!(reopened.scheduled_for.is_none());
    }

    #[test]
    fn planner_flags_worsening_tracey_trend() {
        let service = ServiceSnapshot {
            service_key: "tracey".to_string(),
            display_name: "Tracey".to_string(),
            kind: "host_agent".to_string(),
            role_name: "tracey_host_agent".to_string(),
            playbooks: vec!["tracey_host_agent.yml".to_string()],
            host_targets: vec!["qc01".to_string()],
            hosts: vec!["qc01".to_string()],
            namespace: None,
            service_name: None,
            deployment_environment: Some(DeliveryStage::Production),
            internal_url: None,
            public_url: None,
            repo_path: Some("/tmp/tracey".to_string()),
            repo_url: None,
            repo_branch: None,
            health: ServiceHealth::Healthy,
            capabilities: vec!["resource_insights".to_string()],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: json!({}),
            probe: json!({"metrics": {"status": {"pressure_score": 0.6}}}),
            discovered_at: now_utc(),
            updated_at: now_utc(),
        };
        let trend = ServiceTrendSummary {
            service_key: "tracey".to_string(),
            sample_count: 4,
            window_start: Some(now_utc()),
            window_end: Some(now_utc()),
            direction: "worsening".to_string(),
            headline: "tracey trend is worsening via pressure_score".to_string(),
            metrics: vec![],
            raw_latest: json!({"pressure_score": 0.8}),
        };

        let detected = detect_findings(&[service], &[], &[trend], None, &[]);
        let recommendations = derive_recommendations(&detected, 0);
        assert!(
            recommendations
                .iter()
                .any(|item| item.dedupe_key == "tracey:worsening_trend")
        );
    }

    #[test]
    fn planner_context_budget_is_valid_json_and_preserves_findings() {
        let context = json!({
            "services": (0..20)
                .map(|index| json!({
                    "service_key": format!("service-{index}"),
                    "health": "healthy",
                    "probe": {"logs": "x".repeat(1000)},
                }))
                .collect::<Vec<_>>(),
            "repositories": (0..20)
                .map(|index| json!({
                    "repo_key": format!("repo-{index}"),
                    "criticality": "medium",
                }))
                .collect::<Vec<_>>(),
            "findings": [{
                "finding_key": "service_health:gail",
                "severity": "critical",
                "summary": "Gail is unavailable",
            }],
            "trends": (0..20)
                .map(|index| json!({"service_key": format!("service-{index}"), "headline": "trend"}))
                .collect::<Vec<_>>(),
            "finding_count": 1,
            "catalogue_gap_count": 10,
        });

        let bounded = fit_planner_context(context, 4_096);
        let serialized = serde_json::to_string(&bounded).expect("valid planner JSON");
        assert!(serialized.len() <= 4_096);
        assert_eq!(bounded["findings"][0]["finding_key"], "service_health:gail");
    }

    #[tokio::test]
    async fn planner_resets_execution_approval_when_recommendation_changes() {
        let repository = Arc::new(MemoryRepository::new());
        let mut item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("gail:trading".to_string()),
            title: "Improve Gail trading".to_string(),
            summary: "Tighten the trading loop".to_string(),
            target_service: Some("gail".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: Vec::new(),
            rollout_strategy: Some(RolloutStrategy::Direct),
            status: Some(WorkStatus::Scheduled),
            priority: Some(90),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec!["gail".to_string(), "trading".to_string()],
            plan: json!({"action": "improve_trading", "scope": "signals"}),
            depends_on: Vec::new(),
            source: Some("planner".to_string()),
            scheduled_for: None,
        });
        let queue_time = now_utc() - chrono::Duration::minutes(10);
        item.scheduled_for = Some(queue_time);
        item.approval_metadata = json!({"verdict": "approved"});
        repository.upsert_work_item(&item).await.expect("work item");

        let recommendation = ImprovementRecommendation {
            finding_id: uuid::Uuid::new_v4(),
            finding_key: "gail_trading".to_string(),
            dedupe_key: "gail:trading".to_string(),
            title: "Improve Gail trading".to_string(),
            summary: "Tighten the trading loop".to_string(),
            target_service: Some("gail".to_string()),
            delivery_stage: DeliveryStage::Development,
            rollout_strategy: RolloutStrategy::Direct,
            priority: 90,
            tags: vec!["gail".to_string(), "trading".to_string()],
            plan: json!({"action": "improve_trading", "scope": "risk_controls"}),
            depends_on: Vec::new(),
        };

        upsert_recommendation(
            repository.as_ref(),
            &recommendation,
            &crate::config::PlanningConfig::default(),
        )
        .await
        .expect("upsert");

        let updated = repository
            .find_work_item_by_dedupe_key("gail:trading")
            .await
            .expect("lookup")
            .expect("updated item");
        assert!(!updated.execution_approved);
        assert_eq!(updated.approval_metadata, json!({}));
        assert_eq!(updated.status, WorkStatus::Planned);
        assert_eq!(updated.scheduled_for, Some(queue_time));
    }

    #[tokio::test]
    async fn planner_retries_unchanged_failure_once_after_backoff() {
        let repository = MemoryRepository::new();
        let failed_at = now_utc() - chrono::Duration::hours(7);
        let mut item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("gail:risk-controls".to_string()),
            title: "Improve Gail risk controls".to_string(),
            summary: "Review risk-control findings and correct the identified gap.".to_string(),
            target_service: Some("gail".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: Vec::new(),
            rollout_strategy: Some(RolloutStrategy::Direct),
            status: Some(WorkStatus::Failure),
            priority: Some(80),
            progress_pct: Some(75),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec!["gail".to_string(), "risk".to_string()],
            plan: json!({"action": "review_risk_controls"}),
            depends_on: Vec::new(),
            source: Some("planner".to_string()),
            scheduled_for: Some(failed_at),
        });
        item.started_at = Some(failed_at);
        item.finished_at = Some(failed_at);
        item.approval_metadata = json!({"approved": true, "schedule_now": true});

        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        execution.mark_status(ExecutionStatus::Failure);
        execution.updated_at = failed_at;
        execution.finished_at = Some(failed_at);
        item.last_execution_id = Some(execution.id);
        repository
            .upsert_work_item(&item)
            .await
            .expect("failed item");
        repository
            .upsert_work_execution(&execution)
            .await
            .expect("failed execution");

        let recommendation = ImprovementRecommendation {
            finding_id: uuid::Uuid::new_v4(),
            finding_key: "gail_risk_controls".to_string(),
            dedupe_key: "gail:risk-controls".to_string(),
            title: item.title.clone(),
            summary: item.summary.clone(),
            target_service: item.target_service.clone(),
            delivery_stage: item.delivery_stage,
            rollout_strategy: item.rollout_strategy,
            priority: item.priority,
            tags: item.tags.clone(),
            plan: item.plan.clone(),
            depends_on: Vec::new(),
        };

        let queued = upsert_recommendation(
            &repository,
            &recommendation,
            &crate::config::PlanningConfig::default(),
        )
        .await
        .expect("retry upsert");
        assert!(queued);

        let updated = repository
            .find_work_item_by_dedupe_key("gail:risk-controls")
            .await
            .expect("lookup")
            .expect("updated item");
        assert_eq!(updated.status, WorkStatus::Planned);
        assert_eq!(updated.progress_pct, 0);
        assert!(!updated.execution_approved);
        assert_eq!(updated.approval_metadata, json!({}));
        assert_eq!(updated.scheduled_for, None);
        assert_eq!(updated.finished_at, None);
        assert_eq!(updated.last_execution_id, Some(execution.id));
    }

    #[tokio::test]
    async fn planner_does_not_retry_recent_or_exhausted_failures() {
        for failure_count in [1usize, 2] {
            let repository = MemoryRepository::new();
            let failed_at = now_utc()
                - if failure_count == 1 {
                    chrono::Duration::hours(1)
                } else {
                    chrono::Duration::hours(8)
                };
            let mut item = WorkItem::from_new(NewWorkItem {
                dedupe_key: Some(format!("repo:baseline:{failure_count}")),
                title: "Establish test baseline".to_string(),
                summary: "Create a minimal test baseline.".to_string(),
                target_service: Some("conductor".to_string()),
                delivery_stage: Some(DeliveryStage::Development),
                validated_stages: Vec::new(),
                rollout_strategy: Some(RolloutStrategy::Direct),
                status: Some(WorkStatus::Failure),
                priority: Some(70),
                progress_pct: Some(0),
                admin_override: false,
                execution_approved: false,
                verification_required: Some(true),
                tags: vec!["tests".to_string()],
                plan: json!({"action": "baseline"}),
                depends_on: Vec::new(),
                source: Some("planner".to_string()),
                scheduled_for: None,
            });
            item.finished_at = Some(failed_at);
            repository
                .upsert_work_item(&item)
                .await
                .expect("failed item");

            for attempt in 0..failure_count {
                let attempt_at = failed_at - chrono::Duration::hours(attempt as i64);
                let mut execution = WorkExecution::new(
                    item.id,
                    item.target_service.clone(),
                    item.delivery_stage,
                    item.rollout_strategy,
                );
                execution.mark_status(ExecutionStatus::Failure);
                execution.updated_at = attempt_at;
                execution.finished_at = Some(attempt_at);
                repository
                    .upsert_work_execution(&execution)
                    .await
                    .expect("failed execution");
            }

            let recommendation = ImprovementRecommendation {
                finding_id: uuid::Uuid::new_v4(),
                finding_key: "repository_test_baseline:conductor".to_string(),
                dedupe_key: format!("repo:baseline:{failure_count}"),
                title: item.title.clone(),
                summary: item.summary.clone(),
                target_service: item.target_service.clone(),
                delivery_stage: item.delivery_stage,
                rollout_strategy: item.rollout_strategy,
                priority: item.priority,
                tags: item.tags.clone(),
                plan: item.plan.clone(),
                depends_on: Vec::new(),
            };
            let queued = upsert_recommendation(
                &repository,
                &recommendation,
                &crate::config::PlanningConfig::default(),
            )
            .await
            .expect("failure upsert");
            let updated = repository
                .find_work_item_by_dedupe_key(&recommendation.dedupe_key)
                .await
                .expect("lookup")
                .expect("updated item");

            if failure_count == 1 {
                assert!(!queued, "the retry cooldown has not elapsed");
                assert_eq!(updated.status, WorkStatus::Failure);
            } else {
                assert!(!queued, "the retry limit has been reached");
                assert_eq!(updated.status, WorkStatus::Failure);
            }
        }
    }

    #[tokio::test]
    async fn planner_reopens_failed_item_when_recommendation_changes() {
        let repository = MemoryRepository::new();
        let mut item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("gail:risk-controls".to_string()),
            title: "Improve Gail risk controls".to_string(),
            summary: "Review risk-control findings.".to_string(),
            target_service: Some("gail".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: Vec::new(),
            rollout_strategy: Some(RolloutStrategy::Direct),
            status: Some(WorkStatus::Failure),
            priority: Some(80),
            progress_pct: Some(75),
            admin_override: false,
            execution_approved: false,
            verification_required: Some(true),
            tags: vec!["gail".to_string(), "risk".to_string()],
            plan: json!({"action": "old_scope"}),
            depends_on: Vec::new(),
            source: Some("planner".to_string()),
            scheduled_for: None,
        });
        item.finished_at = Some(now_utc());
        repository
            .upsert_work_item(&item)
            .await
            .expect("failed item");

        let recommendation = ImprovementRecommendation {
            finding_id: uuid::Uuid::new_v4(),
            finding_key: "gail_risk_controls".to_string(),
            dedupe_key: "gail:risk-controls".to_string(),
            title: item.title.clone(),
            summary: item.summary.clone(),
            target_service: item.target_service.clone(),
            delivery_stage: item.delivery_stage,
            rollout_strategy: item.rollout_strategy,
            priority: item.priority,
            tags: item.tags.clone(),
            plan: json!({"action": "new_scope"}),
            depends_on: Vec::new(),
        };

        let queued = upsert_recommendation(
            &repository,
            &recommendation,
            &crate::config::PlanningConfig::default(),
        )
        .await
        .expect("changed recommendation");
        assert!(queued);
        let updated = repository
            .find_work_item_by_dedupe_key("gail:risk-controls")
            .await
            .expect("lookup")
            .expect("updated item");
        assert_eq!(updated.status, WorkStatus::Planned);
        assert_eq!(updated.finished_at, None);
        assert_eq!(updated.progress_pct, 0);
    }

    #[tokio::test]
    async fn planner_preserves_safety_upgraded_canary_without_resetting_approval() {
        let repository = Arc::new(MemoryRepository::new());
        let mut item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("repo:test_baseline:swarmhpc".to_string()),
            title: "Establish a test baseline for swarmhpc".to_string(),
            summary: "Establish a minimal regression test baseline.".to_string(),
            target_service: Some("swarmhpc".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: Vec::new(),
            rollout_strategy: Some(RolloutStrategy::Canary),
            status: Some(WorkStatus::Scheduled),
            priority: Some(66),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec!["repository".to_string(), "tests".to_string()],
            plan: json!({
                "action": "establish_repository_test_baseline",
                "finding_id": "stable-finding-id",
                "finding_key": "repository_test_baseline:swarmhpc",
                "linked_services": ["swarmhpc"],
                "repository": "swarmhpc",
            }),
            depends_on: Vec::new(),
            source: Some("planner".to_string()),
            scheduled_for: Some(now_utc()),
        });
        item.approval_metadata = json!({"approved": true, "schedule_now": true});
        item.notes.push(
            "automatic execution upgraded protected-target rollout from direct to canary"
                .to_string(),
        );
        repository.upsert_work_item(&item).await.expect("work item");

        let recommendation = ImprovementRecommendation {
            finding_id: uuid::Uuid::new_v4(),
            finding_key: "repository_test_baseline:swarmhpc".to_string(),
            dedupe_key: "repo:test_baseline:swarmhpc".to_string(),
            title: item.title.clone(),
            summary: item.summary.clone(),
            target_service: item.target_service.clone(),
            delivery_stage: DeliveryStage::Development,
            rollout_strategy: RolloutStrategy::Direct,
            priority: item.priority,
            tags: item.tags.clone(),
            plan: item.plan.clone(),
            depends_on: Vec::new(),
        };

        upsert_recommendation(
            repository.as_ref(),
            &recommendation,
            &crate::config::PlanningConfig::default(),
        )
        .await
        .expect("upsert");

        let updated = repository
            .find_work_item_by_dedupe_key("repo:test_baseline:swarmhpc")
            .await
            .expect("lookup")
            .expect("updated item");
        assert!(updated.execution_approved);
        assert_eq!(updated.approval_metadata, item.approval_metadata);
        assert_eq!(updated.status, WorkStatus::Scheduled);
        assert_eq!(updated.rollout_strategy, RolloutStrategy::Canary);
    }

    fn pressure_recommendation(utilisation: f64, waiting: u64) -> ImprovementRecommendation {
        ImprovementRecommendation {
            finding_id: uuid::Uuid::nil(),
            finding_key: "postgres_pressure".to_string(),
            dedupe_key: "postgres:pressure".to_string(),
            title: "Reduce shared Postgres pressure".to_string(),
            summary: format!(
                "Postgres reports {:.0}% connection utilisation with {} waiting session(s).",
                utilisation * 100.0,
                waiting
            ),
            target_service: Some("postgres".to_string()),
            delivery_stage: DeliveryStage::Development,
            rollout_strategy: RolloutStrategy::default_for_stage(DeliveryStage::Development),
            priority: 80,
            tags: vec!["database".to_string()],
            plan: json!({
                "action": "reduce_postgres_pressure",
                "connection_utilization": utilisation,
                "waiting_connections": waiting,
                "headline": format!("{waiting} waiting"),
                "finding_key": "postgres_pressure",
            }),
            depends_on: Vec::new(),
        }
    }

    async fn plan_once(
        repository: &MemoryRepository,
        recommendation: &ImprovementRecommendation,
    ) -> (bool, WorkItem) {
        let queued = upsert_recommendation(
            repository,
            recommendation,
            &crate::config::PlanningConfig::default(),
        )
        .await
        .expect("upsert recommendation");
        let item = repository
            .find_work_item_by_dedupe_key(&recommendation.dedupe_key)
            .await
            .expect("lookup")
            .expect("work item");
        (queued, item)
    }

    /// Mirror the executor's successful development run with auto-advance
    /// (`executor.rs`, verification passed branch).
    async fn simulate_successful_stage(
        repository: &MemoryRepository,
        mut item: WorkItem,
    ) -> WorkItem {
        let stage = item.delivery_stage;
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            stage,
            item.rollout_strategy,
        );
        execution.mark_status(ExecutionStatus::Success);
        repository
            .upsert_work_execution(&execution)
            .await
            .expect("execution");
        item.mark_stage_validated(stage);
        item.plan["release_candidate"] = json!({"commit": "abc123"});
        let next = stage.next().expect("next stage");
        item.delivery_stage = next;
        item.rollout_strategy = RolloutStrategy::default_for_stage(next);
        item.status = WorkStatus::Planned;
        item.execution_approved = false;
        item.finished_at = None;
        item.touch_execution(execution.id, json!({}));
        repository.upsert_work_item(&item).await.expect("advance");
        item
    }

    async fn record_failure(
        repository: &MemoryRepository,
        item: &WorkItem,
        finished_at: chrono::DateTime<chrono::Utc>,
        status: ExecutionStatus,
    ) {
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        execution.mark_status(status);
        execution.updated_at = finished_at;
        execution.finished_at = Some(finished_at);
        repository
            .upsert_work_execution(&execution)
            .await
            .expect("execution");
    }

    /// CONDUCTOR-G01 regression: plan -> development succeeds and advances ->
    /// plan again.  The item must stay at `testing` with its validated stage,
    /// release-candidate handoff and approval history, so it is neither
    /// re-approved nor re-executed at `development`.
    #[tokio::test]
    async fn planning_refresh_preserves_promoted_delivery_stage() {
        let repository = MemoryRepository::new();
        let recommendation = pressure_recommendation(0.81, 3);
        let (queued, created) = plan_once(&repository, &recommendation).await;
        assert!(queued);
        assert_eq!(created.delivery_stage, DeliveryStage::Development);

        let mut approved = created.clone();
        approved.execution_approved = true;
        approved.approval_metadata = json!({"verdict": "approved", "fingerprint": "dev"});
        approved.status = WorkStatus::Scheduled;
        repository
            .upsert_work_item(&approved)
            .await
            .expect("approve");
        let advanced = simulate_successful_stage(&repository, approved).await;
        assert_eq!(advanced.delivery_stage, DeliveryStage::Testing);

        let (queued, refreshed) = plan_once(&repository, &recommendation).await;
        assert!(!queued, "an unchanged recommendation is not re-queued");
        assert_eq!(refreshed.delivery_stage, DeliveryStage::Testing);
        assert_eq!(refreshed.validated_stages, vec![DeliveryStage::Development]);
        assert_eq!(
            refreshed.rollout_strategy,
            RolloutStrategy::default_for_stage(DeliveryStage::Testing)
        );
        assert_eq!(refreshed.status, WorkStatus::Planned);
        assert_eq!(
            refreshed.plan["release_candidate"],
            json!({"commit": "abc123"})
        );
        assert_eq!(refreshed.approval_metadata, advanced.approval_metadata);
        assert_eq!(
            refreshed.notes.len(),
            advanced.notes.len(),
            "no write, no note growth"
        );

        // A second refresh is still a no-op.
        let (_, again) = plan_once(&repository, &recommendation).await;
        assert_eq!(again.delivery_stage, DeliveryStage::Testing);
        assert_eq!(again.notes.len(), advanced.notes.len());
    }

    /// Live measurements in the summary or plan must not count as a changed
    /// recommendation; they used to clear the approval every cycle.
    #[tokio::test]
    async fn drifting_evidence_does_not_reset_approval() {
        let repository = MemoryRepository::new();
        let (_, created) = plan_once(&repository, &pressure_recommendation(0.81, 3)).await;
        let mut approved = created;
        approved.execution_approved = true;
        approved.status = WorkStatus::Scheduled;
        approved.approval_metadata = json!({"verdict": "approved"});
        repository
            .upsert_work_item(&approved)
            .await
            .expect("approve");

        let (queued, refreshed) = plan_once(&repository, &pressure_recommendation(0.93, 11)).await;
        assert!(!queued);
        assert!(refreshed.execution_approved);
        assert_eq!(refreshed.status, WorkStatus::Scheduled);
        assert_eq!(refreshed.approval_metadata, json!({"verdict": "approved"}));
    }

    /// A failed item whose evidence drifts must not be reopened on every
    /// planning cycle: that was the tight resubmission loop to Refiner.
    #[tokio::test]
    async fn failed_item_with_drifting_evidence_waits_for_backoff() {
        let repository = MemoryRepository::new();
        let (_, created) = plan_once(&repository, &pressure_recommendation(0.81, 3)).await;
        let mut failed = created;
        failed.status = WorkStatus::Failure;
        failed.finished_at = Some(now_utc() - chrono::Duration::minutes(5));
        repository.upsert_work_item(&failed).await.expect("fail");
        record_failure(
            &repository,
            &failed,
            now_utc() - chrono::Duration::minutes(5),
            ExecutionStatus::Failure,
        )
        .await;

        for (utilisation, waiting) in [(0.82, 4), (0.95, 12), (0.7, 1)] {
            let (queued, item) =
                plan_once(&repository, &pressure_recommendation(utilisation, waiting)).await;
            assert!(!queued);
            assert_eq!(item.status, WorkStatus::Failure);
        }
    }

    /// A real scope change on a failed item still honours the retry policy:
    /// it is refreshed but stays failed while cooling down or exhausted.
    #[tokio::test]
    async fn scope_change_respects_failure_backoff_and_cap() {
        for (failures, expected_note) in [
            (1usize, "a retry is allowed after"),
            (2, "reached the retry limit"),
        ] {
            let repository = MemoryRepository::new();
            let (_, created) = plan_once(&repository, &pressure_recommendation(0.81, 3)).await;
            let mut failed = created;
            failed.status = WorkStatus::Failure;
            failed.finished_at = Some(now_utc() - chrono::Duration::minutes(5));
            repository.upsert_work_item(&failed).await.expect("fail");
            for attempt in 0..failures {
                record_failure(
                    &repository,
                    &failed,
                    now_utc() - chrono::Duration::minutes(5 + attempt as i64),
                    ExecutionStatus::Failure,
                )
                .await;
            }

            let mut changed = pressure_recommendation(0.81, 3);
            changed.plan["action"] = json!("partition_postgres_workloads");
            let (queued, item) = plan_once(&repository, &changed).await;
            assert!(!queued, "{failures} failure(s)");
            assert_eq!(item.status, WorkStatus::Failure);
            assert_eq!(item.plan["action"], json!("partition_postgres_workloads"));
            assert!(
                item.notes.iter().any(|note| note.contains(expected_note)),
                "{failures} failure(s): {:?}",
                item.notes
            );

            // The refreshed item is now unchanged; later cycles stay quiet.
            let notes = item.notes.len();
            let (_, again) = plan_once(&repository, &changed).await;
            assert_eq!(again.status, WorkStatus::Failure);
            assert_eq!(again.notes.len(), notes);
        }
    }

    /// A changed scope invalidates earlier stage evidence, so a promoted item
    /// restarts at development with no validated stages.
    #[tokio::test]
    async fn scope_change_restarts_promoted_item_at_development() {
        let repository = MemoryRepository::new();
        let recommendation = pressure_recommendation(0.81, 3);
        let (_, created) = plan_once(&repository, &recommendation).await;
        let advanced = simulate_successful_stage(&repository, created).await;
        assert_eq!(advanced.delivery_stage, DeliveryStage::Testing);

        let mut changed = recommendation.clone();
        changed.title = "Partition shared Postgres workloads".to_string();
        let (queued, item) = plan_once(&repository, &changed).await;
        assert!(queued);
        assert_eq!(item.delivery_stage, DeliveryStage::Development);
        assert!(item.validated_stages.is_empty());
        assert_eq!(item.status, WorkStatus::Planned);
        assert!(!item.execution_approved);
        // The executor's release-candidate handoff is still carried over.
        assert_eq!(item.plan["release_candidate"], json!({"commit": "abc123"}));
    }

    #[tokio::test]
    async fn running_item_is_not_refreshed() {
        let repository = MemoryRepository::new();
        let (_, created) = plan_once(&repository, &pressure_recommendation(0.81, 3)).await;
        let mut running = created;
        running.status = WorkStatus::InOperation;
        running.execution_approved = true;
        repository.upsert_work_item(&running).await.expect("run");

        let mut changed = pressure_recommendation(0.81, 3);
        changed.title = "Something else".to_string();
        let (queued, item) = plan_once(&repository, &changed).await;
        assert!(!queued);
        assert_eq!(item.title, running.title);
        assert!(item.execution_approved);
        assert_eq!(item.status, WorkStatus::InOperation);
    }

    /// Only failures since the latest success count towards the cap.
    #[tokio::test]
    async fn retry_cap_counts_consecutive_failures_only() {
        let repository = MemoryRepository::new();
        let (_, created) = plan_once(&repository, &pressure_recommendation(0.81, 3)).await;
        let mut failed = created;
        failed.status = WorkStatus::Failure;
        repository.upsert_work_item(&failed).await.expect("fail");
        let now = now_utc();
        record_failure(
            &repository,
            &failed,
            now - chrono::Duration::days(3),
            ExecutionStatus::Failure,
        )
        .await;
        record_failure(
            &repository,
            &failed,
            now - chrono::Duration::days(2),
            ExecutionStatus::Failure,
        )
        .await;
        record_failure(
            &repository,
            &failed,
            now - chrono::Duration::days(1),
            ExecutionStatus::Success,
        )
        .await;
        record_failure(
            &repository,
            &failed,
            now - chrono::Duration::hours(7),
            ExecutionStatus::Failure,
        )
        .await;
        // Blocked executions never reached Refiner and do not count.
        record_failure(
            &repository,
            &failed,
            now - chrono::Duration::hours(6),
            ExecutionStatus::Blocked,
        )
        .await;

        let decision = failed_item_retry_decision(
            &repository,
            &failed,
            &crate::config::PlanningConfig::default(),
        )
        .await
        .expect("decision");
        assert_eq!(
            decision,
            RetryDecision::Allowed {
                keep_approval: false
            }
        );
    }

    fn history(
        failures: usize,
        attributable: usize,
        at: chrono::DateTime<chrono::Utc>,
    ) -> FailureHistory {
        FailureHistory {
            failures,
            attributable,
            last_failure_at: Some(at),
        }
    }

    #[test]
    fn retry_backoff_grows_exponentially_and_is_capped() {
        let planning = crate::config::PlanningConfig {
            failed_item_retry_max_attempts: 10,
            failed_item_retry_backoff_seconds: 3_600,
            failed_item_retry_max_backoff_seconds: 4 * 3_600,
            ..crate::config::PlanningConfig::default()
        };
        let failed_at = now_utc();
        let until = |failures| match retry_decision(
            &history(failures, failures, failed_at),
            &planning,
            failed_at,
        ) {
            RetryDecision::CoolingDown { until, .. } => until - failed_at,
            other => panic!("expected cooldown, got {other:?}"),
        };
        assert_eq!(until(1), chrono::Duration::hours(1));
        assert_eq!(until(2), chrono::Duration::hours(2));
        assert_eq!(until(3), chrono::Duration::hours(4));
        assert_eq!(until(9), chrono::Duration::hours(4), "capped");
        assert_eq!(
            retry_decision(&history(0, 0, failed_at), &planning, failed_at),
            RetryDecision::Allowed {
                keep_approval: false
            }
        );
        assert_eq!(
            retry_decision(&history(10, 10, failed_at), &planning, failed_at),
            RetryDecision::Exhausted { failures: 10 }
        );
        assert_eq!(
            retry_decision(
                &history(1, 1, failed_at),
                &planning,
                failed_at + chrono::Duration::hours(1)
            ),
            RetryDecision::Allowed {
                keep_approval: false
            }
        );
        let disabled = crate::config::PlanningConfig {
            failed_item_retry_max_attempts: 0,
            ..planning
        };
        assert_eq!(
            retry_decision(
                &history(1, 1, failed_at),
                &disabled,
                failed_at + chrono::Duration::days(30)
            ),
            RetryDecision::Exhausted { failures: 1 }
        );
    }

    /// Failures caused outside the work never exhaust the item, but they
    /// still lengthen the backoff, and the approval is kept on reopen.
    #[test]
    fn only_failures_caused_by_the_work_exhaust_an_item() {
        let planning = crate::config::PlanningConfig {
            failed_item_retry_max_attempts: 2,
            failed_item_retry_backoff_seconds: 3_600,
            failed_item_retry_max_backoff_seconds: 64 * 3_600,
            ..crate::config::PlanningConfig::default()
        };
        let failed_at = now_utc();
        // Five outages in a row: not exhausted, backoff 2^4 hours.
        assert_eq!(
            retry_decision(&history(5, 0, failed_at), &planning, failed_at),
            RetryDecision::CoolingDown {
                until: failed_at + chrono::Duration::hours(16),
                failures: 5
            }
        );
        assert_eq!(
            retry_decision(
                &history(5, 0, failed_at),
                &planning,
                failed_at + chrono::Duration::hours(16)
            ),
            RetryDecision::Allowed {
                keep_approval: true
            }
        );
        // One work failure among them: allowed, but decided again.
        assert_eq!(
            retry_decision(
                &history(5, 1, failed_at),
                &planning,
                failed_at + chrono::Duration::hours(16)
            ),
            RetryDecision::Allowed {
                keep_approval: false
            }
        );
        assert_eq!(
            retry_decision(&history(5, 2, failed_at), &planning, failed_at),
            RetryDecision::Exhausted { failures: 2 }
        );
    }

    async fn record_failure_with_error(
        repository: &MemoryRepository,
        item: &WorkItem,
        finished_at: chrono::DateTime<chrono::Utc>,
        error: &str,
    ) {
        let mut execution = WorkExecution::new(
            item.id,
            item.target_service.clone(),
            item.delivery_stage,
            item.rollout_strategy,
        );
        execution.mark_status(ExecutionStatus::Failure);
        execution.error = Some(error.to_string());
        execution.updated_at = finished_at;
        execution.finished_at = Some(finished_at);
        repository
            .upsert_work_execution(&execution)
            .await
            .expect("execution");
    }

    fn approved_reset_resolution() -> WorkItem {
        let mut item = WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("reset-resolution:req:0123456789abcdef".to_string()),
            title: "Persist kernel traces across resets".to_string(),
            summary: "Keep the pre-failure kernel log".to_string(),
            target_service: Some("tracey".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: Vec::new(),
            rollout_strategy: None,
            status: Some(WorkStatus::Failure),
            priority: Some(100),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: vec!["reset-resolution".to_string()],
            plan: json!({"action": "resolve_reset_cause", "kind": "configuration"}),
            depends_on: Vec::new(),
            source: Some("conductor_post_reset_resolution".to_string()),
            scheduled_for: None,
        });
        item.approval_metadata = json!({
            "approved": true,
            "schedule_now": true,
            "mode": "owner_authorized_reset_resolution",
        });
        item
    }

    /// Work from outside the planner had no retry path: one Refiner outage
    /// or timeout closed it for good.  It now reopens with its approval
    /// once the backoff has passed, and stays closed after a work failure.
    #[tokio::test]
    async fn failures_caused_elsewhere_reopen_non_planner_work_with_its_approval() {
        let planning = crate::config::PlanningConfig::default();
        let repository = MemoryRepository::new();
        let item = approved_reset_resolution();
        repository.upsert_work_item(&item).await.expect("item");
        let long_ago = now_utc() - chrono::Duration::days(8);
        record_failure_with_error(&repository, &item, long_ago, "Refiner job 77 timed out").await;

        assert_eq!(
            requeue_failures_caused_elsewhere(&repository, &planning)
                .await
                .expect("requeue"),
            1
        );
        let reopened = repository
            .get_work_item(item.id)
            .await
            .expect("load")
            .expect("item");
        assert_eq!(reopened.status, WorkStatus::Planned);
        assert!(reopened.execution_approved);
        assert_eq!(
            reopened.approval_metadata["mode"],
            json!("owner_authorized_reset_resolution")
        );
        assert!(reopened.scheduled_for.is_some());

        // A recent outage waits for the backoff.
        let cooling = approved_reset_resolution();
        repository.upsert_work_item(&cooling).await.expect("item");
        record_failure_with_error(
            &repository,
            &cooling,
            now_utc() - chrono::Duration::minutes(5),
            "failed to create Refiner execution plan: status 503 Service Unavailable",
        )
        .await;
        // A work failure keeps the item closed for an operator.
        let broken = approved_reset_resolution();
        repository.upsert_work_item(&broken).await.expect("item");
        record_failure_with_error(&repository, &broken, long_ago, "verification failed").await;

        assert_eq!(
            requeue_failures_caused_elsewhere(&repository, &planning)
                .await
                .expect("requeue"),
            0
        );
        for id in [cooling.id, broken.id] {
            let item = repository
                .get_work_item(id)
                .await
                .expect("load")
                .expect("item");
            assert_eq!(item.status, WorkStatus::Failure);
        }
    }

    /// A drained queue is announced once, and so is its recovery.
    #[tokio::test]
    async fn drained_queue_is_announced_on_transition_only() {
        let planning = crate::config::PlanningConfig::default();
        let repository = MemoryRepository::new();
        let (_, created) = plan_once(&repository, &pressure_recommendation(0.81, 3)).await;
        let mut failed = created;
        failed.status = WorkStatus::Failure;
        failed.execution_approved = false;
        repository.upsert_work_item(&failed).await.expect("fail");
        for days in [3, 2] {
            record_failure_with_error(
                &repository,
                &failed,
                now_utc() - chrono::Duration::days(days),
                "verification failed",
            )
            .await;
        }

        let active = vec![pressure_recommendation(0.81, 3)];
        for _ in 0..2 {
            let queue = summarize_queue(&repository, &active, &planning)
                .await
                .expect("summary");
            assert!(queue.is_drained());
            assert_eq!(queue.exhausted, 1);
            record_queue_transition(&repository, &queue)
                .await
                .expect("transition");
        }
        let events = repository
            .list_conductor_events_by_types(&["work_queue.drained", "work_queue.flowing"], 10)
            .await
            .expect("events");
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].event_type, "work_queue.drained");

        // Without its recommendation the failed item counts as superseded.
        let queue = summarize_queue(&repository, &[], &planning)
            .await
            .expect("summary");
        assert_eq!(queue.superseded, 1);
        assert_eq!(queue.exhausted, 0);

        let mut flowing = failed.clone();
        flowing.status = WorkStatus::Scheduled;
        flowing.execution_approved = true;
        repository.upsert_work_item(&flowing).await.expect("flow");
        let queue = summarize_queue(&repository, &active, &planning)
            .await
            .expect("summary");
        assert_eq!(queue.runnable, 1);
        // Keep the two events' timestamps distinct for the newest-first read.
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        record_queue_transition(&repository, &queue)
            .await
            .expect("transition");
        let events = repository
            .list_conductor_events_by_types(&["work_queue.drained", "work_queue.flowing"], 10)
            .await
            .expect("events");
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event_type, "work_queue.flowing");
    }

    #[test]
    fn plan_scope_ignores_measurements_and_executor_keys() {
        let base = json!({"action": "reduce", "utilisation": 0.8, "headline": "x", "nested": {"n": 3, "s": "keep"}});
        let drifted = json!({"action": "reduce", "utilisation": 0.9, "headline": "y", "nested": {"n": 4, "s": "keep"}, "release_candidate": {"c": 1}});
        assert_eq!(
            recommendation_plan_scope(&base),
            recommendation_plan_scope(&drifted)
        );
        let changed = json!({"action": "reduce", "nested": {"n": 3, "s": "other"}});
        assert_ne!(
            recommendation_plan_scope(&base),
            recommendation_plan_scope(&changed)
        );
    }
}
