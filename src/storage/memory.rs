use std::collections::HashMap;

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

use crate::{
    models::{
        ConductorEvent, DiscoveryRun, FindingEvidence, FindingProvenance, FindingRecord,
        ImprovementCycle, MaintenanceObservation, RepositorySnapshot, ResearchProject,
        ServiceMetricSample, ServiceSnapshot, TraceabilityLink, WorkExecution, WorkItem,
        WorkItemListFilter, WorkItemListPage, WorkItemPatch, WorkItemVersionConflict,
        compact_work_item_notes,
    },
    repository::ConductorRepository,
};

/// Record a stored change: bump the row version and refresh the snapshot
/// that reads hand out as their concurrency base.
fn stamp_stored_work_item(item: &mut WorkItem, version: i64) {
    // Same bound the Postgres store applies on write.
    item.notes = compact_work_item_notes(&item.notes);
    item.version = version;
    item.capture_concurrency_base();
}

#[derive(Default)]
pub struct MemoryRepository {
    services: RwLock<Vec<ServiceSnapshot>>,
    repositories: RwLock<Vec<RepositorySnapshot>>,
    findings: RwLock<HashMap<Uuid, FindingRecord>>,
    finding_evidence: RwLock<Vec<FindingEvidence>>,
    finding_provenance: RwLock<Vec<FindingProvenance>>,
    traceability_links: RwLock<HashMap<String, TraceabilityLink>>,
    discoveries: RwLock<Vec<DiscoveryRun>>,
    metric_samples: RwLock<Vec<ServiceMetricSample>>,
    work_items: RwLock<HashMap<Uuid, WorkItem>>,
    executions: RwLock<HashMap<Uuid, WorkExecution>>,
    cycles: RwLock<Vec<ImprovementCycle>>,
    events: RwLock<Vec<ConductorEvent>>,
    maintenance_observations: RwLock<HashMap<String, MaintenanceObservation>>,
    research_projects: RwLock<HashMap<Uuid, ResearchProject>>,
    pub(super) challenges: RwLock<HashMap<Uuid, crate::challenges::Challenge>>,
    pub(super) agent_runs: RwLock<super::agent_runs_memory::AgentRuns>,
    challenger_scores: RwLock<Vec<crate::challenge_analysis::ScoreRecord>>,
    parameter_fits: RwLock<Vec<crate::challenge_analysis::ParameterFit>>,
    claim_guard: Mutex<()>,
}

impl MemoryRepository {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ConductorRepository for MemoryRepository {
    async fn list_service_snapshots(&self) -> Result<Vec<ServiceSnapshot>> {
        let mut services = self.services.read().await.clone();
        services.sort_by(|left, right| left.service_key.cmp(&right.service_key));
        Ok(services)
    }

    async fn replace_service_snapshots(&self, services: &[ServiceSnapshot]) -> Result<()> {
        *self.services.write().await = services.to_vec();
        Ok(())
    }

    async fn list_repository_snapshots(&self) -> Result<Vec<RepositorySnapshot>> {
        let mut repositories = self.repositories.read().await.clone();
        repositories.sort_by(|left, right| left.repo_key.cmp(&right.repo_key));
        Ok(repositories)
    }

    async fn replace_repository_snapshots(
        &self,
        repositories: &[RepositorySnapshot],
    ) -> Result<()> {
        *self.repositories.write().await = repositories.to_vec();
        Ok(())
    }

    async fn list_findings(&self) -> Result<Vec<FindingRecord>> {
        let mut findings: Vec<_> = self.findings.read().await.values().cloned().collect();
        findings.sort_by(|left, right| {
            right
                .last_seen_at
                .cmp(&left.last_seen_at)
                .then_with(|| left.finding_key.cmp(&right.finding_key))
        });
        Ok(findings)
    }

    async fn get_finding(&self, id: Uuid) -> Result<Option<FindingRecord>> {
        Ok(self.findings.read().await.get(&id).cloned())
    }

    async fn replace_findings(
        &self,
        findings: &[FindingRecord],
        evidence: &[FindingEvidence],
        provenance: &[FindingProvenance],
    ) -> Result<()> {
        let mut finding_guard = self.findings.write().await;
        finding_guard.clear();
        for finding in findings {
            finding_guard.insert(finding.id, finding.clone());
        }
        *self.finding_evidence.write().await = evidence.to_vec();
        *self.finding_provenance.write().await = provenance.to_vec();
        Ok(())
    }

    async fn list_finding_evidence(&self, finding_id: Uuid) -> Result<Vec<FindingEvidence>> {
        let mut evidence: Vec<_> = self
            .finding_evidence
            .read()
            .await
            .iter()
            .filter(|item| item.finding_id == finding_id)
            .cloned()
            .collect();
        evidence.sort_by(|left, right| left.summary.cmp(&right.summary));
        Ok(evidence)
    }

    async fn list_finding_provenance(&self, finding_id: Uuid) -> Result<Vec<FindingProvenance>> {
        let mut provenance: Vec<_> = self
            .finding_provenance
            .read()
            .await
            .iter()
            .filter(|item| item.finding_id == finding_id)
            .cloned()
            .collect();
        provenance.sort_by(|left, right| left.recorded_at.cmp(&right.recorded_at));
        Ok(provenance)
    }

    async fn upsert_traceability_link(&self, link: &TraceabilityLink) -> Result<()> {
        let mut guard = self.traceability_links.write().await;
        if let Some(existing) = guard.get_mut(&link.link_key) {
            let created_at = existing.created_at;
            let id = existing.id;
            *existing = link.clone();
            existing.created_at = created_at;
            existing.id = id;
            return Ok(());
        }
        guard.insert(link.link_key.clone(), link.clone());
        Ok(())
    }

    async fn list_traceability_links(
        &self,
        work_item_id: Option<Uuid>,
        execution_id: Option<Uuid>,
        finding_key: Option<&str>,
        limit: usize,
    ) -> Result<Vec<TraceabilityLink>> {
        let finding_key = finding_key.map(str::trim).filter(|value| !value.is_empty());
        let mut links: Vec<_> = self
            .traceability_links
            .read()
            .await
            .values()
            .filter(|link| work_item_id.is_none_or(|value| link.work_item_id == Some(value)))
            .filter(|link| execution_id.is_none_or(|value| link.execution_id == Some(value)))
            .filter(|link| {
                finding_key.is_none_or(|value| link.finding_key.as_deref() == Some(value))
            })
            .cloned()
            .collect();
        links.sort_by(|left, right| {
            right
                .updated_at
                .cmp(&left.updated_at)
                .then_with(|| left.link_key.cmp(&right.link_key))
        });
        links.truncate(limit);
        Ok(links)
    }

    async fn insert_discovery_run(&self, run: &DiscoveryRun) -> Result<()> {
        self.discoveries.write().await.push(run.clone());
        Ok(())
    }

    async fn list_discovery_runs(&self, limit: usize) -> Result<Vec<DiscoveryRun>> {
        let mut runs = self.discoveries.read().await.clone();
        runs.sort_by(|left, right| right.finished_at.cmp(&left.finished_at));
        runs.truncate(limit);
        Ok(runs)
    }

    async fn insert_service_metric_samples(&self, samples: &[ServiceMetricSample]) -> Result<()> {
        let mut guard = self.metric_samples.write().await;
        guard.extend(samples.iter().cloned());
        guard.sort_by(|left, right| right.sampled_at.cmp(&left.sampled_at));
        Ok(())
    }

    async fn list_service_metric_samples(
        &self,
        service_key: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ServiceMetricSample>> {
        let trimmed = service_key.map(str::trim).filter(|value| !value.is_empty());
        let mut samples: Vec<_> = self
            .metric_samples
            .read()
            .await
            .iter()
            .filter(|sample| trimmed.is_none_or(|expected| sample.service_key == expected))
            .cloned()
            .collect();
        samples.sort_by(|left, right| right.sampled_at.cmp(&left.sampled_at));
        samples.truncate(limit);
        Ok(samples)
    }

    async fn upsert_work_item(&self, item: &WorkItem) -> Result<()> {
        let mut guard = self.work_items.write().await;
        let version = guard
            .get(&item.id)
            .map_or(item.version, |existing| existing.version)
            + 1;
        let mut stored = item.clone();
        stamp_stored_work_item(&mut stored, version);
        guard.insert(item.id, stored);
        Ok(())
    }

    async fn compare_and_swap_work_item(&self, item: &WorkItem) -> Result<Option<i64>> {
        let mut guard = self.work_items.write().await;
        if let Some(existing) = guard.get(&item.id)
            && existing.version != item.version
        {
            return Ok(None);
        }
        let version = item.version + 1;
        let mut stored = item.clone();
        stamp_stored_work_item(&mut stored, version);
        guard.insert(item.id, stored);
        Ok(Some(version))
    }

    async fn list_work_items(&self) -> Result<Vec<WorkItem>> {
        let mut items: Vec<_> = self.work_items.read().await.values().cloned().collect();
        items.sort_by(|left, right| {
            right
                .priority
                .cmp(&left.priority)
                .then_with(|| right.updated_at.cmp(&left.updated_at))
        });
        Ok(items)
    }

    async fn list_work_items_page(&self, filter: &WorkItemListFilter) -> Result<WorkItemListPage> {
        let items = self.list_work_items().await?;
        let search = filter.search.as_deref().map(str::to_lowercase);
        let matching: Vec<_> = items
            .into_iter()
            .filter(|item| filter.status.is_none_or(|status| item.status == status))
            .filter(|item| {
                filter
                    .target_service
                    .as_deref()
                    .is_none_or(|service| item.target_service.as_deref() == Some(service))
            })
            .filter(|item| {
                search.as_deref().is_none_or(|needle| {
                    item.title.to_lowercase().contains(needle)
                        || item.summary.to_lowercase().contains(needle)
                })
            })
            .collect();
        let total = matching.len();
        let page = matching
            .into_iter()
            .skip(filter.offset)
            .take(filter.limit)
            .collect();
        Ok(WorkItemListPage { items: page, total })
    }

    async fn get_work_item(&self, id: Uuid) -> Result<Option<WorkItem>> {
        Ok(self.work_items.read().await.get(&id).cloned())
    }

    async fn patch_work_item(&self, id: Uuid, patch: WorkItemPatch) -> Result<Option<WorkItem>> {
        let mut guard = self.work_items.write().await;
        if let Some(item) = guard.get_mut(&id) {
            if let Some(expected_version) = patch.expected_version
                && expected_version != item.version
            {
                return Err(WorkItemVersionConflict {
                    id,
                    expected_version,
                    actual_version: Some(item.version),
                }
                .into());
            }
            item.apply_patch(patch);
            let version = item.version + 1;
            stamp_stored_work_item(item, version);
            return Ok(Some(item.clone()));
        }
        Ok(None)
    }

    async fn find_work_item_by_dedupe_key(&self, dedupe_key: &str) -> Result<Option<WorkItem>> {
        let trimmed = dedupe_key.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let items = self.work_items.read().await;
        Ok(items
            .values()
            .find(|item| item.dedupe_key.as_deref() == Some(trimmed))
            .cloned())
    }

    async fn claim_scheduled_work_items(
        &self,
        now: DateTime<Utc>,
        claimed_by: &str,
        max_concurrent_executions: usize,
        claim_ttl_seconds: u64,
    ) -> Result<Vec<WorkItem>> {
        if max_concurrent_executions == 0 {
            return Ok(Vec::new());
        }

        let _guard = self.claim_guard.lock().await;
        let active = self
            .executions
            .read()
            .await
            .values()
            .filter(|execution| !execution.status.is_terminal())
            .count();
        if active >= max_concurrent_executions {
            return Ok(Vec::new());
        }

        let available_slots = max_concurrent_executions - active;
        let expires_at = now + ChronoDuration::seconds(claim_ttl_seconds as i64);
        let mut items: Vec<_> = self.work_items.read().await.values().cloned().collect();
        items.sort_by(|left, right| {
            left.scheduled_for
                .unwrap_or(left.created_at)
                .cmp(&right.scheduled_for.unwrap_or(right.created_at))
                .then_with(|| right.priority.cmp(&left.priority))
        });

        let mut claimed_ids = Vec::new();
        for item in items {
            if claimed_ids.len() >= available_slots {
                break;
            }
            if !item.execution_approved
                || !matches!(item.status, crate::models::WorkStatus::Scheduled)
            {
                continue;
            }
            if item
                .scheduled_for
                .is_some_and(|scheduled_for| scheduled_for > now)
            {
                continue;
            }
            if item
                .claim_expires_at
                .is_some_and(|claim_expires_at| claim_expires_at > now)
            {
                continue;
            }
            claimed_ids.push(item.id);
        }

        if claimed_ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut guard = self.work_items.write().await;
        let mut claimed = Vec::new();
        for id in claimed_ids {
            if let Some(item) = guard.get_mut(&id) {
                item.claimed_by = Some(claimed_by.to_string());
                item.claim_expires_at = Some(expires_at);
                item.claim_token = Some(Uuid::new_v4());
                item.updated_at = now;
                let version = item.version + 1;
                stamp_stored_work_item(item, version);
                claimed.push(item.clone());
            }
        }
        Ok(claimed)
    }

    async fn claim_work_item_for_execution(
        &self,
        id: Uuid,
        now: DateTime<Utc>,
        claimed_by: &str,
        claim_ttl_seconds: u64,
        force_schedule: bool,
        max_concurrent_executions: usize,
    ) -> Result<Option<WorkItem>> {
        let _guard = self.claim_guard.lock().await;
        let active = self
            .executions
            .read()
            .await
            .values()
            .filter(|execution| !execution.status.is_terminal())
            .count();
        if active >= max_concurrent_executions {
            return Ok(None);
        }

        let mut guard = self.work_items.write().await;
        let Some(item) = guard.get_mut(&id) else {
            return Ok(None);
        };
        if !force_schedule && !matches!(item.status, crate::models::WorkStatus::Scheduled) {
            return Ok(None);
        }
        if force_schedule && !matches!(item.status, crate::models::WorkStatus::Scheduled) {
            item.status = crate::models::WorkStatus::Scheduled;
            let version = item.version + 1;
            stamp_stored_work_item(item, version);
        }
        if item
            .claim_expires_at
            .is_some_and(|claim_expires_at| claim_expires_at > now)
        {
            return Ok(None);
        }
        item.claimed_by = Some(claimed_by.to_string());
        item.claim_expires_at = Some(now + ChronoDuration::seconds(claim_ttl_seconds as i64));
        item.claim_token = Some(Uuid::new_v4());
        item.updated_at = now;
        let version = item.version + 1;
        stamp_stored_work_item(item, version);
        Ok(Some(item.clone()))
    }

    async fn release_work_item_claim(&self, id: Uuid, claim_token: Uuid) -> Result<bool> {
        let mut guard = self.work_items.write().await;
        let Some(item) = guard.get_mut(&id) else {
            return Ok(false);
        };
        if item.claim_token != Some(claim_token) {
            return Ok(false);
        }
        item.clear_claim();
        let version = item.version + 1;
        stamp_stored_work_item(item, version);
        Ok(true)
    }

    async fn upsert_work_execution(&self, execution: &WorkExecution) -> Result<()> {
        self.executions
            .write()
            .await
            .insert(execution.id, execution.clone());
        Ok(())
    }

    async fn list_work_executions(&self, limit: usize) -> Result<Vec<WorkExecution>> {
        let mut items: Vec<_> = self.executions.read().await.values().cloned().collect();
        items.sort_by(|left, right| right.updated_at.cmp(&left.updated_at));
        items.truncate(limit);
        Ok(items)
    }

    async fn list_active_work_executions(&self) -> Result<Vec<WorkExecution>> {
        let items: Vec<_> = self
            .executions
            .read()
            .await
            .values()
            .filter(|execution| !execution.status.is_terminal())
            .cloned()
            .collect();
        Ok(items)
    }

    async fn list_work_executions_for_item(
        &self,
        work_item_id: Uuid,
        limit: usize,
    ) -> Result<Vec<WorkExecution>> {
        let mut items: Vec<_> = self
            .executions
            .read()
            .await
            .values()
            .filter(|execution| execution.work_item_id == work_item_id)
            .cloned()
            .collect();
        items.sort_by(|left, right| right.updated_at.cmp(&left.updated_at));
        items.truncate(limit);
        Ok(items)
    }

    async fn list_refiner_version_trials(
        &self,
        refiner_version: &str,
    ) -> Result<Vec<WorkExecution>> {
        let executions = self.executions.read().await;
        Ok(executions
            .values()
            .filter(|execution| {
                crate::breaker::dispatched_refiner_version(execution) == Some(refiner_version)
            })
            .map(|execution| WorkExecution {
                request_payload: serde_json::json!({}),
                latest_payload: serde_json::json!({}),
                verification: serde_json::json!({}),
                ..execution.clone()
            })
            .collect())
    }

    async fn find_work_execution_by_refiner_job(
        &self,
        refiner_job_id: &str,
    ) -> Result<Option<WorkExecution>> {
        Ok(self
            .executions
            .read()
            .await
            .values()
            .filter(|execution| execution.refiner_job_id.as_deref() == Some(refiner_job_id))
            .max_by_key(|execution| execution.updated_at)
            .cloned())
    }

    async fn insert_challenge(
        &self,
        challenge: &crate::challenges::Challenge,
    ) -> Result<crate::challenges::ChallengeInsert> {
        use crate::challenges::ChallengeInsert;
        let mut challenges = self.challenges.write().await;
        Ok(match challenges.get(&challenge.id) {
            Some(existing) if existing.body_sha256 == challenge.body_sha256 => {
                ChallengeInsert::Duplicate(existing.clone())
            }
            Some(existing) => ChallengeInsert::Conflict(existing.clone()),
            None => {
                challenges.insert(challenge.id, challenge.clone());
                ChallengeInsert::Inserted(challenge.clone())
            }
        })
    }

    async fn get_challenge(&self, id: Uuid) -> Result<Option<crate::challenges::Challenge>> {
        Ok(self.challenges.read().await.get(&id).cloned())
    }

    async fn list_challenges(
        &self,
        filter: &crate::challenges::ChallengeFilter,
    ) -> Result<Vec<crate::challenges::Challenge>> {
        let mut challenges = self
            .challenges
            .read()
            .await
            .values()
            .filter(|challenge| filter.matches(challenge))
            .cloned()
            .collect::<Vec<_>>();
        challenges.sort_by(|left, right| {
            right
                .created_at
                .cmp(&left.created_at)
                .then(right.id.cmp(&left.id))
        });
        challenges.truncate(filter.limit());
        Ok(challenges)
    }

    async fn record_challenge_outcome(
        &self,
        id: Uuid,
        update: &crate::challenges::OutcomeUpdate,
        recorded_by: &str,
    ) -> Result<crate::challenges::OutcomeWrite> {
        use crate::challenges::OutcomeWrite;
        let mut challenges = self.challenges.write().await;
        let Some(challenge) = challenges.get_mut(&id) else {
            return Ok(OutcomeWrite::NotFound);
        };
        if challenge.outcome.is_some() && !update.overwrite {
            return Ok(OutcomeWrite::AlreadySet(challenge.clone()));
        }
        crate::challenges::apply_outcome(challenge, update, recorded_by);
        Ok(OutcomeWrite::Written(challenge.clone()))
    }

    async fn insert_challenger_score(
        &self,
        record: &crate::challenge_analysis::ScoreRecord,
    ) -> Result<()> {
        self.challenger_scores.write().await.push(record.clone());
        Ok(())
    }

    async fn latest_challenger_score(
        &self,
        challenger_id: &str,
    ) -> Result<Option<crate::challenge_analysis::ScoreRecord>> {
        Ok(self
            .challenger_scores
            .read()
            .await
            .iter()
            .filter(|record| record.challenger_id == challenger_id)
            .max_by_key(|record| record.computed_at)
            .cloned())
    }

    async fn insert_parameter_fit(
        &self,
        fit: &crate::challenge_analysis::ParameterFit,
    ) -> Result<()> {
        self.parameter_fits.write().await.push(fit.clone());
        Ok(())
    }

    async fn list_parameter_fits(
        &self,
        parameter: &str,
        limit: usize,
    ) -> Result<Vec<crate::challenge_analysis::ParameterFit>> {
        let mut fits = self
            .parameter_fits
            .read()
            .await
            .iter()
            .filter(|fit| fit.parameter == parameter)
            .cloned()
            .collect::<Vec<_>>();
        // Newest first; rows written in the same run keep insertion order
        // reversed.
        fits.reverse();
        fits.sort_by(|left, right| right.fitted_at.cmp(&left.fitted_at));
        fits.truncate(limit);
        Ok(fits)
    }

    async fn insert_improvement_cycle(&self, cycle: &ImprovementCycle) -> Result<()> {
        self.cycles.write().await.push(cycle.clone());
        Ok(())
    }

    async fn list_improvement_cycles(&self, limit: usize) -> Result<Vec<ImprovementCycle>> {
        let mut cycles = self.cycles.read().await.clone();
        cycles.sort_by(|left, right| right.finished_at.cmp(&left.finished_at));
        cycles.truncate(limit);
        Ok(cycles)
    }

    async fn count_improvement_cycles(&self) -> Result<usize> {
        Ok(self.cycles.read().await.len())
    }

    async fn insert_conductor_event(&self, event: &ConductorEvent) -> Result<()> {
        let mut guard = self.events.write().await;
        guard.push(event.clone());
        guard.sort_by(|left, right| right.created_at.cmp(&left.created_at));
        Ok(())
    }

    async fn list_conductor_events(&self, limit: usize) -> Result<Vec<ConductorEvent>> {
        let mut events = self.events.read().await.clone();
        events.sort_by(|left, right| right.created_at.cmp(&left.created_at));
        events.truncate(limit);
        Ok(events)
    }

    async fn list_conductor_events_by_types(
        &self,
        event_types: &[&str],
        limit: usize,
    ) -> Result<Vec<ConductorEvent>> {
        let mut events = self
            .events
            .read()
            .await
            .iter()
            .filter(|event| event_types.contains(&event.event_type.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        events.sort_by(|left, right| right.created_at.cmp(&left.created_at));
        events.truncate(limit);
        Ok(events)
    }

    async fn upsert_maintenance_observation(
        &self,
        observation: &MaintenanceObservation,
    ) -> Result<()> {
        self.maintenance_observations
            .write()
            .await
            .insert(observation.chassis_id.clone(), observation.clone());
        Ok(())
    }

    async fn list_maintenance_observations(&self) -> Result<Vec<MaintenanceObservation>> {
        let mut observations = self
            .maintenance_observations
            .read()
            .await
            .values()
            .cloned()
            .collect::<Vec<_>>();
        observations.sort_by(|left, right| left.chassis_id.cmp(&right.chassis_id));
        Ok(observations)
    }

    async fn upsert_research_project(&self, project: &ResearchProject) -> Result<()> {
        self.research_projects
            .write()
            .await
            .insert(project.id, project.clone());
        Ok(())
    }

    async fn list_research_projects(&self) -> Result<Vec<ResearchProject>> {
        let mut projects: Vec<_> = self
            .research_projects
            .read()
            .await
            .values()
            .cloned()
            .collect();
        projects.sort_by(|left, right| {
            right
                .updated_at
                .cmp(&left.updated_at)
                .then_with(|| left.slug.cmp(&right.slug))
        });
        Ok(projects)
    }

    async fn get_research_project(&self, id: Uuid) -> Result<Option<ResearchProject>> {
        Ok(self.research_projects.read().await.get(&id).cloned())
    }

    async fn get_research_project_by_slug(&self, slug: &str) -> Result<Option<ResearchProject>> {
        Ok(self
            .research_projects
            .read()
            .await
            .values()
            .find(|project| project.slug == slug)
            .cloned())
    }
}

#[cfg(test)]
mod tests {
    //! Optimistic-concurrency behaviour of the work-item store
    //! (CONDUCTOR-G05).  The Postgres repository implements the same
    //! contract; `postgres.rs` has the matching database-backed test.
    use super::*;
    use crate::models::{DeliveryStage, NewWorkItem, WorkStatus};
    use serde_json::json;

    fn new_item() -> WorkItem {
        WorkItem::from_new(NewWorkItem {
            dedupe_key: Some("concurrency:item".to_string()),
            title: "Concurrency fixture".to_string(),
            summary: "Fixture".to_string(),
            target_service: Some("gail".to_string()),
            delivery_stage: Some(DeliveryStage::Development),
            validated_stages: Vec::new(),
            rollout_strategy: None,
            status: Some(WorkStatus::Scheduled),
            priority: Some(50),
            progress_pct: Some(0),
            admin_override: false,
            execution_approved: true,
            verification_required: Some(true),
            tags: Vec::new(),
            plan: json!({"action": "fixture"}),
            depends_on: Vec::new(),
            source: Some("test".to_string()),
            scheduled_for: None,
        })
    }

    #[tokio::test]
    async fn every_write_bumps_the_version() {
        let repository = MemoryRepository::new();
        let item = new_item();
        repository.upsert_work_item(&item).await.expect("insert");
        let stored = repository.get_work_item(item.id).await.unwrap().unwrap();
        assert_eq!(stored.version, 1);

        let patched = repository
            .patch_work_item(
                item.id,
                WorkItemPatch {
                    priority: Some(60),
                    ..WorkItemPatch::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(patched.version, 2);

        let claimed = repository
            .claim_work_item_for_execution(item.id, crate::models::now_utc(), "test", 60, false, 1)
            .await
            .unwrap()
            .expect("claim");
        assert_eq!(claimed.version, 3);
        assert!(
            repository
                .release_work_item_claim(item.id, claimed.claim_token.unwrap())
                .await
                .unwrap()
        );
        let released = repository.get_work_item(item.id).await.unwrap().unwrap();
        assert_eq!(released.version, 4);
    }

    #[tokio::test]
    async fn compare_and_swap_refuses_a_stale_copy() {
        let repository = MemoryRepository::new();
        let item = new_item();
        repository.upsert_work_item(&item).await.expect("insert");
        let stale = repository.get_work_item(item.id).await.unwrap().unwrap();
        repository
            .patch_work_item(
                item.id,
                WorkItemPatch {
                    status: Some(WorkStatus::OnHold),
                    ..WorkItemPatch::default()
                },
            )
            .await
            .unwrap();

        let mut overwrite = stale.clone();
        overwrite.status = WorkStatus::Success;
        assert_eq!(
            repository
                .compare_and_swap_work_item(&overwrite)
                .await
                .unwrap(),
            None
        );
        let stored = repository.get_work_item(item.id).await.unwrap().unwrap();
        assert_eq!(stored.status, WorkStatus::OnHold);
    }

    /// The lost-update bug: a long-running writer saved its stale copy over
    /// an admin hold.  save_work_item merges instead, keeping the hold and
    /// the writer's own progress.
    #[tokio::test]
    async fn save_merges_a_stale_copy_without_undoing_an_admin_hold() {
        let repository = MemoryRepository::new();
        let item = new_item();
        repository.upsert_work_item(&item).await.expect("insert");
        let mut executor_copy = repository.get_work_item(item.id).await.unwrap().unwrap();
        executor_copy.status = WorkStatus::InOperation;
        repository
            .save_work_item(&mut executor_copy)
            .await
            .expect("start");

        // Admin hold lands while the executor keeps working on its copy.
        repository
            .patch_work_item(
                item.id,
                WorkItemPatch {
                    status: Some(WorkStatus::OnHold),
                    execution_approved: Some(false),
                    note: Some("admin hold".to_string()),
                    ..WorkItemPatch::default()
                },
            )
            .await
            .unwrap();

        executor_copy.status = WorkStatus::Success;
        executor_copy.execution_approved = true;
        executor_copy.progress_pct = 100;
        executor_copy.notes.push("executor finished".to_string());
        repository
            .save_work_item(&mut executor_copy)
            .await
            .expect("merged save");

        let stored = repository.get_work_item(item.id).await.unwrap().unwrap();
        assert_eq!(stored.status, WorkStatus::OnHold, "admin hold kept");
        assert!(!stored.execution_approved, "de-approval kept");
        assert_eq!(stored.progress_pct, 100, "executor evidence kept");
        assert!(stored.notes.iter().any(|note| note.ends_with("admin hold")));
        assert!(stored.notes.iter().any(|note| note == "executor finished"));
        assert_eq!(executor_copy.version, stored.version);
        assert_eq!(executor_copy.status, WorkStatus::OnHold);
    }

    #[tokio::test]
    async fn patch_with_a_stale_expected_version_is_refused() {
        let repository = MemoryRepository::new();
        let item = new_item();
        repository.upsert_work_item(&item).await.expect("insert");
        let error = repository
            .patch_work_item(
                item.id,
                WorkItemPatch {
                    execution_approved: Some(true),
                    expected_version: Some(0),
                    ..WorkItemPatch::default()
                },
            )
            .await
            .expect_err("stale version");
        let conflict = error
            .downcast_ref::<WorkItemVersionConflict>()
            .expect("typed conflict");
        assert_eq!(conflict.actual_version, Some(1));

        let patched = repository
            .patch_work_item(
                item.id,
                WorkItemPatch {
                    priority: Some(70),
                    expected_version: Some(1),
                    ..WorkItemPatch::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(patched.priority, 70);
    }
}
