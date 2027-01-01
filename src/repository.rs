use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::models::{
    ConductorEvent, DiscoveryRun, FindingEvidence, FindingProvenance, FindingRecord,
    ImprovementCycle, MaintenanceObservation, RepositorySnapshot, ResearchProject,
    ServiceMetricSample, ServiceSnapshot, TraceabilityLink, WorkExecution, WorkItem,
    WorkItemListFilter, WorkItemListPage, WorkItemPatch, WorkItemVersionConflict,
};

/// Attempts of a conditional work-item write (read, merge, write) before the
/// writer gives up with [`WorkItemVersionConflict`].  Conflicts need another
/// writer committing between our read and write, so a handful is plenty.
pub const WORK_ITEM_WRITE_ATTEMPTS: usize = 8;

#[async_trait]
pub trait ConductorRepository: crate::agent_runs::AgentRunStore + Send + Sync {
    async fn list_service_snapshots(&self) -> anyhow::Result<Vec<ServiceSnapshot>>;
    async fn replace_service_snapshots(&self, services: &[ServiceSnapshot]) -> anyhow::Result<()>;
    async fn list_repository_snapshots(&self) -> anyhow::Result<Vec<RepositorySnapshot>>;
    async fn replace_repository_snapshots(
        &self,
        repositories: &[RepositorySnapshot],
    ) -> anyhow::Result<()>;
    async fn list_findings(&self) -> anyhow::Result<Vec<FindingRecord>>;
    async fn get_finding(&self, id: uuid::Uuid) -> anyhow::Result<Option<FindingRecord>>;
    async fn replace_findings(
        &self,
        findings: &[FindingRecord],
        evidence: &[FindingEvidence],
        provenance: &[FindingProvenance],
    ) -> anyhow::Result<()>;
    async fn list_finding_evidence(
        &self,
        finding_id: uuid::Uuid,
    ) -> anyhow::Result<Vec<FindingEvidence>>;
    async fn list_finding_provenance(
        &self,
        finding_id: uuid::Uuid,
    ) -> anyhow::Result<Vec<FindingProvenance>>;
    async fn upsert_traceability_link(&self, link: &TraceabilityLink) -> anyhow::Result<()>;
    async fn list_traceability_links(
        &self,
        work_item_id: Option<uuid::Uuid>,
        execution_id: Option<uuid::Uuid>,
        finding_key: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Vec<TraceabilityLink>>;

    async fn insert_discovery_run(&self, run: &DiscoveryRun) -> anyhow::Result<()>;
    async fn list_discovery_runs(&self, limit: usize) -> anyhow::Result<Vec<DiscoveryRun>>;

    async fn insert_service_metric_samples(
        &self,
        samples: &[ServiceMetricSample],
    ) -> anyhow::Result<()>;
    async fn list_service_metric_samples(
        &self,
        service_key: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Vec<ServiceMetricSample>>;

    /// Unconditional write: inserts or replaces the whole row and bumps its
    /// version.  Use it to create items, or in tests.  Code that read an item
    /// and writes it back must use [`Self::save_work_item`] instead, or it can
    /// silently undo a concurrent change.
    async fn upsert_work_item(&self, item: &WorkItem) -> anyhow::Result<()>;
    /// Conditional write: stores `item` only if the row still has
    /// `item.version`, or does not exist yet.  Returns the new stored version,
    /// or `None` when another writer changed the row first.
    async fn compare_and_swap_work_item(&self, item: &WorkItem) -> anyhow::Result<Option<i64>>;
    /// Persist a working copy without losing concurrent changes.
    ///
    /// Writes conditionally; when another writer committed first, re-reads
    /// the row, merges this copy's changes onto it three-way (see
    /// [`WorkItem::merge_concurrent_update`]) and retries.  On success `item`
    /// holds exactly what was stored, including its new version, so the
    /// caller can keep working with it.
    async fn save_work_item(&self, item: &mut WorkItem) -> anyhow::Result<()> {
        for _ in 0..WORK_ITEM_WRITE_ATTEMPTS {
            if let Some(version) = self.compare_and_swap_work_item(item).await? {
                item.version = version;
                item.capture_concurrency_base();
                return Ok(());
            }
            let fresh = self.get_work_item(item.id).await?.ok_or_else(|| {
                anyhow::anyhow!(
                    "work item {} was deleted while it was being updated",
                    item.id
                )
            })?;
            let base = item
                .concurrency_base()
                .cloned()
                .unwrap_or_else(|| fresh.clone());
            tracing::debug!(
                target: "conductor::storage",
                work_item_id = %item.id,
                expected_version = item.version,
                stored_version = fresh.version,
                "work item changed concurrently; merging"
            );
            *item = WorkItem::merge_concurrent_update(&base, &fresh, item);
        }
        Err(WorkItemVersionConflict {
            id: item.id,
            expected_version: item.version,
            actual_version: None,
        }
        .into())
    }
    async fn list_work_items(&self) -> anyhow::Result<Vec<WorkItem>>;
    async fn list_work_items_page(
        &self,
        filter: &WorkItemListFilter,
    ) -> anyhow::Result<WorkItemListPage>;
    async fn get_work_item(&self, id: uuid::Uuid) -> anyhow::Result<Option<WorkItem>>;
    /// Apply an admin patch atomically to the current row.  The patch is
    /// re-applied to a fresh read on conflict, so the admin's intent always
    /// lands on the newest state.  When `patch.expected_version` is set and
    /// does not match, fails with [`WorkItemVersionConflict`].
    async fn patch_work_item(
        &self,
        id: uuid::Uuid,
        patch: WorkItemPatch,
    ) -> anyhow::Result<Option<WorkItem>>;
    async fn find_work_item_by_dedupe_key(
        &self,
        dedupe_key: &str,
    ) -> anyhow::Result<Option<WorkItem>>;
    async fn claim_scheduled_work_items(
        &self,
        now: DateTime<Utc>,
        claimed_by: &str,
        max_concurrent_executions: usize,
        claim_ttl_seconds: u64,
    ) -> anyhow::Result<Vec<WorkItem>>;
    async fn claim_work_item_for_execution(
        &self,
        id: uuid::Uuid,
        now: DateTime<Utc>,
        claimed_by: &str,
        claim_ttl_seconds: u64,
        force_schedule: bool,
        max_concurrent_executions: usize,
    ) -> anyhow::Result<Option<WorkItem>>;
    async fn release_work_item_claim(
        &self,
        id: uuid::Uuid,
        claim_token: uuid::Uuid,
    ) -> anyhow::Result<bool>;

    async fn upsert_work_execution(&self, execution: &WorkExecution) -> anyhow::Result<()>;
    async fn list_work_executions(&self, limit: usize) -> anyhow::Result<Vec<WorkExecution>>;
    async fn list_active_work_executions(&self) -> anyhow::Result<Vec<WorkExecution>>;
    async fn list_work_executions_for_item(
        &self,
        work_item_id: uuid::Uuid,
        limit: usize,
    ) -> anyhow::Result<Vec<WorkExecution>>;
    /// Every execution dispatched to this Refiner build (see
    /// [`crate::breaker::refiner_version`]), without its request, latest and
    /// verification payloads: they are large, and the breaker reads this
    /// list in every cycle.
    async fn list_refiner_version_trials(
        &self,
        refiner_version: &str,
    ) -> anyhow::Result<Vec<WorkExecution>>;

    async fn insert_improvement_cycle(&self, cycle: &ImprovementCycle) -> anyhow::Result<()>;
    async fn list_improvement_cycles(&self, limit: usize) -> anyhow::Result<Vec<ImprovementCycle>>;
    async fn count_improvement_cycles(&self) -> anyhow::Result<usize>;
    async fn insert_conductor_event(&self, event: &ConductorEvent) -> anyhow::Result<()>;
    async fn list_conductor_events(&self, limit: usize) -> anyhow::Result<Vec<ConductorEvent>>;
    /// Newest events of the given types only. Safety loops use this so that
    /// unrelated high-volume events cannot push their own audit history out
    /// of the query window.
    async fn list_conductor_events_by_types(
        &self,
        event_types: &[&str],
        limit: usize,
    ) -> anyhow::Result<Vec<ConductorEvent>>;
    async fn upsert_maintenance_observation(
        &self,
        observation: &MaintenanceObservation,
    ) -> anyhow::Result<()>;
    async fn list_maintenance_observations(&self) -> anyhow::Result<Vec<MaintenanceObservation>>;

    async fn upsert_research_project(&self, project: &ResearchProject) -> anyhow::Result<()>;
    async fn list_research_projects(&self) -> anyhow::Result<Vec<ResearchProject>>;
    async fn get_research_project(&self, id: uuid::Uuid)
    -> anyhow::Result<Option<ResearchProject>>;
    async fn get_research_project_by_slug(
        &self,
        slug: &str,
    ) -> anyhow::Result<Option<ResearchProject>>;

    /// The execution that followed a Refiner job, if Conductor dispatched it.
    async fn find_work_execution_by_refiner_job(
        &self,
        refiner_job_id: &str,
    ) -> anyhow::Result<Option<WorkExecution>>;

    /// Store a challenge.  A retry with the same id and body is a
    /// duplicate; the same id with a different body is a conflict.
    async fn insert_challenge(
        &self,
        challenge: &crate::challenges::Challenge,
    ) -> anyhow::Result<crate::challenges::ChallengeInsert>;
    async fn get_challenge(
        &self,
        id: uuid::Uuid,
    ) -> anyhow::Result<Option<crate::challenges::Challenge>>;
    /// Newest first.
    async fn list_challenges(
        &self,
        filter: &crate::challenges::ChallengeFilter,
    ) -> anyhow::Result<Vec<crate::challenges::Challenge>>;
    /// Record an outcome.  Write-once unless `update.overwrite` is set.
    async fn record_challenge_outcome(
        &self,
        id: uuid::Uuid,
        update: &crate::challenges::OutcomeUpdate,
        recorded_by: &str,
    ) -> anyhow::Result<crate::challenges::OutcomeWrite>;
    async fn insert_challenger_score(
        &self,
        record: &crate::challenge_analysis::ScoreRecord,
    ) -> anyhow::Result<()>;
    async fn latest_challenger_score(
        &self,
        challenger_id: &str,
    ) -> anyhow::Result<Option<crate::challenge_analysis::ScoreRecord>>;
    async fn insert_parameter_fit(
        &self,
        fit: &crate::challenge_analysis::ParameterFit,
    ) -> anyhow::Result<()>;
    /// Newest first.
    async fn list_parameter_fits(
        &self,
        parameter: &str,
        limit: usize,
    ) -> anyhow::Result<Vec<crate::challenge_analysis::ParameterFit>>;

    /// Remove bounded operational history while retaining recent evidence.
    /// Non-persistent implementations may use the default no-op.
    async fn prune_history(&self, _before: DateTime<Utc>) -> anyhow::Result<()> {
        Ok(())
    }
}
