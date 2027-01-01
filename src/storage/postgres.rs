use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::Value;
use sqlx::{
    Pool, Postgres, Row,
    migrate::Migrator,
    postgres::{PgPoolOptions, PgRow},
    types::Json,
};
use uuid::Uuid;

use crate::{
    config::DatabaseConfig,
    models::{
        ConductorEvent, DeliveryStage, DiscoveryRun, ExecutionStatus, FindingEvidence,
        FindingProvenance, FindingRecord, FindingSeverity, FindingStatus, ImprovementCycle,
        MaintenanceObservation, RepositorySnapshot, ResearchProject, RolloutStrategy, RunStatus,
        ServiceHealth, ServiceMetricSample, ServiceSnapshot, TraceabilityLink, WorkExecution,
        WorkItem, WorkItemListFilter, WorkItemListPage, WorkItemPatch, WorkItemVersionConflict,
        WorkStatus, compact_work_item_notes,
    },
    repository::{ConductorRepository, WORK_ITEM_WRITE_ATTEMPTS},
};

pub struct PostgresRepository {
    pub(super) pool: Pool<Postgres>,
}

const EXECUTION_CLAIM_LOCK_KEY: i64 = 4_620_260_001;

impl PostgresRepository {
    pub async fn connect(config: &DatabaseConfig) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(config.max_connections)
            .connect(&config.url)
            .await
            .with_context(|| "failed to connect to postgres")?;

        if config.run_migrations {
            let mut migrator = Migrator::new(migrations_path().as_path()).await?;
            // A database migrated by a newer release stays usable by this
            // one, so rolling back is an image change, not a schema edit.
            // That holds while each migration keeps the previous release
            // working (0018 only adds tables), which migration review must
            // check; scripts/check-migrations.sh checks version order.
            migrator.set_ignore_missing(true);
            migrator
                .run(&pool)
                .await
                .with_context(|| "failed to run migrations")?;
        }

        Ok(Self { pool })
    }
}

fn migrations_path() -> std::path::PathBuf {
    let cwd_path = std::path::PathBuf::from("migrations");
    if cwd_path.exists() {
        return cwd_path;
    }

    if let Ok(executable) = std::env::current_exe() {
        if let Some(parent) = executable.parent() {
            let sibling = parent.join("migrations");
            if sibling.exists() {
                return sibling;
            }
        }
    }

    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations")
}

#[async_trait]
impl ConductorRepository for PostgresRepository {
    async fn list_service_snapshots(&self) -> Result<Vec<ServiceSnapshot>> {
        let rows = sqlx::query("SELECT * FROM service_snapshots ORDER BY service_key")
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(map_service_snapshot).collect()
    }

    async fn replace_service_snapshots(&self, services: &[ServiceSnapshot]) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM service_snapshots")
            .execute(&mut *tx)
            .await?;

        for service in services {
            sqlx::query(
                r#"
                INSERT INTO service_snapshots (
                    service_key, display_name, kind, role_name, playbooks, host_targets, hosts, namespace,
                    service_name, deployment_environment, internal_url, public_url, repo_path, repo_url, repo_branch,
                    health, capabilities, dependencies, storage_paths, raw_defaults, probe,
                    discovered_at, updated_at
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7, $8,
                    $9, $10, $11, $12, $13, $14, $15,
                    $16, $17, $18, $19, $20, $21,
                    $22, $23
                )
                "#,
            )
            .bind(&service.service_key)
            .bind(&service.display_name)
            .bind(&service.kind)
            .bind(&service.role_name)
            .bind(Json(service.playbooks.clone()))
            .bind(Json(service.host_targets.clone()))
            .bind(Json(service.hosts.clone()))
            .bind(&service.namespace)
            .bind(&service.service_name)
            .bind(service.deployment_environment.map(|stage| stage.as_str().to_string()))
            .bind(&service.internal_url)
            .bind(&service.public_url)
            .bind(&service.repo_path)
            .bind(&service.repo_url)
            .bind(&service.repo_branch)
            .bind(service.health.as_str())
            .bind(Json(service.capabilities.clone()))
            .bind(Json(service.dependencies.clone()))
            .bind(Json(service.storage_paths.clone()))
            .bind(Json(service.raw_defaults.clone()))
            .bind(Json(service.probe.clone()))
            .bind(service.discovered_at)
            .bind(service.updated_at)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    async fn list_repository_snapshots(&self) -> Result<Vec<RepositorySnapshot>> {
        let rows = sqlx::query("SELECT * FROM repository_snapshots ORDER BY repo_key")
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(map_repository_snapshot).collect()
    }

    async fn replace_repository_snapshots(
        &self,
        repositories: &[RepositorySnapshot],
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM repository_snapshots")
            .execute(&mut *tx)
            .await?;

        for repository in repositories {
            sqlx::query(
                r#"
                INSERT INTO repository_snapshots (
                    repo_key, name, owner, repo_url, local_path, default_branch, current_branch,
                    language, frameworks, build_systems, package_managers, runtime_type,
                    deployment_type, purpose, criticality, visibility, archived, linked_services,
                    dependencies, capabilities, inventory_sources, metadata, discovered_at,
                    updated_at
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7,
                    $8, $9, $10, $11, $12,
                    $13, $14, $15, $16, $17, $18,
                    $19, $20, $21, $22, $23,
                    $24
                )
                "#,
            )
            .bind(&repository.repo_key)
            .bind(&repository.name)
            .bind(&repository.owner)
            .bind(&repository.repo_url)
            .bind(&repository.local_path)
            .bind(&repository.default_branch)
            .bind(&repository.current_branch)
            .bind(&repository.language)
            .bind(Json(repository.frameworks.clone()))
            .bind(Json(repository.build_systems.clone()))
            .bind(Json(repository.package_managers.clone()))
            .bind(&repository.runtime_type)
            .bind(&repository.deployment_type)
            .bind(&repository.purpose)
            .bind(&repository.criticality)
            .bind(&repository.visibility)
            .bind(repository.archived)
            .bind(Json(repository.linked_services.clone()))
            .bind(Json(repository.dependencies.clone()))
            .bind(Json(repository.capabilities.clone()))
            .bind(Json(repository.inventory_sources.clone()))
            .bind(Json(repository.metadata.clone()))
            .bind(repository.discovered_at)
            .bind(repository.updated_at)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    async fn list_findings(&self) -> Result<Vec<FindingRecord>> {
        let rows =
            sqlx::query("SELECT * FROM findings ORDER BY last_seen_at DESC, finding_key ASC")
                .fetch_all(&self.pool)
                .await?;
        rows.into_iter().map(map_finding_record).collect()
    }

    async fn get_finding(&self, id: Uuid) -> Result<Option<FindingRecord>> {
        let row = sqlx::query("SELECT * FROM findings WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(map_finding_record).transpose()
    }

    async fn replace_findings(
        &self,
        findings: &[FindingRecord],
        evidence: &[FindingEvidence],
        provenance: &[FindingProvenance],
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM finding_provenance")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM finding_evidence")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM findings")
            .execute(&mut *tx)
            .await?;

        for finding in findings {
            sqlx::query(
                r#"
                INSERT INTO findings (
                    id, finding_key, title, summary, category, severity, status,
                    target_service, target_repository, source_run_id, confidence_score,
                    tags, details, first_seen_at, last_seen_at, updated_at
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7,
                    $8, $9, $10, $11,
                    $12, $13, $14, $15, $16
                )
                "#,
            )
            .bind(finding.id)
            .bind(&finding.finding_key)
            .bind(&finding.title)
            .bind(&finding.summary)
            .bind(&finding.category)
            .bind(finding.severity.as_str())
            .bind(finding.status.as_str())
            .bind(&finding.target_service)
            .bind(&finding.target_repository)
            .bind(finding.source_run_id)
            .bind(finding.confidence_score)
            .bind(Json(finding.tags.clone()))
            .bind(Json(finding.details.clone()))
            .bind(finding.first_seen_at)
            .bind(finding.last_seen_at)
            .bind(finding.updated_at)
            .execute(&mut *tx)
            .await?;
        }

        for item in evidence {
            sqlx::query(
                r#"
                INSERT INTO finding_evidence (
                    id, finding_id, evidence_type, source_kind, source_ref,
                    summary, payload, collected_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                "#,
            )
            .bind(item.id)
            .bind(item.finding_id)
            .bind(&item.evidence_type)
            .bind(&item.source_kind)
            .bind(&item.source_ref)
            .bind(&item.summary)
            .bind(Json(item.payload.clone()))
            .bind(item.collected_at)
            .execute(&mut *tx)
            .await?;
        }

        for item in provenance {
            sqlx::query(
                r#"
                INSERT INTO finding_provenance (
                    id, finding_id, stage, origin, component, detail,
                    confidence_score, payload, recorded_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                "#,
            )
            .bind(item.id)
            .bind(item.finding_id)
            .bind(&item.stage)
            .bind(&item.origin)
            .bind(&item.component)
            .bind(&item.detail)
            .bind(item.confidence_score)
            .bind(Json(item.payload.clone()))
            .bind(item.recorded_at)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    async fn list_finding_evidence(&self, finding_id: Uuid) -> Result<Vec<FindingEvidence>> {
        let rows = sqlx::query(
            "SELECT * FROM finding_evidence WHERE finding_id = $1 ORDER BY summary ASC, collected_at ASC",
        )
        .bind(finding_id)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(map_finding_evidence).collect()
    }

    async fn list_finding_provenance(&self, finding_id: Uuid) -> Result<Vec<FindingProvenance>> {
        let rows = sqlx::query(
            "SELECT * FROM finding_provenance WHERE finding_id = $1 ORDER BY recorded_at ASC, stage ASC",
        )
        .bind(finding_id)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(map_finding_provenance).collect()
    }

    async fn upsert_traceability_link(&self, link: &TraceabilityLink) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO traceability_links (
                id, link_key, work_item_id, execution_id, finding_key, system,
                reference_type, reference_key, title, status, url, metadata,
                created_at, updated_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6,
                $7, $8, $9, $10, $11, $12,
                $13, $14
            )
            ON CONFLICT (link_key) DO UPDATE SET
                work_item_id = EXCLUDED.work_item_id,
                execution_id = EXCLUDED.execution_id,
                finding_key = EXCLUDED.finding_key,
                system = EXCLUDED.system,
                reference_type = EXCLUDED.reference_type,
                reference_key = EXCLUDED.reference_key,
                title = EXCLUDED.title,
                status = EXCLUDED.status,
                url = EXCLUDED.url,
                metadata = EXCLUDED.metadata,
                updated_at = EXCLUDED.updated_at
            "#,
        )
        .bind(link.id)
        .bind(&link.link_key)
        .bind(link.work_item_id)
        .bind(link.execution_id)
        .bind(&link.finding_key)
        .bind(&link.system)
        .bind(&link.reference_type)
        .bind(&link.reference_key)
        .bind(&link.title)
        .bind(&link.status)
        .bind(&link.url)
        .bind(Json(link.metadata.clone()))
        .bind(link.created_at)
        .bind(link.updated_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_traceability_links(
        &self,
        work_item_id: Option<Uuid>,
        execution_id: Option<Uuid>,
        finding_key: Option<&str>,
        limit: usize,
    ) -> Result<Vec<TraceabilityLink>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            r#"
            SELECT * FROM traceability_links
            WHERE ($1::uuid IS NULL OR work_item_id = $1)
              AND ($2::uuid IS NULL OR execution_id = $2)
              AND ($3::text IS NULL OR finding_key = $3)
            ORDER BY updated_at DESC, link_key ASC
            LIMIT $4
            "#,
        )
        .bind(work_item_id)
        .bind(execution_id)
        .bind(finding_key.map(str::trim).filter(|value| !value.is_empty()))
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(map_traceability_link).collect()
    }

    async fn insert_discovery_run(&self, run: &DiscoveryRun) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO discovery_runs (
                id, status, services_count, repositories_count, issues, topology, started_at, finished_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            "#,
        )
        .bind(run.id)
        .bind(run.status.as_str())
        .bind(run.services_count as i32)
        .bind(run.repositories_count as i32)
        .bind(Json(run.issues.clone()))
        .bind(Json(run.topology.clone()))
        .bind(run.started_at)
        .bind(run.finished_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_discovery_runs(&self, limit: usize) -> Result<Vec<DiscoveryRun>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rows = sqlx::query("SELECT * FROM discovery_runs ORDER BY finished_at DESC LIMIT $1")
            .bind(limit as i64)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(map_discovery_run).collect()
    }

    async fn insert_service_metric_samples(&self, samples: &[ServiceMetricSample]) -> Result<()> {
        if samples.is_empty() {
            return Ok(());
        }

        let mut tx = self.pool.begin().await?;
        for sample in samples {
            sqlx::query(
                r#"
                INSERT INTO service_metric_samples (
                    id, discovery_run_id, service_key, metric_source, metrics, sampled_at
                ) VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (id) DO UPDATE SET
                    discovery_run_id = EXCLUDED.discovery_run_id,
                    service_key = EXCLUDED.service_key,
                    metric_source = EXCLUDED.metric_source,
                    metrics = EXCLUDED.metrics,
                    sampled_at = EXCLUDED.sampled_at
                "#,
            )
            .bind(sample.id)
            .bind(sample.discovery_run_id)
            .bind(&sample.service_key)
            .bind(&sample.metric_source)
            .bind(Json(sample.metrics.clone()))
            .bind(sample.sampled_at)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn list_service_metric_samples(
        &self,
        service_key: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ServiceMetricSample>> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let rows = if let Some(service_key) =
            service_key.map(str::trim).filter(|value| !value.is_empty())
        {
            sqlx::query(
                "SELECT * FROM service_metric_samples WHERE service_key = $1 ORDER BY sampled_at DESC LIMIT $2",
            )
            .bind(service_key)
            .bind(limit as i64)
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query("SELECT * FROM service_metric_samples ORDER BY sampled_at DESC LIMIT $1")
                .bind(limit as i64)
                .fetch_all(&self.pool)
                .await?
        };

        rows.into_iter().map(map_service_metric_sample).collect()
    }

    async fn upsert_work_item(&self, item: &WorkItem) -> Result<()> {
        // Unconditional replace; still bumps the version so conditional
        // writers notice that the row changed.
        let sql = format!("{WORK_ITEM_INSERT_SQL} {WORK_ITEM_UPDATE_SET_SQL} RETURNING version");
        bind_work_item(sqlx::query(&sql), item)
            .fetch_one(&self.pool)
            .await?;
        Ok(())
    }

    async fn compare_and_swap_work_item(&self, item: &WorkItem) -> Result<Option<i64>> {
        // INSERT ... ON CONFLICT DO UPDATE ... WHERE: a new row is inserted
        // at version + 1; an existing row is replaced only while it still has
        // the version this copy was read at, otherwise no row is returned.
        let sql = format!(
            "{WORK_ITEM_INSERT_SQL} {WORK_ITEM_UPDATE_SET_SQL} WHERE work_items.version = $31 RETURNING version"
        );
        let row = bind_work_item(sqlx::query(&sql), item)
            .fetch_optional(&self.pool)
            .await?;
        row.map(|row| row.try_get::<i64, _>("version").map_err(Into::into))
            .transpose()
    }

    async fn list_work_items(&self) -> Result<Vec<WorkItem>> {
        let sql = format!(
            "SELECT {WORK_ITEM_COLUMNS} FROM work_items ORDER BY priority DESC, updated_at DESC"
        );
        let rows = sqlx::query(&sql).fetch_all(&self.pool).await?;
        rows.into_iter().map(map_work_item).collect()
    }

    async fn list_work_items_page(&self, filter: &WorkItemListFilter) -> Result<WorkItemListPage> {
        let status = filter.status.map(WorkStatus::as_str);
        let target_service = filter.target_service.as_deref();
        let search = filter.search.as_deref();
        let total: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)
            FROM work_items
            WHERE ($1::text IS NULL OR status = $1)
              AND ($2::text IS NULL OR target_service = $2)
              AND ($3::text IS NULL OR strpos(lower(title), lower($3)) > 0
                   OR strpos(lower(summary), lower($3)) > 0)
            "#,
        )
        .bind(status)
        .bind(target_service)
        .bind(search)
        .fetch_one(&self.pool)
        .await?;
        let sql = format!(
            r#"
            SELECT {WORK_ITEM_COLUMNS}
            FROM work_items
            WHERE ($1::text IS NULL OR status = $1)
              AND ($2::text IS NULL OR target_service = $2)
              AND ($3::text IS NULL OR strpos(lower(title), lower($3)) > 0
                   OR strpos(lower(summary), lower($3)) > 0)
            ORDER BY priority DESC, updated_at DESC, id ASC
            LIMIT $4 OFFSET $5
            "#
        );
        let rows = sqlx::query(&sql)
            .bind(status)
            .bind(target_service)
            .bind(search)
            .bind(filter.limit as i64)
            .bind(filter.offset as i64)
            .fetch_all(&self.pool)
            .await?;
        Ok(WorkItemListPage {
            items: rows
                .into_iter()
                .map(map_work_item)
                .collect::<Result<Vec<_>>>()?,
            total: usize::try_from(total).unwrap_or(usize::MAX),
        })
    }

    async fn get_work_item(&self, id: Uuid) -> Result<Option<WorkItem>> {
        let sql = format!("SELECT {WORK_ITEM_COLUMNS} FROM work_items WHERE id = $1");
        let row = sqlx::query(&sql)
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(map_work_item).transpose()
    }

    async fn patch_work_item(&self, id: Uuid, patch: WorkItemPatch) -> Result<Option<WorkItem>> {
        // Read-modify-write with a version check, re-applying the patch to a
        // fresh read on conflict so the admin's change lands on the newest
        // state instead of overwriting it with a stale copy.
        for _ in 0..WORK_ITEM_WRITE_ATTEMPTS {
            let Some(mut item) = self.get_work_item(id).await? else {
                return Ok(None);
            };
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
            item.apply_patch(patch.clone());
            if let Some(version) = self.compare_and_swap_work_item(&item).await? {
                item.version = version;
                item.capture_concurrency_base();
                return Ok(Some(item));
            }
        }
        Err(WorkItemVersionConflict {
            id,
            expected_version: patch.expected_version.unwrap_or_default(),
            actual_version: None,
        }
        .into())
    }

    async fn find_work_item_by_dedupe_key(&self, dedupe_key: &str) -> Result<Option<WorkItem>> {
        let trimmed = dedupe_key.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let sql = format!("SELECT {WORK_ITEM_COLUMNS} FROM work_items WHERE dedupe_key = $1");
        let row = sqlx::query(&sql)
            .bind(trimmed)
            .fetch_optional(&self.pool)
            .await?;
        row.map(map_work_item).transpose()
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

        let mut tx = self.pool.begin().await?;
        let lock_row = sqlx::query("SELECT pg_try_advisory_xact_lock($1) AS locked")
            .bind(EXECUTION_CLAIM_LOCK_KEY)
            .fetch_one(&mut *tx)
            .await?;
        let locked: bool = lock_row.try_get("locked")?;
        if !locked {
            tx.rollback().await?;
            return Ok(Vec::new());
        }

        let active_row = sqlx::query(
            "SELECT COUNT(*) AS active FROM work_executions WHERE status IN ('pending', 'planning', 'submitted', 'running', 'verifying')",
        )
        .fetch_one(&mut *tx)
        .await?;
        let active: i64 = active_row.try_get("active")?;
        if active >= max_concurrent_executions as i64 {
            tx.commit().await?;
            return Ok(Vec::new());
        }

        let available_slots = (max_concurrent_executions as i64 - active).max(0);
        if available_slots == 0 {
            tx.commit().await?;
            return Ok(Vec::new());
        }

        let candidate_rows = sqlx::query(
            r#"
            SELECT id
            FROM work_items
            WHERE execution_approved = TRUE
              AND status = 'scheduled'
              AND (scheduled_for IS NULL OR scheduled_for <= $1)
              AND (claim_expires_at IS NULL OR claim_expires_at <= $1)
            -- scheduled_for is set when immediate work enters the queue and
            -- is preserved across planner refreshes. Older inventory rows
            -- without it fall back to creation time.
            ORDER BY COALESCE(scheduled_for, created_at) ASC, priority DESC
            FOR UPDATE SKIP LOCKED
            LIMIT $2
            "#,
        )
        .bind(now)
        .bind(available_slots)
        .fetch_all(&mut *tx)
        .await?;

        let claim_expires_at = now + ChronoDuration::seconds(claim_ttl_seconds as i64);
        let mut claimed = Vec::new();
        for row in candidate_rows {
            let id: Uuid = row.try_get("id")?;
            let claim_token = Uuid::new_v4();
            let sql = format!(
                r#"
                UPDATE work_items
                SET claimed_by = $2,
                    claim_expires_at = $3,
                    claim_token = $4,
                    updated_at = $5,
                    version = version + 1
                WHERE id = $1
                RETURNING {WORK_ITEM_COLUMNS}
                "#
            );
            let row = sqlx::query(&sql)
                .bind(id)
                .bind(claimed_by)
                .bind(claim_expires_at)
                .bind(claim_token)
                .bind(now)
                .fetch_one(&mut *tx)
                .await?;
            claimed.push(map_work_item(row)?);
        }

        tx.commit().await?;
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
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(EXECUTION_CLAIM_LOCK_KEY)
            .execute(&mut *tx)
            .await?;

        let active_row = sqlx::query(
            "SELECT COUNT(*) AS active FROM work_executions WHERE status IN ('pending', 'planning', 'submitted', 'running', 'verifying')",
        )
        .fetch_one(&mut *tx)
        .await?;
        let active: i64 = active_row.try_get("active")?;
        if active >= max_concurrent_executions as i64 {
            tx.commit().await?;
            return Ok(None);
        }

        if force_schedule {
            sqlx::query(
                r#"
                UPDATE work_items
                SET status = 'scheduled',
                    updated_at = $2,
                    version = version + 1
                WHERE id = $1
                  AND status <> 'scheduled'
                "#,
            )
            .bind(id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }

        let row = sqlx::query(
            r#"
            SELECT *
            FROM work_items
            WHERE id = $1
              AND status = 'scheduled'
              AND (claim_expires_at IS NULL OR claim_expires_at <= $2)
            FOR UPDATE SKIP LOCKED
            "#,
        )
        .bind(id)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(_) = row else {
            tx.commit().await?;
            return Ok(None);
        };

        let claim_token = Uuid::new_v4();
        let claim_expires_at = now + ChronoDuration::seconds(claim_ttl_seconds as i64);
        let sql = format!(
            r#"
            UPDATE work_items
            SET claimed_by = $2,
                claim_expires_at = $3,
                claim_token = $4,
                updated_at = $5,
                version = version + 1
            WHERE id = $1
            RETURNING {WORK_ITEM_COLUMNS}
            "#
        );
        let row = sqlx::query(&sql)
            .bind(id)
            .bind(claimed_by)
            .bind(claim_expires_at)
            .bind(claim_token)
            .bind(now)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Some(map_work_item(row)?))
    }

    async fn release_work_item_claim(&self, id: Uuid, claim_token: Uuid) -> Result<bool> {
        let result = sqlx::query(
            r#"
            UPDATE work_items
            SET claimed_by = NULL,
                claim_expires_at = NULL,
                claim_token = NULL,
                updated_at = NOW(),
                version = version + 1
            WHERE id = $1
              AND claim_token = $2
            "#,
        )
        .bind(id)
        .bind(claim_token)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn upsert_work_execution(&self, execution: &WorkExecution) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO work_executions (
                id, work_item_id, target_service, delivery_stage, rollout_strategy, status, refiner_job_id, policy,
                request_payload, latest_payload, verification, error, started_at,
                updated_at, finished_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8,
                $9, $10, $11, $12, $13,
                $14, $15
            )
            ON CONFLICT (id) DO UPDATE SET
                work_item_id = EXCLUDED.work_item_id,
                target_service = EXCLUDED.target_service,
                delivery_stage = EXCLUDED.delivery_stage,
                rollout_strategy = EXCLUDED.rollout_strategy,
                status = EXCLUDED.status,
                refiner_job_id = EXCLUDED.refiner_job_id,
                policy = EXCLUDED.policy,
                request_payload = EXCLUDED.request_payload,
                latest_payload = EXCLUDED.latest_payload,
                verification = EXCLUDED.verification,
                error = EXCLUDED.error,
                started_at = EXCLUDED.started_at,
                updated_at = EXCLUDED.updated_at,
                finished_at = EXCLUDED.finished_at
            "#,
        )
        .bind(execution.id)
        .bind(execution.work_item_id)
        .bind(&execution.target_service)
        .bind(execution.delivery_stage.as_str())
        .bind(execution.rollout_strategy.as_str())
        .bind(execution.status.as_str())
        .bind(&execution.refiner_job_id)
        .bind(Json(execution.policy.clone()))
        .bind(Json(execution.request_payload.clone()))
        .bind(Json(execution.latest_payload.clone()))
        .bind(Json(execution.verification.clone()))
        .bind(&execution.error)
        .bind(execution.started_at)
        .bind(execution.updated_at)
        .bind(execution.finished_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_work_executions(&self, limit: usize) -> Result<Vec<WorkExecution>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rows = sqlx::query("SELECT * FROM work_executions ORDER BY updated_at DESC LIMIT $1")
            .bind(limit as i64)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(map_work_execution).collect()
    }

    async fn list_active_work_executions(&self) -> Result<Vec<WorkExecution>> {
        let rows = sqlx::query(
            "SELECT * FROM work_executions WHERE status IN ('pending', 'planning', 'submitted', 'running', 'verifying') ORDER BY updated_at ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(map_work_execution).collect()
    }

    async fn list_work_executions_for_item(
        &self,
        work_item_id: Uuid,
        limit: usize,
    ) -> Result<Vec<WorkExecution>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "SELECT * FROM work_executions WHERE work_item_id = $1 ORDER BY updated_at DESC LIMIT $2",
        )
        .bind(work_item_id)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(map_work_execution).collect()
    }

    async fn list_refiner_version_trials(
        &self,
        refiner_version: &str,
    ) -> Result<Vec<WorkExecution>> {
        let rows = sqlx::query(
            r#"
            SELECT id, work_item_id, target_service, delivery_stage, rollout_strategy, status,
                   refiner_job_id, policy, error, started_at, updated_at, finished_at,
                   '{}'::jsonb AS request_payload,
                   '{}'::jsonb AS latest_payload,
                   '{}'::jsonb AS verification
            FROM work_executions
            WHERE policy #>> '{dispatch_context,refiner_version}' = $1
            "#,
        )
        .bind(refiner_version)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(map_work_execution).collect()
    }

    async fn find_work_execution_by_refiner_job(
        &self,
        refiner_job_id: &str,
    ) -> Result<Option<WorkExecution>> {
        let row = sqlx::query(
            "SELECT * FROM work_executions WHERE refiner_job_id = $1 ORDER BY updated_at DESC LIMIT 1",
        )
        .bind(refiner_job_id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(map_work_execution).transpose()
    }

    async fn insert_challenge(
        &self,
        challenge: &crate::challenges::Challenge,
    ) -> Result<crate::challenges::ChallengeInsert> {
        use crate::challenges::ChallengeInsert;
        let inserted = sqlx::query(
            r#"
            INSERT INTO challenges (
                id, subject_kind, subject_ref, challenger_id, challenger_version, claim,
                verdict, evidence, cost, body_sha256, recorded_by, created_at, recorded_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
            ON CONFLICT (id) DO NOTHING
            RETURNING id
            "#,
        )
        .bind(challenge.id)
        .bind(&challenge.subject_kind)
        .bind(&challenge.subject_ref)
        .bind(&challenge.challenger_id)
        .bind(&challenge.challenger_version)
        .bind(&challenge.claim)
        .bind(challenge.verdict.as_str())
        .bind(Json(challenge.evidence.clone()))
        .bind(Json(challenge.cost.clone()))
        .bind(&challenge.body_sha256)
        .bind(&challenge.recorded_by)
        .bind(challenge.created_at)
        .bind(challenge.recorded_at)
        .fetch_optional(&self.pool)
        .await?;
        if inserted.is_some() {
            return Ok(ChallengeInsert::Inserted(challenge.clone()));
        }
        let existing = self
            .get_challenge(challenge.id)
            .await?
            .context("challenge id conflicted but the stored row is missing")?;
        Ok(if existing.body_sha256 == challenge.body_sha256 {
            ChallengeInsert::Duplicate(existing)
        } else {
            ChallengeInsert::Conflict(existing)
        })
    }

    async fn get_challenge(&self, id: Uuid) -> Result<Option<crate::challenges::Challenge>> {
        let row = sqlx::query("SELECT * FROM challenges WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(map_challenge).transpose()
    }

    async fn list_challenges(
        &self,
        filter: &crate::challenges::ChallengeFilter,
    ) -> Result<Vec<crate::challenges::Challenge>> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM challenges
            WHERE ($1::text IS NULL OR subject_kind = $1)
              AND ($2::text IS NULL OR subject_ref = $2)
              AND ($3::text IS NULL OR challenger_id = $3)
              AND ($4::timestamptz IS NULL OR created_at >= $4)
              AND (NOT $5 OR outcome IS NULL)
            ORDER BY created_at DESC, id DESC
            LIMIT $6
            "#,
        )
        .bind(filter.subject_kind.as_deref())
        .bind(filter.subject_ref.as_deref())
        .bind(filter.challenger_id.as_deref())
        .bind(filter.since)
        .bind(filter.open)
        .bind(filter.limit() as i64)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(map_challenge).collect()
    }

    async fn record_challenge_outcome(
        &self,
        id: Uuid,
        update: &crate::challenges::OutcomeUpdate,
        recorded_by: &str,
    ) -> Result<crate::challenges::OutcomeWrite> {
        use crate::challenges::OutcomeWrite;
        let row = sqlx::query(
            r#"
            UPDATE challenges SET
                outcome = $2,
                outcome_detail = $3,
                outcome_source = $4,
                outcome_at = $5,
                outcome_recorded_by = $6
            WHERE id = $1 AND (outcome IS NULL OR $7)
            RETURNING *
            "#,
        )
        .bind(id)
        .bind(update.outcome.as_str())
        .bind(update.outcome_detail.as_deref())
        .bind(&update.outcome_source)
        .bind(update.outcome_at.unwrap_or_else(crate::models::now_utc))
        .bind(recorded_by)
        .bind(update.overwrite)
        .fetch_optional(&self.pool)
        .await?;
        if let Some(row) = row {
            return Ok(OutcomeWrite::Written(map_challenge(row)?));
        }
        Ok(match self.get_challenge(id).await? {
            Some(existing) => OutcomeWrite::AlreadySet(existing),
            None => OutcomeWrite::NotFound,
        })
    }

    async fn insert_challenger_score(
        &self,
        record: &crate::challenge_analysis::ScoreRecord,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO challenger_scores (
                id, computed_at, challenger_id, window_start, window_end,
                rights, previous_rights, payload
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            "#,
        )
        .bind(record.id)
        .bind(record.computed_at)
        .bind(&record.challenger_id)
        .bind(record.window_start)
        .bind(record.window_end)
        .bind(record.rights.as_str())
        .bind(record.previous_rights.map(|rights| rights.as_str()))
        .bind(Json(&record.payload))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn latest_challenger_score(
        &self,
        challenger_id: &str,
    ) -> Result<Option<crate::challenge_analysis::ScoreRecord>> {
        let row = sqlx::query(
            r#"
            SELECT * FROM challenger_scores
            WHERE challenger_id = $1
            ORDER BY computed_at DESC, id DESC
            LIMIT 1
            "#,
        )
        .bind(challenger_id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(map_challenger_score).transpose()
    }

    async fn insert_parameter_fit(
        &self,
        fit: &crate::challenge_analysis::ParameterFit,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO decision_parameter_fits (
                id, parameter, fitted_at, source, window_start, window_end,
                sample_size, estimate, interval_low, interval_high, applied,
                previous_value, payload
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
            "#,
        )
        .bind(fit.id)
        .bind(&fit.parameter)
        .bind(fit.fitted_at)
        .bind(fit.source.as_str())
        .bind(fit.window_start)
        .bind(fit.window_end)
        .bind(fit.sample_size)
        .bind(fit.estimate)
        .bind(fit.interval_low)
        .bind(fit.interval_high)
        .bind(fit.applied)
        .bind(fit.previous_value)
        .bind(Json(&fit.payload))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_parameter_fits(
        &self,
        parameter: &str,
        limit: usize,
    ) -> Result<Vec<crate::challenge_analysis::ParameterFit>> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM decision_parameter_fits
            WHERE parameter = $1
            ORDER BY fitted_at DESC, id DESC
            LIMIT $2
            "#,
        )
        .bind(parameter)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(map_parameter_fit).collect()
    }

    async fn insert_improvement_cycle(&self, cycle: &ImprovementCycle) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO improvement_cycles (
                id, status, summary, source_services, recommendations, gail_response,
                started_at, finished_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            "#,
        )
        .bind(cycle.id)
        .bind(cycle.status.as_str())
        .bind(&cycle.summary)
        .bind(Json(cycle.source_services.clone()))
        .bind(Json(cycle.recommendations.clone()))
        .bind(Json(cycle.gail_response.clone()))
        .bind(cycle.started_at)
        .bind(cycle.finished_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_improvement_cycles(&self, limit: usize) -> Result<Vec<ImprovementCycle>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rows =
            sqlx::query("SELECT * FROM improvement_cycles ORDER BY finished_at DESC LIMIT $1")
                .bind(limit as i64)
                .fetch_all(&self.pool)
                .await?;
        rows.into_iter().map(map_improvement_cycle).collect()
    }

    async fn count_improvement_cycles(&self) -> Result<usize> {
        let row = sqlx::query("SELECT COUNT(*) AS total FROM improvement_cycles")
            .fetch_one(&self.pool)
            .await?;
        let total: i64 = row.try_get("total")?;
        Ok(total.max(0) as usize)
    }

    async fn insert_conductor_event(&self, event: &ConductorEvent) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO conductor_events (
                id, event_type, message, status, work_item_id, execution_id,
                refiner_job_id, created_at, payload
            ) VALUES (
                $1, $2, $3, $4, $5, $6,
                $7, $8, $9
            )
            ON CONFLICT (id) DO UPDATE SET
                event_type = EXCLUDED.event_type,
                message = EXCLUDED.message,
                status = EXCLUDED.status,
                work_item_id = EXCLUDED.work_item_id,
                execution_id = EXCLUDED.execution_id,
                refiner_job_id = EXCLUDED.refiner_job_id,
                created_at = EXCLUDED.created_at,
                payload = EXCLUDED.payload
            "#,
        )
        .bind(event.id)
        .bind(&event.event_type)
        .bind(&event.message)
        .bind(&event.status)
        .bind(event.work_item_id)
        .bind(event.execution_id)
        .bind(&event.refiner_job_id)
        .bind(event.created_at)
        .bind(Json(event.payload.clone()))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_conductor_events(&self, limit: usize) -> Result<Vec<ConductorEvent>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rows = sqlx::query("SELECT * FROM conductor_events ORDER BY created_at DESC LIMIT $1")
            .bind(limit as i64)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(map_conductor_event).collect()
    }

    async fn list_conductor_events_by_types(
        &self,
        event_types: &[&str],
        limit: usize,
    ) -> Result<Vec<ConductorEvent>> {
        if limit == 0 || event_types.is_empty() {
            return Ok(Vec::new());
        }
        let types = event_types
            .iter()
            .map(|value| value.to_string())
            .collect::<Vec<_>>();
        let rows = sqlx::query(
            "SELECT * FROM conductor_events WHERE event_type = ANY($1) ORDER BY created_at DESC LIMIT $2",
        )
        .bind(types)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(map_conductor_event).collect()
    }

    async fn upsert_maintenance_observation(
        &self,
        observation: &MaintenanceObservation,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO maintenance_chassis_observations (chassis_id, observed_at, payload)
            VALUES ($1, $2, $3)
            ON CONFLICT (chassis_id) DO UPDATE SET
                observed_at = EXCLUDED.observed_at,
                payload = EXCLUDED.payload
            "#,
        )
        .bind(&observation.chassis_id)
        .bind(observation.observed_at)
        .bind(Json(observation.payload.clone()))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_maintenance_observations(&self) -> Result<Vec<MaintenanceObservation>> {
        let rows = sqlx::query(
            "SELECT chassis_id, observed_at, payload FROM maintenance_chassis_observations ORDER BY chassis_id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(MaintenanceObservation {
                    chassis_id: row.try_get("chassis_id")?,
                    observed_at: row.try_get("observed_at")?,
                    payload: row.try_get::<Json<Value>, _>("payload")?.0,
                })
            })
            .collect()
    }

    async fn upsert_research_project(&self, project: &ResearchProject) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO research_projects (id, slug, status, visibility, domain, updated_at, payload)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (id) DO UPDATE SET
                slug = EXCLUDED.slug,
                status = EXCLUDED.status,
                visibility = EXCLUDED.visibility,
                domain = EXCLUDED.domain,
                updated_at = EXCLUDED.updated_at,
                payload = EXCLUDED.payload
            "#,
        )
        .bind(project.id)
        .bind(&project.slug)
        .bind(project.status.as_str())
        .bind(project.visibility.as_str())
        .bind(&project.domain)
        .bind(project.updated_at)
        .bind(Json(project.clone()))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_research_projects(&self) -> Result<Vec<ResearchProject>> {
        let rows =
            sqlx::query("SELECT payload FROM research_projects ORDER BY updated_at DESC, slug ASC")
                .fetch_all(&self.pool)
                .await?;
        rows.into_iter().map(map_research_project).collect()
    }

    async fn get_research_project(&self, id: Uuid) -> Result<Option<ResearchProject>> {
        let row = sqlx::query("SELECT payload FROM research_projects WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(map_research_project).transpose()
    }

    async fn get_research_project_by_slug(&self, slug: &str) -> Result<Option<ResearchProject>> {
        let row = sqlx::query("SELECT payload FROM research_projects WHERE slug = $1")
            .bind(slug)
            .fetch_optional(&self.pool)
            .await?;
        row.map(map_research_project).transpose()
    }

    async fn prune_history(&self, before: DateTime<Utc>) -> Result<()> {
        // Discovery runs own service metric samples through a foreign key with
        // ON DELETE CASCADE. Delete the parent first so this high-volume
        // history stays bounded without leaving orphaned samples behind.
        // Keep each delete small: this database is shared with Gail and is
        // backed by NFS, so one multi-million-row transaction would hold WAL
        // and row locks long enough to stall the control plane.
        for _ in 0..4 {
            let result = sqlx::query(
                "DELETE FROM discovery_runs WHERE id IN (SELECT id FROM discovery_runs WHERE finished_at < $1 ORDER BY finished_at LIMIT 1000)",
            )
            .bind(before)
            .execute(&self.pool)
            .await?;
            if result.rows_affected() == 0 {
                break;
            }
        }
        for _ in 0..4 {
            let result = sqlx::query(
                "DELETE FROM conductor_events WHERE id IN (SELECT id FROM conductor_events WHERE created_at < $1 ORDER BY created_at LIMIT 5000)",
            )
            .bind(before)
            .execute(&self.pool)
            .await?;
            if result.rows_affected() == 0 {
                break;
            }
        }
        for _ in 0..4 {
            let result = sqlx::query(
                "DELETE FROM improvement_cycles WHERE id IN (SELECT id FROM improvement_cycles WHERE finished_at < $1 ORDER BY finished_at LIMIT 1000)",
            )
            .bind(before)
            .execute(&self.pool)
            .await?;
            if result.rows_affected() == 0 {
                break;
            }
        }
        Ok(())
    }
}

/// Every work-item column `map_work_item` reads, for the work-item queries.
///
/// Named rather than `SELECT *` so a later column (an archive, a large
/// payload) is not fetched by the list reads without a deliberate change.
const WORK_ITEM_COLUMNS: &str = "id, dedupe_key, title, summary, target_service, status, priority, \
    progress_pct, admin_override, source, tags, plan, notes, scheduled_for, started_at, finished_at, \
    created_at, updated_at, execution_approved, verification_required, last_execution_id, last_policy, \
    depends_on, claimed_by, claim_expires_at, claim_token, delivery_stage, validated_stages, \
    rollout_strategy, approval_metadata, version";

/// Column list and values for a work-item write.  `$31` is the version the
/// writer read; a fresh insert stores `$31 + 1`.
const WORK_ITEM_INSERT_SQL: &str = r#"
    INSERT INTO work_items (
        id, dedupe_key, title, summary, target_service, delivery_stage, validated_stages,
        rollout_strategy, status, priority,
        progress_pct, admin_override, execution_approved, verification_required,
        source, tags, plan, approval_metadata, depends_on, notes, scheduled_for, claimed_by,
        claim_expires_at, claim_token, started_at, finished_at, last_execution_id,
        last_policy, created_at, updated_at, version
    ) VALUES (
        $1, $2, $3, $4, $5, $6, $7,
        $8, $9, $10, $11, $12,
        $13, $14, $15, $16, $17, $18, $19, $20, $21,
        $22, $23, $24, $25, $26, $27,
        $28, $29, $30, $31 + 1
    )
"#;

/// Full-row replacement on conflict.  Every replacement bumps the stored
/// version, whichever writer performs it.
const WORK_ITEM_UPDATE_SET_SQL: &str = r#"
    ON CONFLICT (id) DO UPDATE SET
        dedupe_key = EXCLUDED.dedupe_key,
        title = EXCLUDED.title,
        summary = EXCLUDED.summary,
        target_service = EXCLUDED.target_service,
        delivery_stage = EXCLUDED.delivery_stage,
        validated_stages = EXCLUDED.validated_stages,
        rollout_strategy = EXCLUDED.rollout_strategy,
        status = EXCLUDED.status,
        priority = EXCLUDED.priority,
        progress_pct = EXCLUDED.progress_pct,
        admin_override = EXCLUDED.admin_override,
        execution_approved = EXCLUDED.execution_approved,
        verification_required = EXCLUDED.verification_required,
        source = EXCLUDED.source,
        tags = EXCLUDED.tags,
        plan = EXCLUDED.plan,
        approval_metadata = EXCLUDED.approval_metadata,
        depends_on = EXCLUDED.depends_on,
        notes = EXCLUDED.notes,
        scheduled_for = EXCLUDED.scheduled_for,
        claimed_by = EXCLUDED.claimed_by,
        claim_expires_at = EXCLUDED.claim_expires_at,
        claim_token = EXCLUDED.claim_token,
        started_at = EXCLUDED.started_at,
        finished_at = EXCLUDED.finished_at,
        last_execution_id = EXCLUDED.last_execution_id,
        last_policy = EXCLUDED.last_policy,
        updated_at = EXCLUDED.updated_at,
        version = work_items.version + 1
"#;

fn bind_work_item<'q>(
    query: sqlx::query::Query<'q, Postgres, sqlx::postgres::PgArguments>,
    item: &'q WorkItem,
) -> sqlx::query::Query<'q, Postgres, sqlx::postgres::PgArguments> {
    query
        .bind(item.id)
        .bind(&item.dedupe_key)
        .bind(&item.title)
        .bind(&item.summary)
        .bind(&item.target_service)
        .bind(item.delivery_stage.as_str())
        .bind(Json(
            item.validated_stages
                .iter()
                .map(|stage| stage.as_str().to_string())
                .collect::<Vec<_>>(),
        ))
        .bind(item.rollout_strategy.as_str())
        .bind(item.status.as_str())
        .bind(item.priority)
        .bind(item.progress_pct)
        .bind(item.admin_override)
        .bind(item.execution_approved)
        .bind(item.verification_required)
        .bind(&item.source)
        .bind(Json(item.tags.clone()))
        .bind(Json(item.plan.clone()))
        .bind(Json(item.approval_metadata.clone()))
        .bind(Json(item.depends_on.clone()))
        .bind(Json(compact_work_item_notes(&item.notes)))
        .bind(item.scheduled_for)
        .bind(&item.claimed_by)
        .bind(item.claim_expires_at)
        .bind(item.claim_token)
        .bind(item.started_at)
        .bind(item.finished_at)
        .bind(item.last_execution_id)
        .bind(Json(item.last_policy.clone()))
        .bind(item.created_at)
        .bind(item.updated_at)
        .bind(item.version)
}

fn map_work_item(row: PgRow) -> Result<WorkItem> {
    let mut item = WorkItem {
        id: row.try_get("id")?,
        dedupe_key: row.try_get("dedupe_key")?,
        title: row.try_get("title")?,
        summary: row.try_get("summary")?,
        target_service: row.try_get("target_service")?,
        delivery_stage: DeliveryStage::from_db(
            row.try_get::<String, _>("delivery_stage")?.as_str(),
        ),
        validated_stages: row
            .try_get::<Json<Vec<String>>, _>("validated_stages")?
            .0
            .into_iter()
            .map(|value| DeliveryStage::from_db(value.as_str()))
            .collect(),
        rollout_strategy: RolloutStrategy::from_db(
            row.try_get::<String, _>("rollout_strategy")?.as_str(),
        ),
        status: WorkStatus::from_db(row.try_get::<String, _>("status")?.as_str()),
        priority: row.try_get("priority")?,
        progress_pct: row.try_get("progress_pct")?,
        admin_override: row.try_get("admin_override")?,
        execution_approved: row.try_get("execution_approved")?,
        verification_required: row.try_get("verification_required")?,
        source: row.try_get("source")?,
        tags: row.try_get::<Json<Vec<String>>, _>("tags")?.0,
        plan: row.try_get::<Json<serde_json::Value>, _>("plan")?.0,
        approval_metadata: row
            .try_get::<Json<serde_json::Value>, _>("approval_metadata")?
            .0,
        depends_on: row.try_get::<Json<Vec<String>>, _>("depends_on")?.0,
        notes: row.try_get::<Json<Vec<String>>, _>("notes")?.0,
        scheduled_for: row.try_get("scheduled_for")?,
        claimed_by: row.try_get("claimed_by")?,
        claim_expires_at: row.try_get("claim_expires_at")?,
        claim_token: row.try_get("claim_token")?,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
        last_execution_id: row.try_get("last_execution_id")?,
        last_policy: row.try_get::<Json<serde_json::Value>, _>("last_policy")?.0,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        version: row.try_get("version")?,
        concurrency_base: None,
    };
    item.capture_concurrency_base();
    Ok(item)
}

fn map_service_snapshot(row: PgRow) -> Result<ServiceSnapshot> {
    Ok(ServiceSnapshot {
        service_key: row.try_get("service_key")?,
        display_name: row.try_get("display_name")?,
        kind: row.try_get("kind")?,
        role_name: row.try_get("role_name")?,
        playbooks: row.try_get::<Json<Vec<String>>, _>("playbooks")?.0,
        host_targets: row.try_get::<Json<Vec<String>>, _>("host_targets")?.0,
        hosts: row.try_get::<Json<Vec<String>>, _>("hosts")?.0,
        namespace: row.try_get("namespace")?,
        service_name: row.try_get("service_name")?,
        deployment_environment: row
            .try_get::<Option<String>, _>("deployment_environment")?
            .map(|value| DeliveryStage::from_db(value.as_str())),
        internal_url: row.try_get("internal_url")?,
        public_url: row.try_get("public_url")?,
        repo_path: row.try_get("repo_path")?,
        repo_url: row.try_get("repo_url")?,
        repo_branch: row.try_get("repo_branch")?,
        health: ServiceHealth::from_db(row.try_get::<String, _>("health")?.as_str()),
        capabilities: row.try_get::<Json<Vec<String>>, _>("capabilities")?.0,
        dependencies: row.try_get::<Json<Vec<String>>, _>("dependencies")?.0,
        storage_paths: row.try_get::<Json<Vec<String>>, _>("storage_paths")?.0,
        raw_defaults: row.try_get::<Json<serde_json::Value>, _>("raw_defaults")?.0,
        probe: row.try_get::<Json<serde_json::Value>, _>("probe")?.0,
        discovered_at: row.try_get("discovered_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn map_repository_snapshot(row: PgRow) -> Result<RepositorySnapshot> {
    Ok(RepositorySnapshot {
        repo_key: row.try_get("repo_key")?,
        name: row.try_get("name")?,
        owner: row.try_get("owner")?,
        repo_url: row.try_get("repo_url")?,
        local_path: row.try_get("local_path")?,
        default_branch: row.try_get("default_branch")?,
        current_branch: row.try_get("current_branch")?,
        language: row.try_get("language")?,
        frameworks: row.try_get::<Json<Vec<String>>, _>("frameworks")?.0,
        build_systems: row.try_get::<Json<Vec<String>>, _>("build_systems")?.0,
        package_managers: row.try_get::<Json<Vec<String>>, _>("package_managers")?.0,
        runtime_type: row.try_get("runtime_type")?,
        deployment_type: row.try_get("deployment_type")?,
        purpose: row.try_get("purpose")?,
        criticality: row.try_get("criticality")?,
        visibility: row.try_get("visibility")?,
        archived: row.try_get("archived")?,
        linked_services: row.try_get::<Json<Vec<String>>, _>("linked_services")?.0,
        dependencies: row.try_get::<Json<Vec<String>>, _>("dependencies")?.0,
        capabilities: row.try_get::<Json<Vec<String>>, _>("capabilities")?.0,
        inventory_sources: row.try_get::<Json<Vec<String>>, _>("inventory_sources")?.0,
        metadata: row.try_get::<Json<serde_json::Value>, _>("metadata")?.0,
        discovered_at: row.try_get("discovered_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn map_finding_record(row: PgRow) -> Result<FindingRecord> {
    Ok(FindingRecord {
        id: row.try_get("id")?,
        finding_key: row.try_get("finding_key")?,
        title: row.try_get("title")?,
        summary: row.try_get("summary")?,
        category: row.try_get("category")?,
        severity: FindingSeverity::from_db(row.try_get::<String, _>("severity")?.as_str()),
        status: FindingStatus::from_db(row.try_get::<String, _>("status")?.as_str()),
        target_service: row.try_get("target_service")?,
        target_repository: row.try_get("target_repository")?,
        source_run_id: row.try_get("source_run_id")?,
        confidence_score: row.try_get("confidence_score")?,
        tags: row.try_get::<Json<Vec<String>>, _>("tags")?.0,
        details: row.try_get::<Json<serde_json::Value>, _>("details")?.0,
        first_seen_at: row.try_get("first_seen_at")?,
        last_seen_at: row.try_get("last_seen_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn map_finding_evidence(row: PgRow) -> Result<FindingEvidence> {
    Ok(FindingEvidence {
        id: row.try_get("id")?,
        finding_id: row.try_get("finding_id")?,
        evidence_type: row.try_get("evidence_type")?,
        source_kind: row.try_get("source_kind")?,
        source_ref: row.try_get("source_ref")?,
        summary: row.try_get("summary")?,
        payload: row.try_get::<Json<serde_json::Value>, _>("payload")?.0,
        collected_at: row.try_get("collected_at")?,
    })
}

fn map_finding_provenance(row: PgRow) -> Result<FindingProvenance> {
    Ok(FindingProvenance {
        id: row.try_get("id")?,
        finding_id: row.try_get("finding_id")?,
        stage: row.try_get("stage")?,
        origin: row.try_get("origin")?,
        component: row.try_get("component")?,
        detail: row.try_get("detail")?,
        confidence_score: row.try_get("confidence_score")?,
        payload: row.try_get::<Json<serde_json::Value>, _>("payload")?.0,
        recorded_at: row.try_get("recorded_at")?,
    })
}

fn map_traceability_link(row: PgRow) -> Result<TraceabilityLink> {
    Ok(TraceabilityLink {
        id: row.try_get("id")?,
        link_key: row.try_get("link_key")?,
        work_item_id: row.try_get("work_item_id")?,
        execution_id: row.try_get("execution_id")?,
        finding_key: row.try_get("finding_key")?,
        system: row.try_get("system")?,
        reference_type: row.try_get("reference_type")?,
        reference_key: row.try_get("reference_key")?,
        title: row.try_get("title")?,
        status: row.try_get("status")?,
        url: row.try_get("url")?,
        metadata: row.try_get::<Json<serde_json::Value>, _>("metadata")?.0,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn map_discovery_run(row: PgRow) -> Result<DiscoveryRun> {
    Ok(DiscoveryRun {
        id: row.try_get("id")?,
        status: RunStatus::from_db(row.try_get::<String, _>("status")?.as_str()),
        services_count: row.try_get::<i32, _>("services_count")? as usize,
        repositories_count: row.try_get::<i32, _>("repositories_count")? as usize,
        issues: row.try_get::<Json<Vec<String>>, _>("issues")?.0,
        topology: row.try_get::<Json<serde_json::Value>, _>("topology")?.0,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
    })
}

fn map_service_metric_sample(row: PgRow) -> Result<ServiceMetricSample> {
    Ok(ServiceMetricSample {
        id: row.try_get("id")?,
        discovery_run_id: row.try_get("discovery_run_id")?,
        service_key: row.try_get("service_key")?,
        metric_source: row.try_get("metric_source")?,
        metrics: row.try_get::<Json<serde_json::Value>, _>("metrics")?.0,
        sampled_at: row.try_get("sampled_at")?,
    })
}

fn map_work_execution(row: PgRow) -> Result<WorkExecution> {
    Ok(WorkExecution {
        id: row.try_get("id")?,
        work_item_id: row.try_get("work_item_id")?,
        target_service: row.try_get("target_service")?,
        delivery_stage: DeliveryStage::from_db(
            row.try_get::<String, _>("delivery_stage")?.as_str(),
        ),
        rollout_strategy: RolloutStrategy::from_db(
            row.try_get::<String, _>("rollout_strategy")?.as_str(),
        ),
        status: ExecutionStatus::from_db(row.try_get::<String, _>("status")?.as_str()),
        refiner_job_id: row.try_get("refiner_job_id")?,
        policy: row.try_get::<Json<serde_json::Value>, _>("policy")?.0,
        request_payload: row
            .try_get::<Json<serde_json::Value>, _>("request_payload")?
            .0,
        latest_payload: row
            .try_get::<Json<serde_json::Value>, _>("latest_payload")?
            .0,
        verification: row.try_get::<Json<serde_json::Value>, _>("verification")?.0,
        error: row.try_get("error")?,
        started_at: row.try_get("started_at")?,
        updated_at: row.try_get("updated_at")?,
        finished_at: row.try_get("finished_at")?,
    })
}

fn map_improvement_cycle(row: PgRow) -> Result<ImprovementCycle> {
    Ok(ImprovementCycle {
        id: row.try_get("id")?,
        status: RunStatus::from_db(row.try_get::<String, _>("status")?.as_str()),
        summary: row.try_get("summary")?,
        source_services: row.try_get::<Json<Vec<String>>, _>("source_services")?.0,
        recommendations: row
            .try_get::<Json<Vec<serde_json::Value>>, _>("recommendations")?
            .0,
        gail_response: row
            .try_get::<Json<Option<serde_json::Value>>, _>("gail_response")?
            .0,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
    })
}

fn map_conductor_event(row: PgRow) -> Result<ConductorEvent> {
    Ok(ConductorEvent {
        id: row.try_get("id")?,
        event_type: row.try_get("event_type")?,
        message: row.try_get("message")?,
        status: row.try_get("status")?,
        work_item_id: row.try_get("work_item_id")?,
        execution_id: row.try_get("execution_id")?,
        refiner_job_id: row.try_get("refiner_job_id")?,
        created_at: row.try_get("created_at")?,
        payload: row.try_get::<Json<serde_json::Value>, _>("payload")?.0,
    })
}

fn map_challenge(row: PgRow) -> Result<crate::challenges::Challenge> {
    use crate::challenges::{Outcome, Verdict};
    let verdict: String = row.try_get("verdict")?;
    let outcome: Option<String> = row.try_get("outcome")?;
    Ok(crate::challenges::Challenge {
        id: row.try_get("id")?,
        subject_kind: row.try_get("subject_kind")?,
        subject_ref: row.try_get("subject_ref")?,
        challenger_id: row.try_get("challenger_id")?,
        challenger_version: row.try_get("challenger_version")?,
        claim: row.try_get("claim")?,
        verdict: Verdict::from_db(&verdict)
            .with_context(|| format!("unknown challenge verdict {verdict}"))?,
        evidence: row.try_get::<Json<Value>, _>("evidence")?.0,
        cost: row.try_get::<Json<Value>, _>("cost")?.0,
        body_sha256: row.try_get("body_sha256")?,
        recorded_by: row.try_get("recorded_by")?,
        created_at: row.try_get("created_at")?,
        recorded_at: row.try_get("recorded_at")?,
        outcome: outcome
            .as_deref()
            .map(|value| {
                Outcome::from_db(value)
                    .with_context(|| format!("unknown challenge outcome {value}"))
            })
            .transpose()?,
        outcome_detail: row.try_get("outcome_detail")?,
        outcome_source: row.try_get("outcome_source")?,
        outcome_at: row.try_get("outcome_at")?,
        outcome_recorded_by: row.try_get("outcome_recorded_by")?,
    })
}

fn map_challenger_score(row: PgRow) -> Result<crate::challenge_analysis::ScoreRecord> {
    use crate::challenges::Rights;
    let rights: String = row.try_get("rights")?;
    let previous: Option<String> = row.try_get("previous_rights")?;
    Ok(crate::challenge_analysis::ScoreRecord {
        id: row.try_get("id")?,
        computed_at: row.try_get("computed_at")?,
        challenger_id: row.try_get("challenger_id")?,
        window_start: row.try_get("window_start")?,
        window_end: row.try_get("window_end")?,
        rights: Rights::from_db(&rights).with_context(|| format!("unknown rights {rights}"))?,
        // A value this image does not know reads as no previous rights.
        previous_rights: previous.as_deref().and_then(Rights::from_db),
        payload: row.try_get::<Json<Value>, _>("payload")?.0,
    })
}

fn map_parameter_fit(row: PgRow) -> Result<crate::challenge_analysis::ParameterFit> {
    use crate::challenge_analysis::FitSource;
    let source: String = row.try_get("source")?;
    Ok(crate::challenge_analysis::ParameterFit {
        id: row.try_get("id")?,
        parameter: row.try_get("parameter")?,
        fitted_at: row.try_get("fitted_at")?,
        source: FitSource::from_db(&source)
            .with_context(|| format!("unknown fit source {source}"))?,
        window_start: row.try_get("window_start")?,
        window_end: row.try_get("window_end")?,
        sample_size: row.try_get("sample_size")?,
        estimate: row.try_get("estimate")?,
        interval_low: row.try_get("interval_low")?,
        interval_high: row.try_get("interval_high")?,
        applied: row.try_get("applied")?,
        previous_value: row.try_get("previous_value")?,
        payload: row.try_get::<Json<Value>, _>("payload")?.0,
    })
}

fn map_research_project(row: PgRow) -> Result<ResearchProject> {
    Ok(row.try_get::<Json<ResearchProject>, _>("payload")?.0)
}

#[cfg(test)]
pub(super) mod tests {
    //! Database-backed checks of the work-item storage contract.
    //!
    //! These run only when `CONDUCTOR_TEST_DATABASE_URL` points at a
    //! disposable Postgres server whose user may create databases. Each test
    //! creates its own empty database on that server and applies every
    //! migration to it, so tests that claim "any due item" cannot take each
    //! other's fixtures. For example:
    //!
    //! ```text
    //! podman run -d --rm --name conductor-test-pg -p 127.0.0.1:55432:5432 \
    //!   -e POSTGRES_PASSWORD=conductor -e POSTGRES_DB=conductor postgres:16
    //! CONDUCTOR_TEST_DATABASE_URL=postgres://postgres:conductor@127.0.0.1:55432/conductor \
    //!   cargo test storage::postgres
    //! ```
    //!
    //! Without the variable they return early, so the default suite stays
    //! offline. CI sets `CONDUCTOR_TEST_DATABASE_REQUIRED`, which turns a
    //! missing database into a failure instead of a silent skip.
    use super::*;
    use crate::models::NewWorkItem;
    use serde_json::json;
    use sqlx::{Connection, Executor, PgConnection};

    const REQUIRED_VARIABLE: &str = "CONDUCTOR_TEST_DATABASE_REQUIRED";

    pub(in crate::storage) async fn repository() -> Option<PostgresRepository> {
        let Ok(server_url) = std::env::var("CONDUCTOR_TEST_DATABASE_URL") else {
            assert!(
                std::env::var_os(REQUIRED_VARIABLE).is_none(),
                "{REQUIRED_VARIABLE} is set but CONDUCTOR_TEST_DATABASE_URL is not, \
                 so the database tests would be skipped"
            );
            eprintln!("CONDUCTOR_TEST_DATABASE_URL unset; skipping Postgres test");
            return None;
        };
        let database = format!("conductor_test_{}", Uuid::new_v4().simple());
        let mut admin = PgConnection::connect(&server_url)
            .await
            .expect("connect to CONDUCTOR_TEST_DATABASE_URL");
        admin
            .execute(format!("CREATE DATABASE \"{database}\"").as_str())
            .await
            .expect("create a database for this test");
        admin.close().await.expect("close the admin connection");
        Some(
            PostgresRepository::connect(&DatabaseConfig {
                url: with_database(&server_url, &database),
                max_connections: 4,
                run_migrations: true,
            })
            .await
            .expect("connect to the test database and apply the migrations"),
        )
    }

    /// The server URL with its database name replaced.
    fn with_database(url: &str, database: &str) -> String {
        let (base, query) = match url.split_once('?') {
            Some((base, query)) => (base, Some(query)),
            None => (url, None),
        };
        let authority_start = base.find("://").map_or(0, |index| index + 3);
        let path_start = base[authority_start..]
            .find('/')
            .map_or(base.len(), |index| authority_start + index);
        let mut out = format!("{}/{database}", &base[..path_start]);
        if let Some(query) = query {
            out.push('?');
            out.push_str(query);
        }
        out
    }

    fn assert_close(actual: Option<DateTime<Utc>>, expected: DateTime<Utc>, what: &str) {
        let actual = actual.unwrap_or_else(|| panic!("{what} is not set"));
        // Postgres keeps microseconds; chrono keeps nanoseconds.
        assert!(
            (actual - expected).abs() < ChronoDuration::milliseconds(1),
            "{what}: {actual} is not {expected}"
        );
    }

    fn new_item() -> WorkItem {
        WorkItem::from_new(NewWorkItem {
            dedupe_key: Some(format!("pg-concurrency:{}", Uuid::new_v4())),
            title: "Postgres concurrency fixture".to_string(),
            summary: "Fixture".to_string(),
            target_service: None,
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

    /// Runs offline: resolves the migrations exactly as `connect` does.
    ///
    /// sqlx records applied migrations by version number alone. Two files
    /// with one number make startup fail on any database that applied
    /// either of them (`VersionMismatch`), so this must hold for every
    /// commit, with or without a test database.
    #[tokio::test]
    async fn migration_versions_are_unique() {
        let migrator = Migrator::new(migrations_path().as_path())
            .await
            .expect("resolve migrations");
        let mut seen = std::collections::BTreeMap::new();
        for migration in migrator.iter() {
            if let Some(previous) = seen.insert(migration.version, migration.description.clone()) {
                panic!(
                    "migration version {} is used twice: {previous:?} and {:?}",
                    migration.version, migration.description
                );
            }
        }
        assert!(!seen.is_empty(), "no migrations resolved");
    }

    #[tokio::test]
    async fn postgres_work_item_writes_are_versioned_and_conditional() {
        let Some(repository) = repository().await else {
            return;
        };
        let item = new_item();
        repository.upsert_work_item(&item).await.expect("insert");
        let stored = repository.get_work_item(item.id).await.unwrap().unwrap();
        assert_eq!(stored.version, 1);

        // Conditional write against the read version succeeds and bumps it.
        let mut copy = stored.clone();
        copy.progress_pct = 10;
        assert_eq!(
            repository.compare_and_swap_work_item(&copy).await.unwrap(),
            Some(2)
        );
        // The same stale copy is refused the second time.
        assert_eq!(
            repository.compare_and_swap_work_item(&copy).await.unwrap(),
            None
        );

        // Admin hold through PATCH, then a stale executor copy saves.
        let mut executor_copy = repository.get_work_item(item.id).await.unwrap().unwrap();
        repository
            .patch_work_item(
                item.id,
                WorkItemPatch {
                    status: Some(WorkStatus::OnHold),
                    note: Some("admin hold".to_string()),
                    ..WorkItemPatch::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        executor_copy.status = WorkStatus::Success;
        executor_copy.progress_pct = 100;
        repository
            .save_work_item(&mut executor_copy)
            .await
            .expect("merged save");
        let stored = repository.get_work_item(item.id).await.unwrap().unwrap();
        assert_eq!(stored.status, WorkStatus::OnHold);
        assert_eq!(stored.progress_pct, 100);
        assert_eq!(stored.version, executor_copy.version);

        // A stale expected_version is refused with the typed conflict.
        let error = repository
            .patch_work_item(
                item.id,
                WorkItemPatch {
                    execution_approved: Some(false),
                    expected_version: Some(1),
                    ..WorkItemPatch::default()
                },
            )
            .await
            .expect_err("stale expected_version");
        assert!(error.downcast_ref::<WorkItemVersionConflict>().is_some());

        // Claim and release bump the version too.
        repository
            .patch_work_item(
                item.id,
                WorkItemPatch {
                    status: Some(WorkStatus::Scheduled),
                    ..WorkItemPatch::default()
                },
            )
            .await
            .unwrap();
        let before = repository.get_work_item(item.id).await.unwrap().unwrap();
        let claimed = repository
            .claim_work_item_for_execution(item.id, now_for_test(), "pg-test", 60, false, 1_000)
            .await
            .unwrap()
            .expect("claim");
        assert_eq!(claimed.version, before.version + 1);
        assert!(
            repository
                .release_work_item_claim(item.id, claimed.claim_token.unwrap())
                .await
                .unwrap()
        );
        let after = repository.get_work_item(item.id).await.unwrap().unwrap();
        assert_eq!(after.version, claimed.version + 1);
    }

    /// Every migration applies to an empty database through the same path
    /// Conductor uses at startup, and the database records each one as
    /// applied with the checksum of the file in this tree.
    #[tokio::test]
    async fn migrations_apply_to_an_empty_database() {
        let Some(repository) = repository().await else {
            return;
        };
        let migrator = Migrator::new(migrations_path().as_path())
            .await
            .expect("resolve migrations");
        let expected: Vec<(i64, String, Vec<u8>)> = migrator
            .iter()
            .map(|migration| {
                (
                    migration.version,
                    migration.description.to_string(),
                    migration.checksum.to_vec(),
                )
            })
            .collect();
        let rows = sqlx::query(
            "SELECT version, description, checksum, success FROM _sqlx_migrations ORDER BY version",
        )
        .fetch_all(&repository.pool)
        .await
        .expect("read _sqlx_migrations");
        let mut applied = Vec::new();
        for row in rows {
            let version: i64 = row.get("version");
            let description: String = row.get("description");
            let success: bool = row.get("success");
            assert!(
                success,
                "migration {version:04} {description} did not succeed"
            );
            eprintln!("applied {version:04} {description}");
            applied.push((version, description, row.get::<Vec<u8>, _>("checksum")));
        }
        assert_eq!(applied, expected, "applied migrations differ from the tree");
        eprintln!(
            "{} migrations applied cleanly to an empty database",
            applied.len()
        );
    }

    /// Reads and claims return what was stored: listing, lookup by id and
    /// by dedupe key, and both claim paths with the claim lease they set.
    #[tokio::test]
    async fn postgres_work_items_round_trip() {
        let Some(repository) = repository().await else {
            return;
        };
        let now = now_for_test();
        let fixture = |priority: i32, approved: bool, scheduled_for: DateTime<Utc>| {
            let mut item = new_item();
            item.priority = priority;
            item.execution_approved = approved;
            item.scheduled_for = Some(scheduled_for);
            item
        };
        // Due and approved: the only item the scheduled claim may take.
        let due = fixture(50, true, now - ChronoDuration::minutes(1));
        // Approved but not yet due.
        let later = fixture(90, true, now + ChronoDuration::hours(1));
        // Due but not approved.
        let unapproved = fixture(10, false, now - ChronoDuration::minutes(2));
        for stored in [&due, &later, &unapproved] {
            repository.upsert_work_item(stored).await.expect("insert");
        }

        let listed: Vec<Uuid> = repository
            .list_work_items()
            .await
            .expect("list")
            .into_iter()
            .map(|item| item.id)
            .collect();
        assert_eq!(listed, vec![later.id, due.id, unapproved.id]);

        let fetched = repository
            .get_work_item(due.id)
            .await
            .expect("get")
            .expect("stored item is found by id");
        assert_eq!(fetched.dedupe_key, due.dedupe_key);
        assert_eq!(fetched.title, due.title);
        assert_eq!(fetched.priority, 50);
        assert!(
            repository
                .get_work_item(Uuid::new_v4())
                .await
                .expect("get unknown")
                .is_none()
        );

        let key = due.dedupe_key.clone().expect("fixture has a dedupe key");
        let found = repository
            .find_work_item_by_dedupe_key(&format!("  {key} "))
            .await
            .expect("find")
            .expect("stored item is found by its trimmed dedupe key");
        assert_eq!(found.id, due.id);
        for missing in ["pg-concurrency:missing", "   "] {
            assert!(
                repository
                    .find_work_item_by_dedupe_key(missing)
                    .await
                    .expect("find missing")
                    .is_none(),
                "{missing:?} must not match"
            );
        }

        let ttl = 60;
        let lease_end = now + ChronoDuration::seconds(ttl as i64);
        let claimed = repository
            .claim_scheduled_work_items(now, "pg-test", 4, ttl)
            .await
            .expect("claim scheduled");
        assert_eq!(
            claimed.iter().map(|item| item.id).collect::<Vec<_>>(),
            vec![due.id]
        );
        assert_eq!(claimed[0].claimed_by.as_deref(), Some("pg-test"));
        assert_close(
            claimed[0].claim_expires_at,
            lease_end,
            "scheduled claim lease",
        );
        assert!(
            repository
                .claim_scheduled_work_items(now, "pg-test", 4, ttl)
                .await
                .expect("claim scheduled again")
                .is_empty(),
            "a held lease must not be claimed again"
        );

        let direct = repository
            .claim_work_item_for_execution(later.id, now, "pg-test", ttl, false, 4)
            .await
            .expect("claim for execution")
            .expect("a scheduled item without a lease is claimed");
        assert_eq!(direct.id, later.id);
        assert_close(direct.claim_expires_at, lease_end, "execution claim lease");
        assert!(
            repository
                .claim_work_item_for_execution(later.id, now, "pg-test", ttl, false, 4)
                .await
                .expect("claim for execution again")
                .is_none(),
            "a held lease must not be claimed again"
        );
    }

    #[test]
    fn test_database_url_keeps_the_server_and_options() {
        assert_eq!(
            with_database(
                "postgres://u:p@127.0.0.1:5432/conductor?sslmode=disable",
                "t1"
            ),
            "postgres://u:p@127.0.0.1:5432/t1?sslmode=disable"
        );
        assert_eq!(
            with_database("postgres://u:p@localhost", "t2"),
            "postgres://u:p@localhost/t2"
        );
    }

    fn now_for_test() -> DateTime<Utc> {
        crate::models::now_utc()
    }

    /// The breaker reads only the executions of one Refiner build, and never
    /// their large payloads.
    #[tokio::test]
    async fn refiner_version_trials_are_scoped_and_carry_no_payload() {
        let Some(repository) = repository().await else {
            return;
        };
        let item = new_item();
        repository.upsert_work_item(&item).await.expect("insert");
        let execution = |policy: serde_json::Value| WorkExecution {
            status: ExecutionStatus::Failure,
            policy,
            request_payload: json!({"prompt": "large"}),
            latest_payload: json!({"status": "error"}),
            verification: json!({"checks": ["one"]}),
            error: Some("refiner_unreachable".to_string()),
            finished_at: Some(now_for_test()),
            ..WorkExecution::new(
                item.id,
                None,
                DeliveryStage::Development,
                RolloutStrategy::default(),
            )
        };
        let dispatched_to =
            |version: &str| execution(json!({"dispatch_context": {"refiner_version": version}}));
        let trial = dispatched_to("version:2.0");
        for stored in [
            &trial,
            &dispatched_to("version:1.0"),
            &execution(json!({})),
            &execution(json!({"dispatch_context": {"refiner_version": null}})),
        ] {
            repository
                .upsert_work_execution(stored)
                .await
                .expect("insert execution");
        }

        let trials = repository
            .list_refiner_version_trials("version:2.0")
            .await
            .expect("list trials");
        assert_eq!(
            trials.iter().map(|found| found.id).collect::<Vec<_>>(),
            vec![trial.id]
        );
        let found = &trials[0];
        assert_eq!(found.status, trial.status);
        assert_eq!(found.policy, trial.policy);
        assert_eq!(found.error, trial.error);
        assert_close(
            found.finished_at,
            trial.finished_at.expect("fixture has finished"),
            "finished_at",
        );
        for payload in [
            &found.request_payload,
            &found.latest_payload,
            &found.verification,
        ] {
            assert_eq!(payload, &json!({}));
        }
        assert!(
            repository
                .list_refiner_version_trials("version:3.0")
                .await
                .expect("list trials of an unknown build")
                .is_empty()
        );
    }
}
