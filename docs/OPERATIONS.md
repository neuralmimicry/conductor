# Operations

## Prerequisites

- Rust toolchain
- Postgres 15+ reachable from Conductor
- Access to the SwarmHPC Ansible tree
- Access to the mounted NeuralMimicry repository estate if local repo inventory should be enabled
- Network reachability to whichever upstream services you want probed

## Configuration

The default config file is `config/conductor.yaml`.

Important environment variables:

- `CONDUCTOR_DATABASE_URL`
- `CONDUCTOR_ADMIN_TOKEN` (holds `conductor:control`)
- `CONDUCTOR_CUSTOMERS_SESSION_URL`: the Customers `/api/session` URL (for example `http://customers.customers.svc.cluster.local:5010/api/session`); turns on Customers `service_access` auth, see below
- `CONDUCTOR_INTAKE_TOKEN_<CLIENT>` (for example `CONDUCTOR_INTAKE_TOKEN_AMES_DISCOVERY`): a least-privilege work-item intake token, see below
- `CONDUCTOR_INSTANCE_ID`
- `GITHUB_TOKEN` if GitHub organisation inventory enrichment should include authenticated access
- `GAIL_BASE_URL`
- `TRACEY_BASE_URL`
- `CONTINUUM_BASE_URL`
- `REFINER_BASE_URL`
- `AARNN_BASE_URL`
- `AMES_BASE_URL` (AMES web, a native host service; for example `http://<centriq-host>:8096`) and `AMES_BEARER_TOKEN` (a Customers service-account token with `ames:observe`, used only to read `/api/ames/v1/capacity`; health and readiness are probed without it)
- `GRAFANA_BASE_URL`
- `PROMETHEUS_BASE_URL`
- `POSTGRES_CONNECTION_STRING` when the shared estate Postgres instance should be probed independently of `CONDUCTOR_DATABASE_URL`
- `SHARED_STORAGE_MOUNT_PATH` when the shared NFS export is mounted somewhere other than the discovered default path
- Optional bearer token variables for each upstream
- Optional username/password variables for Grafana and Prometheus if the public edge is protected and in-cluster routing is unavailable
- `ATLASSIAN_BASE_URL`
- `ATLASSIAN_USERNAME`
- `ATLASSIAN_API_TOKEN`
- `ATLASSIAN_JIRA_PROJECT_KEY`
- `ATLASSIAN_CONFLUENCE_SPACE_KEY`
- `ATLASSIAN_CONFLUENCE_PARENT_PAGE_ID`

Empty environment variables are normalized away, so leaving a variable unset does not create a broken empty-string URL.

### API authentication

Every `/api/v1/*` route except the public research list needs a caller. Conductor checks, in order:

1. `security.allow_dashboard_without_token: true` admits unauthenticated reads. Keep it off outside development.
2. With no credential source (no `admin_token` and no `customers_session_url`) Conductor **fails closed**: every authenticated route answers 503 and the log says so at startup. `security.insecure_allow_unauthenticated: true` opens the API instead; it is for local development only and is logged as `INSECURE`. Private research projects stay closed even then.
3. The admin token (`CONDUCTOR_ADMIN_TOKEN`), compared in constant time, holds `conductor:control`.
4. An intake token gets 401 here (it is accepted only by `POST /api/v1/work-items`, see below).
5. Any other bearer is checked at `security.customers_session_url` (Customers `/api/session`, the contract the other services use). The identity's `service_access.conductor.access_level` decides (`security.customers_service_key` changes the key):

| Level | May |
|---|---|
| `conductor:observe` | every read: summary, findings, services, topology, work items, executions and the execution stream (`?token=` works for `EventSource`), events, cycles |
| `conductor:use` | observe, plus file **held** work items (`POST /api/v1/work-items`) and add traceability links (`POST /api/v1/work-items/{id}/links`) |
| `conductor:control` | everything the admin token may do: change, approve and execute work items, trigger discovery, planning, execution and link sync, Jira and Confluence linking, maintenance-window decisions, private research projects |

A signed-in identity without the claim, or with too low a level, gets 403 `insufficient_scope: this route needs conductor:<level>`; a token Customers does not recognise gets 401. If Customers is unreachable or answers 5xx the request gets 503 (fail closed); the admin token keeps working. Answers are cached by token digest for `customers_cache_ttl_seconds` (default 30 s, at most 300 s; refusals for at most 2 s), so a revoked grant takes up to that long to apply. The admin token and intake tokens are matched first and are never sent to Customers.

A `conductor:use` caller is held to the intake rules below, without a prefix or tag requirement: the item is recorded with `source: customers:<user>`, its `dedupe_key` is required and is placed in the caller's namespace `customers:<user>:` (a key sent as `docs-typo-1` is stored as `customers:<user>:docs-typo-1`), and it may not be approved, scheduled or exempted from verification. Retries are idempotent in the same way.

Items filed by an intake token or a `conductor:use` caller are **never approved automatically**: neither the automatic-execution path (`policy.require_admin_approval: false`) nor the AI approval loop picks them up. A `conductor:control` caller (or the admin token) approves them with `PATCH /api/v1/work-items/{id}`.

### Agent runs

A program that runs agents reports them to Conductor. Names, kinds, sizes and times only: the contract `docs/schemas/agent-events.v1.schema.json` has no field for a text, a command or a path, and a report with an unknown field is refused as a whole.

| Route | Needs |
|---|---|
| `GET /api/v1/agents`, `GET /api/v1/agents/stream`, `GET /api/v1/agent-runs`, `GET /api/v1/agent-runs/{id}`, `GET /api/v1/agent-runs/{id}/events` | `observe` |
| `POST /api/v1/agent-runs`, `POST /api/v1/agent-runs/{id}/events`, `POST /api/v1/agent-runs/{id}/finish` | `use`; a run takes reports only from the identity that opened it |
| `POST /api/v1/agent-runs/{id}/stop`, `POST /api/v1/agent-runs/stop-all` | `control` |

- The stream takes its token from the `Authorization` header only. While it is open the right to read is checked again every `customers_cache_ttl_seconds`; a right that was withdrawn ends it.
- `?window=15min` (default), `1h` or `run` on the first two routes sets the time that the snapshot covers. It holds the newest 10,000 events of a run and says when older ones were left out.
- `/dashboard/agents` shows the stream: every point is a recorded step, every line a recorded message. A call whose end was never reported is marked so once its agent has answered again or has stopped, or the run is over. `agent-session-reader --session <transcript>` reports a running coding-agent session to it, names and times only; the run is observed and cannot be stopped from the page.
- "Replay" on that page shows the recorded steps of the chosen time again in at most 30 seconds. The badge says "Replay" and how many times faster for as long as it lasts, and the clock shows the time of the picture. Nothing is made up: an agent of which nothing was recorded by then is shown so, and the score stays with the live view.
- A command that goes on in the background is a tool call named `background_job`, from its start until its agent is told of its end or stops it. An idle agent with such a call "waits for a job". If the end is never reported, that stands until the agent or the run ends.
- A stop is a request: the answer to the sender's next report carries `stop_requested: true`, and the sender ends its agents. Only a run opened with `stoppable: true` can be asked.
- Repeated reports are safe: an event counts once, by its `event_id`. Reports may arrive out of order: a task report older than what is known is stored and does not change the state of the task.
- A report is taken or refused as a whole. 400 and 409 mean that one of its events is wrong or cannot be applied; the same report would be refused again, so the sender halves it until that event stands alone and leaves it out (`agent-session-reader` does, and prints how many). 410 means that the run has ended.
- Give each reporting program its own identity and list it in `security.agent_report_only_principals`. It can then do nothing else in Conductor.
- `accepted` in the score means that a check upheld the result, or that the outcome in the challenge ledger is good.
- The worker of a task is the agent that first reported `working` (or that it waits for an input or a sign-in). That agent's check is refused, and so is every check of a task without a known worker.
- All events of a run come from one identity, so "an agent cannot check its own task" is only as true as what that identity reports. A check is called independent (`independent: true`) only when it names a challenge in the ledger that is about this task (`subject_kind: agent_task`, `subject_ref: <run_id>/<task_id>`) and that another identity recorded. Any other check is shown as "checked by" the agent that reported it.

### Work-item intake tokens

A service that only needs to file work items for a human (for example the AMES discovery loop filing hardware-in-the-loop windows) gets an intake token instead of the admin token:

```yaml
security:
  intake_tokens:
    - client_id: ames-discovery
      token: "${CONDUCTOR_INTAKE_TOKEN_AMES_DISCOVERY}"
      dedupe_key_prefix: "ames-hil:"
      required_tags: [human-only]
policy:
  blocked_action_keywords:
    - "human-only"   # keeps the approval loop from approving these items
```

Name the variable `CONDUCTOR_INTAKE_TOKEN_<CLIENT_ID>` (upper case, `-` as `_`). An entry whose variable is unset is disabled. Conductor refuses to start if an entry has no `client_id` (ASCII letters, digits, `-`, `_`, `.`) or no `dedupe_key_prefix`, misspells a field, reuses the admin token, or shares a token with another entry. Token values are compared in constant time and are never logged.

An intake token is accepted only by `POST /api/v1/work-items`, and only when:

- `dedupe_key` starts with the entry's `dedupe_key_prefix` (and is longer than it);
- `execution_approved` and `admin_override` are false;
- `status` is `on_hold` or `planned` (absent means `on_hold`). Neither can run: the executor claims only approved `scheduled` items. `scheduled`, `in_operation` and the terminal states are refused;
- `verification_required` is not false and `validated_stages` is empty;
- `tags` include every `required_tags` entry (case-insensitive, like policy keywords).

Otherwise the request gets 403 and nothing is stored. Conductor records the item with `source: intake:<client_id>`, whatever the request says. A repeat with the same `dedupe_key` returns the stored item unchanged with 200, even if an operator has since approved or edited it, so client retries are safe. If the `dedupe_key` belongs to an item from any other source, the request gets 409 and that item is not touched. Every other route, reads included, answers an intake token with 401. Without a credential source Conductor fails closed (see above); with `insecure_allow_unauthenticated` it is open, but a request that presents an intake token is still held to these rules.

Important discovery controls in `config/conductor.yaml`:

- `discovery.local_repo_root`: local checkout root scanned for repository inventory and service-to-repo matching.
- `discovery.github.enabled`: turns GitHub organisation inventory enrichment on or off.
- `discovery.github.owner`: GitHub organisation or user to inventory.
- `discovery.github.token`: optional PAT used for authenticated inventory and higher rate limits.

Important planning controls:

- `planning.max_prompt_chars`: upper bound for the serialized advisory context sent to Gail (default `12000`).
- `planning.max_repositories`, `planning.max_findings`, and `planning.max_trends`: breadth limits for the advisory view. Conductor still persists complete discovery and finding data.

Planner context is evidence-first: critical/high or service-linked repositories are preferred, findings include their recommendation and evidence summaries, and oversized context is reduced deterministically without slicing invalid JSON. Gail remains an advisory source; Conductor's typed findings, policy gates, validation, and execution records remain authoritative.

Important execution controls in `config/conductor.yaml`:

- `execution.dry_run`: prevents automatic Refiner submission and allows manual preview payload generation.
- `execution.emergency_stop`: halts execution dispatch without disabling discovery or planning.
- `execution.claim_ttl_seconds`: expiry for short-lived dispatch claims used to avoid duplicate multi-instance execution starts.
- `execution.instance_id`: stable identifier written into dispatch claims and events.

Sensitive rollout safety is mandatory for protected platform services,
repositories under the configured GitHub organisation, and configured
protected repository roots.  The policy summary exposes these settings so an
operator can confirm the active contract:

- `safety.enabled`: retained as an explicit configuration signal; protected
  targets cannot bypass the safety transaction by disabling ordinary policy.
- `safety.health_check_timeout_seconds`: timeout for each readiness probe.
- `safety.health_check_window_seconds` and
  `safety.health_check_interval_seconds`: bounded post-rollout health window.
- `safety.max_rollback_attempts`: upper bound advertised to the rollback
  procedure; the default is one deterministic revert attempt per failed
  execution.

For a sensitive execution, Conductor records a fresh baseline before Refiner
is called, requires `canary` or `red_green`, and injects the protected rollout
contract into the Refiner job.  A completed Refiner job is not accepted until
independent validation, the staged rollout evidence, and the post-rollout
health window pass.  If a produced commit is identified and any gate fails,
Conductor submits a rollback job using Refiner's hexadecimal commit-id-only
revert primitive.  The rollback must complete, pass repository verification
and GitHub Actions, and pass a new readiness health window before it is marked
recovered; the original execution remains failed so the unsafe change is not
reported as successful.

Rollback evidence is persisted under the execution's `verification.rollback`
and `latest_payload.safety.rollback` fields and emitted as an
`execution.rollback` event.  A missing baseline, missing service endpoint,
missing commit identity, failed rollback, or failed recovery probe is a hard
failure requiring operator attention.  Use `execution.dry_run` to inspect the
contract without contacting Refiner or changing a repository.

The background control loop is intentionally single-owner for its internal
stages: a successful discovery snapshot enables planning, then approval and
execution are considered in order. This prevents planning against a snapshot
that is still being replaced and avoids two scheduler ticks submitting the
same ready work. Refiner, Tracey, Atlassian, and other external synchronizers
remain independent asynchronous loops.

Conductor exposes process-local control-loop telemetry at `GET /metrics`:

- discovery, planning, approval, and execution outcomes
- total and maximum cycle duration
- non-terminal work queue depth
- claimed work and claim-conflict counters

Prometheus should scrape this endpoint so the telemetry survives Conductor
restarts in the time-series store; the counters themselves are deliberately
not persisted in the application database.

Planner retry controls in `config/conductor.yaml`:

- `planning.failed_item_retry_max_attempts` (default `2`): consecutive failed executions of one work item, counting the first attempt, after which the planner stops reopening it. The count resets after a successful execution. An admin can reopen the item with `PATCH /api/v1/work-items/{id}` and `{"status": "planned"}`. `0` disables automatic reopening.
- `planning.failed_item_retry_backoff_seconds` (default `21600`): delay before the first retry. Each further consecutive failure doubles it.
- `planning.failed_item_retry_max_backoff_seconds` (default `604800`): ceiling for that delay.

The planner compares a recommendation with its work item by scope: title, target service, dependencies and the plan with live measurements removed (numbers, `headline`, `metrics`, `sample_count`). Drifting evidence such as Postgres utilisation therefore no longer clears an approval or reopens a failure on every planning cycle. A scope change on a failed item refreshes it, but the item reopens only when the retry policy allows it.

Important delivery controls in `config/conductor.yaml`:

- `delivery.auto_advance`: automatically promotes a successfully verified work item to the next stage.
- `delivery.require_uat_before_production`: keeps production gated behind validated UAT unless explicitly relaxed.
- `delivery.production_canary_percentage`: percentage written into canary rollout payloads sent to Refiner.
- `delivery.dora_window_days`: rolling window used for DORA metrics in the summary API and dashboard.

Important validation controls in `config/conductor.yaml`:

- `validation.enabled`: turns Conductor's own checks on or off: the self-test, and the checks of a job's change if `run_on_changes` is set too.
- `validation.run_on_changes` (default `false`): also runs the project's checks on the change that a job produced, inside Conductor's own container. By default Conductor runs no code of a job. It takes the proof of a change from GitHub's checks.
- `validation.require_success`: fails the execution when Conductor's own checks report a failed or timed-out command.
- `validation.allow_missing_tooling`: records missing local toolchains as `unavailable` instead of failing immediately.
- `validation.timeout_seconds`: per-command timeout for local validation commands, also applied to each git step of the checkout.
- `validation.workspace_root` (default `/app/data/validation-workspaces`): writable directory for the per-execution checkout of the commit Refiner produced. Validation runs there, never in the read-only estate mount, and each checkout is removed afterwards.

With `validation.run_on_changes`, independent validation checks out the exact change Refiner reported: the commit from `repo_info.commit_sha` (or the reported or requested work branch) is taken from the estate mount when it is already there, otherwise fetched with `--depth 1` from the reported `repo_url`. Only `https://` remotes and local paths are fetched; `github.com` fetches use `discovery.github.token` (`GITHUB_TOKEN`) through git's environment configuration, so private repositories need that token to have `contents: read`. The report records `validated_commit`, `validated_ref` and `checkout_source`. With `validation.require_success`, validation fails closed when Refiner reported no commit or branch, or when the checkout fails. The Conductor self-test is the one exception: it validates the mounted Conductor checkout itself.

How a Refiner job counts:

| Refiner's answer (`GET /api/jobs/{id}`) | Execution | Work item |
|---|---|---|
| `completed`, a pushed change, and workflow runs of exactly that commit, all ended in success | `success`, if Conductor's own checks pass too or are off | stage validated, next stage |
| `failed`, `cancelled`, `stopped`, a failed stage, or checks that failed | `failure` | bounded retry, and rollback for protected targets, as before |
| `not_proven`; `completed` although no build of exactly the pushed commit ran, or GitHub gave no successful verdict; `completed` without a change, in the development stage always and in later stages while Conductor's own checks are off; an ended job in any state that Conductor does not know | `blocked`, `verification.not_proven` holds the reason | on hold, approval used up, stage not validated, no retry, no rollback |
| `queued`, `running`, `paused` | goes on | the job has not ended, also when it has an end time or an exit code |

Conductor gives up on a job that shows no progress for longer than any finished run of the same repository and workflow took (until there is one: `execution.job_timeout_seconds`). Refiner shows nothing while it waits for the builds of a pushed change. So at that limit Conductor asks GitHub whether a run of exactly that commit has not ended yet, and goes on if so. If none runs, or GitHub gives no answer, Refiner has the same time once more before the execution ends as timed out. GitHub is asked with `discovery.github.token`; a private repository needs `actions: read`.

An item that is held for lack of proof is not approved by automatic execution or by the AI review, because another run would end the same way. Look at the branch first. Then approve the item to run it again, or set its state yourself.

Refiner reports `not_proven` with an end time and an exit code other than 0, so that an older Conductor reads a failure and never a verified change. `repo_info.github_actions.succeeded` is then empty. `repo_info.base_commit_sha` is set only when a change was pushed.

Programs that Conductor starts (`git`, `ssh`, `gh` and the checks) get a short list of its environment variables, `PASSED_ON` in `src/child.rs`: where programs and their files are, the language, the time zone, the certificates and the Rust tools. A caller adds a credential only for the one program that needs it. If such a program needs a proxy, set the proxy in that program's own settings. On Linux, Conductor also hides its own environment from other programs of the same user. To try this on an image: `bash scripts/test-image-environment.sh <image>`.

- `validation.max_commands`: upper bound on discovered project-native validation commands per execution.

Important Atlassian controls in `config/conductor.yaml`:

- `integrations.atlassian.enabled`: enables native Jira/Confluence lifecycle operations and periodic sync.
- `integrations.atlassian.timeout_seconds`: request timeout for Jira and Confluence API calls.
- `integrations.atlassian.sync_interval_seconds`: background refresh cadence for Atlassian-backed traceability links. Set to `0` to disable background sync.
- `integrations.atlassian.jira_project_key`: default Jira project used when the Jira link API is called without an explicit project.
- `integrations.atlassian.jira_issue_type`: default Jira issue type for native issue creation.
- `integrations.atlassian.confluence_space_key`: default Confluence space used for native page publication.
- `integrations.atlassian.confluence_parent_page_id`: optional parent page used when Confluence pages are created.

Important Refiner and Tracey sync controls in `config/conductor.yaml`:

- `integrations.refiner.sync_interval_seconds`: background cadence for Refiner-backed traceability enrichment. Set to `0` to disable job/workspace/requirements sync.
- `integrations.tracey.sync_interval_seconds`: background cadence for Tracey-backed runtime, rollout, rollback, and incident-signal sync. Set to `0` to disable runtime correlation refresh.
- `CONTINUUM_BASE_URL`: may point either at the native Continuum root or the public monitoring path. Conductor now normalises the NeuralMimicry public edge to `/services/health/monitoring` automatically when needed and reuses Continuum for Tracey fleet, analytics, and assessment correlation.
- `REFINER_BASE_URL`: may stay unset for in-cluster execution, but when public routing is required Conductor now prefers `https://refiner.neuralmimicry.ai`, then the shared `https://api.neuralmimicry.ai` edge, then the discovered service URL.
- `integrations.grafana`: probes Grafana health plus dashboard/datasource inventory and will fall back from the public edge to the discovered cluster URL when needed.
- `integrations.prometheus`: probes Prometheus runtime and target coverage so service-specific scrape failures can become improvement findings.
- `integrations.postgres.connection_string`: optional dedicated shared-instance DSN; when unset Conductor falls back to `CONDUCTOR_DATABASE_URL`.
- `integrations.shared_storage.mount_path`: optional mounted shared-storage root. Set this explicitly when Conductor runs outside the storage host or when the NFS export is mounted at a non-default path.
- `integrations.shared_storage.probe_timeout_seconds` (default `10`): deadline for the stat/statvfs calls on that mount. They run on a dedicated probe thread, so a hard NFS mount whose server is gone no longer blocks the async runtime or discovery. Past the deadline the storage is reported unreachable. While a timed-out call is still stuck, later probes of the same path fail fast instead of starting more threads.
- `discovery.probe_deadline_seconds` (default `60`): overall deadline for one service probe, on top of the per-request `discovery.service_timeout_seconds`. A probe that exceeds it reports the service unreachable.

## Running Locally

```bash
export CONDUCTOR_DATABASE_URL=postgres://conductor:conductor@127.0.0.1:5432/conductor
export CONDUCTOR_ADMIN_TOKEN=change-me   # without a credential source the API answers 503
cargo run -- --config config/conductor.yaml
```

## Running In A Container

```bash
docker build -t conductor .
docker run --rm -p 8091:8091 \
  -e CONDUCTOR_DATABASE_URL=postgres://conductor:conductor@host.docker.internal:5432/conductor \
  -e CONDUCTOR_ADMIN_TOKEN=change-me \
  conductor
```

## Admin Workflow

1. Open `/dashboard`.
2. Load the admin token, or a Customers token whose identity holds `conductor:observe` or higher (reads) or `conductor:control` (approvals and triggers). The dashboard keeps it in `sessionStorage` for that tab only (it is cleared when the tab closes; a token left in `localStorage` by an older dashboard is removed on load), so it has to be entered again in a new tab.
   - The dashboard page and scripts are served with a strict Content-Security-Policy (`script-src 'self'`, no inline script, `object-src 'none'`, `frame-ancestors 'none'`). Its scripts are `assets/dashboard-render.js` (escaping renderers, served at `/dashboard/render.js`) and `assets/dashboard.js` (`/dashboard/app.js`); both are compiled into the binary. Render any external or LLM-generated value through the `html` tagged template in `dashboard-render.js`; `scripts/dashboard-render.test.mjs` feeds hostile values through every renderer.
3. Inspect the topology and queue.
4. Trigger discovery or planning on demand when upstream state changes.
5. Review typed findings through the API before approving or reprioritising downstream work.
6. Reprioritize, schedule, or override planner-generated work items.
   - Edits are safe while the loops run: a hold (`status: on_hold`), abort (`status: aborted`) or de-approval (`execution_approved: false`) made during an AI review or an execution is never overwritten by that review or execution. Send `expected_version` (from the item you read) to make the edit fail with 409 instead of applying to a newer state.
7. Use `execution.dry_run` for preview-only validation and `execution.emergency_stop` for immediate execution halt.
8. Promote work through `development`, `testing`, `integration`, `integration_testing`, `uat`, and `production` instead of treating execution as a single undifferentiated step.
9. Keep production work on `canary` or `red_green`; `direct` production rollout is blocked by policy.
10. Use `GET /api/v1/work-items/{id}/traceability` when you need the finding, evidence, execution, and validation chain in one response.
11. Use `POST /api/v1/work-items/{id}/links` to persist manual Jira, Confluence, build, incident, or rollout references back into Conductor once external systems have been updated.
12. Use `POST /api/v1/work-items/{id}/links/jira` to create or dedupe a Jira issue natively from the selected work item.
13. Use `POST /api/v1/work-items/{id}/links/confluence` to publish or refresh a Confluence page natively from the selected work item.
14. Use `POST /api/v1/work-items/{id}/links/sync` or `POST /api/v1/links/sync` to refresh Refiner, Tracey, Jira, and Confluence state back into persisted traceability links.
15. Use `GET /api/v1/traceability/graph` when you need the estate-level evidence path from service/repository finding through work item, execution, rollout, swarm runtime evidence, and external references.

## Failure Modes

- Discovery failures usually indicate missing Ansible paths or malformed playbook data.
- Repository inventory failures usually indicate a missing mounted repo root or GitHub API/auth issues; discovery still records a partial-success run in those cases.
- Finding generation failures usually indicate schema drift between persisted snapshots and planner expectations; planning will fail loudly rather than queue evidence-free work.
- Probe failures are classified into degraded, unreachable, or missing states based on the upstream error signature.
- Migration failures usually indicate a bad database URL, insufficient permissions, or startup from a directory that does not contain `migrations/`.
- Workload recovery, host recovery and maintenance-window planning read only their own event types (newest 5 000 each). Unrelated event volume no longer makes their history look incomplete. If one of them does reach 5 000 events, that loop stops scheduling new actions or proposals, and maintenance decisions return 409, until an operator reviews and prunes the history.
- If a Conductor instance exits after claiming a work item but before starting execution, the claim expires after `execution.claim_ttl_seconds` and the item becomes runnable again.
- If Conductor stops (restart, crash, redeploy) after it submitted a Refiner job, the execution keeps a resume context (`request_payload.conductor_resume`: required checks, protected-rollout contract and baseline, owning process). Once the execution has had no heartbeat for `execution.claim_ttl_seconds`, the next execution cycle of a new process resumes it: it emits `execution.resumed`, re-attaches to the Refiner job (which may already be finished) and runs the normal pipeline of independent validation, health window, rollback and promotion. Executions that never reached Refiner, executions submitted before this behaviour existed, and stuck executions of the running process are still reconciled as failed. Resumed executions count against `execution.max_concurrent_executions` and are finished before new work is claimed.

## Verification

Run these checks before shipping changes:

```bash
cargo fmt
cargo check
cargo test
node --test scripts/*.test.mjs
```

The Postgres-backed storage tests (`storage::postgres::tests`) run only when `CONDUCTOR_TEST_DATABASE_URL` points at a disposable database; they apply every migration first. For example:

```bash
podman run -d --rm --name conductor-test-pg --network host \
  -e POSTGRES_PASSWORD=conductor-test -e POSTGRES_DB=conductor \
  docker.io/library/postgres:16-alpine -c port=55432 -c listen_addresses=127.0.0.1
CONDUCTOR_TEST_DATABASE_URL=postgres://postgres:conductor-test@127.0.0.1:55432/conductor \
  cargo test storage::
podman stop conductor-test-pg
```

For a live local verification after startup:

```bash
curl -s -H "authorization: Bearer ${CONDUCTOR_ADMIN_TOKEN}" \
  http://127.0.0.1:8091/api/v1/summary | jq '.delivery_stage_totals, .rollout_strategy_totals, .external_reference_totals, .dora_metrics'

curl -s -H "authorization: Bearer ${CONDUCTOR_ADMIN_TOKEN}" \
  http://127.0.0.1:8091/api/v1/services | jq '.services[] | {service_key, deployment_environment, health}'

curl -s -H "authorization: Bearer ${CONDUCTOR_ADMIN_TOKEN}" \
  'http://127.0.0.1:8091/api/v1/work-items?limit=100&offset=0' | jq '.work_items[] | {title, delivery_stage, rollout_strategy, validated_stages, status}'

curl -s -H "authorization: Bearer ${CONDUCTOR_ADMIN_TOKEN}" \
  http://127.0.0.1:8091/api/v1/work-items/${WORK_ITEM_ID}/traceability | jq '.traceability | {work_item: .work_item.title, finding: .finding.finding_key, independent_validation: .independent_validation}'

curl -s -H "authorization: Bearer ${CONDUCTOR_ADMIN_TOKEN}" \
  -H "content-type: application/json" \
  -d '{"system":"jira","reference_type":"bug","reference_key":"KAN-5","status":"To Do"}' \
  http://127.0.0.1:8091/api/v1/work-items/${WORK_ITEM_ID}/links | jq '.link'

curl -s -H "authorization: Bearer ${CONDUCTOR_ADMIN_TOKEN}" \
  -H "content-type: application/json" \
  -d '{"issue_type":"Bug"}' \
  http://127.0.0.1:8091/api/v1/work-items/${WORK_ITEM_ID}/links/jira | jq '.result | {upstream_action, reference_key: .link.reference_key, status: .link.status}'

curl -s -H "authorization: Bearer ${CONDUCTOR_ADMIN_TOKEN}" \
  -H "content-type: application/json" \
  -d '{}' \
  http://127.0.0.1:8091/api/v1/work-items/${WORK_ITEM_ID}/links/confluence | jq '.result | {upstream_action, page_id: .link.reference_key, title: .link.title}'

curl -s -H "authorization: Bearer ${CONDUCTOR_ADMIN_TOKEN}" \
  -H "content-type: application/json" \
  -d '{"systems":["refiner","tracey","jira","confluence"]}' \
  http://127.0.0.1:8091/api/v1/work-items/${WORK_ITEM_ID}/links/sync | jq '.sync | {synced_systems, errors, links}'

curl -s -H "authorization: Bearer ${CONDUCTOR_ADMIN_TOKEN}" \
  http://127.0.0.1:8091/api/v1/traceability/graph | jq '.graph | {node_totals, relationship_totals, edges: (.edges | length)}'
```

For the current NeuralMimicry public edge, successful Tracey swarm sync depends on either:

- a reachable `CONTINUUM_BASE_URL`, or
- discovery exposing the existing Continuum monitoring path and token.

Successful Refiner public-edge sync depends on either:

- `https://refiner.neuralmimicry.ai` being live on vega, or
- the shared `https://api.neuralmimicry.ai` edge still fronting the same Refiner instance.

## Safe Extension Path

When extending Conductor toward autonomous self-improvement, keep the stages explicit:

1. Discover and observe.
2. Plan and queue.
3. Require approval or policy gates.
4. Execute through Refiner or another controlled worker.
5. Verify results.
6. Record the outcome.

Skipping those boundaries would make the system harder to audit and harder to secure.
