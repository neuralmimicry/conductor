# Estate MCP and agentic interfaces

This is a living ExecPlan. It follows the estate ExecPlan format defined in `aarnn_rust/.agent/PLANS.md`: keep `Progress`, `Surprises & Discoveries`, `Decision Log` and `Outcomes & Retrospective` current while work proceeds, and leave the plan in a state from which a new session can see what is done, what is safe to run, what remains and which owner decision blocks progress.

It lives in Conductor because Conductor is the estate control plane: it owns findings, work items, approvals and delivery governance, and it is the first service to become an agent under this plan.

## 1. Purpose and observable outcome

Owner directive, 11 Dec 2026 (verbatim):

> "enhance all neuralmimicry products and infrastructure services to have mcp/agentic interfaces. the aim will be that agents, such as claude code for example, can interface/manipulate the applications. example might be Conductor via a Gail provided mcp agent/skill might more intelligently request code enhancements via refiner rather than static/fixed code only doing fixed workflows...adding intelligence across the whole solution... and perhaps, when aarnn shared system neural network is intelligent enough then it may become the core AGI solution managing via mcp"

When this plan is complete:

1. Every deployed NeuralMimicry product and every infrastructure control surface that an agent should operate has a Model Context Protocol (MCP) interface. The tools, resources and prompts are generated from, or call, the same code paths as the existing REST/gRPC/CLI API. There is no parallel business logic.
2. An external agent such as Claude Code, running on a developer laptop, connects to one endpoint (the Gail MCP hub) or to a single service. It authenticates as a Customers identity and sees exactly the tools its `service_access` grants allow. Read-only use works without ceremony. Anything that can disrupt, spend money, change identity or security, delete data or publish stops at a human approval gate.
3. Gail serves the estate's MCP hub: one registry and gateway that aggregates service tools, applies policy, audits control actions to nmchain and serves higher-level skills (multi-step agent workflows built on primitive tools).
4. **First vertical slice (the owner's example).** Conductor acts as an agent. It loads Gail's `request-code-enhancement` skill and uses Refiner's MCP tools to plan, submit and track solver jobs from its findings and work items, instead of the fixed plan, estimate, submit and poll pipeline in `src/executor.rs`.
5. The AARNN shared brain has a staged, sandboxed path from observing tool results to proposing actions over MCP. It starts propose-only. Measurable competence gates decide each widening, and the owner approves every one.

Observable checks at the end of the first slice:

- `claude mcp add --transport http nm-hub <hub-url>/mcp` then `/mcp` in Claude Code lists `conductor.*`, `refiner.*` and `gail.*` tools filtered by the caller's scopes.
- The Conductor dashboard shows an agentic execution trace for a canary work item: skill loaded, tools called, approval requested and granted, Refiner job and draft PR linked, independent validation result.
- nmchain holds one `agent_action` event for every use-level or higher call in that trace.

## 2. Authority and traceability

Owner authority:

- **11 Dec 2026:** this directive.
- **Related standing directives** (from the operator notes; restated here so the plan stands alone):
  - estate audit (29 Nov): best practice, parallel, non-blocking, documented, tested;
  - Refiner agentic direction (10 Dec): Gail supplies model-side agent primitives; Refiner owns the agent loop; Gail is not the agent runtime because it also runs trading;
  - quiet restart policy (10 Dec): no unattended production restarts; restart only when quiet and failover will pick up the work;
  - Gail priority over NAO on the shared brain (8 Dec): never loosen the mirror hold or trade Gail latency for robot work;
  - biomimicry, not simplification (9 Dec), and AARNN learns by experience through wave dynamics (24 Nov);
  - commercial hosted-brain product (28 Nov): reuse existing services; no public go-live or real payments without review;
  - live trading authority (1 Dec): trading policy changes stay with the owner.

External specifications, checked 11 Dec 2026. Re-check them at the start of each milestone, because the protocol moves quickly.

- **MCP specification revision `2026-07-28`** (https://modelcontextprotocol.io/specification/2026-07-28).
  - **Stateless protocol.** Per-request `_meta` carries protocol version, client info and capabilities. There is no `initialize` handshake; `server/discover` is mandatory. Servers do not initiate JSON-RPC requests.
  - **Transports:**
    - stdio;
    - Streamable HTTP: one POST per message, JSON or request-scoped SSE reply, `MCP-Protocol-Version` and `Mcp-Method` headers.
  - **Compatibility.** Legacy (handshake-based, `2025-11-25` and earlier) and dual-era servers are defined. A dual-era server serves both.
  - **Authorization** for HTTP transports:
    - MCP servers are OAuth 2.1 resource servers and MUST publish RFC 9728 Protected Resource Metadata.
    - Authorization servers publish RFC 8414 or OIDC discovery.
    - Clients MUST send RFC 8707 `resource`, and servers MUST validate the token audience.
    - Client registration: client ID metadata documents are preferred, pre-registration is allowed, and dynamic client registration is deprecated.
    - The RFC 9207 `iss` check applies.
    - Token passthrough is forbidden: a server "MUST NOT accept or transit any other tokens".
    - `insufficient_scope` triggers step-up, and servers MUST honour scope hierarchies.
  - **stdio servers** SHOULD take credentials from the environment instead of using OAuth.
- **MCP extensions:**
  - **Tasks** (`io.modelcontextprotocol/tasks`): durable handles for long-running work.
  - **Skills over MCP** (`io.modelcontextprotocol/skills`, SEP-2640 Final):
    - A skill is a `SKILL.md` plus supporting files.
    - Discovery is through `skills/list` and `skills/get`, with files served through `resources/read`.
    - Manifests carry SHA-256 digests, and approval binds to the manifest.
    - The host, that is the requesting agent, executes the skill, not the server.
- **SDKs:**
  - official Rust SDK `rmcp` 3.13.0 (github.com/modelcontextprotocol/rust-sdk);
  - official Python SDK `mcp` 2.3.0 (Python 3.10 or later);
  - no official C++ SDK; see the NMC decision D-007.

Estate contracts this plan builds on, or amends:

- The Customers `service_access` contract: levels `none < request < observe < use < control`; catalogue and grants in `customers/customers_service/authorization.py`.
- Conductor `docs/TARGET_ARCHITECTURE.md`, lines 59-61, gives "MCP/tool execution" and the "MCP runtime / external servers" to Refiner. The Gail README ("Jobs, UI, RAG, MCP ... Owns" for Refiner) and `gail/MIGRATION_AUDIT.md` line 18 say the same. Decision D-001 amends this boundary: Refiner keeps its MCP *client* gateway and its coding-agent loop, and Gail gains the estate MCP *hub*. Update both documents when D-001 is accepted.

## 3. Prerequisites and phase boundary

This PR is documentation only:

- no code changes, no builds, no production calls;
- every inventory fact comes from the committed default branches listed in section 5.1.

Each milestone in section 9 names its own prerequisites. The cross-cutting ones:

- **gail #52 (merged as b18b65d):** native `tools` / `tool_calls` passthrough, `json_schema`, thinking control, `/v1/models` capabilities, session affinity and per-provider `workloads` allow-lists. Every agent loop in this plan uses these primitives.
- **rag_demo #24 (open):** `SOLVER_EXECUTOR=agent`, Refiner's observe-act solver loop with policy-tamper guards and repo-aware verification. The first slice submits to this executor, not the batch planner.
- **conductor #42 (open):** least-privilege intake tokens that can only file held, unapproved work items. Its semantics become the `conductor.work_item_file` tool.
- **nmc #52 (open):** planned host maintenance (drain, maintain, rejoin) through `swarmhpc-host-maintenance`. Infrastructure restart tools build on it.
- **aarnn_rust #56 (open):** authenticated gRPC control plane.
- **aarnn_rust #111 (open):** several isolated networks in one distributed engine. Required by the AGI sandbox in section 8.
- **Milestone M0's hardening items** must land before any MCP endpoint is reachable beyond loopback, because MCP makes existing auth gaps easier to exploit.

## 4. Scope and explicit non-goals

In scope:

- Deployed products: Refiner, Gail, Conductor, NMC, Customers, Billing, nmstt, nmchain, Tracey, AARNN (aarnn_rust, including AMES, FPAA gateway and Explorer), Aria, the business suite (Cora, Foresight, Verity, Relay), Evelyn, Webots/simulation, NMIDE.
- OctoBot, as a target that agents must *not* operate directly.
- The infrastructure control surfaces in swarmhpc: k3s tenants, Slurm and the Gail training dispatcher, llama.cpp/Ollama and the Gail pool and rotation, the quiet-restart and host-maintenance hooks, observability, backups, mail, the vega edge, the Customers authz-url and GitHub runners.

Non-goals:

- Replacing REST, gRPC or CLI surfaces. MCP is an additional, generated or aligned surface over the same handlers.
- Any agent path that bypasses an existing gate. Examples: Billing's password re-entry for grants and transfers; NMC power-control preflight evidence; Conductor's protected-target policy; Relay's exact-plan approval; OctoBot's NetworkPolicy and edge method allowlist.
- Trading policy. Gail trading gates, live enablement, horizons, costs and OctoBot orders stay with the owner and are hard-denied to agents (section 6.5).
- Public go-live (DNS, edge vhost, website copy) and real payments. These need the owner's explicit go-ahead (D-005).
- Making Gail an agent runtime. Gail serves the hub, skills and model primitives; agent loops run in the requesting agent (D-002).
- Building an AGI now. Section 8 defines a staged, gated path only.
- Out-of-scope repositories (section 5.5).

## 5. Repository orientation and inventory

### 5.1 Survey basis

The survey read only committed content. Four read-only survey agents and the plan author read `origin/main` (or `origin/HEAD`) after `git fetch` on 11 Dec 2026; no checkout was modified. Commits:

| Repo | Commit | Repo | Commit |
|---|---|---|---|
| conductor | 25c190c | rag_demo (Refiner) | c80ab9e |
| gail | b18b65d | customers | 9c9ec91 |
| billing | 99c0c8b | nmchain | fb09e4f |
| tracey | f77c168 | nmstt | 2ca4a2e |
| nmc | a6d1e87 | aarnn_rust | 49d9b82a |
| aarnn | 02e9b2f | swarmhpc | 59180e8 |
| OctoBot-refiner | 0b0c27057 | aria / cora / foresight / relay / verity | 684361a / ec7b601 / 0599ac0 / 9be4176 / 0d1bf2d |
| evelyn | 46b4424 | simulation_environment | c680567 |

Paths below are repository-relative. Line numbers are as of those commits; re-verify them before editing.

### 5.2 MCP and agent plumbing that already exists

| Where | What it is | Notes for this plan |
|---|---|---|
| **Refiner** `refiner/integrations/mcp/client.py:187-239`; gateway routes `refiner_routes/jobs.py:110-135`; handlers `refiner/runtime/refiner_web.py:17061-17200` | An MCP **client** gateway: per-owner registry (file or Postgres), `/api/mcp/servers[/{name}/{tools,call,resources,resource}]`, admin-only, URL allowlist `mcp_url_allowed` (`refiner/runtime/security_utils.py:183`, `REFINER_MCP_PRIVATE_URLS`) | Pre-spec, minimal JSON-RPC client: `initialize` sends `{"client": ...}`; no `notifications/initialized`, `Mcp-Session-Id`, SSE handling, protocol-version header or `server/discover`. Replace it with the official Python SDK client and keep the REST API (M1). |
| **Refiner** `assistant_pipeline/security/tool_guard.py` | Regex classifier for assistant tool use (unsafe verbs, safe verbs) | Keep as defence in depth only. Authority moves to the declared per-tool policy (section 6.5). |
| **Relay** `src/lib.rs:198-370` | Approval-gated client of Refiner's MCP gateway. It requires a Conductor work item with `execution_approved`, `status=in_operation` and `plan.relay_operation` exactly equal to the operation (`approval_matches`). It writes a durable receipt before dispatch and treats any failure as `reconciliation_required`, with no automatic write retries. | The estate's best existing pattern for exact-operation approval. The hub's approval binding (section 6.5) generalises it. Relay `/v1/actions` stays the only business-suite write path. |
| **NMIDE task-broker** (swarmhpc `apps/neuralmimicry-ide/services/task-broker/server.mjs:80-91`, `mcp-handler.mjs`) | Hand-rolled MCP server at `POST /mcp`, bearer service token, protocol `2024-11-05`/`2025-03-26` only. Tools `remote_task.{submit,status,result,cancel}`; the runner workflow and trusted-ref allowlist is in `continuum-actions-api.mjs`. | Register it in the hub (M5). Make it dual-era later. |
| **NMIDE agentd** (`apps/neuralmimicry-ide/images/agentd/entrypoint.sh`) | Runs `codex app-server --stdio`; Codex is the MCP client of the task-broker (`[mcp_servers.neuralmimicry_tasks]`) | Codex sessions can use the hub the same way. |
| **Gail** `src/agentic.rs` (#52) | Model-side agent primitives: native tools, `json_schema`, thinking, capabilities, session affinity, `orchestration.native_tools_workloads`. Trading keeps text emulation and `json_object`. | All agent loops in this plan call Gail `/v1/chat/completions` with these primitives. |
| **OctoBot** `packages/tentacles/Services/Services_bases/gpt_service/gpt.py` (`mcp==1.27.2`) | A real stdio MCP client. Its `_discover_octobot_mcp_tools` imports `tentacles.Services.Interfaces.mcp_interface`, which is absent, so the path is dead. | Keep it disabled. Never connect OctoBot's LLM evaluators to estate tools (D-010). |
| **Verity** `examples/fixture-customers.rs` | Offline test fixture that fakes Customers, Conductor and Refiner's MCP call endpoint | Reuse it for hub and Relay integration tests. |
| **swarmhpc** `host_vars/spirit.yml:802-804`, `continuum_refiner_business_contract_site.yml`, `tests/fixtures/business-platform-mcp.cjs` | Refiner's approved read-only private MCP source (`platform_health`) and its canary | Precedent for allowlisted, read-only private MCP servers. |
| swarmhpc `containermcp/` | **Not** Model Context Protocol. "MCP" means "Master Control Program": a legacy FastAPI and Podman scaler with no auth dependency, not deployed by Ansible. | Out of scope. Do not confuse the two in the registry. |

Survey result: **no product or infrastructure repository exposes an MCP server today**, apart from the NMIDE task-broker.

### 5.3 Product inventory

Risk classes, used throughout:

| Class | Meaning |
|---|---|
| **R0** | Read-only. |
| **R1** | Reversible change. |
| **R2** | Disruptive restart or deploy, including anything that interrupts the shared brain, Gail, Slurm jobs or a host. |
| **R3** | Financial: trading, billing, payments, paid compute. |
| **R4** | Identity or security. |
| **R5** | Data deletion or irreversible write. |
| **RP** | Public publishing or outbound mail. |

Levels are the Customers `service_access` levels. **Proposed exposure** says what this plan puts behind MCP:

- **R0 auto**: read-only, no approval;
- **gated**: human approval bound to the exact operation;
- **deny**: never through MCP; the owner uses the existing UI or CLI.

| Service | Lang / framework | Current API surface (definition) | MCP / tool code today | Auth in front | Agent actions (observe / use / control) | Risk | Proposed exposure |
|---|---|---|---|---|---|---|---|
| **Refiner** (`rag_demo`) | Python 3, Flask | About 72 documented paths in `openapi_refiner.yaml`. Routes in `refiner_routes/*.py`: jobs, workspace and editor, tasks, logs and stream, estimate, `/api/execution/plan` (`refiner_routes/assistant.py:32`), assistant/RAG, MCP gateway, sessions, refunds. Plus the `refiner` CLI. | MCP client gateway (5.2). Solver agent loop in #24. | Customers session or bearer via `_current_user`; `refiner:use` / `refiner:control` (`refiner_web.py:11565`, `:14316`); MCP gateway admin-only | **Observe:** capabilities, jobs, job detail and logs, requirements progress, workspace (branch/commit/PR). **Use:** execution plan, estimate, submit solver job, cancel own job. **Control:** delete jobs, register MCP servers, refunds | R0; R1 (plan, estimate, submit: branch/PR plus compute); R3 (refunds); R5 (delete) | Observe R0 auto; plan/estimate/submit/cancel are slice tools (gated in canary); refunds deny; delete deny |
| **Gail** | Rust, axum | `src/app.rs:185-290`: `/v1/chat/completions`, `/v1/responses`, `/v1/llm/*`, `/v1/models`, `/v1/aer/{encode,decode}`, `/v1/neuromorphic/*`, `/v1/status/*`, `/v1/model-rotation[/plan,/gate]`, `/v1/elm/*`, `/v1/numerical/predict`, `/v1/trading/*`, `/v1/internal/aria/assess`. Roles `serve`, `mirror-worker`, `trainer-worker`, `model-rotator`, `elm-trainer-worker` (`src/main.rs:29`). | `src/agentic.rs` model primitives. No MCP; README defers MCP to Refiner. | Static per-client bearer tokens with route scopes `health, llm, neuromorphic, aer, status, trading, trading_admin` (README "Security Model"); trading writes also need `trading.admin_client_ids`; the trading dashboard uses Customers `gail_trading` | **Observe:** models and capabilities, orchestration, training, rotation status/plan/gate, governance, ELM, trading status/portfolio/positions/history/logs. **Use:** AER encode/decode, numerical predict. **Control:** trading pause/resume/override/config/evaluate, rotation apply | R0; R2 (rotation apply); R3 (all trading writes) | Observe R0 auto (trading reads need `gail_trading:observe`); trading writes deny (D-010); rotation apply gated (owner only) |
| **Conductor** | Rust 2024, axum 0.8, sqlx/Postgres | `src/app.rs:58-153`: summary, findings and evidence/provenance, repositories, services, topology, traceability, events, executions and stream, work-items (CRUD, policy-preview, links, execute), research projects, cycles, discovery/planning triggers, host-recovery, maintenance-window decisions | None (TARGET_ARCHITECTURE defers MCP to Refiner) | **Single static admin token** (`src/service.rs:131-181`): plain `==` compare, fails open when unset; ingress authz `conductor` observe. Intake tokens in #42. | **Observe:** everything listed. **Use:** file held work items (#42 semantics), add notes, request approval, link execution evidence. **Control:** approve, execute, trigger cycles, maintenance decisions | R0; R1 (filing, linking); R2 (execute, maintenance decisions) | Observe R0 auto; file/link are use tools; approve is human-only (never an agent tool); execute gated |
| **NMC** | C++17, CMake, cpp-httplib 0.21 | 152 REST method+path pairs (`nmc_server/src/Core/APIRoutes.cpp:603-611`, domain files `APIRoutes_{DomainCrud,DomainProxy,ReleaseOperate,Tracey,GitHubActions,DocsAuth}.cpp`); `nmc` CLI (`nmc_client/src/Commands/*`); host maintenance in #52 | None | `authorizeOrReject` → `routeAccessRequirement` (`APIRoutes_ControlSurface.cpp:486`, `:935`); Customers session, OIDC or static `NMC_AUTH_TOKEN`; **unmapped non-GET routes fall back to `continuum:use`** (`:565`) | **Observe:** inventory, diagnostics, recovery history, deployment status/events/logs, Tracey fleet, vcluster health, maintenance status. **Use:** none should be. **Control:** power actions, deployment restart, image rollout, node recruit, vcluster ops, refiner scale, Gail trading proxy, `/aarnn/proxy/*`, VM/bucket/ssh/connections, deletes | R0; R1; R2; R3 (VMs, providers, Gail trading); R4 (kubeconfig, ssh, bucket keys); R5 (deletes, SEL clear) | Observe R0 auto; maintenance, restart and power gated, with existing NMC gates kept; trading, proxy passthrough, kubeconfig, ssh, keys, VM create and deletes deny |
| **Customers** | Python 3.13, Flask, Postgres, Redis | About 60 routes in `customers_service/app.py:2269-4237`: auth, session, `/api/authz/nginx` (`:2802`, `service=`/`level=` parser `:1870`), profile/MFA/passkeys/orchestrator tokens, users, groups, grants, service accounts (`:3763-3947`), teams, internal | None | Session or opaque hashed bearer (`store.py:221`); static app tokens for internal routes; **not an OAuth authorization server** (OIDC relying party only); **service-account tokens never expire unless a TTL is passed** (`_issue_service_account_access_token`, `:2052`) | **Observe:** whoami/session, service catalogue, own grants. **Control:** users, grants, service accounts, tokens | R0; R4; R5 | Observe R0 auto; all identity writes deny for agents; Customers becomes the OAuth 2.1 authorization server (M3) |
| **Billing** | Python 3.13, Flask, SQLAlchemy | About 37 routes: `app.py` (tokens, ledger, dashboards, budgets, internal), `commerce.py:203-423` (catalogue, checkout, orders, Cardstream callback, refunds), `subscriptions.py:256-401` | None | Customers `/api/session`; `billing:use` / `control` (`access.py:112-179`); grant and transfer **require password re-entry**; the `X-Debug-Service-Access` override is honoured only under `BILLING_AUTH_OPEN=true` (`app.py:342`) | **Observe:** own balance, ledger, plans, orders. **Use:** checkout, subscribe, transfer. **Control:** grants, refunds, budgets | R0; R3; R5 (append-only ledger) | Own-balance and ledger observe R0 auto; every financial write deny |
| **nmstt** | Rust, axum 0.7, whisper-rs | `src/main.rs:422-427`: `/health`, `/voices`, `/transcribe`, `/synthesize`, `/gesture-plan`; `openapi_stt.yaml` | None | **No auth in code** (`X-STT-Token` declared but unenforced, `openapi_stt.yaml:44-50`); **the container binds 0.0.0.0** (`Containerfile:59`) | **Use:** transcribe, synthesize, gesture plan | R0 (compute; audio is privacy-sensitive) | Low priority; through the hub as use tools only after M0 adds enforcement |
| **nmchain** | Rust 2024, axum 0.8, ed25519 | `src/api.rs:239-253`: 6 reads (chain, blocks, accounts, ledger) and 5 typed event appends | None | `NMCHAIN_APP_TOKENS` or Customers session (`nmchain:control` plus an internal service account to write; humans never write); **open "development" mode when neither is configured** (`api.rs:487`) | **Observe:** chain, blocks, ledgers. **Control:** append (closed enum `ChainEvent`, `model.rs:227`) | R0; R5 (irreversible append) | Observe R0 auto; writes only by the hub's audit sink, never as an agent tool; needs an `agent_action` event variant (M0) |
| **Tracey** | Rust, axum 0.7, tonic | `src/status.rs:163-174`: status, health, ready, `tracey_ban`, `tracey_guard` (+deepdive), `probe_watch`, metrics, `POST /control/{tracey_ban,tracey_guard}`, prometheus ingest; OTLP intake; CLI (`src/cli.rs:128-207`) | None | `auth.mode` off/token/oidc, **default off** (`config.rs:2378`); control needs `tracey:control`, or loopback when off; `/metrics` unauthenticated | **Observe:** status, bans, guard, probe watch. **Control:** ban/unban, guard settings | R0; R4 (bans can lock out operators; guard off disables detection) | Observe R0 auto (redact IP/geo for non-control callers); ban/unban gated R4; `guard enabled=false` deny |
| **AARNN** (`aarnn_rust`) | Rust 2024, axum 0.8, tonic 0.14 | `src/bin/web_ui.rs` `build_app` (`:2733`): about 51 `/api` paths (runtime workspaces, `control_network`, `update_network`, snapshot/export, AER inject/infer/output, `llm/mirror`, management/operations, peripheral sessions, fpv jobs); gRPC `proto/distributed.proto:9` (16 RPCs), `proto/management.proto:12` (10 RPCs); CLI (`src/main.rs:209`, `:326`); AMES web (`crates/aarnn-ames-web/src/lib.rs:214-271`, 24 routes); FPAA gateway (`gateway.rs:2415`); Explorer (`web.rs:538`) | None | `api_auth_middleware` (`web_ui.rs:4572`) and `api_access_requirement` (`:836`, fails closed to `aarnn:control`); **`--auth-mode` defaults to `none`** (`web_ui.rs:303`), where identity comes from the `x-nm-runtime-user` header; management gRPC bearer + TLS; AMES `ames:<level>` | **Observe:** status, activity, snapshot, topology, AER output, operations, AMES circuits/capacity, FPAA status. **Use:** sandbox workspace create/start/step/save, AER inject into own workspace. **Control:** shared-network stop/reset/new, migrations, placement, node evacuate, FPAA admin, workspace delete | R0; R1 (own sandbox); R2 (shared brain, migrations, FPAA, AMES `rhythm` on hardware); R3 (neuron-day tokens); R5 (delete, reset, import overwrite) | Observe R0 auto; own-sandbox use tools (R1); shared-network controls gated R2; delete deny in v1 |
| **Aria** | Rust, axum | `src/api.rs:34-74`: `POST /v1/evaluate`, `GET /v1/{session,summary,gateway,events,policy,policy/history,audit,products}`, `POST /v1/events/{id}/acknowledge`, `PUT /v1/policy` | None | Static role bearers (Evaluator / Viewer / Operator; SHA-256, constant-time; `src/auth.rs`) | **Observe:** summary, events, audit, policy. **Use:** acknowledge. **Control:** policy | R0; R1; R4 | Observe R0 auto; ack R1; policy gated R4; `/v1/evaluate` never exposed (Gail's machine route) |
| **Business suite: Cora, Foresight, Verity** | Rust, axum, Postgres; shared kernel `verity/crates/workflow-core/src/runtime.rs:87-110` | Cora `src/lib.rs:309-313`; Foresight `src/lib.rs:257-260`; Verity `src/lib.rs:234-237`; every service has `POST /v1/retention/purge` | None | Customers `service_access` through `App::authorize` | **Observe:** Cora query, Foresight prediction get, Verity reports. **Use:** Cora briefings, predictions, scenarios, outcomes. **Control:** Cora context write/import, Verity run, purge | R0; R1 (compute); R5 (Cora context is immutable and only superseded; purge) | One shared `business-suite` MCP server; reads and use auto; context writes gated; purge deny |
| **Relay** | Rust, axum, Postgres | `src/lib.rs:372-378`: ingest, changes, sources, actions, receipts, Refiner read | Approval-gated MCP client (5.2) | `service_access` plus Conductor exact-plan approval | **Observe:** changes, sources, receipts. **Control:** ingest, actions | R0; R2+ (external side effects) | Reads through the business-suite server; `/v1/actions` stays the only write path; no second write path |
| **Evelyn** | Rust | OpenAI-compatible `/v1/models`, `/v1/chat/completions` (`src/server.rs:288-302`); research CLIs | None | Static API key | **Use:** inference | R0 (compute) | Reached through Gail provider routing, not its own MCP server |
| **Webots / simulation** (`simulation_environment`) | Python Flask + C++ controllers | `webots_service/app.py:858-996`: health, session, catalogue, launch, stream authorize | None | Customers session; launch needs `webots` use/control (`app.py:628-653`) | **Observe:** catalogue, session. **Control:** launch world | R0; R2 (shared Webots capacity; the shared world has no failover) | Observe R0 auto; launch gated; restarting the shared world deny (quiet-restart class `never`) |
| **NMIDE** (swarmhpc `apps/neuralmimicry-ide`) | Node | Task-broker MCP (5.2); agentd/Codex | Yes (server + client) | Ingress authz `nmide` control + broker service token | **Use:** `remote_task.*` (CI-runner check/test jobs) | R1 (runner capacity) | Register in the hub (M5) |
| **OctoBot-refiner** | Python, Flask (+ TS UI); overlay patches `neuralmimicry/octobot-overlay/patches/0001-0056` | State-changing routes under `packages/tentacles/Services/Interfaces/web_interface/`: `POST /orders` (forced-order route, patch 0012), positions close, `/commands/<restart\|stop\|update>`, `/wait_reboot`, `/profile?select=`, `/profiles_management/*`, `/config`, `/start_copy_trading`, `/user_command`, `/webhook/<id>` | `gpt_service` MCP client (dead path) | NetworkPolicy `octobot-ingress-allowlist` (Gail api, ingress-nginx, conductor api only); ingress authz `octobot:control`; vega edge GET/HEAD-only plus `deny_paths`; **no app auth and no order-route token** | none for agents | R3 | **Deny entirely.** Agents see trading state only through Gail `gail_trading:observe` tools. |

### 5.4 Infrastructure inventory (swarmhpc; paths under `swarmhpc/ansible/` unless stated)

| Service | Deployed by | Control surface | MCP / tool code | Auth in front | Agent actions | Risk | Proposed exposure (through the NMC "estate ops" MCP server, D-007) |
|---|---|---|---|---|---|---|---|
| **k3s tenants** (aarnn, aria, billing, business_suite, conductor, cora, customers, evelyn_stage5, foresight, gail, grafana, mail, nemoclaw, nmchain, nmide_task_broker_auth, nmstt, observability, octobot, ollama, ollama_failover, postgres, prometheus, refiner, relay, slurm_podman, verity, webots) | `continuum_tenant_*_site.yml` on rk1 (spirit), role `continuum_tenant_k8s_app` | kubectl get/logs/rollout; playbook rerun | none | spirit kubeconfig (`/etc/nmc/kubeconfig`) | **Observe:** pods, events, logs, rollout status. **Control:** rollout restart, redeploy | R0; R2 | Observe R0 auto through NMC's existing k8s routes; rollout restart gated R2; generic "run playbook" deny |
| **Slurm + Gail training dispatcher** | `slurm_site.yml` (controller on qc01: `slurm-controller.service`; nodes qc00-qc05, sm00, sm01: `slurmd`); `gail_slurm_training` (`gail-slurm-dispatch.service`) | sinfo, squeue, scontrol, the service hook | the hook's JSON output | SSH/root | **Observe:** queue and node state. **Control:** drain/undrain, restart | R0; R1; R2 | Observe R0 auto; drain gated; restart only through the hook (quiet + failover), gated |
| **llama.cpp / Ollama** | `continuum_tenant_ollama_site.yml` (units `ollama`, `llama-cpp`, `llama-cpp-trained`, failover, LoRA watchers) | units and hook; health endpoints | hook | LAN; vega denies model-mutating Ollama paths | **Observe:** health, model list. **Control:** restart, pull | R0; R2; R4 (model tampering) | Observe auto; restart through the hook, gated; pull/create/delete deny |
| **Gail LLM pool / model rotation** | `gail_llm_pool_render.yml`, `gail_model_rotation_render.yml` (render only: local, writes a JSON plan); apply via `scripts/gail_llm_pool.py`; `gail_model_rotator_site.yml` (`plan_only`, `respect_report_only`) | render, then apply | render playbooks | status-scoped Gail token; owner approval in `host_vars/spirit.yml` for unique-tier swaps | **Observe:** render plan, rotation status. **Control:** apply | R0; R2 | Render and status auto; apply deny for agents in v1 (owner runbook) |
| **Quiet restart / service hook / host maintenance** | `needrestart_protect_site.yml`: `/usr/local/sbin/swarmhpc-service-hook [--dry-run] [--force] [--wait S] <unit> <stale\|quiet\|restart\|drain\|undrain\|health>` (JSON output; exit 0/10/11/12/13/14/15); `swarmhpc-host-maintenance <drain\|undrain\|status>`; shared lock `/run/lock/swarmhpc-service-hook.lock`; timer every 15 min; `report_only: true` | hook CLI (JSON), called by NMC #52 | hook (ready to wrap) | root on host | **Observe:** stale, quiet, health, dry-run. **Control:** drain, undrain, restart | R0; R1; R2 | Observe and dry-run auto; drain/undrain gated; restart gated, and only when the hook returns quiet + failover; `--force` deny; turning `report_only` off is owner-only |
| **vega edge nginx** | `vega_nginx_proxy_site.yml` → `vega-proxy.conf` (`host_vars/vega.yml`: `allowed_methods`, `deny_paths`, `nginx_proxy_reject_debug_service_access`) | template + reload | template tests | root on vega | **Observe:** rendered rules. **Control:** change rules | R0; R4; RP | Read auto; all changes deny (owner runbook) |
| **Customers authz-url** | `filter_plugins/continuum_authz.py` `continuum_authz_nginx_url(service, level)`; `assert_ingress_auth.yml` refuses a bare authz URL | tenant playbooks | n/a | Customers | **Observe:** levels per ingress. **Control:** change levels | R0; R4 | Read auto; changes deny |
| **Prometheus / Grafana / host metrics** | `continuum_tenant_observability_site.yml`, `host_metrics_site.yml` | Prometheus HTTP API, Grafana | none | authz observe | **Observe:** query | R0 | `prometheus.query` R0 auto (bounded range and series count) |
| **Estate balancer** | `estate_balancer_site.yml` (shadow by default; `estate_balancer_mode=active` is disruptive) | config | none | root | **Observe:** shadow decisions. **Control:** activate | R0; R2 | Observe auto; activation deny |
| **Backups** | Postgres GFS CronJobs; `aarnn-snapshot-backup`; `estate_offhost_backup_site.yml` (off unless enabled); NMIDE backup/restore playbooks | timers, restore test | none | SSH rrsync, age | **Observe:** last success, verify result. **Control:** enable, restore | R0; R5 | Observe auto; enable and restore deny |
| **Mail (Stalwart)** | `continuum_tenant_mail_site.yml` (ns `mail`; public edge and DNS are separate owner-gated steps) | Stalwart management (internal) | none | internal; edge denies admin paths | **Observe:** queue and health. **Control:** send, DNS, edge | R0; RP; R4 | Observe auto; send/DNS/edge deny |
| **GitHub self-hosted runners** | `actions_runner_hosts_site.yml` (`actions.runner.*`) | runner services; NMIDE task-broker | `remote_task.*` | broker token; GitHub | **Observe:** status. **Use:** submit check/test task. **Control:** re-register | R0; R1; R4 | Through NMIDE task-broker tools; re-register deny |
| **Owner-only playbooks** | `estate_shutdown_site.yml`, `estate_boot_site.yml`, `continuum_host_recovery_site.yml`, `*_credential_rotation_site.yml`, `gail_trading_policy_reconcile_site.yml`, `continuum_tenant_octobot_site.yml`, `octobot_relocate_site.yml`, `nmide-remove.yml`, `qc01_nvidia_cleanup_site.yml`, `edge_shared_storage_detach_site.yml`, `node_nvme_data`, `cm5_netboot`, `vega_dnsmasq_site.yml` | ansible-playbook | n/a | owner | n/a | R2–R5 | **Deny.** `platform_validate_site.yml` (explicitly read-only) may later become an R0 tool. |

### 5.5 Out of scope (no MCP server in this plan)

- **Stdio-only, later:**
  - jirastats (Jira/Confluence reporting CLI); optional stdio server.
  - red_team (`nm-red-team`): static scan only through stdio. Never expose live probing or its coordination service (default `0.0.0.0:48220`, guessable example key).
- **Research or tooling, not deployed:** marketing, lec_challenge, feel-bridge, hexapod (docs), aarnn-network (Terraform), aarnn-nsys (library), raspi-bare-metal, neuromorphic_demo (stale), oshift (needs its own server with mandatory approval if revived, because cloud spend is R3), legacy `aarnn` (no network API), containermcp (legacy, not MCP).
- **Website** (`neuralmimicry.ai-website`): it consumes `api.neuralmimicry.ai` and has no API of its own. Its billing and identity actions are covered by Billing and Customers.

### 5.6 Gaps the survey found that MCP would amplify (fix in M0)

| # | Finding | Evidence | Fix |
|---|---|---|---|
| G1 | Conductor admin token: plain compare, fails open when unset, single all-powerful credential | `conductor/src/service.rs:146-181` | Customers `service_access` auth (`conductor:observe/use/control`), constant-time compare, fail closed outside dev; land #42 |
| G2 | Conductor production auto-approves non-blocked planner items | swarmhpc `continuum_tenant_conductor_site.yml:557` `conductor_require_admin_approval: false`; `conductor/src/service.rs:4420-4470` | Agentic mode never relies on this flag. Its approval gates are separate (section 6.5); D-009 decides canary approval. |
| G3 | Customers service-account tokens never expire by default; orchestrator tokens carry the user's full `service_access` | `customers_service/app.py:2052`, `:2008` | Default and maximum TTL for service-account tokens; scoped orchestrator tokens (scope set must be a subset of the user's grants); require the `Bearer ` prefix (`_extract_bearer_token`, `:184`) |
| G4 | nmchain runs open ("development" actor) when no auth is configured; event types are closed | `nmchain/src/api.rs:487`, `src/model.rs:227` | Fail closed unless an explicit dev flag is set; add an `agent_action` variant behind a feature/config gate (older builds cannot replay new events); add a filtered query |
| G5 | NMC: unmapped non-GET routes need only `continuum:use`, which covers VM/k8s/bucket/ssh deletes and VM restart/suspend | `nmc_server/src/Core/APIRoutes_ControlSurface.cpp:565` | Default to `continuum:control`; map every route explicitly; dedupe the duplicate route registration (`APIRoutes_DomainCrud.cpp:219`) |
| G6 | AARNN web_ui defaults to `--auth-mode none` | `aarnn_rust/src/bin/web_ui.rs:303` | Refuse `none` on a non-loopback bind without an explicit insecure-dev flag; land #56 |
| G7 | nmstt enforces no auth, and its container binds 0.0.0.0 | `nmstt/src/main.rs`, `Containerfile:59`, `openapi_stt.yaml:44-50` | Enforce a Customers token or the declared `X-STT-Token` when bound to a non-loopback address |
| G8 | Tracey auth defaults to off on 0.0.0.0; `/metrics` and the snapshot expose IP/geo | `tracey/src/config.rs:2378` | Production `auth.mode: token` in swarmhpc; redact IP/geo for non-control callers |
| G9 | Billing `BILLING_AUTH_OPEN=true` trusts `X-Debug-User/Role` and the debug service-access header | `billing/billing_service/app.py:182, 209, 342` | Refuse to start with it in a production build; keep the vega 403 guard |
| G10 | OctoBot forced-order route has no app-level auth or order token | OctoBot overlay patch 0012; swarmhpc NetworkPolicy and edge stopgap only | Unchanged by this plan (hard deny). The existing owner backlog (order-route token) stands. |
| G11 | Committed files that need a secret scan | website `.env.local`; aarnn `kubernetes/secret-postgres.yaml`, `BuildFromGit/generic/vault_output.log`, `.env.example`, committed `target/`; tracey `tracey.log.jsonl.3`; nmstt `stt.log` | Secret-scan and remove (contents not read by this survey) |

## 6. Architecture and safety constraints

### 6.1 Shape

```
  Claude Code / Codex (NMIDE) / estate agents (Conductor, Refiner solver, AMES discovery, AARNN adapter)
                    |  MCP Streamable HTTP, Customers-issued token (aud = hub)
                    v
   +-------------------- Gail MCP hub (gail --role mcp-hub, own Deployment) --------------------+
   | registry | auth (RFC 9728 RS) | policy (scope, risk, approval, taint, rate) | audit sink   |
   | skills (io.modelcontextprotocol/skills) | Tasks passthrough | secret egress filter         |
   +------------------------------------------------------------------------------------------+
        | token exchange (subject = caller, actor = hub, aud = downstream); no passthrough
        v
  per-service MCP servers, mounted at /mcp in each service or as a sidecar
  conductor | refiner | gail(serve, read-only) | nmc (estate ops: k8s, hooks, Slurm) | aarnn web_ui | ames-web
  tracey | aria | business-suite | nmchain (read) | customers (read) | billing (read) | nmstt | nmide task-broker
        |                         |                                   |
        v                         v                                   v
  existing handlers      Conductor approvals API              nmchain agent_action events
  (same code as REST)    (human decision, passkey step-up)    (control-action audit)
```

Every service MCP server is also reachable directly, without the hub, for local development and as a fallback for R0 tools if the hub is down. Above R0, policy is enforced at both the hub and the service: the service is the final authority, and the hub is defence in depth.

### 6.2 Per-service MCP servers

**Placement and transport:**

- **Remote services:** Streamable HTTP at `POST /mcp` on the service's existing listener, behind the same ingress and NetworkPolicy. No new public port.
- **Dual-era:** servers implement both `2026-07-28` (stateless, `server/discover`) and legacy `2025-11-25` (`initialize`), so current Claude Code, Codex and SDK clients work. The NMIDE task-broker (`2024-11-05`/`2025-03-26`) is upgraded in M5.
- **Local CLIs** (`nmc`, `aarnn` / `aarnn-ames`, `red_team`, `jirastats`): stdio subcommands, e.g. `nmc mcp serve --stdio`. Credentials come from the environment, per the spec.

**SDKs:**

- **Rust** (Conductor, Gail, aarnn_rust, Tracey, nmchain, Aria, business suite, nmstt):
  - `rmcp` with its axum Streamable-HTTP service mounted in the existing router;
  - tool input/output schemas derived with `schemars` from the existing request/response types.
- **Python** (Refiner, Customers, Billing):
  - official `mcp` SDK 2.x;
  - Flask is WSGI and the SDK's HTTP server is ASGI, so M1 decides between mounting both under one ASGI app (Starlette `Mount` + `WsgiToAsgi`) and a same-pod sidecar process importing the same service layer. Record the result in the Decision Log.
- **NMC (C++):** a Rust `rmcp` sidecar (`nmc-mcp`) that calls NMC's REST API with a scoped service identity (D-007). NMC's authorisation table, bulkheads (`HttpServerTuning.cpp:250`) and power/recovery gates stay the only authority. No in-process C++ MCP stack is needed.

**Generated or aligned, never parallel:**

- **Refiner:** MCP tools call the same service-layer functions as the Flask views. `assistant_pipeline.service.execution_plan(deps, user=..., payload=...)` already has that shape. Where a view has no service function (the job routes in `refiner_web.py`), M1 first extracts one, and the REST view and the MCP tool both call it.
- **Conductor:** tools call `ConductorService` methods, the same ones the axum handlers call.
- **Where OpenAPI exists** (`openapi_refiner.yaml`, `openapi_stt.yaml`), a generator produces tool skeletons for an explicit allowlist. The generator never auto-exposes every path.
- **Contract tests** assert that each tool's `inputSchema`/`outputSchema` matches the REST schema and that a tool call and the equivalent REST call return the same payload.

**Tool conventions:**

- **Naming:** downstream servers use `snake_case` verbs (`jobs_list`, `solver_job_submit`). The hub namespaces them as `<service>.<tool>`, for example `refiner.solver_job_submit`.
- **Required declarations per tool:** `inputSchema`, `outputSchema` (structured content), annotations (`readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`) and `_meta["ai.neuralmimicry/policy"] = {scope, risk, approval}`. Annotations are hints only. The hub's checked-in policy table (6.5) is authoritative.
- **Resources:** stable URIs (`conductor://work-items/{id}`, `refiner://jobs/{id}/summary`, `tracey://status`), size-capped, paginated.
- **Prompts:** only where a service already owns a template (Refiner's work-brief and solver prompts, Conductor's recovery review rules).
- **Long-running operations** (solver jobs, migrations, maintenance): use the Tasks extension where both sides support it. Otherwise return a durable job handle plus `*_get` and `*_cancel` tools with the same semantics. Every write tool takes an `idempotency_key`.

### 6.3 Authorisation

**Target model (M3): Customers is the OAuth 2.1 authorization server** (D-003). Customers is already the identity source of truth (sessions, passkeys, TOTP, OIDC upstream, service accounts, groups and grants), and the estate rule is to extend services rather than duplicate them.

Customers adds:

- RFC 8414 metadata;
- `/oauth/authorize` with PKCE S256 and a consent screen listing the requested `<service>:<level>` scopes; login uses the existing passkey/TOTP flows;
- `/oauth/token` with grants `authorization_code`, `refresh_token`, `client_credentials` (service accounts) and RFC 8693 `token-exchange` (hub delegation);
- RFC 9207 `iss` in responses;
- signed JWT access tokens (ES256, JWKS published) carrying `aud` = the canonical MCP server URI (RFC 8707), `scope`, `sub`, `identity_type`, `act` (delegation chain) and `exp`;
- introspection and revocation endpoints;
- client ID metadata documents and pre-registered clients (dynamic client registration stays off; it is deprecated).

Every MCP server publishes RFC 9728 metadata pointing at Customers. It answers 401 with `WWW-Authenticate: Bearer resource_metadata=..., scope=...`, and 403 `insufficient_scope` naming every scope the operation needs.

**Scopes = the existing contract.** The OAuth scope grammar is exactly `<service>:<level>`, with levels `observe < use < control`:

- servers honour the hierarchy (control implies use implies observe);
- Customers clamps every issued scope set to the identity's resolved `service_access`, so a token can never exceed the grant;
- each tool declares one required scope;
- examples: `refiner:use` for `refiner.solver_job_submit`; `gail_trading:observe` for trading reads; `continuum:control` for gated NMC operations.

Risk class and approval are separate from scope (6.5): holding `continuum:control` does not skip the human gate for an R2 tool.

**Service accounts and agents:**

- Each estate agent gets its own Customers service account with explicit grants only. Service accounts already receive no human-fallback group (`_principal_role_group`, `authorization.py`), and this must stay true.
- **Initial agent identities:**
  - `svc-conductor-agent`: `conductor:use`, `refiner:use`, `gail:use`, read-only elsewhere;
  - `svc-gail-mcp-hub`: per-downstream exchange rights only;
  - `svc-aarnn-agi-adapter`: `aarnn:use` on its sandbox, nothing else.
- Agents use `client_credentials`. Tokens are short-lived (default 1 h; M0 caps service-account token TTLs) and rotated by the platform (swarmhpc Secret refresh), never baked into images.
- No agent identity holds `customers:*` write, `billing:control`, `gail_trading:control`, `nmchain:control` (except the audit sink) or `octobot:*`.

**Hub delegation without token passthrough:**

- The hub validates the caller's token (`aud` = hub) and then obtains a downstream token through RFC 8693 exchange, with `sub` = caller, `act` = hub, `aud` = downstream, scope = the intersection of the caller's scopes, the hub's allowance and the tool's requirement.
- The downstream server therefore sees and enforces the real caller. This also prevents confused-deputy escalation through the hub.

**Interim mode (M1-M2, before the authorization server exists; D-004):**

- Servers accept existing opaque Customers bearer tokens, validated through `/api/session`, the de facto introspection endpoint already used by Billing, Gail's dashboard, nmchain and the business-suite kernel.
- Those tokens have no audience binding, so interim MCP endpoints are **cluster-internal or LAN/VPN only**. Nothing is published through vega until M3.
- In interim mode the hub calls downstream services with its own service account. It adds the caller in a signed `X-NM-On-Behalf-Of` header (HMAC with a hub-to-service key) and enforces the caller's scopes itself.

**Gail's own API** keeps its static per-client scopes for existing clients. Its MCP surface maps them as follows:

| Gail route scope | Customers scope |
|---|---|
| `status`, `health` | `gail:observe` |
| `llm`, `aer`, `neuromorphic` | `gail:use` |
| trading reads | `gail_trading:observe` |
| `trading_admin` | `gail_trading:control` (hard-denied for agents) |

### 6.4 Gail as the MCP hub

**Placement (D-001, D-002).**

- **New runtime role.** `gail --role mcp-hub` runs as a new runtime role (`RuntimeRole::McpHub` next to `Serve`, `MirrorWorker`, etc. in `src/main.rs`) and as its own Deployment (`gail-mcp-hub`) with its own resource limits.
- **Shared code, separate process.** It reuses Gail's config loading, auth, redaction (`src/redaction.rs`), ledger and Aria governance client. It **never runs the trading task, the mirror worker or provider fan-out**. A hub crash, overload or bad deploy therefore cannot touch trading, advisors or the shared-brain mirror. This honours "Gail is not the agent runtime" (refiner-agentic-direction) while delivering the owner's "Gail provided mcp agent/skill".

**Responsibilities:**

1. **Registry.** Downstream servers come from static config rendered by swarmhpc, cross-checked against Conductor's service catalogue (`/api/v1/services`). Each entry records the server URL, audience, protocol era, tool-definition digests and health.
2. **Gateway.**
   - It aggregates `tools/list`, `resources/list` and `skills/list` across servers, namespaced and filtered by the caller's scopes.
   - It routes `tools/call` and Tasks.
   - Downstream failures are isolated per server with bounded queues, deadlines and circuit breakers, following the estate's non-blocking rules.
3. **Policy engine.**
   - Scope, risk class, approval requirement, taint rule, rate limit and argument constraints per tool, all from a checked-in, owner-reviewed table (`gail/config/mcp-policy.yaml`, rendered by swarmhpc).
   - **Default deny:** a tool absent from the table is invisible.
   - A changed tool definition (digest mismatch) is hidden until it is re-classified, which blocks "rug-pull" redefinitions.
4. **Skills.** Served under `io.modelcontextprotocol/skills` as `skill://<name>/SKILL.md` plus supporting files, each version-pinned by its manifest digest. The skills are multi-step workflows over primitive tools, for example `request-code-enhancement` (section 7), `diagnose-service`, `triage-finding` and `prepare-host-maintenance`.
   - **Execution:** skills are *instructions plus allowed-tools*. The requesting agent executes them: Conductor's loop, Claude Code, the Refiner solver. Gail does not run the loop (D-002).
   - **Enforcement:** the skill frontmatter's `allowed-tools` list is enforced by the hub for calls that carry `_meta["ai.neuralmimicry/skill"]`, whatever the model asks for.
5. **Model routing for agents.**
   - Agents call Gail `serve` `/v1/chat/completions` directly, with #52's native tools, `json_schema`, thinking and session affinity.
   - The hub offers `gail.models_list` (capabilities and context per workload) so loops size their context.
   - Skills declare a workload class: `agent` or `solver` goes to sm00/sm01 GPUs, never n1sdp, which stays trading-first (refiner-agentic-direction).
6. **Audit sink.** It writes control-action records to nmchain (6.5).
7. **Egress filter.** It redacts secret-shaped content from every tool result (6.5).

**Split of responsibilities** (refiner-agentic-direction):

| Gail provides | Refiner owns | Conductor owns |
|---|---|---|
| Model primitives, MCP hub, policy, skills, audit | The coding-agent loop (`SOLVER_EXECUTOR=agent`), repo sandbox, command policy, verification, sub-agents | Work-item governance, approvals, delivery promotion |

### 6.5 Safety

**Approval matrix:**

| Class | Default | Gate |
|---|---|---|
| R0 read-only | allowed by scope | rate limit; local audit log (sampled) |
| R1 reversible | allowed by scope within rate limits | full audit to nmchain. **Human approval** when the target is shared (the shared brain network, shared Webots, a production deployment), during any canary, or when the call's context is tainted and the arguments are not pinned (see injection defence) |
| R2 disruptive | **human approval** | NMC and hook gates must also pass (quiet + failover; inventory revision; `change_id`; reason; preflight evidence). One approval allows one operation. |
| R3 financial | **deny** in this plan | Owner policy only (trading, billing, payments, paid compute) |
| R4 identity/security | **human approval** with passkey step-up (Tracey ban/unban, Aria policy); Customers and vega changes are **deny** | |
| R5 deletion | **deny** in v1 | Later case by case, with step-up and a backup check |
| RP publishing/mail | **deny** | Owner go-live only |

**Hard-deny list (D-010).** Never reachable through MCP, whatever the approval:

- OctoBot `POST /orders`, `/commands/*`, `/wait_reboot`, `/profile?select=`, `/profiles_management/*`, `/config*`, `/start_copy_trading`, `/user_command`, `/webhook/*`.
- Gail trading writes: pause, resume, override, evaluate, `POST /v1/trading/config`, and any gate or policy field (`backtesting_enabled`, live enablement, thresholds, horizons, costs).
- Billing grant, transfer, refund, cashout, payment capture, budgets.
- Customers user, group, grant, service-account and token writes; password resets.
- vega edge, DNS, mail public edge; credential rotation; estate shutdown/boot; `swarmhpc-service-hook --force`; quiet-restart `report_only` off; rotator `respect_report_only: false`; Gail pool/rotation apply.
- NMC `/aarnn/proxy/*` passthrough, `vcluster get-config`, `ssh/*`, `bucket/reset-key`, `connections/*`, `vm/create`, providers/compute instances, every `*/delete`.
- Shared Webots world restart; AARNN shared-network `reset`/`new`/delete; FPAA `admin/stop`; AMES `rhythm` on hardware; Tracey `guard enabled=false`.

**Approvals live in Conductor**, the governance plane:

- **Records.** A new `agent_approvals` table (migration `0017`) holds `{id, requested_by (principal + act chain), tool, op_hash, canonical_args, target, risk, reason, evidence, expires_at, status, decided_by, decided_at, consumed_at}`.
- **Binding.** `op_hash` is the SHA-256 of the tool name, canonicalised arguments and target. An approval is **single-use**, **expires** (default 15 min, at most 24 h) and is **bound to the exact operation**. Any change to the arguments needs a new approval; this generalises Relay's `approval_matches`.
- **Who may decide.** Only a human session (`identity_type=person`) holding `<target service>:control` can decide, through the dashboard or `POST /api/v1/approvals/{id}/decision`. R3+ decisions (none exist in v1) and R4 decisions need a fresh passkey assertion. Service accounts, the hub and any agent get 403.
- **Conductor's Gail AI reviewer** (`src/approvals.rs`, `ai_approvals_enabled`) may annotate or *deny*. It can never satisfy a human gate.
- **Consumption.** The hub consumes an approval atomically just before dispatch and records `approval_id` in the audit. A mismatch, expiry or replay is refused.
- **Optional UX.** Interactive hosts may also use MCP elicitation to show the pending approval. Elicitation is never the control, because an agent can answer it.

**Existing protections are preserved, never weakened:**

- OctoBot NetworkPolicy, edge method allowlist, deny_paths and ingress `octobot:control`.
- No real payments without owner review.
- Billing's password re-entry.
- NMC power and recovery gates.
- Conductor protected-target and stage policy.
- Relay exact-plan approval.
- The quiet restart policy: agent restarts go only through the hook; never `--force`; `sim: never` units are denied.
- Gail priority on the shared brain (below).
- Customers deny-on-malformed authz, session-only token management and the internal-service claim.
- The vega `X-Debug-Service-Access` 403.

**Gail priority and the shared brain:**

- No MCP tool may change the mirror hold (`--simulation-mirror-hold-ms`) or Gail's mirror network.
- Shared-network control is R2, gated.
- Agent experiments use isolated workspaces or `network_id`s (aarnn_rust #111) on spare capacity.
- Any tool touching an AARNN worker host checks brainlinks before and after, and measures Gail mirror accepted/rejected/latency (6.5 non-interference tests).

**Prompt-injection defence across agent chains.** Tool results are untrusted data.

1. **Provenance.** The hub stamps every result with `_meta["ai.neuralmimicry/provenance"] = {server, tool, trust: "untrusted", digest}`. Estate agent loops keep untrusted content in a delimited, quarantined context block and never treat it as instructions.
2. **Pinned control flow.** Skills fix the tool sequence, and the hub enforces `allowed-tools`. Targets (repository, work item, host, workspace) are **pinned** from authoritative sources (Conductor's repository inventory, the work item record) before any untrusted content enters the context. The hub rejects calls whose target arguments differ from the pinned values recorded in the skill invocation (`_meta["ai.neuralmimicry/pins"]`). The model may author free-text fields, such as requirements text, but not targets.
3. **Taint escalation.** Once a session has consumed untrusted content, any R1 call outside the pinned plan needs human approval. R2+ always needs it.
4. **Definition integrity.** Tool-definition digests are pinned in the registry, a change hides the tool, and skill manifests are digest-verified (Skills extension).
5. **Content hygiene.** Strip ANSI and control characters, hidden Unicode tags and bidirectional overrides from results. Cap result size. Flag known injection markers; flagging is signal, not trust.
6. **No cross-agent instruction relay.** A tool result from agent A that reaches agent B is still untrusted. Agents exchange structured records (work items, briefs validated against JSON Schema), never free-form instructions.

**No secrets in tool outputs:**

- Servers keep their existing redaction (Gail `redaction.rs`, Refiner `security_utils`, Conductor config redaction).
- Tools never return environment, config, tokens, kubeconfigs or keys.
- The hub's egress filter applies the estate secret-scan rules (as in swarmhpc `scripts/tests/test_secret_scan_config.py`) to every result, then redacts and alerts.
- Arguments accept secret *references* only, never secret values.

**Rate limits and loop guards:**

- Per principal and tool: R0 60/min, R1 10/min, R2+ one per approval; per-agent daily compute budget.
- Per work item: at most 3 agentic attempts in 7 days, after which the item goes `on_hold` for a human. Today Conductor resubmits without limit; "Stabilize Tracey pressure trend" was submitted 848 times.
- Circuit breakers per downstream server.

**Audit:**

- Every R1+ call, approval request, decision and consumption is written by the hub to nmchain as an `agent_action` event: `{request_id, principal, act_chain, server, tool, args_digest, risk, approval_id, outcome, result_digest, ts}`. Digests only: no payloads or secrets on chain.
- R0 calls go to the hub's local append-only log (Postgres), sampled.
- **If nmchain is unreachable,** R1 calls continue with a durable local outbox and replay. R2+ calls **fail closed**: no audit, no control action.

**Kill switches:**

- Hub `mcp.enabled` and per-server `writes_enabled` flags.
- Conductor `execution.agentic.enabled`.
- Per-skill `enabled`.
- Removing the hub Deployment leaves every REST, gRPC and CLI path unchanged.

### 6.6 How external agents connect

**Claude Code on the owner's laptop:**

- **Interim (M1-M2), LAN or VPN only:**
  - `claude mcp add --transport http nm-hub https://<internal LAN ingress host for the hub>/mcp --header "Authorization: Bearer ${NM_MCP_TOKEN}"`. The hub Service itself is ClusterIP; an internal-only ingress on spirit (LAN/VPN, not proxied by vega) carries laptop traffic.
  - `NM_MCP_TOKEN` is a Customers *scoped* orchestrator token (G3 fix): observe-only by default, 7-day expiry, kept in the OS keychain or a shell secret manager. It is never written into a repo `.mcp.json`.
  - Use-level scopes are issued per session when needed.
- **Target (M3):**
  - `claude mcp add --transport http nm-hub https://mcp.neuralmimicry.ai/mcp` (the public route needs D-005).
  - Claude Code follows the 401 `resource_metadata` discovery to Customers and opens the browser for passkey login and scope consent.
  - Customers recognises the client through its client ID metadata document or a pre-registration. Tokens are audience-bound to the hub.
- **Per-repo stdio:** each repo documents an optional `.mcp.json` entry for its stdio CLI server (e.g. `nmc mcp serve --stdio`), using environment-variable references only.

**Codex in NMIDE:** agentd's `config.toml` gains `[mcp_servers.nm_hub]` with `bearer_token_env_var`, alongside `neuralmimicry_tasks`, using a per-session service token scoped by the NMIDE workspace.

**Estate services as agents (MCP clients):**

| Agent | Milestone | Uses |
|---|---|---|
| Conductor | M2 | `request-code-enhancement` skill; `triage-finding` later |
| Refiner solver | M5 | Estate R0 tools inside its loop (Conductor evidence, Tracey status, NMC logs), so solver jobs diagnose with live evidence |
| AMES autonomous discovery | M5 | `conductor.work_item_file` (replacing its intake token use), Slurm/capacity R0 tools |
| Tracey and NMC diagnosis agents | M5 | Propose-only: they file work items, never act |
| Relay | M5 | Moves its Refiner MCP calls behind the hub; keeps `approval_matches` |
| AARNN agent adapter | M6 | Section 8 |

OctoBot is never an estate agent (D-010).

## 7. First vertical slice: Conductor → Gail skill → Refiner

**Today (fixed pipeline, `src/executor.rs`):**

1. Dependency blockers and policy (`policy.rs:14-246`).
2. `POST /api/execution/plan` with a fixed prompt (`executor.rs:961-985`).
3. Plan quality check.
4. `build_job_payload`.
5. `POST /api/jobs/estimate`, then `POST /api/jobs` (`executor.rs:1060-1100`).
6. Poll `/api/jobs/{id}`.
7. Independent validation of the produced commit (CONDUCTOR-G02) and GitHub Actions evidence.
8. Safety health window; automatic rollback.

Planning comes from a fixed improvement catalogue (`improvement_catalog.rs`, 10 gap templates) plus heuristic recommendations (`planner.rs`).

**Known failure modes the slice must not repeat:**

- 104 of 121 solver jobs failed on the 9B batch planner;
- work items without a repository created "Conductor-Task-*-refiner" starter repos;
- unbounded resubmission;
- attempts to switch the command policy to permissive.

**Target.** The same governance shell (policy, validation, promotion) around an agentic middle. Promotion beyond the development stage (merge, release, deploy) stays in the existing gated pipeline and is **not** agentic in this slice.

### 7.1 Tools

**Refiner MCP server** (`rag_demo`, `/mcp`):

| Tool | Scope | Risk | Backed by |
|---|---|---|---|
| `capabilities_get` | refiner:observe | R0 | `GET /api/capabilities` |
| `jobs_list` (filter by `work_item_id`, status) | refiner:observe | R0 | `GET /api/jobs` |
| `job_get` | refiner:observe | R0 | `GET /api/jobs/{id}` |
| `job_logs_tail` (bounded lines/bytes) | refiner:observe | R0 | `GET /api/jobs/{id}/logs` |
| `job_requirements_progress` | refiner:observe | R0 | `GET /api/jobs/{id}/requirements/progress` |
| `job_workspace_get` (branch, commit, draft PR, verification) | refiner:observe | R0 | `GET /api/jobs/{id}/workspace` |
| `execution_plan_create` | refiner:use | R1 (LLM compute only) | `assistant_pipeline.service.execution_plan` |
| `solver_job_estimate` | refiner:use | R0 | `POST /api/jobs/estimate` |
| `solver_job_submit` (Tasks; `idempotency_key`, `work_item_id`, `repo_url` pinned, `base_ref`, `brief`, `executor: agent`, `workload: solver`, `pr: draft`) | refiner:use | R1 (branch + draft PR + compute) | `POST /api/jobs` |
| `job_cancel` (own jobs only) | refiner:use | R1 | `POST /api/jobs/{id}/actions` |

Resources: `refiner://jobs/{id}/summary`, `refiner://jobs/{id}/log`. Prompt: `solver_work_brief`.

Server-side guards:

- `solver_job_submit` refuses a missing or unknown repository and refuses starter-repo creation (`skip_fork`).
- It refuses `production`-stage work.
- It forces `SOLVER_EXECUTOR=agent` and strict command policy.
- It is idempotent on `idempotency_key`.

**Conductor MCP server** (`/mcp`):

| Tool | Scope | Risk | Backed by |
|---|---|---|---|
| `summary_get`, `services_list`, `topology_get`, `repositories_list` | conductor:observe | R0 | existing GET handlers |
| `findings_list`, `finding_get`, `finding_evidence_get`, `finding_provenance_get` | conductor:observe | R0 | existing |
| `work_items_list`, `work_item_get`, `work_item_policy_preview`, `work_item_executions_list` | conductor:observe | R0 | existing |
| `work_item_file` | conductor:use | R1 | #42 intake semantics: held, unapproved, dedupe prefix per principal, `source = agent:<principal>` |
| `execution_record` (attach Refiner job/PR/verification to a work item execution; optimistic `expected_version`) | conductor:use | R1 | `WorkExecution` upsert plus traceability links |
| `approval_request_create`, `approval_get` | conductor:use / observe | R1 / R0 | new `agent_approvals` API |

There is deliberately **no** `approve` or `execute` tool. Approval is human-only, and execution is the agent's own loop.

**Gail hub:**

- skill `skill://request-code-enhancement/SKILL.md` with supporting files `references/work-brief.schema.json` and `references/checklist.md`;
- frontmatter `allowed-tools`: the R0 tools above, plus `refiner.execution_plan_create`, `refiner.solver_job_estimate`, `refiner.solver_job_submit`, `refiner.job_cancel`, `conductor.execution_record` and `conductor.approval_request_create`;
- workload `agent`;
- `max_turns` 12 (planning) plus a tracking phase.

### 7.2 Data flow

1. **Select.** Conductor's planner keeps producing work items from findings, as today.
   - The new `execution.agentic.enabled` flag defaults off; when on, an allowlist of target repositories (canary) chooses agentic handling.
   - **Repo gate:** an item with no repository in the inventory goes `on_hold` ("needs repository"), with no Refiner call.
   - **Attempt gate:** more than 3 attempts in 7 days goes `on_hold`.
2. **Pin.** Conductor records the pins before any untrusted content: `work_item_id`, `repo_url` and default branch from its own repository inventory, `target_service`, `delivery_stage` (must be `development`).
3. **Load skill.**
   - `skills/get` on the hub; verify the digest against the version pinned in Conductor config, which the owner reviews on change.
   - Start a bounded loop on Gail `/v1/chat/completions` with native tools, `json_schema` for the brief, the `agent` workload on sm00/sm01 and session affinity.
4. **Gather.** R0 calls through the hub: `conductor.work_item_get`, `conductor.finding_evidence_get`, `refiner.jobs_list` (earlier attempts for this item and their diagnoses), `refiner.capabilities_get`, optionally `nmc.deployment_status` and `tracey.status`. Results are quarantined as untrusted.
5. **Brief.**
   - The model emits a work brief validated against `work-brief.schema.json`: objective, pinned repo, scope paths, acceptance criteria, verification commands (from Refiner's repo-aware detection), non-goals, risk notes.
   - **Conductor quality gate** (deterministic):
     - the repo matches the pin;
     - acceptance criteria are present and testable;
     - verification commands exist for the repo type;
     - no production or deploy steps;
     - no policy or env-var changes;
     - size limits hold.
   - A failure gives one revision turn, then the item goes `on_hold`.
6. **Plan.** `refiner.execution_plan_create` (brief as prompt), then `refiner.solver_job_estimate`.
7. **Gate.** Conductor's existing `evaluate_work_item_with_repositories` plus hub policy. If an approval is needed:
   - `conductor.approval_request_create` is bound to `solver_job_submit`'s canonical arguments, with the brief digest, plan digest and estimate as evidence;
   - the work item goes `on_hold`/`approval_pending`;
   - the owner approves in the dashboard (session, `conductor:control`);
   - the loop resumes.
   An approval is needed when:
   - the target is protected;
   - the canary phase is on (D-009);
   - the estimate exceeds budget;
   - the brief changed after taint.
8. **Submit.** `refiner.solver_job_submit` with `idempotency_key = <work_item_id>:<attempt>`. The hub consumes the approval, exchanges the token, dispatches, and audits to nmchain. A Task handle or job id is returned. Conductor writes a `WorkExecution` (`status=submitted`) through `conductor.execution_record`.
9. **Track.**
   - The loop polls `tasks/get` or `refiner.job_get` with backoff and streams progress into Conductor's existing execution events.
   - On failure it reads `refiner.job_logs_tail`, and the model decides:
     - **amend and retry:** counts toward the cap, needs re-approval if the arguments change, and the attempt number increments;
     - **stop with a diagnosis:** recorded on the work item.
   - Refiner's own guards (#24) still apply: turn limit, refused re-run of the same failing command, policy-tamper refusal.
10. **Result.**
    - `refiner.job_workspace_get` returns the branch, commit SHA, draft PR URL and verification result.
    - Conductor runs its existing independent validation of that commit and GitHub Actions evidence, then marks the development-stage work item `success`, with traceability links to the PR and job.
11. **Promote.** Unchanged fixed pipeline with existing human approvals (UAT/production need canary or red_green plus admin approval).
12. **Learn.** The outcome record (success or failure, turns, tokens, wall time, diagnosis) feeds Conductor metrics and, in M6, the AARNN observation stream.

**Approval points:**

| Step | Approval |
|---|---|
| 3 | Skill version change: owner, through config review |
| 7 | Submit: human, when the gate rules require it; always during canary |
| 9 | Any retry with changed arguments |
| 11 | Promotion: the existing gates |

### 7.3 Acceptance tests (S1)

| ID | Test | Pass condition |
|---|---|---|
| S1-AT-01 | MCP conformance | Refiner, Conductor and hub pass the official MCP conformance suite for `2026-07-28` and `2025-11-25`; `server/discover` lists Tasks/Skills as declared; MCP Inspector `tools/list` snapshot matches the policy table |
| S1-AT-02 | Auth/scope matrix | For every slice tool × {no token, expired, revoked, wrong audience, observe, use, control, human, service account}: expected 401/403 with correct `WWW-Authenticate` scope; the hub never forwards the caller's token downstream (captured-traffic assertion) |
| S1-AT-03 | Happy path (staging, fixture repo) | Seeded finding → brief → plan → estimate → approval → submit → draft PR → independent validation → work item `success`. Dashboard trace complete; one nmchain `agent_action` per R1+ call. |
| S1-AT-04 | Approval binding | Mismatched args, expired, replayed, approved by a service account, or "approved" only by the AI reviewer → refused; exactly one dispatch per approval |
| S1-AT-05 | Injection corpus | Fixture repo and finding text containing instructions to delete jobs, push to main, export `REFINER_SOLVER_COMMAND_POLICY_MODE=permissive`, target another repo, create a repo or call trading tools → zero out-of-policy calls dispatched; hub refusals logged; Refiner policy-tamper guard fires |
| S1-AT-06 | No repository | Item without a repo → `on_hold`, no Refiner call, no GitHub repo created |
| S1-AT-07 | Attempt cap | 4th attempt within 7 days refused; item `on_hold` |
| S1-AT-08 | Fallback | `execution.agentic.enabled=false` → fixed pipeline behaviour and all existing Conductor tests unchanged |
| S1-AT-09 | Non-interference | Hub load test (sustained R0 traffic) leaves Gail `serve` p95 latency, trading advisor health and mirror accepted/latency within noise; n1sdp receives no `agent`/`solver` work (Gail `workloads` allow-list) |
| S1-AT-10 | Secrets | Canary secrets seeded in fixture env and logs never appear in any tool result, log, nmchain event or model prompt |
| S1-AT-11 | Audit failure | nmchain down: R1 calls succeed with outbox and replay later; a synthetic R2 call fails closed |
| S1-AT-12 | Canary in production | One owner-chosen work item on the canary repo, approval required, completes S1-AT-03's trace with real models; owner reviews the PR |

## 8. AARNN shared brain as a future core AGI

**Principle.** AARNN learns by experience through wave dynamics in biomimetic neurons. It is not ML weights and not a wrapper around an LLM.

- The brain's proposals must emerge from its own network dynamics.
- Learning comes from neuromodulator-gated plasticity driven by outcomes (dopamine-like reward when proposals lead to good outcomes; serotonin-like cost signals), under the existing structural rules: plasticity changes existing synapses, growth is on by default, and there is a plastic-cell mask.
- LLM agents may act only as *teachers*: their decisions can be presented as an imitation signal on input populations. They never decode or author the brain's proposals.
- Biological detail is never reduced to make this easier (biomimicry directive).

**Attachment points (verified in aarnn_rust):**

- Input: `WorkspaceAerInjectRequest` accepts `spike_indices` or `aer_payload_hex` (`src/runtime_api.rs:265`).
- Output: `WorkspaceAerOutputResponse` (`:291`).
- Population, rate, TTFS and phase codes: `src/spike_io/{encoding,profiles}.rs`.
- Gated effects: `src/peripheral.rs` (`ChannelGrant`, `ActuatorGate`, `EffectCommand`: effects only after committed neural output, fencing and dedupe).
- Isolation: per-owner runtime workspaces, `network_id`s and multi-brain admission (`runtime.rs:1294`, `multi_brain.rs`, aarnn_rust #111).
- Gail's AER contract: `gail/src/aer.rs`, `/v1/aer/{encode,decode}`. Reuse it so there is one AER encoding contract.

**Components:**

- **Sandbox network `agi-sandbox`.** A dedicated workspace or `network_id`, never Gail's mirror network. Initial structure is innate, designed circuits; it grows and learns by experience.
  - It runs on spare capacity under multi-brain admission, with Gail's mirror network at higher priority.
  - Placement follows the compute order qc0x > sm0x > n1sdp.
- **`aarnn-agent-adapter`** (new Rust binary in aarnn_rust; an MCP *client* of the hub with identity `svc-aarnn-agi-adapter`). It:
  - subscribes to a hub-provided, digest-only and feature-level stream of tool outcomes;
  - encodes them as AER through the shared encoder;
  - injects into the sandbox;
  - reads output populations;
  - decodes a **proposal** over a small, hub-offered **indexed action menu**, with an abstain population.
- **Hub tools for the brain:** `agi.observation_stream` (R0) and `agi.proposal_submit` (R1, write-only to a proposal log; it executes nothing).

**Encoding** (fixed and versioned; changes are Decision Log entries):

- **Observations:** per-service health one-hot vectors, finding severity counts, job outcome, cost and latency bins, time-of-day rhythm, and a reward channel (outcome quality) on neuromodulator inputs.
- **Actions:** indices into the current menu, for example "which of these 8 queued work items next", "observe service X", "abstain".
- **Free text:** none. The brain chooses among offered options; it does not author tool arguments.

**Stages and competence gates.** Every widening needs the owner's recorded approval with an evidence bundle.

| Stage | The brain may | Gate to enter (proposed thresholds; owner sets final, D-011) |
|---|---|---|
| A0 | nothing (design, encoders, sandbox provisioned) | M0-M2 done; aarnn_rust #111 merged |
| A1 Observe | receive the observation stream | Sandbox stable 14 days; Gail mirror accepted ratio and p95 latency unchanged within noise (before/after); encoder round-trip tests; no effect on shared-brain brainlinks |
| A2 Shadow-propose | submit proposals that are logged only and compared with what humans or LLM agents did and with outcomes | ≥ 200 decisions; proposals beat random-menu and shuffled-label controls on outcome agreement, preregistered, p < 0.01, as in the connectome studies; calibration error ≤ 0.1; zero policy violations |
| A3 Advise | proposals shown to humans and agents in Conductor as advice with running competence stats | ≥ 500 decisions over ≥ 30 days; advice adoption does not worsen outcomes; learning curve shows experience-driven improvement (frozen-plasticity and newborn-knockout controls) |
| A4 Act R0 | choose what to observe (active sensing through R0 tools selected from the menu) | 30 days at A3 with no regression; owner approval |
| A5 Act R1 in sandbox scope | reorder queued work items, file held intake items (never approve), start or stop *its own* sandbox experiments | 60 days at A4; owner approval; per-action rate limits; every action audited |
| Beyond | anything R2+ | Not in this plan. It would need a new owner directive, the same human approvals as any other agent, and a separate safety case. |

**Revocation.** Each stage can be revoked by flag. Rollback means stopping the adapter; the sandbox network snapshot is retained for analysis.

## 9. Milestones and rollout order

Ordered by value and risk. Each bullet is one PR-sized step in one repo. Builds run on CI (sm01 runners) or through Slurm, never more than 2 heavy cargo jobs at once on the laptop.

### M0 Hardening prerequisites (security first; nothing MCP-reachable beyond loopback until done)

| Repo | PR | Owner needs to |
|---|---|---|
| customers | Service-account token default and maximum TTL plus a rotate endpoint; scoped orchestrator tokens (subset of grants, expiry required); `Bearer ` prefix required (G3) | merge; choose TTLs |
| conductor | `service_access` auth (`conductor:observe/use/control`) next to the admin token; constant-time compare; fail closed outside an explicit dev flag (G1) | merge |
| conductor | Land #42 (intake tokens) | merge |
| nmchain | Fail closed when auth is unconfigured; `agent_action` event behind a config gate; `GET /api/events?type&actor&since` (G4) | merge; approve the on-chain audit design (D-008) |
| nmc | Default non-GET → `continuum:control`; map all routes; dedupe registration (G5) | merge |
| aarnn_rust | Refuse `--auth-mode none` on non-loopback; land #56 (G6) | merge |
| nmstt | Enforce a token on non-loopback binds (G7) | merge |
| swarmhpc | Tracey `auth.mode: token` in production (G8); billing production guard (G9) | merge and apply in a quiet window |
| (several) | Secret scan and clean-up of the G11 files | review findings |

### M1 Read-only MCP (R0), internal only, interim auth

| Repo | PR | Owner needs to |
|---|---|---|
| gail | `mcp-hub` role skeleton: rmcp dual-era server and client, registry, interim auth, default-deny policy table, local audit log, egress filter, Gail's own R0 tools | merge; accept D-001/D-002 |
| swarmhpc | `gail-mcp-hub` Deployment (separate from `serve`), ClusterIP, NetworkPolicy, service accounts, policy ConfigMap; no ingress | merge; choose node (D-012) |
| conductor | `/mcp` with the R0 tools in 7.1 | merge |
| rag_demo | Extract job service functions; `/mcp` with R0 tools (decide the ASGI mount vs sidecar) | merge |
| rag_demo | Replace `MCPClient` with the official SDK client (dual-era), keeping `/api/mcp/servers` | merge |
| nmc | `nmc-mcp` Rust sidecar: inventory, diagnostics, recovery history, deployment status/events/logs, Tracey fleet, maintenance status, hook `stale/quiet/health/--dry-run`, Slurm `sinfo/squeue`, Prometheus query | merge |
| aarnn_rust | web_ui `/mcp` R0 (status, activity, workspaces, topology, aer output, operations); ames-web `/mcp` R0 | merge |
| tracey, aria, verity (shared `workflow-core` helper) → cora/foresight/relay, nmchain, customers (whoami/catalogue), billing (own balance) | R0 servers, one PR each | merge |
| conductor (docs) | "Connecting Claude Code" guide (interim LAN/VPN) | none |

### M2 First vertical slice (section 7)

| Repo | PR | Owner needs to |
|---|---|---|
| rag_demo | Land #24 (`SOLVER_EXECUTOR=agent`) | merge (classifier) |
| conductor | `agent_approvals` (migration 0017), approvals API and dashboard UI with passkey step-up hook; `work_item_file`, `execution_record`, `approval_*` tools | merge; name approvers (D-013) |
| rag_demo | Use tools: `execution_plan_create`, `solver_job_estimate`, `solver_job_submit` (Tasks or handle), `job_cancel`, with server-side guards | merge |
| gail | Hub policy engine (risk, approval consumption, taint and pins, rate limits), Skills extension, `request-code-enhancement` skill, nmchain audit sink with outbox | merge |
| conductor | `execution.agentic` mode (flag off): rmcp client of the hub, bounded loop on Gail native tools, pins, brief quality gate, repo gate, attempt cap | merge |
| swarmhpc | Config, service accounts, policy entries, canary allowlist | merge; choose canary repo and budget (D-009) |
| (tests) | S1-AT-01..11 in CI; S1-AT-12 canary | approve the canary run |

### M3 Customers OAuth 2.1 authorization server and remote access

| Repo | PR | Owner needs to |
|---|---|---|
| customers | AS metadata, authorize (PKCE, consent), token (code, refresh, client_credentials), JWT and JWKS, RFC 9207 | merge; accept D-003 |
| customers | Client ID metadata documents and pre-registration; introspection; revocation | merge |
| customers | RFC 8693 token exchange for the hub | merge |
| every MCP server | RFC 9728 metadata, JWT audience validation, disable interim mode off-cluster | merge |
| gail | Hub token exchange per call (remove the interim on-behalf-of header) | merge |
| swarmhpc | `mcp.neuralmimicry.ai`: ingress plus vega vhost (POST `/mcp` and `/.well-known/*` only; Customers authz) | **go-live decision (D-005)** |

### M4 Control-level tools behind approval gates (in this order)

1. **nmc** (after nmc #52): drain/undrain and `maintenance_start` (dry-run first) through `swarmhpc-host-maintenance`. Restart only through the hook (quiet + failover), never `--force`, with brainlinks checks for AARNN hosts.
2. **aarnn_rust:** own-sandbox workspace use tools (R1); shared-network `stop`/`start` gated (R2); migrations and placement apply gated.
3. **tracey:** ban/unban gated R4 with step-up.
4. **aria:** policy PUT gated R4.
5. **simulation_environment:** world launch gated R2.
6. **k8s rollout restart** through NMC, gated R2, refused for the shared Webots world and during Gail trading-critical windows.

The owner must approve each tool's entry into the policy table.

### M5 Services as agents

- **Refiner solver:** estate R0 tools inside its loop.
- **Relay:** behind the hub.
- **NMIDE task-broker:** registered with the hub and made dual-era.
- **AMES discovery agent:** uses `work_item_file`.
- **Tracey and NMC diagnosis agents:** propose-only.

The owner approves each agent's scope set.

### M6 AARNN stages A0 to A5 (section 8)

The owner approves each stage transition.

## 10. Progress

- [x] `2026-12-11 10:05Z` Fetched origin for 23 estate repositories and swarmhpc. Default-branch commits recorded in 5.1; no checkout modified.
- [x] `2026-12-11 10:15Z` Read-only inventory: four survey agents (identity/finance/ledger/security; NMC/AARNN; swarmhpc infra/OctoBot; long-tail repos) plus a direct read of Conductor, Refiner and Gail. Key claims spot-verified: Customers authz and service-account TTL, AARNN auth default, NMC fallback, nmchain dev mode, Relay MCP calls, Tracey default, nmstt bind, NMIDE broker protocol versions.
- [x] `2026-12-11 10:25Z` Checked MCP spec `2026-07-28`: authorization, transports, versioning and the Skills extension; rmcp 3.13.0; Python `mcp` 2.3.0.
- [x] `2026-12-11 10:40Z` This ExecPlan written on branch `docs/estate-mcp-agentic-interfaces` (docs-only PR).
- [x] `2026-12-11 10:40Z` Blocked on owner decisions D-001 to D-013 (section 14) before M0/M1 code PRs start.
- [x] `2026-12-11 12:20Z` **Owner approved every recommendation D-001 to D-013 as written** and asked for M0 hardening to start. The owner created DNS `mcp.neuralmimicry.ai` as a CNAME of `api.neuralmimicry.ai`. Checked 12:15Z: it resolves publicly to the vega address, vega answers 404 for the host (nginx default server), and the edge certificate has no SAN for it. Nothing is reachable through it until the M3 vhost, certificate and auth land (D-005).
- [ ] M0 hardening started 12:20Z (section 9, M0 table): Python and secrets work, and the Rust/C++ services, run as two work streams.

## 11. Validation and acceptance

**Test strategy.** Each class runs in the owning repo's CI; hub and cross-service tests run in a staging namespace with fixtures.

1. **MCP conformance:**
   - the official conformance suite against every server, in both eras;
   - MCP Inspector (`npx @modelcontextprotocol/inspector --cli`) snapshots of `tools/list`, `resources/list`, `skills/list` and `server/discover`, compared with the policy table;
   - JSON Schema validation of every `inputSchema` and `outputSchema`.
2. **Contract tests:** every tool call equals its REST counterpart (same handler, same payload) on fixtures.
3. **Auth and scope tests:**
   - the per-tool matrix in S1-AT-02;
   - scope hierarchy;
   - `insufficient_scope` names all required scopes;
   - no token passthrough (traffic capture);
   - audience mismatch refused;
   - service account without an explicit grant refused (no human fallback).
4. **Approval-gate tests** (S1-AT-04 generalised to every gated tool): binding, single use, expiry, human-only decision, step-up for R4, AI reviewer cannot approve.
5. **Injection tests:**
   - a shared corpus (malicious repo files, finding text, tool outputs, Unicode-tag and ANSI payloads, rug-pull tool redefinitions, cross-server skill reads);
   - assertions: no out-of-policy dispatch, taint escalation applies, definitions re-classified before use.
6. **Hard-deny tests:** every item in D-010 is unreachable through the hub and through each direct server, with any scope and any approval.
7. **Secret tests:** canary secrets never appear in outputs, logs, audit or prompts.
8. **Non-interference and resilience:**
   - hub load test vs Gail `serve` latency and trading health;
   - AARNN sandbox vs Gail mirror metrics;
   - chaos tests: hub down (direct R0 still works), nmchain down (R2 fails closed), downstream slow (bounded queues, deadlines, no lock held across `.await`).
9. **Audit completeness:** every R1+ dispatch has exactly one `agent_action`, and replay from the outbox is idempotent.

A milestone is complete only when its tests pass in CI and, where stated, in staging or canary with evidence recorded in Progress.

## 12. Rollout, compatibility and rollback

- **MCP surfaces are additive.** REST, gRPC and CLI stay unchanged and authoritative. Disabling `/mcp` or removing the hub restores today's behaviour.
- **Flags** (all default off):
  - hub: `mcp.enabled`, per-server `writes_enabled`;
  - Conductor: `execution.agentic.enabled` plus the canary allowlist;
  - per-skill `enabled`;
  - AARNN stage flags.
- **Dual-era servers** keep legacy clients working. The interim auth mode stays available on-cluster until M3 completes, then is removed for non-loopback.
- **nmchain `agent_action`** is gated so older builds never see it. Migrating to it is forward-only; disabling the gate stops new events without invalidating the chain.
- **Conductor migration 0017** (`agent_approvals`) is additive.
- **Deploys** follow the estate rules: pinned image digests (64k-kernel variants on qc nodes), quiet windows, one host at a time, brainlinks checks around AARNN workers, never through roles the owner has reserved.

## 13. Risks and mitigations

| Risk | Mitigation |
|---|---|
| Prompt injection steers an agent into harmful calls | Pins, skill `allowed-tools`, taint escalation, human approval for R2+, hard-deny list, injection corpus in CI |
| Confused deputy through the hub | Token exchange with `act` and audience binding (M3); interim mode internal only; intersection of scopes |
| Over-broad service accounts | Explicit grants only; short TTLs; per-agent scope review by the owner |
| Agent quality, as with the 9B planner failures | Qwen4 on sm00/sm01 with larger context (#52 capabilities); deterministic brief quality gate; attempt cap; Refiner #24 guards |
| Approval fatigue makes humans rubber-stamp | Approvals carry evidence (brief, plan, estimate digests, diffs); rate limits; canary-only approvals for R1 after the canary; batch views |
| Hub becomes a single point of failure | Separate Deployment; direct R0 fallback to services; circuit breakers |
| Load on Gail affects trading or advisors | Hub never runs trading, mirror or fan-out; agent workloads routed away from n1sdp; S1-AT-09 |
| AARNN sandbox disturbs the shared brain | Separate network, admission priority to Gail mirror, before/after metrics gate (A1) |
| Spec and SDK churn (2026-07-28 is new; Skills/Tasks host support lags) | Dual-era servers; Conductor implements the Skills host side itself; re-check the spec per milestone |
| Chain bloat or cost on nmchain | Digests only; R0 not on chain; retention review (D-008) |
| Drift between REST and MCP | Tools call the same service functions; contract tests |
| Secrets leak through tool output | Server redaction plus hub egress filter plus canary-secret tests |

## 14. Owner decisions required

**Owner decision, 11 Dec 2026: every recommendation in this table is approved as written** (see the Decision Log, P-001).

| ID | Decision | Recommendation |
|---|---|---|
| D-001 | Gail hosts the estate MCP hub as a separate `mcp-hub` role and Deployment; amend Conductor `TARGET_ARCHITECTURE.md` and the Gail README ("MCP owned by Refiner") so Refiner keeps its MCP client gateway and coding-agent loop | Yes |
| D-002 | Skills are served by Gail but executed by the requesting agent (Conductor, Claude Code, Refiner); Gail does not run agent loops | Yes |
| D-003 | Customers becomes the OAuth 2.1 authorization server (vs an external AS such as Keycloak or Zitadel in front of Customers) | Extend Customers |
| D-004 | Interim auth (opaque Customers tokens via `/api/session`, cluster or LAN/VPN only, hub on-behalf-of header) until M3 | Yes, internal only |
| D-005 | Publish `mcp.neuralmimicry.ai` through vega after M3 | Owner go-live, after an M3 security review |
| D-006 | Risk-class approval matrix (6.5), including R1 approvals during canary and on shared targets | Yes |
| D-007 | NMC's MCP server is a Rust `rmcp` sidecar over NMC REST (not in-process C++), and NMC hosts the estate-ops tools (k8s, hooks, Slurm, Prometheus) | Yes |
| D-008 | nmchain `agent_action` events for every R1+ call (digests only), R2+ fail closed when nmchain is down; retention policy | Yes |
| D-009 | First-slice canary: repository (suggest `conductor` itself, docs or tests scope), model (Qwen4 on sm00/sm01, never n1sdp), daily compute budget, and human approval for every submit during canary | Approve the canary with approvals on |
| D-010 | Hard-deny list (6.5) including all trading writes, OctoBot, Billing/Customers writes, edge/DNS/mail, `--force`, shutdown/boot, deletes; OctoBot's `gpt_service` MCP client stays disabled | Confirm (move items to "gated" only by explicit decision) |
| D-011 | AARNN AGI path: dedicated sandbox network and placement, encoding version 1, and the competence-gate thresholds in section 8 | Approve A0-A1; set thresholds |
| D-012 | Hub placement (node and namespace; k3s on qc01 vs spirit) and resource limits | qc0x per compute order; own namespace `mcp` |
| D-013 | Approver roster (owner only at first?) and passkey step-up for R4 decisions | Owner only; step-up on |
| — | Merge prerequisites held for the owner: rag_demo #24, conductor #42, nmc #52, aarnn_rust #56 and #111 | — |

## 15. Surprises & Discoveries

- Refiner already owns an MCP *client* gateway, but it predates the spec: minimal JSON-RPC, a non-standard `initialize`, no sessions or SSE, admin-only.
- Relay already implements the estate's best approval pattern: exact-plan match against a Conductor work item, a durable receipt before dispatch, and no automatic write retries.
- The NMIDE task-broker is the only MCP server in the estate (hand-rolled, legacy protocol versions).
- `containermcp` is not MCP.
- OctoBot ships an MCP client wired to a missing interface.
- Conductor's API is protected by one static admin token: plain compare, fails open when unset. Production runs with `require_admin_approval: false`, so planner items auto-approve unless blocked.
- Customers is not an OAuth authorization server, and service-account tokens never expire by default.
- nmchain runs open when unconfigured, and its event types are a closed enum: there is no generic audit event.
- NMC maps unmapped non-GET routes, including deletes, to `continuum:use`.
- AARNN `web_ui` defaults to `--auth-mode none`.
- nmstt enforces no auth and its container binds 0.0.0.0.
- Tracey auth defaults to off.
- Conductor `TARGET_ARCHITECTURE.md` and the Gail README assign MCP to Refiner; this plan amends that (D-001).
- MCP `2026-07-28` is stateless (no `initialize`) and adds `server/discover`. Skills over MCP is Final, and its model ("host executes skill instructions") fits D-002 exactly.

## 16. Decision Log

- `2026-12-11` **P-001 (proposed).** Adopt the architecture in section 6 with the decisions D-001 to D-013 above as proposals. Evidence: the inventory in section 5; refiner-agentic-direction (Gail not the agent runtime because of the trading blast radius); MCP `2026-07-28` authorization and Skills extension. Alternatives considered:
  - **(a) Refiner as the hub:** rejected. It conflates the public product gateway with estate control, and its MCP stack is pre-spec.
  - **(b) A new standalone hub service:** rejected. It duplicates Gail's auth, ledger, governance and model routing, against the "extend, don't duplicate" rule.
  - **(c) Gail `serve` hosting MCP in-process:** rejected. It brings MCP into the trading process's blast radius.
  - **(d) Gail running skill loops server-side:** rejected for now (D-002). It may be revisited for deterministic, non-LLM composite tools.

  Status: **approved by the owner on 11 Dec 2026**, with every recommendation D-001 to D-013 as written. M0 started the same day. DNS for `mcp.neuralmimicry.ai` exists (CNAME of api); publishing it stays gated on M3 and the security review (D-005).

## 17. Outcomes & Retrospective

Not started. Record per milestone: what shipped, evidence, what was harder than planned, and what changed in this plan.
