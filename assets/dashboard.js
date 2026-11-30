// Conductor admin dashboard behaviour.  Served from /dashboard/app.js so the
// page can run under a Content-Security-Policy without 'unsafe-inline'
// scripts.  Markup for external or LLM-generated data is produced only by the
// escaping renderers in dashboard-render.js (loaded first).
'use strict';
const {
  escapeHtml, formatDateTime, toDateTimeLocal,
  summaryCardsHtml, externalReferenceHtml, estateGraphHtml, servicesHtml, cyclesHtml,
  workItemRowsHtml, traceabilityHtml, messageBlockHtml,
} = globalThis.ConductorRender;
const TOKEN_STORAGE_KEY = 'conductor_admin_token';
// The admin token lives in sessionStorage only: it is scoped to this tab and
// cleared when the tab closes.  Older dashboards kept it in localStorage,
// where it persisted indefinitely; remove that copy on load.
function readStoredToken() {
  try {
    const legacy = window.localStorage.getItem(TOKEN_STORAGE_KEY);
    if (legacy !== null) {
      window.localStorage.removeItem(TOKEN_STORAGE_KEY);
      if (!window.sessionStorage.getItem(TOKEN_STORAGE_KEY)) window.sessionStorage.setItem(TOKEN_STORAGE_KEY, legacy);
    }
    return window.sessionStorage.getItem(TOKEN_STORAGE_KEY) || '';
  } catch (_error) {
    return '';
  }
}
function storeToken(token) {
  try {
    if (token) window.sessionStorage.setItem(TOKEN_STORAGE_KEY, token);
    else window.sessionStorage.removeItem(TOKEN_STORAGE_KEY);
  } catch (_error) {
    // Storage can be unavailable (private mode); the token stays in memory.
  }
}
const state = {
  token: readStoredToken(),
  selectedWorkItemId: localStorage.getItem('conductor_selected_work_item') || '',
  policyPreview: null,
  workItemsOffset: 0,
  workItemsPageSize: 100,
  servicesCache: null,
  servicesFetchedAt: 0,
  cyclesCache: null,
  cyclesFetchedAt: 0,
  graphCache: null,
  graphFetchedAt: 0,
  maintenanceCache: null,
  maintenanceFetchedAt: 0,
  researchProjectsCache: null,
  researchProjectsFetchedAt: 0,
};
const LIVE_REFRESH_MIN_MS = 1500;
const SERVICES_REFRESH_MS = 10000;
const CYCLES_REFRESH_MS = 10000;
const GRAPH_REFRESH_MS = 30000;
const MAINTENANCE_REFRESH_MS = 15000;
const RESEARCH_PROJECTS_REFRESH_MS = 15000;
let eventSource = null;
let eventRetryTimer = null;
let reloadTimer = null;
let loadInFlight = false;
let loadQueued = false;
const els = {
  token: document.getElementById('token'), saveToken: document.getElementById('save-token'), clearToken: document.getElementById('clear-token'),
  authStatus: document.getElementById('auth-status'), summaryCards: document.getElementById('summary-cards'), workItems: document.getElementById('work-items'),
  policyPreview: document.getElementById('policy-preview'),
  eventStatus: document.getElementById('event-status'), services: document.getElementById('services'), cycles: document.getElementById('cycles'), refresh: document.getElementById('refresh'),
  runDiscovery: document.getElementById('run-discovery'), runPlanning: document.getElementById('run-planning'), runExecution: document.getElementById('run-execution'),
  maintenanceWindows: document.getElementById('maintenance-windows'), refreshMaintenance: document.getElementById('refresh-maintenance'),
  traceabilityDetail: document.getElementById('traceability-detail'), externalReferenceSummary: document.getElementById('external-reference-summary'),
  estateGraphSummary: document.getElementById('estate-graph-summary'),
  workItemsStatusFilter: document.getElementById('work-items-status-filter'),
  workItemsServiceFilter: document.getElementById('work-items-service-filter'),
  workItemsSearchFilter: document.getElementById('work-items-search-filter'),
  workItemsApplyFilter: document.getElementById('work-items-apply-filter'),
  workItemsPageLabel: document.getElementById('work-items-page-label'),
  workItemsPrevious: document.getElementById('work-items-previous'),
  workItemsNext: document.getElementById('work-items-next'),
  researchProjects: document.getElementById('research-projects'), researchCreateForm: document.getElementById('research-create-form'),
  researchActionStatus: document.getElementById('research-action-status'), refreshResearch: document.getElementById('refresh-research'),
  syncSelected: document.getElementById('sync-selected'), createJira: document.getElementById('create-jira'), publishConfluence: document.getElementById('publish-confluence'),
};
els.token.value = state.token; updateAuthBadge();
function updateAuthBadge(message) {
  if (message) { els.authStatus.textContent = message; els.authStatus.className = 'status warn'; return; }
  if (state.token) { els.authStatus.textContent = 'Admin token loaded'; els.authStatus.className = 'status ok'; }
  else { els.authStatus.textContent = 'No admin token loaded'; els.authStatus.className = 'status'; }
}
function updateEventBadge(message, tone = '') {
  if (!els.eventStatus) return;
  els.eventStatus.textContent = message;
  els.eventStatus.className = `status ${tone}`.trim();
}
function headers(jsonBody = false) { const out = {}; if (state.token) out['Authorization'] = `Bearer ${state.token}`; if (jsonBody) out['Content-Type'] = 'application/json'; return out; }
async function fetchJson(path, options = {}) {
  const response = await fetch(path, { ...options, headers: { ...headers(Boolean(options.body)), ...(options.headers || {}) } });
  const payload = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(payload.error || `Request failed: ${response.status}`);
  return payload;
}
function closeEventStream() {
  if (eventRetryTimer) {
    clearTimeout(eventRetryTimer);
    eventRetryTimer = null;
  }
  if (eventSource) {
    eventSource.close();
    eventSource = null;
  }
}
function eventStreamUrl() {
  const params = new URLSearchParams();
  if (state.token) params.set('token', state.token);
  const query = params.toString();
  return `/api/v1/executions/stream${query ? `?${query}` : ''}`;
}
function scheduleLoad(delay = LIVE_REFRESH_MIN_MS) {
  if (reloadTimer) clearTimeout(reloadTimer);
  reloadTimer = setTimeout(() => { load(); }, Math.max(delay, LIVE_REFRESH_MIN_MS));
}
function shouldRefresh(lastFetchedAt, refreshWindowMs) {
  return !lastFetchedAt || (Date.now() - lastFetchedAt) >= refreshWindowMs;
}
function resetDashboardCaches() {
  state.servicesCache = null;
  state.servicesFetchedAt = 0;
  state.cyclesCache = null;
  state.cyclesFetchedAt = 0;
  state.graphCache = null;
  state.graphFetchedAt = 0;
  state.maintenanceCache = null;
  state.maintenanceFetchedAt = 0;
  state.researchProjectsCache = null;
  state.researchProjectsFetchedAt = 0;
}
function connectEventStream() {
  if (eventSource || typeof EventSource === 'undefined') {
    if (typeof EventSource === 'undefined') updateEventBadge('Live feed unsupported', 'warn');
    return;
  }
  updateEventBadge('Connecting live feed...', 'warn');
  eventSource = new EventSource(eventStreamUrl());
  eventSource.onopen = () => updateEventBadge('Live feed connected', 'ok');
  eventSource.onmessage = (event) => {
    try {
      const payload = JSON.parse(event.data || '{}');
      const tone = payload.status === 'failure' || payload.status === 'blocked' ? 'bad' : (payload.status === 'success' ? 'ok' : 'warn');
      updateEventBadge(payload.message || payload.event_type || 'Live feed update received', tone);
    } catch (_error) {
      updateEventBadge('Live feed update received', 'ok');
    }
    scheduleLoad(LIVE_REFRESH_MIN_MS);
  };
  eventSource.onerror = () => {
    closeEventStream();
    updateEventBadge('Live feed reconnecting...', 'warn');
    eventRetryTimer = setTimeout(() => { connectEventStream(); }, 1500);
  };
}
function renderSummary(summary) {
  els.summaryCards.innerHTML = summaryCardsHtml(summary);
}
function renderExternalSummary(summary, graph) {
  els.externalReferenceSummary.innerHTML = externalReferenceHtml(summary);
  els.estateGraphSummary.innerHTML = estateGraphHtml(graph);
}
function renderServices(services) {
  els.services.innerHTML = servicesHtml(services);
}
function renderCycles(cycles) {
  els.cycles.innerHTML = cyclesHtml(cycles);
}
function renderMaintenance(payload) {
  if (payload?.__error) {
    els.maintenanceWindows.innerHTML = `<div class="status warn">Maintenance status unavailable: ${escapeHtml(payload.__error)}</div>`;
    return;
  }
  const windows = payload?.windows || [];
  const observations = (payload?.observations || []).map((observation) => {
    const memberRows = Object.entries(observation.members || {}).map(([device, member]) => {
      const bmcState = member.fresh ? 'fresh' : 'stale or unavailable';
      const sensors = (member.critical_sensors || []).map(escapeHtml).join(', ') || 'no critical sensor recorded';
      const services = (member.services || []).map(escapeHtml).join(', ') || 'service mapping unavailable';
      return `<div class="muted"><strong>${escapeHtml(device)}</strong> · BMC ${bmcState} · ${sensors} · services: ${services}</div>`;
    }).join('');
    const state = observation.state === 'active' ? 'Critical battery issue'
      : (observation.state === 'clear' ? 'No critical battery sensor' : `BMC evidence ${observation.state || 'unknown'}`);
    return `<div class="detail-block"><div class="section-head"><strong>${escapeHtml(observation.chassis_label || observation.chassis_id)}</strong><span class="pill">${escapeHtml(state)}</span></div><div class="muted">Last inventory/BMC sample: ${escapeHtml(formatMaintenanceUtc(observation.observed_at))}</div>${memberRows}</div>`;
  }).join('');
  const cards = windows.map((window) => {
    const members = (window.member_device_ids || []).map(escapeHtml).join(' + ');
    const affected = (window.affected_devices || []).map(escapeHtml).join(', ') || 'shared chassis';
    const services = Object.entries(window.services_by_device || {}).map(([device, names]) =>
      `<div class="muted"><strong>${escapeHtml(device)}</strong>: ${(names || []).map(escapeHtml).join(', ') || 'service mapping unavailable'}</div>`
    ).join('');
    const blockers = (window.decision_record?.preparation_blockers || window.preparation_blockers || [])
      .map((reason) => `<li>${escapeHtml(reason)}</li>`).join('');
    const status = window.state === 'accept' ? 'Accepted · preparation blocked'
      : (window.state === 'reject' ? 'Rejected' : 'Suggested');
    const actions = window.state === 'suggested'
      ? `<div class="actions"><button class="secondary" data-maintenance-decision="accept" data-proposal-id="${escapeHtml(window.proposal_id)}">Accept window</button><button class="secondary" data-maintenance-decision="reject" data-proposal-id="${escapeHtml(window.proposal_id)}">Reject</button></div>`
      : '';
    return `<div class="cycle"><div class="section-head"><strong>${escapeHtml(window.chassis_label || window.chassis_id)}</strong><span class="pill">${status}</span></div><div class="muted">Both modules: ${members} · current issue on ${affected}</div><div>Suggested start: <strong>${escapeHtml(formatMaintenanceUtc(window.suggested_window_start))}</strong> · ${escapeHtml(window.duration_minutes)} minutes</div><div>Critical sensors: ${(window.critical_sensors || []).map(escapeHtml).join(', ') || 'none recorded'} · ${window.current_issue ? 'issue active' : 'issue no longer current'}</div>${services}${blockers ? `<details><summary>Preparation blockers</summary><ul>${blockers}</ul></details>` : ''}${actions}</div>`;
  }).join('');
  const groups = (payload?.chassis || []).map((chassis) => `<span class="pill">${escapeHtml(chassis.label)} · ${(chassis.device_ids || []).map(escapeHtml).join(' + ')}</span>`).join(' ');
  const limitation = payload?.limitation || 'Maintenance workload automation is unavailable.';
  els.maintenanceWindows.innerHTML = `<div class="detail-card"><div>${groups || 'No chassis pairs configured.'}</div><div class="status warn">${escapeHtml(limitation)}</div>${observations || '<div class="muted">No Continuum BMC samples have been recorded yet.</div>'}${cards || '<div class="muted">No fresh critical battery issue has produced a maintenance proposal.</div>'}</div>`;
}
function formatMaintenanceUtc(value) {
  if (!value) return 'not scheduled';
  const date = new Date(value);
  return Number.isNaN(date.valueOf()) ? 'invalid schedule' : `${date.toLocaleString('en-GB', { dateStyle: 'medium', timeStyle: 'short', timeZone: 'UTC' })} UTC`;
}
function researchSafeUrl(value) {
  try {
    const url = new URL(value);
    if (url.protocol !== 'https:' || url.username || url.password || url.search || url.hash) return '';
    return url.href;
  } catch (_error) { return ''; }
}
function researchSafeCitationUrl(value) {
  try {
    const url = new URL(value);
    return url.protocol === 'https:' && !url.username && !url.password ? url.href : '';
  } catch (_error) { return ''; }
}
function renderResearchProjects(projects, errorMessage) {
  if (errorMessage) {
    els.researchProjects.innerHTML = `<div class="detail-block"><strong>Research projects unavailable</strong><div class="muted">${escapeHtml(errorMessage)}. A configured Conductor admin token is required to view private project records.</div></div>`;
    return;
  }
  if (!projects.length) {
    els.researchProjects.innerHTML = '<div class="detail-block muted">No research projects have been created. Start with a scoped question, measurable success criteria and an explicit resource ceiling.</div>';
    return;
  }
  const gateNames = ['subject', 'quality', 'evidence', 'privacy', 'safety', 'licensing', 'accessibility'];
  els.researchProjects.innerHTML = projects.map((project) => {
    const id = escapeHtml(project.id);
    const artifacts = (project.artifacts || []).map((artifact) => {
      const url = artifact.access === 'public' ? researchSafeUrl(artifact.url) : '';
      const link = url ? `<a href="${escapeHtml(url)}" target="_blank" rel="noopener noreferrer">Open reviewed public material</a>` : '';
      const restricted = artifact.access === 'customer' ? 'Customer material; authenticated delivery is not connected.' : (artifact.access === 'private' ? 'Private material.' : 'Public link failed URL validation.');
      return `<div class="link-item"><strong>${escapeHtml(artifact.title)}</strong> <span class="pill">${escapeHtml(artifact.media_type)}</span><div class="muted">${escapeHtml(artifact.license || 'No licence recorded')} · ${artifact.reviewed ? 'reviewed' : 'awaiting review'}</div>${link || `<div class="muted">${restricted}</div>`}</div>`;
    }).join('') || '<div class="muted">No generated or reviewed materials recorded yet.</div>';
    const milestones = (project.milestones || []).map((milestone) => `<div class="link-item"><strong>${escapeHtml(milestone.title)}</strong> <span class="pill">${escapeHtml(milestone.status)}</span><div class="muted">Updated ${escapeHtml(formatDateTime(milestone.updated_at))}</div></div>`).join('') || '<div class="muted">No milestones recorded yet.</div>';
    const evidence = (project.evidence_urls || []).map((url) => {
      const safe = researchSafeUrl(url);
      return safe ? `<div><a href="${escapeHtml(safe)}" target="_blank" rel="noopener noreferrer">${escapeHtml(safe)}</a></div>` : `<div class="muted">Invalid evidence URL omitted.</div>`;
    }).join('') || '<div class="muted">No evidence links recorded yet.</div>';
    const factEvidence = (project.fact_evidence || []).map((fact) => {
      const citations = (fact.citations || []).map((citation) => {
        const safe = researchSafeCitationUrl(citation.url);
        const source = safe ? `<a href="${escapeHtml(safe)}" target="_blank" rel="noopener noreferrer">${escapeHtml(citation.title)}</a>` : escapeHtml(citation.title);
        return `<div>${source} · ${escapeHtml(citation.publisher)} · accessed ${escapeHtml(formatDateTime(citation.accessed_at))}</div>`;
      }).join('');
      return `<div class="link-item"><strong>${escapeHtml(fact.claim)}</strong><div class="muted">${(fact.citations || []).length} cited source(s)</div>${citations}</div>`;
    }).join('') || '<div class="muted">No claim-by-claim source matrix recorded.</div>';
    const gates = gateNames.map((name) => {
      const gate = project.review_gates?.[name] || {};
      return `<div><span class="pill">${escapeHtml(name)}: ${gate.approved ? 'approved' : 'pending'}</span><span class="muted">${escapeHtml(gate.reviewer || 'no reviewer')} · ${escapeHtml(formatDateTime(gate.reviewed_at))}</span></div>`;
    }).join('');
    const sandbox = project.sandbox || {};
    const resources = escapeHtml(JSON.stringify(project.resource_limits || {}, null, 2));
    const sandboxManifest = escapeHtml(JSON.stringify(sandbox.resource_manifest || {}, null, 2));
    const patchExample = JSON.stringify({ budget_limit_usdt: project.budget_limit_usdt, budget_spent_usdt: project.budget_spent_usdt, resource_limits: project.resource_limits || {}, milestones: project.milestones || [], evidence_urls: project.evidence_urls || [], fact_evidence: project.fact_evidence || [], artifacts: project.artifacts || [], review_gates: project.review_gates || {}, sandbox: project.sandbox || {} }, null, 2);
    return `<article class="research-card" data-project-card="${id}">
      <div><div class="section-head"><h3>${escapeHtml(project.title)}</h3><span class="pill">${escapeHtml(project.status)}</span></div><div class="muted">${escapeHtml(project.domain)} · ${escapeHtml(project.owner)} · ${escapeHtml(project.visibility)}</div></div>
      <div>${escapeHtml(project.summary)}</div><div class="muted"><strong>Intent:</strong> ${escapeHtml(project.intent)}</div>
      <div><div class="section-head"><span>Progress</span><strong>${escapeHtml(project.progress_pct)}%</strong></div><div class="progress-track" role="progressbar" aria-valuenow="${Math.max(0, Math.min(100, Number(project.progress_pct) || 0))}" aria-valuemin="0" aria-valuemax="100"><span style="width:${Math.max(0, Math.min(100, Number(project.progress_pct) || 0))}%"></span></div></div>
      <div class="muted"><strong>Next action:</strong> ${escapeHtml(project.next_action || 'None recorded')}</div>
      <div class="muted">Budget limit: ${escapeHtml(project.budget_limit_usdt || 'unset')} USDT · spent: ${escapeHtml(project.budget_spent_usdt || 'not recorded')} USDT · Refiner items: ${(project.solver_work_item_ids || []).length}</div>
      <div class="research-fields">
        <div class="research-field"><label>Status</label><select data-project-field="status" data-id="${id}">${['proposed','planning','active','review','published','paused','blocked','completed','withdrawn'].map((status) => `<option value="${status}" ${status === project.status ? 'selected' : ''}>${status}</option>`).join('')}</select></div>
        <div class="research-field"><label>Progress (%)</label><input type="number" min="0" max="100" data-project-field="progress_pct" data-id="${id}" value="${Math.max(0, Math.min(100, Number(project.progress_pct) || 0))}" /></div>
        <div class="research-field wide"><label>Next action</label><input data-project-field="next_action" data-id="${id}" value="${escapeHtml(project.next_action || '')}" maxlength="1000" /></div>
        <div class="actions wide"><button class="secondary" data-project-save="${id}">Save Progress</button><button class="secondary" data-project-queue="${id}" ${['published','withdrawn'].includes(project.status) ? 'disabled' : ''}>Queue Refiner Research</button></div>
      </div>
      <details><summary>Evidence, milestones, review gates, materials and sandbox</summary><div class="detail-card" style="margin-top:10px">
        <div class="detail-block"><h4>Milestones</h4>${milestones}</div><div class="detail-block"><h4>Evidence links</h4>${evidence}</div><div class="detail-block"><h4>Claim-by-claim citations</h4><div class="link-list">${factEvidence}</div><div class="muted">Each factual claim needs two distinct publisher identities and two distinct online HTTPS sources, then an independent evidence review.</div></div>
        <div class="detail-block"><h4>Publication review gates</h4>${gates}</div><div class="detail-block"><h4>Materials</h4><div class="link-list">${artifacts}</div></div>
        <div class="detail-block"><h4>Sandbox tracking</h4><div class="muted">${escapeHtml(sandbox.status || 'not_requested')} · deployment ${escapeHtml(sandbox.deployment_id || 'none')} · expires ${escapeHtml(formatDateTime(sandbox.expires_at))} · cleanup verified ${escapeHtml(formatDateTime(sandbox.cleanup_verified_at))}</div><pre class="mono">${sandboxManifest}</pre><div class="muted">This dashboard records sandbox state; it does not provision or tear down infrastructure.</div></div>
        <div class="detail-block"><h4>Resource limits</h4><pre class="mono">${resources}</pre></div>
        <div class="detail-block"><h4>Advanced metadata patch (JSON)</h4><textarea data-project-patch="${id}" aria-label="Advanced project patch JSON">${escapeHtml(patchExample)}</textarea><button class="secondary" data-project-patch-save="${id}">Save Metadata Patch</button></div>
      </div></details>
      <div class="muted">Updated ${escapeHtml(formatDateTime(project.updated_at))}</div>
    </article>`;
  }).join('');

  els.researchProjects.querySelectorAll('[data-project-save]').forEach((button) => button.addEventListener('click', async () => {
    const id = button.dataset.projectSave;
    const values = {};
    els.researchProjects.querySelectorAll(`[data-id="${id}"][data-project-field]`).forEach((input) => {
      values[input.dataset.projectField] = input.dataset.projectField === 'progress_pct' ? Number(input.value) : input.value;
    });
    await submitResearchPatch(id, values);
  }));
  els.researchProjects.querySelectorAll('[data-project-queue]').forEach((button) => button.addEventListener('click', async () => {
    try {
      await fetchJson(`/api/v1/research-projects/${button.dataset.projectQueue}/queue-research`, { method: 'POST' });
      els.researchActionStatus.textContent = 'Refiner work item created; it remains subject to the standard approval and verification gates.';
      await load(true);
    } catch (error) { els.researchActionStatus.textContent = error.message; }
  }));
  els.researchProjects.querySelectorAll('[data-project-patch-save]').forEach((button) => button.addEventListener('click', async () => {
    const area = els.researchProjects.querySelector(`[data-project-patch="${button.dataset.projectPatchSave}"]`);
    try {
      const values = JSON.parse(area.value);
      if (!values || Array.isArray(values) || typeof values !== 'object') throw new Error('Patch must be a JSON object.');
      await submitResearchPatch(button.dataset.projectPatchSave, values);
    } catch (error) { els.researchActionStatus.textContent = `Invalid project patch: ${error.message}`; }
  }));
}
async function submitResearchPatch(id, values) {
  try {
    await fetchJson(`/api/v1/research-projects/${id}`, { method: 'PATCH', body: JSON.stringify(values) });
    els.researchActionStatus.textContent = 'Project updated.';
    await load(true);
  } catch (error) { els.researchActionStatus.textContent = error.message; }
}
function renderWorkItems(items, pagination = { limit: state.workItemsPageSize, offset: state.workItemsOffset, total: items.length, has_more: false }) {
  els.workItems.innerHTML = workItemRowsHtml(items, state.selectedWorkItemId);
  const total = Number(pagination.total || 0);
  const start = total === 0 ? 0 : Number(pagination.offset || 0) + 1;
  const end = Math.min(Number(pagination.offset || 0) + items.length, total);
  const pageCount = Math.max(1, Math.ceil(total / Number(pagination.limit || state.workItemsPageSize)));
  const pageNumber = Math.floor(Number(pagination.offset || 0) / Number(pagination.limit || state.workItemsPageSize)) + 1;
  els.workItemsPageLabel.textContent = `${start}–${end} of ${total} work items · page ${pageNumber} of ${pageCount}`;
  els.workItemsPrevious.disabled = Number(pagination.offset || 0) === 0;
  els.workItemsNext.disabled = !pagination.has_more;
  els.workItems.querySelectorAll('button[data-action="save"]').forEach((button) => {
    button.addEventListener('click', async () => {
      const id = button.dataset.id; const values = {};
      els.workItems.querySelectorAll(`[data-id="${id}"]`).forEach((el) => {
        const field = el.dataset.field; if (!field) return;
        if (field === 'admin_override' || field === 'execution_approved' || field === 'verification_required') values[field] = el.checked;
        else if (field === 'priority' || field === 'progress_pct') values[field] = Number(el.value);
        else if (field === 'depends_on') values[field] = el.value.split(',').map((item) => item.trim()).filter(Boolean);
        else if (field === 'scheduled_for') {
          if (el.value) values[field] = new Date(el.value).toISOString();
          else values.clear_schedule = true;
        }
        else if (field === 'note') { if (el.value.trim()) values[field] = el.value.trim(); }
        else values[field] = el.value;
      });
      try { await fetchJson(`/api/v1/work-items/${encodeURIComponent(id)}`, { method: 'PATCH', body: JSON.stringify(values) }); await load(); }
      catch (error) { updateAuthBadge(error.message); }
    });
  });
  els.workItems.querySelectorAll('button[data-action="execute"]').forEach((button) => {
    button.addEventListener('click', async () => {
      try {
        await fetchJson(`/api/v1/work-items/${encodeURIComponent(button.dataset.id)}/execute`, { method: 'POST', body: JSON.stringify({ force_schedule: true }) });
        await load();
      } catch (error) { updateAuthBadge(error.message); }
    });
  });
  els.workItems.querySelectorAll('button[data-action="policy-preview"]').forEach((button) => {
    button.addEventListener('click', async () => {
      try {
        state.policyPreview = await fetchJson(`/api/v1/work-items/${encodeURIComponent(button.dataset.id)}/policy-preview`);
        renderPolicyPreview(state.policyPreview);
      } catch (error) {
        renderPolicyPreview(null, error.message);
      }
    });
  });
  els.workItems.querySelectorAll('button[data-action="traceability"]').forEach((button) => {
    button.addEventListener('click', async () => {
      state.selectedWorkItemId = button.dataset.id;
      localStorage.setItem('conductor_selected_work_item', state.selectedWorkItemId);
      await load();
    });
  });
}
function setTraceabilityActionState(enabled) {
  [els.syncSelected, els.createJira, els.publishConfluence].forEach((button) => {
    if (!button) return;
    button.disabled = !enabled;
    button.style.opacity = enabled ? '1' : '0.5';
    button.style.pointerEvents = enabled ? 'auto' : 'none';
  });
}
function renderTraceability(traceability, errorMessage) {
  if (errorMessage) {
    els.traceabilityDetail.innerHTML = messageBlockHtml('Traceability unavailable', errorMessage);
    setTraceabilityActionState(Boolean(state.selectedWorkItemId));
    return;
  }
  if (!traceability) {
    els.traceabilityDetail.innerHTML = '<div class="detail-block"><strong>No work item selected</strong><div class="muted">Choose a work item from the queue to inspect traceability and external links.</div></div>';
    setTraceabilityActionState(false);
    return;
  }
  els.traceabilityDetail.innerHTML = traceabilityHtml(traceability);
  setTraceabilityActionState(true);
}
function renderPolicyPreview(preview, errorMessage) {
  els.policyPreview.replaceChildren();
  const heading = document.createElement('strong');
  heading.textContent = errorMessage ? 'Policy preview unavailable' : `Read-only policy preview · ${preview?.policy?.verdict || 'not evaluated'}`;
  els.policyPreview.append(heading);
  const detail = document.createElement('pre');
  detail.className = 'mono';
  detail.textContent = errorMessage || (preview ? JSON.stringify(preview.policy, null, 2) : 'Select Policy preview on a work item to evaluate current rules without approving or executing it.');
  els.policyPreview.append(detail);
}
async function runSelectedTraceabilityAction(path, body) {
  if (!state.selectedWorkItemId) return;
  try {
    const payload = await fetchJson(path, { method: 'POST', body: JSON.stringify(body || {}) });
    const message = payload.result?.upstream_action || payload.sync?.links?.length || 'updated';
    updateEventBadge(`Traceability action complete: ${message}`, 'ok');
    resetDashboardCaches();
    await load(true);
  } catch (error) {
    updateAuthBadge(error.message);
  }
}
async function load(force = false) {
  if (loadInFlight) {
    loadQueued = true;
    return;
  }
  loadInFlight = true;
  if (reloadTimer) {
    clearTimeout(reloadTimer);
    reloadTimer = null;
  }
  try {
    const refreshServices = force || !state.servicesCache || shouldRefresh(state.servicesFetchedAt, SERVICES_REFRESH_MS);
    const refreshCycles = force || !state.cyclesCache || shouldRefresh(state.cyclesFetchedAt, CYCLES_REFRESH_MS);
    const refreshGraph = force || !state.graphCache || shouldRefresh(state.graphFetchedAt, GRAPH_REFRESH_MS);
    const refreshMaintenance = force || !state.maintenanceCache || shouldRefresh(state.maintenanceFetchedAt, MAINTENANCE_REFRESH_MS);
    const refreshResearchProjects = force || !state.researchProjectsCache || shouldRefresh(state.researchProjectsFetchedAt, RESEARCH_PROJECTS_REFRESH_MS);
    const traceabilityPromise = state.selectedWorkItemId
      ? fetchJson(`/api/v1/work-items/${encodeURIComponent(state.selectedWorkItemId)}/traceability`).catch((error) => ({ __error: error.message }))
      : Promise.resolve(null);
    const workItemsParams = new URLSearchParams({ limit: String(state.workItemsPageSize), offset: String(state.workItemsOffset) });
    if (els.workItemsStatusFilter.value) workItemsParams.set('status', els.workItemsStatusFilter.value);
    if (els.workItemsServiceFilter.value.trim()) workItemsParams.set('target_service', els.workItemsServiceFilter.value.trim());
    if (els.workItemsSearchFilter.value.trim()) workItemsParams.set('search', els.workItemsSearchFilter.value.trim());
    const [summary, services, workItems, cycles, traceability, graph, researchProjects, maintenance] = await Promise.all([
      fetchJson('/api/v1/summary'),
      refreshServices ? fetchJson('/api/v1/services') : Promise.resolve(state.servicesCache),
      fetchJson(`/api/v1/work-items?${workItemsParams.toString()}`),
      refreshCycles ? fetchJson('/api/v1/cycles?limit=10') : Promise.resolve(state.cyclesCache),
      traceabilityPromise,
      refreshGraph ? fetchJson('/api/v1/traceability/graph') : Promise.resolve(state.graphCache),
      refreshResearchProjects
        ? fetchJson('/api/v1/research-projects').catch((error) => ({ __error: error.message }))
        : Promise.resolve(state.researchProjectsCache),
      refreshMaintenance
        ? fetchJson('/api/v1/maintenance-windows').catch((error) => ({ __error: error.message }))
        : Promise.resolve(state.maintenanceCache),
    ]);
    if (refreshServices) {
      state.servicesCache = services;
      state.servicesFetchedAt = Date.now();
    }
    if (refreshCycles) {
      state.cyclesCache = cycles;
      state.cyclesFetchedAt = Date.now();
    }
    if (refreshGraph) {
      state.graphCache = graph;
      state.graphFetchedAt = Date.now();
    }
    if (refreshMaintenance) {
      state.maintenanceCache = maintenance;
      state.maintenanceFetchedAt = Date.now();
    }
    if (refreshResearchProjects) {
      state.researchProjectsCache = researchProjects?.__error ? null : researchProjects;
      state.researchProjectsFetchedAt = Date.now();
    }
    const items = workItems.work_items || workItems;
    const servicesPayload = state.servicesCache || services;
    const cyclesPayload = state.cyclesCache || cycles;
    const graphPayload = state.graphCache || graph;
    renderSummary(summary); renderExternalSummary(summary, graphPayload.graph || graphPayload); renderServices(servicesPayload.services || servicesPayload); renderWorkItems(items, workItems.pagination); renderCycles(cyclesPayload.cycles || cyclesPayload); renderMaintenance(state.maintenanceCache || maintenance); renderTraceability(traceability?.traceability || null, traceability?.__error); renderResearchProjects(researchProjects?.projects || [], researchProjects?.__error); updateAuthBadge();
    connectEventStream();
  } catch (error) {
    closeEventStream();
    updateEventBadge('Live feed offline', '');
    updateAuthBadge(error.message);
  } finally {
    loadInFlight = false;
    if (loadQueued) {
      loadQueued = false;
      scheduleLoad(LIVE_REFRESH_MIN_MS);
    }
  }
}
els.saveToken.addEventListener('click', () => { state.token = els.token.value.trim(); storeToken(state.token); closeEventStream(); resetDashboardCaches(); load(true); });
els.clearToken.addEventListener('click', () => { state.token = ''; els.token.value = ''; storeToken(''); closeEventStream(); resetDashboardCaches(); load(true); });
els.refresh.addEventListener('click', () => { resetDashboardCaches(); load(true); });
els.refreshMaintenance.addEventListener('click', () => { state.maintenanceCache = null; state.maintenanceFetchedAt = 0; load(true); });
els.maintenanceWindows.addEventListener('click', async (event) => {
  const button = event.target.closest('[data-maintenance-decision]');
  if (!button) return;
  button.disabled = true;
  try {
    const decision = button.dataset.maintenanceDecision;
    const proposalId = button.dataset.proposalId;
    await fetchJson(`/api/v1/maintenance-windows/${encodeURIComponent(proposalId)}/decision`, {
      method: 'POST', body: JSON.stringify({ decision }),
    });
    updateEventBadge(`Maintenance window ${decision}ed; preparation status refreshed.`, decision === 'accept' ? 'warn' : 'ok');
    state.maintenanceCache = null;
    state.maintenanceFetchedAt = 0;
    await load(true);
  } catch (error) {
    updateAuthBadge(error.message);
    button.disabled = false;
  }
});
els.workItemsApplyFilter.addEventListener('click', () => { state.workItemsOffset = 0; load(true); });
els.workItemsPrevious.addEventListener('click', () => { state.workItemsOffset = Math.max(0, state.workItemsOffset - state.workItemsPageSize); load(true); });
els.workItemsNext.addEventListener('click', () => { state.workItemsOffset += state.workItemsPageSize; load(true); });
els.refreshResearch.addEventListener('click', () => { state.researchProjectsCache = null; state.researchProjectsFetchedAt = 0; load(true); });
els.researchCreateForm.addEventListener('submit', async (event) => {
  event.preventDefault();
  els.researchActionStatus.textContent = 'Creating private project…';
  try {
    const resourceLimits = JSON.parse(document.getElementById('research-resource-limits').value || '{}');
    if (!resourceLimits || Array.isArray(resourceLimits) || typeof resourceLimits !== 'object') throw new Error('Resource limits must be a JSON object.');
    const budget = document.getElementById('research-budget').value.trim();
    await fetchJson('/api/v1/research-projects', {
      method: 'POST',
      body: JSON.stringify({
        title: document.getElementById('research-title').value,
        domain: document.getElementById('research-domain').value,
        summary: document.getElementById('research-summary').value,
        intent: document.getElementById('research-intent').value,
        owner: 'Conductor',
        budget_limit_usdt: budget || null,
        resource_limits: resourceLimits,
      }),
    });
    els.researchCreateForm.reset();
    els.researchActionStatus.textContent = 'Private project created. Review its scope and limits before queueing research.';
    resetDashboardCaches();
    await load(true);
  } catch (error) { els.researchActionStatus.textContent = error.message; }
});
els.runDiscovery.addEventListener('click', async () => { try { await fetchJson('/api/v1/discovery/run', { method: 'POST' }); resetDashboardCaches(); await load(true); } catch (error) { updateAuthBadge(error.message); } });
els.runPlanning.addEventListener('click', async () => { try { await fetchJson('/api/v1/planning/run', { method: 'POST' }); resetDashboardCaches(); await load(true); } catch (error) { updateAuthBadge(error.message); } });
els.runExecution.addEventListener('click', async () => { try { await fetchJson('/api/v1/execution/run', { method: 'POST' }); resetDashboardCaches(); await load(true); } catch (error) { updateAuthBadge(error.message); } });
els.syncSelected.addEventListener('click', async () => { await runSelectedTraceabilityAction(`/api/v1/work-items/${encodeURIComponent(state.selectedWorkItemId)}/links/sync`, { systems: ['refiner', 'tracey', 'jira', 'confluence'] }); });
els.createJira.addEventListener('click', async () => { await runSelectedTraceabilityAction(`/api/v1/work-items/${encodeURIComponent(state.selectedWorkItemId)}/links/jira`, {}); });
els.publishConfluence.addEventListener('click', async () => { await runSelectedTraceabilityAction(`/api/v1/work-items/${encodeURIComponent(state.selectedWorkItemId)}/links/confluence`, {}); });
window.addEventListener('beforeunload', closeEventStream);
load(true);
