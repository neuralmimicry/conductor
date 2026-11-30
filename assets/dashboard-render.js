// Conductor dashboard: escaping primitives and pure HTML renderers.
//
// Every value shown on the dashboard can come from outside Conductor: Jira and
// Confluence titles, Gail (LLM) output, finding text, GitHub metadata, and the
// stdout of validation commands that run code Refiner wrote.  Renderers here
// therefore build markup only through the `html` tagged template, which
// escapes every interpolated value unless it is an `html`/`raw` fragment.
// Plain string concatenation into `innerHTML` is not used for such data.
//
// The module has no DOM access so it can be unit-tested under Node
// (scripts/dashboard-render.test.mjs).  It is served as a classic script at
// /dashboard/render.js and exposes `globalThis.ConductorRender`.
'use strict';
(function exportConductorRender(root) {
  /** Markup that is already safe to insert. */
  class SafeHtml {
    constructor(value) {
      this.value = value;
    }

    toString() {
      return this.value;
    }
  }

  function escapeHtml(value) {
    return String(value ?? '').replace(/[&<>"'`]/g, (character) => ({
      '&': '&amp;',
      '<': '&lt;',
      '>': '&gt;',
      '"': '&quot;',
      "'": '&#39;',
      '`': '&#96;',
    })[character]);
  }

  /** Mark a constant, developer-written fragment as markup.  Never pass data. */
  function raw(value) {
    return new SafeHtml(String(value ?? ''));
  }

  function renderValue(value) {
    if (value instanceof SafeHtml) return value.value;
    if (Array.isArray(value)) return value.map(renderValue).join('');
    if (value === null || value === undefined || value === false) return '';
    return escapeHtml(value);
  }

  /** Tagged template: escapes each interpolation; arrays are concatenated. */
  function html(strings, ...values) {
    let out = strings[0];
    for (let index = 0; index < values.length; index += 1) {
      out += renderValue(values[index]) + strings[index + 1];
    }
    return new SafeHtml(out);
  }

  /** Render `items` with `render`, or `fallback` markup when empty. */
  function each(items, render, fallback = raw('')) {
    const list = Array.isArray(items) ? items : [];
    return list.length ? list.map(render) : fallback;
  }

  /** Only http(s) URLs without credentials are ever used as links. */
  function safeHttpUrl(value) {
    try {
      const url = new URL(String(value));
      if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password) return '';
      return url.href;
    } catch (_error) {
      return '';
    }
  }

  function toneForHealth(health) {
    if (health === 'healthy') return 'var(--ok)';
    if (health === 'degraded') return 'var(--warn)';
    if (health === 'unreachable' || health === 'missing') return 'var(--bad)';
    return 'var(--muted)';
  }

  function formatCounts(map) {
    return Object.entries(map || {}).filter(([, value]) => value > 0).map(([key, value]) => `${key}: ${value}`).join(' · ') || 'none';
  }

  function formatTopCounts(map, limit = 6) {
    return Object.entries(map || {})
      .filter(([, value]) => value > 0)
      .sort((left, right) => Number(right[1] || 0) - Number(left[1] || 0))
      .slice(0, limit)
      .map(([key, value]) => `${key}: ${value}`)
      .join(' · ') || 'none';
  }

  function formatHours(value) {
    if (value === null || value === undefined || Number.isNaN(Number(value))) return 'n/a';
    return `${Number(value).toFixed(1)}h`;
  }

  function formatDateTime(value) {
    if (!value) return 'n/a';
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return value;
    return date.toLocaleString();
  }

  function totalCount(map) {
    return Object.values(map || {}).reduce((total, value) => total + Number(value || 0), 0);
  }

  function toDateTimeLocal(value) {
    if (!value) return '';
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return '';
    const pad = (item) => String(item).padStart(2, '0');
    return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
  }

  function fixed(value, digits) {
    const number = Number(value ?? 0);
    return Number.isFinite(number) ? number.toFixed(digits) : (0).toFixed(digits);
  }

  function summaryCardsHtml(summary) {
    const dora = summary.dora_metrics || {};
    const criticalFindings = (summary.findings_by_severity?.critical || 0) + (summary.findings_by_severity?.high || 0);
    const stagedItems = Object.values(summary.delivery_stage_totals || {}).reduce((total, value) => total + value, 0);
    const cards = [
      ['Services', summary.services_total, `${summary.services_healthy} healthy · ${summary.services_unreachable} unreachable`],
      ['Findings', summary.findings_total, `${criticalFindings} high/critical · ${formatCounts(summary.findings_by_severity)}`],
      ['Queue', summary.work_items_total, `${summary.approvals_waiting} approvals waiting · ${summary.executions_running} running`],
      ['Promotions', stagedItems, `${formatCounts(summary.delivery_stage_totals)} · ${formatCounts(summary.rollout_strategy_totals)}`],
      ['External Refs', totalCount(summary.external_reference_totals), formatCounts(summary.external_reference_totals)],
      ['Prod Deploys', dora.successful_production_deployments ?? 0, `${dora.attempted_production_deployments ?? 0} attempts in ${dora.window_days ?? 0}d`],
      ['Deploy Freq', fixed(dora.deployment_frequency_per_day, 2), 'successful prod deploys / day'],
      ['Lead Time', formatHours(dora.lead_time_hours_median ?? dora.lead_time_hours_average), `median · avg ${formatHours(dora.lead_time_hours_average)}`],
      ['Change Failure', `${fixed(dora.change_failure_rate_pct, 1)}%`, `MTTR ${formatHours(dora.mean_time_to_restore_hours)}`],
      ['Correlated CFR', `${fixed(dora.correlated_change_failure_rate_pct, 1)}%`, `${dora.bug_linked_production_deployments ?? 0} bug-linked · ${dora.incident_linked_production_deployments ?? 0} incident-linked`],
      ['Cycles', summary.cycles_total, summary.latest_cycle ? summary.latest_cycle.summary : 'no cycles yet'],
    ];
    return html`${cards.map(([label, metric, detail]) => html`<article class="card"><div class="label">${label}</div><div class="metric">${metric}</div><div class="muted">${detail}</div></article>`)}`;
  }

  function externalReferenceHtml(summary) {
    const dora = summary.dora_metrics || {};
    const totals = Object.entries(summary.external_reference_totals || {});
    const discovery = summary.latest_discovery;
    return html`
    <div class="detail-block">
      <h3>Reference Totals</h3>
      <div><strong>${totalCount(summary.external_reference_totals)}</strong> persisted external references</div>
      <div class="muted">${totals.length ? formatCounts(summary.external_reference_totals) : 'No external references linked yet.'}</div>
    </div>
    <div class="detail-block">
      <h3>DORA Correlation</h3>
      <div><strong>${fixed(dora.correlated_change_failure_rate_pct, 1)}%</strong> correlated change failure rate</div>
      <div class="muted">${dora.bug_linked_production_deployments ?? 0} bug-linked deployments · ${dora.incident_linked_production_deployments ?? 0} incident-linked deployments</div>
    </div>
    <div class="detail-block">
      <h3>Latest Discovery</h3>
      <div>${discovery ? `${discovery.services_count} services · ${discovery.repositories_count} repositories` : 'No discovery run recorded yet.'}</div>
      <div class="muted">${discovery ? formatDateTime(discovery.finished_at) : ''}</div>
    </div>
  `;
  }

  function estateGraphHtml(graph) {
    const nodeTotals = graph?.node_totals || {};
    const relationshipTotals = graph?.relationship_totals || {};
    const totalEdges = Array.isArray(graph?.edges) ? graph.edges.length : 0;
    return html`
    <div class="detail-block">
      <h3>Estate Graph</h3>
      <div><strong>${totalCount(nodeTotals)}</strong> nodes · <strong>${totalEdges}</strong> edges</div>
      <div class="muted">${formatCounts(nodeTotals)}</div>
      <div class="muted">Top relationships: ${formatTopCounts(relationshipTotals)}</div>
    </div>
  `;
  }

  function servicesHtml(services) {
    return html`${each(services, (service) => {
      const tone = toneForHealth(service.health);
      return html`<tr><td><strong>${service.display_name}</strong><br><span class="muted">${service.kind}</span><br><span class="mono">${service.role_name}</span></td><td><span class="pill" style="color:${tone}; border-color:${tone}33; background:${tone}18;">${service.health}</span></td><td>${service.deployment_environment ? html`<span class="pill">${service.deployment_environment}</span>` : raw('<span class="muted">unknown</span>')}</td><td class="mono">${service.public_url ? html`public: ${service.public_url}<br>` : ''}${service.internal_url ? html`internal: ${service.internal_url}<br>` : ''}${service.repo_path ? html`repo: ${service.repo_path}` : raw('<span class="muted">no repo hint</span>')}</td><td>${each(service.dependencies, (item) => html`<span class="pill">${item}</span>`, raw('<span class="muted">none</span>'))}</td><td>${each(service.capabilities, (item) => html`<span class="pill">${item}</span>`)}</td></tr>`;
    })}`;
  }

  function cyclesHtml(cycles) {
    return html`${each(cycles, (cycle) => html`<div class="cycle"><div><strong>${cycle.summary}</strong></div><div class="muted">${new Date(cycle.finished_at).toLocaleString()} · ${cycle.status}</div><div>${each(cycle.source_services, (item) => html`<span class="pill">${item}</span>`)}</div>${cycle.gail_response ? html`<details><summary>Gail advisory</summary><pre class="mono">${JSON.stringify(cycle.gail_response, null, 2)}</pre></details>` : ''}</div>`, raw('<div class="muted">No improvement cycles recorded yet.</div>'))}`;
  }

  const WORK_STATUSES = ['planned', 'scheduled', 'in_operation', 'success', 'failure', 'aborted', 'on_hold'];
  const DELIVERY_STAGES = ['development', 'testing', 'integration', 'integration_testing', 'uat', 'production'];
  const ROLLOUT_STRATEGIES = ['direct', 'canary', 'red_green'];

  function optionsHtml(values, selected) {
    return values.map((value) => html`<option value="${value}" ${value === selected ? 'selected' : ''}>${value}</option>`);
  }

  function workItemRowsHtml(items, selectedWorkItemId) {
    return html`${each(items, (item) => {
      const id = item.id;
      const dependsOn = item.depends_on || [];
      return html`<tr class="${selectedWorkItemId === id ? 'selected-row' : ''}"><td><strong>${item.title}</strong><br><div class="muted">${item.summary}</div><div>${each(item.tags, (tag) => html`<span class="pill">${tag}</span>`)}</div><div>${each(item.validated_stages, (stage) => html`<span class="pill">${stage}</span>`, raw('<span class="muted">no validated stages yet</span>'))}</div>${dependsOn.length ? html`<div class="muted mono">depends_on: ${dependsOn.join(', ')}</div>` : ''}</td><td><select data-field="status" data-id="${id}">${optionsHtml(WORK_STATUSES, item.status)}</select></td><td><div class="stack"><select data-field="delivery_stage" data-id="${id}">${optionsHtml(DELIVERY_STAGES, item.delivery_stage)}</select><div class="muted">validated ${(item.validated_stages || []).length}/${DELIVERY_STAGES.length}</div></div></td><td><select data-field="rollout_strategy" data-id="${id}">${optionsHtml(ROLLOUT_STRATEGIES, item.rollout_strategy)}</select></td><td><input type="number" data-field="priority" data-id="${id}" value="${item.priority}" /></td><td><input type="number" data-field="progress_pct" data-id="${id}" min="0" max="100" value="${item.progress_pct}" /></td><td><input type="datetime-local" data-field="scheduled_for" data-id="${id}" value="${toDateTimeLocal(item.scheduled_for)}" /></td><td>${item.target_service || raw('<span class="muted">none</span>')}</td><td><div class="row-actions"><label><input type="checkbox" data-field="execution_approved" data-id="${id}" ${item.execution_approved ? 'checked' : ''} /> execution approved</label><label><input type="checkbox" data-field="verification_required" data-id="${id}" ${item.verification_required ? 'checked' : ''} /> verification required</label><input data-field="depends_on" data-id="${id}" value="${dependsOn.join(', ')}" placeholder="comma-separated dependency ids or dedupe keys" />${item.last_execution_id ? html`<div class="muted mono">last execution: ${item.last_execution_id}</div>` : raw('<div class="muted">no execution yet</div>')}<button class="secondary" data-action="policy-preview" data-id="${id}">Policy preview</button><button class="secondary" data-action="execute" data-id="${id}">Execute</button><button class="secondary" data-action="traceability" data-id="${id}">${selectedWorkItemId === id ? 'Selected' : 'Traceability'}</button></div></td><td><div class="row-actions"><label><input type="checkbox" data-field="admin_override" data-id="${id}" ${item.admin_override ? 'checked' : ''} /> admin override</label><textarea data-field="note" data-id="${id}" placeholder="append note"></textarea><button class="secondary" data-action="save" data-id="${id}">Save</button></div></td></tr>`;
    })}`;
  }

  function traceabilityHtml(traceability) {
    const work = traceability.work_item || {};
    const finding = traceability.finding;
    const links = traceability.links || [];
    const executions = traceability.executions || [];
    const validation = traceability.independent_validation || {};
    const validationSummary = validation.summary || JSON.stringify(validation);
    return html`
    <div class="detail-block">
      <h3>${work.title || 'Work Item'}</h3>
      <div class="muted">${work.summary || ''}</div>
      <div>
        <span class="pill">${work.status || 'planned'}</span>
        <span class="pill">${work.delivery_stage || 'development'}</span>
        <span class="pill">${work.rollout_strategy || 'direct'}</span>
      </div>
      <div class="muted">Updated ${formatDateTime(work.updated_at)}</div>
    </div>
    <div class="detail-block">
      <h3>Finding</h3>
      ${finding ? html`<div><strong>${finding.title}</strong></div><div class="muted">${finding.summary || ''}</div><div><span class="pill">${finding.severity}</span><span class="pill">${finding.category}</span><span class="pill">${finding.finding_key}</span></div>` : raw('<div class="muted">No finding linked to this work item.</div>')}
    </div>
    <div class="detail-block">
      <h3>External Links</h3>
      <div class="link-list">
        ${each(links, (link) => {
          const url = safeHttpUrl(link.url);
          return html`<div class="link-item"><div><strong>${link.system}</strong> ${link.reference_type}</div><div class="mono">${link.reference_key}</div><div class="muted">${link.title || ''}</div><div>${link.status ? html`<span class="pill">${link.status}</span>` : ''}${url ? html`<a class="pill" href="${url}" target="_blank" rel="noopener noreferrer">${url}</a>` : (link.url ? html`<span class="pill">${link.url}</span>` : '')}</div></div>`;
        }, raw('<div class="muted">No external links linked yet.</div>'))}
      </div>
    </div>
    <div class="detail-block">
      <h3>Executions</h3>
      ${each(executions.slice(0, 6), (execution) => html`<div><span class="pill">${execution.delivery_stage}</span><span class="pill">${execution.rollout_strategy}</span><span class="pill">${execution.status}</span><span class="muted">${formatDateTime(execution.updated_at)}</span></div>`, raw('<div class="muted">No execution history yet.</div>'))}
    </div>
    <div class="detail-block">
      <h3>Independent Validation</h3>
      <div class="muted">${validationSummary && validationSummary !== '{}' ? validationSummary : 'No independent validation captured yet.'}</div>
      <pre class="mono">${JSON.stringify(validation, null, 2)}</pre>
    </div>
  `;
  }

  function messageBlockHtml(title, message) {
    return html`<div class="detail-block"><strong>${title}</strong><div class="muted">${message}</div></div>`;
  }

  root.ConductorRender = Object.freeze({
    SafeHtml,
    escapeHtml,
    raw,
    html,
    each,
    safeHttpUrl,
    toneForHealth,
    formatCounts,
    formatTopCounts,
    formatHours,
    formatDateTime,
    totalCount,
    toDateTimeLocal,
    summaryCardsHtml,
    externalReferenceHtml,
    estateGraphHtml,
    servicesHtml,
    cyclesHtml,
    workItemRowsHtml,
    traceabilityHtml,
    messageBlockHtml,
  });
}(typeof globalThis !== 'undefined' ? globalThis : this));
