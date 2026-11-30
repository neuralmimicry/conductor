// Smoke test of the dashboard wiring (assets/dashboard.js) against a minimal
// DOM stub: the page loads, renders hostile API data escaped, and keeps the
// admin token out of localStorage (CONDUCTOR-G04).
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const renderSource = readFileSync(new URL('../assets/dashboard-render.js', import.meta.url), 'utf8');
const appSource = readFileSync(new URL('../assets/dashboard.js', import.meta.url), 'utf8');
const PAYLOAD = '<img src=x onerror=alert(1)>';

function element() {
  return {
    innerHTML: '', textContent: '', value: '', className: '', disabled: false, style: {}, dataset: {},
    addEventListener() {}, querySelectorAll() { return []; }, replaceChildren() {}, append() {},
  };
}

function storage(initial = {}) {
  const values = new Map(Object.entries(initial));
  return {
    getItem: (key) => (values.has(key) ? values.get(key) : null),
    setItem: (key, value) => values.set(key, String(value)),
    removeItem: (key) => values.delete(key),
    has: (key) => values.has(key),
  };
}

function responses() {
  const workItem = { id: 'a1', title: PAYLOAD, summary: PAYLOAD, tags: [PAYLOAD], validated_stages: [], depends_on: [], status: 'planned', delivery_stage: 'development', rollout_strategy: 'direct', priority: 1, progress_pct: 0 };
  return {
    '/api/v1/summary': { latest_cycle: { summary: PAYLOAD } },
    '/api/v1/services': { services: [{ display_name: PAYLOAD, capabilities: [PAYLOAD] }] },
    '/api/v1/work-items': { work_items: [workItem], pagination: { limit: 100, offset: 0, total: 1, has_more: false } },
    '/api/v1/cycles': { cycles: [{ summary: PAYLOAD, gail_response: { text: PAYLOAD } }] },
    '/api/v1/traceability/graph': { graph: {} },
    '/api/v1/research-projects': { projects: [] },
    '/api/v1/maintenance-windows': { windows: [], chassis: [] },
  };
}

test('dashboard loads, escapes hostile data and moves the token to sessionStorage', async () => {
  const elements = new Map();
  const document = {
    getElementById(id) { if (!elements.has(id)) elements.set(id, element()); return elements.get(id); },
    createElement: () => element(),
  };
  const localStorage = storage({ conductor_admin_token: 'legacy-token' });
  const sessionStorage = storage();
  const requests = [];
  const fixtures = responses();
  const fetch = async (path, options = {}) => {
    requests.push({ path, options });
    const key = Object.keys(fixtures).find((prefix) => path.startsWith(prefix));
    return { ok: Boolean(key), status: key ? 200 : 404, json: async () => (key ? fixtures[key] : {}) };
  };
  const window = { localStorage, sessionStorage, addEventListener() {} };
  const context = vm.createContext({ document, window, localStorage, sessionStorage, fetch, URL, URLSearchParams, setTimeout, clearTimeout, console });
  vm.runInContext(renderSource, context);
  vm.runInContext(appSource, context);
  for (let attempt = 0; attempt < 50 && !elements.get('work-items').innerHTML; attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }

  assert.equal(localStorage.has('conductor_admin_token'), false, 'legacy persistent token removed');
  assert.equal(sessionStorage.getItem('conductor_admin_token'), 'legacy-token');
  assert.equal(requests[0].options.headers.Authorization, 'Bearer legacy-token');
  for (const id of ['work-items', 'services', 'cycles', 'summary-cards']) {
    const markup = String(elements.get(id).innerHTML);
    assert.ok(markup.length > 0, `${id} rendered`);
    assert.doesNotMatch(markup, /<img/i, `${id} contains no injected markup`);
    assert.match(markup, /&lt;img/, `${id} shows the payload as text`);
  }
});
