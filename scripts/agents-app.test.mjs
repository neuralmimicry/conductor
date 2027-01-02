// The wiring of the agents page (assets/agents.js) against a small DOM stub:
// where the token goes, what an empty, a refused and a broken connection
// look like, that a missed change leads to a new snapshot, that a replay is
// always called one, and that a page nobody sees does not draw.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const sources = ['dashboard-render.js', 'agents-render.js', 'agents.js']
  .map((file) => readFileSync(new URL(`../assets/${file}`, import.meta.url), 'utf8'));
const PAYLOAD = '<img src=x onerror=alert(1)>';
const encoder = new TextEncoder();

function element() {
  const listeners = {};
  const drawn = [];
  const drawing = new Proxy({}, {
    get: (target, name) => target[name] ?? (name === 'measureText' ? () => ({ width: 10 }) : () => { drawn.push(name); return { addColorStop() {} }; }),
    set: (target, name, value) => { target[name] = value; return true; },
  });
  return {
    drawn,
    innerHTML: '', textContent: '', value: '', className: '', hidden: false, disabled: false, style: {}, listeners,
    clientWidth: 800, clientHeight: 400, width: 0, height: 0, attributes: {},
    addEventListener(name, listener) { listeners[name] = listener; },
    setAttribute(name, value) { this.attributes[name] = value; },
    getContext: () => drawing,
    getBoundingClientRect: () => ({ left: 0, top: 0, width: 800, height: 400 }),
  };
}

function snapshot(runs) {
  return `event: snapshot\ndata: ${JSON.stringify({ at: new Date().toISOString(), window: '15min', window_seconds: 900, runs })}\n\n`;
}

function view(revision, more = {}) {
  const time = new Date().toISOString();
  return {
    run: { run_id: 'r1', label: 'run', mode: 'lab', stoppable: true, revision, started_at: time, updated_at: time, ended_at: null, stop_requested_at: null },
    agents: [{ agent_id: 'a', name: PAYLOAD, role: 'other', state: 'working', state_at: time, first_at: time, last_at: time, steps: 1, input_tokens: 0, output_tokens: 0 }],
    tasks: [], routes: [], events: [], truncated: false,
    score: { accepted: 0, checked: 0, finished: 0, low: null, high: null, reading: 'no_checked_results' }, ...more,
  };
}

/** Starts the page; `answer(n)` gives the n-th answer to the stream.  With
 *  `frame`, the page's clock goes only forward by that many milliseconds for
 *  each picture, so a slow computer draws the same pictures as a fast one. */
function start(answer, token = 'secret-token', pause = 5, { frame = 0, lessMotion = false, afterFrame = () => {} } = {}) {
  let ahead = 1000;
  const clock = { now: () => (frame ? ahead : performance.now()) };
  const everySecond = [];
  const elements = new Map();
  const requests = [];
  const confirmed = [];
  const timers = [];
  const stored = new Map(token ? [['conductor_admin_token', token]] : []);
  const document = {
    hidden: false,
    getElementById(id) { if (!elements.has(id)) elements.set(id, element()); return elements.get(id); },
    createElement: element,
    querySelectorAll: () => [],
    listeners: {},
    addEventListener(name, listener) { this.listeners[name] = listener; },
  };
  const sessionStorage = { getItem: (key) => stored.get(key) ?? null, setItem: (key, value) => stored.set(key, value) };
  const window = {
    sessionStorage, devicePixelRatio: 1, matchMedia: () => ({ matches: lessMotion }), addEventListener() {},
    confirm: (question) => { confirmed.push(question); return true; }, alert: (text) => confirmed.push(text),
  };
  const fetch = async (path, options = {}) => {
    requests.push({ path, options });
    if (options.method === 'POST') return { ok: false, status: 403 };
    return answer(requests.filter((request) => request.options.method !== 'POST').length);
  };
  const context = vm.createContext({
    document, window, fetch, TextDecoder, AbortController, performance: clock, URL, clearTimeout, setInterval: (call) => { everySecond.push(call); },
    requestAnimationFrame: (draw) => { timers.push(setTimeout(() => { ahead += frame; draw(clock.now()); afterFrame(page); }, 1)); },
    setTimeout: (call, wait) => { const timer = setTimeout(call, wait >= 1000 && wait < 45000 ? pause : wait); timer.unref(); return timer; },
  });
  const page = {
    element: (id) => elements.get(id), requests, confirmed, stored, document,
    second: () => { for (const call of everySecond) call(); },
  };
  for (const source of sources) vm.runInContext(source, context);
  return page;
}

/** A stream into which the test writes. */
function openStream(first) {
  const texts = [first];
  let wake = () => {};
  const read = async () => {
    while (!texts.length) await new Promise((resolve) => { wake = resolve; });
    return { done: false, value: encoder.encode(texts.shift()) };
  };
  return { ok: true, status: 200, body: { getReader: () => ({ read }) }, write(text) { texts.push(text); wake(); } };
}

const ago = (seconds) => new Date(Date.now() - seconds * 1000).toISOString();

/** A run of ten minutes with a step every 30 seconds and one message. */
function tenMinutes(revision, more = {}) {
  const agent = (id, first) => ({ agent_id: id, name: id, role: 'other', state: 'working', state_at: ago(first), first_at: ago(first), last_at: ago(30), steps: 10, input_tokens: 0, output_tokens: 0 });
  const events = Array.from({ length: 20 }, (_, index) => ({ event_id: `e${index}`, kind: 'model.finished', agent_id: 'a', at: ago(600 - 30 * index) }));
  events.push({ event_id: 'm', kind: 'message.sent', agent_id: 'a', to_agent_id: 'b', message_kind: 'message', at: ago(290) });
  return view(revision, { agents: [agent('a', 600), agent('b', 300)], events, ...more });
}

const pictureOf = (page) => page.element('canvas').attributes['aria-label'];

/** A stream that stays open after its text, until it is aborted. */
function stream(text) {
  let sent = false;
  return {
    ok: true, status: 200,
    body: { getReader: () => ({ read: () => (sent ? new Promise(() => {}) : (sent = true, Promise.resolve({ done: false, value: encoder.encode(text) }))) }) },
  };
}

/** Waits for turns of the event loop, not for a time: each turn lets the page
 *  do what is due, however slow the computer is. */
async function turns(count) {
  for (let turn = 0; turn < count; turn += 1) await new Promise((resolve) => { setTimeout(resolve, 4); });
}
const settle = () => turns(60);

async function until(what, holds) {
  const limit = performance.now() + 60000;
  while (!holds()) {
    assert.ok(performance.now() < limit, `still waiting: ${what}`);
    await turns(1);
  }
}

test('the token goes into the header only and names are escaped', async () => {
  const page = start(() => stream(snapshot([view(3)])));
  await settle();
  assert.equal(page.requests[0].path, '/api/v1/agents/stream?window=15min');
  assert.equal(page.requests[0].options.headers.Authorization, 'Bearer secret-token');
  for (const request of page.requests) assert.doesNotMatch(request.path, /token/);
  assert.equal(page.element('badge').textContent, 'Lab, live now');
  assert.equal(page.element('empty').hidden, true);
  assert.match(page.element('activity').innerHTML, /&lt;img/);
  for (const id of ['activity', 'steps', 'score', 'scale', 'routes', 'run']) assert.doesNotMatch(page.element(id).innerHTML, /<img/);
  assert.match(page.element('canvas').attributes['aria-label'], /^1 agents, 1 working/);
});

test('another time is asked for at once, also while the page waits to try again', async () => {
  const page = start(() => stream(snapshot([view(3)])));
  await settle();
  page.element('time').value = '1h';
  page.element('time').listeners.change();
  assert.equal(page.requests[0].options.signal.aborted, true);

  const away = start((attempt) => (attempt < 9 ? { ok: false, status: 503 } : stream(snapshot([view(1)]))), 'secret-token', 20000);
  await settle();
  const before = away.requests.length;
  away.element('time').value = 'run';
  away.element('time').listeners.change();
  await settle();
  assert.equal(before, 1);
  assert.deepEqual(away.requests.map((request) => request.path.split('=')[1]), ['15min', 'run']);
});

test('a page without runs says so', async () => {
  const page = start(() => stream(snapshot([])));
  await settle();
  assert.equal(page.element('empty').hidden, false);
  assert.equal(page.element('empty-what').textContent, 'No agents at work');
  assert.equal(page.element('badge').textContent, 'Connected');
  assert.equal(page.element('stop-run').hidden, true);
});

test('without access the page asks for a token and uses the one given', async () => {
  const page = start((attempt) => (attempt === 1 ? { ok: false, status: 401 } : stream(snapshot([view(1)]))), '');
  await settle();
  assert.equal(page.element('sign-in').hidden, false);
  assert.equal(page.requests.length, 1, 'a refused page does not keep asking');
  assert.equal(page.requests[0].options.headers.Authorization, undefined);
  page.element('token').value = ' given ';
  page.element('sign-in').listeners.submit({ preventDefault() {} });
  await settle();
  assert.equal(page.requests[1].options.headers.Authorization, 'Bearer given');
  assert.equal(page.stored.get('conductor_admin_token'), 'given');
  assert.equal(page.element('token').value, '');
  assert.equal(page.element('badge').textContent, 'Lab, live now');
});

test('when Conductor is away the page says so and comes back by itself', async () => {
  const page = start((attempt) => (attempt < 3 ? { ok: false, status: 503 } : stream(snapshot([view(1)]))));
  await settle();
  assert.equal(page.requests.length, 3);
  assert.equal(page.element('badge').textContent, 'Lab, live now');
});

test('a missed change brings a new snapshot', async () => {
  const update = `event: update\ndata: ${JSON.stringify(view(5))}\n\n`;
  const page = start((attempt) => {
    const answer = stream(attempt === 1 ? snapshot([view(3)]) + update : snapshot([view(5)]));
    if (attempt > 1) return answer;
    // The real reader ends with an error when the page aborts the request.
    const reader = answer.body.getReader();
    let reads = 0;
    return { ...answer, body: { getReader: () => ({ read: () => { reads += 1; return reads === 1 ? reader.read() : Promise.reject(new Error('aborted')); } }) } };
  });
  await settle();
  assert.equal(page.requests.length, 2);
  assert.equal(page.requests[0].options.signal.aborted, true);
  assert.equal(page.element('badge').textContent, 'Lab, live now');
});

test('a stop is asked for, sent, and a refusal is told', async () => {
  const page = start(() => stream(snapshot([view(3)])));
  await settle();
  assert.equal(page.element('stop-run').hidden, false);
  assert.equal(page.element('stop-all').hidden, true, 'one run needs one button');
  await page.element('stop-run').listeners.click();
  await settle();
  const stop = page.requests.find((request) => request.options.method === 'POST');
  assert.equal(stop.path, '/api/v1/agent-runs/r1/stop');
  assert.equal(stop.options.headers.Authorization, 'Bearer secret-token');
  assert.match(page.confirmed[0], /^Stop the run run\?/);
  assert.match(page.confirmed[1], /needs the Conductor level "control"/);
});

test('a replay shows the recorded steps again, says so in every picture, and ends in the live view', async () => {
  const pictures = [];
  let clicked = false;
  const page = start(() => stream(snapshot([tenMinutes(3)])), 'secret-token', 5, {
    frame: 400,
    afterFrame: (shown) => {
      if (clicked) pictures.push({ badge: shown.element('badge').textContent, text: pictureOf(shown), clock: shown.element('clock').textContent, button: shown.element('replay').textContent, stop: shown.element('stop-run').hidden, flashes: shown.element('canvas').drawn.filter((name) => name === 'drawImage').length });
      shown.element('canvas').drawn.length = 0;
    },
  });
  await settle();
  assert.equal(page.element('replay').hidden, false);
  assert.equal(page.element('replay').textContent, 'Replay');
  const live = pictureOf(page);
  assert.match(live, /^2 agents, 2 working; 20 steps and 1 messages/);
  clicked = true;
  page.element('replay').listeners.click();
  await until('the end of the replay', () => pictures.length && page.element('badge').textContent === 'Lab, live now');
  await settle();

  const again = pictures.filter(({ badge }) => badge !== 'Lab, live now');
  assert.ok(again.length > 40, `${again.length} pictures`);
  for (const { badge, button, stop } of again) {
    assert.match(badge, /^Lab replay, 2[01] times faster$/);
    assert.equal(button, 'Back to live');
    assert.equal(stop, false, 'stopping stays possible');
  }
  const steps = again.map(({ text }) => Number(text.match(/; (\d+) steps/)[1]));
  assert.ok(steps[0] <= 2 && steps.at(-1) >= 19, 'from the start to the end');
  assert.ok(steps.every((count, index) => !index || count >= steps[index - 1]), 'forwards');
  assert.match(again[0].text, /^1 agents/, 'the second agent comes later');
  assert.match(again.at(-1).text, /^2 agents/);
  assert.ok(new Set(again.map(({ clock }) => clock)).size > 30, 'the clock shows the time of the picture');
  assert.ok(again.some(({ flashes }) => flashes > 1), 'a step arrives with a flash');
  assert.equal(page.element('badge').textContent, 'Lab, live now');
  assert.equal(page.element('replay').textContent, 'Replay');
  assert.equal(pictureOf(page), live);
});

test('reports that arrive during a replay wait for the live view', async () => {
  const source = openStream(snapshot([tenMinutes(3)]));
  const page = start(() => source, 'secret-token', 5, { frame: 20 });
  await settle();
  page.element('replay').listeners.click();
  await settle();
  const fresh = { event_id: 'new', kind: 'model.finished', agent_id: 'a', at: ago(0) };
  source.write(`event: update\ndata: ${JSON.stringify(view(4, { agents: [], events: [fresh] }))}\n\n`);
  for (let second = 0; second < 4; second += 1) { page.second(); await settle(); }
  assert.match(page.element('badge').textContent, /^Lab replay/);
  const during = Number(pictureOf(page).match(/; (\d+) steps/)[1]);
  assert.ok(during < 20, `${during} steps in the middle of the replay`);
  page.element('replay').listeners.click();
  await settle();
  assert.equal(page.element('badge').textContent, 'Lab, live now', 'back at once');
  assert.match(pictureOf(page), /; 21 steps/);
  // Another time ends a replay too.
  page.element('replay').listeners.click();
  await settle();
  assert.match(page.element('badge').textContent, /^Lab replay/);
  page.element('time').value = '1h';
  page.element('time').listeners.change();
  await settle();
  assert.doesNotMatch(page.element('badge').textContent, /replay/);
});

test('a live report does not flash in a replay', async () => {
  const flashes = [];
  const quiet = tenMinutes(3);
  quiet.events = quiet.events.slice(0, 1);
  const source = openStream(snapshot([quiet]));
  const page = start(() => source, 'secret-token', 5, {
    frame: 40,
    afterFrame: (shown) => {
      const { drawn } = shown.element('canvas');
      if (/replay/.test(shown.element('badge').textContent)) flashes.push(drawn.filter((name) => name === 'drawImage').length);
      drawn.length = 0;
    },
  });
  await settle();
  page.element('replay').listeners.click();
  await settle();
  flashes.length = 0;
  for (let index = 0; index < 5; index += 1) {
    const fresh = { event_id: `new${index}`, kind: 'model.finished', agent_id: 'a', at: ago(0) };
    source.write(`event: update\ndata: ${JSON.stringify(view(4 + index, { agents: [], events: [fresh] }))}\n\n`);
    await turns(15);
  }
  assert.ok(flashes.length > 5, `${flashes.length} pictures`);
  assert.deepEqual([...new Set(flashes)], [1], 'only the picture itself');
});

test('without a recorded step there is no replay', async () => {
  const page = start(() => stream(snapshot([view(3)])));
  await settle();
  assert.equal(page.element('replay').hidden, true);
  page.element('replay').listeners.click();
  await settle();
  assert.equal(page.element('badge').textContent, 'Lab, live now');
});

test('who asks for less motion gets a replay without flashes, once a second', async () => {
  const flashes = [];
  const pauses = [];
  let last = 0;
  const page = start(() => stream(snapshot([tenMinutes(3)])), 'secret-token', 60, {
    frame: 1000,
    lessMotion: true,
    afterFrame: (shown) => {
      const drawn = shown.element('canvas').drawn;
      if (/replay/.test(shown.element('badge').textContent)) {
        flashes.push(drawn.filter((name) => name === 'drawImage').length);
        pauses.push(performance.now() - last);
      }
      last = performance.now();
      drawn.length = 0;
    },
  });
  await settle();
  page.element('replay').listeners.click();
  await until('a few pictures of the replay', () => flashes.length > 8);
  assert.deepEqual([...new Set(flashes)], [1], 'only the picture itself');
  assert.ok(Math.min(...pauses.slice(1)) > 50, 'the long pause, not the short one');
});

test('a page in the background draws nothing, and is up to date when it is seen again', async () => {
  const source = openStream(snapshot([tenMinutes(3)]));
  const page = start(() => source, 'secret-token', 5, { frame: 1000 });
  await settle();
  page.document.hidden = true;
  page.document.listeners.visibilitychange();
  await settle();
  page.element('canvas').drawn.length = 0;
  const before = pictureOf(page);
  const clock = page.element('clock').textContent;
  for (let index = 0; index < 20; index += 1) {
    const fresh = { event_id: `new${index}`, kind: 'model.finished', agent_id: 'a', at: ago(0) };
    source.write(`event: update\ndata: ${JSON.stringify(view(4 + index, { agents: [], events: [fresh] }))}\n\n`);
    page.second();
    await turns(15);
  }
  assert.deepEqual([...page.element('canvas').drawn], []);
  assert.equal(pictureOf(page), before);
  assert.equal(page.element('clock').textContent, clock);
  page.document.hidden = false;
  page.document.listeners.visibilitychange();
  await settle();
  assert.ok(page.element('canvas').drawn.length > 0);
  assert.match(pictureOf(page), /; 40 steps/);
});
