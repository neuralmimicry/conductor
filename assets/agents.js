// Agents page: the stream, the picture and the buttons.
//
// The picture is drawn when something was recorded and every few seconds
// while steps grow older.  It moves only while a new step arrives (one
// second), and not at all for readers who ask for less motion.  A replay
// shows the same recorded steps again, faster, and says so.
'use strict';

const Agents = globalThis.ConductorAgents;

// The same place as on the dashboard: this tab only, never kept.
const TOKEN_STORAGE_KEY = 'conductor_admin_token';
const ARRIVAL_MS = 1000;
/** The steps move outwards by less than a pixel in this time. */
const AGEING_MS = 5000;
const DRAWING_MS = 950;
/** However long the time shown is, its replay takes at most this long. */
const REPLAY_SECONDS = 30;
/** With the wait for the screen that is thirty pictures a second; a slow
 *  computer draws fewer and keeps half of its time for other work. */
const REPLAY_DRAWING_MS = 25;
const REPLAY_PANELS_MS = 250;
/** More arrivals than this in one second cannot be told apart. */
const MAX_ARRIVALS = 60;
/** Conductor sends a sign of life every 15 seconds. */
const SILENCE_MS = 45000;
const INK = '#eceef4';
const MUTED = '#9a9fad';
const GROUND = '#07070b';
const FAIL = '#ff6b6b';
const LABEL_FONT = '12px "JetBrains Mono", "SFMono-Regular", Consolas, monospace';

const el = Object.fromEntries([
  'clock', 'elapsed', 'badge', 'run-choice', 'run', 'replay', 'stop-run', 'stop-all', 'steps', 'picture', 'canvas', 'empty', 'empty-what',
  'empty-why', 'sign-in', 'token', 'legend', 'tip', 'scale', 'score', 'time', 'note', 'ended-choice', 'ended', 'ended-text', 'activity', 'routes', 'details', 'table',
].map((id) => [id, document.getElementById(id)]));

const state = Agents.createState();
const lessMotion = window.matchMedia('(prefers-reduced-motion: reduce)');
const layer = document.createElement('canvas');
let connected = false;
let connection = null;
let retry = 0;
let wanted = '15min';
let endPause = () => {};
let arrivals = [];
let hits = [];
let scene = null;
let arrangement = null;
let stale = true;
let lastDrawing = -Infinity;
let lastShown = -Infinity;
let waiting = 0;
let animating = false;
let replay = null;

// ---- access ---------------------------------------------------------------

function storedToken() {
  try { return window.sessionStorage.getItem(TOKEN_STORAGE_KEY) || ''; } catch (_error) { return ''; }
}

let token = storedToken();

function headers() {
  return token ? { Authorization: `Bearer ${token}` } : {};
}

function now() {
  return Date.now() / 1000 + state.clockOffset;
}

/** What the page shows: the chosen run now or, in a replay, as it was. */
function shown() {
  return replay ? { known: replay.known, time: replay.time } : { known: Agents.selectedRun(state), time: now() };
}

// ---- stream ---------------------------------------------------------------

function setConnected(value) {
  if (connected !== value) { connected = value; changedAtOnce(); }
}

function explain(what, why, signIn = false) {
  el['empty-what'].textContent = what;
  el['empty-why'].textContent = why;
  el['sign-in'].hidden = !signIn;
}

function received(name, text) {
  const value = JSON.parse(text);
  if (name === 'snapshot') {
    Agents.applySnapshot(state, value, Date.now() / 1000);
    if (!replay) arrivals = [];
    changedAtOnce();
  } else if (name === 'update') {
    const current = Agents.selectedRun(state);
    const { gap, arrived } = Agents.applyUpdate(state, value);
    if (gap) { connection?.abort(); return; }
    if (!replay && !lessMotion.matches && !document.hidden && current?.run.run_id === value.run.run_id) {
      const at = performance.now();
      for (const step of arrived) arrivals.push({ step, at });
    }
    changed();
  }
}

/** One connection: a snapshot, then every change.  Ends with a reason. */
async function follow() {
  connection = new AbortController();
  let watchdog = 0;
  const alive = () => {
    clearTimeout(watchdog);
    const current = connection;
    watchdog = setTimeout(() => current.abort(), SILENCE_MS);
  };
  alive();
  try {
    const response = await fetch(`/api/v1/agents/stream?window=${wanted}`, { headers: headers(), signal: connection.signal, cache: 'no-store' });
    if (response.status === 401 || response.status === 403) return 'refused';
    if (!response.ok || !response.body) return 'failed';
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    const parse = Agents.eventParser((name, text) => { received(name, text); setConnected(true); retry = 0; });
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return 'closed';
      alive();
      parse(decoder.decode(value, { stream: true }));
    }
  } catch (_error) {
    return 'failed';
  } finally {
    clearTimeout(watchdog);
    setConnected(false);
  }
}

/** Follows the chosen time; a new choice ends the connection. */
async function keepFollowing() {
  for (;;) {
    const asked = wanted;
    const reason = await follow();
    if (asked !== wanted) continue;
    if (reason === 'refused') {
      explain('You need access to see the agents', 'Reading needs the Conductor level "observe".', true);
      changedAtOnce();
      return;
    }
    explain('Conductor does not answer', 'The page tries again by itself.');
    changed();
    const wait = Math.min(30000, 1000 * 2 ** retry);
    retry += 1;
    await new Promise((resolve) => { endPause = resolve; setTimeout(resolve, wait); });
  }
}

// ---- picture --------------------------------------------------------------

const sprites = {};

function sprite(kind) {
  if (sprites[kind]) return sprites[kind];
  const size = 32;
  const canvas = document.createElement('canvas');
  canvas.width = size;
  canvas.height = size;
  const context = canvas.getContext('2d');
  const colour = Agents.KINDS[kind].colour;
  const glow = context.createRadialGradient(size / 2, size / 2, 0, size / 2, size / 2, size / 2);
  glow.addColorStop(0, `${colour}ff`);
  glow.addColorStop(0.16, `${colour}cc`);
  glow.addColorStop(0.3, `${colour}33`);
  glow.addColorStop(1, `${colour}00`);
  context.fillStyle = glow;
  context.fillRect(0, 0, size, size);
  sprites[kind] = canvas;
  return canvas;
}

function at(centre, offset, radius) {
  return { x: centre.x + offset.x * radius, y: centre.y + offset.y * radius };
}

/** Draws the path just laid with a faint glow around it. */
function glow(context, strength, width) {
  context.globalAlpha = strength * 0.13;
  context.lineWidth = width;
  context.stroke();
  context.globalAlpha = strength;
  context.lineWidth = 1;
  context.stroke();
}

/** A thin bent line between two steps of an agent. */
function fibre(context, from, to, bend, strength) {
  const middle = { x: (from.x + to.x) / 2, y: (from.y + to.y) / 2 };
  context.beginPath();
  context.moveTo(from.x, from.y);
  context.quadraticCurveTo(middle.x + (to.y - from.y) * bend, middle.y - (to.x - from.x) * bend, to.x, to.y);
  glow(context, strength, 7);
}

/** The way of one message.  The lines between the same two agents run side
 *  by side in a bundle and part only at its ends. */
function messageWay(step, from, to, start, end) {
  const [a, b] = step.agent < step.to ? [from, to] : [to, from];
  const across = { x: b.y - a.y, y: a.x - b.x };
  const length = Math.hypot(across.x, across.y) || 1;
  const pair = step.agent < step.to ? `${step.agent} ${step.to}` : `${step.to} ${step.agent}`;
  const shift = (Agents.fixedRandom(pair) - 0.5) * 0.24 * length + (Agents.fixedRandom(step.key) - 0.5) * 22;
  const along = (share) => ({
    x: from.x + (to.x - from.x) * share + (across.x / length) * shift,
    y: from.y + (to.y - from.y) * share + (across.y / length) * shift,
  });
  return [start, along(0.34), along(0.66), end];
}

/** The place on that way after a share of it. */
function onTheWay([a, b, c, d], share) {
  const rest = 1 - share;
  const mix = (axis) => rest ** 3 * a[axis] + 3 * rest ** 2 * share * b[axis] + 3 * rest * share ** 2 * c[axis] + share ** 3 * d[axis];
  return { x: mix('x'), y: mix('y') };
}

function label(context, agent, known, centre, radius, time, width) {
  const present = Agents.present(known, agent, time);
  const name = `${agent.label} ${agent.name}`;
  const rest = present.text;
  context.font = LABEL_FONT;
  const nameWidth = context.measureText(`${name}  `).width;
  const whole = nameWidth + context.measureText(rest).width;
  const x = Math.min(Math.max(centre.x - whole / 2, 6), width - whole - 6);
  const y = Math.max(centre.y - radius - 8, 16);
  context.fillStyle = GROUND;
  context.fillRect(x - 6, y - 13, whole + 12, 19);
  context.fillStyle = INK;
  context.fillText(name, x, y);
  context.fillStyle = present.active ? INK : MUTED;
  context.fillText(rest, x + nameWidth, y);
}

/** The agents in the picture.  In a replay everybody has a place from the
 *  start, so that nobody jumps when the next one comes. */
function drawn(known, time) {
  const agents = Agents.shownAgents(known, time, state.showEnded);
  if (!replay) return Agents.drawnAgents(agents);
  const placed = new Set(replay.placed.map((agent) => agent.agent_id));
  return agents.filter((agent) => placed.has(agent.agent_id));
}

/** Draws everything that is known onto the layer behind the arrivals. */
function drawPicture() {
  const { known, time } = shown();
  const width = el.picture.clientWidth;
  const height = el.picture.clientHeight;
  const ratio = Math.min(window.devicePixelRatio || 1, 2);
  for (const canvas of [layer, el.canvas]) {
    if (canvas.width !== Math.round(width * ratio) || canvas.height !== Math.round(height * ratio)) {
      canvas.width = Math.round(width * ratio);
      canvas.height = Math.round(height * ratio);
    }
  }
  const context = layer.getContext('2d');
  context.setTransform(ratio, 0, 0, ratio, 0, 0);
  context.globalCompositeOperation = 'source-over';
  context.globalAlpha = 1;
  context.clearRect(0, 0, width, height);
  hits = [];
  scene = null;
  if (!known) return;

  const agents = drawn(known, time);
  const span = Agents.span(state, known, time);
  const margin = { top: 26, bottom: 34, side: 10 };
  arrangement = Agents.arrange(arrangement, replay ? replay.placed : agents, width - 2 * margin.side, height - margin.top - margin.bottom);
  const { radius } = arrangement;
  const centres = new Map(agents.map(({ agent_id: id }) => {
    const centre = arrangement.centres.get(id);
    return [id, { x: centre.x + margin.side, y: centre.y + margin.top }];
  }));
  scene = { centres, radius, ratio, span, time };

  const steps = [...known.steps.values()].sort((a, b) => (a.at ?? Infinity) - (b.at ?? Infinity));
  const place = (step) => {
    const centre = centres.get(step.agent);
    if (!centre) return [];
    const offset = Agents.stepOffset(step, time, span);
    return [{ step, age: offset.age, ...at(centre, offset, radius) }];
  };
  const placed = steps.flatMap(place);
  const messages = [...known.messages.values()].flatMap(place);

  // The rim: a step that reaches it is as old as the window.
  context.lineWidth = 1;
  for (const agent of agents) {
    const centre = centres.get(agent.agent_id);
    context.strokeStyle = agent.state === 'working' ? '#2c2e39' : '#1b1c24';
    context.beginPath();
    context.arc(centre.x, centre.y, radius, 0, 2 * Math.PI);
    context.stroke();
  }

  context.globalCompositeOperation = 'lighter';
  // Messages: one line for each.
  for (const point of messages) {
    const target = centres.get(point.step.to);
    if (!target) continue;
    context.strokeStyle = '#e6c9da';
    const end = at(target, Agents.arrivalOffset(point.step, time, span), radius);
    const [start, first, second] = messageWay(point.step, centres.get(point.step.agent), target, point, end);
    context.beginPath();
    context.moveTo(start.x, start.y);
    context.bezierCurveTo(first.x, first.y, second.x, second.y, end.x, end.y);
    glow(context, 0.8 - 0.5 * point.age, 9);
  }
  // As with a camera: the more steps, the less light for each, so that a
  // busy cluster is brighter than a quiet one but keeps its colours.
  const light = new Map();
  for (const { step } of placed) light.set(step.agent, (light.get(step.agent) || 0) + 1);
  for (const [id, number] of light) light.set(id, Math.min(1, (40 / number) ** 0.7));
  // From each step of an agent to its next one.
  const before = new Map();
  for (const point of placed) {
    const previous = before.get(point.step.agent);
    if (previous) {
      context.strokeStyle = Agents.KINDS[point.step.kind].colour;
      fibre(context, previous, point, 0.9 * (Agents.fixedRandom(point.step.key) - 0.5), (0.85 - 0.55 * point.age) * light.get(point.step.agent));
    }
    before.set(point.step.agent, point);
  }
  // A wide faint light around each step: where many lie close, it is bright.
  for (const point of placed) {
    context.globalAlpha = (0.1 - 0.05 * point.age) * light.get(point.step.agent);
    context.drawImage(sprite(point.step.kind), point.x - 55, point.y - 55, 110, 110);
  }
  for (const point of placed) {
    context.globalAlpha = (1 - 0.6 * point.age) * Math.max(0.3, light.get(point.step.agent));
    context.drawImage(sprite(point.step.kind), point.x - 14, point.y - 14, 28, 28);
  }
  context.globalCompositeOperation = 'source-over';
  context.globalAlpha = 1;
  for (const point of placed) {
    if (point.step.outcome && point.step.outcome !== 'ok') {
      context.strokeStyle = FAIL;
      context.lineWidth = 1.25;
      context.beginPath();
      context.arc(point.x, point.y, 3.5, 0, 2 * Math.PI);
      context.stroke();
    } else if (point.step.at === null) {
      context.strokeStyle = INK;
      context.lineWidth = 1.5;
      context.beginPath();
      context.arc(point.x, point.y, 6, 0, 2 * Math.PI);
      context.stroke();
    }
  }
  for (const agent of agents) label(context, agent, known, centres.get(agent.agent_id), radius, time, width);
  hits = placed.concat(messages);
}

/** Shows the layer and, on top, the steps that arrive in this second. */
function show(moment) {
  const context = el.canvas.getContext('2d');
  context.setTransform(1, 0, 0, 1, 0, 0);
  context.globalCompositeOperation = 'source-over';
  context.globalAlpha = 1;
  context.clearRect(0, 0, el.canvas.width, el.canvas.height);
  context.drawImage(layer, 0, 0);
  arrivals = arrivals.filter((arrival) => moment - arrival.at < ARRIVAL_MS);
  if (!scene || !arrivals.length) return;
  context.setTransform(scene.ratio, 0, 0, scene.ratio, 0, 0);
  context.globalCompositeOperation = 'lighter';
  const { time } = scene;
  for (const { step, at: start } of arrivals) {
    const centre = scene.centres.get(step.agent);
    if (!centre) continue;
    const progress = Math.min(1, Math.max(0, (moment - start) / ARRIVAL_MS));
    const from = at(centre, Agents.stepOffset(step, time, scene.span), scene.radius);
    const size = 22 + 26 * progress;
    context.globalAlpha = 1 - progress;
    context.drawImage(sprite(step.kind), from.x - size / 2, from.y - size / 2, size, size);
    const target = step.to && scene.centres.get(step.to);
    if (!target) continue;
    const to = at(target, Agents.arrivalOffset(step, time, scene.span), scene.radius);
    const way = messageWay(step, centre, target, from, to);
    const head = Math.min(1, progress * 1.4);
    context.strokeStyle = Agents.KINDS.talk.colour;
    context.lineWidth = 2;
    context.beginPath();
    context.moveTo(from.x, from.y);
    for (let part = 1; part <= 24; part += 1) {
      const place = onTheWay(way, (head * part) / 24);
      context.lineTo(place.x, place.y);
    }
    context.stroke();
    const tip = onTheWay(way, head);
    context.drawImage(sprite('talk'), tip.x - 12, tip.y - 12, 24, 24);
  }
}

function animate(moment) {
  if (document.hidden) arrivals = [];
  // Thirty pictures a second are enough for a light that fades.
  if (moment - lastShown >= 30 || !arrivals.length) {
    lastShown = moment;
    show(moment);
  }
  animating = arrivals.length > 0;
  if (animating) requestAnimationFrame(animate);
}

// ---- replay ---------------------------------------------------------------

function startReplay() {
  const run = Agents.selectedRun(state);
  const part = Agents.replayOf(state, run, now(), REPLAY_SECONDS);
  if (!part) return;
  replay = {
    ...part, run, time: part.from, known: Agents.asOf(run, part.from, part),
    placed: Agents.drawnAgents(part.cast), start: performance.now(), panels: -Infinity,
  };
  arrivals = [];
  requestAnimationFrame(playOn);
}

function endReplay() {
  if (!replay) return;
  replay = null;
  arrivals = [];
  changedAtOnce();
}

function playOn(moment) {
  if (!replay) return;
  const began = performance.now();
  const share = Math.min(1, Math.max(0, (moment - replay.start) / 1000 / replay.seconds));
  const time = replay.from + (replay.to - replay.from) * share;
  if (!lessMotion.matches) {
    for (const step of Agents.arrivedBetween(replay.run, replay.time, time)) arrivals.push({ step, at: moment });
    arrivals = arrivals.slice(-MAX_ARRIVALS);
  }
  replay.time = time;
  replay.known = Agents.asOf(replay.run, time, replay);
  drawPicture();
  show(moment);
  tellTime();
  if (moment - replay.panels >= REPLAY_PANELS_MS) {
    replay.panels = moment;
    drawPanels();
  }
  if (share === 1) { endReplay(); return; }
  const cost = performance.now() - began;
  const pause = lessMotion.matches ? 1000 : Math.max(REPLAY_DRAWING_MS - cost, cost);
  setTimeout(() => requestAnimationFrame(playOn), pause);
}

// ---- page -----------------------------------------------------------------

function put(element, markup) {
  if (element.innerHTML !== markup) element.innerHTML = markup;
}

function drawPanels() {
  const { known, time } = shown();
  const mode = Agents.badge(known, connected);
  el.badge.textContent = mode;
  el.badge.className = replay ? 'badge again' : connected ? 'badge' : 'badge off';
  const live = Agents.selectedRun(state);
  el.replay.hidden = !replay && !Agents.replayOf(state, live, time, REPLAY_SECONDS);
  el.replay.textContent = replay ? 'Back to live' : 'Replay';
  el['run-choice'].hidden = state.runs.size < 2;
  put(el.run, Agents.runOptionsHtml(state));
  el.empty.hidden = Boolean(known);
  if (!known && connected) {
    explain('No agents at work', 'A run appears here as soon as a program reports one.');
  }
  const stoppable = ({ run }) => run.stoppable && !run.ended_at;
  // Stopping always means the run as it is now, also during a replay.
  el['stop-run'].hidden = !live || !stoppable(live);
  el['stop-run'].disabled = Boolean(live?.run.stop_requested_at);
  el['stop-run'].textContent = live?.run.stop_requested_at ? 'Stop requested' : 'Stop this run';
  el['stop-all'].hidden = [...state.runs.values()].filter(stoppable).length < 2;
  const ended = known ? Agents.countEnded(known, time) : 0;
  const span = known ? Agents.span(state, known, time) : 0;
  const left = known ? Agents.shownAgents(known, time, state.showEnded).length - drawn(known, time).length : 0;
  const notes = [
    left ? `${left} more agents are in the table` : '',
    known?.truncated ? 'older steps are left out' : '',
  ].filter(Boolean);
  el.note.hidden = !notes.length;
  el.note.textContent = notes.join(', ');
  el['ended-choice'].hidden = !ended;
  el['ended-text'].textContent = `show ${ended} finished`;
  put(el.steps, Agents.stepsHtml(known, time, state.window));
  put(el.score, Agents.scoreHtml(known));
  put(el.scale, Agents.scaleHtml(known));
  el.scale.className = known?.score?.checked ? 'scale' : 'scale dim';
  put(el.activity, Agents.activityHtml(known, time, span, state.showEnded));
  put(el.routes, Agents.matrixHtml(known, time, state.window, state.showEnded));
  // The table is the live one: a replay does not change it.
  for (const element of document.querySelectorAll('.window')) element.textContent = Agents.WINDOWS[state.window];
  if (el.details.open && !replay) put(el.table, Agents.tableHtml(known, time));
  el.canvas.setAttribute('aria-label', Agents.pictureText(known, state.window));
}

/** Brings picture and panels up to date, at most once a second.  New steps
 *  do not wait for that: they are drawn on top as they arrive. */
function refresh() {
  waiting = 0;
  if (document.hidden || replay) return;
  const moment = performance.now();
  if (stale && moment - lastDrawing >= DRAWING_MS) {
    const time = now();
    stale = false;
    lastDrawing = moment;
    Agents.forgetOldSteps(state, time);
    drawPanels();
    drawPicture();
    startAnimation();
  } else if (arrivals.length) startAnimation();
}

function startAnimation() {
  if (!animating) { animating = true; requestAnimationFrame(animate); }
}

function changed() {
  stale = true;
  // Reports come in bursts: one look for all that arrive in 100 ms.
  if (!waiting) waiting = setTimeout(refresh, 100);
}

/** For what the reader waits for: without the pause. */
function changedAtOnce() {
  lastDrawing = -Infinity;
  changed();
}

function tellTime() {
  const { known, time } = shown();
  el.clock.textContent = `${new Date(time * 1000).toISOString().slice(11, 19)} UTC`;
  el.elapsed.textContent = known ? `/ recorded for ${Agents.duration((known.run.ended_at && !replay ? Date.parse(known.run.ended_at) / 1000 : time) - Date.parse(known.run.started_at) / 1000)}` : '';
}

function everySecond() {
  if (document.hidden || replay) return;
  tellTime();
  if (performance.now() - lastDrawing >= AGEING_MS && state.runs.size) stale = true;
  if (stale) refresh();
}

function tip(event) {
  const { known, time } = shown();
  const box = el.picture.getBoundingClientRect();
  const x = event.clientX - box.left;
  const y = event.clientY - box.top;
  let best = null;
  let bestDistance = 12 ** 2;
  for (const point of hits) {
    const distance = (point.x - x) ** 2 + (point.y - y) ** 2;
    if (distance < bestDistance) { best = point; bestDistance = distance; }
  }
  el.tip.hidden = !best || !known;
  if (el.tip.hidden) return;
  put(el.tip, Agents.stepTipHtml(known, best.step, time));
  el.tip.style.left = `${Math.min(x + 14, box.width - el.tip.offsetWidth - 8)}px`;
  el.tip.style.top = `${Math.min(y + 14, box.height - el.tip.offsetHeight - 8)}px`;
}

async function askToStop(path, question) {
  if (!window.confirm(question)) return;
  let problem = '';
  try {
    const response = await fetch(path, { method: 'POST', headers: headers() });
    if (response.status === 401 || response.status === 403) problem = 'Stopping needs the Conductor level "control".';
    else if (!response.ok) problem = `Conductor refused the stop (${response.status}).`;
  } catch (_error) {
    problem = 'Conductor did not answer. Nothing was stopped.';
  }
  if (problem) window.alert(problem);
}

el.run.addEventListener('change', () => { endReplay(); state.selected = el.run.value; arrivals = []; arrangement = null; changedAtOnce(); });
el.replay.addEventListener('click', () => { if (replay) endReplay(); else startReplay(); });
el.time.addEventListener('change', () => {
  endReplay();
  wanted = el.time.value;
  arrivals = [];
  connection?.abort();
  endPause();
});
el.ended.addEventListener('change', () => { state.showEnded = el.ended.checked; changedAtOnce(); });
el['stop-run'].addEventListener('click', () => {
  const known = Agents.selectedRun(state);
  if (known) askToStop(`/api/v1/agent-runs/${encodeURIComponent(known.run.run_id)}/stop`, `Stop the run ${known.run.label}? Its agents end after their present step.`);
});
el['stop-all'].addEventListener('click', () => askToStop('/api/v1/agent-runs/stop-all', 'Stop all runs that can be stopped? Their agents end after their present step.'));
el['sign-in'].addEventListener('submit', (event) => {
  event.preventDefault();
  token = el.token.value.trim();
  el.token.value = '';
  try { window.sessionStorage.setItem(TOKEN_STORAGE_KEY, token); } catch (_error) { /* The token stays in memory. */ }
  explain('Connecting', '');
  retry = 0;
  keepFollowing();
});
el.details.addEventListener('toggle', () => { changedAtOnce(); });
el.picture.addEventListener('pointermove', tip);
el.picture.addEventListener('pointerleave', () => { el.tip.hidden = true; });
document.addEventListener('visibilitychange', () => { changedAtOnce(); });
window.addEventListener('resize', changed);

el.legend.innerHTML = Agents.legendHtml();
drawPanels();
everySecond();
setInterval(everySecond, 1000);
keepFollowing();
