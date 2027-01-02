// Agents page: what the page knows, where it draws it, and its markup.
//
// Every point is a recorded step and every line a recorded message.  Nothing
// here invents activity: an agent without steps in the window has an empty
// circle, and a page without runs says so.
//
// Names come from outside Conductor, so all markup is built with the escaping
// `html` template of /dashboard/render.js.  The module has no DOM access and
// is tested under Node (scripts/agents-render.test.mjs).  It is served at
// /dashboard/agents-render.js and exposes `globalThis.ConductorAgents`.
'use strict';
(function exportConductorAgents(root) {
  const { html, raw, each } = root.ConductorRender;

  /** The five steps of an orchestrated piece of work, in order, and what
   *  counts as each. */
  const STEPS = [
    ['delegate', 'Delegate', 'Agents started and tasks handed over'],
    ['search', 'Search', 'Files and web pages read or searched with a tool for it; a command that reads is not counted'],
    ['exchange', 'Exchange', 'Messages from one agent to another'],
    ['verify', 'Verify', 'Checks of a result by a program or another agent'],
    ['merge', 'Merge', 'Checked results put together'],
  ];

  /** What a point's colour says.  The three hues stay apart for all common
   *  forms of colour blindness on this background; names, the legend and the
   *  table say the same without colour. */
  const KINDS = {
    read: { label: 'Reads and searches', colour: '#3987e5' },
    change: { label: 'Runs and changes', colour: '#c98500' },
    talk: { label: 'Writing to another agent', colour: '#e0449a' },
    reply: { label: 'Model replies and other steps', colour: '#aeb4c2' },
  };

  /** What an agent does with a tool, in plain words, and its colour. */
  const DOINGS = {
    Bash: ['runs a command', 'change'], run_command: ['runs a command', 'change'], shell: ['runs a command', 'change'],
    Edit: ['changes a file', 'change'], NotebookEdit: ['changes a file', 'change'], edit_file: ['changes a file', 'change'],
    apply_patch: ['changes a file', 'change'], Write: ['writes a file', 'change'], write_file: ['writes a file', 'change'],
    Read: ['reads a file', 'read'], read_file: ['reads a file', 'read'], Grep: ['searches files', 'read'], Glob: ['searches files', 'read'],
    list_files: ['searches files', 'read'], search: ['searches files', 'read'], WebFetch: ['reads the web', 'read'],
    WebSearch: ['searches the web', 'read'], Skill: ['reads a guide', 'read'], ToolSearch: ['looks for a tool', 'read'],
    SendMessage: ['writes to an agent', 'talk'], send_message: ['writes to an agent', 'talk'], Agent: ['starts an agent', 'talk'],
    delegate: ['starts an agent', 'talk'], SubagentHandback: ['hands in its report', 'talk'],
    background_job: ['runs a job in the background', 'change'], Monitor: ['waits for a job', 'reply'], TaskOutput: ['waits for a job', 'reply'], TaskStop: ['stops a job', 'change'],
  };
  const OTHER_TOOL = ['uses another tool', 'reply'];
  const WAITING = 'waits for the model';
  /** A call that goes on while its agent does something else or rests. */
  const JOB = 'background_job';

  /** The times that the page can show, as the server names them. */
  const WINDOWS = { '15min': 'last 15 min', '1h': 'last hour', run: 'whole run' };
  /** An agent that has ended leaves the page after this time. */
  const ENDED_SECONDS = 900;
  /** As many steps of a run as a snapshot can hold. */
  const MAX_STEPS = 10000;
  /** A silence is unusual when it is longer than 95 of 100 in the time
   *  shown, and longer than a minute.  Until 20 are known: two minutes. */
  const UNUSUAL_SHARE = 0.95;
  const FEW_SILENCES = 20;
  const FEW_SILENCES_LIMIT = 120;
  const SHORTEST_LIMIT = 60;
  const MAX_SILENCES = 1000;

  /** More clusters than this cannot be told apart; the table lists them all. */
  const MAX_CLUSTERS = 24;
  const ACTIVITY_BINS = 60;

  // ---- state -------------------------------------------------------------

  function seconds(text) {
    const value = Date.parse(text);
    return Number.isFinite(value) ? value / 1000 : 0;
  }

  /** A number in [0, 1) that is always the same for the same text. */
  function fixedRandom(text) {
    let hash = 2166136261;
    for (let index = 0; index < text.length; index += 1) {
      hash ^= text.charCodeAt(index);
      hash = Math.imul(hash, 16777619);
    }
    hash ^= hash >>> 15;
    hash = Math.imul(hash, 2246822507);
    hash ^= hash >>> 13;
    return (hash >>> 0) / 4294967296;
  }

  function doing(tool) {
    return Object.hasOwn(DOINGS, tool) ? DOINGS[tool] : OTHER_TOOL;
  }

  const routeKey = (from, to) => `${from} ${to}`;

  function createState() {
    return { runs: new Map(), window: '15min', seconds: 900, clockOffset: 0, selected: '', showEnded: false };
  }

  /** Keeps how long a working agent is usually silent, and every state that
   *  was reported.  While a tool runs or an agent rests, silence says
   *  nothing. */
  function listen(known, event, at) {
    const before = known.heard.get(event.agent_id);
    if (event.kind === 'agent.created' || before?.at > at) return;
    if (before?.open && ['model.finished', 'tool.started'].includes(event.kind)) {
      known.silences.push(at - before.at);
      if (known.silences.length > MAX_SILENCES) known.silences.shift();
    }
    known.heard.set(event.agent_id, { at, open: event.kind !== 'agent.status' && (event.kind !== 'tool.started' || event.tool === JOB) });
  }

  function silenceLimit(known) {
    if (known.silences.length < FEW_SILENCES) return FEW_SILENCES_LIMIT;
    const sorted = [...known.silences].sort((a, b) => a - b);
    return Math.max(SHORTEST_LIMIT, sorted[Math.floor(sorted.length * UNUSUAL_SHARE)]);
  }

  function addEvent(known, event) {
    const at = seconds(event.at);
    listen(known, event, at);
    if (event.kind === 'tool.started' || event.kind === 'tool.finished') {
      const key = `${event.agent_id} ${event.call_id}`;
      const step = known.steps.get(key) || {
        key, agent: event.agent_id, kind: doing(event.tool)[1], what: doing(event.tool)[0], tool: event.tool, started: null, at: null, outcome: null,
      };
      if (event.kind === 'tool.started') step.started = at;
      else {
        step.at = at;
        step.lost = false;
        step.outcome = event.outcome;
        if (step.started === null && event.duration_ms != null) step.started = at - event.duration_ms / 1000;
      }
      step.phase = event.step || step.phase || null;
      known.steps.set(key, step);
      return step;
    }
    if (event.kind === 'agent.status') known.states.push({ agent: event.agent_id, at, state: event.agent_state });
    if (event.kind === 'agent.created') known.states.push({ agent: event.agent_id, at, state: 'working' });
    if (event.kind === 'agent.status' || event.kind === 'agent.created') return null;
    const step = {
      key: event.event_id, agent: event.agent_id, kind: 'reply', what: 'model reply', started: at, at, outcome: null, phase: event.step || null,
    };
    if (event.kind === 'message.sent') {
      // A message is a line between two clusters and no step of its own.
      step.kind = 'talk';
      step.what = event.message_kind === 'delegation' ? 'hand-over' : event.message_kind;
      step.to = event.to_agent_id;
      known.messages.set(step.key, step);
      return step;
    }
    if (event.kind === 'task.status') {
      step.what = `task ${event.task_state}`;
      known.taskSeen.set(event.task_id, Math.min(at, known.taskSeen.get(event.task_id) ?? at));
    }
    else if (event.kind === 'artifact.recorded') step.what = `recorded ${event.artifact_kind}`;
    else if (event.kind === 'check.recorded') step.what = `check ${event.verdict}`;
    else {
      if (event.duration_ms != null) step.started = at - event.duration_ms / 1000;
      known.replies.set(event.agent_id, Math.max(at, known.replies.get(event.agent_id) ?? at));
    }
    known.steps.set(step.key, step);
    return step;
  }

  /**
   * A call whose end was never reported (the agent was stopped, or the
   * report was lost) does not stay "running": it ends where it began once
   * its agent has answered again or has stopped, or the run is over.
   * Another tool is no sign, because the tools of one reply run side by
   * side.  A job in the background goes on beside its agent and ends here
   * only with it.  If the end does arrive later, it counts.
   */
  function closeLostCalls(known) {
    for (const step of known.steps.values()) {
      if (step.at !== null) continue;
      const agent = known.agents.get(step.agent);
      const job = step.tool === JOB;
      const going = job ? ['working', 'idle'] : ['working'];
      const stopped = agent && !going.includes(agent.state) && seconds(agent.state_at) >= step.started;
      if (known.run.ended_at || stopped || (!job && known.replies.get(step.agent) > step.started)) {
        step.at = step.started;
        step.lost = true;
      }
    }
  }

  function mergeView(known, view) {
    known.run = view.run;
    known.score = view.score;
    known.truncated = known.truncated || Boolean(view.truncated);
    for (const agent of view.agents) known.agents.set(agent.agent_id, agent);
    for (const task of view.tasks) known.tasks.set(task.task_id, task);
    for (const route of view.routes) known.routes.set(routeKey(route.from, route.to), route);
    const arrived = view.events.map((event) => addEvent(known, event)).filter(Boolean);
    closeLostCalls(known);
    return arrived;
  }

  function newRun(view) {
    const known = {
      run: view.run, score: view.score, agents: new Map(), tasks: new Map(), routes: new Map(), steps: new Map(), messages: new Map(), truncated: false,
      replies: new Map(), states: [], taskSeen: new Map(), heard: new Map(), silences: [],
    };
    mergeView(known, view);
    return known;
  }

  /** Replaces everything: a snapshot is complete. */
  function applySnapshot(state, snapshot, clientNow) {
    state.window = snapshot.window;
    state.seconds = snapshot.window_seconds;
    state.clockOffset = seconds(snapshot.at) - clientNow;
    state.runs = new Map(snapshot.runs.map((view) => [view.run.run_id, newRun(view)]));
    if (!state.runs.has(state.selected)) state.selected = '';
  }

  /**
   * Adds one stored change.  Returns `{gap: true}` when a change before this
   * one was missed (the page then asks for a new snapshot), else the steps
   * that are new, so the page can draw them arriving.
   */
  function applyUpdate(state, view) {
    const known = state.runs.get(view.run.run_id);
    if (!known) {
      if (view.run.revision !== 1) return { gap: true, arrived: [] };
      state.runs.set(view.run.run_id, newRun(view));
      return { gap: false, arrived: [] };
    }
    if (view.run.revision <= known.run.revision) return { gap: false, arrived: [] };
    if (view.run.revision !== known.run.revision + 1) return { gap: true, arrived: [] };
    return { gap: false, arrived: mergeView(known, view) };
  }

  /** The seconds from the rim of a cluster to its middle: the chosen time,
   *  or the whole time of the run as far as it is known. */
  function span(state, known, now) {
    if (state.seconds !== null) return state.seconds;
    let start = Math.min(now - 60, known.truncated ? Infinity : seconds(known.run.started_at));
    for (const step of known.steps.values()) start = Math.min(start, step.at ?? now);
    return now - start;
  }

  /** Forgets steps older than the window, so a page left open stays small. */
  function forgetOldSteps(state, now) {
    for (const known of state.runs.values()) {
      for (const [key, step] of known.steps) {
        if (step.at !== null && state.seconds !== null && now - step.at > state.seconds) known.steps.delete(key);
      }
      for (const [key, message] of known.messages) {
        if (state.seconds !== null && now - message.at > state.seconds) known.messages.delete(key);
      }
      known.states = known.states.filter((entry) => state.seconds === null || now - entry.at <= state.seconds).slice(-MAX_STEPS);
      for (const kept of [known.steps, known.messages]) {
        for (const key of kept.keys()) {
          if (kept.size <= MAX_STEPS) break;
          kept.delete(key);
          known.truncated = true;
        }
      }
    }
  }

  /**
   * The part of the run that can be shown again: from the first recorded
   * step in the time shown to now or to the end of the run.  It is played
   * in at most `length` seconds and always a whole number of times faster,
   * so that the speed on the page is exact.  When older steps are left out,
   * it starts with the first one that has ended: a call without an end can
   * be much older than the rest.  Its cast are the agents that are shown
   * from start to end.  Null: nothing to show.
   */
  function replayOf(state, known, now, length) {
    const to = known?.run.ended_at ? Math.min(now, seconds(known.run.ended_at)) : now;
    let first = Infinity;
    for (const step of [...(known?.steps.values() || []), ...(known?.messages.values() || [])]) {
      if (!known.truncated) first = Math.min(first, step.started ?? step.at);
      else if (step.at !== null && !step.lost) first = Math.min(first, step.at);
    }
    const from = Math.max(first, state.seconds === null ? -Infinity : now - state.seconds);
    if (!(to - from >= 1)) return null;
    const speed = Math.ceil((to - from) / length);
    const cast = listAgents(known).filter((agent) => seconds(agent.last_at) >= from || !hasEnded(agent, to));
    return { from, to, speed, seconds: (to - from) / speed, cast };
  }

  /**
   * The run as it was at an earlier moment, for a replay: who was there,
   * what had been recorded and what was running.  What the recorded events
   * do not say is left out, not guessed: an agent that worked without an
   * event in the time shown has no state yet, and the score belongs to the
   * live view.  A call from before that time tells of its agent only while
   * the agent waits for it: otherwise it has gone on since, unseen.
   * `replay` is what `replayOf` has returned.
   */
  function asOf(known, moment, replay) {
    const steps = new Map();
    const messages = new Map();
    const routes = new Map();
    const last = new Map();
    const heard = (agent, at, state) => {
      if (!(last.get(agent)?.at > at)) last.set(agent, { at, state });
    };
    for (const [key, step] of known.steps) {
      if (step.at !== null && step.at <= moment) steps.set(key, step);
      else if (step.tool && step.started !== null && step.started <= moment) steps.set(key, { ...step, at: null, outcome: null });
      else continue;
      const shown = steps.get(key);
      const waitsForIt = shown.at === null && shown.tool !== JOB;
      if (waitsForIt || !((shown.at ?? shown.started) < replay.from)) heard(shown.agent, shown.at ?? shown.started, 'working');
    }
    for (const [key, message] of known.messages) {
      if (message.at > moment) continue;
      messages.set(key, message);
      heard(message.agent, message.at, 'working');
      const route = routeKey(message.agent, message.to);
      routes.set(route, { from: message.agent, to: message.to, count: (routes.get(route)?.count || 0) + 1 });
    }
    // At the same moment the reported state stands, as in Conductor.
    for (const { agent, at, state } of known.states) if (at <= moment) heard(agent, at, state);
    const agents = new Map();
    for (const [id, agent] of known.agents) {
      if (seconds(agent.first_at) > moment) continue;
      if (seconds(agent.last_at) <= moment) { agents.set(id, agent); continue; }
      const then = last.get(id);
      const same = seconds(agent.state_at) <= moment;
      const state = same && (then || agent.state !== 'working') ? agent.state : then?.state ?? 'unknown';
      const at = new Date(Math.max(then?.at ?? 0, same ? seconds(agent.state_at) : 0) * 1000).toISOString();
      agents.set(id, { ...agent, state, state_at: at, last_at: at });
    }
    const tasks = new Map();
    for (const [id, task] of known.tasks) {
      if (seconds(task.state_at) <= moment) tasks.set(id, task);
      else if (known.taskSeen.get(id) <= moment) tasks.set(id, { ...task, state: 'working' });
    }
    return { ...known, agents, tasks, routes, steps, messages, score: null, replay };
  }

  /** The steps and messages that were recorded after `from`, until `to`. */
  function arrivedBetween(known, from, to) {
    return [...known.steps.values(), ...known.messages.values()].filter((step) => step.at !== null && step.at > from && step.at <= to);
  }

  /** The chosen run, or the one that changed last. */
  function selectedRun(state) {
    const chosen = state.runs.get(state.selected);
    if (chosen) return chosen;
    return sortedRuns(state)[0] || null;
  }

  function sortedRuns(state) {
    return [...state.runs.values()].sort((a, b) => (
      Number(Boolean(a.run.ended_at)) - Number(Boolean(b.run.ended_at))
      || seconds(b.run.updated_at) - seconds(a.run.updated_at)
      || (a.run.run_id < b.run.run_id ? -1 : 1)
    ));
  }

  /** Agents in the order in which they appeared, with a short label. */
  function listAgents(known) {
    return [...known.agents.values()]
      .sort((a, b) => seconds(a.first_at) - seconds(b.first_at) || (a.agent_id < b.agent_id ? -1 : 1))
      .map((agent, index) => ({ ...agent, label: `A${index + 1}` }));
  }

  function hasEnded(agent, now) {
    return !['working', 'idle'].includes(agent.state) && now - seconds(agent.last_at) > ENDED_SECONDS;
  }

  /** Who has ended a while ago is shown only on request.  Labels do not
   *  change, and the table has everybody.  In a replay nobody leaves. */
  function shownAgents(known, now, showEnded) {
    if (known.replay) {
      const cast = new Set(known.replay.cast.map((agent) => agent.agent_id));
      return listAgents(known).filter((agent) => cast.has(agent.agent_id));
    }
    return listAgents(known).filter((agent) => showEnded || !hasEnded(agent, now));
  }

  /** The rows of the lists.  In a replay they are the same all the time:
   *  who comes later has an empty row until then. */
  function rowsOf(known, now, showEnded) {
    return known.replay ? known.replay.cast : shownAgents(known, now, showEnded);
  }

  function countEnded(known, now) {
    if (known.replay) return 0;
    return listAgents(known).filter((agent) => hasEnded(agent, now)).length;
  }

  /** The agents that have a place in the picture: when there are too many,
   *  those heard of last. */
  function drawnAgents(agents) {
    if (agents.length <= MAX_CLUSTERS) return agents;
    const recent = new Set([...agents]
      .sort((a, b) => seconds(b.last_at) - seconds(a.last_at) || (a.agent_id < b.agent_id ? -1 : 1))
      .slice(0, MAX_CLUSTERS).map((agent) => agent.agent_id));
    return agents.filter((agent) => recent.has(agent.agent_id));
  }

  /** What an agent does now, or how long it is silent. */
  function present(known, agent, now) {
    let running = null;
    let job = false;
    for (const step of known.steps.values()) {
      if (step.agent !== agent.agent_id || step.at !== null) continue;
      if (step.tool === JOB) job = true;
      else if (!running || step.started > running.started) running = step;
    }
    const silent = now - seconds(agent.last_at);
    if (agent.state === 'unknown') return { active: false, text: 'nothing shown yet' };
    if (agent.state === 'working') {
      if (running) return { active: true, text: running.what };
      if (silent <= silenceLimit(known)) return { active: true, text: WAITING };
      return { active: false, text: `no news for ${duration(silent)}` };
    }
    return { active: false, text: `${agent.state === 'idle' && job ? 'waits for a job' : agent.state}, ${duration(silent)}` };
  }

  function duration(value) {
    const whole = Math.max(0, Math.round(value));
    if (whole < 60) return `${whole} s`;
    if (whole < 3600) return `${Math.floor(whole / 60)} min`;
    if (whole < 86400) return `${Math.floor(whole / 3600)} h ${Math.floor((whole % 3600) / 60)} min`;
    return `${Math.floor(whole / 86400)} d ${Math.floor((whole % 86400) / 3600)} h`;
  }

  // ---- geometry ----------------------------------------------------------

  const CAPACITIES = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 15, 19, MAX_CLUSTERS];

  /**
   * `capacity` places in a field of `width` by `height`, evenly spread and
   * always the same for the same size.  Returns the places from the middle
   * outwards and the radius that keeps neighbours apart.
   */
  function places(capacity, width, height) {
    const random = (index, axis) => fixedRandom(`${capacity}/${index}/${axis}`);
    let points = Array.from({ length: capacity }, (_, index) => ({ x: random(index, 'x') * width, y: random(index, 'y') * height }));
    const columns = 36;
    const rows = Math.max(8, Math.round((columns * height) / width));
    for (let round = 0; round < 40; round += 1) {
      const sums = points.map(() => ({ x: 0, y: 0, n: 0 }));
      for (let row = 0; row < rows; row += 1) {
        for (let column = 0; column < columns; column += 1) {
          const x = ((column + 0.5) / columns) * width;
          const y = ((row + 0.5) / rows) * height;
          let best = 0;
          let bestDistance = Infinity;
          points.forEach((point, index) => {
            const distance = (point.x - x) ** 2 + (point.y - y) ** 2;
            if (distance < bestDistance) { best = index; bestDistance = distance; }
          });
          sums[best].x += x; sums[best].y += y; sums[best].n += 1;
        }
      }
      points = points.map((point, index) => (sums[index].n
        ? { x: sums[index].x / sums[index].n, y: sums[index].y / sums[index].n }
        : point));
    }
    let gap = Infinity;
    points.forEach((a, i) => {
      gap = Math.min(gap, 2 * a.x, 2 * (width - a.x), 2 * a.y, 2 * (height - a.y));
      points.slice(i + 1).forEach((b) => { gap = Math.min(gap, Math.hypot(a.x - b.x, a.y - b.y)); });
    });
    points.sort((a, b) => Math.hypot(a.x - width / 2, a.y - height / 2) - Math.hypot(b.x - width / 2, b.y - height / 2));
    return { points, radius: gap * 0.48 };
  }

  /**
   * Gives every agent a place and lets it keep it: who comes takes a free
   * place, who goes leaves one.  Only when the places run out, or when half
   * of them are empty, or the field changes, are all placed anew, with the
   * coordinator in the middle.  `before` is the last arrangement or null.
   */
  function arrange(before, agents, width, height) {
    const needed = CAPACITIES.find((value) => value >= agents.length) || MAX_CLUSTERS;
    const keep = before && before.width === width && before.height === height
      && agents.length <= before.capacity && agents.length * 2 > before.capacity;
    const layout = keep ? before : { capacity: needed, width, height, ...places(needed, width, height) };
    const slots = new Map();
    if (keep) {
      for (const { agent_id: id } of agents) if (before.slots.has(id)) slots.set(id, before.slots.get(id));
    }
    const taken = new Set(slots.values());
    const hubFirst = [...agents].sort((a, b) => Number(b.role === 'coordinator') - Number(a.role === 'coordinator'));
    let free = 0;
    for (const { agent_id: id } of hubFirst) {
      if (slots.has(id)) continue;
      while (taken.has(free)) free += 1;
      taken.add(free);
      slots.set(id, free);
    }
    return { ...layout, slots, centres: new Map(agents.map(({ agent_id: id }) => [id, layout.points[slots.get(id)]])) };
  }

  /**
   * Where a step is drawn in its cluster (unit circle).  The distance from
   * the middle is the age: a new step is in the middle and reaches the rim
   * when the time shown ends.  The direction belongs to the tool.
   */
  function stepOffset(step, now, span_) {
    const age = step.at === null ? 0 : Math.min(1, Math.max(0, (now - step.at) / span_));
    const spread = fixedRandom(`${step.key}/1`) + fixedRandom(`${step.key}/2`) + fixedRandom(`${step.key}/3`) - 1.5;
    const width = step.tool ? 1.5 : 4.2;
    const angle = fixedRandom(`${step.agent}/${step.what}`) * 2 * Math.PI + spread * width;
    const distance = 0.05 + 0.95 * age ** 0.75;
    return { x: Math.cos(angle) * distance, y: Math.sin(angle) * distance, age };
  }

  /** Where a message ends in the cluster of the agent that received it. */
  function arrivalOffset(step, now, span_) {
    const age = Math.min(1, Math.max(0, (now - step.at) / span_));
    const angle = fixedRandom(`${step.key}/to`) * 2 * Math.PI;
    const distance = 0.05 + 0.95 * age ** 0.75;
    return { x: Math.cos(angle) * distance, y: Math.sin(angle) * distance, age };
  }

  // ---- stream ------------------------------------------------------------

  /** Splits server-sent events out of text that arrives in pieces. */
  function eventParser(onEvent) {
    let rest = '';
    return (text) => {
      rest += text;
      const blocks = rest.split(/\r?\n\r?\n/);
      rest = blocks.pop();
      for (const block of blocks) {
        let name = 'message';
        const data = [];
        for (const line of block.split(/\r?\n/)) {
          if (line.startsWith('event:')) name = line.slice(6).trim();
          else if (line.startsWith('data:')) data.push(line.slice(5).replace(/^ /, ''));
        }
        if (data.length) onEvent(name, data.join('\n'));
      }
    };
  }

  // ---- markup ------------------------------------------------------------

  const count = (value) => Number(value || 0).toLocaleString('en-GB');
  const percent = (value) => Math.round(value * 100);

  function runName(run) {
    const mode = { lab: 'lab', replay: 'replay', live: 'live' }[run.mode] || 'unknown';
    return `${run.label} (${mode}${run.ended_at ? ', ended' : ''})`;
  }

  function runOptionsHtml(state) {
    const current = selectedRun(state);
    return String(html`${each(sortedRuns(state), ({ run }) => html`<option value="${run.run_id}"${raw(run === current.run ? ' selected' : '')}>${runName(run)}</option>`)}`);
  }

  /** `live` is true while the stream is connected. */
  function badge(known, live) {
    if (!known) return live ? 'Connected' : 'Not connected';
    if (known.replay) return `${known.run.mode === 'lab' ? 'Lab replay' : 'Replay'}, ${known.replay.speed === 1 ? 'original speed' : `${count(known.replay.speed)} times faster`}`;
    if (!live) return 'Not connected';
    if (known.run.ended_at) return 'Ended';
    return { lab: 'Lab, live now', replay: 'Replay', live: 'Live' }[known.run.mode] || 'Unknown';
  }

  /** The line under a step is the share of its tasks that are finished. */
  function stepsHtml(known, now, window) {
    const tasks = [...(known?.tasks.values() || [])];
    const steps = [...(known?.steps.values() || []), ...(known?.messages.values() || [])];
    return String(html`${STEPS.map(([key, name, counts]) => {
      const own = tasks.filter((task) => task.step === key);
      const done = own.filter((task) => task.state === 'completed').length;
      const recorded = steps.filter((step) => step.phase === key);
      const active = recorded.some((step) => now - (step.at ?? now) < 60);
      const share = own.length ? percent(done / own.length) : 0;
      return html`<li class="${active ? 'step active' : 'step'}" title="${counts}"><span class="step-name">${name}</span><span class="step-count">${own.length ? `${done} of ${own.length} tasks` : `${count(recorded.length)}, ${WINDOWS[window]}`}</span><span class="step-line"><span style="width:${share}%"></span></span></li>`;
    })}`);
  }

  function legendHtml() {
    return String(html`${Object.values(KINDS).map(({ label, colour }) => html`<li><span class="dot" style="background:${colour}"></span>${label}</li>`)}<li><span class="dot failed"></span>Failed step</li><li><span class="stroke"></span>Message</li>`);
  }

  /** What the score may say.  The count and the interval are always shown. */
  function scoreParts(known) {
    if (known?.replay) return { headline: 'Not in the replay', detail: 'The live view has the checked results', band: null, mark: null };
    const score = known?.score;
    if (!score || !score.checked) {
      const finished = score?.finished || 0;
      return { headline: 'No checked results', detail: finished ? `${finished} finished, none checked yet` : 'No finished task in this run', band: null, mark: null };
    }
    const detail = `${score.accepted} of ${score.checked} accepted, 95 % interval ${percent(score.low)} to ${percent(score.high)}`;
    const band = [score.low, score.high];
    if (score.reading === 'number') return { headline: String(percent(score.accepted / score.checked)), number: true, detail, band, mark: score.accepted / score.checked };
    if (score.reading === 'about_half') return { headline: 'About half', detail, band, mark: null };
    return { headline: 'Too few cases', detail, band, mark: null };
  }

  /** Whether a finished task's result stands, by the server's rule: the
   *  outcome decides, before it the check.  `undefined`: neither says. */
  function stands(task) {
    if (task.state !== 'completed') return undefined;
    if (task.outcome === 'good' || task.outcome === 'bad') return task.outcome === 'good';
    return { upheld: true, refuted: false }[task.verdict];
  }

  /** The accepted share after each check, in the order of the checks. */
  function scoreCurve(known) {
    let accepted = 0;
    return [...(known?.tasks.values() || [])]
      .filter((task) => task.checked_at && stands(task) !== undefined)
      .sort((a, b) => seconds(a.checked_at) - seconds(b.checked_at))
      .map((task, index) => { accepted += Number(stands(task)); return accepted / (index + 1); });
  }

  /** All reports of a run come from one sender.  Only a check that somebody
   *  else has put into the ledger is called independent. */
  function independenceText(known) {
    const checked = [...(known?.tasks.values() || [])].filter((task) => stands(task) !== undefined);
    if (!checked.length || known.replay) return '';
    const independent = checked.filter((task) => task.independent).length;
    return independent ? `${independent} of ${checked.length} checks are independent` : 'None of the checks is independent';
  }

  function linePoints(values, width, height, top) {
    const step = values.length > 1 ? width / (values.length - 1) : 0;
    return values.map((value, index) => `${(index * step).toFixed(1)},${(height - 1 - (value / top) * (height - 2)).toFixed(1)}`).join(' ');
  }

  function scoreHtml(known) {
    const parts = scoreParts(known);
    const curve = known?.replay ? [] : scoreCurve(known);
    return String(html`<p class="${parts.number ? 'score number' : 'score'}">${parts.headline}${parts.number ? html`<span class="of"> of 100</span>` : ''}</p>
      <p class="muted">${parts.detail}</p>${independenceText(known) ? html`<p class="muted">${independenceText(known)}</p>` : ''}
      ${parts.band ? html`<div class="band" role="presentation"><span style="left:${percent(parts.band[0])}%;width:${Math.max(1, percent(parts.band[1] - parts.band[0]))}%"></span>${parts.mark === null ? '' : html`<i style="left:${percent(parts.mark)}%"></i>`}</div>` : ''}
      ${curve.length > 1 ? html`<svg class="curve" viewBox="0 0 200 28" preserveAspectRatio="none" role="img" aria-label="Accepted share after each check"><polyline points="${linePoints(curve, 200, 28, 1)}"/></svg>` : ''}`);
  }

  function scaleHtml(known) {
    const parts = scoreParts(known);
    return String(html`<span class="scale-name">${parts.band ? 'Accepted of 100 checked' : parts.headline}</span>${Array.from({ length: 11 }, (_, index) => html`<span class="tick" style="bottom:${index * 10}%">${index * 10}</span>`)}
      ${parts.band ? html`<span class="scale-band" style="bottom:${percent(parts.band[0])}%;height:${Math.max(1, percent(parts.band[1] - parts.band[0]))}%"></span>` : ''}
      ${parts.mark === null ? '' : html`<span class="flag" style="bottom:${percent(parts.mark)}%">${percent(parts.mark)}</span>`}`);
  }

  /** Steps of each agent over the time shown, oldest first. */
  function activityOf(known, now, span_) {
    const bins = new Map(listAgents(known).concat(known.replay?.cast || []).map(({ agent_id: id }) => [id, new Array(ACTIVITY_BINS).fill(0)]));
    for (const step of known.steps.values()) {
      const age = now - (step.at ?? now);
      const row = bins.get(step.agent);
      if (row && age >= 0 && age <= span_) row[ACTIVITY_BINS - 1 - Math.min(ACTIVITY_BINS - 1, Math.floor((age / span_) * ACTIVITY_BINS))] += 1;
    }
    return bins;
  }

  function activityHtml(known, now, span_, showEnded) {
    if (!known) return '';
    const bins = activityOf(known, now, span_);
    const agents = rowsOf(known, now, showEnded);
    const top = Math.max(1, ...[...bins.values()].map((row) => Math.max(...row)));
    return String(html`${agents.map((agent) => {
      const row = bins.get(agent.agent_id);
      const total = row.reduce((sum, value) => sum + value, 0);
      return html`<li class="${total ? 'row' : 'row quiet'}" title="${agent.name}: ${total} steps, at most ${Math.max(...row)} in ${duration(span_ / ACTIVITY_BINS)}"><span class="who"><b>${agent.label}</b> ${agent.name}${!known.replay && hasEnded(agent, now) ? `, ${agent.state}` : ''}</span><svg viewBox="0 0 240 18" preserveAspectRatio="none" aria-hidden="true"><polyline points="${linePoints(row, 240, 18, top)}"/></svg><span class="amount">${count(total)}</span></li>`;
    })}`);
  }

  /** Who sent how many messages to whom in the time shown.  For the whole
   *  run the server's own count is used: it misses nothing. */
  function routesOf(known, window) {
    if (window === 'run') return known.routes;
    const routes = new Map();
    for (const { agent, to } of known.messages.values()) {
      const key = routeKey(agent, to);
      routes.set(key, { from: agent, to, count: (routes.get(key)?.count || 0) + 1 });
    }
    return routes;
  }

  function matrixHtml(known, now, window, showEnded) {
    const routes = known ? routesOf(known, window) : new Map();
    const agents = known ? rowsOf(known, now, showEnded) : [];
    const ids = new Set(agents.map((agent) => agent.agent_id));
    const shown = [...routes.values()].filter((route) => ids.has(route.from) && ids.has(route.to));
    if (!shown.length && !known?.replay) return String(html`<p class="muted">No messages.</p>`);
    const top = Math.max(1, ...shown.map((route) => route.count));
    return String(html`<table class="matrix"><thead><tr><th scope="col"><span class="hidden">From, to</span></th>${agents.map((agent) => html`<th scope="col" title="${agent.name}">${agent.label}</th>`)}</tr></thead><tbody>${agents.map((from) => html`<tr><th scope="row" title="${from.name}">${from.label}</th>${agents.map((to) => {
      if (from === to) return html`<td class="self"></td>`;
      const sent = routes.get(routeKey(from.agent_id, to.agent_id))?.count || 0;
      if (!sent) return html`<td></td>`;
      return html`<td title="${from.name} to ${to.name}: ${sent}" style="background:rgba(224,68,154,${(0.25 + 0.55 * (sent / top)).toFixed(2)})">${sent}</td>`;
    })}</tr>`)}</tbody></table>`);
  }

  function agentName(known) {
    const names = new Map(listAgents(known).map((agent) => [agent.agent_id, `${agent.label} ${agent.name}`]));
    return (id) => names.get(id) || id || '';
  }

  function tasksHtml(known) {
    const tasks = [...known.tasks.values()];
    if (!tasks.length) return '';
    const name = agentName(known);
    const check = (task) => {
      if (!task.verdict) return '';
      return `${task.independent ? 'independent check by' : 'checked by'} ${name(task.checked_by)}: ${task.verdict}`;
    };
    return html`<table class="data"><caption>Tasks of ${known.run.label}</caption><thead><tr>${['Task', 'Step', 'Worker', 'State', 'Check', 'Outcome'].map((title) => html`<th scope="col">${title}</th>`)}</tr></thead><tbody>${tasks.map((task) => html`<tr><th scope="row">${task.task_id}</th><td>${task.step || ''}</td><td>${task.agent_id ? name(task.agent_id) : 'not reported'}</td><td>${task.state.replace('_', ' ')}</td><td>${check(task)}</td><td>${task.outcome || ''}</td></tr>`)}</tbody></table>`;
  }

  function tableHtml(known, now) {
    if (!known) return '';
    const sent = new Map();
    const received = new Map();
    for (const route of known.routes.values()) {
      sent.set(route.from, (sent.get(route.from) || 0) + route.count);
      received.set(route.to, (received.get(route.to) || 0) + route.count);
    }
    return String(html`<table class="data"><caption>Agents of ${known.run.label}. Counts are for the whole run.</caption><thead><tr>${['Agent', 'Role', 'Model', 'State', 'Now', 'Last heard of', 'Steps', 'Tokens in', 'Tokens out', 'Messages sent', 'Messages received'].map((name) => html`<th scope="col">${name}</th>`)}</tr></thead><tbody>${listAgents(known).map((agent) => {
      const now_ = present(known, agent, now);
      return html`<tr><th scope="row">${agent.label} ${agent.name}</th><td>${agent.role}</td><td>${agent.model || ''}</td><td>${agent.state}</td><td>${now_.text}</td><td>${duration(now - seconds(agent.last_at))} ago</td><td>${count(agent.steps)}</td><td>${count(agent.input_tokens)}</td><td>${count(agent.output_tokens)}</td><td>${count(sent.get(agent.agent_id))}</td><td>${count(received.get(agent.agent_id))}</td></tr>`;
    })}</tbody></table>${tasksHtml(known)}`);
  }

  function stepTipHtml(known, step, now) {
    const name = agentName(known);
    const length = step.at !== null && step.started !== null && step.at - step.started >= 0.1 ? `, took ${step.at - step.started < 10 ? `${(step.at - step.started).toFixed(1)} s` : duration(step.at - step.started)}` : '';
    const result = step.lost ? ', no end reported' : step.outcome && step.outcome !== 'ok' ? `, ${step.outcome}` : '';
    return String(html`<b>${name(step.agent)}</b><br>${step.what}${step.tool ? ` (${step.tool})` : ''}${step.to ? ` to ${name(step.to)}` : ''}${result}${length}<br>${step.at === null ? `running for ${duration(now - step.started)}` : `${step.lost ? 'started ' : ''}${duration(now - step.at)} ago`}`);
  }

  /** One sentence for readers who do not see the picture. */
  function pictureText(known, window) {
    if (!known) return 'No agent run.';
    const agents = listAgents(known);
    const active = agents.filter((agent) => agent.state === 'working');
    return `${agents.length} agents, ${active.length} working; ${known.steps.size} steps and ${known.messages.size} messages, ${WINDOWS[window]}. The table below has the same data.`;
  }

  root.ConductorAgents = {
    KINDS, WINDOWS, MAX_CLUSTERS, createState, span, shownAgents, countEnded, applySnapshot, applyUpdate, forgetOldSteps, replayOf, asOf, arrivedBetween, selectedRun, sortedRuns, listAgents, drawnAgents,
    present, duration, arrange, stepOffset, arrivalOffset, eventParser, fixedRandom, badge, runOptionsHtml, stepsHtml,
    legendHtml, scoreParts, scoreCurve, scoreHtml, scaleHtml, activityOf, activityHtml, matrixHtml, tableHtml, stepTipHtml, pictureText,
  };
}(globalThis));
