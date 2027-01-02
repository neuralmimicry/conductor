// The agents page without a browser (assets/agents-render.js): what it knows
// after snapshots and updates, where it draws, what it says, and that names
// from outside never become markup.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const context = vm.createContext({ URL });
for (const file of ['dashboard-render.js', 'agents-render.js']) {
  vm.runInContext(readFileSync(new URL(`../assets/${file}`, import.meta.url), 'utf8'), context);
}
const Agents = context.ConductorAgents;

const NOW = 1_800_000_000;
const PAYLOAD = '<img src=x onerror=alert(1)>';
const iso = (second) => new Date(second * 1000).toISOString();

function agent(id, more = {}) {
  return {
    agent_id: id, name: id, role: 'other', parent_agent_id: null, model: null, state: 'working', state_at: iso(NOW - 60),
    first_at: iso(NOW - 600), last_at: iso(NOW - 5), steps: 3, input_tokens: 10, output_tokens: 20, ...more,
  };
}

const NO_SCORE = { accepted: 0, checked: 0, finished: 0, low: null, high: null, reading: 'no_checked_results' };

function view(revision, more = {}) {
  return {
    run: {
      run_id: 'r1', label: 'run', source: 's', mode: 'live', stoppable: false, work_item_id: null, reported_by: 'x', revision,
      started_at: iso(NOW - 600), updated_at: iso(NOW), ended_at: null, stop_requested_at: null, stop_requested_by: null, ...more.run,
    },
    agents: more.agents || [], tasks: more.tasks || [], routes: more.routes || [], score: more.score || NO_SCORE,
    events: more.events || [], truncated: more.truncated || false,
  };
}

let serial = 0;
function event(kind, agentId, at, more = {}) {
  serial += 1;
  return { event_id: `e${serial}`, at: iso(at), kind, agent_id: agentId, ...more };
}

const toolPair = (agentId, call, from, to, tool = 'Bash', outcome = 'ok') => [
  event('tool.started', agentId, from, { tool, call_id: call }),
  event('tool.finished', agentId, to, { tool, call_id: call, outcome, duration_ms: (to - from) * 1000 }),
];

function loadedFor(window, seconds, ...views) {
  const state = Agents.createState();
  Agents.applySnapshot(state, { at: iso(NOW), window, window_seconds: seconds, runs: views }, NOW);
  return state;
}

const loaded = (...views) => loadedFor('15min', 900, ...views);

test('a tool call is one point, a message is one line and no point', () => {
  const state = loaded(view(5, {
    agents: [agent('a'), agent('b')],
    events: [...toolPair('a', 'c1', NOW - 20, NOW - 10), event('message.sent', 'a', NOW - 10, { to_agent_id: 'b', message_kind: 'message' })],
  }));
  const known = Agents.selectedRun(state);
  assert.equal(known.steps.size, 1);
  assert.equal(known.messages.size, 1);
  assert.equal([...known.messages.values()][0].to, 'b');
});

test('updates count once, and a missed one is noticed', () => {
  const state = loaded(view(5, { agents: [agent('a')] }));
  const reply = event('model.finished', 'a', NOW - 1);
  assert.equal(Agents.applyUpdate(state, view(6, { events: [reply] })).arrived.length, 1);
  const again = Agents.applyUpdate(state, view(6, { events: [reply] }));
  assert.deepEqual([again.gap, again.arrived.length], [false, 0], 'the same revision again');
  assert.equal(Agents.selectedRun(state).steps.size, 1);
  assert.equal(Agents.applyUpdate(state, view(8)).gap, true, 'revision 7 is missing');
  assert.equal(Agents.selectedRun(state).run.revision, 6, 'an update after a gap is not applied');
  const other = view(1, { run: { run_id: 'r2' } });
  assert.equal(Agents.applyUpdate(state, other).gap, false, 'a run that just opened');
  assert.equal(Agents.applyUpdate(state, view(4, { run: { run_id: 'r3' } })).gap, true, 'a run whose beginning was missed');
});

test('old steps are forgotten, a call that still runs is not', () => {
  const state = loaded(view(5, {
    agents: [agent('a'), agent('b', { state: 'idle' })],
    events: [
      ...toolPair('a', 'c1', NOW - 300, NOW - 200),
      event('tool.started', 'a', NOW - 300, { tool: 'Bash', call_id: 'c2' }),
      event('tool.started', 'b', NOW - 300, { tool: 'Bash', call_id: 'c3' }),
      event('message.sent', 'a', NOW - 200, { to_agent_id: 'b', message_kind: 'message' }),
    ],
  }));
  Agents.forgetOldSteps(state, NOW + 800);
  const known = Agents.selectedRun(state);
  assert.deepEqual([...known.steps.keys()], ['a c2'], 'the idle agent has no running call');
  assert.equal(known.messages.size, 0);
});

test('a call whose end was never reported does not run for ever', () => {
  const start = (more = {}) => view(5, {
    agents: [agent('a', more.agent)], run: more.run,
    events: [event('tool.started', 'a', NOW - 300, { tool: 'Bash', call_id: 'c1' }), ...(more.events || [])],
  });
  const look = (state) => {
    const known = Agents.selectedRun(state);
    return [Agents.present(known, Agents.listAgents(known)[0], NOW).text, Agents.stepTipHtml(known, known.steps.get('a c1'), NOW)];
  };
  // It runs, also while a tool beside it ends.
  for (const events of [[], toolPair('a', 'c2', NOW - 299, NOW - 290, 'Read')]) {
    const [now, tip] = look(loaded(start({ events })));
    assert.equal(now, 'runs a command');
    assert.match(tip, /running for 5 min/);
  }
  // The next reply, the end of the agent and the end of the run are signs.
  const lost = {
    reply: loaded(start({ events: [event('model.finished', 'a', NOW - 200)] })),
    stopped: loaded(start({ agent: { state: 'idle', state_at: iso(NOW - 100) } })),
    over: loaded(start({ run: { ended_at: iso(NOW - 10) } })),
  };
  for (const [sign, state] of Object.entries(lost)) {
    const [now, tip] = look(state);
    assert.notEqual(now, 'runs a command', sign);
    assert.match(tip, /no end reported<br>started 5 min ago/, sign);
  }
  // A reply that came with the call, or before it, is none.
  for (const at of [NOW - 300, NOW - 400]) {
    assert.equal(look(loaded(start({ events: [event('model.finished', 'a', at)] })))[0], 'runs a command');
  }
  // An end that arrives late counts after all, with its time and result.
  const end = event('tool.finished', 'a', NOW - 60, { tool: 'Bash', call_id: 'c1', outcome: 'error' });
  Agents.applyUpdate(lost.reply, view(6, { agents: [agent('a')], events: [end] }));
  assert.match(look(lost.reply)[1], /, error, took 4 min<br>1 min ago/);
});

test('only a check that somebody else recorded is called independent', () => {
  const task = (id, more = {}) => ({
    task_id: id, agent_id: 'a', step: 'verify', state: 'completed', state_at: iso(NOW - 50), verdict: 'upheld', checked_by: 'b',
    check_method: 'program', checked_at: iso(NOW - 40), challenge_id: null, outcome: null, independent: false, ...more,
  });
  const score = { accepted: 2, checked: 2, finished: 2, low: 0.34, high: 1, reading: 'too_few_cases' };
  const known = (...tasks) => Agents.selectedRun(loaded(view(5, { agents: [agent('a'), agent('b')], tasks, score })));
  const own = known(task('t1'), task('t2', { agent_id: null, verdict: null, checked_by: null, checked_at: null }));
  assert.match(Agents.tableHtml(own, NOW), /<td>checked by A2 b: upheld<\/td>/);
  assert.match(Agents.tableHtml(own, NOW), /<td>not reported<\/td>/, 'no worker is named that nobody reported');
  assert.doesNotMatch(Agents.tableHtml(own, NOW), /independent/);
  assert.match(Agents.scoreHtml(own), /None of the checks is independent/);
  const both = known(task('t1'), task('t2', { independent: true }), task('t3', { verdict: 'inconclusive' }));
  assert.match(Agents.tableHtml(both, NOW), /<td>independent check by A2 b: upheld<\/td>/);
  assert.match(Agents.scoreHtml(both), /1 of 2 checks are independent/);
  assert.doesNotMatch(Agents.scoreHtml(known()), /independent/);
});

test('an agent says in plain words what it does, and idle looks idle', () => {
  const state = loaded(view(5, {
    agents: [agent('a'), agent('b', { state: 'idle', last_at: iso(NOW - 720) }), agent('c'), agent('d')],
    events: [
      event('tool.started', 'a', NOW - 30, { tool: 'Read', call_id: 'c1' }),
      event('tool.started', 'd', NOW - 30, { tool: 'constructor', call_id: 'c2' }),
    ],
  }));
  const known = Agents.selectedRun(state);
  const [a, b, c, d] = Agents.listAgents(known);
  assert.equal(Agents.present(known, a, NOW).text, 'reads a file');
  assert.equal(Agents.present(known, c, NOW).text, 'waits for the model');
  assert.equal(Agents.present(known, d, NOW).text, 'uses another tool', 'a name that is in no table');
  const idle = Agents.present(known, b, NOW);
  assert.equal(idle.active, false);
  assert.equal(idle.text, 'idle, 12 min');
  assert.deepEqual([...Agents.activityOf(known, NOW, 900).get('b')].reduce((sum, value) => sum + value, 0), 0);
});

test('"waits for the model" is said only as long as a silence is usual', () => {
  const working = [agent('a', { last_at: iso(NOW - 90) })];
  const few = Agents.selectedRun(loaded(view(5, { agents: working })));
  const text = (known, later) => Agents.present(known, Agents.listAgents(known)[0], NOW + later);
  assert.equal(text(few, 30).text, 'waits for the model', 'two minutes until enough is known');
  assert.equal(text(few, 31).text, 'no news for 2 min');
  assert.equal(text(few, 31).active, false, 'not shown as at work');

  const replies = (pauses) => {
    let at = NOW - 800;
    return [event('model.finished', 'a', at), ...pauses.map((pause) => { at += pause; return event('model.finished', 'a', at); })];
  };
  const quick = Agents.selectedRun(loaded(view(5, { agents: working, events: replies(new Array(40).fill(1)) })));
  assert.equal(text(quick, -30).text, 'waits for the model', 'never less than a minute');
  assert.equal(text(quick, -29).text, 'no news for 1 min');
  const slow = Agents.selectedRun(loaded(view(5, { agents: working, events: replies([...new Array(18).fill(1), 200, 200]) })));
  assert.equal(text(slow, 110).text, 'waits for the model', 'who often waits long may wait long');
  assert.equal(text(slow, 111).text, 'no news for 3 min');

  // The time in which a tool runs, or an agent rests, is no silence.
  const busy = [];
  for (let index = 0; index < 20; index += 1) {
    const [started, finished] = toolPair('a', `c${index}`, NOW - 800 + 30 * index, NOW - 771 + 30 * index);
    busy.push(started, event('tool.started', 'a', NOW - 800 + 30 * index, { tool: 'Read', call_id: `beside${index}` }), finished);
  }
  const tools = Agents.selectedRun(loaded(view(5, { agents: working, events: [...busy, event('agent.status', 'a', NOW - 180, { agent_state: 'idle' }), event('model.finished', 'a', NOW - 95)] })));
  assert.deepEqual([...tools.silences], new Array(19).fill(1));
});

test('a job in the background goes on beside its agent', () => {
  const job = event('tool.started', 'a', NOW - 300, { tool: 'background_job', call_id: 'j' });
  const replied = event('model.finished', 'a', NOW - 290);
  const resting = agent('a', { state: 'idle', state_at: iso(NOW - 290), last_at: iso(NOW - 290) });
  const state = loaded(view(5, { agents: [resting], events: [job, replied] }));
  const known = Agents.selectedRun(state);
  const text = () => Agents.present(known, Agents.listAgents(known)[0], NOW).text;
  assert.equal(known.steps.get('a j').at, null, 'an answer or a rest does not end it');
  assert.equal(text(), 'waits for a job, 4 min');
  Agents.applyUpdate(state, view(6, { agents: [agent('a', { last_at: iso(NOW - 5) })] }));
  assert.equal(text(), 'waits for the model', 'who works does not wait for the job');
  Agents.applyUpdate(state, view(7, { agents: [resting], events: [event('tool.finished', 'a', NOW - 1, { tool: 'background_job', call_id: 'j', outcome: 'ok', duration_ms: 299000 })] }));
  assert.equal(text(), 'idle, 4 min');
  const over = Agents.selectedRun(loaded(view(5, { agents: [agent('a', { state: 'finished', state_at: iso(NOW - 280) })], events: [job] })));
  assert.equal(over.steps.get('a j').lost, true, 'with its agent it ends');
});

test('each of the five steps says what counts as it', () => {
  const steps = Agents.stepsHtml(Agents.selectedRun(loaded(view(5))), NOW, '15min').split('</li>').slice(0, 5);
  assert.match(steps[0], /title="Agents started and tasks handed over"/);
  assert.match(steps[1], /title="[^"]*a command that reads is not counted"/);
  for (const step of steps) assert.match(step, /title="[A-Z][^"]{20,}"/);
});

// ---- replay ---------------------------------------------------------------

/** Twelve minutes: a coordinator starts a worker, who works and ends. */
function pastRun(more = {}) {
  return view(9, {
    agents: [
      agent('hub', { role: 'coordinator', first_at: iso(NOW - 720), state_at: iso(NOW - 720), last_at: iso(NOW - 5) }),
      agent('w', { first_at: iso(NOW - 600), state: 'finished', state_at: iso(NOW - 100), last_at: iso(NOW - 100) }),
    ],
    tasks: [{ task_id: 't', state: 'completed', state_at: iso(NOW - 110), step: null, agent_id: 'w', verdict: null, outcome: null, checked_at: null }],
    routes: [{ from: 'hub', to: 'w', count: 7 }],
    score: { accepted: 18, checked: 20, finished: 20, low: 0.7, high: 0.97, reading: 'number' },
    events: [
      event('model.finished', 'hub', NOW - 720, { duration_ms: 5000 }),
      event('agent.created', 'w', NOW - 600),
      event('message.sent', 'hub', NOW - 600, { to_agent_id: 'w', message_kind: 'delegation' }),
      event('task.status', 'w', NOW - 590, { task_id: 't', task_state: 'working' }),
      ...toolPair('w', 'long', NOW - 500, NOW - 300),
      event('agent.status', 'w', NOW - 290, { agent_state: 'idle' }),
      ...toolPair('w', 'bad', NOW - 200, NOW - 190, 'Read', 'error'),
      event('task.status', 'w', NOW - 110, { task_id: 't', task_state: 'completed' }),
      event('agent.status', 'w', NOW - 100, { agent_state: 'finished' }),
      event('message.sent', 'w', NOW - 100, { to_agent_id: 'hub', message_kind: 'report' }),
      event('model.finished', 'hub', NOW - 5),
    ],
    ...more,
  });
}

test('a replay covers what was recorded, at a speed that is told exactly', () => {
  const part = (state, now = NOW, length = 30) => Agents.replayOf(state, Agents.selectedRun(state), now, length);
  const whole = part(loaded(pastRun()));
  assert.deepEqual({ ...whole, cast: [...whole.cast].map((one) => `${one.label} ${one.agent_id}`) }, { from: NOW - 725, to: NOW, speed: 25, seconds: 29, cast: ['A1 hub', 'A2 w'] }, 'from the first step, not from the empty time before it');
  for (const length of [7, 30, 31]) {
    const { from, to, speed, seconds } = part(loaded(pastRun()), NOW, length);
    assert.ok(Number.isInteger(speed) && seconds <= length);
    assert.equal(seconds * speed, to - from);
  }
  assert.equal(part(loaded(pastRun()), NOW + 400).from, NOW - 500, 'only the time shown');
  const over = loadedFor('run', null, pastRun({ run: { ended_at: iso(NOW - 4) } }));
  assert.equal(part(over, NOW + 9000).to, NOW - 4, 'the end of the run');
  assert.equal(part(loaded(pastRun({ run: { ended_at: iso(NOW - 4) } })), NOW + 9000), null, 'older than the time shown');
  assert.equal(part(loaded(view(5, { agents: [agent('a')] }))), null, 'nothing recorded');
  assert.equal(part(loaded()), null, 'no run');
});

test('a replay shows at each moment only what had happened by then', () => {
  const known = Agents.selectedRun(loaded(pastRun()));
  const live = { steps: known.steps.size, messages: known.messages.size };
  const part = Agents.replayOf(loaded(pastRun()), known, NOW, 30);
  const then = (age) => Agents.asOf(known, NOW - age, part);
  const agents = (age) => [...Agents.listAgents(then(age))].map((one) => `${one.label} ${one.agent_id} ${Agents.present(then(age), one, NOW - age).text}`);

  for (let age = 740; age >= 0; age -= 5) {
    const moment = NOW - age;
    const at = then(age);
    for (const step of [...at.steps.values(), ...at.messages.values()]) {
      assert.ok((step.at ?? step.started) <= moment, 'nothing from later');
      if (step.at === null) assert.equal(step.outcome, null, 'a running step has no result yet');
      if (step.at === null) assert.ok(step.tool, 'a reply is seen only when it has come');
    }
    for (const one of at.agents.values()) {
      for (const field of ['first_at', 'state_at', 'last_at']) assert.ok(Date.parse(one[field]) / 1000 <= moment, `${field} is not from later`);
    }
    assert.equal(at.score, null);
  }
  assert.deepEqual(agents(740), []);
  assert.deepEqual(agents(700), ['A1 hub waits for the model'], 'an agent appears when it was first seen');
  assert.deepEqual(agents(595), ['A1 hub waits for the model', 'A2 w waits for the model'], 'its message is a sign of life');
  assert.deepEqual(agents(400), ['A1 hub no news for 3 min', 'A2 w runs a command'], 'the coordinator was silent then, whatever it did later');
  assert.deepEqual(agents(250), ['A1 hub no news for 5 min', 'A2 w idle, 40 s']);
  assert.deepEqual(agents(195), ['A1 hub no news for 6 min', 'A2 w reads a file'], 'a step after a rest is work');
  assert.deepEqual(agents(50), ['A1 hub no news for 9 min', 'A2 w finished, 50 s']);

  assert.equal(then(595).messages.size, 1);
  assert.deepEqual([...then(595).routes.values()].map((route) => route.count), [1], 'messages so far, not those of the whole run');
  assert.equal(then(595).tasks.size, 0);
  assert.equal(then(400).tasks.get('t').state, 'working');
  assert.equal(then(0).tasks.get('t').state, 'completed');

  assert.equal(then(0).steps.size, live.steps, 'the end of the replay is the live picture');
  assert.equal(then(0).messages.size, live.messages);
  assert.deepEqual({ steps: known.steps.size, messages: known.messages.size }, live, 'the live view is not touched');
  assert.equal(known.steps.get('w long').at, NOW - 300);
});

test('what the events do not say is not guessed in a replay', () => {
  const known = Agents.selectedRun(loaded(view(5, {
    agents: [agent('a', { state_at: iso(NOW - 600), last_at: iso(NOW - 5) }), agent('b', { state: 'idle', state_at: iso(NOW - 10), last_at: iso(NOW - 10) })],
    events: [event('model.finished', 'a', NOW - 5), event('agent.status', 'b', NOW - 10, { agent_state: 'idle' })],
  })));
  const then = Agents.asOf(known, NOW - 300, { speed: 2, cast: Agents.listAgents(known) });
  for (const one of Agents.listAgents(then)) assert.equal(Agents.present(then, one, NOW - 300).text, 'nothing shown yet');
  assert.equal(Agents.present(then, Agents.listAgents(then)[0], NOW - 300).active, false);
});

test('a call from before the time shown says nothing about an agent that went on', () => {
  const started = (tool, age) => event('tool.started', 'a', NOW - age, { tool, call_id: 'c' });
  const ended = event('tool.finished', 'a', NOW - 300, { tool: 'Bash', call_id: 'c', outcome: 'ok', duration_ms: 3700000 });
  const reply = event('model.finished', 'a', NOW - 300);
  const text = (events, age, more = {}) => {
    const state = loadedFor('15min', 900, view(5, { agents: [agent('a', { first_at: iso(NOW - 9000), state_at: iso(NOW - 9000), last_at: iso(NOW - 5) })], events: [...events, event('model.finished', 'a', NOW - 5)], ...more }));
    const known = Agents.selectedRun(state);
    const part = Agents.replayOf(state, known, NOW, 30);
    const then = Agents.asOf(known, NOW - age, part);
    return [NOW - part.from, Agents.present(then, Agents.listAgents(then)[0], NOW - age).text];
  };
  const job = started('background_job', 4000);
  const lost = started('Bash', 4000);
  assert.deepEqual(text([job, reply], 400), [900, 'nothing shown yet'], 'the job runs, and what its agent did since is not in the time shown');
  assert.deepEqual(text([lost, reply], 400), [900, 'nothing shown yet'], 'so it is when the end of a command was never reported');
  assert.deepEqual(text([ended], 400), [900, 'runs a command'], 'but for a command the agent waits');
  assert.deepEqual(text([job, reply], 290), [900, 'waits for the model'], 'from its first step on it is known again');
  assert.deepEqual(text([started('background_job', 800), reply], 400), [800, 'no news for 6 min'], 'a job that began in the time shown is a sign of life');
  for (const old of [job, lost]) assert.deepEqual(text([old, reply], 290, { truncated: true }), [300, 'waits for the model'], 'older steps are left out: it starts with the first that has ended');
});

test('each recorded step arrives once in a replay', () => {
  const known = Agents.selectedRun(loaded(pastRun()));
  const seen = [];
  for (let moment = NOW - 726; moment < NOW; moment += 7) seen.push(...Agents.arrivedBetween(known, moment, Math.min(NOW, moment + 7)).map((step) => step.key));
  assert.equal(new Set(seen).size, seen.length, 'none twice');
  assert.equal(seen.length, known.steps.size + known.messages.size, 'none left out');
});

test('in a replay the lists have the same rows from start to end', () => {
  const gone = agent('gone', { first_at: iso(NOW - 9000), state: 'finished', state_at: iso(NOW - 5000), last_at: iso(NOW - 5000) });
  const past = pastRun();
  const late = NOW + 850;
  const state = loadedFor('1h', 3600, { ...past, agents: [gone, ...past.agents] });
  const known = Agents.selectedRun(state);
  const part = Agents.replayOf(state, known, late, 30);
  assert.deepEqual([...part.cast].map((one) => one.label), ['A2', 'A3'], 'without those who had ended before');
  assert.equal(Agents.shownAgents(known, late, false).length, 1, 'the live view hides who has ended a while ago');
  const rows = (text) => text.split('<li').length - 1;
  const heads = (text) => text.split('<th scope="row"').length - 1;
  const names = (age) => [...Agents.shownAgents(Agents.asOf(known, NOW - age, part), NOW - age, false)].map((one) => one.label);
  for (const age of [700, 595, 300, 50, -840]) {
    const then = Agents.asOf(known, NOW - age, part);
    assert.equal(rows(Agents.activityHtml(then, NOW - age, 3600, false)), 2);
    assert.equal(heads(Agents.matrixHtml(then, NOW - age, '1h', false)), 2);
    assert.equal(Agents.countEnded(then, NOW - age), 0);
  }
  assert.deepEqual(names(700), ['A2'], 'in the picture an agent appears when it comes');
  assert.deepEqual(names(595), ['A2', 'A3']);
  assert.deepEqual(names(-840), ['A2', 'A3'], 'and nobody leaves');
});

test('a replay is always called a replay, with its speed', () => {
  const badge = (mode, speed, live = true) => Agents.badge(Agents.asOf(Agents.selectedRun(loaded(pastRun({ run: { mode } }))), NOW - 50, { speed, cast: [] }), live);
  assert.equal(badge('live', 30), 'Replay, 30 times faster');
  assert.equal(badge('live', 2880, false), 'Replay, 2,880 times faster', 'also without a connection');
  assert.equal(badge('lab', 120), 'Lab replay, 120 times faster', 'a lab run stays a lab run');
  assert.equal(badge('live', 1), 'Replay, original speed');
  const then = Agents.asOf(Agents.selectedRun(loaded(pastRun())), NOW - 50, { speed: 30, cast: [] });
  assert.match(Agents.scoreHtml(then), /Not in the replay/);
  assert.doesNotMatch(Agents.scoreHtml(then), /of 20 accepted|checks is independent|class="band"/);
  assert.doesNotMatch(Agents.scaleHtml(then), /flag|scale-band/);
});

test('distance from the middle is the age of a step', () => {
  const step = { key: 'k', agent: 'a', what: 'runs a command', tool: 'Bash', at: NOW };
  const distance = (age) => {
    const offset = Agents.stepOffset(step, NOW + age, 900);
    return Math.hypot(offset.x, offset.y);
  };
  assert.ok(distance(0) < 0.06);
  assert.ok(distance(60) < distance(300) && distance(300) < distance(600));
  assert.ok(Math.abs(distance(900) - 1) < 1e-9 && Math.abs(distance(5000) - 1) < 1e-9);
  const running = Agents.stepOffset({ ...step, at: null }, NOW, 900);
  assert.ok(Math.hypot(running.x, running.y) < 0.06, 'a running call is in the middle');
});

test('clusters stay apart and inside, the coordinator in the middle', () => {
  for (const [width, height] of [[1340, 500], [360, 640]]) {
    for (const size of [1, 2, 3, 5, 9, 14, 24]) {
      const agents = Array.from({ length: size }, (_, index) => agent(`a${index}`, { role: index === 1 ? 'coordinator' : 'other' }));
      const { centres, radius } = Agents.arrange(null, agents, width, height);
      const list = [...centres.values()];
      assert.equal(list.length, size);
      list.forEach((a, i) => {
        assert.ok(a.x - radius >= 0 && a.x + radius <= width && a.y - radius >= 0 && a.y + radius <= height, `${size} inside`);
        list.slice(i + 1).forEach((b) => assert.ok(Math.hypot(a.x - b.x, a.y - b.y) >= 2 * radius, `${size} apart`));
      });
      assert.deepEqual([...Agents.arrange(null, agents, width, height).centres], [...centres], 'the same again');
      const middle = (point) => Math.hypot(point.x - width / 2, point.y - height / 2);
      if (size > 1) assert.ok(list.every((point) => middle(centres.get('a1')) <= middle(point)), 'the coordinator is in the middle');
    }
  }
});

test('a cluster stays where it is while others come and go', () => {
  const group = (...ids) => ids.map((id) => agent(id));
  const at = (layout, id) => JSON.stringify(layout.centres.get(id));
  const ten = Agents.arrange(null, group(...'abcdefghij'), 1340, 500);
  const eight = Agents.arrange(ten, group(...'acdefhij'), 1340, 500);
  for (const id of 'acdefhij') assert.equal(at(eight, id), at(ten, id), `${id} stays when b and g go`);
  const nine = Agents.arrange(eight, group(...'acdefhijx'), 1340, 500);
  for (const id of 'acdefhij') assert.equal(at(nine, id), at(ten, id), `${id} stays when x comes`);
  assert.ok([at(ten, 'b'), at(ten, 'g')].includes(at(nine, 'x')), 'x takes a free place');
  assert.equal(new Set([...nine.centres.values()].map((point) => JSON.stringify(point))).size, 9, 'one place each');
  assert.ok(Agents.arrange(nine, group(...'acd'), 1340, 500).radius > nine.radius, 'few agents get more room');
  assert.equal(Agents.arrange(nine, group(...'acdefhijxyz'), 1340, 500).centres.size, 11, 'more places when they run out');
  assert.notEqual(at(Agents.arrange(nine, group(...'acdefhijx'), 900, 500), 'a'), at(nine, 'a'), 'another field');
});

test('with too many agents the silent ones leave the picture, not the table', () => {
  const agents = Array.from({ length: 30 }, (_, index) => agent(`n${index}`, { first_at: iso(NOW - 600 + index), last_at: iso(NOW - 300 + index) }));
  const known = Agents.selectedRun(loaded(view(5, { agents })));
  const drawn = Agents.drawnAgents(Agents.shownAgents(known, NOW, false));
  assert.equal(drawn.length, Agents.MAX_CLUSTERS);
  assert.equal(drawn[0].name, 'n6');
  assert.equal(drawn[0].label, 'A7', 'an agent keeps its label');
  assert.equal(Agents.tableHtml(known, NOW).match(/scope="row"/g).length, 30);
});

test('who has ended a while ago is hidden everywhere until asked for', () => {
  const known = Agents.selectedRun(loadedFor('run', null, view(5, {
    agents: [
      agent('a'), agent('b', { state: 'finished', last_at: iso(NOW - 1000) }), agent('c', { state: 'finished', last_at: iso(NOW - 10) }),
      agent('d', { state: 'idle', last_at: iso(NOW - 5000) }),
    ],
    routes: [{ from: 'a', to: 'b', count: 3 }, { from: 'a', to: 'c', count: 4 }],
  })));
  const names = (show) => [...Agents.drawnAgents(Agents.shownAgents(known, NOW, show))].map((one) => `${one.label} ${one.name}`);
  assert.deepEqual(names(false), ['A1 a', 'A3 c', 'A4 d'], 'an idle agent is not an ended one');
  assert.deepEqual(names(true), ['A1 a', 'A2 b', 'A3 c', 'A4 d']);
  assert.equal(Agents.countEnded(known, NOW), 1);
  for (const draw of [(show) => Agents.activityHtml(known, NOW, 900, show), (show) => Agents.matrixHtml(known, NOW, 'run', show)]) {
    assert.doesNotMatch(draw(false), /A2/);
    assert.match(draw(true), /A2/);
  }
  assert.match(Agents.activityHtml(known, NOW, 900, true), /b, finished/);
  assert.match(Agents.tableHtml(known, NOW), /A2 b/, 'the table has everybody');
});

test('every panel shows the same time, and says which', () => {
  const sent = (at) => event('message.sent', 'a', at, { to_agent_id: 'b', message_kind: 'message', step: 'exchange' });
  const data = { agents: [agent('a'), agent('b')], routes: [{ from: 'a', to: 'b', count: 40 }], events: [sent(NOW - 10), sent(NOW - 20)] };
  for (const [window, seconds, number, words] of [['15min', 900, 2, 'last 15 min'], ['1h', 3600, 2, 'last hour'], ['run', null, 40, 'whole run']]) {
    const state = loadedFor(window, seconds, view(5, data));
    const known = Agents.selectedRun(state);
    assert.match(Agents.matrixHtml(known, NOW, window, false), new RegExp(`a to b: ${number}"`), window);
    assert.match(Agents.stepsHtml(known, NOW, window), new RegExp(`2, ${words}`));
    assert.match(Agents.pictureText(known, window), new RegExp(words));
  }
  const whole = loadedFor('run', null, view(5, { agents: [agent('a')], events: toolPair('a', 'c1', NOW - 7300, NOW - 7200), run: { started_at: iso(NOW - 7300) } }));
  const known = Agents.selectedRun(whole);
  assert.equal(Agents.span(whole, known, NOW), 7300, 'the rim is the start of the run');
  assert.equal([...Agents.activityOf(known, NOW, 7300).get('a')].reduce((sum, value) => sum + value, 0), 1);
  Agents.forgetOldSteps(whole, NOW + 100000);
  assert.equal(known.steps.size, 1, 'the whole run forgets nothing');
});

test('a page that shows the whole run stays bounded and says that it is cut', () => {
  const state = loadedFor('run', null, view(5, { agents: [agent('a')] }));
  const known = Agents.selectedRun(state);
  for (let index = 0; index < 10005; index += 1) known.steps.set(`s${index}`, { key: `s${index}`, agent: 'a', at: NOW - 20000 + index });
  Agents.forgetOldSteps(state, NOW);
  assert.equal(known.steps.size, 10000);
  assert.ok(!known.steps.has('s4') && known.steps.has('s5'), 'the oldest go');
  assert.equal(known.truncated, true);
});

test('the score says what the cases support, with count and interval', () => {
  const score = (accepted, checked, low, high, reading) => ({ accepted, checked, finished: checked, low, high, reading });
  const number = Agents.scoreParts({ score: score(18, 20, 0.7, 0.97, 'number') });
  assert.equal(number.headline, '90');
  assert.equal(number.detail, '18 of 20 accepted, 95 % interval 70 to 97');
  for (const [reading, headline] of [['about_half', 'About half'], ['too_few_cases', 'Too few cases']]) {
    const parts = Agents.scoreParts({ score: score(2, 3, 0.2, 0.9, reading) });
    assert.equal(parts.headline, headline);
    assert.equal(parts.mark, null, 'no number on the scale');
    assert.match(parts.detail, /^2 of 3 accepted, 95 % interval 20 to 90$/);
    assert.deepEqual([...parts.band], [0.2, 0.9]);
  }
  const none = Agents.scoreParts({ score: { ...NO_SCORE, finished: 4 } });
  assert.equal(none.headline, 'No checked results');
  assert.equal(none.detail, '4 finished, none checked yet');
  const scale = (value) => Agents.scaleHtml(Agents.selectedRun(loaded(view(5, { score: value }))));
  assert.match(scale(NO_SCORE), /scale-name">No checked results/);
  assert.doesNotMatch(scale(NO_SCORE), /flag|scale-band/);
  assert.match(scale(score(18, 20, 0.7, 0.97, 'number')), /Accepted of 100 checked.*scale-band.*flag[^>]*>90</s);
  assert.doesNotMatch(scale(score(2, 3, 0.2, 0.9, 'too_few_cases')), /flag/);
});

test('the curve follows the checks, corrected by the outcome', () => {
  const task = (second, verdict, outcome = null, state = 'completed') => ({ task_id: `t${second}`, state, step: null, verdict, outcome, checked_at: iso(NOW + second) });
  const known = Agents.selectedRun(loaded(view(5, {
    tasks: [task(3, 'upheld', 'bad'), task(1, 'upheld'), task(2, 'refuted'), task(4, 'inconclusive'), task(5, 'upheld', null, 'working')],
  })));
  assert.deepEqual([...Agents.scoreCurve(known)], [1, 0.5, 1 / 3]);
});

test('a step line is the share of finished tasks', () => {
  const known = Agents.selectedRun(loaded(view(5, {
    agents: [agent('a')],
    tasks: [{ task_id: 't1', step: 'search', state: 'completed' }, { task_id: 't2', step: 'search', state: 'working' }],
    events: [event('message.sent', 'a', NOW - 5, { to_agent_id: 'b', message_kind: 'message', step: 'exchange' })],
  })));
  const steps = Agents.stepsHtml(known, NOW, '15min').split('</li>');
  assert.match(steps[1], /1 of 2 tasks.*width:50%/);
  assert.match(steps[2], /class="step active".*1, last 15 min.*width:0%/);
  assert.match(steps[3], />0, last 15 min/);
});

test('the badge never says live when it is not', () => {
  const known = (mode, ended = null) => Agents.selectedRun(loaded(view(5, { run: { mode, ended_at: ended } })));
  assert.equal(Agents.badge(known('live'), true), 'Live');
  assert.equal(Agents.badge(known('live'), false), 'Not connected');
  assert.equal(Agents.badge(known('live', iso(NOW)), true), 'Ended');
  assert.equal(Agents.badge(known('replay'), true), 'Replay');
  assert.equal(Agents.badge(known('lab'), true), 'Lab, live now');
  assert.equal(Agents.badge(null, true), 'Connected');
});

test('events are read from a stream that is cut anywhere', () => {
  const text = ': keep-alive\n\nevent: snapshot\ndata: {"a":1}\n\nevent: update\ndata: one\ndata: two\n\nevent: update\ndata: unfin';
  for (let size = 1; size < text.length; size += 3) {
    const seen = [];
    const parse = Agents.eventParser((name, data) => seen.push([name, data]));
    for (let index = 0; index < text.length; index += size) parse(text.slice(index, index + size));
    assert.deepEqual(seen, [['snapshot', '{"a":1}'], ['update', 'one\ntwo']]);
  }
});

test('names from outside never become markup', () => {
  const state = loaded(view(5, {
    run: { label: PAYLOAD, mode: PAYLOAD },
    agents: [agent('a', { name: PAYLOAD, role: PAYLOAD, model: PAYLOAD, state: PAYLOAD }), agent('b', { name: PAYLOAD })],
    routes: [{ from: 'a', to: 'b', count: 2 }],
    events: [
      event('tool.started', 'b', NOW - 5, { tool: PAYLOAD, call_id: 'c1' }),
      ...toolPair('a', 'c2', NOW - 20, NOW - 10, PAYLOAD, PAYLOAD),
      event('message.sent', 'a', NOW - 5, { to_agent_id: PAYLOAD, message_kind: PAYLOAD }),
      event('task.status', 'a', NOW - 5, { task_id: 't', task_state: PAYLOAD }),
    ],
  }), view(2, { run: { run_id: PAYLOAD, label: PAYLOAD } }));
  const known = state.runs.get('r1');
  const outputs = [
    Agents.runOptionsHtml(state), Agents.stepsHtml(known, NOW, 'run'), Agents.scoreHtml(known), Agents.scaleHtml(known), Agents.legendHtml(),
    Agents.activityHtml(known, NOW, 900, true), Agents.matrixHtml(known, NOW, 'run', true), Agents.tableHtml(known, NOW),
    ...[...known.steps.values(), ...known.messages.values()].map((step) => Agents.stepTipHtml(known, step, NOW)),
  ];
  assert.ok(outputs.join('').includes('&lt;img'), 'the names are shown');
  for (const output of outputs) assert.doesNotMatch(output, /<img/i);
});
