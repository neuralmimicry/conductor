// Is every time that a replay names true?  Plays the last 15 minutes and the
// last hour of each run with the page files that this Conductor serves, and
// compares each time beside an agent with all events of the run.  It reads
// only, and prints names and times.
//
// usage: CONDUCTOR_TOKEN=... node scripts/check-replay-times.mjs http://127.0.0.1:8091
// Ends with 0: all true, 1: a wrong time, 2: nothing could be compared.
import vm from 'node:vm';

process.on('uncaughtException', (error) => { console.error(`not compared: ${error.cause?.message || error.message}`); process.exit(2); });

const MOMENTS = 600;
const TIMED = /^(.*?)(?:,| for) (\d+ (?:s|min|h \d+ min|d \d+ h))$/;
const base = (process.argv[2] || 'http://127.0.0.1:8091').replace(/\/+$/, '');
const headers = process.env.CONDUCTOR_TOKEN ? { authorization: `Bearer ${process.env.CONDUCTOR_TOKEN}` } : {};

async function get(path) {
  const response = await fetch(base + path, { headers, signal: AbortSignal.timeout(30000) });
  if (!response.ok) throw new Error(`${path}: ${response.status}`);
  return response;
}

/** The first message of the stream: everything known of the time shown. */
async function snapshot(window) {
  const response = await get(`/api/v1/agents/stream?window=${window}`);
  let text = '';
  for await (const part of response.body.pipeThrough(new TextDecoderStream())) {
    text += part;
    const message = text.replaceAll('\r\n', '\n').split('\n\n').find((one, index, all) => index < all.length - 1 && /^event: ?snapshot$/m.test(one));
    if (message) return JSON.parse(message.split('\n').filter((line) => line.startsWith('data:')).map((line) => line.slice(5)).join('\n'));
  }
  throw new Error('the stream ended without a snapshot');
}

const context = vm.createContext({ URL });
for (const file of ['render.js', 'agents-render.js']) vm.runInContext(await (await get(`/dashboard/${file}`)).text(), context);
const Agents = context.ConductorAgents;
const seconds = (text) => Date.parse(text) / 1000;

let compared = 0;
let wrong = 0;
for (const window of ['15min', '1h']) {
  const shown = await snapshot(window);
  const now = seconds(shown.at);
  const state = Agents.createState();
  Agents.applySnapshot(state, shown, now);
  // Taken after the other: it has every event that the other one has.
  const whole = new Map((await snapshot('run')).runs.map((view) => [view.run.run_id, view]));
  for (const [id, known] of state.runs) {
    const all = whole.get(id);
    const part = Agents.replayOf(state, known, now, 30);
    if (!part || !all) continue;
    const heard = new Map();
    for (const event of all.events) heard.set(event.agent_id, [...(heard.get(event.agent_id) || []), seconds(event.at)]);
    const faults = new Map();
    let times = 0;
    let older = 0;
    for (let step = 0; step <= MOMENTS; step += 1) {
      const moment = part.from + (part.to - part.from) * step / MOMENTS;
      const then = Agents.asOf(known, moment, part);
      for (const agent of Agents.listAgents(then)) {
        const { text } = Agents.present(then, agent, moment);
        const timed = TIMED.exec(text);
        if (!timed) continue;
        const last = Math.max(...(heard.get(agent.agent_id) || []).filter((at) => at <= moment));
        if (last === -Infinity && all.truncated) { older += 1; continue; }
        times += 1;
        const truth = last === -Infinity ? 'never' : Agents.duration(moment - last);
        if (timed[2] === truth) continue;
        const fault = faults.get(agent.name) || { times: 0, first: `at ${new Date(moment * 1000).toISOString().slice(11, 19)} "${text}", its last event was ${truth === 'never' ? 'not before that' : `${truth} before`}` };
        faults.set(agent.name, { ...fault, times: fault.times + 1 });
      }
    }
    compared += times;
    console.log(`${known.run.label}, ${window}: ${times} times compared${older ? `, ${older} not, because Conductor leaves out the older events` : ''}`);
    for (const [name, fault] of faults) {
      wrong += fault.times;
      console.log(`  WRONG ${fault.times} times, ${name}: ${fault.first}`);
    }
  }
}
console.log(wrong ? `${wrong} of ${compared} times are wrong` : compared ? `all ${compared} times are true` : 'nothing to compare');
process.exit(wrong ? 1 : compared ? 0 : 2);
