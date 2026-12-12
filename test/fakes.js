// test/fakes.js — deterministic test doubles for clock, PRNG, and system assembly
const { memoryStore } = require('../world/store-memory');
const { assemble, boot, ALL_RIGHTS } = require('../assembly');

const turn = () => new Promise(resolve => setImmediate(resolve));

function fakeClock(startMs = Date.UTC(2026, 0, 1, 9)) {
  let now = startMs, seq = 0, timers = [];
  const clock = {
    nowMs: () => now,
    iso: () => new Date(now).toISOString(),
    advanceBy(ms) {
      now += Math.max(0, ms);
      return now;
    },
    timerAt(atMs) {
      const timer = { at: atMs, seq: seq++ };
      const fired = new Promise(resolve => { timer.resolve = resolve; });
      timers.push(timer);
      return { fired, cancel: () => { timers = timers.filter(t => t !== timer); } };
    },
    sleep(ms) { return this.timerAt(now + ms).fired; },
    pending: () => timers.length,
    async step() {
      await turn();
      if (!timers.length) return false;
      const next = [...timers].sort((a, b) => a.at - b.at || a.seq - b.seq)[0];
      timers = timers.filter(t => t !== next);
      now = Math.max(now, next.at);
      next.resolve();
      await turn();
      return true;
    },
    async runUntil(condition, what = 'condition') {
      await turn();
      for (let guard = 0; !condition(); guard += 1) {
        if (guard > 10000 || !(await clock.step())) throw new Error(`fakeClock: no timers left before ${what} became true`);
      }
    },
  };
  return clock;
}

function scriptedChance(script = {}) {
  const queues = Object.fromEntries(Object.entries(script).map(([name, answers]) => [name, [...answers]]));
  return { happens: (name, rate) => (queues[name]?.length ? queues[name].shift() : rate >= 0.5) };
}

const OPERATOR = Object.freeze({ name: 'operator', rights: ALL_RIGHTS });

function buildTestSystem({ store = memoryStore(), deliver = null, declaration } = {}) {
  const clock = fakeClock();
  const chance = scriptedChance();
  const system = boot(assemble({ clock, chance, store, deliver }, { port: 0, ...(declaration || {}) }));
  return { system, clock, store, ctx: { actor: OPERATOR } };
}

module.exports = { turn, fakeClock, scriptedChance, OPERATOR, buildTestSystem };
