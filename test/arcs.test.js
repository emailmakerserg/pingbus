// test/arcs.test.js — state machine transition integrity and ProcessTree terminal-status verification
const test = require('node:test');
const assert = require('node:assert/strict');
const { orderProblems } = require('../frame/arcs');
const { ProcessTree } = require('../frame/process-tree');
const TOPIC = require('../topics/topic');
const TOPICS_VOCAB = require('../topics/vocabulary');

const AUTOMATA = [
  { name: 'Topic', mod: TOPIC, vocab: TOPICS_VOCAB },
];

test('orderProblems is empty for all entity state machines', () => {
  for (const { name, mod } of AUTOMATA) {
    assert.deepEqual(orderProblems(mod.AUTOMATON), [], `${name}: guard ordering problems detected`);
  }
});

test('no non-terminal automaton state is classified as completed/cancelled/failed in ProcessTree', () => {
  const TERMINAL_CLASSES = new Set(['completed', 'cancelled', 'failed']);
  const tree = new ProcessTree({ now: () => '2026-01-01T00:00:00.000Z' });
  for (const { name, mod, vocab } of AUTOMATA) {
    tree.declareStatuses(vocab.STATUSES, vocab.NAMESPACE);
    const terminal = new Set(mod.AUTOMATON.terminal);
    for (const state of mod.AUTOMATON.states) {
      const cls = tree.classify(state, vocab.NAMESPACE);
      assert.notEqual(cls, 'unknown', `${name}: state "${state}" is not declared in STATUSES`);
      if (!terminal.has(state)) {
        assert.ok(
          !TERMINAL_CLASSES.has(cls),
          `${name}: non-terminal state "${state}" is classified as "${cls}", which would lock out transitions in ProcessTree`,
        );
      }
    }
  }
});

test('Topic: every declared transition arc is reachable and matches the transition graph', () => {
  const hit = new Set();
  const track = (entity, input, facts) => {
    const from = entity.state;
    const step = entity.apply(input, facts);
    const decl = TOPIC.AUTOMATON.graph.find(g => g.arc === step.arc && g.from === from && g.to === step.to);
    assert.ok(decl, `transition ${step.arc}: ${from}->${step.to} missing from graph`);
    hit.add(`${step.arc}@${from}`);
    return step;
  };

  let t = new TOPIC.Topic('T-1', { name: 'alerts' });
  track(t, 'subscribe', { subscriber: { id: 'sub-1', channel: 'webhook://a' } });
  track(t, 'publish');
  track(t, 'unsubscribe', { subscriberId: 'sub-1' });
  track(t, 'subscribe', { subscriber: { id: 'sub-2', channel: 'webhook://b' } });
  track(t, 'throttle', { reason: 'rate limit' });
  track(t, 'unsubscribe', { subscriberId: 'sub-2' });
  track(t, 'recover');
  track(t, 'archive', { reason: 'done' });
  assert.equal(t.isClosed(), true);

  // archive from throttled
  t = new TOPIC.Topic('T-2', { name: 'burst' });
  track(t, 'throttle', { reason: 'burst' });
  track(t, 'archive', { reason: 'closed while throttled' });
  assert.equal(t.isClosed(), true);

  for (const g of TOPIC.AUTOMATON.graph) {
    assert.ok(hit.has(`${g.arc}@${g.from}`), `uncovered Topic arc: ${g.arc} from ${g.from}`);
  }
});
