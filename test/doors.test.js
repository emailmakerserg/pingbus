// test/doors.test.js — contract tests for all registered ActionSpec endpoints
const test = require('node:test');
const assert = require('node:assert/strict');
const { shutdown } = require('../assembly');
const { buildTestSystem } = require('./fakes');

test('action contract: every action enforces permissions (forbidden), object input, unknown fields, and oneOf', async () => {
  const { system, ctx } = buildTestSystem();
  try {
    assert.ok(system.allActions.length > 0, 'at least one action must be registered');

    for (const spec of system.allActions) {
      // 1. Missing permission -> forbidden
      const noRight = await spec.call({}, { actor: { name: 'guest', rights: [] } });
      assert.equal(noRight.ok, false, `${spec.name}: empty rights must be rejected`);
      assert.equal(noRight.code, 'forbidden', `${spec.name}: expected code forbidden`);

      // 2. Non-object input -> bad_input
      const rawBad = await spec.call('not-an-object', ctx);
      assert.equal(rawBad.ok, false);
      assert.equal(rawBad.code, 'bad_input', `${spec.name}: non-object must return bad_input`);

      // 3. Unexpected field -> bad_input
      const extra = await spec.call({ __unexpectedField__: 123 }, ctx);
      assert.equal(extra.ok, false);
      assert.equal(extra.code, 'bad_input', `${spec.name}: unexpected field must return bad_input`);

      // 4. Invalid oneOf value -> bad_input
      for (const [field, rule] of Object.entries(spec.input || {})) {
        if (!Array.isArray(rule.oneOf)) continue;
        const badOneOf = await spec.call({ [field]: '__invalid_enum_value__' }, ctx);
        assert.equal(badOneOf.ok, false);
        assert.equal(badOneOf.code, 'bad_input', `${spec.name}.${field}: invalid oneOf must return bad_input`);
      }
    }
  } finally {
    await shutdown(system);
  }
});

test('Topics: optimistic version guard and query action distinguishes Topic vs NotFound', async () => {
  const { system, ctx } = buildTestSystem();
  try {
    const missing = await system.actions['Topics.inspect'].call({ id: 'T-999' }, ctx);
    assert.equal(missing.ok, true);
    assert.equal(missing.receipt.kind, 'NotFound');

    const created = await system.actions['Topics.create'].call({ name: 'ops-alerts', accessMode: 'public' }, ctx);
    assert.equal(created.ok, true);
    const id = created.receipt.id;

    const found = await system.actions['Topics.inspect'].call({ id }, ctx);
    assert.equal(found.receipt.kind, 'Topic');
    assert.equal(found.receipt.topic.version, 1);

    const sub = await system.actions['Topics.subscribe'].call({
      id, version: 1, subscriberId: 'sub-1', channel: 'webhook://ops',
    }, ctx);
    assert.equal(sub.ok, true);
    assert.equal(sub.receipt.version, 2);

    // Repeating with stale version 1 -> denied
    const stale = await system.actions['Topics.archive'].call({ id, version: 1 }, ctx);
    assert.equal(stale.ok, false);
    assert.equal(stale.code, 'denied');
  } finally {
    await shutdown(system);
  }
});
