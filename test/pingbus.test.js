// test/pingbus.test.js — PingBus core domain tests (pub/sub, ACL, rate limiting, delayMs, concurrency pool, outbox, restore, shutdown)
const test = require('node:test');
const assert = require('node:assert/strict');
const { memoryStore } = require('../world/store-memory');
const { assemble, boot, serve, shutdown } = require('../assembly');
const { fakeClock, scriptedChance, buildTestSystem, turn } = require('./fakes');

const USER_RIGHTS = Object.freeze(['topics.read', 'topics.write']);

test('pub/sub lifecycle: create topic, subscribe, publish, unsubscribe', async () => {
  const delivered = [];
  const deliver = async payload => {
    delivered.push(payload);
    return { delivered: true, messageId: payload.messageId };
  };

  const { system, ctx } = buildTestSystem({ deliver });
  try {
    const created = await system.actions['Topics.create'].call({
      name: 'deployments',
      accessMode: 'public',
      rateLimitPerMin: 10,
    }, ctx);
    assert.equal(created.ok, true);
    assert.equal(created.receipt.kind, 'Created');
    const id = created.receipt.id;

    const sub1 = await system.actions['Topics.subscribe'].call({
      id, subscriberId: 'alice-phone', channel: 'push://alice',
    }, ctx);
    assert.equal(sub1.ok, true);
    assert.equal(sub1.receipt.subscribersCount, 1);

    const sub2 = await system.actions['Topics.subscribe'].call({
      id, subscriberId: 'ci-hook', channel: 'webhook://ci.local/hook',
    }, ctx);
    assert.equal(sub2.ok, true);
    assert.equal(sub2.receipt.subscribersCount, 2);

    const pub = await system.actions['Topics.publish'].call({
      id, title: 'Release v2.4', body: 'Deployed to prod', priority: 'high',
    }, ctx);
    assert.equal(pub.ok, true);
    assert.equal(pub.receipt.kind, 'Published');
    assert.equal(pub.receipt.delivered, 2);
    assert.equal(pub.receipt.queued, 0);
    assert.equal(delivered.length, 2);
    assert.deepEqual(delivered.map(d => d.subscriberId).sort(), ['alice-phone', 'ci-hook']);

    const unsub = await system.actions['Topics.unsubscribe'].call({
      id, subscriberId: 'ci-hook',
    }, ctx);
    assert.equal(unsub.ok, true);
    assert.equal(unsub.receipt.subscribersCount, 1);

    await system.actions['Topics.publish'].call({ id, body: 'Second msg' }, ctx);
    assert.equal(delivered.length, 3);
    assert.equal(delivered[2].subscriberId, 'alice-phone');

    const inspected = await system.actions['Topics.inspect'].call({ id }, ctx);
    assert.equal(inspected.receipt.kind, 'Topic');
    assert.equal(inspected.receipt.topic.publishedCount, 2);
  } finally {
    await shutdown(system);
  }
});

test('ACL: restricted topic allows creator and allowedActors, rejects unauthorized actors', async () => {
  const aliceCtx = { actor: { name: 'alice', rights: USER_RIGHTS } };
  const carolCtx = { actor: { name: 'carol', rights: USER_RIGHTS } };
  const bobCtx = { actor: { name: 'bob', rights: USER_RIGHTS } };

  const { system } = buildTestSystem();
  try {
    const created = await system.actions['Topics.create'].call({
      name: 'secret-alerts',
      accessMode: 'restricted',
      allowedActors: 'carol',
    }, aliceCtx);
    assert.equal(created.ok, true);
    const id = created.receipt.id;

    // bob is neither in allowedActors nor topics.admin -> denied
    const bobSub = await system.actions['Topics.subscribe'].call({
      id, subscriberId: 'bob-dev', channel: 'sse',
    }, bobCtx);
    assert.equal(bobSub.ok, false);
    assert.equal(bobSub.code, 'denied');
    assert.match(bobSub.detail.reason, /ACL/);

    const bobPub = await system.actions['Topics.publish'].call({
      id, body: 'intrusion',
    }, bobCtx);
    assert.equal(bobPub.ok, false);
    assert.equal(bobPub.code, 'denied');
    assert.match(bobPub.detail.reason, /ACL/);

    // carol is in allowedActors -> ok
    const carolSub = await system.actions['Topics.subscribe'].call({
      id, subscriberId: 'carol-dev', channel: 'push://carol',
    }, carolCtx);
    assert.equal(carolSub.ok, true);

    // alice is the creator -> ok
    const alicePub = await system.actions['Topics.publish'].call({
      id, body: 'authorized',
    }, aliceCtx);
    assert.equal(alicePub.ok, true);
    assert.equal(alicePub.receipt.delivered, 1);
  } finally {
    await shutdown(system);
  }
});

test('Rate limiting: exceeding limit transitions Topic to throttled, then recovers via clock', async () => {
  const { system, clock, ctx } = buildTestSystem({ declaration: { rateWindowMs: 60_000 } });
  try {
    const created = await system.actions['Topics.create'].call({
      name: 'noisy-alerts',
      rateLimitPerMin: 2,
    }, ctx);
    const id = created.receipt.id;

    // 2 publishes within the limit -> ok
    assert.equal((await system.actions['Topics.publish'].call({ id, body: 'msg-1' }, ctx)).ok, true);
    clock.advanceBy(10_000);
    assert.equal((await system.actions['Topics.publish'].call({ id, body: 'msg-2' }, ctx)).ok, true);

    // 3rd publish in the same window -> denied + transition to throttled
    const third = await system.actions['Topics.publish'].call({ id, body: 'msg-3' }, ctx);
    assert.equal(third.ok, false);
    assert.equal(third.code, 'denied');
    assert.match(third.detail.reason, /rate limit exceeded/);

    const throttledState = await system.actions['Topics.inspect'].call({ id }, ctx);
    assert.equal(throttledState.receipt.topic.state, 'throttled');

    // While window has not cleared, publish remains denied
    clock.advanceBy(10_000);
    const stillThrottled = await system.actions['Topics.publish'].call({ id, body: 'msg-4' }, ctx);
    assert.equal(stillThrottled.ok, false);
    assert.equal(stillThrottled.code, 'denied');

    // Recovery timer fires on clock -> Topic returns to open
    await clock.runUntil(
      () => system.topics.topics.get(id).state === 'open',
      'topic recovery from throttled',
    );
    const recovered = await system.actions['Topics.inspect'].call({ id }, ctx);
    assert.equal(recovered.receipt.topic.state, 'open');

    // Publishing succeeds again
    const afterRecovery = await system.actions['Topics.publish'].call({ id, body: 'msg-5' }, ctx);
    assert.equal(afterRecovery.ok, true);
    assert.equal(afterRecovery.receipt.kind, 'Published');
  } finally {
    await shutdown(system);
  }
});

test('Delayed delivery (delayMs): fires via clock.timerAt and is cancelled on Topics.archive', async () => {
  const delivered = [];
  const deliver = async payload => {
    delivered.push(payload);
    return { delivered: true, messageId: payload.messageId };
  };

  const { system, clock, ctx } = buildTestSystem({ deliver });
  try {
    const c = await system.actions['Topics.create'].call({ name: 'reminders' }, ctx);
    const id = c.receipt.id;
    await system.actions['Topics.subscribe'].call({ id, subscriberId: 's1', channel: 'push://s1' }, ctx);

    // 1. Delayed message for 5000 ms
    const sched = await system.actions['Topics.publish'].call({
      id, body: 'Call mom', delayMs: 5000,
    }, ctx);
    assert.equal(sched.ok, true);
    assert.equal(sched.receipt.kind, 'Scheduled');
    assert.equal(delivered.length, 0);
    assert.equal(clock.pending(), 1);

    // Advance fake clock until timer fires
    await clock.step();
    await turn();
    assert.equal(delivered.length, 1);
    assert.equal(delivered[0].body, 'Call mom');

    // 2. Another delayed message, archived before delivery
    const sched2 = await system.actions['Topics.publish'].call({
      id, body: 'Should be cancelled', delayMs: 10_000,
    }, ctx);
    assert.equal(sched2.ok, true);
    assert.equal(clock.pending(), 1);

    const archived = await system.actions['Topics.archive'].call({ id, reason: 'obsolete' }, ctx);
    assert.equal(archived.ok, true);
    assert.equal(archived.receipt.kind, 'Archived');
    assert.equal(archived.receipt.cancelledTimers, 1);
    assert.equal(clock.pending(), 0);
    assert.equal(delivered.length, 1);
  } finally {
    await shutdown(system);
  }
});

test('RetryableOutboxQueue: failed subscriber channel -> queued -> Topics.retryDelivery after recovery', async () => {
  let webhookDown = true;
  const delivered = [];
  const deliver = async payload => {
    if (webhookDown && payload.channel.startsWith('webhook://')) {
      return { delivered: false, reason: '503 Service Unavailable' };
    }
    delivered.push(payload);
    return { delivered: true, messageId: payload.messageId };
  };

  const { system, ctx } = buildTestSystem({ deliver });
  try {
    const c = await system.actions['Topics.create'].call({ name: 'incidents' }, ctx);
    const id = c.receipt.id;
    await system.actions['Topics.subscribe'].call({ id, subscriberId: 'ok-sub', channel: 'sse://ok' }, ctx);
    await system.actions['Topics.subscribe'].call({ id, subscriberId: 'bad-hook', channel: 'webhook://down' }, ctx);

    const pub = await system.actions['Topics.publish'].call({ id, body: 'DB CPU 99%' }, ctx);
    assert.equal(pub.ok, true);
    assert.equal(pub.receipt.delivered, 1);
    assert.equal(pub.receipt.queued, 1);
    assert.equal(pub.receipt.queueIds.length, 1);
    const queueId = pub.receipt.queueIds[0];

    // While channel is still down, retryDelivery returns denied
    const failedRetry = await system.actions['Topics.retryDelivery'].call({ queueId }, ctx);
    assert.equal(failedRetry.ok, false);
    assert.equal(failedRetry.code, 'denied');
    assert.match(failedRetry.detail.reason, /503/);

    // Channel recovers -> retryDelivery delivers the message and drains the outbox
    webhookDown = false;
    const retried = await system.actions['Topics.retryDelivery'].call({ queueId }, ctx);
    assert.equal(retried.ok, true);
    assert.equal(retried.receipt.kind, 'Retried');
    assert.equal(retried.receipt.queueId, queueId);
    assert.equal(delivered.length, 2);
    assert.equal(delivered[1].subscriberId, 'bad-hook');

    const inspect = await system.actions['Topics.inspect'].call({ id }, ctx);
    assert.equal(inspect.receipt.outbox.pending, 0);
  } finally {
    await shutdown(system);
  }
});

test('ConcurrencyPool: bounds concurrent fan-out deliveries to subscribers', async () => {
  let inFlight = 0;
  let maxInFlight = 0;
  const gates = [];
  const delivered = [];

  const deliver = async payload => {
    inFlight += 1;
    maxInFlight = Math.max(maxInFlight, inFlight);
    await new Promise(resolve => gates.push(resolve));
    inFlight -= 1;
    delivered.push(payload.subscriberId);
    return { delivered: true, messageId: payload.messageId };
  };

  const { system, ctx } = buildTestSystem({ deliver, declaration: { concurrency: 2 } });
  try {
    const c = await system.actions['Topics.create'].call({ name: 'fanout' }, ctx);
    const id = c.receipt.id;
    for (let i = 1; i <= 5; i += 1) {
      await system.actions['Topics.subscribe'].call({
        id, subscriberId: `sub-${i}`, channel: `webhook://s${i}`,
      }, ctx);
    }

    const pubPromise = system.actions['Topics.publish'].call({ id, body: 'broadcast' }, ctx);
    await turn();

    // Exactly 2 slots active, remaining 3 queued in the pool
    assert.equal(inFlight, 2);
    assert.equal(system.topics.pool.explain().active, 2);
    assert.equal(system.topics.pool.explain().waiting, 3);

    // Release deliveries one wave at a time
    while (delivered.length < 5) {
      while (gates.length) gates.shift()();
      await turn();
    }

    const pub = await pubPromise;
    assert.equal(pub.ok, true);
    assert.equal(pub.receipt.delivered, 5);
    assert.equal(maxInFlight, 2);
    assert.equal(system.topics.pool.explain().active, 0);
    assert.equal(system.topics.pool.explain().waiting, 0);
  } finally {
    await shutdown(system);
  }
});

test('restore() and shutdown(): restores topics and outbox from store, and shutdown cancels pending timers', async () => {
  const store = memoryStore();
  let failDelivery = true;
  const delivered = [];
  const deliver = async payload => {
    if (failDelivery) return { delivered: false, reason: 'offline' };
    delivered.push(payload);
    return { delivered: true, messageId: payload.messageId };
  };

  const ctx = { actor: { name: 'operator', rights: ['topics.read', 'topics.write', 'topics.admin'] } };
  const clock1 = fakeClock();
  const s1 = await serve(boot(assemble({ clock: clock1, chance: scriptedChance(), store, deliver }, { port: 0 })));
  let queueId;
  try {
    const c = await s1.actions['Topics.create'].call({ name: 'persistent-alerts' }, ctx);
    const id = c.receipt.id;
    await s1.actions['Topics.subscribe'].call({ id, subscriberId: 'sub-1', channel: 'webhook://sub1' }, ctx);
    const pub = await s1.actions['Topics.publish'].call({ id, body: 'must-survive-restart' }, ctx);
    assert.equal(pub.receipt.queued, 1);
    queueId = pub.receipt.queueIds[0];

    // Schedule a delayed delivery that must be cancelled on shutdown
    await s1.actions['Topics.publish'].call({ id, body: 'pending-at-shutdown', delayMs: 30_000 }, ctx);
    assert.equal(clock1.pending(), 1);
  } finally {
    await shutdown(s1);
  }
  assert.equal(clock1.pending(), 0, 'shutdown must cancel all pending timers');
  assert.equal(s1.topics.pool.explain().closed, true, 'shutdown must close the concurrency pool');

  // Restart against the same store with healthy delivery channel
  failDelivery = false;
  const clock2 = fakeClock();
  const s2 = await serve(boot(assemble({ clock: clock2, chance: scriptedChance(), store, deliver }, { port: 0 })));
  try {
    const inspect = await s2.actions['Topics.inspect'].call({ id: 'T-1' }, ctx);
    assert.equal(inspect.receipt.kind, 'Topic');
    assert.equal(inspect.receipt.topic.name, 'persistent-alerts');
    assert.equal(inspect.receipt.outbox.pending, 1);

    const retried = await s2.actions['Topics.retryDelivery'].call({ queueId }, ctx);
    assert.equal(retried.ok, true);
    assert.equal(retried.receipt.kind, 'Retried');
    assert.equal(delivered.length, 1);
    assert.equal(delivered[0].body, 'must-survive-restart');
  } finally {
    await shutdown(s2);
  }
});
