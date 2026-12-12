// topics/index.js — Topics domain root (pub/sub, ACL, rate limiting, delayed delivery, concurrency pool & retryable outbox)
const { ActionSpec, denied } = require('../frame/action-spec');
const { ConcurrencyPool } = require('../components/C03_concurrency_pool');
const { RetryableOutboxQueue } = require('../components/C10_retryable_outbox_queue');
const { Topic } = require('./topic');
const { checkAcl, SlidingWindowRateLimiter } = require('./policy');
const { NODE_TYPES, ACCESS_MODES, PRIORITIES } = require('./vocabulary');

const DOORS_BY_INPUT = Object.freeze({
  subscribe: ['Topics.subscribe'],
  unsubscribe: ['Topics.unsubscribe'],
  publish: ['Topics.publish'],
  archive: ['Topics.archive'],
});

function doorsFor(topic) {
  const out = [];
  for (const [input, names] of Object.entries(DOORS_BY_INPUT)) {
    if (topic.can(input)) out.push(...names);
  }
  return out;
}

function parseActorList(raw, creatorName) {
  const list = [];
  if (creatorName) list.push(creatorName);
  if (raw) {
    for (const part of raw.split(',')) {
      const name = part.trim();
      if (name && !list.includes(name)) list.push(name);
    }
  }
  return list;
}

class Topics {
  constructor({
    clock,
    store = null,
    deliver = null,
    concurrency = 2,
    cooldownMs = 0,
    rateWindowMs = 60_000,
  } = {}) {
    if (!clock) throw new Error('Topics: clock capability is required');
    this.clock = clock;
    this.store = store;
    this._deliverFn = deliver || (async payload => ({ delivered: true, messageId: payload.messageId }));
    this.node = null;
    this.seq = 0;
    this.msgSeq = 0;
    this.schedSeq = 0;
    this.closed = false;
    this.topics = new Map();
    this.nodes = new Map();
    this.scheduledTimers = new Map();
    this.throttleTimers = new Map();
    this.inFlightDeliveries = new Set();

    this.rateLimiter = new SlidingWindowRateLimiter({ clock, windowMs: rateWindowMs });
    this.pool = new ConcurrencyPool({ size: concurrency, cooldownMs, clock });
    this.outbox = new RetryableOutboxQueue({
      deliver: payload => this._deliverThroughPool(payload),
      onQueueChanged: snap => {
        if (this.store?.saveSetting) return this.store.saveSetting('topics_outbox', snap);
      },
    });
  }

  open(ctx) {
    this.node = ctx.parentNode.child({ nodeType: NODE_TYPES.ROOT, kind: 'entity', title: 'Topics — PingBus pub/sub engine' });
    this._tell();
    return this;
  }

  async restore() {
    let restored = 0;
    let skippedClosed = 0;
    if (this.store?.listRecords) {
      const rows = await this.store.listRecords('topics');
      for (const row of rows) {
        if (!row || typeof row.id !== 'string') continue;
        const m = /^T-(\d+)$/.exec(row.id);
        if (m) this.seq = Math.max(this.seq, Number(m[1]));
        const topic = Topic.fromSnapshot(row);
        if (topic.isClosed()) { skippedClosed += 1; continue; }
        if (this.topics.has(topic.id)) continue;
        this.topics.set(topic.id, topic);
        const node = this.node.child({ nodeType: NODE_TYPES.TOPIC, kind: 'entity', title: `${topic.id}: ${topic.name}` });
        this.nodes.set(topic.id, node);
        this._sync(topic);
        restored += 1;
      }
    }
    if (this.store?.getSetting) {
      const outboxSnap = await this.store.getSetting('topics_outbox');
      if (outboxSnap) this.outbox.restore(outboxSnap);
    }
    this._tell();
    return { restored, skippedClosed, pendingOutbox: this.outbox.explain().pending };
  }

  actions() {
    const idVer = {
      id: { required: true, maxLength: 20, fromNode: true },
      version: { type: 'number', fromNode: true },
    };
    return [
      new ActionSpec({
        name: 'Topics.create',
        title: 'Create topic',
        permission: 'topics.write',
        input: {
          name: { required: true, maxLength: 60, label: 'Topic name' },
          accessMode: { oneOf: ACCESS_MODES, label: 'Access mode' },
          rateLimitPerMin: { type: 'number', integer: true, min: 1, max: 10000, label: 'Rate limit/min' },
          allowedActors: { maxLength: 300, label: 'Allowed actors' },
        },
        output: ['Created', 'Denied'],
        run: (input, ctx) => this._create(input, ctx),
      }),
      new ActionSpec({
        name: 'Topics.subscribe',
        title: 'Subscribe to topic',
        permission: 'topics.write',
        input: {
          ...idVer,
          subscriberId: { required: true, maxLength: 60, label: 'Subscriber ID' },
          channel: { required: true, maxLength: 120, label: 'Delivery channel' },
        },
        output: ['Subscribed', 'Denied'],
        run: (input, ctx) => this._subscribe(input, ctx),
      }),
      new ActionSpec({
        name: 'Topics.unsubscribe',
        title: 'Unsubscribe from topic',
        permission: 'topics.write',
        input: {
          ...idVer,
          subscriberId: { required: true, maxLength: 60, label: 'Subscriber ID' },
        },
        output: ['Unsubscribed', 'Denied'],
        run: (input, ctx) => this._unsubscribe(input, ctx),
      }),
      new ActionSpec({
        name: 'Topics.publish',
        title: 'Publish notification',
        permission: 'topics.write',
        input: {
          ...idVer,
          title: { maxLength: 120, label: 'Title' },
          body: { required: true, maxLength: 1000, label: 'Message' },
          priority: { oneOf: PRIORITIES, label: 'Priority' },
          delayMs: { type: 'number', integer: true, min: 0, max: 86400000, label: 'Delay (ms)' },
        },
        output: ['Published', 'Scheduled', 'Denied'],
        run: (input, ctx) => this._publish(input, ctx),
      }),
      new ActionSpec({
        name: 'Topics.retryDelivery',
        title: 'Retry outbox delivery',
        permission: 'topics.write',
        input: {
          queueId: { required: true, maxLength: 30, label: 'Queue ID' },
        },
        output: ['Retried', 'Denied'],
        run: input => this._retryDelivery(input),
      }),
      new ActionSpec({
        name: 'Topics.archive',
        title: 'Archive topic',
        permission: 'topics.write',
        input: {
          ...idVer,
          reason: { maxLength: 160, label: 'Reason' },
        },
        output: ['Archived', 'Denied'],
        run: input => this._archive(input),
      }),
      new ActionSpec({
        name: 'Topics.inspect',
        kind: 'query',
        title: 'Inspect topic',
        permission: 'topics.read',
        input: {
          id: { required: true, maxLength: 20, label: 'ID' },
        },
        output: ['Topic', 'NotFound'],
        run: ({ id }) => {
          const topic = this.topics.get(id);
          if (!topic) return { kind: 'NotFound', id };
          return {
            kind: 'Topic',
            topic: {
              ...topic.explain(),
              pendingScheduled: this._countScheduledForTopic(id),
            },
            outbox: this.outbox.explain(),
            pool: this.pool.explain(),
          };
        },
      }),
    ];
  }

  explain() {
    const all = [...this.topics.values()];
    return {
      accepting: !this.closed,
      total: all.length,
      open: all.filter(t => t.state === 'open').length,
      throttled: all.filter(t => t.state === 'throttled').length,
      scheduled: this.scheduledTimers.size,
      outboxPending: this.outbox.explain().pending,
      pool: this.pool.explain(),
    };
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    for (const entry of this.scheduledTimers.values()) {
      entry.cancelled = true;
      entry.timer.cancel();
    }
    this.scheduledTimers.clear();
    for (const entry of this.throttleTimers.values()) {
      entry.cancelled = true;
      entry.timer.cancel();
    }
    this.throttleTimers.clear();
    this.pool.close();
    if (this.inFlightDeliveries.size > 0) {
      await Promise.allSettled([...this.inFlightDeliveries]);
    }
    this._tell();
  }

  async _create(input, ctx) {
    if (this.closed) return denied('intake is closed');
    for (const existing of this.topics.values()) {
      if (!existing.isClosed() && existing.name === input.name) {
        return denied(`topic named "${input.name}" already exists (${existing.id})`);
      }
    }
    const id = `T-${++this.seq}`;
    const allowedActors = parseActorList(input.allowedActors, ctx?.actor?.name || null);
    const topic = new Topic(id, {
      name: input.name,
      accessMode: input.accessMode || 'public',
      rateLimitPerMin: input.rateLimitPerMin ?? 60,
      allowedActors,
    });
    this.topics.set(id, topic);
    const node = this.node.child({ nodeType: NODE_TYPES.TOPIC, kind: 'entity', title: `${id}: ${topic.name}` });
    this.nodes.set(id, node);
    this._sync(topic, null, ctx?.trace || id);
    if (this.store?.saveRecord) await this.store.saveRecord('topics', topic.snapshot());
    this._tell();
    return { kind: 'Created', id, name: topic.name, accessMode: topic.accessMode, state: topic.state, version: topic.version };
  }

  async _subscribe(input, ctx) {
    const check = this._loadMutableTopic(input);
    if (check.error) return check.error;
    const { topic } = check;

    const acl = checkAcl(topic, ctx?.actor);
    if (!acl.allowed) return denied(acl.reason);

    if (!topic.can('subscribe')) return denied(`subscribe is not allowed in state "${topic.state}"`);
    const step = topic.apply('subscribe', {
      subscriber: { id: input.subscriberId, channel: input.channel, actor: ctx?.actor?.name || null },
    });
    this._sync(topic, step);
    if (this.store?.saveRecord) await this.store.saveRecord('topics', topic.snapshot());
    this._tell();
    return {
      kind: 'Subscribed',
      id: topic.id,
      subscriberId: input.subscriberId,
      subscribersCount: topic.subscribers.length,
      version: topic.version,
    };
  }

  async _unsubscribe(input, ctx) {
    const check = this._loadMutableTopic(input);
    if (check.error) return check.error;
    const { topic } = check;

    const acl = checkAcl(topic, ctx?.actor);
    if (!acl.allowed) return denied(acl.reason);

    if (!topic.can('unsubscribe')) return denied(`unsubscribe is not allowed in state "${topic.state}"`);
    if (!topic.hasSubscriber(input.subscriberId)) {
      return denied(`subscriber ${input.subscriberId} is not subscribed to topic ${topic.id}`);
    }
    const step = topic.apply('unsubscribe', { subscriberId: input.subscriberId });
    this._sync(topic, step);
    if (this.store?.saveRecord) await this.store.saveRecord('topics', topic.snapshot());
    this._tell();
    return {
      kind: 'Unsubscribed',
      id: topic.id,
      subscriberId: input.subscriberId,
      subscribersCount: topic.subscribers.length,
      version: topic.version,
    };
  }

  async _publish(input, ctx) {
    const check = this._loadMutableTopic(input);
    if (check.error) return check.error;
    const { topic } = check;

    const acl = checkAcl(topic, ctx?.actor);
    if (!acl.allowed) return denied(acl.reason);

    // If the topic is throttled but the sliding window has cleared, recover immediately
    if (topic.state === 'throttled') {
      if (this.rateLimiter.isRecovered(topic.id, topic.rateLimitPerMin)) {
        this._cancelThrottleTimer(topic.id);
        const recStep = topic.apply('recover');
        this._sync(topic, recStep);
        if (this.store?.saveRecord) await this.store.saveRecord('topics', topic.snapshot());
      } else {
        return denied(`topic ${topic.id} is throttled: rate limit ${topic.rateLimitPerMin}/min has not recovered yet`);
      }
    }

    if (!topic.can('publish')) return denied(`publish is not allowed in state "${topic.state}"`);

    const rl = this.rateLimiter.consume(topic.id, topic.rateLimitPerMin);
    if (!rl.allowed) {
      const reason = `rate limit exceeded (${rl.limit}/min); retry in ${rl.retryAfterMs} ms`;
      const thStep = topic.apply('throttle', { reason });
      this._sync(topic, thStep);
      if (this.store?.saveRecord) await this.store.saveRecord('topics', topic.snapshot());
      this._scheduleThrottleRecovery(topic.id, rl.retryAfterMs);
      this._tell();
      return denied(reason);
    }

    const step = topic.apply('publish');
    this._sync(topic, step);
    if (this.store?.saveRecord) await this.store.saveRecord('topics', topic.snapshot());

    const nowMs = this.clock.nowMs();
    const message = {
      messageId: `M-${++this.msgSeq}`,
      topicId: topic.id,
      topicName: topic.name,
      title: input.title || '',
      body: input.body,
      priority: input.priority || 'default',
      publishedAtMs: nowMs,
      publisher: ctx?.actor?.name || 'unknown',
    };

    const delayMs = input.delayMs || 0;
    if (delayMs > 0) {
      const deliverAtMs = nowMs + delayMs;
      const schedId = `D-${++this.schedSeq}`;
      const timer = this.clock.timerAt(deliverAtMs);
      const entry = { id: schedId, topicId: topic.id, message, timer, cancelled: false, deliverAtMs };
      this.scheduledTimers.set(schedId, entry);
      timer.fired.then(async () => {
        this.scheduledTimers.delete(schedId);
        if (entry.cancelled || this.closed || topic.isClosed()) return;
        await this._fanOut(topic, message);
        this._tell();
      });
      this._tell();
      return {
        kind: 'Scheduled',
        id: topic.id,
        messageId: message.messageId,
        deliverAtMs,
        version: topic.version,
      };
    }

    const summary = await this._fanOut(topic, message);
    this._tell();
    return {
      kind: 'Published',
      id: topic.id,
      messageId: message.messageId,
      delivered: summary.delivered,
      queued: summary.queued,
      queueIds: summary.queueIds,
      version: topic.version,
    };
  }

  async _retryDelivery(input) {
    if (this.closed) return denied('topics module is closed');
    const res = await this.outbox.retry(input.queueId);
    if (!res.ok) return denied(res.reason);
    this._tell();
    return { kind: 'Retried', queueId: res.queueId, messageId: res.messageId };
  }

  async _archive(input) {
    const check = this._loadMutableTopic(input);
    if (check.error) return check.error;
    const { topic } = check;

    if (!topic.can('archive')) return denied(`archive is not allowed from state "${topic.state}"`);
    const cancelledTimers = this._cancelScheduledForTopic(topic.id);
    this._cancelThrottleTimer(topic.id);
    this.rateLimiter.clear(topic.id);

    const step = topic.apply('archive', { reason: input.reason });
    this._sync(topic, step);
    if (this.store?.saveRecord) await this.store.saveRecord('topics', topic.snapshot());
    this._tell();
    return {
      kind: 'Archived',
      id: topic.id,
      state: topic.state,
      arc: step.arc,
      cancelledTimers,
      version: topic.version,
    };
  }

  _loadMutableTopic(input) {
    if (this.closed) return { error: denied('topics module is closed') };
    const topic = this.topics.get(input.id);
    if (!topic) return { error: denied(`topic ${input.id} not found`) };
    if (input.version !== undefined && input.version !== topic.version) {
      return { error: denied(`stale version: received ${input.version}, current is ${topic.version}`) };
    }
    return { topic };
  }

  async _deliverThroughPool(payload) {
    const slotRes = await this.pool.withSlot(
      () => this._deliverFn(payload),
      { consumerKind: 'pingbus-delivery', consumerId: payload.subscriberId },
    );
    if (!slotRes.ok) return { delivered: false, reason: slotRes.reason };
    return slotRes.value;
  }

  async _fanOut(topic, message) {
    const subs = [...topic.subscribers];
    if (!subs.length) return { delivered: 0, queued: 0, queueIds: [] };

    const task = Promise.all(
      subs.map(sub => this.outbox.sendOrEnqueue({
        ...message,
        subscriberId: sub.id,
        channel: sub.channel,
      })),
    );
    this.inFlightDeliveries.add(task);
    let results;
    try {
      results = await task;
    } finally {
      this.inFlightDeliveries.delete(task);
    }

    let delivered = 0;
    let queued = 0;
    const queueIds = [];
    for (const r of results) {
      if (r.kind === 'Delivered') delivered += 1;
      else if (r.kind === 'Queued') {
        queued += 1;
        queueIds.push(r.queueId);
      }
    }
    return { delivered, queued, queueIds };
  }

  _scheduleThrottleRecovery(topicId, retryAfterMs) {
    this._cancelThrottleTimer(topicId);
    const timer = this.clock.timerAt(this.clock.nowMs() + retryAfterMs);
    const entry = { timer, cancelled: false };
    this.throttleTimers.set(topicId, entry);
    timer.fired.then(async () => {
      this.throttleTimers.delete(topicId);
      if (entry.cancelled || this.closed) return;
      const topic = this.topics.get(topicId);
      if (!topic || topic.state !== 'throttled') return;
      if (!this.rateLimiter.isRecovered(topicId, topic.rateLimitPerMin)) return;
      const step = topic.apply('recover');
      this._sync(topic, step);
      if (this.store?.saveRecord) await this.store.saveRecord('topics', topic.snapshot());
      this._tell();
    });
  }

  _cancelThrottleTimer(topicId) {
    const entry = this.throttleTimers.get(topicId);
    if (!entry) return;
    entry.cancelled = true;
    entry.timer.cancel();
    this.throttleTimers.delete(topicId);
  }

  _cancelScheduledForTopic(topicId) {
    let count = 0;
    for (const [schedId, entry] of [...this.scheduledTimers.entries()]) {
      if (entry.topicId === topicId) {
        entry.cancelled = true;
        entry.timer.cancel();
        this.scheduledTimers.delete(schedId);
        count += 1;
      }
    }
    return count;
  }

  _countScheduledForTopic(topicId) {
    let count = 0;
    for (const entry of this.scheduledTimers.values()) {
      if (entry.topicId === topicId && !entry.cancelled) count += 1;
    }
    return count;
  }

  _sync(topic, step = null, trace = null) {
    const node = this.nodes.get(topic.id);
    if (!node) return;
    node.syncState({
      ...topic.explain(),
      arc: step?.arc ?? null,
      ...(trace ? { trace } : {}),
      doors: doorsFor(topic),
    });
  }

  _tell() {
    if (!this.node) return;
    this.node.syncState({
      state: this.closed ? 'closed' : 'accepting',
      doors: !this.closed ? ['Topics.create', 'Topics.retryDelivery'] : [],
      ...this.explain(),
    });
  }
}

module.exports = { Topics, doorsFor };
