// topics/topic.js — Topic entity finite-state machine with explicit transition arcs
const { ELSE, arc, derive, choose } = require('../frame/arcs');

const BIRTH = Object.freeze({ to: 'open', event: 'TopicCreated' });
const LIVE = Object.freeze(['open', 'throttled']);

function addOrUpdateSubscriber(subscribers, sub) {
  const next = subscribers.filter(s => s.id !== sub.id);
  next.push({ id: sub.id, channel: sub.channel, actor: sub.actor || null });
  return next;
}

function removeSubscriber(subscribers, subscriberId) {
  return subscribers.filter(s => s.id !== subscriberId);
}

const ARCS = [
  arc('subscribe', 'subscribe', ['open'], ELSE, 'open', 'TopicSubscribed',
    (topic, f) => ({
      subscribers: addOrUpdateSubscriber(topic.subscribers, f.subscriber),
      version: topic.version + 1,
    })),
  arc('unsubscribe_open', 'unsubscribe', ['open'], ELSE, 'open', 'TopicUnsubscribed',
    (topic, f) => ({
      subscribers: removeSubscriber(topic.subscribers, f.subscriberId),
      version: topic.version + 1,
    })),
  arc('unsubscribe_throttled', 'unsubscribe', ['throttled'], ELSE, 'throttled', 'TopicUnsubscribed',
    (topic, f) => ({
      subscribers: removeSubscriber(topic.subscribers, f.subscriberId),
      version: topic.version + 1,
    })),
  arc('publish', 'publish', ['open'], ELSE, 'open', 'TopicPublished',
    topic => ({
      publishedCount: topic.publishedCount + 1,
      version: topic.version + 1,
    })),
  arc('throttle', 'throttle', ['open'], ELSE, 'throttled', 'TopicThrottled',
    (topic, f) => ({
      throttledReason: f.reason || 'publish rate limit exceeded',
      version: topic.version + 1,
    })),
  arc('recover', 'recover', ['throttled'], ELSE, 'open', 'TopicRecovered',
    topic => ({
      throttledReason: null,
      version: topic.version + 1,
    })),
  arc('archive', 'archive', LIVE, ELSE, 'archived', 'TopicArchived',
    (topic, f) => ({
      archiveReason: f.reason || '',
      throttledReason: null,
      version: topic.version + 1,
    })),
];

const AUTOMATON = derive(ARCS);

class Topic {
  constructor(id, fields) {
    Object.assign(this, {
      id,
      name: fields.name,
      accessMode: fields.accessMode || 'public',
      allowedActors: Array.isArray(fields.allowedActors) ? [...fields.allowedActors] : [],
      rateLimitPerMin: Number.isInteger(fields.rateLimitPerMin) && fields.rateLimitPerMin > 0 ? fields.rateLimitPerMin : 60,
      subscribers: Array.isArray(fields.subscribers) ? fields.subscribers.map(s => ({ ...s })) : [],
      publishedCount: Number.isFinite(fields.publishedCount) ? fields.publishedCount : 0,
      throttledReason: fields.throttledReason ?? null,
      archiveReason: fields.archiveReason ?? null,
      version: Number.isFinite(fields.version) ? fields.version : 1,
      state: fields.state || BIRTH.to,
    });
  }

  static fromSnapshot(snap) {
    return new Topic(snap.id, snap);
  }

  can(input) {
    return (AUTOMATON.from[input] || []).includes(this.state);
  }

  isClosed() {
    return AUTOMATON.terminal.includes(this.state);
  }

  hasSubscriber(subscriberId) {
    return this.subscribers.some(s => s.id === subscriberId);
  }

  apply(input, facts = {}) {
    const next = choose(AUTOMATON, this.state, input, this, facts);
    if (!next) throw new Error(`Topic ${this.id}: input "${input}" from state "${this.state}" is not declared`);
    const from = this.state;
    Object.assign(this, next.body(this, facts), { state: next.to });
    return { arc: next.name, event: next.event, from, to: next.to };
  }

  snapshot() {
    return {
      id: this.id,
      name: this.name,
      accessMode: this.accessMode,
      allowedActors: [...this.allowedActors],
      rateLimitPerMin: this.rateLimitPerMin,
      subscribers: this.subscribers.map(s => ({ ...s })),
      publishedCount: this.publishedCount,
      throttledReason: this.throttledReason,
      archiveReason: this.archiveReason,
      version: this.version,
      state: this.state,
    };
  }

  explain() {
    return {
      id: this.id,
      name: this.name,
      accessMode: this.accessMode,
      allowedActors: [...this.allowedActors],
      rateLimitPerMin: this.rateLimitPerMin,
      subscribersCount: this.subscribers.length,
      subscribers: this.subscribers.map(s => ({ ...s })),
      publishedCount: this.publishedCount,
      throttledReason: this.throttledReason,
      archiveReason: this.archiveReason,
      version: this.version,
      state: this.state,
    };
  }
}

module.exports = { Topic, BIRTH, LIVE, ARCS, AUTOMATON };
