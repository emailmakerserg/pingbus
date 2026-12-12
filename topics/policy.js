// topics/policy.js — access control (ACL) and sliding-window rate limiter using injected clock.nowMs()

function checkAcl(topic, actor) {
  if (topic.accessMode === 'public') return { allowed: true };
  const rights = actor?.rights || [];
  if (rights.includes('topics.admin')) return { allowed: true };
  const actorName = actor?.name || '';
  if (actorName && topic.allowedActors.includes(actorName)) return { allowed: true };
  return {
    allowed: false,
    reason: `ACL: actor "${actorName || 'anonymous'}" is not allowed to access restricted topic ${topic.name}`,
  };
}

class SlidingWindowRateLimiter {
  constructor({ clock, windowMs = 60_000 } = {}) {
    if (!clock || typeof clock.nowMs !== 'function') {
      throw new Error('SlidingWindowRateLimiter: clock capability with nowMs() is required');
    }
    this.clock = clock;
    this.windowMs = windowMs;
    this.buckets = new Map();
  }

  _prune(topicId, nowMs) {
    const cutoff = nowMs - this.windowMs;
    const list = this.buckets.get(topicId);
    if (!list) return [];
    const fresh = list.filter(ts => ts > cutoff);
    if (fresh.length) this.buckets.set(topicId, fresh);
    else this.buckets.delete(topicId);
    return fresh;
  }

  consume(topicId, limit) {
    const nowMs = this.clock.nowMs();
    const fresh = this._prune(topicId, nowMs);
    if (fresh.length >= limit) {
      const oldest = fresh[0];
      const retryAfterMs = Math.max(1, oldest + this.windowMs - nowMs);
      return { allowed: false, count: fresh.length, limit, retryAfterMs };
    }
    fresh.push(nowMs);
    this.buckets.set(topicId, fresh);
    return { allowed: true, count: fresh.length, limit, retryAfterMs: 0 };
  }

  isRecovered(topicId, limit) {
    const nowMs = this.clock.nowMs();
    const fresh = this._prune(topicId, nowMs);
    return fresh.length < limit;
  }

  clear(topicId) {
    this.buckets.delete(topicId);
  }
}

module.exports = { checkAcl, SlidingWindowRateLimiter };
