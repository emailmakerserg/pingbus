// topics/vocabulary.js — domain vocabulary for the Topics module
const NAMESPACE = 'topics';

const NODE_TYPES = Object.freeze({
  SCOPE: 'TopicsScope',
  ROOT: 'Topics',
  TOPIC: 'Topic',
});

const STATUSES = Object.freeze({
  accepting: 'idle',
  closed: 'completed',
  open: 'idle',
  throttled: 'running',
  archived: 'completed',
});

const ACCESS_MODES = Object.freeze(['public', 'restricted']);
const PRIORITIES = Object.freeze(['min', 'low', 'default', 'high', 'urgent']);

module.exports = { NAMESPACE, NODE_TYPES, STATUSES, ACCESS_MODES, PRIORITIES };
