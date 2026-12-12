// examples/seed-demo.js — zero-dependency demo seeder for a running PingBus server
const BASE_URL = (process.argv[2] || process.env.PINGBUS_URL || `http://127.0.0.1:${process.env.PORT || 4400}`).replace(/\/+$/, '');
const TOKEN = process.env.OPERATOR_TOKEN || '';

async function post(path, body) {
  const headers = { 'Content-Type': 'application/json' };
  if (TOKEN) headers.Authorization = `Bearer ${TOKEN}`;
  const res = await fetch(`${BASE_URL}${path}`, {
    method: 'POST',
    headers,
    body: JSON.stringify(body),
  });
  const data = await res.json();
  if (!data.ok) {
    throw new Error(`${path} failed (${data.code}): ${JSON.stringify(data.detail)}`);
  }
  return data.receipt;
}

const DEMO_TOPICS = [
  {
    name: 'deployments',
    accessMode: 'public',
    rateLimitPerMin: 60,
    subscribers: [
      { subscriberId: 'ops-oncall', channel: 'push://ops-oncall' },
      { subscriberId: 'slack-releases', channel: 'webhook://hooks.internal/releases' },
    ],
    messages: [
      { title: 'Release v2.4.0', body: 'Production rollout completed across us-east and eu-west.', priority: 'high' },
      { title: 'Canary verified', body: 'Error rate 0.01%, p99 latency 42 ms.', priority: 'default' },
    ],
  },
  {
    name: 'ci-alerts',
    accessMode: 'public',
    rateLimitPerMin: 120,
    subscribers: [
      { subscriberId: 'build-dashboard', channel: 'sse://build-dashboard' },
      { subscriberId: 'dev-team', channel: 'webhook://ci.internal/alerts' },
    ],
    messages: [
      { title: 'Main branch green', body: 'Pipeline #4821 passed all 312 integration tests in 3m 18s.', priority: 'low' },
    ],
  },
  {
    name: 'backups',
    accessMode: 'restricted',
    rateLimitPerMin: 30,
    allowedActors: 'backup-bot, sre-lead',
    subscribers: [
      { subscriberId: 'sre-lead', channel: 'push://sre-lead' },
    ],
    messages: [
      { title: 'Nightly snapshot OK', body: 'PostgreSQL primary snapshot archived to object storage (4.2 GB).', priority: 'default' },
    ],
  },
  {
    name: 'billing',
    accessMode: 'restricted',
    rateLimitPerMin: 20,
    allowedActors: 'finance-bot',
    subscribers: [
      { subscriberId: 'finance-webhook', channel: 'webhook://billing.internal/events' },
    ],
    messages: [
      { title: 'Invoice batch finalized', body: '1,248 recurring invoices queued for dispatch.', priority: 'high' },
    ],
  },
];

async function seed() {
  console.log(`Seeding PingBus demo data at ${BASE_URL}...`);
  for (const spec of DEMO_TOPICS) {
    const createPayload = {
      name: spec.name,
      accessMode: spec.accessMode,
      rateLimitPerMin: spec.rateLimitPerMin,
      ...(spec.allowedActors ? { allowedActors: spec.allowedActors } : {}),
    };
    const created = await post('/api/topics/create', createPayload);
    const id = created.id;

    for (const sub of spec.subscribers) {
      await post('/api/topics/subscribe', { id, ...sub });
    }
    for (const msg of spec.messages) {
      await post('/api/topics/publish', { id, ...msg });
    }
    console.log(`  + ${id} (${spec.name}, ${spec.accessMode}) — ${spec.subscribers.length} subscribers, ${spec.messages.length} messages`);
  }
  console.log('Done. Open the web UI at:', BASE_URL);
}

seed().catch(err => {
  console.error('Seed failed:', err.message);
  process.exit(1);
});
