// assembly.js — composition root wiring domain, state projection, bridges, and HTTP/SSE transport
const path = require('node:path');
const { ProcessTree } = require('./frame/process-tree');
const { UiMirroring } = require('./frame/ui-mirroring');
const { loggerBridge, retentionBridge } = require('./frame/bridge');
const { routesFrom } = require('./frame/action-spec');
const { WebServer } = require('./transport/web-server');

const { Topics } = require('./topics');
const TOPICS = require('./topics/vocabulary');

const ALL_RIGHTS = Object.freeze(['topics.read', 'topics.write', 'topics.admin']);

const DECLARATION = Object.freeze({
  port: 4400,
  host: '127.0.0.1',
  publicDir: path.join(__dirname, 'public'),
  actor: { name: 'operator', rights: ALL_RIGHTS },
  keep: 50,
  concurrency: 2,
  cooldownMs: 0,
  rateWindowMs: 60_000,
});

function assemble(world, declaration = DECLARATION) {
  const { clock, store = null, log = null, resolveActor = null, deliver = null } = world;
  const cfg = { ...DECLARATION, ...declaration };

  const tree = new ProcessTree({ now: clock.iso });
  tree.declareStatuses({ up: 'idle', down: 'completed' });
  tree.declareStatuses(TOPICS.STATUSES, TOPICS.NAMESPACE);

  const mirroring = new UiMirroring(tree);
  const topicsMirror = new UiMirroring(tree, { namespace: TOPICS.NAMESPACE });

  const bridges = [
    ...(log ? [loggerBridge(tree, log)] : []),
    retentionBridge(tree, { nodeType: TOPICS.NODE_TYPES.TOPIC, namespace: TOPICS.NAMESPACE, keep: cfg.keep }),
  ];

  const topics = new Topics({
    clock,
    store,
    deliver,
    concurrency: cfg.concurrency,
    cooldownMs: cfg.cooldownMs,
    rateWindowMs: cfg.rateWindowMs,
  });
  const allActions = [...topics.actions()];
  const actionsByName = Object.fromEntries(allActions.map(spec => [spec.name, spec]));

  const webServer = new WebServer({
    port: cfg.port,
    host: cfg.host,
    publicDir: cfg.publicDir,
    actor: cfg.actor,
    resolveActor,
    streams: {
      'ui-mirroring': mirroring,
      'mirror-topics': topicsMirror,
    },
    routes: routesFrom(allActions),
  });

  return {
    tree, mirroring, topicsMirror, bridges,
    topics, store,
    actions: actionsByName,
    allActions,
    webServer,
  };
}

function boot(system) {
  system.mirroring.attach();
  system.topicsMirror.attach();
  system.bridges.forEach(bridge => bridge.attach());

  const app = system.tree.root({ nodeType: 'App', kind: 'entity', title: 'PingBus' });
  app.syncState({ state: 'up' });

  const topicsScope = system.tree.scope(TOPICS.NAMESPACE).root({
    nodeType: TOPICS.NODE_TYPES.SCOPE,
    kind: 'entity',
    title: 'Topics',
  });
  topicsScope.syncState({ state: 'accepting' });
  system.topics.open({ parentNode: topicsScope });

  return { ...system, app, scopes: { topicsScope } };
}

async function serve(system) {
  if (system.store?.init) await system.store.init();
  if (system.topics?.restore) await system.topics.restore();
  await system.webServer.start();
  return system;
}

async function shutdown(system) {
  const closing = Promise.all([system.topics.close()]);
  await system.webServer.stop();
  await closing;
  system.scopes.topicsScope.syncState({ state: 'closed' });
  system.app.syncState({ state: 'down' });
  [...system.bridges].reverse().forEach(bridge => bridge.detach());
  system.topicsMirror.detach();
  system.mirroring.detach();
  if (system.store?.close) await system.store.close();
}

module.exports = { DECLARATION, ALL_RIGHTS, assemble, boot, serve, shutdown };
