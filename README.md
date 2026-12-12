# PingBus

Lightweight, self-hosted HTTP pub-sub push notification server with a real-time web UI and **zero runtime npm dependencies**. Built on Node.js 20+.

![PingBus dashboard](docs/screenshot.png)

## Features

- **Topic-based pub-sub:** create topics, publish messages over plain HTTP, and stream updates in real time.
- **Reliable delivery:** retryable outbox queue and bounded concurrency pool handle transient subscriber failures without blocking incoming publishes.
- **Topic policies:** per-topic access, retention, and rate-control rules enforced in the domain layer.
- **Live web UI:** built-in dark-themed dashboard synchronized over Server-Sent Events (SSE) — no frontend build step or external assets.
- **Pluggable storage:** runs out of the box with an in-memory store, or persists topics and messages to PostgreSQL (`DATABASE_URL`).

## Tech Stack

- **Runtime:** Node.js 20+ (CommonJS, zero runtime dependencies)
- **HTTP & Realtime:** built-in `node:http` + Server-Sent Events (SSE)
- **Storage:** in-memory store (default) or PostgreSQL (`world/store-pg.js`)
- **Frontend:** vanilla HTML / CSS / JS (`public/index.html`, `public/mirror.js`, `public/skins.js`)
- **Testing:** built-in `node:test` + `node:assert`

## Deployment & Resource Requirements

PingBus is a single lightweight Node.js process with no native addons or heavy frameworks:

| Tier | CPU | RAM | Disk | Typical Workload |
|---|---|---|---|---|
| **Minimum (personal / homelab)** | 1 vCPU (shared) | 128–256 MB | 50 MB | Dozens of topics, scripts/CI alerts, tens of concurrent SSE clients |
| **Recommended (team / production)** | 1–2 vCPU | 512 MB | 1 GB+ | Hundreds of topics, persistent PostgreSQL storage, hundreds of subscribers |

- **OS:** Linux (Ubuntu/Debian/Alpine), macOS, or Windows with Node.js 20+.
- **Reverse proxy:** when running behind nginx or Caddy, disable proxy buffering for SSE endpoints (`proxy_buffering off;`).

## Quick Start

```bash
node main.js
# Open http://127.0.0.1:3000
```

Configure port or host via environment variables (`PORT`, `HOST`, optional `DATABASE_URL`).

## Demo Data

Start the server and seed sample notification topics and messages in one command:

```bash
npm start
# In another terminal:
npm run demo
```

See [examples/seed-demo.js](examples/seed-demo.js) for the demo template and HTTP API usage.

## Architecture

- `main.js` & `assembly.js` — composition root wiring storage, topic domain, delivery queue, and HTTP transport.
- `topics/` — core pub-sub domain (`topic.js`, `policy.js`, `vocabulary.js`, `index.js`).
- `components/` — bounded concurrency pool and retryable outbox queue.
- `frame/` — lightweight state-tree and SSE UI-mirroring layer (`process-tree.js`, `ui-mirroring.js`, `bridge.js`, `action-spec.js`).
- `transport/web-server.js` & `public/` — HTTP API, SSE stream, and zero-build web interface.
- `world/` — storage adapters (in-memory and PostgreSQL) and auth adapter.

## Tests

```bash
npm test
```

## License

AGPL-3.0-only (`LICENSE`).
