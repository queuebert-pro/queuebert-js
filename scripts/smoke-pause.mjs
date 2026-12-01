import 'reflect-metadata';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createRequire } from 'node:module';
import {
  createQueuebertController,
  QueuebertService,
  QueuebertIntegrationRegistry,
  QUEUEBERT_OPTIONS,
  QUEUEBERT_QUEUES,
} from '@queuebert/nest';
import {
  QueuebertQueue,
  QueuebertWorker,
} from '../packages/bullmq/dist/index.js';

// Use the same Nest peer instances as the linked package under test. pnpm can
// retain separate peer contexts (e.g. supports-color) in this workspace.
const require = createRequire(
  new URL('../packages/nest/package.json', import.meta.url),
);
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');

const url = new URL(
  process.env['QUEUEBERT_REDIS_URL'] ?? 'redis://127.0.0.1:6379',
);
if (!['redis:', 'rediss:'].includes(url.protocol))
  throw new Error('Use a Redis URL.');
const connection = {
  host: url.hostname,
  port: Number(url.port || 6379),
  ...(url.username && { username: decodeURIComponent(url.username) }),
  ...(url.password && { password: decodeURIComponent(url.password) }),
  ...(url.protocol === 'rediss:' && { tls: {} }),
};
const name = `queuebert-pause-smoke-${randomUUID()}`;
const queue = new QueuebertQueue(name, { connection, prefix: 'pause-smoke' });
const workers = [1, 2].map(
  () =>
    new QueuebertWorker(name, async () => undefined, {
      connection,
      prefix: 'pause-smoke',
    }),
);
const options = {
  queues: [{ name }],
  endpoints: ['pause', 'resume'],
  includeRedisStats: false,
};
const getQueues = () => new Map([[name, { queue: queue.queue }]]);
const service = new QueuebertService(
  options,
  new QueuebertIntegrationRegistry(),
  getQueues,
);
class SmokeModule {}
Module({
  controllers: [createQueuebertController('q')],
  providers: [
    { provide: QueuebertService, useValue: service },
    { provide: QUEUEBERT_OPTIONS, useValue: options },
    {
      provide: QUEUEBERT_QUEUES,
      useValue: getQueues,
    },
  ],
})(SmokeModule);
const app = await NestFactory.create(SmokeModule, { logger: ['error'] });

try {
  await app.listen(0, '127.0.0.1');
  const base = await app.getUrl();
  const pause = `${base}/q/${encodeURIComponent(name)}/pause`;
  const post = (path, body) =>
    fetch(path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      ...(body !== undefined && { body: JSON.stringify(body) }),
    });
  const stats = async () =>
    await (await fetch(`${base}/q/${encodeURIComponent(name)}/stats`)).json();

  const invalid = await post(pause, { reason: 'x'.repeat(201) });
  assert.equal(invalid.status, 400);
  assert.equal(await queue.isPaused(), false);
  assert.equal(
    (await post(pause, { until: '2099-01-01T00:00:00Z' })).status,
    400,
  );
  assert.equal((await post(pause, { reason: '  Deploy  ' })).status, 201);
  const paused = await stats();
  assert.equal(paused.paused, true);
  assert.equal(paused.pause.reason, 'Deploy');
  assert.equal(paused.pause.source, 'api');
  assert.ok(paused.pause.pausedAt);
  await post(pause, { reason: 'Health checks' });
  assert.equal((await stats()).pause.pausedAt, paused.pause.pausedAt);
  await post(`${base}/q/${encodeURIComponent(name)}/resume`);
  assert.equal((await stats()).pause, undefined);
  assert.equal(
    await (await queue.queue.client).get(queue.queue.toKey('pause-reason')),
    null,
  );

  await queue.pause('Wrapper maintenance');
  assert.equal((await stats()).pause.reason, 'Wrapper maintenance');
  await queue.resume();
  await workers[0].pause(false, 'Inspecting a job');
  await workers[1].pause(false, 'Waiting for credentials');
  const workerStats = await stats();
  assert.equal(workerStats.paused, false);
  assert.equal(workerStats.pause, undefined);
  assert.equal(workerStats.workerPauses.length, 2);
  assert.equal(workerStats.workers.count, 2);
  assert.deepEqual(
    new Set(workerStats.workerPauses.map((entry) => entry.reason)),
    new Set(['Inspecting a job', 'Waiting for credentials']),
  );
  await workers[0].resume();
  assert.equal((await stats()).workerPauses.length, 1);
  await workers[1].close();
  const afterClose = await stats();
  assert.equal(afterClose.workerPauses, undefined);
  assert.equal(afterClose.workers.count, 1);
  assert.equal(afterClose.workers.lastStop.reason, 'closed');

  const all = await (await fetch(`${base}/q/stats`)).json();
  assert.equal(all.capabilities.canPauseWithReason, true);
  assert.equal(all.capabilities.canPauseUntil, true);
  const until = new Date(Date.now() + 60_000).toISOString();
  assert.equal((await post(pause, { reason: 'Deploy', until })).status, 201);
  assert.equal((await stats()).pause.until, until);
  assert.deepEqual(await service.resumeExpiredPauses(Date.parse(until)), [
    name,
  ]);
  assert.equal(await queue.isPaused(), false);
  assert.equal((await stats()).pause, undefined);

  assert.equal((await post(`${base}/q/pause`)).status, 201);
  assert.equal((await stats()).paused, true);
  assert.equal((await stats()).pause.reason, undefined);
  await post(`${base}/q/resume`);
  process.stdout.write('Redis and HTTP pause-note smoke test passed\n');
} finally {
  await app.close();
  await Promise.allSettled(workers.map((worker) => worker.close(true)));
  const client = await queue.queue.client;
  await client.del(
    queue.queue.toKey('queuebert:pause'),
    queue.queue.toKey('pause-reason'),
    queue.queue.toKey('queuebert:worker-pauses'),
    queue.queue.toKey('qb:workers'),
    queue.queue.toKey('qb:last-stop'),
  );
  await queue.queue.obliterate({ force: true });
  await queue.close();
}
