import type { Queue } from 'bullmq';
import {
  clearQueuePause,
  normalizePauseReason,
  readQueuePause,
  readWorkerPauses,
  writeQueuePause,
} from './pause';
import { QueuebertService } from './queuebert.service';
import { QueuebertIntegrationRegistry } from './integration-registry';

function fixture(prefix = 'custom') {
  const values = new Map<string, string>();
  const client = {
    get: jest.fn(async (key: string) => values.get(key) ?? null),
    set: jest.fn(async (key: string, value: string) => {
      values.set(key, value);
      return 'OK';
    }),
    del: jest.fn(async (key: string) => Number(values.delete(key))),
    hgetall: jest.fn().mockResolvedValue({}),
  };
  const queue = {
    name: 'emails',
    toKey: (suffix: string) => `${prefix}:emails:${suffix}`,
    client: Promise.resolve(client),
    pause: jest.fn(),
    resume: jest.fn(),
  } as unknown as Queue;
  return { queue, values, client };
}

test('normalizes notes and rejects invalid direct input', () => {
  expect(normalizePauseReason('  Maintenance  ')).toBe('Maintenance');
  expect(normalizePauseReason('  ')).toBeUndefined();
  expect(() => normalizePauseReason(4 as unknown as string)).toThrow();
  expect(() => normalizePauseReason('x'.repeat(201))).toThrow();
});

test('stores, reads, edits, and clears metadata in the configured namespace', async () => {
  const { queue, values } = fixture();
  const first = await writeQueuePause(queue, 'Deploy', 'api');
  expect(values.get('custom:emails:pause-reason')).toBe('Deploy');
  expect(await readQueuePause(queue)).toEqual(first);
  const edited = await writeQueuePause(queue, 'Waiting for approval', 'api');
  expect(edited.pausedAt).toBe(first.pausedAt);
  expect(edited.reason).toBe('Waiting for approval');
  await writeQueuePause(queue, undefined, 'api');
  expect((await readQueuePause(queue))?.reason).toBeUndefined();
  expect(values.has('custom:emails:pause-reason')).toBe(false);
  await clearQueuePause(queue);
  expect(await readQueuePause(queue)).toBeUndefined();
});

test('reads legacy plain-text reasons without inventing a pause time', async () => {
  const { queue, values } = fixture('bull');
  values.set('bull:emails:pause-reason', 'Legacy maintenance');
  expect(await readQueuePause(queue)).toEqual({
    reason: 'Legacy maintenance',
    source: 'api',
  });
  values.set('bull:emails:queuebert:pause', '{broken');
  expect((await readQueuePause(queue))?.reason).toBe('Legacy maintenance');
});

test('returns live worker pauses separately, ignoring expired and malformed entries', async () => {
  const { queue, client } = fixture();
  const info = {
    reason: 'Inspecting a job',
    source: 'worker',
    pausedAt: new Date().toISOString(),
    expiresAt: Date.now() + 90_000,
  };
  client.hgetall.mockResolvedValue({
    a: JSON.stringify(info),
    b: JSON.stringify({ ...info, expiresAt: 0 }),
    c: '{broken',
  });
  expect(await readWorkerPauses(queue)).toEqual([
    {
      workerId: 'a',
      reason: info.reason,
      pausedAt: info.pausedAt,
      source: 'worker',
    },
  ]);
});

test('validates before pausing and advertises notes without promising auto resume', async () => {
  const service = new QueuebertService(
    { queues: [], endpoints: ['pause', 'resume'] },
    new QueuebertIntegrationRegistry(),
  );
  const { queue } = fixture();
  await expect(service.pauseQueue(queue, 'x'.repeat(201))).rejects.toThrow();
  expect(queue.pause).not.toHaveBeenCalled();
  expect(service.getCapabilities()).toMatchObject({
    canPauseWithReason: true,
    canPauseUntil: false,
  });
});
