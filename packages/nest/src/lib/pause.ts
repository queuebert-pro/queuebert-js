import type { Queue } from 'bullmq';

import {
  decodePauseNote,
  encodePauseNote,
  MAX_PAUSE_REASON_LENGTH,
} from './pause-note';
import type { QueuePauseInfo } from './types';

export interface WorkerPauseInfo extends QueuePauseInfo {
  workerId: string;
  source: 'worker';
}

export type PauseTarget = Pick<Queue, 'client' | 'toKey'>;

/** Validate a reason supplied by a direct caller. */
export function normalizePauseReason(reason?: string): string | undefined {
  if (reason !== undefined && typeof reason !== 'string')
    throw new TypeError('Pause reason must be a string.');
  const value = reason?.trim();
  if (value && value.length > MAX_PAUSE_REASON_LENGTH)
    throw new RangeError(
      `Pause reason must be at most ${MAX_PAUSE_REASON_LENGTH} characters.`,
    );
  return value || undefined;
}

export async function writeQueuePause(
  target: PauseTarget,
  reason: string | undefined,
  source: string,
  {
    until,
    preservePausedAt = true,
  }: { until?: string; preservePausedAt?: boolean } = {},
): Promise<QueuePauseInfo> {
  const client = await target.client;
  const existing = preservePausedAt ? await readQueuePause(target) : undefined;
  const info: QueuePauseInfo = {
    ...(reason ? { reason } : {}),
    pausedAt: existing?.pausedAt ?? new Date().toISOString(),
    ...(until ? { until } : {}),
    source,
  };
  await client.set(target.toKey('queuebert:pause'), encodePauseNote(info));
  // Keep the legacy plain-text reason key interoperable.
  if (reason) await client.set(target.toKey('pause-reason'), reason);
  else await client.del(target.toKey('pause-reason'));
  return info;
}

export async function clearQueuePause(target: PauseTarget): Promise<void> {
  const client = await target.client;
  await client.del(target.toKey('queuebert:pause'));
  await client.del(target.toKey('pause-reason'));
}

export async function readQueuePause(
  target: PauseTarget,
): Promise<QueuePauseInfo | undefined> {
  const client = await target.client;
  const note = decodePauseNote(
    await client.get(target.toKey('queuebert:pause')),
  );
  if (
    note?.pausedAt &&
    Number.isFinite(Date.parse(note.pausedAt)) &&
    note.source &&
    (note.reason?.length ?? 0) <= MAX_PAUSE_REASON_LENGTH
  ) {
    return note;
  }

  // Earlier versions used this key for either a plain reason or a JSON note.
  const legacy = decodePauseNote(
    await client.get(target.toKey('pause-reason')),
  );
  if (!legacy || (legacy.reason?.length ?? 0) > MAX_PAUSE_REASON_LENGTH)
    return undefined;
  return { ...legacy, source: legacy.source ?? 'api' };
}

/** Worker-local pauses never imply that the whole queue is paused. */
export async function readWorkerPauses(
  target: PauseTarget,
): Promise<WorkerPauseInfo[]> {
  const client = await target.client;
  if (typeof client?.hgetall !== 'function') return [];
  const entries = await client.hgetall(target.toKey('queuebert:worker-pauses'));
  return Object.entries(entries).flatMap(([workerId, raw]) => {
    try {
      const value = JSON.parse(raw) as WorkerPauseInfo & { expiresAt: number };
      if (
        value.expiresAt > Date.now() &&
        value.source === 'worker' &&
        typeof value.pausedAt === 'string' &&
        Number.isFinite(Date.parse(value.pausedAt)) &&
        (value.reason === undefined ||
          (typeof value.reason === 'string' &&
            value.reason.length <= MAX_PAUSE_REASON_LENGTH))
      )
        return [
          {
            workerId,
            reason: value.reason,
            pausedAt: value.pausedAt,
            source: 'worker' as const,
          },
        ];
    } catch {
      /* Ignore corrupt or stale worker leases. */
    }
    return [];
  });
}
