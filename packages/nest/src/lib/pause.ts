import type { Queue } from 'bullmq';

export const MAX_PAUSE_REASON_LENGTH = 200;

export interface QueuePauseInfo {
  reason?: string;
  pausedAt?: string;
  source: 'api' | 'queue' | 'worker' | 'migration';
}

export interface WorkerPauseInfo extends QueuePauseInfo {
  workerId: string;
}

export type PauseTarget = Pick<Queue, 'client' | 'toKey'>;

/** Shared validation for direct callers as well as the HTTP endpoints. */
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
  source: QueuePauseInfo['source'],
): Promise<QueuePauseInfo> {
  const client = await target.client;
  const existing = await readQueuePause(target);
  const info: QueuePauseInfo = {
    ...(reason ? { reason } : {}),
    pausedAt: existing?.pausedAt ?? new Date().toISOString(),
    source,
  };
  await client.set(target.toKey('queuebert:pause'), JSON.stringify(info));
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
  const raw = await client.get(target.toKey('queuebert:pause'));
  if (raw) {
    try {
      const value = JSON.parse(raw) as QueuePauseInfo;
      if (
        value &&
        typeof value.pausedAt === 'string' &&
        Number.isFinite(Date.parse(value.pausedAt)) &&
        ['api', 'queue', 'worker', 'migration'].includes(value.source) &&
        (value.reason === undefined ||
          (typeof value.reason === 'string' &&
            value.reason.length <= MAX_PAUSE_REASON_LENGTH))
      )
        return {
          reason: value.reason,
          pausedAt: value.pausedAt,
          source: value.source,
        };
    } catch {
      /* Accept legacy plain-text reasons below. */
    }
  }
  const reason = await client.get(target.toKey('pause-reason'));
  return reason && reason.length <= MAX_PAUSE_REASON_LENGTH
    ? { reason, source: 'api' }
    : undefined;
}

/** Worker-local pauses never imply that the whole queue is paused. */
export async function readWorkerPauses(
  target: PauseTarget,
): Promise<WorkerPauseInfo[]> {
  const client = await target.client;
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
