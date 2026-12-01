# @queuebert/bullmq

Collect stats from BullMQ background jobs with `QueuebertQueue` and
`QueuebertWorker`, or extend `BaseQueueProcessor` in NestJS. Track job
duration, throughput, completions, and failures. Use lifecycle hooks to react
to job outcomes and Redis-backed pause notes to explain why work stopped.

[Read the BullMQ helpers guide.](https://www.queuebert.com/docs/node/bullmq)

## Installation

Requires Node.js 24, BullMQ 5, and NestJS 11 peer dependencies.

```sh
npm install @queuebert/bullmq @queuebert/nest @nestjs/bullmq@11 @nestjs/common@11 @nestjs/core@11 bullmq@5
```

## Exports

- `QueuebertBullMQModule`
- `QueuebertBullMQService`
- `QueuebertQueue`
- `QueuebertWorker`
- `BaseQueueProcessor`
- `DurationStatsCollector`
- `GlobalStatsCollector`
- `QueuebertProcessorAdapter`
- Queue, worker, lifecycle, dispatch, and stats types

## NestJS Module

Use `QueuebertBullMQModule` when you want to create Queuebert-wrapped queues and
workers from a service.

```ts
import { Module } from '@nestjs/common';
import { QueuebertBullMQModule } from '@queuebert/bullmq';

@Module({
  imports: [
    QueuebertBullMQModule.forRoot({
      connection: {
        host: 'localhost',
        port: 6379,
      },
      defaultQueueOptions: {
        defaultJobOptions: {
          attempts: 3,
          removeOnComplete: true,
        },
      },
      statsConfig: {
        windowMs: 60000,
        maxSamples: 1000,
      },
    }),
  ],
})
export class AppModule {}
```

Async configuration is also supported:

```ts
QueuebertBullMQModule.forRootAsync({
  imports: [ConfigModule],
  useFactory: (config: ConfigService) => ({
    connection: {
      host: config.getOrThrow('REDIS_HOST'),
      port: config.getOrThrow('REDIS_PORT'),
    },
  }),
  inject: [ConfigService],
});
```

## BaseQueueProcessor

`BaseQueueProcessor` extends Nest's `WorkerHost` and implements the
`QueuebertProcessor` interface from `@queuebert/nest`. It tracks job duration,
success/failure counts, throughput, Redis connection status, and optional cache
stats.

```ts
import { Processor } from '@nestjs/bullmq';
import { Injectable } from '@nestjs/common';
import { BaseQueueProcessor } from '@queuebert/bullmq';
import type { Job } from 'bullmq';

@Injectable()
@Processor('emails', { concurrency: 10 })
export class EmailProcessor extends BaseQueueProcessor {
  constructor(private readonly emailService: EmailService) {
    super({ queueName: 'emails' });
  }

  async processJob(job: Job<{ to: string; template: string }>) {
    await this.emailService.send(job.data);
    return true;
  }

  protected getCustomStats() {
    return {
      provider: this.emailService.providerName,
    };
  }
}
```

### Per-job hooks

`onJobFailed` fires for every failed attempt, before the error is rethrown to
BullMQ. It exists so consumers do not have to re-derive "will BullMQ retry
this?" in each processor's catch block:

```ts
@Injectable()
@Processor('emails')
export class EmailProcessor extends BaseQueueProcessor {
  protected override async onJobFailed(
    job: Job,
    error: unknown,
    ctx: JobFailureContext,
  ) {
    if (!ctx.isFinalAttempt) return;

    Sentry.captureException(error, {
      tags: { queue: 'emails', jobName: job.name },
      extra: { jobId: job.id, attempt: ctx.attempt, max: ctx.maxAttempts },
    });
  }
}
```

`ctx.isFinalAttempt` mirrors BullMQ's own retry decision and covers all three
reasons it declines a retry: the attempt ceiling is reached, the handler called
`job.discard()`, or the error is an `UnrecoverableError`. `ctx.discarded` and
`ctx.unrecoverable` report those last two individually.

One caveat: a custom `backoffStrategy` returning `-1` also stops retries, and
that cannot be known without running the strategy. If you use one, treat
`isFinalAttempt` as a lower bound.

`ctx.attempt` is 1-based and equals `attemptsMade + 1`, which is what BullMQ
compares against `opts.attempts` — `attemptsMade` has not been incremented yet
when your handler throws.

The hook is awaited, so an async reporter can flush before the job is moved to
failed. A hook that throws is logged and swallowed; the original job error is
always the one rethrown. `onJobCompleted(job, result, ctx)` is available for
symmetry.

### Lifecycle events

`QueuebertWorker` emits `job:failed` for every failed attempt and
`job:retrying` additionally when BullMQ will try the job again. Both carry
`attempt`, `maxAttempts` and `isFinalAttempt`, derived from the same logic as
`onJobFailed`, so a listener never has to repeat BullMQ's retry arithmetic:

```ts
worker.on('job:failed', ({ jobId, error, isFinalAttempt }) => {
  if (isFinalAttempt) Sentry.captureException(error, { extra: { jobId } });
});
```

Note that `job:failed` fires on every attempt, so filter on `isFinalAttempt`
rather than assuming it means the job is finished.

Register that processor with `@queuebert/nest`:

```ts
import { QueuebertModule } from '@queuebert/nest';

QueuebertModule.forRoot({
  queues: [
    {
      name: 'emails',
      processor: EmailProcessor,
    },
  ],
});
```

### Worker stop reasons

Every worker registers presence in Redis while it runs and records why it
stopped when it goes, in the style of Laravel's `WorkerStopReason`, so the
`/stats` endpoint from `@queuebert/nest` can report a live worker count per
queue and explain the last exit. Nothing needs configuring.

`BaseQueueProcessor` classifies a close from what it saw around it: a
shutdown, a lost Redis connection, exhausted recovery, a recent worker error,
or nothing it can name. Override `onWorkerStopped` to report it:

```ts
protected override onWorkerStopped(record: WorkerStopRecord) {
  if (record.reason !== WorkerStopReason.Shutdown) {
    Sentry.captureMessage(`Worker stopped: ${record.description}`);
  }
}
```

`QueuebertWorker` does the same, with `onStopped(listener)` and a `lastStop`
getter. Use `shutdown()` rather than `close()` when the process is exiting so
the stop is recorded as a shutdown; `QueuebertBullMQService` already does on
module destroy.

### Failure retention

When configuring `removeOnFail`, prefer the time-based form
(`{ age: seconds }`) over the volume-based one (`{ count: n }`) for any queue
whose failures you intend to debug later: with `count`, a burst of failures
evicts everything from before the burst, so a job id from a Sentry event or a
log can point at a job that is already gone. See "Failure retention" in the
`@queuebert/nest` README for the full reasoning and caveats.

## QueuebertBullMQService

Create Queuebert-wrapped queues and workers programmatically:

```ts
import { Injectable, OnModuleInit } from '@nestjs/common';
import { QueuebertBullMQService } from '@queuebert/bullmq';

@Injectable()
export class WorkerBootstrap implements OnModuleInit {
  constructor(private readonly queuebertBullMQ: QueuebertBullMQService) {}

  async onModuleInit() {
    const queue = this.queuebertBullMQ.createQueue<{ email: string }>('emails');

    this.queuebertBullMQ.createWorker('emails', async (job) => {
      await sendEmail(job.data.email);
    });

    await queue.add('welcome', {
      email: 'person@example.com',
    });
  }
}
```

## Direct Queue and Worker Wrappers

Use `QueuebertQueue` and `QueuebertWorker` directly outside NestJS when you want
typed dispatch results and local stats collection.

```ts
import { QueuebertQueue, QueuebertWorker } from '@queuebert/bullmq';

const queue = new QueuebertQueue<{ email: string }>('emails', {
  connection: {
    host: 'localhost',
    port: 6379,
  },
});

const worker = new QueuebertWorker(
  'emails',
  async (job) => {
    await sendEmail(job.data.email);
  },
  {
    connection: {
      host: 'localhost',
      port: 6379,
    },
  },
);

await queue.add('welcome', {
  email: 'person@example.com',
});

console.log(worker.getStats());
```

## Pause notes

```ts
await queue.pause('Deploying API v2.3'); // queue-wide
const note = await queue.getPauseInfo();
await queue.resume(); // clears the queue note

await worker.pause(false, 'Inspecting an active job'); // only this worker
await service.pauseWorker('emails', false, 'Waiting for credentials');
await worker.resume(); // clears only this worker's note
```

Notes are optional, trimmed, and limited to 200 characters. Existing boolean
`worker.pause(doNotWaitActive)` calls still work. Queue notes use the same
Redis schema as `@queuebert/nest`. Worker notes are keyed by BullMQ worker ID,
renewed every 30 seconds, expire from reporting after 90 seconds without a
heartbeat, and are removed on resume/close. Monitoring stats expose them as
`workerPauses[]`, separately from `paused` and `pause` (queue-wide state).
Pausing one worker never changes the queue-wide paused flag. Worker notes
describe a live worker pause, not a persistent instruction to pause a restarted
worker. Calls made directly on the underlying BullMQ objects bypass this note
lifecycle. Do not include secrets in operational notes.

## Import Path

Import this integration directly from `@queuebert/bullmq`.

```ts
import { BaseQueueProcessor } from '@queuebert/bullmq';
```

The old nested import shape is not part of the package contract.
