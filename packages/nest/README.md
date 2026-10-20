# @queuebert/nest

NestJS module for exposing Queuebert-compatible queue monitoring and queue
management APIs for BullMQ queues.

Use this package when your NestJS app already owns BullMQ queues and you want a
Queuebert client to read stats, inspect queue health, pause/resume queues, clean
old jobs, drain waiting jobs, or run queue/cache migrations.

## Pause notes

When pause/resume endpoints are enabled, stats advertise
`capabilities.canPauseWithReason: true`. Both `POST /pause` and
`POST /:queueName/pause` accept an optional JSON body:

```json
{ "reason": "Deploying API v2.3; waiting for health checks" }
```

Reasons are trimmed and limited to 200 JavaScript string characters. A bare
POST still works. Reposting a pause updates (or, with no reason, clears) the
note without resuming the queue. Stats include `pause: { reason?, pausedAt,
source }` only while the queue is paused. Resume removes both metadata and the
legacy plain-text reason. Keys use the BullMQ queue's configured prefix and
Redis connection, rather than assuming `bull:`. Existing plain-text reasons
are readable, but have no invented timestamp.

Direct callers can use `queuebertService.pauseQueue(queue, reason)` or
`pauseQueues(queuesWithKeys, reason)`. These methods validate before pausing.
Notes describe operational state; do not put secrets or personal data in them.
Automatic resume is not implemented: `canPauseUntil` is false and a request
containing `until` is rejected instead of silently ignored.

## Installation

```sh
pnpm add @queuebert/nest @nestjs/bullmq @nestjs/common @nestjs/core bullmq
```

Your NestJS application should already install and initialize Nest's standard
`reflect-metadata` and `rxjs` runtime dependencies.

Add `ioredis` when you use explicit Redis connection objects or multi-Redis
migration configuration:

```sh
pnpm add ioredis
```

## Basic Usage

```ts
import { BullModule } from '@nestjs/bullmq';
import { Module } from '@nestjs/common';
import { QueuebertModule } from '@queuebert/nest';

import { EmailProcessor } from './email.processor';

@Module({
  imports: [
    BullModule.forRoot({
      connection: {
        host: 'localhost',
        port: 6379,
      },
    }),
    BullModule.registerQueue({
      name: 'emails',
    }),
    QueuebertModule.forRoot({
      path: 'admin/queue',
      queues: [
        {
          name: 'emails',
          processor: EmailProcessor,
        },
      ],
    }),
  ],
  providers: [EmailProcessor],
})
export class AppModule {}
```

The default API path above exposes endpoints under `/admin/queue`.

## Processor Stats

Processors can expose Queuebert metrics by implementing `QueuebertProcessor`.
The `@queuebert/bullmq` package includes `BaseQueueProcessor`, which implements
this interface for common NestJS BullMQ processors.

```ts
import type {
  QueuebertProcessor,
  QueuebertProcessorStats,
} from '@queuebert/nest';

export class EmailProcessor implements QueuebertProcessor {
  getProcessorStats(): QueuebertProcessorStats {
    return {
      duration: {
        avgMs: 120,
        minMs: 30,
        maxMs: 500,
        p50Ms: 100,
        p95Ms: 280,
        p99Ms: 450,
        recentAvgMs: 110,
        sampleCount: 42,
      },
      jobs: {
        processed: 1000,
        completed: 990,
        failed: 10,
        failureRate: 0.01,
        successRate: 0.99,
        lastJobTime: new Date().toISOString(),
      },
      throughput: {
        jobsPerMinute: 24,
        windowStartTime: new Date(Date.now() - 60000).toISOString(),
        jobsInWindow: 24,
      },
    };
  }
}
```

## Endpoint Controls

`stats` is always enabled. By default, only read-only `metrics` is enabled.
Queue mutation endpoints must be opted in with the `endpoints` option:

```ts
QueuebertModule.forRoot({
  queues: [{ name: 'emails', processor: EmailProcessor }],
  endpoints: ['metrics', 'pause', 'resume'],
});
```

Supported optional endpoints are:

- `metrics`
- `pause`
- `resume`
- `clean`
- `drain`
- `migrations`

## Auth

Queuebert does not authenticate requests for you. Never expose these routes to
an untrusted network without application-level authentication and
authorization. This is especially important for `pause`, `resume`, `clean`,
`drain`, and `migrations`, which can change or delete production queue data.

Apply Nest guards or class decorators to every generated Queuebert endpoint:

```ts
QueuebertModule.forRoot({
  queues: [{ name: 'emails', processor: EmailProcessor }],
  auth: {
    guards: [AdminGuard],
    decorators: [Roles('admin')],
  },
});
```

For async registration, route metadata must be supplied outside the async
factory because NestJS controller paths are resolved before dependency injection:

```ts
QueuebertModule.forRootAsync({
  path: 'admin/queue',
  auth: {
    guards: [AdminGuard],
  },
  imports: [ConfigModule],
  useFactory: (config: ConfigService) => ({
    queues: buildQueueConfig(config),
    endpoints: ['metrics'],
  }),
  inject: [ConfigService],
});
```

## Multi-Redis and Migrations

Register multiple Redis instances when you need to monitor or migrate queues
across Redis deployments.

```ts
import { Queue } from 'bullmq';

const oldEmailQueue = new Queue('emails', {
  connection: {
    host: 'old-redis.internal',
    port: 6379,
  },
});

QueuebertModule.forRoot({
  redis: [
    { id: 'current', label: 'Current Redis' },
    {
      id: 'old',
      label: 'Old Redis',
      connection: {
        host: 'old-redis.internal',
        port: 6379,
      },
    },
  ],
  queues: [
    {
      name: 'emails',
      processor: EmailProcessor,
      redis: 'current',
    },
    {
      name: 'emails',
      queue: oldEmailQueue,
      statsKey: 'emails-old',
      redis: 'old',
    },
  ],
  auth: {
    guards: [AdminGuard],
  },
  endpoints: ['metrics', 'migrations'],
});
```

Queue migration endpoints can preview, start, pause, resume, cancel, and inspect
migrations for waiting, delayed, and failed jobs. Waiting and delayed are the
safe defaults. Failed jobs are opt-in and become new waiting jobs at the target;
BullMQ does not provide a supported way to recreate their failed state.

Migrations take a distributed source-queue lease, pause both queues, reject
active source jobs, preserve job IDs/options/timestamps, and restore each
queue's prior pause state after a clean exit. Flow and repeatable jobs are
rejected. A process crash intentionally leaves the queues paused rather than
risk concurrent processing; after inspecting both Redis instances, an operator
must resume queues explicitly. Background progress is process-local and is
available for one hour, so use a single long-lived Queuebert instance for a
migration and use conservative limits and batches.

Migration preview sample jobs redact raw BullMQ job payloads by default because
job data often contains PII, tokens, or other application-specific secrets.
Opt in only when the consuming client needs to display payloads:

```ts
QueuebertModule.forRoot({
  queues: [{ name: 'emails', processor: EmailProcessor }],
  includeJobDataInMigrationPreview: true,
});
```

## Cache Management

Processors can expose managed caches with `getCacheConfigs()`. Queuebert uses
those configs to report cache stats and to support cache migration workflows.

```ts
import type { QueuebertCacheConfig } from '@queuebert/nest';

export class EmailProcessor {
  getCacheConfigs(): QueuebertCacheConfig[] {
    return [
      {
        id: 'domains',
        label: 'Domain Cache',
        keyPrefix: 'cache:emails:domains',
        cache: this.domainCache,
      },
    ];
  }
}
```

## Integration Packages

The BullMQ and OpenTelemetry integrations are separate packages:

```ts
import { BaseQueueProcessor, QueuebertBullMQModule } from '@queuebert/bullmq';
import { QueuebertOTelModule } from '@queuebert/otel/nest';
```

There are no `@queuebert/nest/bullmq` or `@queuebert/nest/otel` subpackages.
Use the standalone package imports above.
