# @queuebert/otel

Record OpenTelemetry metrics for BullMQ background jobs using your
application's `Meter`. Collect job completion and failure counters,
duration histograms, and observable queue gauges. Use the standalone
metrics registry or the NestJS module at `@queuebert/otel/nest`.

Your application configures the OpenTelemetry SDK, exporter, and metric
collection.

[Read the OpenTelemetry guide.](https://www.queuebert.com/docs/node/opentelemetry)

## Installation

Requires Node.js 24 and OpenTelemetry API 1.9 or later in the 1.x series.

```sh
npm install @queuebert/otel '@opentelemetry/api@^1.9.0'
```

Install the Nest peers when using the Nest integration:

```sh
npm install @queuebert/otel @queuebert/nest @nestjs/bullmq@11 @nestjs/common@11 @nestjs/core@11 bullmq@5 '@opentelemetry/api@^1.9.0'
```

Start your OpenTelemetry SDK before loading application code and pass a
`Meter` to `MetricsRegistry` to record metrics through your provider. A registry
created without a meter provides in-process snapshots. The NestJS module
uses the global OpenTelemetry API by default.

## Framework-agnostic usage

```ts
import { metrics } from '@opentelemetry/api';
import { createResourceAttributes, MetricsRegistry } from '@queuebert/otel';

const registry = new MetricsRegistry(
  {
    durationBuckets: [10, 50, 100, 500, 1000, 5000],
    perJobNameMetrics: true,
    maxJobNames: 100,
  },
  metrics.getMeter('email-worker.queuebert', '1.0.0'),
  createResourceAttributes({
    serviceName: 'email-worker',
    deploymentEnvironment: 'production',
  }),
);

registry.recordJobCompleted('emails', 'welcome', 82);
registry.recordJobFailed('emails', 'digest', 410);
registry.updateQueueCounts('emails', {
  waiting: 12,
  active: 2,
  completed: 240,
  failed: 4,
  delayed: 1,
});

const snapshot = registry.getSnapshot();
console.log(snapshot.queues['emails']?.duration.count); // 2 recorded durations
registry.destroy();
```

Use `registry.transformToQueuebertStats('emails')` to convert the metrics to
Queuebert processor stats. In a long-running process, call `registry.destroy()`
during shutdown to unregister observable callbacks.

## NestJS module

```ts
import { Module } from '@nestjs/common';
import { QueuebertOTelModule } from '@queuebert/otel/nest';

@Module({
  imports: [
    QueuebertOTelModule.forRoot({
      instrumentationName: 'email-worker.queuebert',
      instrumentationVersion: '1.0.0',
      resource: {
        serviceName: 'email-worker',
        deploymentEnvironment: 'production',
      },
    }),
  ],
})
export class AppModule {}
```

`QueuebertOTelService` exposes `recordJobCompleted`, `recordJobFailed`,
`updateQueueCounts`, Queuebert-shaped snapshots, and the configured `Meter` and
`Tracer`. The same instances are injectable with `QUEUEBERT_OTEL_METER` and
`QUEUEBERT_OTEL_TRACER`.

Async module configuration is supported through
`QueuebertOTelModule.forRootAsync()`.

## Metrics

The stable metric names are exported as `METRIC_NAMES`:

- `queuebert.job.completed`
- `queuebert.job.failed`
- `queuebert.job.duration`
- `queuebert.job.waiting`
- `queuebert.job.active`
- `queuebert.job.delayed`
- `queuebert.queue.throughput`

Job-name cardinality is bounded by `maxJobNames`; overflow names are aggregated
under `__other__`. Failure and success rates are fractions from `0` to `1`.
