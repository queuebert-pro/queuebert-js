# Queuebert JS

Queuebert JS provides TypeScript packages for monitoring and managing BullMQ
background jobs. Expose a queue management API from NestJS, track job and
worker statistics, or record queue metrics with OpenTelemetry.

[Get started with the Queuebert Node.js Quick Start.](https://www.queuebert.com/docs/node/quick-start)

## Packages

| Package                                          | Use it to                                                                             | Guide                                                              |
| ------------------------------------------------ | ------------------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| [`@queuebert/nest`](packages/nest/README.md)     | Expose queue stats and opt-in job controls for existing BullMQ queues in NestJS.      | [NestJS integration](https://www.queuebert.com/docs/node/nest)     |
| [`@queuebert/bullmq`](packages/bullmq/README.md) | Track job and worker activity with BullMQ wrappers and a NestJS processor base class. | [BullMQ helpers](https://www.queuebert.com/docs/node/bullmq)       |
| [`@queuebert/otel`](packages/otel/README.md)     | Record job counters, duration histograms, and queue gauges with OpenTelemetry.        | [OpenTelemetry](https://www.queuebert.com/docs/node/opentelemetry) |

Each package README lists the install command and peer dependencies for that
integration. The packages support Node.js 24.

## First integration

1. [Install `@queuebert/nest` and its peer dependencies](packages/nest/README.md#installation).
2. Register an existing BullMQ queue with `QueuebertModule` in your NestJS app.
3. Verify that `GET /admin/queue/stats` lists the queue. Apply your app's
   authentication and authorization before deploying the endpoint.
4. Add `@queuebert/bullmq` for processor and worker stats, or `@queuebert/otel`
   when you want to send queue metrics to your OpenTelemetry provider.

For request and response shapes, see the [HTTP API reference](https://www.queuebert.com/docs/node/http-api).

## Public imports

| Import path            | Main exports                                                                       |
| ---------------------- | ---------------------------------------------------------------------------------- |
| `@queuebert/nest`      | `QueuebertModule`, `QueuebertService`, `QueuebertProcessor` type                   |
| `@queuebert/bullmq`    | `BaseQueueProcessor`, `QueuebertBullMQModule`, `QueuebertQueue`, `QueuebertWorker` |
| `@queuebert/otel`      | `MetricsRegistry`, `METRIC_NAMES`, `createResourceAttributes`                      |
| `@queuebert/otel/nest` | `QueuebertOTelModule`, `QueuebertOTelService`                                      |

Match API examples to the README bundled with the installed package version.

## Development

The workspace packages live in `packages/nest`, `packages/bullmq`, and
`packages/otel`.

Use Node.js 24.18.0 (the repository includes `.nvmrc` and `.node-version`)
with pnpm 11.24.0.

Install dependencies from the workspace root:

```sh
pnpm install
```

Build packages in dependency order:

```sh
pnpm exec tsc -p packages/nest/tsconfig.lib.json
pnpm exec tsc -p packages/bullmq/tsconfig.lib.json
pnpm exec tsc -p packages/otel/tsconfig.lib.json
```

Run tests:

```sh
pnpm exec jest --config packages/nest/jest.config.cjs --runInBand --no-watchman
pnpm exec jest --config packages/bullmq/jest.config.cjs --runInBand --no-watchman
pnpm exec jest --config packages/otel/jest.config.cjs --runInBand --no-watchman
```

With a local Redis server running, exercise the real BullMQ migration path:

```sh
pnpm test:redis
```

Run lint before publishing:

```sh
pnpm exec nx run-many -t lint --all
```

Run the complete release gate with Redis available at
`QUEUEBERT_REDIS_URL` (defaults to `redis://127.0.0.1:6379`):

```sh
pnpm release:check
```

## Test packages locally with yalc

Build all three packages and publish them to the local yalc store:

```sh
pnpm yalc:publish
```

Then add them to a local consumer:

```sh
yalc add @queuebert/nest @queuebert/bullmq @queuebert/otel
```

After making library changes, rebuild and push the updated packages to every
linked consumer:

```sh
pnpm yalc:push
```

The packages are published in dependency order: `@queuebert/nest`,
`@queuebert/bullmq`, then `@queuebert/otel`.

Run the automated yalc smoke test to publish into an isolated local store and
verify both ESM and CommonJS consumers:

```sh
pnpm test:yalc
```

Check package contents before publishing:

```sh
pnpm --filter @queuebert/nest pack --dry-run
pnpm --filter @queuebert/bullmq pack --dry-run
pnpm --filter @queuebert/otel pack --dry-run
```

## Publishing Notes

Each package cleans and rebuilds its own `dist` directory during `prepack`, then
publishes only `dist`, `README.md`, `LICENSE`, `CHANGELOG.md`, and
`package.json`. Publish from a clean, reviewed commit after CI and the production
dependency audit pass.

Run Nx Release from an up-to-date `main` to apply the pending version plans.

```sh
pnpm exec nx release --dry-run --skip-publish
pnpm exec nx release --skip-publish
```

Nx creates a release commit and a matching `vX.Y.Z` tag. Push the release
commit to `main` before pushing its tag. The tag starts the npm publish workflow,
which checks all three package versions before publishing.
