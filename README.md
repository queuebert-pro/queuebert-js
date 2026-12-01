# Queuebert JS

Queuebert JS is the TypeScript package workspace for exposing BullMQ queue
operations, queue statistics, migration controls, and OpenTelemetry helpers to
Queuebert clients.

[Get started with the Queuebert Node.js Quick Start.](https://www.queuebert.com/docs/node/quick-start)

## Packages

| Package             | Purpose                                                                                                |
| ------------------- | ------------------------------------------------------------------------------------------------------ |
| `@queuebert/nest`   | NestJS module that exposes Queuebert queue APIs for existing BullMQ queues.                            |
| `@queuebert/bullmq` | BullMQ queue, worker, processor, and stats helpers for applications that want Queuebert-aware workers. |
| `@queuebert/otel`   | Framework-agnostic OpenTelemetry helpers plus the `@queuebert/otel/nest` NestJS module.                |

The packages are intentionally separate npm packages. Install only the pieces
your service needs.

```sh
pnpm add @queuebert/nest
pnpm add @queuebert/bullmq
pnpm add @queuebert/otel
```

## Package Layout

```txt
packages/
  nest/      # @queuebert/nest
  bullmq/    # @queuebert/bullmq
  otel/      # @queuebert/otel and @queuebert/otel/nest
```

`@queuebert/nest` no longer contains nested integration subpackages. Use the
top-level integration packages directly:

```ts
import { QueuebertModule } from '@queuebert/nest';
import { BaseQueueProcessor, QueuebertBullMQModule } from '@queuebert/bullmq';
import { QueuebertOTelModule } from '@queuebert/otel/nest';
```

## Development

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
