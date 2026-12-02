# Changelog

## 0.1.0 (2026-12-02)

### 🚀 Features

- Add opt-in job inspection, retry, and removal endpoints. Report the latest job
  failure, worker presence and stop reasons, and pause notes in queue stats. Emit
  retry events and support an optional resume time when pausing a queue.

- Add validated Redis-backed queue and worker pause notes, including API capability reporting and configured-prefix isolation.

### 🩹 Fixes

- Improve npm metadata and document each package's imports, setup, and verification steps.

### ❤️ Thank You

- Claude
- Claude Fable 5.1
- Ryan Hefner

## 0.0.1

- Initial public release of the Queuebert NestJS queue monitoring and management module.
- Includes guard-compatible, opt-in queue controls and fail-safe cross-queue migrations.
