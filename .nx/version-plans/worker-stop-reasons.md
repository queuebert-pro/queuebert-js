---
__default__: minor
---

Add opt-in job inspection, retry, and removal endpoints. Report the latest job
failure, worker presence and stop reasons, and pause notes in queue stats. Emit
retry events and support an optional resume time when pausing a queue.
