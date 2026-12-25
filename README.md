# Event-Driven Systems

Lessons on event-driven systems in TypeScript: events and commands, event buses, queues and workers,
delivery guarantees, idempotency, retries and dead-letter queues, the transactional outbox, ordering
and partitions, schema versioning, sagas, event sourcing, and real brokers. Part of the lessons series.

`npm install && npm run dev` to preview locally.

English lives in `src/content/docs/`, Italian in `src/content/docs/it/` with the same file names.
When you change a lesson, change both: code blocks must stay identical.

Brokers are simulated in memory and time is passed in as `now`, so the output never changes. The
reliability lessons share the same `ts setup` block (the queue from "Queues and workers"); the check
fails if the copies differ. Lessons with async code (event bus, PGlite) start each example from the
previous one's promise, so the output stays in order.
