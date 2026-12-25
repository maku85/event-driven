---
title: Event-Driven Systems
description: Events, queues and the patterns that make them reliable - delivery guarantees, idempotency, retries, the outbox, ordering, sagas and event sourcing - in TypeScript.
---

These lessons explain how to build systems where services communicate through events and queues instead of calling each other, and how to make that reliable when processes crash, messages arrive twice and networks fail. They are written for backend developers who use (or are about to use) a message queue or a broker such as SQS, Kafka or RabbitMQ.

**Who it is for:** developers who know [TypeScript](https://maku85.github.io/typescript/) and the basics of [SQL transactions](https://maku85.github.io/sql/lessons/internals/transactions/). No broker experience needed.

**How the examples work:** queues, partitions and buses are small in-memory versions with the same rules as the real thing, so every step is visible and the output is always the same; time is a number of seconds passed in as `now`. The lessons on idempotency and the outbox use [PGlite](https://pglite.dev/) (real Postgres in Node, `npm install @electric-sql/pglite`). Run any example with `node file.ts` (Node 24). The last lesson maps everything onto Amazon SQS/SNS/EventBridge, Kafka and RabbitMQ.

| Group | Lessons |
|---|---|
| **Basics** | [Events, commands and messages](lessons/basics/events-and-commands/), [An event bus](lessons/basics/event-bus/), [Queues and workers](lessons/basics/queues-and-workers/) |
| **Reliability** | [Delivery guarantees](lessons/reliability/delivery-guarantees/), [Idempotent consumers](lessons/reliability/idempotency/), [Retries, backoff and dead-letter queues](lessons/reliability/retries-and-dlq/), [Transactional outbox](lessons/reliability/outbox/), [Ordering and partitions](lessons/reliability/ordering/) |
| **Patterns** | [Event schemas and versioning](lessons/patterns/schema-versioning/), [Sagas](lessons/patterns/sagas/), [Event sourcing and CQRS](lessons/patterns/event-sourcing/), [Brokers in practice](lessons/patterns/brokers/) |

The examples come from a small online shop (orders, payments, stock, emails), as in the other lessons of the series.

Start with [Events, commands and messages](lessons/basics/events-and-commands/).
