---
title: Transactional outbox
description: Save a change and the event that announces it in one database transaction, then publish from an outbox table, so a crash can never leave one without the other.
sidebar:
  order: 7
---

## What and why

Placing an order means two writes: save the order in the database, and publish `OrderPlaced` to the queue. They go to two different systems, and there is no transaction that covers both. Whatever order you do them in, a crash between the two leaves the system wrong:

- **save, then publish**: the process dies after the commit. The order exists, but no email, no invoice, no stock reservation, ever.
- **publish, then save**: the save fails (a constraint, a deadlock). The invoice service bills an order that does not exist.

This is the **dual-write problem**. The **transactional outbox** solves it by turning the second write into a row in the **same database**: the order and an "event to publish" row are saved in one transaction. A separate process, the **relay**, reads the outbox table and publishes the rows to the queue. Either both the order and its event exist, or neither does.

<details>
<summary>Setup: the queue from Queues and workers</summary>

```ts setup
// The in-memory queue built in "Queues and workers": receive hides a message for visibilityTimeout
// seconds, ack deletes it, and an unacknowledged message becomes visible again.
type Received<T> = { id: string; body: T; receiveCount: number };

class MessageQueue<T> {
  protected messages: { id: string; body: T; receiveCount: number; visibleAt: number }[] = [];
  private nextId = 1;
  private visibilityTimeout: number;

  constructor(visibilityTimeout: number) {
    this.visibilityTimeout = visibilityTimeout;
  }

  send(body: T): string {
    const id = `m${this.nextId++}`;
    this.messages.push({ id, body, receiveCount: 0, visibleAt: 0 });
    return id;
  }

  receive(now: number): Received<T> | undefined {
    const message = this.messages.find((m) => m.visibleAt <= now);
    if (!message) return undefined;
    message.visibleAt = now + this.visibilityTimeout;
    message.receiveCount += 1;
    return { id: message.id, body: message.body, receiveCount: message.receiveCount };
  }

  ack(id: string): void {
    this.messages = this.messages.filter((m) => m.id !== id);
  }

  depth(): number {
    return this.messages.length;
  }
}
```

It is the queue of [Queues and workers](../../basics/queues-and-workers/), unchanged. Time is a number of seconds passed in as `now`.

</details>

The tables, in [PGlite](https://pglite.dev/):

```ts
import { PGlite } from '@electric-sql/pglite';

type OutboxMessage = { messageId: string; type: string; payload: unknown };

const db = new PGlite();
const queue = new MessageQueue<OutboxMessage>(30);
const ready = db.exec(`
  CREATE TABLE orders (id text PRIMARY KEY, customer text NOT NULL, total_cents integer NOT NULL);
  CREATE TABLE outbox (
    id serial PRIMARY KEY,
    type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    published_at timestamptz
  );
`);
```

## Saving, then publishing, loses events

```ts
function placeOrderNaive(id: string, customer: string, totalCents: number, crash: boolean): Promise<void> {
  return db.query('INSERT INTO orders VALUES ($1, $2, $3)', [id, customer, totalCents]).then(() => {
    if (crash) return; // the process dies between the two writes
    queue.send({ messageId: `order-${id}`, type: 'OrderPlaced', payload: { id, totalCents } });
  });
}

const naive = ready
  .then(() => placeOrderNaive('A-1043', 'luca@example.com', 2490, true))
  .then(() => db.query<{ count: number }>('SELECT count(*)::int AS count FROM orders'))
  .then((result) => console.log(`orders: ${result.rows[0].count}, messages in queue: ${queue.depth()}`));
// orders: 1, messages in queue: 0
```

The order is saved and its event is lost. Nothing will ever retry it, because nothing remembers it was due. Each example on this page starts from the previous one's promise, so the statements run in the order you read them.

## Minimal example: the outbox

```ts
function placeOrder(id: string, customer: string, totalCents: number, now: Date): Promise<void> {
  return db.transaction((tx) =>
    tx
      .query('INSERT INTO orders VALUES ($1, $2, $3)', [id, customer, totalCents])
      .then(() =>
        tx.query('INSERT INTO outbox (type, payload, created_at) VALUES ($1, $2, $3)', [
          'OrderPlaced',
          { id, customer, totalCents },
          now,
        ]),
      )
      .then(() => undefined),
  );
}

const saved = naive
  .then(() => placeOrder('A-1044', 'marta@example.com', 4250, new Date('2026-03-02T09:00:00Z')))
  .then(() => placeOrder('A-1045', 'anna@example.com', 1890, new Date('2026-03-02T09:00:05Z')))
  .then(() => db.query('SELECT id, type, published_at FROM outbox ORDER BY id'))
  .then((result) => console.log(result.rows));
// [
//   { id: 1, type: 'OrderPlaced', published_at: null },
//   { id: 2, type: 'OrderPlaced', published_at: null }
// ]
```

- The order and its outbox row commit together. If the transaction fails, neither exists; if it succeeds, the event is safely stored, even if the process dies one microsecond later.
- `placeOrder` no longer talks to the queue at all. Saving an order works even while the broker is down.
- `published_at` is empty: nothing has been sent yet. That is the relay's job.

## The relay

The relay is a loop (a separate process, or a background job in the same service) that reads unpublished rows in order, sends them, and marks them as published:

```ts
type OutboxRow = { id: number; type: string; payload: unknown };

function relayOnce(now: Date, crashAfterSend = false): Promise<number> {
  return db
    .query<OutboxRow>('SELECT id, type, payload FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 100')
    .then((result) => {
      for (const row of result.rows) {
        queue.send({ messageId: `outbox-${row.id}`, type: row.type, payload: row.payload });
      }
      if (crashAfterSend) return 0; // the relay dies before marking the rows
      const ids = result.rows.map((row) => row.id);
      return db.query('UPDATE outbox SET published_at = $1 WHERE id = ANY($2)', [now, ids]).then(() => ids.length);
    });
}

const relayed = saved
  .then(() => relayOnce(new Date('2026-03-02T09:00:10Z'), true))
  .then(() => relayOnce(new Date('2026-03-02T09:00:20Z')))
  .then((count) => {
    console.log(`marked ${count} rows as published`);
    const ids: string[] = [];
    for (let message = queue.receive(0); message; message = queue.receive(0)) ids.push(message.body.messageId);
    console.log(ids);
  });
// marked 2 rows as published
// [ 'outbox-1', 'outbox-2', 'outbox-1', 'outbox-2' ]
```

- The first run sent both messages and crashed before the `UPDATE`. The second run found the rows still unpublished and sent them **again**.
- So the outbox gives **at-least-once** publishing: no event is lost, but some may be sent twice. The consumers deduplicate on `messageId`, which is the outbox row id and stays the same across resends ([Idempotent consumers](../idempotency/)). The receiving side's `processed_messages` table is sometimes called the **inbox**.
- Rows are sent in `id` order, which is commit order for one producer in most cases, so consumers see the events of one service roughly in the order they happened. Strict ordering needs more care: [Ordering and partitions](../ordering/).

## Running the relay in production

- **Several relay instances**: lock the rows each one takes, so two relays do not send the same batch: `SELECT ... FOR UPDATE SKIP LOCKED` inside a transaction. Or run a single relay and restart it if it dies.
- **Polling interval**: a relay that polls every second adds up to a second of delay. That is usually fine; Postgres `LISTEN/NOTIFY` can wake it sooner.
- **Cleanup**: delete published rows after a few days, or the table grows forever.
- **Change data capture**: instead of polling, tools such as Debezium read the database's transaction log and publish each new outbox row. No polling delay, but one more system to run.

## Common mistakes

- **Publishing inside the transaction.** Sending to the queue before the commit publishes events for transactions that may still roll back. Publish only from committed outbox rows.
- **A separate database for the outbox.** The point is one transaction. The outbox table lives in the same database as the data it describes.
- **Expecting exactly-once from the relay.** It resends after a crash. Give every message a stable id and make consumers idempotent.
- **Never deleting published rows.** The table grows, and the relay's query gets slower. Clean up on a schedule.
- **No monitoring.** A stopped relay is silent: orders are saved, events pile up. Watch the number and age of unpublished rows: the exercise.

## Exercise

Write `outboxLag(now)` that returns the number of unpublished rows and the age in seconds of the oldest one. Insert order `A-1046` at 09:01:00 without running the relay, and check the lag at 09:01:45.

<details>
<summary>Solution</summary>

```ts
function outboxLag(now: Date): Promise<{ unpublished: number; oldestSeconds: number }> {
  return db
    .query<{ unpublished: number; oldest: Date | null }>(
      'SELECT count(*)::int AS unpublished, min(created_at) AS oldest FROM outbox WHERE published_at IS NULL',
    )
    .then(({ rows: [row] }) => ({
      unpublished: row.unpublished,
      oldestSeconds: row.oldest ? (now.getTime() - row.oldest.getTime()) / 1000 : 0,
    }));
}

relayed
  .then(() => placeOrder('A-1046', 'luca@example.com', 990, new Date('2026-03-02T09:01:00Z')))
  .then(() => outboxLag(new Date('2026-03-02T09:01:45Z')))
  .then(console.log);
// { unpublished: 1, oldestSeconds: 45 }
```

Alert on the age, not only the count: a busy shop may always have a few unpublished rows, but none should be minutes old. This query is the outbox's equivalent of the queue depth from [Queues and workers](../../basics/queues-and-workers/).

</details>

## Further reading

- [Idempotent consumers](../idempotency/)
- [SQL: Transactions](https://maku85.github.io/sql/lessons/internals/transactions/)
- [Pattern: Transactional outbox (microservices.io)](https://microservices.io/patterns/data/transactional-outbox.html)
