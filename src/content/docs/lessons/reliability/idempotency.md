---
title: Idempotent consumers
description: Make handling a message twice have the same effect as handling it once - with unique keys, a processed-messages table in the same transaction, and version checks.
sidebar:
  order: 5
---

## What and why

With at-least-once delivery ([Delivery guarantees](../delivery-guarantees/)) every consumer will sooner or later receive the same message twice. An operation is **idempotent** when doing it twice has the same effect as doing it once. "Set the order status to shipped" is idempotent; "add 24 loyalty points" is not. An **idempotent consumer** is one whose handling of a message is idempotent as a whole, so duplicates become harmless.

There are three common ways to get there, from the simplest: let a **unique key** reject the second insert, **record the message id** in the same transaction as the work, or **compare versions** so old and repeated messages change nothing. The examples use [PGlite](https://pglite.dev/) (real Postgres in Node), because the guarantees come from the database's transactions and constraints.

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

The shop's tables:

```ts
import { PGlite } from '@electric-sql/pglite';

const db = new PGlite();
const ready = db.exec(`
  CREATE TABLE invoices (order_id text PRIMARY KEY, amount_cents integer NOT NULL);
  CREATE TABLE loyalty (customer text PRIMARY KEY, points integer NOT NULL);
  CREATE TABLE processed_messages (message_id text PRIMARY KEY, processed_at timestamptz NOT NULL);
  INSERT INTO loyalty VALUES ('luca@example.com', 0);
`);
```

## A duplicate doubles the effect

```ts
type PointsMessage = { messageId: string; customer: string; points: number };

function addPointsNaive(message: PointsMessage): Promise<unknown> {
  return db.query('UPDATE loyalty SET points = points + $1 WHERE customer = $2', [message.points, message.customer]);
}

function pointsOf(customer: string): Promise<number> {
  return db
    .query<{ points: number }>('SELECT points FROM loyalty WHERE customer = $1', [customer])
    .then((result) => result.rows[0].points);
}

const earned: PointsMessage = { messageId: 'msg-7', customer: 'luca@example.com', points: 24 };

const naive = ready
  .then(() => addPointsNaive(earned))
  .then(() => addPointsNaive(earned)) // the same message, delivered again
  .then(() => pointsOf('luca@example.com'))
  .then((points) => console.log(`points after a duplicate: ${points}`));
// points after a duplicate: 48
```

Luca earned 24 points and got 48. Each example on this page starts from the previous one's promise (`naive.then(...)`), so the statements run in the order you read them.

## Minimal example: a unique key

When the message creates something that has a natural key, let the database refuse the second copy:

```ts
function createInvoice(orderId: string, amountCents: number): Promise<string> {
  return db
    .query('INSERT INTO invoices VALUES ($1, $2) ON CONFLICT (order_id) DO NOTHING', [orderId, amountCents])
    .then((result) => (result.affectedRows === 1 ? `invoice created for ${orderId}` : `duplicate for ${orderId}, ignored`));
}

const invoiced = naive
  .then(() => createInvoice('A-1043', 2490))
  .then(console.log)
  .then(() => createInvoice('A-1043', 2490))
  .then(console.log);
// invoice created for A-1043
// duplicate for A-1043, ignored
```

There is one invoice per order, so `order_id` is the primary key and the second insert does nothing. This costs no extra table and no extra code: look for it first. It also protects against the producer-side duplicates of the last lesson, which have different message ids but the same order.

## Recording the message id, in the same transaction

Adding points has no natural key: two different messages may each give Luca 24 points. Here the consumer remembers which **message ids** it has processed, in the same transaction as the work:

```ts
function addPoints(message: PointsMessage, now: Date): Promise<string> {
  return db.transaction((tx) =>
    tx
      .query('INSERT INTO processed_messages VALUES ($1, $2) ON CONFLICT DO NOTHING', [message.messageId, now])
      .then((claimed) => {
        if (claimed.affectedRows === 0) return `${message.messageId}: duplicate, skipped`;
        return tx
          .query('UPDATE loyalty SET points = points + $1 WHERE customer = $2', [message.points, message.customer])
          .then(() => `${message.messageId}: ${message.points} points added`);
      }),
  );
}

const queue = new MessageQueue<PointsMessage>(30);
queue.send({ messageId: 'msg-8', customer: 'luca@example.com', points: 10 });

function deliver(now: number, crashBeforeAck: boolean): Promise<void> {
  const received = queue.receive(now);
  if (!received) return Promise.resolve();
  return addPoints(received.body, new Date('2026-03-02T09:00:00Z')).then((outcome) => {
    console.log(`t=${now} ${outcome}`);
    if (!crashBeforeAck) queue.ack(received.id);
  });
}

const deduplicated = invoiced
  .then(() => deliver(0, true)) // worker crashes after the commit, before the ack
  .then(() => deliver(60, false)) // the queue delivers the message again
  .then(() => pointsOf('luca@example.com'))
  .then((points) => console.log(`points: ${points}, queue depth: ${queue.depth()}`));
// t=0 msg-8: 10 points added
// t=60 msg-8: duplicate, skipped
// points: 58, queue depth: 0
```

- The insert into `processed_messages` and the update of `loyalty` commit **together** or not at all. If the worker crashed in the middle, both would roll back and the redelivery would do the work properly.
- The crash in the example happens after the commit and before the ack: the most common duplicate. The redelivered message finds its id already recorded and changes nothing.
- The message id must come from the **producer** and stay the same across retries, as the last lesson showed. The queue's own id (`m1`) would not catch a producer retry.

The table grows with every message. Delete rows older than the longest time a duplicate can still arrive (often a few days), with a scheduled job.

## Side effects outside the database

The transaction trick works when the work is in the same database as `processed_messages`. Sending an email, charging a card or calling another service are outside it, and no transaction can cover both. The options, in order of preference:

- **Pass an idempotency key to the other service.** Payment APIs such as Stripe accept an `Idempotency-Key` header and return the first result for a repeated key. Use the message id.
- **Make the effect a message of its own.** Record "email to send" in the database in the same transaction, and let a separate sender deliver it: the [transactional outbox](../outbox/).
- **Accept rare duplicates** where they are harmless: a second "your order has shipped" email is annoying, not dangerous.

## Common mistakes

- **Checking, then acting, in two steps.** `SELECT` "was it processed?" followed by the work lets two workers both see "no" and both do the work. Let a unique constraint decide, inside the transaction.
- **Recording the id outside the transaction.** If the id is saved and the work then fails (or the other way round), a crash leaves them out of step. Same transaction, always.
- **Deduplicating on the broker's message id.** It changes when the producer retries. Use an id the producer chose, or a business key.
- **Increments where a set would do.** `points = points + 24` is not idempotent; `status = 'shipped'` is. Prefer messages that state the result over messages that state the change, when you can.
- **Keeping processed ids forever.** Expire them after the duplicate window, or the table grows without limit.

## Exercise

Order status messages carry a `version` that grows with every change of the order. Write `applyStatus(orderId, status, version)` that updates the order only if the message's version is newer than the stored one, and returns what it did. Apply versions 2, 2 (a duplicate) and 1 (an old message arriving late) to order `A-1044`, which starts at version 1 with status `paid`.

<details>
<summary>Solution</summary>

```ts
function applyStatus(orderId: string, status: string, version: number): Promise<string> {
  return db
    .query('UPDATE orders SET status = $1, version = $2 WHERE id = $3 AND version < $2', [status, version, orderId])
    .then((result) => (result.affectedRows === 1 ? `v${version} applied: ${status}` : `v${version} ignored`));
}

deduplicated
  .then(() => db.exec("CREATE TABLE orders (id text PRIMARY KEY, status text NOT NULL, version integer NOT NULL); INSERT INTO orders VALUES ('A-1044', 'paid', 1);"))
  .then(() => applyStatus('A-1044', 'shipped', 2))
  .then(console.log)
  .then(() => applyStatus('A-1044', 'shipped', 2))
  .then(console.log)
  .then(() => applyStatus('A-1044', 'paid', 1))
  .then(console.log);
// v2 applied: shipped
// v2 ignored
// v1 ignored
```

One condition handles duplicates **and** stale messages, with no extra table: the update only moves the order forward. It needs the producer to number its changes, which is natural when the order service owns the order: see [Ordering and partitions](../ordering/).

</details>

## Further reading

- [Delivery guarantees](../delivery-guarantees/)
- [Transactional outbox](../outbox/)
- [Idempotent requests (Stripe API docs)](https://docs.stripe.com/api/idempotent_requests)
