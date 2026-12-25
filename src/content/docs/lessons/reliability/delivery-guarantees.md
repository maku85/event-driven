---
title: Delivery guarantees
description: At-most-once, at-least-once and the exactly-once myth - where duplicates and lost messages come from, on the consumer side and on the producer side.
sidebar:
  order: 4
---

## What and why

Every message system makes a promise about delivery, and the promise is never "each message is handled exactly once". Networks drop packets, processes crash, timeouts fire while the other side is still working. Between two machines you cannot tell "it failed" from "it worked but the answer got lost". So each system chooses which mistake it prefers:

- **at-most-once**: a message is handled once or not at all. Messages can be **lost**, never duplicated.
- **at-least-once**: a message is handled once or more. Messages are never lost, but can be **duplicated**.
- **exactly-once**: what everybody wants, and what no system delivers end to end on its own.

Knowing which guarantee you have, and where duplicates come from, decides how you write every consumer.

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

## Minimal example: the consumer decides

The same email job, the same crash, two orders of operations. The worker crashes at the worst moment: between the two steps.

```ts
type EmailJob = { orderId: string };

const sent: string[] = [];

function sendEmail(job: EmailJob): void {
  sent.push(job.orderId);
}

function runWorker(queue: MessageQueue<EmailJob>, now: number, ackFirst: boolean, crash: boolean): void {
  const received = queue.receive(now);
  if (!received) return;
  if (ackFirst) {
    queue.ack(received.id);
    if (crash) return; // the process dies here
    sendEmail(received.body);
  } else {
    sendEmail(received.body);
    if (crash) return; // the process dies here
    queue.ack(received.id);
  }
}

const atMostOnce = new MessageQueue<EmailJob>(30);
atMostOnce.send({ orderId: 'A-1043' });
runWorker(atMostOnce, 0, true, true);
runWorker(atMostOnce, 60, true, false);
console.log(sent, atMostOnce.depth()); // [] 0

sent.length = 0;
const atLeastOnce = new MessageQueue<EmailJob>(30);
atLeastOnce.send({ orderId: 'A-1043' });
runWorker(atLeastOnce, 0, false, true);
runWorker(atLeastOnce, 60, false, false);
console.log(sent, atLeastOnce.depth()); // [ 'A-1043', 'A-1043' ] 0
```

- **Ack first** (at-most-once): the message is gone before the work. After the crash nothing is left to retry, and the customer gets no email. Nobody notices.
- **Work first** (at-least-once): the message survives the crash, comes back after the visibility timeout, and the email is sent **twice**.

Most systems choose at-least-once, because a lost payment or a lost order is worse than a duplicate that code can detect. At-most-once is acceptable for data where a gap does not matter: metrics samples, live positions on a map, "user is typing" notifications.

## Duplicates also come from the producer

The consumer is not the only source of duplicates. A producer that sends a message and gets no answer (a timeout) cannot know whether the queue stored it. If it gives up, the message may be lost; if it retries, it may be stored twice:

```ts
const payments = new MessageQueue<{ orderId: string; amountCents: number }>(30);

function sendWithRetry(body: { orderId: string; amountCents: number }, firstAttemptTimesOut: boolean): void {
  payments.send(body); // the queue stores it...
  if (firstAttemptTimesOut) {
    console.log('send timed out, retrying'); // ...but the answer is lost on the way back
    payments.send(body);
  }
}

sendWithRetry({ orderId: 'A-1044', amountCents: 4250 }, true);
console.log(payments.receive(0)?.body, payments.receive(0)?.body);
// send timed out, retrying
// { orderId: 'A-1044', amountCents: 4250 } { orderId: 'A-1044', amountCents: 4250 }
```

The two messages have different ids, because the queue gave each `send` its own. The consumer cannot tell them apart by the queue's id: it needs an id chosen by the **producer**, the same in every retry, or a business key such as the order id. Some queues deduplicate on such an id for a short window (SQS FIFO queues for 5 minutes, Kafka's idempotent producer for retries of the same send), which removes this source of duplicates, but not the consumer-side one.

## The exactly-once myth

When a product says "exactly-once", read the small print. It usually means one of these:

- **Exactly-once inside one system.** Kafka can read, process and write messages within Kafka in one transaction. The moment your consumer sends an email or calls a payment API, it is outside that transaction again.
- **Deduplication for a time window.** The broker drops a second copy with the same id if it arrives within some minutes. A redelivery after a crash an hour later is not covered.
- **At-least-once plus idempotent processing.** The messages may arrive twice, but handling one twice has the same effect as handling it once. This is the only form that works end to end, and it is **your** code's job: [Idempotent consumers](../idempotency/).

So the practical rule is: configure at-least-once delivery, and make every consumer idempotent.

## Which guarantee do I have?

| Setup | Guarantee |
|---|---|
| In-memory bus, process may crash | at-most-once |
| Queue, ack before the work (or auto-ack on receive) | at-most-once |
| Queue, ack after the work | at-least-once |
| Producer retries on timeout | at-least-once on the producer side |
| At-least-once + idempotent consumer | effectively once |

Watch for **auto-ack** settings: some client libraries acknowledge messages as soon as they are received or as soon as your handler starts. That silently turns an at-least-once queue into at-most-once.

## Common mistakes

- **Believing the broker's "exactly-once".** It covers the broker, not your database, your emails or the APIs you call.
- **Auto-ack by default.** Check when your client library acknowledges. If it is on receive, a crash loses messages.
- **Deduplicating on the broker's message id.** A producer retry creates a new id. Deduplicate on an id the producer chose, or on a business key.
- **At-most-once for important data.** Losing an order or a payment silently is worse than handling it twice.
- **Treating duplicates as rare.** Deploys, crashes, timeouts and network blips all cause them. In a busy system they happen every day.

## Exercise

Make `sendEmail` safe against duplicates: remember the order ids it has already handled and skip a second email for the same order. Run the at-least-once scenario again.

<details>
<summary>Solution</summary>

```ts
const handled = new Set<string>();
const sentOnce: string[] = [];

function sendEmailOnce(job: EmailJob): void {
  if (handled.has(job.orderId)) return;
  sentOnce.push(job.orderId);
  handled.add(job.orderId);
}

const retried = new MessageQueue<EmailJob>(30);
retried.send({ orderId: 'A-1045' });
for (const now of [0, 60]) {
  const received = retried.receive(now);
  if (!received) continue;
  sendEmailOnce(received.body);
  if (now === 0) continue; // crash before ack on the first delivery
  retried.ack(received.id);
}
console.log(sentOnce); // [ 'A-1045' ]
```

The duplicate delivery still happens; its effect does not. This `Set` lives in memory, so a restart forgets it, and the email and the "handled" mark are two separate steps that a crash can split. The next lesson stores the mark in the database, in the same transaction as the work.

</details>

## Further reading

- [Queues and workers](../../basics/queues-and-workers/)
- [Idempotent consumers](../idempotency/)
- [You cannot have exactly-once delivery (Tyler Treat)](https://bravenewgeek.com/you-cannot-have-exactly-once-delivery/)
