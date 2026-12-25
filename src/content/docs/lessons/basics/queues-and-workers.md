---
title: Queues and workers
description: How a message queue stores work outside the process, how competing workers share it, and how acknowledgements and the visibility timeout bring back messages from crashed workers.
sidebar:
  order: 3
---

## What and why

The in-memory bus of [An event bus](../event-bus/) loses its events on a crash, cannot retry, and works in one process only. A **message queue** fixes all three: it is a separate, durable store of messages. Producers add messages; **workers** (consumers) take them one at a time, do the work, and only then tell the queue to delete the message. If a worker dies halfway, the message is still in the queue and another worker gets it.

Amazon SQS, RabbitMQ, Google Pub/Sub, Azure Service Bus and the job queues built on Redis or Postgres all work on this idea. This lesson builds a small queue in memory with the same rules, so you can watch every step. Time is a number of seconds passed in as `now`, so the output is the same at every run.

## Minimal example

```ts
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

type EmailJob = { orderId: string; to: string };

const emails = new MessageQueue<EmailJob>(30);
emails.send({ orderId: 'A-1043', to: 'luca@example.com' });
emails.send({ orderId: 'A-1044', to: 'marta@example.com' });

const job = emails.receive(0);
if (job) {
  console.log(`sending confirmation for ${job.body.orderId} to ${job.body.to}`);
  emails.ack(job.id);
}
console.log(emails.depth()); // 1
```

- `send` stores the message. In a real queue it is now on disk, replicated, and survives a crash of the producer or of the queue servers.
- `receive` does **not** delete the message: it hides it for `visibilityTimeout` seconds and returns it.
- `ack` (acknowledge, "delete" in SQS) is the worker saying "done". Only then does the message leave the queue.

## Competing consumers

Several workers can read the same queue. Each message goes to **one** of them, so adding workers adds throughput:

```ts
function work(worker: string, now: number): void {
  const received = emails.receive(now);
  if (!received) {
    console.log(`${worker}: queue empty`);
    return;
  }
  console.log(`${worker}: email for ${received.body.orderId}`);
  emails.ack(received.id);
}

emails.send({ orderId: 'A-1045', to: 'anna@example.com' });
emails.send({ orderId: 'A-1046', to: 'luca@example.com' });

work('worker-1', 1);
work('worker-2', 1);
work('worker-1', 2);
work('worker-2', 2);
// worker-1: email for A-1044
// worker-2: email for A-1045
// worker-1: email for A-1046
// worker-2: queue empty
```

This is the **competing consumers** pattern: the workers do not coordinate, the queue hands out the messages. It is different from the bus, where **every** listener got **every** event. Both models exist in brokers: a queue gives each message to one consumer; a topic (or "fan-out") gives a copy to every subscriber, and each subscriber usually has its own queue behind it ([Brokers in practice](../../patterns/brokers/)).

## When a worker crashes: the visibility timeout

Why hide the message instead of deleting it on `receive`? Because the worker may die before finishing. Watch a worker that takes a message and never acknowledges it:

```ts
const invoices = new MessageQueue<{ orderId: string }>(30);
invoices.send({ orderId: 'A-1043' });

const taken = invoices.receive(100);
console.log(`worker-1 took ${taken?.id} and crashed`); // worker-1 took m1 and crashed

console.log(invoices.receive(110)); // undefined
const again = invoices.receive(131);
console.log(again);
// { id: 'm1', body: { orderId: 'A-1043' }, receiveCount: 2 }
```

- At second 110 the message is still hidden: the queue assumes worker-1 is working on it.
- At second 131 the 30-second timeout has passed without an `ack`, so the message is visible again and another worker gets it. `receiveCount: 2` says it is a second delivery.

Choose the timeout longer than the slowest normal job. Too short, and a slow but healthy worker sees its message handed to a second worker while it is still working: the job runs twice. Too long, and a crashed worker's messages wait a long time before someone else picks them up.

## Ack after the work, never before

The order of "do the work" and "ack" decides what a crash costs:

- **Ack, then work**: a crash after the ack loses the message. The invoice is never created, and nobody knows.
- **Work, then ack**: a crash after the work but before the ack means the message comes back and the work runs **again**. The invoice may be created twice.

Losing work silently is almost always worse, so workers ack **after** the work, and are written so that running a message twice does no harm. That trade-off is the subject of [Delivery guarantees](../../reliability/delivery-guarantees/) and [Idempotent consumers](../../reliability/idempotency/).

## Queues absorb bursts

A queue also decouples **speed**. When a newsletter brings 2,000 orders in a minute, the producer adds 2,000 messages in a few milliseconds, and the workers take them at the rate they can handle. The queue depth grows and then drains. Watch `depth()` (in SQS, `ApproximateNumberOfMessagesVisible`) and the age of the oldest message: if they keep growing, add workers; if they are always near zero, you may have too many.

## Common mistakes

- **Deleting on receive.** A crash loses the message. Receive, work, then ack.
- **A visibility timeout shorter than the job.** Healthy workers get their messages stolen, and jobs run twice. Measure the slowest normal job and add margin.
- **Assuming each message is processed once.** With ack-after-work, redeliveries are normal: crashes, timeouts and network errors all cause them. Design for it.
- **Assuming order.** With several workers, message 2 can finish before message 1. Most queues do not even promise to hand them out in order: see [Ordering and partitions](../../reliability/ordering/).
- **Huge messages.** Queues limit message size (256 KB in SQS). Put large data in storage and send a reference.

## Exercise

Long jobs need more time than the visibility timeout. Add an `extendVisibility(id, now, seconds)` method (in SQS: `ChangeMessageVisibility`) that hides the message for `seconds` more from `now`. Show that a worker which extends at second 25 keeps its message at second 40.

<details>
<summary>Solution</summary>

```ts
class ExtendableQueue<T> extends MessageQueue<T> {
  extendVisibility(id: string, now: number, seconds: number): void {
    const message = this.messages.find((m) => m.id === id);
    if (message) message.visibleAt = now + seconds;
  }
}

const reports = new ExtendableQueue<{ month: string }>(30);
reports.send({ month: '2026-02' });
const report = reports.receive(0);
if (report) reports.extendVisibility(report.id, 25, 60);
console.log(reports.receive(40)); // undefined
console.log(reports.receive(86)?.receiveCount); // 2
```

The worker keeps the message as long as it keeps extending, for example every 20 seconds while the job runs; if it crashes, the extension runs out and the message comes back. Real queues cap the total (12 hours in SQS), so a stuck worker cannot hold a message forever.

</details>

## Further reading

- [An event bus](../event-bus/)
- [Delivery guarantees](../../reliability/delivery-guarantees/)
- [Amazon SQS visibility timeout (AWS docs)](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html)
