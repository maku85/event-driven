---
title: Retries, backoff and dead-letter queues
description: Retry transient failures with exponential backoff and jitter, stop poison messages with a dead-letter queue, and send permanent errors there at once.
sidebar:
  order: 6
---

## What and why

Consumers fail. Some failures are **transient**: the tax service is restarting, the database had a deadlock, a network call timed out. Trying again a little later usually works. Others are **permanent**: the message has a negative amount, refers to a customer that does not exist, or hits a bug in the consumer. Trying again gives the same error forever.

A queue retries for free: a message that is not acknowledged comes back after the visibility timeout ([Queues and workers](../../basics/queues-and-workers/)). That handles transient failures, but a permanent one turns into a **poison message**, retried endlessly, wasting workers and filling the logs. The answers are a retry limit with a **dead-letter queue** (DLQ) for messages that exceed it, and **backoff** so retries do not hammer a service that is already struggling.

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

## Minimal example: a retry limit and a dead-letter queue

The queue counts deliveries in `receiveCount`. When a message has been received `maxReceives` times without an ack, the next `receive` moves it to the dead-letter queue instead of delivering it again (Amazon SQS calls this a redrive policy with `maxReceiveCount`):

```ts
type Charge = { orderId: string; amountCents?: number };

class RetryingQueue<T> extends MessageQueue<T> {
  readonly deadLetters: T[] = [];
  private maxReceives: number;

  constructor(visibilityTimeout: number, maxReceives: number) {
    super(visibilityTimeout);
    this.maxReceives = maxReceives;
  }

  override receive(now: number): Received<T> | undefined {
    for (;;) {
      const next = this.messages.find((m) => m.visibleAt <= now);
      if (!next || next.receiveCount < this.maxReceives) return super.receive(now);
      this.deadLetter(next.id);
      console.log(`${next.id} moved to the dead-letter queue after ${next.receiveCount} attempts`);
    }
  }

  deadLetter(id: string): void {
    const message = this.messages.find((m) => m.id === id);
    if (!message) return;
    this.deadLetters.push(message.body);
    this.ack(id);
  }

  retryLater(id: string, now: number, delaySeconds: number): void {
    const message = this.messages.find((m) => m.id === id);
    if (message) message.visibleAt = now + delaySeconds;
  }
}

function charge(body: Charge): void {
  if (body.amountCents === undefined) throw new Error(`no amount in ${body.orderId}`);
  console.log(`charged ${body.orderId}: ${body.amountCents}`);
}

const charges = new RetryingQueue<Charge>(30, 3);
charges.send({ orderId: 'A-1043', amountCents: 2490 });
charges.send({ orderId: 'A-1044' }); // a bug in the producer: no amount
charges.send({ orderId: 'A-1045', amountCents: 1890 });

for (const now of [0, 30, 60, 90]) {
  for (let received = charges.receive(now); received; received = charges.receive(now)) {
    try {
      charge(received.body);
      charges.ack(received.id);
    } catch (error) {
      console.log(`t=${now} attempt ${received.receiveCount} failed: ${(error as Error).message}`);
    }
  }
}
console.log(charges.depth(), charges.deadLetters);
// charged A-1043: 2490
// t=0 attempt 1 failed: no amount in A-1044
// charged A-1045: 1890
// t=30 attempt 2 failed: no amount in A-1044
// t=60 attempt 3 failed: no amount in A-1044
// m2 moved to the dead-letter queue after 3 attempts
// 0 [ { orderId: 'A-1044' } ]
```

- The two good charges go through at once; the broken one does not block them.
- After three failed attempts the broken message leaves the main queue and waits in the DLQ, where nothing processes it automatically.
- Without the limit, `A-1044` would come back every 30 seconds, forever.

A DLQ is only useful if someone looks at it. Alert when it is not empty, look at the messages, fix the cause (here: the producer), and then send them back to the main queue: the exercise does that.

## Backoff: wait longer after each failure

Retrying every 30 seconds is fine for a poison message, but for a transient failure the timing matters. If the tax service is overloaded and every consumer retries immediately, the retries keep it overloaded. **Exponential backoff** doubles the wait after each failure, up to a maximum:

```ts
function backoff(attempt: number, random: () => number, baseSeconds = 1, capSeconds = 60): number {
  return Math.round(random() * Math.min(capSeconds, baseSeconds * 2 ** attempt) * 100) / 100;
}

const noJitter = () => 1;
console.log([1, 2, 3, 4, 5, 6, 7].map((attempt) => backoff(attempt, noJitter)));
// [
//    2,  4,  8, 16,
//   32, 60, 60
// ]

const clientRandoms = [0.21, 0.67, 0.93];
console.log(clientRandoms.map((r) => backoff(3, () => r)));
// [ 1.68, 5.36, 7.44 ]
```

- Without jitter, every client that failed at the same moment retries at the same moment: 2 s later, then 4 s, then 8 s. The service gets the whole crowd at once, again and again (the **thundering herd**).
- With **full jitter**, each client waits a random time between 0 and the exponential limit: here three clients at attempt 3 retry at 1.68, 5.36 and 7.44 seconds, spread out. In real code pass `Math.random`; the fixed values keep this page's output stable.

With a queue, apply the backoff by changing when the failed message becomes visible again (in SQS: `ChangeMessageVisibility`), instead of sleeping in the worker:

```ts
const taxCalls = new RetryingQueue<{ orderId: string }>(30, 5);
taxCalls.send({ orderId: 'A-1046' });
let taxServiceDownFor = 2; // the first two calls fail

for (let now = 0; now <= 10; now++) {
  const received = taxCalls.receive(now);
  if (!received) continue;
  if (taxServiceDownFor-- > 0) {
    const delay = backoff(received.receiveCount, noJitter);
    console.log(`t=${now} tax service unavailable, retry in ${delay}s`);
    taxCalls.retryLater(received.id, now, delay);
  } else {
    console.log(`t=${now} tax computed for ${received.body.orderId}`);
    taxCalls.ack(received.id);
  }
}
// t=0 tax service unavailable, retry in 2s
// t=2 tax service unavailable, retry in 4s
// t=6 tax computed for A-1046
```

The worker is free during the wait and handles other messages. The `receiveCount` limit still applies, so a service that stays down eventually sends the message to the DLQ instead of retrying forever.

## Permanent errors go straight to the DLQ

Retrying a message that can never succeed only delays the alert. When the consumer can tell the error is permanent (validation failed, unknown customer, a `400` from another API), dead-letter the message at once:

```ts
class PermanentError extends Error {}

function chargeOrReject(body: Charge): void {
  if (body.amountCents === undefined || body.amountCents <= 0) throw new PermanentError(`invalid amount in ${body.orderId}`);
  console.log(`charged ${body.orderId}: ${body.amountCents}`);
}

const strict = new RetryingQueue<Charge>(30, 5);
strict.send({ orderId: 'A-1047', amountCents: -100 });
const bad = strict.receive(0);
if (bad) {
  try {
    chargeOrReject(bad.body);
    strict.ack(bad.id);
  } catch (error) {
    if (error instanceof PermanentError) strict.deadLetter(bad.id);
    console.log(`${(error as Error).message}, dead-lettered: ${strict.deadLetters.length}`);
  }
}
// invalid amount in A-1047, dead-lettered: 1
```

Everything else (timeouts, `5xx`, connection errors, unknown exceptions) is treated as transient and retried with backoff. When in doubt, retry: the limit will catch it.

## Common mistakes

- **No retry limit.** A poison message loops forever. Always configure a maximum and a DLQ.
- **A DLQ nobody watches.** Messages in it are work that was not done: refunds not issued, emails not sent. Alert when it is not empty.
- **Retrying immediately, without backoff.** It turns a struggling service into a dead one. Back off exponentially, with jitter.
- **Sleeping inside the worker.** A worker that sleeps 60 seconds holds the message and does nothing else. Make the message visible later instead.
- **Retrying non-idempotent work.** Every retry is a duplicate delivery: the consumer must be [idempotent](../idempotency/).
- **Retries at every layer.** The HTTP client retries 3 times, the worker 3 times, the queue 5 times: one failure becomes 45 calls. Retry in one place.

## Exercise

The producer bug is fixed and the missing amount for `A-1044` is 4250. Write `redrive(queue, fix)` that moves every message from the DLQ back to the main queue, applying a `fix` function to each, and process the main queue once more.

<details>
<summary>Solution</summary>

```ts
function redrive<T>(queue: RetryingQueue<T>, fix: (body: T) => T): void {
  for (const body of queue.deadLetters.splice(0)) queue.send(fix(body));
}

redrive(charges, (body) => (body.orderId === 'A-1044' ? { ...body, amountCents: 4250 } : body));
const redriven = charges.receive(200);
if (redriven) {
  charge(redriven.body);
  charges.ack(redriven.id);
}
console.log(charges.deadLetters.length, charges.depth());
// charged A-1044: 4250
// 0 0
```

The redriven message is a new message with a fresh `receiveCount`, so it gets the full number of attempts again. Redrive only after fixing the cause, or the messages come straight back to the DLQ. Managed queues offer the same operation (SQS "start DLQ redrive"), usually without the `fix` step: fixing data is your job.

</details>

## Further reading

- [Idempotent consumers](../idempotency/)
- [Transactional outbox](../outbox/)
- [Exponential backoff and jitter (AWS Architecture Blog)](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)
