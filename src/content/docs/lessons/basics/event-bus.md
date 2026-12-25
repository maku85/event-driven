---
title: An event bus
description: A typed in-process event bus, why Node's EventEmitter runs listeners synchronously, how to isolate failing listeners, and what an in-memory bus cannot do.
sidebar:
  order: 2
---

## What and why

In [Events, commands and messages](../events-and-commands/) the order code called its listeners from a plain array. An **event bus** is that array made into a small component: publishers send events to the bus, listeners subscribe to the event types they care about, and neither side knows the other. It is the simplest event-driven architecture, inside one process, and it shows two problems that every message system has to solve: what happens when a listener is slow, and what happens when it fails.

## Node's EventEmitter is synchronous

Node already has a bus: `EventEmitter` from `node:events`. It is useful, but it behaves differently from what many people expect:

```ts
import { EventEmitter } from 'node:events';

const emitter = new EventEmitter();
emitter.on('OrderPlaced', (orderId: string) => console.log(`email for ${orderId}`));
emitter.on('OrderPlaced', (orderId: string) => {
  throw new Error(`stock service down while handling ${orderId}`);
});
emitter.on('OrderPlaced', (orderId: string) => console.log(`invoice for ${orderId}`));

try {
  console.log('before emit');
  emitter.emit('OrderPlaced', 'A-1043');
  console.log('after emit');
} catch (error) {
  console.log(`placeOrder failed: ${(error as Error).message}`);
}
// before emit
// email for A-1043
// placeOrder failed: stock service down while handling A-1043
```

- `emit` calls every listener **synchronously**, one after the other, before it returns. A slow listener makes the publisher slow.
- An exception in one listener goes straight up to the code that called `emit`: the order code fails because of the stock code, and the invoice listener never runs.

That is the coupling we wanted to remove, back through the side door. `EventEmitter` is fine for events inside one component (a stream, a socket); for events between parts of an application, the bus should protect the publisher.

## Minimal example: a typed bus

The event types and their data live in one map, so TypeScript checks both publishers and listeners:

```ts
type Events = {
  OrderPlaced: { orderId: string; totalCents: number };
  PaymentFailed: { orderId: string; reason: string };
};

type Listener<K extends keyof Events> = (data: Events[K]) => void | Promise<void>;

class EventBus {
  private listeners = new Map<keyof Events, Listener<never>[]>();

  subscribe<K extends keyof Events>(type: K, listener: Listener<K>): () => void {
    const list = this.listeners.get(type) ?? [];
    list.push(listener as Listener<never>);
    this.listeners.set(type, list);
    return () => list.splice(list.indexOf(listener as Listener<never>), 1);
  }

  publish<K extends keyof Events>(type: K, data: Events[K]): Promise<void> {
    const list = [...(this.listeners.get(type) ?? [])] as Listener<K>[];
    return Promise.resolve().then(() =>
      Promise.allSettled(list.map((listener) => Promise.resolve().then(() => listener(data)))).then((results) => {
        for (const result of results) {
          if (result.status === 'rejected') console.log(`listener failed on ${type}: ${result.reason.message}`);
        }
      }),
    );
  }
}

const bus = new EventBus();
bus.subscribe('OrderPlaced', (data) => console.log(`email: order ${data.orderId}`));
bus.subscribe('OrderPlaced', () => {
  throw new Error('stock service down');
});
bus.subscribe('OrderPlaced', (data) => console.log(`invoice: CHF ${(data.totalCents / 100).toFixed(2)}`));

function placeOrder(orderId: string, totalCents: number): Promise<void> {
  const delivered = bus.publish('OrderPlaced', { orderId, totalCents });
  console.log(`order ${orderId} saved, checkout done`);
  return delivered;
}

const checkout = placeOrder('A-1043', 2490).then(() => console.log('all listeners finished'));
// order A-1043 saved, checkout done
// email: order A-1043
// invoice: CHF 24.90
// listener failed on OrderPlaced: stock service down
// all listeners finished
```

- `publish` returns at once and runs the listeners **after** the current code (`Promise.resolve().then`): checkout finishes before any listener starts.
- Each listener is started inside a promise and collected with `Promise.allSettled`, so a listener that throws (or rejects) is logged and the others still run. The publisher never sees the error.
- The returned promise resolves when all listeners are done. Production code does not wait for it; tests do, so they can check the effects. The examples below start from `checkout.then(...)` for the same reason: each one waits for the previous one, so the output of the page stays in order.
- `bus.publish('OrderPlaced', { orderId: 'A-1043' })` without `totalCents` does not compile, and neither does a listener that reads a field the event does not have.

## Unsubscribing

`subscribe` returns a function that removes the listener. Components that live shorter than the bus (a request, a test, a WebSocket connection) must call it, or their listeners pile up and keep running:

```ts
const unsubscribe = bus.subscribe('PaymentFailed', (data) => console.log(`notify customer: ${data.reason}`));

const unsubscribed = checkout
  .then(() => bus.publish('PaymentFailed', { orderId: 'A-1044', reason: 'card expired' }))
  .then(() => {
    unsubscribe();
    return bus.publish('PaymentFailed', { orderId: 'A-1045', reason: 'insufficient funds' });
  })
  .then(() => console.log('second event delivered to nobody'));
// notify customer: card expired
// second event delivered to nobody
```

## What an in-memory bus cannot do

The bus lives in the memory of one process. That sets hard limits:

- **A crash loses events.** If the process stops after the order is saved but before the listeners run, the email and the invoice never happen, and nothing remembers they should have.
- **No retry.** A listener that failed because the stock service was down for a second is not tried again.
- **One process only.** Another service, or a second instance of the same service behind a load balancer, does not see the events.
- **No backpressure.** If orders arrive faster than the listeners can handle them, the work piles up in memory.

These are the reasons for message **queues** and **brokers**, which store messages outside the process until a consumer confirms it handled them: the next lesson, [Queues and workers](../queues-and-workers/). The in-process bus stays useful for events inside one service, where losing one on a crash is acceptable.

## Common mistakes

- **Assuming `emit` is asynchronous.** `EventEmitter` runs listeners synchronously, and their exceptions reach the publisher.
- **One failing listener breaking the rest.** Run each listener in isolation and log its errors.
- **Forgetting to unsubscribe.** Short-lived listeners on a long-lived bus are a memory leak, and Node warns after 10 listeners on one `EventEmitter` event for this reason.
- **Using the bus for things that must happen.** An invoice or a payment must survive a crash: use a durable queue or an outbox, not memory.
- **Untyped event names.** `bus.publish('orderPlaced', ...)` with a typo delivers to nobody, silently. A typed event map catches it at compile time.

## Exercise

Add a `once` method to the bus: it subscribes a listener that removes itself after the first event. Test it with two `PaymentFailed` events.

<details>
<summary>Solution</summary>

```ts
class OnceBus extends EventBus {
  once<K extends keyof Events>(type: K, listener: Listener<K>): void {
    const unsubscribe = this.subscribe(type, (data) => {
      unsubscribe();
      return listener(data);
    });
  }
}

const onceBus = new OnceBus();
onceBus.once('PaymentFailed', (data) => console.log(`first failure only: ${data.orderId}`));
unsubscribed
  .then(() => onceBus.publish('PaymentFailed', { orderId: 'A-1046', reason: 'card expired' }))
  .then(() => onceBus.publish('PaymentFailed', { orderId: 'A-1047', reason: 'card expired' }))
  .then(() => console.log('done'));
// first failure only: A-1046
// done
```

The listener unsubscribes before running the user's function, so even if that function throws, it is not called again. `publish` copies the list before running it, so removing a listener during delivery does not skip the next one.

</details>

## Further reading

- [Events, commands and messages](../events-and-commands/)
- [Queues and workers](../queues-and-workers/)
- [Events (Node.js docs)](https://nodejs.org/api/events.html)
