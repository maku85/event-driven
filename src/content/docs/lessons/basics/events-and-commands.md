---
title: Events, commands and messages
description: Why services announce what happened instead of calling each other, and the difference between an event, a command and the message that carries them.
sidebar:
  order: 1
---

## What and why

When a customer places an order, many things must happen: send a confirmation email, reserve the stock, create the invoice, update the sales dashboard. The obvious way is for the order code to call each of them. It works, until the email service is slow and checkout becomes slow, the invoice service is down and orders fail, and every new feature ("give loyalty points") means changing the order code again.

**Event-driven** design turns this around. The order code does its own job and then announces a fact: "order A-1043 was placed". Other parts of the system **listen** for that fact and react on their own. The order code no longer knows who is listening. This is the [Observer pattern](https://maku85.github.io/design-patterns/lessons/behavioral/observer/) applied between parts of a system, and the rest of this topic is about making it reliable when those parts are separate processes.

## The problem

```ts nocheck
function placeOrder(order: Order): void {
  saveOrder(order);
  emailService.sendConfirmation(order);  // slow: checkout waits for it
  stockService.reserve(order.items);     // down: the order fails
  invoiceService.create(order);
  dashboard.recordSale(order.totalCents); // added last month
  loyalty.addPoints(order.customerId);    // added last week
}
```

The order code depends on five other services, waits for all of them, and fails when any of them fails.

## Minimal example

```ts
type OrderPlaced = { type: 'OrderPlaced'; orderId: string; customerEmail: string; totalCents: number };
type Listener = (event: OrderPlaced) => void;

const listeners: Listener[] = [];

function subscribe(listener: Listener): void {
  listeners.push(listener);
}

function placeOrder(orderId: string, customerEmail: string, totalCents: number): void {
  console.log(`order ${orderId} saved`);
  const event: OrderPlaced = { type: 'OrderPlaced', orderId, customerEmail, totalCents };
  for (const listener of listeners) listener(event);
}

subscribe((event) => console.log(`email: confirmation to ${event.customerEmail}`));
subscribe((event) => console.log(`stock: reserve the items of ${event.orderId}`));

placeOrder('A-1043', 'luca@example.com', 2490);
// order A-1043 saved
// email: confirmation to luca@example.com
// stock: reserve the items of A-1043
```

- `placeOrder` saves the order and publishes `OrderPlaced`. It does not import the email or stock code, and it does not know how many listeners there are.
- A new feature is a new `subscribe`, without touching `placeOrder`.
- Here everything still runs in one process, one listener after the other. The next lessons move the listeners behind a bus and a queue, so a slow or broken listener no longer blocks the order.

## Events and commands

Two kinds of messages travel through an event-driven system, and mixing them up is the most common design mistake:

| | Event | Command |
|---|---|---|
| Says | something **happened** | **do** something |
| Name | past tense: `OrderPlaced`, `PaymentFailed` | imperative: `ReserveStock`, `SendEmail` |
| Receivers | zero, one or many; the sender does not know them | exactly one, known to the sender |
| Can be refused? | no: it is a fact | yes: the receiver may say no |

```ts
type ReserveStock = { type: 'ReserveStock'; orderId: string; sku: string; quantity: number };
type Result = { ok: true } | { ok: false; reason: string };

const stock = new Map([['PEN-BLUE', 40], ['NOTEBOOK-A5', 0]]);

function handleReserveStock(command: ReserveStock): Result {
  const available = stock.get(command.sku) ?? 0;
  if (available < command.quantity) return { ok: false, reason: `only ${available} ${command.sku} left` };
  stock.set(command.sku, available - command.quantity);
  return { ok: true };
}

console.log(handleReserveStock({ type: 'ReserveStock', orderId: 'A-1043', sku: 'PEN-BLUE', quantity: 3 }));
// { ok: true }
console.log(handleReserveStock({ type: 'ReserveStock', orderId: 'A-1044', sku: 'NOTEBOOK-A5', quantity: 1 }));
// { ok: false, reason: 'only 0 NOTEBOOK-A5 left' }
```

The stock service can refuse a command, because it owns the stock. Nobody can refuse `OrderPlaced`: the order exists. If a listener cannot do its part, it publishes its own event (`StockReservationFailed`) and the system reacts to that.

## The message envelope

Whatever it carries, a message usually travels in an **envelope** with the same fields, so every consumer can log, deduplicate and route it without knowing its content:

```ts
type Message<T extends string, D> = { id: string; type: T; occurredAt: string; data: D };

let nextId = 1;

function message<T extends string, D>(type: T, data: D, now: Date): Message<T, D> {
  return { id: `msg-${nextId++}`, type, occurredAt: now.toISOString(), data };
}

const placed = message('OrderPlaced', { orderId: 'A-1043', totalCents: 2490 }, new Date('2026-03-02T09:15:00Z'));
console.log(placed);
// {
//   id: 'msg-1',
//   type: 'OrderPlaced',
//   occurredAt: '2026-03-02T09:15:00.000Z',
//   data: { orderId: 'A-1043', totalCents: 2490 }
// }
```

- `id` is unique per message: consumers use it to recognise a message they have already handled ([Idempotent consumers](../../reliability/idempotency/)). Real systems use UUIDs; a counter keeps the output of this page stable.
- `occurredAt` is when the fact happened, passed in as `now` so the output is repeatable. It is not when the message was received, which can be much later.
- `type` lets a consumer pick the messages it cares about and ignore the others.

## How much data goes in an event

A **thin** event carries only ids (`{ orderId: 'A-1043' }`): every listener that needs more must call the order service back, which brings the coupling back. A **fat** event carries what listeners usually need (email, total, items): listeners work alone, but the event becomes a contract that is harder to change ([Event schemas and versioning](../../patterns/schema-versioning/)). Most systems choose in the middle: the ids, plus the fields that describe the fact itself.

## When not to use events

Events make the sender independent of the receivers, and the price is that the sender does not know **when**, or **whether**, they have reacted. Use a direct call when you need an answer to continue: checking a price, validating a coupon, asking whether an item is in stock before showing the "buy" button. And accept that with events the rest of the system catches up a moment later (**eventual consistency**): the dashboard may show the sale a second after the order.

## Common mistakes

- **Commands disguised as events.** `SendWelcomeEmail` published "for whoever listens" is a command with an unknown receiver. Name events after facts, and send commands to their one owner.
- **Events that describe the code, not the business.** `OrderRowInserted` leaks the database. `OrderPlaced` is a fact the business understands and will still be true after a refactor.
- **Expecting an answer from an event.** If the sender waits for a reply, it is a request in disguise: use a call or a command.
- **Events for everything.** A small application with one database does not need a message system to send an email. Add events where independence is worth the extra moving parts.
- **No id and no time.** Without them you cannot deduplicate, order or debug messages. Put them in the envelope from the first day.

## Exercise

Add a third listener that gives the customer one loyalty point per franc spent (rounded down), and place order `A-1045` for `marta@example.com` worth CHF 18.90, without changing `placeOrder`.

<details>
<summary>Solution</summary>

```ts
subscribe((event) => console.log(`loyalty: ${Math.floor(event.totalCents / 100)} points for ${event.customerEmail}`));

placeOrder('A-1045', 'marta@example.com', 1890);
// order A-1045 saved
// email: confirmation to marta@example.com
// stock: reserve the items of A-1045
// loyalty: 18 points for marta@example.com
```

The new feature is one line, and the order code is untouched. Notice the order: listeners run in the order they subscribed, and nothing promises that once they run in separate processes.

</details>

## Further reading

- [An event bus](../event-bus/)
- [Design patterns: Observer](https://maku85.github.io/design-patterns/lessons/behavioral/observer/)
- [What do you mean by "Event-Driven"? (Martin Fowler)](https://martinfowler.com/articles/201701-event-driven.html)
