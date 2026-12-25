---
title: Sagas
description: Coordinate a business process across services without a distributed transaction - a sequence of local steps with compensations, run by an orchestrator or by choreography.
sidebar:
  order: 10
---

## What and why

Checkout touches three services, each with its own database: **stock** reserves the items, **payments** charges the card, **shipping** books a courier. Inside one database you would wrap the three changes in a transaction and roll back if the card is declined. Across services there is no such transaction: each service commits its own change, and the others cannot undo it.

A **saga** is the answer: a sequence of local transactions, one per service, where each step has a **compensation** that semantically undoes it. If a step fails, the saga runs the compensations of the steps already done, in reverse order. The stock reservation is not "rolled back"; it is **released**, by a new action. The payment is not deleted; it is **refunded**.

There are two ways to run a saga: an **orchestrator** that tells each service what to do, or **choreography**, where services react to each other's events.

## The services

Three small in-memory services. Each one does a local change, or throws:

```ts
const stock = new Map([['PEN-BLUE', 40]]);
const charges = new Map<string, number>();

const stockService = {
  reserve(orderId: string, sku: string, quantity: number): void {
    const left = stock.get(sku) ?? 0;
    if (left < quantity) throw new Error(`only ${left} ${sku} left`);
    stock.set(sku, left - quantity);
  },
  release(orderId: string, sku: string, quantity: number): void {
    stock.set(sku, (stock.get(sku) ?? 0) + quantity);
  },
};

const paymentService = {
  charge(orderId: string, amountCents: number, card: string): void {
    if (card === 'expired') throw new Error('card declined');
    charges.set(orderId, amountCents);
  },
  refund(orderId: string): void {
    charges.delete(orderId);
  },
};

type Checkout = { orderId: string; sku: string; quantity: number; amountCents: number; card: string };
```

## Minimal example: an orchestrator

The orchestrator knows the steps and their compensations, runs them in order, and on failure compensates what was done:

```ts
type Step = { name: string; run: () => void; compensate: () => void };

function runSaga(steps: Step[]): string {
  const done: Step[] = [];
  for (const step of steps) {
    try {
      step.run();
      done.push(step);
      console.log(`  done: ${step.name}`);
    } catch (error) {
      console.log(`  failed: ${step.name} (${(error as Error).message})`);
      for (const finished of done.reverse()) {
        finished.compensate();
        console.log(`  compensated: ${finished.name}`);
      }
      return 'cancelled';
    }
  }
  return 'completed';
}

function checkoutSteps(order: Checkout): Step[] {
  return [
    {
      name: 'reserve stock',
      run: () => stockService.reserve(order.orderId, order.sku, order.quantity),
      compensate: () => stockService.release(order.orderId, order.sku, order.quantity),
    },
    {
      name: 'charge card',
      run: () => paymentService.charge(order.orderId, order.amountCents, order.card),
      compensate: () => paymentService.refund(order.orderId),
    },
  ];
}

console.log('A-1043:', runSaga(checkoutSteps({ orderId: 'A-1043', sku: 'PEN-BLUE', quantity: 3, amountCents: 750, card: 'valid' })));
console.log('A-1044:', runSaga(checkoutSteps({ orderId: 'A-1044', sku: 'PEN-BLUE', quantity: 5, amountCents: 1250, card: 'expired' })));
console.log(stock.get('PEN-BLUE'), [...charges]);
//   done: reserve stock
//   done: charge card
// A-1043: completed
//   done: reserve stock
//   failed: charge card (card declined)
//   compensated: reserve stock
// A-1044: cancelled
// 37 [ [ 'A-1043', 750 ] ]
```

- A-1043 went through both steps. A-1044 reserved 5 pens, the card was declined, and the reservation was released: stock is 37, the 40 minus A-1043's 3.
- The whole process is readable in one place, `checkoutSteps`. Adding a step, or changing the order, is a change to that list.
- In a real system each `run` is a **command** sent through a queue, and the orchestrator waits for the reply event. It saves its state (which step, which order) in its database after every step, so after a crash it continues where it was: the orchestrator is a persistent state machine. Tools such as Temporal or AWS Step Functions do that bookkeeping for you.

## Choreography: services react to events

Without an orchestrator, each service listens for the events it cares about and publishes its own. Nobody holds the whole process; it emerges from the reactions:

```ts
type Listener = (data: Checkout) => void;
const listeners = new Map<string, Listener[]>();
const on = (type: string, listener: Listener) => listeners.set(type, [...(listeners.get(type) ?? []), listener]);
const publish = (type: string, data: Checkout) => {
  console.log(`  event: ${type}`);
  for (const listener of listeners.get(type) ?? []) listener(data);
};

on('OrderPlaced', (order) => {
  try {
    stockService.reserve(order.orderId, order.sku, order.quantity);
    publish('StockReserved', order);
  } catch {
    publish('OrderRejected', order);
  }
});
on('StockReserved', (order) => {
  try {
    paymentService.charge(order.orderId, order.amountCents, order.card);
    publish('PaymentSucceeded', order);
  } catch {
    publish('PaymentFailed', order);
  }
});
on('PaymentFailed', (order) => stockService.release(order.orderId, order.sku, order.quantity));

publish('OrderPlaced', { orderId: 'A-1045', sku: 'PEN-BLUE', quantity: 2, amountCents: 500, card: 'expired' });
//   event: OrderPlaced
//   event: StockReserved
//   event: PaymentFailed
console.log(stock.get('PEN-BLUE')); // 37
```

The stock service releases the reservation because it listens for `PaymentFailed`: the compensation is a reaction, not a call. The bus here is synchronous to keep the output readable; in a real system each event goes through a broker and each service handles it on its own schedule.

## Orchestration or choreography?

| | Orchestration | Choreography |
|---|---|---|
| Where the process lives | one place (the orchestrator) | spread across the services |
| Coupling | orchestrator knows every service | services know only events |
| Seeing the state of one order | ask the orchestrator | piece it together from events |
| Adding a step | change the orchestrator | add a listener, check who else reacts |
| Good for | processes with many steps, branches, timeouts | short processes, few services |

Choreography is simple with two or three steps and gets hard to follow beyond that: "what happens after `PaymentFailed`?" has no answer in any single file. Many teams use choreography between bounded areas of the business, and an orchestrator inside a process that has real steps and deadlines.

## Designing compensations

- **Compensations are business actions.** Refund, release, cancel, send an apology email. They may be visible to the customer, and they are not always perfect: a refund takes days, an email cannot be unsent.
- **Put steps that cannot be undone last.** Sending the confirmation email or handing the parcel to the courier should come after everything that can still fail.
- **Compensations must succeed eventually.** They are retried until they work, so they must be idempotent ([Idempotent consumers](../../reliability/idempotency/)). A refund that runs twice must not refund twice.
- **Sagas are not isolated.** While a saga runs, other code can see its intermediate state (stock reserved, payment not yet taken). Design for it: show reserved stock as "reserved", not as "sold".

## Common mistakes

- **Expecting rollback.** There is none across services. Every step needs an explicit compensation, designed and tested.
- **Irreversible steps first.** Sending the email and then failing the payment leaves a customer with a confirmation for an order that does not exist.
- **Non-idempotent compensations.** They will be retried. Refund by order id, release by reservation id, and make the second call a no-op.
- **Choreography for long processes.** Ten services reacting to each other is a process nobody can read or debug. Use an orchestrator.
- **An orchestrator that keeps its state in memory.** A restart forgets which orders were halfway. Persist the saga state after every step.

## Exercise

Add a third step, `book courier`, that fails with "no courier available" when the quantity is over 10. Run order `A-1046` for 12 pens with a valid card and check stock and charges afterwards.

<details>
<summary>Solution</summary>

```ts
function checkoutWithShipping(order: Checkout): Step[] {
  return [
    ...checkoutSteps(order),
    {
      name: 'book courier',
      run: () => {
        if (order.quantity > 10) throw new Error('no courier available');
      },
      compensate: () => {},
    },
  ];
}

console.log('A-1046:', runSaga(checkoutWithShipping({ orderId: 'A-1046', sku: 'PEN-BLUE', quantity: 12, amountCents: 3000, card: 'valid' })));
console.log(stock.get('PEN-BLUE'), [...charges]);
//   done: reserve stock
//   done: charge card
//   failed: book courier (no courier available)
//   compensated: charge card
//   compensated: reserve stock
// A-1046: cancelled
// 37 [ [ 'A-1043', 750 ] ]
```

Compensations run in reverse: the refund first, then the stock release, so the system goes back through the same states it went through. The last step needs no compensation, because nothing comes after it that could fail: the last step of a saga is often the one that cannot be undone.

</details>

## Further reading

- [Transactional outbox](../../reliability/outbox/)
- [Event sourcing and CQRS](../event-sourcing/)
- [Pattern: Saga (microservices.io)](https://microservices.io/patterns/data/saga.html)
