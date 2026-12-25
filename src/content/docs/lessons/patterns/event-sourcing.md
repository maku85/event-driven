---
title: Event sourcing and CQRS
description: Store the events instead of the current state, rebuild state by replaying them, protect writes with expected versions, and build read models as projections.
sidebar:
  order: 11
---

## What and why

A normal table stores the **current state**: a gift card row says "balance: CHF 12.50". How it got there (issued for 50, two purchases, a top-up) is gone, unless you also keep a history table, and then the two can disagree.

**Event sourcing** stores the history instead, as the source of truth: an append-only list of events per entity (`Issued 5000`, `Redeemed 2490`, ...). The current state is not stored; it is **computed** by replaying the events. Nothing is ever updated or deleted, so you get a complete audit trail for free, you can answer "what was the balance last Tuesday?", and you can build new views of the past at any time.

It comes with costs, and most applications do not need it: this lesson shows how it works and when it is worth it. It is usually paired with **CQRS** (command query responsibility segregation): writes go to the event store, reads go to separate views built from the events.

## Minimal example: state from events

```ts
type GiftCardEvent =
  | { type: 'Issued'; cardId: string; amountCents: number }
  | { type: 'Redeemed'; cardId: string; amountCents: number; orderId: string }
  | { type: 'ToppedUp'; cardId: string; amountCents: number };

type GiftCard = { issued: boolean; balanceCents: number };

function evolve(card: GiftCard, event: GiftCardEvent): GiftCard {
  switch (event.type) {
    case 'Issued':
      return { issued: true, balanceCents: event.amountCents };
    case 'Redeemed':
      return { ...card, balanceCents: card.balanceCents - event.amountCents };
    case 'ToppedUp':
      return { ...card, balanceCents: card.balanceCents + event.amountCents };
  }
}

const cardHistory: GiftCardEvent[] = [
  { type: 'Issued', cardId: 'GC-1', amountCents: 5000 },
  { type: 'Redeemed', cardId: 'GC-1', amountCents: 2490, orderId: 'A-1043' },
  { type: 'ToppedUp', cardId: 'GC-1', amountCents: 1000 },
];
console.log(cardHistory.reduce(evolve, { issued: false, balanceCents: 0 })); // { issued: true, balanceCents: 3510 }
```

- `evolve` is a pure function: old state plus one event gives the new state. Replaying the whole list with `reduce` gives the current state.
- The events are facts in the past tense, as in [Events, commands and messages](../../basics/events-and-commands/). They are never changed: a mistake is corrected with a new event (`RedemptionReversed`), like a correction in an accounting ledger.

## Commands, decisions and the event store

Changing an entity follows three steps: **load** its events and replay them, **decide** whether the command is allowed and which new events it produces, **append** them. The store refuses the append if someone else appended in the meantime, using the version (the number of events) read at load time:

```ts
class EventStore {
  private streams = new Map<string, GiftCardEvent[]>();
  readonly all: GiftCardEvent[] = [];

  read(streamId: string): GiftCardEvent[] {
    return this.streams.get(streamId) ?? [];
  }

  append(streamId: string, expectedVersion: number, events: GiftCardEvent[]): void {
    const current = this.read(streamId);
    if (current.length !== expectedVersion) {
      throw new Error(`conflict on ${streamId}: expected version ${expectedVersion}, found ${current.length}`);
    }
    this.streams.set(streamId, [...current, ...events]);
    this.all.push(...events);
  }
}

function load(store: EventStore, cardId: string): { card: GiftCard; version: number } {
  const events = store.read(cardId);
  return { card: events.reduce(evolve, { issued: false, balanceCents: 0 }), version: events.length };
}

function decideRedeem(card: GiftCard, cardId: string, amountCents: number, orderId: string): GiftCardEvent[] {
  if (!card.issued) throw new Error(`${cardId} does not exist`);
  if (card.balanceCents < amountCents) throw new Error(`${cardId} has only ${card.balanceCents} left`);
  return [{ type: 'Redeemed', cardId, amountCents, orderId }];
}

const store = new EventStore();
store.append('GC-1', 0, cardHistory);

const clerk1 = load(store, 'GC-1');
const clerk2 = load(store, 'GC-1');
store.append('GC-1', clerk1.version, decideRedeem(clerk1.card, 'GC-1', 3000, 'A-1050'));
try {
  store.append('GC-1', clerk2.version, decideRedeem(clerk2.card, 'GC-1', 3000, 'A-1051'));
} catch (error) {
  console.log((error as Error).message); // conflict on GC-1: expected version 3, found 4
}
console.log(load(store, 'GC-1')); // { card: { issued: true, balanceCents: 510 }, version: 4 }
```

- Both clerks saw a balance of 3510 and both decided a 3000 redemption was fine. Without the version check, the card would end at -2490.
- The second append fails because the stream moved from version 3 to 4. The second clerk reloads, sees 510, and the decision now says no. This is **optimistic concurrency**, the same idea as a version column in a normal table.
- The `decide` function is pure and holds the business rules; it is easy to test with a list of past events and a command.

## Projections: read models built from events

Replaying events for every read is fine for one card, not for "list all cards with less than CHF 10". **Projections** listen to the event log and keep a view shaped for one kind of query, the read side of CQRS:

```ts
function lowBalanceProjection(events: GiftCardEvent[], thresholdCents: number): string[] {
  const balances = new Map<string, number>();
  for (const event of events) {
    const before = balances.get(event.cardId) ?? 0;
    if (event.type === 'Issued') balances.set(event.cardId, event.amountCents);
    if (event.type === 'Redeemed') balances.set(event.cardId, before - event.amountCents);
    if (event.type === 'ToppedUp') balances.set(event.cardId, before + event.amountCents);
  }
  return [...balances].filter(([, cents]) => cents < thresholdCents).map(([id, cents]) => `${id}: ${cents}`);
}

store.append('GC-2', 0, [{ type: 'Issued', cardId: 'GC-2', amountCents: 2000 }]);
console.log(lowBalanceProjection(store.all, 1000)); // [ 'GC-1: 510' ]
```

- A projection can be a table in a database, a search index or a cache, updated by a consumer of the events. It can be thrown away and **rebuilt from scratch** by replaying all events, for example to fix a bug or to add a new view of old data.
- Projections are updated after the event is stored, so they lag a little: the classic eventual consistency of CQRS. A user who just paid may see the old balance for a moment; show "updating" or read their own changes from the write side.

## When to use it, and when not

Event sourcing fits domains where the history **is** the business: ledgers, payments, inventory movements, bookings, anything with audit requirements. It is a poor fit for most CRUD screens (a customer's address book, product descriptions), where only the current state matters.

Its costs are real:

- **Events are forever.** Every event type ever written must stay readable: [Event schemas and versioning](../schema-versioning/) is no longer optional.
- **Long streams are slow to load.** A card with 10,000 events needs a **snapshot**: the state saved at some version, so loading replays only the events after it.
- **Queries need projections.** Every new kind of query is a new projection to build, run and monitor.
- **Deleting personal data is hard** in an append-only log. Keep personal data outside the events, or encrypt it per person and delete the key.

## Common mistakes

- **Event sourcing everything.** Use it where history matters, and normal tables elsewhere, even in the same system.
- **Editing past events.** Fix mistakes with new compensating events. Rewriting history breaks projections and the audit trail.
- **No expected version on append.** Two writers then both succeed, and the business rule ("no negative balance") is broken.
- **Reading from projections to make decisions.** Projections lag. Decide on the state loaded from the event stream.
- **Events that are just row diffs.** `CardUpdated { balance: 510 }` loses the reason. Name what happened: `Redeemed`, `ToppedUp`.

## Exercise

Write `balanceAt(cardId, version)` that returns the balance of a card after its first `version` events. What was the balance of `GC-1` after 2 events?

<details>
<summary>Solution</summary>

```ts
function balanceAt(cardId: string, version: number): number {
  return store
    .read(cardId)
    .slice(0, version)
    .reduce(evolve, { issued: false, balanceCents: 0 }).balanceCents;
}

console.log(balanceAt('GC-1', 2), balanceAt('GC-1', 4)); // 2510 510
```

This is the "time travel" that event sourcing gives for free: any past state is a replay of a prefix of the stream. With timestamps on the events, the same function can answer "what was the balance on 1 March?" for a support call or an audit.

</details>

## Further reading

- [Event schemas and versioning](../schema-versioning/)
- [Sagas](../sagas/)
- [Event Sourcing (Martin Fowler)](https://martinfowler.com/eaaDev/EventSourcing.html)
