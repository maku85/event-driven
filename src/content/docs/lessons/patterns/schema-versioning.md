---
title: Event schemas and versioning
description: Treat events as a public contract - validate them at the consumer, change them compatibly, read old versions with upcasters, and roll out breaking changes in steps.
sidebar:
  order: 9
---

## What and why

An event is a **contract** between a producer and consumers it does not know. In a function call, changing a parameter breaks the build of every caller, so you fix them all at once. With events nothing tells you: producer and consumers are deployed separately, by different teams, at different times, and old events wait in queues, logs and dead-letter queues for days or forever. A field renamed today breaks a consumer next week, when it reads a message written yesterday.

So events need the care of a public API: a known shape, checked at the boundary, changed only in ways that old readers survive.

## Validate at the consumer

A message arrives as JSON: TypeScript types do not exist at runtime, so check the shape before trusting it, as for any input from outside:

```ts
type OrderPlacedV2 = { version: 2; orderId: string; totalCents: number; currency: string };

function parseOrderPlaced(raw: string): OrderPlacedV2 {
  const data: unknown = JSON.parse(raw);
  if (typeof data !== 'object' || data === null) throw new Error('not an object');
  const { version, orderId, totalCents, currency } = data as Record<string, unknown>;
  if (version !== 2) throw new Error(`unsupported version ${String(version)}`);
  if (typeof orderId !== 'string') throw new Error('orderId must be a string');
  if (!Number.isInteger(totalCents)) throw new Error('totalCents must be an integer');
  if (typeof currency !== 'string') throw new Error('currency must be a string');
  return { version, orderId, totalCents: totalCents as number, currency };
}

console.log(parseOrderPlaced('{"version":2,"orderId":"A-1043","totalCents":2490,"currency":"CHF","channel":"web"}'));
// { version: 2, orderId: 'A-1043', totalCents: 2490, currency: 'CHF' }
try {
  parseOrderPlaced('{"version":2,"orderId":"A-1044","totalCents":"42.50","currency":"CHF"}');
} catch (error) {
  console.log((error as Error).message); // totalCents must be an integer
}
```

- The first message has a field the consumer does not know (`channel`), and it is simply ignored. This is the **tolerant reader** rule: read what you need, ignore the rest. It lets producers add fields without breaking anyone.
- A message with the wrong type fails loudly at the boundary, with a clear message, instead of producing `NaN` three functions later. A failed parse is a permanent error: dead-letter it ([Retries, backoff and dead-letter queues](../../reliability/retries-and-dlq/)).
- In real code a schema library (zod, valibot, or a JSON Schema validator) writes this for you; the [Backend security](https://maku85.github.io/backend-security/lessons/basics/input-validation/) lessons do it by hand for the same reason.

## Compatible and breaking changes

| Change | Old consumers reading new events | New consumers reading old events |
|---|---|---|
| add an optional field | fine (tolerant reader ignores it) | fine (treat it as missing) |
| add a required field | fine | **break**: old events do not have it |
| remove a field | **break** if they read it | fine |
| rename a field | **break** | **break** |
| change a type or unit (CHF → cents) | **break** | **break** |

The safe default: only **add optional fields**. Everything else is a new version of the event.

## Minimal example: upcasting old versions

Version 1 of `OrderPlaced` had the total as a decimal number of francs; version 2 uses integer cents and a currency. Consumers must still read version 1, because old events are still around. An **upcaster** converts an old event into the current shape when it is read, so the rest of the consumer only knows the latest version:

```ts
type OrderPlacedV1 = { version: 1; orderId: string; total: number };
type AnyOrderPlaced = OrderPlacedV1 | OrderPlacedV2;

function upcast(event: AnyOrderPlaced): OrderPlacedV2 {
  switch (event.version) {
    case 1:
      return { version: 2, orderId: event.orderId, totalCents: Math.round(event.total * 100), currency: 'CHF' };
    case 2:
      return event;
  }
}

const stored: AnyOrderPlaced[] = [
  { version: 1, orderId: 'A-0999', total: 19.99 },
  { version: 2, orderId: 'A-1043', totalCents: 2490, currency: 'CHF' },
];
for (const event of stored.map(upcast)) console.log(event.orderId, event.totalCents, event.currency);
// A-0999 1999 CHF
// A-1043 2490 CHF
```

- `Math.round` matters: `19.99 * 100` is `1998.9999999999998` in floating point, the reason version 2 moved to integer cents.
- The `switch` covers every version, and TypeScript complains if a new version is added to the union and not handled.
- The version is a field of the event (or of the envelope from [Events, commands and messages](../../basics/events-and-commands/)), written by the producer. Without it the consumer has to guess the shape from the fields.

## Rolling out a breaking change

When you must break the contract, do it in steps, so no consumer is ever unable to read what it receives:

1. **Consumers first.** Deploy consumers that understand both versions (the upcaster above).
2. **Then producers.** Switch producers to write version 2. If some consumers cannot be updated soon, publish both versions for a while, to two event types or topics.
3. **Retire version 1** only when no stored event, queue, log or DLQ still contains it. For logs kept forever ([Event sourcing](../event-sourcing/)) that never happens: the upcaster stays.

Large systems keep schemas in a **schema registry** (Confluent Schema Registry, AWS Glue Schema Registry) with Avro, Protobuf or JSON Schema. The registry rejects a new schema version that breaks compatibility, so a breaking change cannot reach production by accident.

## Common mistakes

- **Trusting the type annotation.** `JSON.parse(raw) as OrderPlaced` checks nothing. Validate at the consumer.
- **Strict readers.** Rejecting events with unknown fields means producers can never add one. Ignore what you do not need.
- **Renaming a field in place.** It breaks every consumer, and every stored event. Add the new field, keep the old one, and remove it only when nobody reads it.
- **Changing units silently.** `total` from francs to cents with the same name doubles prices by 100 for half the consumers. A change of meaning is a new field or a new version.
- **No version in the event.** Without it, consumers cannot tell old shapes from new ones. Add it on the first day.

## Exercise

Version 3 adds an optional `couponCode`. Extend the types and the upcaster so that `upcast` returns version 3 for all events, with `couponCode` absent for older ones, and check that a version 3 event with a coupon keeps it.

<details>
<summary>Solution</summary>

```ts
type OrderPlacedV3 = { version: 3; orderId: string; totalCents: number; currency: string; couponCode?: string };

function upcastV3(event: AnyOrderPlaced | OrderPlacedV3): OrderPlacedV3 {
  if (event.version === 3) return event;
  const v2 = upcast(event);
  return { ...v2, version: 3 };
}

console.log(upcastV3({ version: 1, orderId: 'A-0999', total: 19.99 }));
// { version: 3, orderId: 'A-0999', totalCents: 1999, currency: 'CHF' }
console.log(upcastV3({ version: 3, orderId: 'A-1050', totalCents: 1800, currency: 'CHF', couponCode: 'WELCOME10' }));
// {
//   version: 3,
//   orderId: 'A-1050',
//   totalCents: 1800,
//   currency: 'CHF',
//   couponCode: 'WELCOME10'
// }
```

Upcasters chain: version 1 goes to 2, then 2 goes to 3, and each step is small and tested once. Adding an optional field was a compatible change: version 2 consumers that ignore `couponCode` keep working without any change.

</details>

## Further reading

- [Events, commands and messages](../../basics/events-and-commands/)
- [Event sourcing and CQRS](../event-sourcing/)
- [Schema evolution and compatibility (Confluent docs)](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
