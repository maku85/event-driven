---
title: Ordering and partitions
description: Why competing consumers process messages out of order, how partitioning by key keeps order per entity while still scaling, and what it costs.
sidebar:
  order: 8
---

## What and why

An order goes through `OrderPlaced`, `OrderPaid`, `OrderShipped`. A consumer that keeps the order status must see them in that order: if it handles `OrderPaid` after `OrderShipped`, the dashboard shows a shipped order as "paid", and a customer may be charged a reminder for an order already on its way.

But [Queues and workers](../../basics/queues-and-workers/) scaled by adding workers that take messages in parallel, and parallel work finishes in any order. You cannot have both full parallelism and a global order. What you can have, and what most systems need, is **order per key**: the events of one order stay in order, while different orders are processed in parallel. That is what **partitioning** gives, and it is the core idea of Kafka, Kinesis, and SQS FIFO message groups.

## Competing consumers lose the order

Two workers share a queue. Worker 1 takes `OrderPlaced` and is slow (it sends an email); worker 2 takes the next two messages and is fast:

```ts
type OrderEvent = { orderId: string; type: 'OrderPlaced' | 'OrderPaid' | 'OrderShipped' };

const events: OrderEvent[] = [
  { orderId: 'A-1043', type: 'OrderPlaced' },
  { orderId: 'A-1043', type: 'OrderPaid' },
  { orderId: 'A-1043', type: 'OrderShipped' },
];
const seconds = { OrderPlaced: 3, OrderPaid: 1, OrderShipped: 1 };

function finishOrder(assigned: OrderEvent[][]): OrderEvent[] {
  const done: { event: OrderEvent; at: number }[] = [];
  for (const worker of assigned) {
    let clock = 0;
    for (const event of worker) done.push({ event, at: (clock += seconds[event.type]) });
  }
  return done.sort((a, b) => a.at - b.at).map((d) => d.event);
}

const statusSeen = new Map<string, string>();
for (const event of finishOrder([[events[0]], [events[1], events[2]]])) {
  statusSeen.set(event.orderId, event.type);
  console.log(`applied ${event.type}`);
}
// applied OrderPaid
// applied OrderShipped
// applied OrderPlaced
console.log(statusSeen.get('A-1043')); // OrderPlaced
```

The events were sent in the right order and the queue handed them out in the right order, yet the final status is `OrderPlaced`: the slow first event finished last. More workers make it happen more often, not less.

## Minimal example: partition by key

A **partitioned log** splits messages into several ordered lists, the **partitions**. Every message has a **key**, and a hash of the key picks the partition, so all messages with the same key land in the same partition, in the order they were written:

```ts
function partitionFor(key: string, partitions: number): number {
  let hash = 0;
  for (const char of key) hash = (hash * 31 + char.charCodeAt(0)) >>> 0;
  return hash % partitions;
}

class PartitionedLog {
  readonly partitions: OrderEvent[][];

  constructor(count: number) {
    this.partitions = Array.from({ length: count }, () => []);
  }

  append(event: OrderEvent): number {
    const partition = partitionFor(event.orderId, this.partitions.length);
    this.partitions[partition].push(event);
    return partition;
  }
}

const log = new PartitionedLog(3);
const stream: OrderEvent[] = [
  { orderId: 'A-1043', type: 'OrderPlaced' },
  { orderId: 'A-1044', type: 'OrderPlaced' },
  { orderId: 'A-1043', type: 'OrderPaid' },
  { orderId: 'A-1045', type: 'OrderPlaced' },
  { orderId: 'A-1044', type: 'OrderPaid' },
  { orderId: 'A-1043', type: 'OrderShipped' },
];
for (const event of stream) log.append(event);
log.partitions.forEach((events, p) => console.log(p, events.map((e) => `${e.orderId}:${e.type}`).join(' ')));
// 0 A-1045:OrderPlaced
// 1 A-1043:OrderPlaced A-1043:OrderPaid A-1043:OrderShipped
// 2 A-1044:OrderPlaced A-1044:OrderPaid
```

- All three events of `A-1043` are in partition 1, in the order they were appended. The other orders are elsewhere.
- Order is kept **within** a partition, not across partitions: nothing says whether `A-1044:OrderPaid` is handled before or after `A-1043:OrderPlaced`, and nothing needs to.
- Kafka works this way (with the murmur2 hash); a message without a key is spread across partitions, with no order guarantee.

## Consumer groups: one consumer per partition

The rule that keeps the order: **each partition is read by one consumer at a time**, in sequence. Consumers share the work by splitting the partitions between them (a **consumer group** in Kafka):

```ts
function assign(partitions: number, consumers: string[]): Map<string, number[]> {
  const assignment = new Map<string, number[]>(consumers.map((c) => [c, []]));
  for (let p = 0; p < partitions; p++) assignment.get(consumers[p % consumers.length])?.push(p);
  return assignment;
}

const assignment = assign(log.partitions.length, ['consumer-1', 'consumer-2']);
console.log(assignment); // Map(2) { 'consumer-1' => [ 0, 2 ], 'consumer-2' => [ 1 ] }

const statusByOrder = new Map<string, string>();
for (const [, owned] of assignment) {
  for (const p of owned) for (const event of log.partitions[p]) statusByOrder.set(event.orderId, event.type);
}
console.log(statusByOrder);
// Map(3) {
//   'A-1045' => 'OrderPlaced',
//   'A-1044' => 'OrderPaid',
//   'A-1043' => 'OrderShipped'
// }
```

Every order ends in its latest status, whatever the speed of each consumer, because the events of one order are handled one after the other by one consumer. Each consumer remembers, per partition, the position (**offset**) of the last message it handled, so after a restart it continues from there.

The number of partitions is the limit of parallelism: with 3 partitions, a fourth consumer has nothing to read. Choose the count for the throughput you expect, with room to grow.

## The costs

- **One slow message blocks its partition.** The next events in that partition wait, including those of other orders that hash there. A poison message stops the partition until it is skipped or dead-lettered ([Retries, backoff and dead-letter queues](../retries-and-dlq/)).
- **Hot keys.** If one key has most of the traffic (one huge customer, one popular product), its partition is overloaded while the others are idle. Choose keys with many values that are used evenly.
- **Changing the partition count moves keys.** `hash % 3` and `hash % 4` put most keys in different partitions; during the change, an order's old events may be in one partition and its new ones in another: see the exercise.
- **Order is per producer too.** If two services write events for the same order, or a producer retries a failed send after a later one succeeded, the log can be out of order already. One owner per entity, and idempotent producers, avoid this.

When strict order is too expensive, make consumers tolerate disorder instead: the version check from [Idempotent consumers](../idempotency/) ignores events older than what is stored, whatever order they arrive in.

## Common mistakes

- **Expecting a global order.** Partitions give order per key. If you need order across keys, you need one partition, and lose parallelism.
- **Choosing the key by habit.** The key must be the entity whose events must stay in order: the order id for order events, the account id for ledger entries.
- **Several consumers per partition.** It brings back the race of the first example. One consumer per partition, more partitions for more speed.
- **Ignoring a stuck partition.** Consumer lag on one partition growing while others are at zero means a poison message or a hot key. Monitor lag per partition.
- **Adding partitions casually.** It remaps keys. Plan the count up front, or drain and switch over carefully.

## Exercise

Print the partition of orders `A-1043` to `A-1047` with 3 partitions and with 4. How many orders change partition?

<details>
<summary>Solution</summary>

```ts
const orderIds = ['A-1043', 'A-1044', 'A-1045', 'A-1046', 'A-1047'];
const moves = orderIds.map((id) => `${id}: ${partitionFor(id, 3)} -> ${partitionFor(id, 4)}`);
console.log(moves);
// [
//   'A-1043: 1 -> 2',
//   'A-1044: 2 -> 3',
//   'A-1045: 0 -> 0',
//   'A-1046: 1 -> 1',
//   'A-1047: 2 -> 2'
// ]
```

Two of the five orders move. An event for `A-1043` written after the change goes to partition 2 and may be handled before its older events still waiting in partition 1. Systems that must grow without this problem either create enough partitions at the start, or wait until the old partitions are fully consumed before writing with the new count.

</details>

## Further reading

- [Idempotent consumers](../idempotency/)
- [Brokers in practice](../../patterns/brokers/)
- [Kafka introduction: topics and partitions (Apache Kafka docs)](https://kafka.apache.org/intro)
