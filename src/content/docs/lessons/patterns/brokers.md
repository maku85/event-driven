---
title: Brokers in practice
description: How the ideas of this topic map onto Amazon SQS, SNS and EventBridge, Apache Kafka and RabbitMQ, with the client code for each and how to choose.
sidebar:
  order: 12
---

## What and why

The earlier lessons simulated a queue and a partitioned log in memory, so every step could be shown and checked. Real systems use a **broker**: a server (or a managed service) that stores messages durably and hands them to consumers. The concepts are the same everywhere (acknowledgements, retries, dead letters, partitions, fan-out), but each broker names them differently and makes different trade-offs.

This lesson maps the concepts onto the three families you will meet most: **Amazon SQS/SNS/EventBridge** (managed queues and routing on AWS), **Apache Kafka** (a partitioned, replayable log) and **RabbitMQ** (a flexible message router). The code samples are not run by the checks of this site: they need a running broker or an AWS account. Check the client library's current documentation before using them.

## The concepts, side by side

| Concept (lesson) | Amazon SQS / SNS / EventBridge | Apache Kafka | RabbitMQ |
|---|---|---|---|
| Queue, competing consumers ([Queues and workers](../../basics/queues-and-workers/)) | SQS queue | consumer group on a topic | queue with several consumers |
| Fan-out to many subscribers | SNS topic → one SQS queue per subscriber; EventBridge rules | every consumer group reads the whole topic | fanout or topic exchange → one queue per subscriber |
| Acknowledgement | `DeleteMessage` | commit the offset | `ack` |
| Redelivery of unacknowledged work | visibility timeout | consumer restarts from the last committed offset | message requeued when the consumer's channel closes |
| Retry limit + DLQ ([Retries, backoff and dead-letter queues](../../reliability/retries-and-dlq/)) | redrive policy, `maxReceiveCount` | by convention: a retry topic and a dead-letter topic, in your code | dead-letter exchange; delivery limit on quorum queues |
| Order per key ([Ordering and partitions](../../reliability/ordering/)) | FIFO queue, `MessageGroupId` | message key → partition | one queue, one consumer (single active consumer) |
| Deduplication ([Delivery guarantees](../../reliability/delivery-guarantees/)) | FIFO queue, 5-minute deduplication id | idempotent producer (retries of one send) | none built in |
| Keep and replay old messages | EventBridge archive and replay; SQS keeps up to 14 days, no replay | messages kept by time or size; any consumer can rewind | streams (a log, since RabbitMQ 3.9); classic queues delete on ack |

Whatever the broker: delivery is at-least-once, so consumers must be [idempotent](../../reliability/idempotency/), and producers that write to a database should publish through an [outbox](../../reliability/outbox/).

## Amazon SQS, SNS and EventBridge

SQS is the queue of [Queues and workers](../../basics/queues-and-workers/), managed by AWS: no servers, pay per request. A worker with the AWS SDK for JavaScript v3:

```ts nocheck
import { DeleteMessageCommand, ReceiveMessageCommand, SendMessageCommand, SQSClient } from '@aws-sdk/client-sqs';

const sqs = new SQSClient({});
const QueueUrl = process.env.EMAILS_QUEUE_URL;

await sqs.send(new SendMessageCommand({ QueueUrl, MessageBody: JSON.stringify({ orderId: 'A-1043' }) }));

while (true) {
  const { Messages = [] } = await sqs.send(
    new ReceiveMessageCommand({ QueueUrl, MaxNumberOfMessages: 10, WaitTimeSeconds: 20, VisibilityTimeout: 30 }),
  );
  for (const message of Messages) {
    await sendConfirmation(JSON.parse(message.Body ?? '{}')); // must be idempotent
    await sqs.send(new DeleteMessageCommand({ QueueUrl, ReceiptHandle: message.ReceiptHandle }));
  }
}
```

- `WaitTimeSeconds: 20` is **long polling**: the call waits up to 20 seconds for a message instead of returning empty at once. It cuts cost and latency.
- `DeleteMessage` is the ack, sent after the work. The dead-letter queue is a second queue named in the first queue's redrive policy, with `maxReceiveCount`.
- A **FIFO** queue (name ending in `.fifo`) keeps order per `MessageGroupId` and drops duplicates with the same `MessageDeduplicationId` within 5 minutes, at lower throughput than a standard queue.

For fan-out, publish to an **SNS topic** and subscribe one SQS queue per consumer: each team gets its own copy, its own retries and its own DLQ. **EventBridge** goes further: an event bus with rules that route events by their content (`detail-type: OrderPlaced`, `detail.totalCents > 10000`) to queues, functions or other services, plus a schema registry and archive/replay.

## Apache Kafka

Kafka is the partitioned log of [Ordering and partitions](../../reliability/ordering/), made durable and distributed. Messages are not deleted when consumed: they stay for a configured time (days, or forever), and each consumer group keeps its own position. A new consumer, or a fixed one, can rewind and process old messages again. With the `kafkajs` client:

```ts nocheck
import { Kafka } from 'kafkajs';

const kafka = new Kafka({ clientId: 'shop', brokers: ['localhost:9092'] });

const producer = kafka.producer({ idempotent: true });
await producer.connect();
await producer.send({
  topic: 'orders',
  messages: [{ key: 'A-1043', value: JSON.stringify({ type: 'OrderPlaced', orderId: 'A-1043' }) }],
});

const consumer = kafka.consumer({ groupId: 'invoices' });
await consumer.connect();
await consumer.subscribe({ topics: ['orders'], fromBeginning: true });
await consumer.run({
  eachMessage: async ({ partition, message }) => {
    await createInvoice(JSON.parse(message.value?.toString() ?? '{}')); // must be idempotent
  },
});
```

- The `key` picks the partition, so all events of `A-1043` stay in order. A consumer group shares the partitions among its members.
- The offset is committed after `eachMessage` finishes. A crash before the commit means the message is processed again: at-least-once.
- There is no per-message retry or DLQ. A message that keeps failing blocks its partition, so consumers catch the error and write the message to a retry or dead-letter topic themselves, then move on.
- Kafka also has clients maintained by Confluent (`@confluentinc/kafka-javascript`); the concepts are identical.

## RabbitMQ

RabbitMQ routes messages: producers publish to an **exchange**, and bindings decide which **queues** get a copy (by exact routing key, by pattern, or all of them). Consumers read queues and ack each message. With `amqplib`:

```ts nocheck
import amqp from 'amqplib';

const connection = await amqp.connect('amqp://localhost');
const channel = await connection.createChannel();
await channel.assertQueue('emails', { durable: true, arguments: { 'x-dead-letter-exchange': 'emails.dead' } });

channel.sendToQueue('emails', Buffer.from(JSON.stringify({ orderId: 'A-1043' })), {
  persistent: true,
  messageId: 'outbox-1',
});

await channel.prefetch(10);
await channel.consume('emails', async (message) => {
  if (!message) return;
  try {
    await sendConfirmation(JSON.parse(message.content.toString())); // must be idempotent
    channel.ack(message);
  } catch {
    channel.nack(message, false, false); // do not requeue: goes to the dead-letter exchange
  }
});
```

- `prefetch(10)` limits how many unacknowledged messages a consumer holds: backpressure, built in.
- `nack` without requeue sends the message to the dead-letter exchange. Retries with delay are usually built with a retry queue whose messages expire back into the main queue.
- Use **quorum queues** for durability in production; they also support a delivery limit for poison messages.

## How to choose

- **On AWS, with jobs and simple fan-out**: SQS + SNS, or EventBridge when routing by content matters. Nothing to operate.
- **Many consumers of the same events, replay, high throughput, ordered streams per key**: Kafka (self-hosted, or managed: Amazon MSK, Confluent Cloud). The most powerful, and the most to learn and run.
- **Flexible routing, task queues, request/reply, moderate volume**: RabbitMQ (self-hosted, or managed: Amazon MQ, CloudAMQP).
- **A small system with a Postgres database**: a job queue in Postgres (pg-boss, Graphile Worker, or the outbox table itself) can be enough, with one system less to run.

Choose by the guarantees you need (replay? order per key? routing?) and by what your team can operate, not by popularity.

## Common mistakes

- **Expecting one broker's features in another.** SQS has no replay; Kafka has no per-message DLQ; RabbitMQ classic queues forget messages once acked. Check before you design around a feature.
- **Auto-ack or auto-commit before the work.** Every client has a setting that acknowledges early. Make sure the ack comes after the work.
- **One SQS queue for several consumers that all need every message.** A queue splits messages between consumers. Fan out with SNS or EventBridge, one queue each.
- **Kafka for a simple job queue.** Partitions, offsets and consumer groups are a lot of machinery for "send these emails". A queue is simpler.
- **Forgetting the outbox.** Every broker has the dual-write problem with your database. The outbox works with all of them.

## Exercise

The shop needs three things: (1) confirmation emails sent by a pool of workers; (2) `OrderPlaced` consumed by invoicing, stock, analytics and a future recommendations service that must process the last 6 months of orders when it starts; (3) ledger entries per customer, applied strictly in order. The shop runs on AWS. What would you use for each, and why?

<details>
<summary>Solution</summary>

1. **An SQS queue** with a DLQ. Competing workers, visibility timeout, redrive policy: exactly the job queue of [Queues and workers](../../basics/queues-and-workers/), with nothing to operate.
2. **Kafka** (Amazon MSK) with 6 months of retention, or **EventBridge with an archive** if the volume is moderate. The key requirement is replay for a consumer that does not exist yet; SNS + SQS cannot do it, because SQS keeps messages at most 14 days and deletes them once consumed.
3. **An SQS FIFO queue** with `MessageGroupId` set to the customer id, or a Kafka topic keyed by customer id. Both keep order per customer while different customers are processed in parallel. Consumers should still check versions, as in [Idempotent consumers](../../reliability/idempotency/), in case a producer sends out of order.

In all three, producers publish through an outbox and consumers are idempotent: the broker changes, those two rules do not.

</details>

## Further reading

- [Ordering and partitions](../../reliability/ordering/)
- [Transactional outbox](../../reliability/outbox/)
- [Amazon SQS dead-letter queues (AWS docs)](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html)
- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [RabbitMQ tutorials](https://www.rabbitmq.com/tutorials)
