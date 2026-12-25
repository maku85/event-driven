---
title: Broker nella pratica
description: Come le idee di questo topic si ritrovano in Amazon SQS, SNS ed EventBridge, Apache Kafka e RabbitMQ, con il codice client per ciascuno e come scegliere.
sidebar:
  order: 12
---

## Cosa e perché

Le lezioni precedenti simulavano una coda e un log partizionato in memoria, così ogni passo si poteva mostrare e verificare. I sistemi reali usano un **broker**: un server (o un servizio gestito) che conserva i messaggi in modo durevole e li consegna ai consumer. I concetti sono gli stessi ovunque (ack, retry, dead letter, partizioni, fan-out), ma ogni broker li chiama in modo diverso e fa compromessi diversi.

Questa lezione ritrova i concetti nelle tre famiglie che incontrerai più spesso: **Amazon SQS/SNS/EventBridge** (code e instradamento gestiti su AWS), **Apache Kafka** (un log partizionato e rileggibile) e **RabbitMQ** (un router di messaggi flessibile). Gli esempi di codice non vengono eseguiti dai controlli di questo sito: servono un broker in esecuzione o un account AWS. Controlla la documentazione aggiornata della libreria client prima di usarli.

## I concetti, a confronto

| Concetto (lezione) | Amazon SQS / SNS / EventBridge | Apache Kafka | RabbitMQ |
|---|---|---|---|
| Coda, consumer in competizione ([Code e worker](../../basics/queues-and-workers/)) | coda SQS | consumer group su un topic | coda con più consumer |
| Fan-out a più iscritti | topic SNS → una coda SQS per iscritto; regole EventBridge | ogni consumer group legge tutto il topic | exchange fanout o topic → una coda per iscritto |
| Acknowledgement | `DeleteMessage` | commit dell'offset | `ack` |
| Riconsegna del lavoro senza ack | visibility timeout | il consumer riparte dall'ultimo offset confermato | messaggio rimesso in coda quando il canale del consumer si chiude |
| Limite ai retry + DLQ ([Retry, backoff e dead-letter queue](../../reliability/retries-and-dlq/)) | redrive policy, `maxReceiveCount` | per convenzione: un topic di retry e uno di dead letter, nel tuo codice | dead-letter exchange; limite di consegne sulle quorum queue |
| Ordine per chiave ([Ordinamento e partizioni](../../reliability/ordering/)) | coda FIFO, `MessageGroupId` | chiave del messaggio → partizione | una coda, un consumer (single active consumer) |
| Deduplicazione ([Garanzie di consegna](../../reliability/delivery-guarantees/)) | coda FIFO, id di deduplicazione per 5 minuti | producer idempotente (retry di un invio) | nessuna integrata |
| Conservare e rileggere i messaggi vecchi | archive e replay di EventBridge; SQS conserva fino a 14 giorni, senza replay | messaggi conservati per tempo o dimensione; ogni consumer può tornare indietro | stream (un log, da RabbitMQ 3.9); le code classiche cancellano all'ack |

Qualunque sia il broker: la consegna è at-least-once, quindi i consumer devono essere [idempotenti](../../reliability/idempotency/), e i producer che scrivono su un database dovrebbero pubblicare tramite un [outbox](../../reliability/outbox/).

## Amazon SQS, SNS ed EventBridge

SQS è la coda di [Code e worker](../../basics/queues-and-workers/), gestita da AWS: nessun server, si paga a richiesta. Un worker con l'AWS SDK per JavaScript v3:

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

- `WaitTimeSeconds: 20` è il **long polling**: la chiamata aspetta fino a 20 secondi un messaggio invece di tornare subito vuota. Riduce costi e latenza.
- `DeleteMessage` è l'ack, inviato dopo il lavoro. La dead-letter queue è una seconda coda indicata nella redrive policy della prima, con `maxReceiveCount`.
- Una coda **FIFO** (nome che finisce in `.fifo`) mantiene l'ordine per `MessageGroupId` e scarta i duplicati con lo stesso `MessageDeduplicationId` entro 5 minuti, con un throughput più basso di una coda standard.

Per il fan-out, pubblica su un **topic SNS** e iscrivi una coda SQS per ogni consumer: ogni team riceve la sua copia, con i suoi retry e la sua DLQ. **EventBridge** va oltre: un event bus con regole che instradano gli eventi in base al contenuto (`detail-type: OrderPlaced`, `detail.totalCents > 10000`) verso code, funzioni o altri servizi, più uno schema registry e archive/replay.

## Apache Kafka

Kafka è il log partizionato di [Ordinamento e partizioni](../../reliability/ordering/), reso durevole e distribuito. I messaggi non vengono cancellati quando vengono consumati: restano per un tempo configurato (giorni, o per sempre), e ogni consumer group tiene la sua posizione. Un consumer nuovo, o corretto, può tornare indietro ed elaborare di nuovo i messaggi vecchi. Con il client `kafkajs`:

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

- La `key` sceglie la partizione, così tutti gli eventi di `A-1043` restano in ordine. Un consumer group divide le partizioni tra i suoi membri.
- L'offset viene confermato dopo che `eachMessage` ha finito. Un crash prima della conferma significa che il messaggio viene elaborato di nuovo: at-least-once.
- Non ci sono retry o DLQ per singolo messaggio. Un messaggio che continua a fallire blocca la sua partizione, quindi i consumer catturano l'errore e scrivono da sé il messaggio in un topic di retry o di dead letter, poi vanno avanti.
- Kafka ha anche client mantenuti da Confluent (`@confluentinc/kafka-javascript`); i concetti sono identici.

## RabbitMQ

RabbitMQ instrada i messaggi: i producer pubblicano su un **exchange**, e i binding decidono quali **code** ricevono una copia (per routing key esatta, per pattern, o tutte). I consumer leggono le code e fanno l'ack di ogni messaggio. Con `amqplib`:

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

- `prefetch(10)` limita quanti messaggi senza ack tiene un consumer: backpressure integrata.
- `nack` senza requeue manda il messaggio al dead-letter exchange. I retry con ritardo di solito si costruiscono con una coda di retry i cui messaggi scadono e tornano nella coda principale.
- In produzione usa le **quorum queue** per la durabilità; supportano anche un limite di consegne per i messaggi velenosi.

## Come scegliere

- **Su AWS, con job e fan-out semplice**: SQS + SNS, oppure EventBridge quando conta instradare per contenuto. Niente da gestire.
- **Molti consumer degli stessi eventi, replay, throughput alto, stream ordinati per chiave**: Kafka (installato da te, o gestito: Amazon MSK, Confluent Cloud). Il più potente, e quello con più da imparare e da gestire.
- **Instradamento flessibile, code di task, request/reply, volumi moderati**: RabbitMQ (installato da te, o gestito: Amazon MQ, CloudAMQP).
- **Un sistema piccolo con un database Postgres**: una coda di job in Postgres (pg-boss, Graphile Worker, o la tabella outbox stessa) può bastare, con un sistema in meno da gestire.

Scegli in base alle garanzie che ti servono (replay? ordine per chiave? instradamento?) e a quello che il tuo team sa gestire, non in base alla popolarità.

## Errori comuni

- **Aspettarsi le funzioni di un broker in un altro.** SQS non ha replay; Kafka non ha DLQ per messaggio; le code classiche di RabbitMQ dimenticano i messaggi dopo l'ack. Verifica prima di progettare attorno a una funzione.
- **Auto-ack o auto-commit prima del lavoro.** Ogni client ha un'impostazione che conferma in anticipo. Assicurati che l'ack arrivi dopo il lavoro.
- **Una coda SQS per più consumer che hanno bisogno di ogni messaggio.** Una coda divide i messaggi tra i consumer. Fai fan-out con SNS o EventBridge, una coda per ciascuno.
- **Kafka per una semplice coda di job.** Partizioni, offset e consumer group sono molta macchina per "invia queste email". Una coda è più semplice.
- **Dimenticare l'outbox.** Ogni broker ha il problema della doppia scrittura con il tuo database. L'outbox funziona con tutti.

## Esercizio

Il negozio ha bisogno di tre cose: (1) email di conferma inviate da un gruppo di worker; (2) `OrderPlaced` consumato da fatturazione, magazzino, analytics e da un futuro servizio di raccomandazioni che, quando parte, deve elaborare gli ordini degli ultimi 6 mesi; (3) voci di registro contabile per cliente, applicate rigorosamente in ordine. Il negozio gira su AWS. Cosa useresti per ciascuna, e perché?

<details>
<summary>Soluzione</summary>

1. **Una coda SQS** con una DLQ. Worker in competizione, visibility timeout, redrive policy: esattamente la coda di job di [Code e worker](../../basics/queues-and-workers/), senza nulla da gestire.
2. **Kafka** (Amazon MSK) con 6 mesi di conservazione, oppure **EventBridge con un archive** se il volume è moderato. Il requisito chiave è il replay per un consumer che ancora non esiste; SNS + SQS non può farlo, perché SQS conserva i messaggi al massimo 14 giorni e li cancella una volta consumati.
3. **Una coda SQS FIFO** con `MessageGroupId` uguale all'id del cliente, oppure un topic Kafka con chiave l'id del cliente. Entrambi mantengono l'ordine per cliente mentre clienti diversi vengono elaborati in parallelo. I consumer dovrebbero comunque controllare le versioni, come in [Consumer idempotenti](../../reliability/idempotency/), nel caso un producer invii fuori ordine.

In tutti e tre i casi i producer pubblicano tramite un outbox e i consumer sono idempotenti: il broker cambia, queste due regole no.

</details>

## Approfondimenti

- [Ordinamento e partizioni](../../reliability/ordering/)
- [Transactional outbox](../../reliability/outbox/)
- [Amazon SQS dead-letter queues (documentazione AWS, in inglese)](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html)
- [Documentazione di Apache Kafka (in inglese)](https://kafka.apache.org/documentation/)
- [Tutorial di RabbitMQ (in inglese)](https://www.rabbitmq.com/tutorials)
