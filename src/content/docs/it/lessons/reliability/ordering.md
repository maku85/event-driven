---
title: Ordinamento e partizioni
description: Perché i consumer in competizione elaborano i messaggi fuori ordine, come partizionare per chiave mantiene l'ordine per entità pur scalando, e quanto costa.
sidebar:
  order: 8
---

## Cosa e perché

Un ordine passa per `OrderPlaced`, `OrderPaid`, `OrderShipped`. Un consumer che tiene lo stato dell'ordine deve vederli in quell'ordine: se gestisce `OrderPaid` dopo `OrderShipped`, la dashboard mostra un ordine spedito come "pagato", e a un cliente può arrivare un sollecito di pagamento per un ordine già in viaggio.

Ma [Code e worker](../../basics/queues-and-workers/) scalava aggiungendo worker che prendono messaggi in parallelo, e il lavoro in parallelo finisce in qualsiasi ordine. Non puoi avere insieme il pieno parallelismo e un ordine globale. Quello che puoi avere, e che serve alla maggior parte dei sistemi, è l'**ordine per chiave**: gli eventi di un ordine restano in sequenza, mentre ordini diversi vengono elaborati in parallelo. È quello che dà il **partizionamento**, ed è l'idea centrale di Kafka, Kinesis e dei message group delle code FIFO di SQS.

## I consumer in competizione perdono l'ordine

Due worker condividono una coda. Il worker 1 prende `OrderPlaced` ed è lento (invia un'email); il worker 2 prende i due messaggi successivi ed è veloce:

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

Gli eventi sono stati inviati nell'ordine giusto e la coda li ha distribuiti nell'ordine giusto, eppure lo stato finale è `OrderPlaced`: il primo evento, lento, ha finito per ultimo. Più worker lo fanno succedere più spesso, non meno.

## Esempio minimo: partizionare per chiave

Un **log partizionato** divide i messaggi in più liste ordinate, le **partizioni**. Ogni messaggio ha una **chiave**, e un hash della chiave sceglie la partizione, così tutti i messaggi con la stessa chiave finiscono nella stessa partizione, nell'ordine in cui sono stati scritti:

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

- Tutti e tre gli eventi di `A-1043` sono nella partizione 1, nell'ordine in cui sono stati aggiunti. Gli altri ordini sono altrove.
- L'ordine è mantenuto **dentro** una partizione, non tra partizioni: nulla dice se `A-1044:OrderPaid` viene gestito prima o dopo `A-1043:OrderPlaced`, e non serve.
- Kafka funziona così (con l'hash murmur2); un messaggio senza chiave viene distribuito tra le partizioni, senza garanzia d'ordine.

## Consumer group: un consumer per partizione

La regola che mantiene l'ordine: **ogni partizione è letta da un solo consumer alla volta**, in sequenza. I consumer si dividono il lavoro spartendosi le partizioni (un **consumer group** in Kafka):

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

Ogni ordine finisce nel suo stato più recente, qualunque sia la velocità di ciascun consumer, perché gli eventi di un ordine vengono gestiti uno dopo l'altro da un solo consumer. Ogni consumer ricorda, per partizione, la posizione (**offset**) dell'ultimo messaggio gestito, così dopo un riavvio riprende da lì.

Il numero di partizioni è il limite del parallelismo: con 3 partizioni, un quarto consumer non ha nulla da leggere. Scegli il numero in base al throughput che ti aspetti, con margine per crescere.

## I costi

- **Un messaggio lento blocca la sua partizione.** Gli eventi successivi in quella partizione aspettano, compresi quelli di altri ordini che finiscono lì. Un messaggio velenoso ferma la partizione finché non viene saltato o mandato nella DLQ ([Retry, backoff e dead-letter queue](../retries-and-dlq/)).
- **Chiavi calde.** Se una chiave ha la maggior parte del traffico (un cliente enorme, un prodotto popolare), la sua partizione è sovraccarica mentre le altre sono ferme. Scegli chiavi con molti valori usati in modo uniforme.
- **Cambiare il numero di partizioni sposta le chiavi.** `hash % 3` e `hash % 4` mettono la maggior parte delle chiavi in partizioni diverse; durante il cambio, i vecchi eventi di un ordine possono stare in una partizione e i nuovi in un'altra: vedi l'esercizio.
- **L'ordine dipende anche dal producer.** Se due servizi scrivono eventi per lo stesso ordine, o un producer ritenta un invio fallito dopo che uno successivo è riuscito, il log può essere già fuori ordine. Un solo responsabile per entità, e producer idempotenti, lo evitano.

Quando l'ordine rigoroso costa troppo, rendi i consumer tolleranti al disordine: il controllo di versione di [Consumer idempotenti](../idempotency/) ignora gli eventi più vecchi di quanto salvato, in qualunque ordine arrivino.

## Errori comuni

- **Aspettarsi un ordine globale.** Le partizioni danno l'ordine per chiave. Se ti serve un ordine tra chiavi, ti serve una sola partizione, e perdi il parallelismo.
- **Scegliere la chiave per abitudine.** La chiave deve essere l'entità i cui eventi devono restare in ordine: l'id dell'ordine per gli eventi degli ordini, l'id del conto per le voci di un registro contabile.
- **Più consumer per partizione.** Riporta la corsa del primo esempio. Un consumer per partizione, più partizioni per più velocità.
- **Ignorare una partizione bloccata.** Il lag di un consumer che cresce su una partizione mentre le altre sono a zero indica un messaggio velenoso o una chiave calda. Monitora il lag per partizione.
- **Aggiungere partizioni alla leggera.** Rimappa le chiavi. Pianifica il numero all'inizio, oppure svuota e passa al nuovo numero con attenzione.

## Esercizio

Stampa la partizione degli ordini da `A-1043` a `A-1047` con 3 partizioni e con 4. Quanti ordini cambiano partizione?

<details>
<summary>Soluzione</summary>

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

Due ordini su cinque si spostano. Un evento di `A-1043` scritto dopo il cambio va nella partizione 2 e può essere gestito prima dei suoi eventi più vecchi ancora in attesa nella partizione 1. I sistemi che devono crescere senza questo problema creano abbastanza partizioni all'inizio, oppure aspettano che le vecchie partizioni siano completamente consumate prima di scrivere con il nuovo numero.

</details>

## Approfondimenti

- [Consumer idempotenti](../idempotency/)
- [Broker nella pratica](../../patterns/brokers/)
- [Kafka introduction: topics and partitions (documentazione Apache Kafka, in inglese)](https://kafka.apache.org/intro)
