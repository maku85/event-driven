---
title: Code e worker
description: Come una coda di messaggi conserva il lavoro fuori dal processo, come più worker in competizione se lo dividono, e come ack e visibility timeout recuperano i messaggi dei worker andati in crash.
sidebar:
  order: 3
---

## Cosa e perché

Il bus in memoria di [Un event bus](../event-bus/) perde i suoi eventi in un crash, non può ritentare e funziona in un solo processo. Una **coda di messaggi** risolve tutti e tre i problemi: è un archivio di messaggi separato e durevole. I producer aggiungono messaggi; i **worker** (consumer) li prendono uno alla volta, fanno il lavoro, e solo allora dicono alla coda di cancellare il messaggio. Se un worker muore a metà, il messaggio è ancora nella coda e lo prende un altro worker.

Amazon SQS, RabbitMQ, Google Pub/Sub, Azure Service Bus e le code di job costruite su Redis o Postgres funzionano tutte con questa idea. Questa lezione costruisce una piccola coda in memoria con le stesse regole, così puoi osservare ogni passo. Il tempo è un numero di secondi passato come `now`, quindi l'output è lo stesso a ogni esecuzione.

## Esempio minimo

```ts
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

type EmailJob = { orderId: string; to: string };

const emails = new MessageQueue<EmailJob>(30);
emails.send({ orderId: 'A-1043', to: 'luca@example.com' });
emails.send({ orderId: 'A-1044', to: 'marta@example.com' });

const job = emails.receive(0);
if (job) {
  console.log(`sending confirmation for ${job.body.orderId} to ${job.body.to}`);
  emails.ack(job.id);
}
console.log(emails.depth()); // 1
```

- `send` conserva il messaggio. In una coda reale ora è su disco, replicato, e sopravvive a un crash del producer o dei server della coda.
- `receive` **non** cancella il messaggio: lo nasconde per `visibilityTimeout` secondi e lo restituisce.
- `ack` (acknowledge, "delete" in SQS) è il worker che dice "fatto". Solo allora il messaggio lascia la coda.

## Consumer in competizione

Più worker possono leggere la stessa coda. Ogni messaggio va a **uno** di loro, quindi aggiungere worker aumenta il throughput:

```ts
function work(worker: string, now: number): void {
  const received = emails.receive(now);
  if (!received) {
    console.log(`${worker}: queue empty`);
    return;
  }
  console.log(`${worker}: email for ${received.body.orderId}`);
  emails.ack(received.id);
}

emails.send({ orderId: 'A-1045', to: 'anna@example.com' });
emails.send({ orderId: 'A-1046', to: 'luca@example.com' });

work('worker-1', 1);
work('worker-2', 1);
work('worker-1', 2);
work('worker-2', 2);
// worker-1: email for A-1044
// worker-2: email for A-1045
// worker-1: email for A-1046
// worker-2: queue empty
```

È il pattern dei **competing consumers**: i worker non si coordinano, è la coda a distribuire i messaggi. È diverso dal bus, dove **ogni** listener riceveva **ogni** evento. Nei broker esistono entrambi i modelli: una coda dà ogni messaggio a un solo consumer; un topic (o "fan-out") dà una copia a ogni iscritto, e di solito ogni iscritto ha la sua coda dietro ([Broker nella pratica](../../patterns/brokers/)).

## Quando un worker va in crash: il visibility timeout

Perché nascondere il messaggio invece di cancellarlo in `receive`? Perché il worker può morire prima di finire. Guarda un worker che prende un messaggio e non lo conferma mai:

```ts
const invoices = new MessageQueue<{ orderId: string }>(30);
invoices.send({ orderId: 'A-1043' });

const taken = invoices.receive(100);
console.log(`worker-1 took ${taken?.id} and crashed`); // worker-1 took m1 and crashed

console.log(invoices.receive(110)); // undefined
const again = invoices.receive(131);
console.log(again);
// { id: 'm1', body: { orderId: 'A-1043' }, receiveCount: 2 }
```

- Al secondo 110 il messaggio è ancora nascosto: la coda suppone che worker-1 ci stia lavorando.
- Al secondo 131 il timeout di 30 secondi è passato senza `ack`, quindi il messaggio torna visibile e lo prende un altro worker. `receiveCount: 2` dice che è una seconda consegna.

Scegli un timeout più lungo del job normale più lento. Troppo corto, e un worker lento ma sano vede il suo messaggio passato a un secondo worker mentre ci sta ancora lavorando: il job gira due volte. Troppo lungo, e i messaggi di un worker in crash aspettano a lungo prima che qualcun altro li prenda.

## Ack dopo il lavoro, mai prima

L'ordine tra "fai il lavoro" e "ack" decide cosa costa un crash:

- **Prima l'ack, poi il lavoro**: un crash dopo l'ack perde il messaggio. La fattura non viene mai creata, e nessuno lo sa.
- **Prima il lavoro, poi l'ack**: un crash dopo il lavoro ma prima dell'ack fa tornare il messaggio, e il lavoro gira **di nuovo**. La fattura può essere creata due volte.

Perdere lavoro in silenzio è quasi sempre peggio, quindi i worker fanno l'ack **dopo** il lavoro, e sono scritti in modo che gestire un messaggio due volte non faccia danni. Questo compromesso è l'argomento di [Garanzie di consegna](../../reliability/delivery-guarantees/) e [Consumer idempotenti](../../reliability/idempotency/).

## Le code assorbono i picchi

Una coda disaccoppia anche la **velocità**. Quando una newsletter porta 2.000 ordini in un minuto, il producer aggiunge 2.000 messaggi in pochi millisecondi, e i worker li prendono al ritmo che riescono a sostenere. La profondità della coda cresce e poi si svuota. Tieni d'occhio `depth()` (in SQS, `ApproximateNumberOfMessagesVisible`) e l'età del messaggio più vecchio: se continuano a crescere, aggiungi worker; se sono sempre vicini a zero, forse ne hai troppi.

## Errori comuni

- **Cancellare alla ricezione.** Un crash perde il messaggio. Ricevi, lavora, poi fai l'ack.
- **Un visibility timeout più corto del job.** Ai worker sani vengono sottratti i messaggi, e i job girano due volte. Misura il job normale più lento e aggiungi margine.
- **Credere che ogni messaggio venga elaborato una volta.** Con l'ack dopo il lavoro, le riconsegne sono normali: crash, timeout ed errori di rete le causano tutte. Progetta tenendone conto.
- **Dare per scontato l'ordine.** Con più worker, il messaggio 2 può finire prima del messaggio 1. La maggior parte delle code non promette nemmeno di distribuirli in ordine: vedi [Ordinamento e partizioni](../../reliability/ordering/).
- **Messaggi enormi.** Le code limitano la dimensione dei messaggi (256 KB in SQS). Metti i dati grandi in uno storage e invia un riferimento.

## Esercizio

I job lunghi hanno bisogno di più tempo del visibility timeout. Aggiungi un metodo `extendVisibility(id, now, seconds)` (in SQS: `ChangeMessageVisibility`) che nasconde il messaggio per altri `seconds` a partire da `now`. Mostra che un worker che estende al secondo 25 tiene ancora il suo messaggio al secondo 40.

<details>
<summary>Soluzione</summary>

```ts
class ExtendableQueue<T> extends MessageQueue<T> {
  extendVisibility(id: string, now: number, seconds: number): void {
    const message = this.messages.find((m) => m.id === id);
    if (message) message.visibleAt = now + seconds;
  }
}

const reports = new ExtendableQueue<{ month: string }>(30);
reports.send({ month: '2026-02' });
const report = reports.receive(0);
if (report) reports.extendVisibility(report.id, 25, 60);
console.log(reports.receive(40)); // undefined
console.log(reports.receive(86)?.receiveCount); // 2
```

Il worker tiene il messaggio finché continua a estendere, per esempio ogni 20 secondi mentre il job gira; se va in crash, l'estensione scade e il messaggio torna. Le code reali limitano il totale (12 ore in SQS), così un worker bloccato non può tenere un messaggio per sempre.

</details>

## Approfondimenti

- [Un event bus](../event-bus/)
- [Garanzie di consegna](../../reliability/delivery-guarantees/)
- [Amazon SQS visibility timeout (documentazione AWS, in inglese)](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html)
