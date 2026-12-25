---
title: Garanzie di consegna
description: At-most-once, at-least-once e il mito dell'exactly-once - da dove vengono i duplicati e i messaggi persi, dal lato del consumer e dal lato del producer.
sidebar:
  order: 4
---

## Cosa e perché

Ogni sistema di messaggi fa una promessa sulla consegna, e la promessa non è mai "ogni messaggio viene gestito esattamente una volta". Le reti perdono pacchetti, i processi vanno in crash, i timeout scattano mentre l'altra parte sta ancora lavorando. Tra due macchine non puoi distinguere "è fallito" da "ha funzionato ma la risposta si è persa". Quindi ogni sistema sceglie quale errore preferisce:

- **at-most-once**: un messaggio viene gestito una volta o mai. I messaggi possono andare **persi**, mai duplicati.
- **at-least-once**: un messaggio viene gestito una o più volte. I messaggi non vanno mai persi, ma possono essere **duplicati**.
- **exactly-once**: quello che tutti vogliono, e che nessun sistema offre da solo da un capo all'altro.

Sapere quale garanzia hai, e da dove vengono i duplicati, decide come scrivi ogni consumer.

<details>
<summary>Setup: la coda di Code e worker</summary>

```ts setup
// The in-memory queue built in "Queues and workers": receive hides a message for visibilityTimeout
// seconds, ack deletes it, and an unacknowledged message becomes visible again.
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
```

È la coda di [Code e worker](../../basics/queues-and-workers/), invariata. Il tempo è un numero di secondi passato come `now`.

</details>

## Esempio minimo: decide il consumer

Lo stesso job email, lo stesso crash, due ordini diversi delle operazioni. Il worker va in crash nel momento peggiore: tra i due passi.

```ts
type EmailJob = { orderId: string };

const sent: string[] = [];

function sendEmail(job: EmailJob): void {
  sent.push(job.orderId);
}

function runWorker(queue: MessageQueue<EmailJob>, now: number, ackFirst: boolean, crash: boolean): void {
  const received = queue.receive(now);
  if (!received) return;
  if (ackFirst) {
    queue.ack(received.id);
    if (crash) return; // the process dies here
    sendEmail(received.body);
  } else {
    sendEmail(received.body);
    if (crash) return; // the process dies here
    queue.ack(received.id);
  }
}

const atMostOnce = new MessageQueue<EmailJob>(30);
atMostOnce.send({ orderId: 'A-1043' });
runWorker(atMostOnce, 0, true, true);
runWorker(atMostOnce, 60, true, false);
console.log(sent, atMostOnce.depth()); // [] 0

sent.length = 0;
const atLeastOnce = new MessageQueue<EmailJob>(30);
atLeastOnce.send({ orderId: 'A-1043' });
runWorker(atLeastOnce, 0, false, true);
runWorker(atLeastOnce, 60, false, false);
console.log(sent, atLeastOnce.depth()); // [ 'A-1043', 'A-1043' ] 0
```

- **Prima l'ack** (at-most-once): il messaggio sparisce prima del lavoro. Dopo il crash non resta nulla da ritentare, e il cliente non riceve l'email. Nessuno se ne accorge.
- **Prima il lavoro** (at-least-once): il messaggio sopravvive al crash, torna dopo il visibility timeout, e l'email viene inviata **due volte**.

La maggior parte dei sistemi sceglie at-least-once, perché un pagamento o un ordine perso è peggio di un duplicato che il codice può riconoscere. At-most-once è accettabile per dati in cui un buco non conta: campioni di metriche, posizioni in tempo reale su una mappa, notifiche "l'utente sta scrivendo".

## I duplicati arrivano anche dal producer

Il consumer non è l'unica fonte di duplicati. Un producer che invia un messaggio e non riceve risposta (un timeout) non può sapere se la coda l'ha salvato. Se rinuncia, il messaggio può andare perso; se ritenta, può essere salvato due volte:

```ts
const payments = new MessageQueue<{ orderId: string; amountCents: number }>(30);

function sendWithRetry(body: { orderId: string; amountCents: number }, firstAttemptTimesOut: boolean): void {
  payments.send(body); // the queue stores it...
  if (firstAttemptTimesOut) {
    console.log('send timed out, retrying'); // ...but the answer is lost on the way back
    payments.send(body);
  }
}

sendWithRetry({ orderId: 'A-1044', amountCents: 4250 }, true);
console.log(payments.receive(0)?.body, payments.receive(0)?.body);
// send timed out, retrying
// { orderId: 'A-1044', amountCents: 4250 } { orderId: 'A-1044', amountCents: 4250 }
```

I due messaggi hanno id diversi, perché la coda ne ha dato uno a ogni `send`. Il consumer non può distinguerli con l'id della coda: gli serve un id scelto dal **producer**, uguale in ogni retry, o una chiave di business come l'id dell'ordine. Alcune code deduplicano su un id di questo tipo per una breve finestra (le code FIFO di SQS per 5 minuti, il producer idempotente di Kafka per i retry dello stesso invio), e questo elimina questa fonte di duplicati, ma non quella dal lato del consumer.

## Il mito dell'exactly-once

Quando un prodotto dice "exactly-once", leggi le note in piccolo. Di solito significa una di queste cose:

- **Exactly-once dentro un solo sistema.** Kafka può leggere, elaborare e scrivere messaggi dentro Kafka in un'unica transazione. Appena il tuo consumer invia un'email o chiama un'API di pagamento, è di nuovo fuori da quella transazione.
- **Deduplicazione per una finestra di tempo.** Il broker scarta una seconda copia con lo stesso id se arriva entro qualche minuto. Una riconsegna dopo un crash un'ora più tardi non è coperta.
- **At-least-once più elaborazione idempotente.** I messaggi possono arrivare due volte, ma gestirne uno due volte ha lo stesso effetto che gestirlo una volta. È l'unica forma che funziona da un capo all'altro, ed è compito del **tuo** codice: [Consumer idempotenti](../idempotency/).

Quindi la regola pratica è: configura la consegna at-least-once, e rendi idempotente ogni consumer.

## Quale garanzia ho?

| Configurazione | Garanzia |
|---|---|
| Bus in memoria, il processo può andare in crash | at-most-once |
| Coda, ack prima del lavoro (o auto-ack alla ricezione) | at-most-once |
| Coda, ack dopo il lavoro | at-least-once |
| Il producer ritenta dopo un timeout | at-least-once dal lato del producer |
| At-least-once + consumer idempotente | di fatto una volta |

Attenzione alle impostazioni di **auto-ack**: alcune librerie client confermano i messaggi appena ricevuti o appena parte il tuo handler. Questo trasforma in silenzio una coda at-least-once in una at-most-once.

## Errori comuni

- **Credere all'"exactly-once" del broker.** Copre il broker, non il tuo database, le tue email o le API che chiami.
- **Auto-ack di default.** Controlla quando la tua libreria client conferma. Se lo fa alla ricezione, un crash perde messaggi.
- **Deduplicare sull'id del messaggio assegnato dal broker.** Un retry del producer crea un nuovo id. Deduplica su un id scelto dal producer, o su una chiave di business.
- **At-most-once per dati importanti.** Perdere un ordine o un pagamento in silenzio è peggio che gestirlo due volte.
- **Considerare rari i duplicati.** Deploy, crash, timeout e problemi di rete li causano tutti. In un sistema trafficato succedono ogni giorno.

## Esercizio

Rendi `sendEmail` sicura contro i duplicati: ricorda gli id degli ordini già gestiti e salta una seconda email per lo stesso ordine. Esegui di nuovo lo scenario at-least-once.

<details>
<summary>Soluzione</summary>

```ts
const handled = new Set<string>();
const sentOnce: string[] = [];

function sendEmailOnce(job: EmailJob): void {
  if (handled.has(job.orderId)) return;
  sentOnce.push(job.orderId);
  handled.add(job.orderId);
}

const retried = new MessageQueue<EmailJob>(30);
retried.send({ orderId: 'A-1045' });
for (const now of [0, 60]) {
  const received = retried.receive(now);
  if (!received) continue;
  sendEmailOnce(received.body);
  if (now === 0) continue; // crash before ack on the first delivery
  retried.ack(received.id);
}
console.log(sentOnce); // [ 'A-1045' ]
```

La consegna duplicata succede ancora; il suo effetto no. Questo `Set` vive in memoria, quindi un riavvio lo dimentica, e l'email e il segno "gestito" sono due passi separati che un crash può dividere. La prossima lezione salva il segno nel database, nella stessa transazione del lavoro.

</details>

## Approfondimenti

- [Code e worker](../../basics/queues-and-workers/)
- [Consumer idempotenti](../idempotency/)
- [You cannot have exactly-once delivery (Tyler Treat, in inglese)](https://bravenewgeek.com/you-cannot-have-exactly-once-delivery/)
