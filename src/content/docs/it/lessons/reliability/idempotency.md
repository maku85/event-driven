---
title: Consumer idempotenti
description: Fare in modo che gestire un messaggio due volte abbia lo stesso effetto che gestirlo una volta - con chiavi uniche, una tabella dei messaggi elaborati nella stessa transazione e controlli di versione.
sidebar:
  order: 5
---

## Cosa e perché

Con la consegna at-least-once ([Garanzie di consegna](../delivery-guarantees/)) prima o poi ogni consumer riceve due volte lo stesso messaggio. Un'operazione è **idempotente** quando farla due volte ha lo stesso effetto che farla una volta. "Imposta lo stato dell'ordine a spedito" è idempotente; "aggiungi 24 punti fedeltà" no. Un **consumer idempotente** è uno la cui gestione di un messaggio è idempotente nel suo insieme, così i duplicati diventano innocui.

Ci sono tre modi comuni per arrivarci, dal più semplice: lasciare che una **chiave unica** rifiuti il secondo inserimento, **registrare l'id del messaggio** nella stessa transazione del lavoro, o **confrontare le versioni** così che messaggi vecchi o ripetuti non cambino nulla. Gli esempi usano [PGlite](https://pglite.dev/) (Postgres vero in Node), perché le garanzie vengono dalle transazioni e dai vincoli del database.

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

Le tabelle del negozio:

```ts
import { PGlite } from '@electric-sql/pglite';

const db = new PGlite();
const ready = db.exec(`
  CREATE TABLE invoices (order_id text PRIMARY KEY, amount_cents integer NOT NULL);
  CREATE TABLE loyalty (customer text PRIMARY KEY, points integer NOT NULL);
  CREATE TABLE processed_messages (message_id text PRIMARY KEY, processed_at timestamptz NOT NULL);
  INSERT INTO loyalty VALUES ('luca@example.com', 0);
`);
```

## Un duplicato raddoppia l'effetto

```ts
type PointsMessage = { messageId: string; customer: string; points: number };

function addPointsNaive(message: PointsMessage): Promise<unknown> {
  return db.query('UPDATE loyalty SET points = points + $1 WHERE customer = $2', [message.points, message.customer]);
}

function pointsOf(customer: string): Promise<number> {
  return db
    .query<{ points: number }>('SELECT points FROM loyalty WHERE customer = $1', [customer])
    .then((result) => result.rows[0].points);
}

const earned: PointsMessage = { messageId: 'msg-7', customer: 'luca@example.com', points: 24 };

const naive = ready
  .then(() => addPointsNaive(earned))
  .then(() => addPointsNaive(earned)) // the same message, delivered again
  .then(() => pointsOf('luca@example.com'))
  .then((points) => console.log(`points after a duplicate: ${points}`));
// points after a duplicate: 48
```

Luca ha guadagnato 24 punti e ne ha ricevuti 48. Ogni esempio di questa pagina parte dalla promise del precedente (`naive.then(...)`), così le istruzioni girano nell'ordine in cui le leggi.

## Esempio minimo: una chiave unica

Quando il messaggio crea qualcosa che ha una chiave naturale, lascia che il database rifiuti la seconda copia:

```ts
function createInvoice(orderId: string, amountCents: number): Promise<string> {
  return db
    .query('INSERT INTO invoices VALUES ($1, $2) ON CONFLICT (order_id) DO NOTHING', [orderId, amountCents])
    .then((result) => (result.affectedRows === 1 ? `invoice created for ${orderId}` : `duplicate for ${orderId}, ignored`));
}

const invoiced = naive
  .then(() => createInvoice('A-1043', 2490))
  .then(console.log)
  .then(() => createInvoice('A-1043', 2490))
  .then(console.log);
// invoice created for A-1043
// duplicate for A-1043, ignored
```

C'è una fattura per ordine, quindi `order_id` è la chiave primaria e il secondo inserimento non fa nulla. Non costa tabelle né codice in più: cercala per prima. Protegge anche dai duplicati del producer della lezione precedente, che hanno id di messaggio diversi ma lo stesso ordine.

## Registrare l'id del messaggio, nella stessa transazione

Aggiungere punti non ha una chiave naturale: due messaggi diversi possono dare entrambi 24 punti a Luca. Qui il consumer ricorda quali **id di messaggio** ha elaborato, nella stessa transazione del lavoro:

```ts
function addPoints(message: PointsMessage, now: Date): Promise<string> {
  return db.transaction((tx) =>
    tx
      .query('INSERT INTO processed_messages VALUES ($1, $2) ON CONFLICT DO NOTHING', [message.messageId, now])
      .then((claimed) => {
        if (claimed.affectedRows === 0) return `${message.messageId}: duplicate, skipped`;
        return tx
          .query('UPDATE loyalty SET points = points + $1 WHERE customer = $2', [message.points, message.customer])
          .then(() => `${message.messageId}: ${message.points} points added`);
      }),
  );
}

const queue = new MessageQueue<PointsMessage>(30);
queue.send({ messageId: 'msg-8', customer: 'luca@example.com', points: 10 });

function deliver(now: number, crashBeforeAck: boolean): Promise<void> {
  const received = queue.receive(now);
  if (!received) return Promise.resolve();
  return addPoints(received.body, new Date('2026-03-02T09:00:00Z')).then((outcome) => {
    console.log(`t=${now} ${outcome}`);
    if (!crashBeforeAck) queue.ack(received.id);
  });
}

const deduplicated = invoiced
  .then(() => deliver(0, true)) // worker crashes after the commit, before the ack
  .then(() => deliver(60, false)) // the queue delivers the message again
  .then(() => pointsOf('luca@example.com'))
  .then((points) => console.log(`points: ${points}, queue depth: ${queue.depth()}`));
// t=0 msg-8: 10 points added
// t=60 msg-8: duplicate, skipped
// points: 58, queue depth: 0
```

- L'inserimento in `processed_messages` e l'aggiornamento di `loyalty` fanno commit **insieme** o per niente. Se il worker andasse in crash a metà, entrambi verrebbero annullati e la riconsegna farebbe il lavoro come si deve.
- Il crash dell'esempio avviene dopo il commit e prima dell'ack: il duplicato più comune. Il messaggio riconsegnato trova il suo id già registrato e non cambia nulla.
- L'id del messaggio deve venire dal **producer** e restare lo stesso tra i retry, come ha mostrato la lezione precedente. L'id della coda (`m1`) non scoprirebbe un retry del producer.

La tabella cresce con ogni messaggio. Cancella le righe più vecchie del tempo massimo in cui può ancora arrivare un duplicato (spesso qualche giorno), con un job pianificato.

## Effetti fuori dal database

Il trucco della transazione funziona quando il lavoro sta nello stesso database di `processed_messages`. Inviare un'email, addebitare una carta o chiamare un altro servizio ne sono fuori, e nessuna transazione può coprire entrambi. Le opzioni, in ordine di preferenza:

- **Passare una chiave di idempotenza all'altro servizio.** Le API di pagamento come Stripe accettano un header `Idempotency-Key` e restituiscono il primo risultato per una chiave ripetuta. Usa l'id del messaggio.
- **Trasformare l'effetto in un messaggio a sé.** Registra "email da inviare" nel database nella stessa transazione, e lascia che un mittente separato la consegni: il [transactional outbox](../outbox/).
- **Accettare rari duplicati** dove sono innocui: una seconda email "il tuo ordine è stato spedito" è fastidiosa, non pericolosa.

## Errori comuni

- **Controllare, poi agire, in due passi.** Una `SELECT` "è già stato elaborato?" seguita dal lavoro permette a due worker di vedere entrambi "no" e fare entrambi il lavoro. Lascia decidere un vincolo unico, dentro la transazione.
- **Registrare l'id fuori dalla transazione.** Se l'id viene salvato e poi il lavoro fallisce (o viceversa), un crash li lascia disallineati. Stessa transazione, sempre.
- **Deduplicare sull'id del messaggio assegnato dal broker.** Cambia quando il producer ritenta. Usa un id scelto dal producer, o una chiave di business.
- **Incrementi dove basterebbe un'assegnazione.** `points = points + 24` non è idempotente; `status = 'shipped'` sì. Quando puoi, preferisci messaggi che dicono il risultato a messaggi che dicono la variazione.
- **Tenere gli id elaborati per sempre.** Falli scadere dopo la finestra dei duplicati, o la tabella cresce senza limite.

## Esercizio

I messaggi di stato dell'ordine hanno una `version` che cresce a ogni modifica dell'ordine. Scrivi `applyStatus(orderId, status, version)` che aggiorna l'ordine solo se la versione del messaggio è più recente di quella salvata, e restituisce cosa ha fatto. Applica le versioni 2, 2 (un duplicato) e 1 (un messaggio vecchio arrivato in ritardo) all'ordine `A-1044`, che parte dalla versione 1 con stato `paid`.

<details>
<summary>Soluzione</summary>

```ts
function applyStatus(orderId: string, status: string, version: number): Promise<string> {
  return db
    .query('UPDATE orders SET status = $1, version = $2 WHERE id = $3 AND version < $2', [status, version, orderId])
    .then((result) => (result.affectedRows === 1 ? `v${version} applied: ${status}` : `v${version} ignored`));
}

deduplicated
  .then(() => db.exec("CREATE TABLE orders (id text PRIMARY KEY, status text NOT NULL, version integer NOT NULL); INSERT INTO orders VALUES ('A-1044', 'paid', 1);"))
  .then(() => applyStatus('A-1044', 'shipped', 2))
  .then(console.log)
  .then(() => applyStatus('A-1044', 'shipped', 2))
  .then(console.log)
  .then(() => applyStatus('A-1044', 'paid', 1))
  .then(console.log);
// v2 applied: shipped
// v2 ignored
// v1 ignored
```

Una sola condizione gestisce i duplicati **e** i messaggi vecchi, senza tabelle in più: l'aggiornamento fa solo avanzare l'ordine. Richiede che il producer numeri le sue modifiche, cosa naturale quando l'ordine appartiene al servizio ordini: vedi [Ordinamento e partizioni](../ordering/).

</details>

## Approfondimenti

- [Garanzie di consegna](../delivery-guarantees/)
- [Transactional outbox](../outbox/)
- [Idempotent requests (documentazione API di Stripe, in inglese)](https://docs.stripe.com/api/idempotent_requests)
