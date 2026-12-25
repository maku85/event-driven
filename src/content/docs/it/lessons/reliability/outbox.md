---
title: Transactional outbox
description: Salvare una modifica e l'evento che la annuncia in un'unica transazione del database, poi pubblicare da una tabella outbox, così che un crash non possa mai lasciare l'una senza l'altro.
sidebar:
  order: 7
---

## Cosa e perché

Effettuare un ordine significa due scritture: salvare l'ordine nel database, e pubblicare `OrderPlaced` nella coda. Vanno a due sistemi diversi, e non esiste una transazione che li copra entrambi. In qualunque ordine le fai, un crash tra le due lascia il sistema sbagliato:

- **prima salva, poi pubblica**: il processo muore dopo il commit. L'ordine esiste, ma niente email, niente fattura, niente riserva della merce, mai.
- **prima pubblica, poi salva**: il salvataggio fallisce (un vincolo, un deadlock). Il servizio fatture fattura un ordine che non esiste.

È il **problema della doppia scrittura** (dual write). Il **transactional outbox** lo risolve trasformando la seconda scrittura in una riga nello **stesso database**: l'ordine e una riga "evento da pubblicare" vengono salvati in un'unica transazione. Un processo separato, il **relay**, legge la tabella outbox e pubblica le righe nella coda. O esistono sia l'ordine sia il suo evento, o nessuno dei due.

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

Le tabelle, in [PGlite](https://pglite.dev/):

```ts
import { PGlite } from '@electric-sql/pglite';

type OutboxMessage = { messageId: string; type: string; payload: unknown };

const db = new PGlite();
const queue = new MessageQueue<OutboxMessage>(30);
const ready = db.exec(`
  CREATE TABLE orders (id text PRIMARY KEY, customer text NOT NULL, total_cents integer NOT NULL);
  CREATE TABLE outbox (
    id serial PRIMARY KEY,
    type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    published_at timestamptz
  );
`);
```

## Prima salvare, poi pubblicare, perde eventi

```ts
function placeOrderNaive(id: string, customer: string, totalCents: number, crash: boolean): Promise<void> {
  return db.query('INSERT INTO orders VALUES ($1, $2, $3)', [id, customer, totalCents]).then(() => {
    if (crash) return; // the process dies between the two writes
    queue.send({ messageId: `order-${id}`, type: 'OrderPlaced', payload: { id, totalCents } });
  });
}

const naive = ready
  .then(() => placeOrderNaive('A-1043', 'luca@example.com', 2490, true))
  .then(() => db.query<{ count: number }>('SELECT count(*)::int AS count FROM orders'))
  .then((result) => console.log(`orders: ${result.rows[0].count}, messages in queue: ${queue.depth()}`));
// orders: 1, messages in queue: 0
```

L'ordine è salvato e il suo evento è perso. Niente lo ritenterà mai, perché niente ricorda che era dovuto. Ogni esempio di questa pagina parte dalla promise del precedente, così le istruzioni girano nell'ordine in cui le leggi.

## Esempio minimo: l'outbox

```ts
function placeOrder(id: string, customer: string, totalCents: number, now: Date): Promise<void> {
  return db.transaction((tx) =>
    tx
      .query('INSERT INTO orders VALUES ($1, $2, $3)', [id, customer, totalCents])
      .then(() =>
        tx.query('INSERT INTO outbox (type, payload, created_at) VALUES ($1, $2, $3)', [
          'OrderPlaced',
          { id, customer, totalCents },
          now,
        ]),
      )
      .then(() => undefined),
  );
}

const saved = naive
  .then(() => placeOrder('A-1044', 'marta@example.com', 4250, new Date('2026-03-02T09:00:00Z')))
  .then(() => placeOrder('A-1045', 'anna@example.com', 1890, new Date('2026-03-02T09:00:05Z')))
  .then(() => db.query('SELECT id, type, published_at FROM outbox ORDER BY id'))
  .then((result) => console.log(result.rows));
// [
//   { id: 1, type: 'OrderPlaced', published_at: null },
//   { id: 2, type: 'OrderPlaced', published_at: null }
// ]
```

- L'ordine e la sua riga di outbox fanno commit insieme. Se la transazione fallisce, non esiste nessuno dei due; se riesce, l'evento è al sicuro, anche se il processo muore un microsecondo dopo.
- `placeOrder` non parla più con la coda. Salvare un ordine funziona anche mentre il broker è giù.
- `published_at` è vuoto: non è ancora stato inviato nulla. È il compito del relay.

## Il relay

Il relay è un ciclo (un processo separato, o un job in background nello stesso servizio) che legge in ordine le righe non pubblicate, le invia e le segna come pubblicate:

```ts
type OutboxRow = { id: number; type: string; payload: unknown };

function relayOnce(now: Date, crashAfterSend = false): Promise<number> {
  return db
    .query<OutboxRow>('SELECT id, type, payload FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 100')
    .then((result) => {
      for (const row of result.rows) {
        queue.send({ messageId: `outbox-${row.id}`, type: row.type, payload: row.payload });
      }
      if (crashAfterSend) return 0; // the relay dies before marking the rows
      const ids = result.rows.map((row) => row.id);
      return db.query('UPDATE outbox SET published_at = $1 WHERE id = ANY($2)', [now, ids]).then(() => ids.length);
    });
}

const relayed = saved
  .then(() => relayOnce(new Date('2026-03-02T09:00:10Z'), true))
  .then(() => relayOnce(new Date('2026-03-02T09:00:20Z')))
  .then((count) => {
    console.log(`marked ${count} rows as published`);
    const ids: string[] = [];
    for (let message = queue.receive(0); message; message = queue.receive(0)) ids.push(message.body.messageId);
    console.log(ids);
  });
// marked 2 rows as published
// [ 'outbox-1', 'outbox-2', 'outbox-1', 'outbox-2' ]
```

- La prima esecuzione ha inviato entrambi i messaggi ed è andata in crash prima dell'`UPDATE`. La seconda ha trovato le righe ancora non pubblicate e le ha inviate **di nuovo**.
- Quindi l'outbox dà una pubblicazione **at-least-once**: nessun evento va perso, ma alcuni possono essere inviati due volte. I consumer deduplicano su `messageId`, che è l'id della riga di outbox e resta uguale tra un invio e l'altro ([Consumer idempotenti](../idempotency/)). La tabella `processed_messages` dal lato del destinatario a volte si chiama **inbox**.
- Le righe vengono inviate in ordine di `id`, che per un solo producer nella maggior parte dei casi è l'ordine dei commit, quindi i consumer vedono gli eventi di un servizio più o meno nell'ordine in cui sono avvenuti. Un ordinamento rigoroso richiede più attenzione: [Ordinamento e partizioni](../ordering/).

## Il relay in produzione

- **Più istanze del relay**: blocca le righe che ciascuna prende, così due relay non inviano lo stesso blocco: `SELECT ... FOR UPDATE SKIP LOCKED` dentro una transazione. Oppure esegui un solo relay e riavvialo se muore.
- **Intervallo di polling**: un relay che interroga ogni secondo aggiunge fino a un secondo di ritardo. Di solito va bene; `LISTEN/NOTIFY` di Postgres può svegliarlo prima.
- **Pulizia**: cancella le righe pubblicate dopo qualche giorno, o la tabella cresce per sempre.
- **Change data capture**: invece del polling, strumenti come Debezium leggono il log delle transazioni del database e pubblicano ogni nuova riga di outbox. Nessun ritardo di polling, ma un sistema in più da gestire.

## Errori comuni

- **Pubblicare dentro la transazione.** Inviare alla coda prima del commit pubblica eventi di transazioni che possono ancora essere annullate. Pubblica solo da righe di outbox già confermate.
- **Un database separato per l'outbox.** Il punto è un'unica transazione. La tabella outbox sta nello stesso database dei dati che descrive.
- **Aspettarsi exactly-once dal relay.** Dopo un crash invia di nuovo. Dai a ogni messaggio un id stabile e rendi idempotenti i consumer.
- **Non cancellare mai le righe pubblicate.** La tabella cresce, e la query del relay rallenta. Pulisci con un job pianificato.
- **Nessun monitoraggio.** Un relay fermo è silenzioso: gli ordini vengono salvati, gli eventi si accumulano. Tieni d'occhio numero ed età delle righe non pubblicate: l'esercizio.

## Esercizio

Scrivi `outboxLag(now)` che restituisce il numero di righe non pubblicate e l'età in secondi della più vecchia. Inserisci l'ordine `A-1046` alle 09:01:00 senza eseguire il relay, e controlla il ritardo alle 09:01:45.

<details>
<summary>Soluzione</summary>

```ts
function outboxLag(now: Date): Promise<{ unpublished: number; oldestSeconds: number }> {
  return db
    .query<{ unpublished: number; oldest: Date | null }>(
      'SELECT count(*)::int AS unpublished, min(created_at) AS oldest FROM outbox WHERE published_at IS NULL',
    )
    .then(({ rows: [row] }) => ({
      unpublished: row.unpublished,
      oldestSeconds: row.oldest ? (now.getTime() - row.oldest.getTime()) / 1000 : 0,
    }));
}

relayed
  .then(() => placeOrder('A-1046', 'luca@example.com', 990, new Date('2026-03-02T09:01:00Z')))
  .then(() => outboxLag(new Date('2026-03-02T09:01:45Z')))
  .then(console.log);
// { unpublished: 1, oldestSeconds: 45 }
```

Manda un avviso sull'età, non solo sul numero: un negozio trafficato può avere sempre qualche riga non pubblicata, ma nessuna dovrebbe avere minuti. Questa query è l'equivalente, per l'outbox, della profondità della coda di [Code e worker](../../basics/queues-and-workers/).

</details>

## Approfondimenti

- [Consumer idempotenti](../idempotency/)
- [SQL: transazioni](https://maku85.github.io/sql/it/lessons/internals/transactions/)
- [Pattern: Transactional outbox (microservices.io, in inglese)](https://microservices.io/patterns/data/transactional-outbox.html)
