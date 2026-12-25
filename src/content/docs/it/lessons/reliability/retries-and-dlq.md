---
title: Retry, backoff e dead-letter queue
description: Ritentare i fallimenti temporanei con backoff esponenziale e jitter, fermare i messaggi velenosi con una dead-letter queue, e mandarci subito gli errori permanenti.
sidebar:
  order: 6
---

## Cosa e perché

I consumer falliscono. Alcuni fallimenti sono **temporanei**: il servizio delle tasse si sta riavviando, il database ha avuto un deadlock, una chiamata di rete è andata in timeout. Riprovare poco dopo di solito funziona. Altri sono **permanenti**: il messaggio ha un importo negativo, si riferisce a un cliente che non esiste, o incontra un bug nel consumer. Riprovare dà lo stesso errore per sempre.

Una coda ritenta gratis: un messaggio senza ack torna dopo il visibility timeout ([Code e worker](../../basics/queues-and-workers/)). Questo gestisce i fallimenti temporanei, ma uno permanente diventa un **messaggio velenoso** (poison message), ritentato senza fine, che spreca worker e riempie i log. Le risposte sono un limite ai retry con una **dead-letter queue** (DLQ) per i messaggi che lo superano, e il **backoff**, così che i retry non martellino un servizio già in difficoltà.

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

## Esempio minimo: un limite ai retry e una dead-letter queue

La coda conta le consegne in `receiveCount`. Quando un messaggio è stato ricevuto `maxReceives` volte senza ack, la `receive` successiva lo sposta nella dead-letter queue invece di consegnarlo di nuovo (Amazon SQS la chiama redrive policy con `maxReceiveCount`):

```ts
type Charge = { orderId: string; amountCents?: number };

class RetryingQueue<T> extends MessageQueue<T> {
  readonly deadLetters: T[] = [];
  private maxReceives: number;

  constructor(visibilityTimeout: number, maxReceives: number) {
    super(visibilityTimeout);
    this.maxReceives = maxReceives;
  }

  override receive(now: number): Received<T> | undefined {
    for (;;) {
      const next = this.messages.find((m) => m.visibleAt <= now);
      if (!next || next.receiveCount < this.maxReceives) return super.receive(now);
      this.deadLetter(next.id);
      console.log(`${next.id} moved to the dead-letter queue after ${next.receiveCount} attempts`);
    }
  }

  deadLetter(id: string): void {
    const message = this.messages.find((m) => m.id === id);
    if (!message) return;
    this.deadLetters.push(message.body);
    this.ack(id);
  }

  retryLater(id: string, now: number, delaySeconds: number): void {
    const message = this.messages.find((m) => m.id === id);
    if (message) message.visibleAt = now + delaySeconds;
  }
}

function charge(body: Charge): void {
  if (body.amountCents === undefined) throw new Error(`no amount in ${body.orderId}`);
  console.log(`charged ${body.orderId}: ${body.amountCents}`);
}

const charges = new RetryingQueue<Charge>(30, 3);
charges.send({ orderId: 'A-1043', amountCents: 2490 });
charges.send({ orderId: 'A-1044' }); // a bug in the producer: no amount
charges.send({ orderId: 'A-1045', amountCents: 1890 });

for (const now of [0, 30, 60, 90]) {
  for (let received = charges.receive(now); received; received = charges.receive(now)) {
    try {
      charge(received.body);
      charges.ack(received.id);
    } catch (error) {
      console.log(`t=${now} attempt ${received.receiveCount} failed: ${(error as Error).message}`);
    }
  }
}
console.log(charges.depth(), charges.deadLetters);
// charged A-1043: 2490
// t=0 attempt 1 failed: no amount in A-1044
// charged A-1045: 1890
// t=30 attempt 2 failed: no amount in A-1044
// t=60 attempt 3 failed: no amount in A-1044
// m2 moved to the dead-letter queue after 3 attempts
// 0 [ { orderId: 'A-1044' } ]
```

- I due addebiti buoni passano subito; quello rotto non li blocca.
- Dopo tre tentativi falliti il messaggio rotto lascia la coda principale e aspetta nella DLQ, dove nulla lo elabora automaticamente.
- Senza il limite, `A-1044` tornerebbe ogni 30 secondi, per sempre.

Una DLQ è utile solo se qualcuno la guarda. Manda un avviso quando non è vuota, guarda i messaggi, correggi la causa (qui: il producer), e poi rimandali nella coda principale: lo fa l'esercizio.

## Backoff: aspettare di più dopo ogni fallimento

Ritentare ogni 30 secondi va bene per un messaggio velenoso, ma per un fallimento temporaneo i tempi contano. Se il servizio delle tasse è sovraccarico e ogni consumer ritenta subito, i retry lo tengono sovraccarico. Il **backoff esponenziale** raddoppia l'attesa dopo ogni fallimento, fino a un massimo:

```ts
function backoff(attempt: number, random: () => number, baseSeconds = 1, capSeconds = 60): number {
  return Math.round(random() * Math.min(capSeconds, baseSeconds * 2 ** attempt) * 100) / 100;
}

const noJitter = () => 1;
console.log([1, 2, 3, 4, 5, 6, 7].map((attempt) => backoff(attempt, noJitter)));
// [
//    2,  4,  8, 16,
//   32, 60, 60
// ]

const clientRandoms = [0.21, 0.67, 0.93];
console.log(clientRandoms.map((r) => backoff(3, () => r)));
// [ 1.68, 5.36, 7.44 ]
```

- Senza jitter, tutti i client falliti nello stesso momento ritentano nello stesso momento: dopo 2 s, poi 4 s, poi 8 s. Il servizio riceve tutta la folla insieme, ancora e ancora (il **thundering herd**).
- Con il **full jitter**, ogni client aspetta un tempo casuale tra 0 e il limite esponenziale: qui tre client al tentativo 3 ritentano a 1,68, 5,36 e 7,44 secondi, distribuiti. Nel codice reale passa `Math.random`; i valori fissi tengono stabile l'output di questa pagina.

Con una coda, applica il backoff cambiando quando il messaggio fallito torna visibile (in SQS: `ChangeMessageVisibility`), invece di dormire nel worker:

```ts
const taxCalls = new RetryingQueue<{ orderId: string }>(30, 5);
taxCalls.send({ orderId: 'A-1046' });
let taxServiceDownFor = 2; // the first two calls fail

for (let now = 0; now <= 10; now++) {
  const received = taxCalls.receive(now);
  if (!received) continue;
  if (taxServiceDownFor-- > 0) {
    const delay = backoff(received.receiveCount, noJitter);
    console.log(`t=${now} tax service unavailable, retry in ${delay}s`);
    taxCalls.retryLater(received.id, now, delay);
  } else {
    console.log(`t=${now} tax computed for ${received.body.orderId}`);
    taxCalls.ack(received.id);
  }
}
// t=0 tax service unavailable, retry in 2s
// t=2 tax service unavailable, retry in 4s
// t=6 tax computed for A-1046
```

Il worker è libero durante l'attesa e gestisce altri messaggi. Il limite su `receiveCount` vale comunque, quindi un servizio che resta giù prima o poi manda il messaggio nella DLQ invece di ritentare per sempre.

## Gli errori permanenti vanno subito nella DLQ

Ritentare un messaggio che non potrà mai riuscire ritarda solo l'avviso. Quando il consumer capisce che l'errore è permanente (validazione fallita, cliente sconosciuto, un `400` da un'altra API), manda subito il messaggio nella DLQ:

```ts
class PermanentError extends Error {}

function chargeOrReject(body: Charge): void {
  if (body.amountCents === undefined || body.amountCents <= 0) throw new PermanentError(`invalid amount in ${body.orderId}`);
  console.log(`charged ${body.orderId}: ${body.amountCents}`);
}

const strict = new RetryingQueue<Charge>(30, 5);
strict.send({ orderId: 'A-1047', amountCents: -100 });
const bad = strict.receive(0);
if (bad) {
  try {
    chargeOrReject(bad.body);
    strict.ack(bad.id);
  } catch (error) {
    if (error instanceof PermanentError) strict.deadLetter(bad.id);
    console.log(`${(error as Error).message}, dead-lettered: ${strict.deadLetters.length}`);
  }
}
// invalid amount in A-1047, dead-lettered: 1
```

Tutto il resto (timeout, `5xx`, errori di connessione, eccezioni sconosciute) è trattato come temporaneo e ritentato con backoff. Nel dubbio, ritenta: il limite lo fermerà.

## Errori comuni

- **Nessun limite ai retry.** Un messaggio velenoso gira all'infinito. Configura sempre un massimo e una DLQ.
- **Una DLQ che nessuno guarda.** I messaggi lì dentro sono lavoro non fatto: rimborsi non emessi, email non inviate. Manda un avviso quando non è vuota.
- **Ritentare subito, senza backoff.** Trasforma un servizio in difficoltà in un servizio morto. Usa il backoff esponenziale, con jitter.
- **Dormire dentro il worker.** Un worker che dorme 60 secondi tiene il messaggio e non fa altro. Rendi invece il messaggio visibile più tardi.
- **Ritentare lavoro non idempotente.** Ogni retry è una consegna duplicata: il consumer deve essere [idempotente](../idempotency/).
- **Retry a ogni livello.** Il client HTTP ritenta 3 volte, il worker 3, la coda 5: un fallimento diventa 45 chiamate. Ritenta in un solo punto.

## Esercizio

Il bug del producer è corretto e l'importo mancante di `A-1044` è 4250. Scrivi `redrive(queue, fix)` che sposta ogni messaggio dalla DLQ alla coda principale, applicando a ciascuno una funzione `fix`, ed elabora ancora una volta la coda principale.

<details>
<summary>Soluzione</summary>

```ts
function redrive<T>(queue: RetryingQueue<T>, fix: (body: T) => T): void {
  for (const body of queue.deadLetters.splice(0)) queue.send(fix(body));
}

redrive(charges, (body) => (body.orderId === 'A-1044' ? { ...body, amountCents: 4250 } : body));
const redriven = charges.receive(200);
if (redriven) {
  charge(redriven.body);
  charges.ack(redriven.id);
}
console.log(charges.deadLetters.length, charges.depth());
// charged A-1044: 4250
// 0 0
```

Il messaggio rimandato è un messaggio nuovo con un `receiveCount` da zero, quindi riceve di nuovo tutti i tentativi. Fai il redrive solo dopo aver corretto la causa, o i messaggi tornano dritti nella DLQ. Le code gestite offrono la stessa operazione ("start DLQ redrive" in SQS), di solito senza il passo `fix`: correggere i dati è compito tuo.

</details>

## Approfondimenti

- [Consumer idempotenti](../idempotency/)
- [Transactional outbox](../outbox/)
- [Exponential backoff and jitter (AWS Architecture Blog, in inglese)](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)
