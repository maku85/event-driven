---
title: Eventi, comandi e messaggi
description: Perché i servizi annunciano cosa è successo invece di chiamarsi a vicenda, e la differenza tra un evento, un comando e il messaggio che li trasporta.
sidebar:
  order: 1
---

## Cosa e perché

Quando un cliente fa un ordine devono succedere molte cose: inviare un'email di conferma, riservare la merce, creare la fattura, aggiornare la dashboard delle vendite. Il modo ovvio è che il codice dell'ordine le chiami una per una. Funziona, finché il servizio email è lento e il checkout diventa lento, il servizio fatture non risponde e gli ordini falliscono, e ogni nuova funzione ("dai punti fedeltà") richiede di modificare ancora il codice dell'ordine.

Il design **event-driven** rovescia la situazione. Il codice dell'ordine fa il suo lavoro e poi annuncia un fatto: "l'ordine A-1043 è stato effettuato". Le altre parti del sistema **ascoltano** quel fatto e reagiscono per conto loro. Il codice dell'ordine non sa più chi sta ascoltando. È il [pattern Observer](https://maku85.github.io/design-patterns/it/lessons/behavioral/observer/) applicato tra le parti di un sistema, e il resto di questo topic spiega come renderlo affidabile quando quelle parti sono processi separati.

## Il problema

```ts nocheck
function placeOrder(order: Order): void {
  saveOrder(order);
  emailService.sendConfirmation(order);  // slow: checkout waits for it
  stockService.reserve(order.items);     // down: the order fails
  invoiceService.create(order);
  dashboard.recordSale(order.totalCents); // added last month
  loyalty.addPoints(order.customerId);    // added last week
}
```

Il codice dell'ordine dipende da cinque altri servizi, li aspetta tutti e fallisce quando uno qualsiasi di loro fallisce.

## Esempio minimo

```ts
type OrderPlaced = { type: 'OrderPlaced'; orderId: string; customerEmail: string; totalCents: number };
type Listener = (event: OrderPlaced) => void;

const listeners: Listener[] = [];

function subscribe(listener: Listener): void {
  listeners.push(listener);
}

function placeOrder(orderId: string, customerEmail: string, totalCents: number): void {
  console.log(`order ${orderId} saved`);
  const event: OrderPlaced = { type: 'OrderPlaced', orderId, customerEmail, totalCents };
  for (const listener of listeners) listener(event);
}

subscribe((event) => console.log(`email: confirmation to ${event.customerEmail}`));
subscribe((event) => console.log(`stock: reserve the items of ${event.orderId}`));

placeOrder('A-1043', 'luca@example.com', 2490);
// order A-1043 saved
// email: confirmation to luca@example.com
// stock: reserve the items of A-1043
```

- `placeOrder` salva l'ordine e pubblica `OrderPlaced`. Non importa il codice dell'email o del magazzino, e non sa quanti listener ci sono.
- Una nuova funzione è un nuovo `subscribe`, senza toccare `placeOrder`.
- Qui tutto gira ancora in un solo processo, un listener dopo l'altro. Le prossime lezioni spostano i listener dietro un bus e una coda, così un listener lento o rotto non blocca più l'ordine.

## Eventi e comandi

In un sistema event-driven viaggiano due tipi di messaggi, e confonderli è l'errore di design più comune:

| | Evento | Comando |
|---|---|---|
| Dice | qualcosa **è successo** | **fai** qualcosa |
| Nome | al passato: `OrderPlaced`, `PaymentFailed` | all'imperativo: `ReserveStock`, `SendEmail` |
| Destinatari | zero, uno o molti; il mittente non li conosce | esattamente uno, noto al mittente |
| Si può rifiutare? | no: è un fatto | sì: il destinatario può dire di no |

```ts
type ReserveStock = { type: 'ReserveStock'; orderId: string; sku: string; quantity: number };
type Result = { ok: true } | { ok: false; reason: string };

const stock = new Map([['PEN-BLUE', 40], ['NOTEBOOK-A5', 0]]);

function handleReserveStock(command: ReserveStock): Result {
  const available = stock.get(command.sku) ?? 0;
  if (available < command.quantity) return { ok: false, reason: `only ${available} ${command.sku} left` };
  stock.set(command.sku, available - command.quantity);
  return { ok: true };
}

console.log(handleReserveStock({ type: 'ReserveStock', orderId: 'A-1043', sku: 'PEN-BLUE', quantity: 3 }));
// { ok: true }
console.log(handleReserveStock({ type: 'ReserveStock', orderId: 'A-1044', sku: 'NOTEBOOK-A5', quantity: 1 }));
// { ok: false, reason: 'only 0 NOTEBOOK-A5 left' }
```

Il servizio magazzino può rifiutare un comando, perché la merce è sua. Nessuno può rifiutare `OrderPlaced`: l'ordine esiste. Se un listener non può fare la sua parte, pubblica un suo evento (`StockReservationFailed`) e il sistema reagisce a quello.

## La busta del messaggio

Qualunque cosa trasporti, un messaggio di solito viaggia in una **busta** con gli stessi campi, così ogni consumer può registrarlo nei log, deduplicarlo e instradarlo senza conoscerne il contenuto:

```ts
type Message<T extends string, D> = { id: string; type: T; occurredAt: string; data: D };

let nextId = 1;

function message<T extends string, D>(type: T, data: D, now: Date): Message<T, D> {
  return { id: `msg-${nextId++}`, type, occurredAt: now.toISOString(), data };
}

const placed = message('OrderPlaced', { orderId: 'A-1043', totalCents: 2490 }, new Date('2026-03-02T09:15:00Z'));
console.log(placed);
// {
//   id: 'msg-1',
//   type: 'OrderPlaced',
//   occurredAt: '2026-03-02T09:15:00.000Z',
//   data: { orderId: 'A-1043', totalCents: 2490 }
// }
```

- `id` è unico per ogni messaggio: i consumer lo usano per riconoscere un messaggio già gestito ([Consumer idempotenti](../../reliability/idempotency/)). I sistemi reali usano UUID; un contatore tiene stabile l'output di questa pagina.
- `occurredAt` è quando il fatto è successo, passato come `now` così l'output è ripetibile. Non è quando il messaggio è stato ricevuto, che può essere molto più tardi.
- `type` permette a un consumer di scegliere i messaggi che gli interessano e ignorare gli altri.

## Quanti dati mettere in un evento

Un evento **thin** trasporta solo id (`{ orderId: 'A-1043' }`): ogni listener che ha bisogno di altro deve richiamare il servizio ordini, e questo riporta l'accoppiamento. Un evento **fat** trasporta quello che di solito serve ai listener (email, totale, articoli): i listener lavorano da soli, ma l'evento diventa un contratto più difficile da cambiare ([Schemi degli eventi e versioning](../../patterns/schema-versioning/)). La maggior parte dei sistemi sceglie una via di mezzo: gli id, più i campi che descrivono il fatto stesso.

## Quando non usare gli eventi

Gli eventi rendono il mittente indipendente dai destinatari, e il prezzo è che il mittente non sa **quando**, né **se**, hanno reagito. Usa una chiamata diretta quando ti serve una risposta per continuare: controllare un prezzo, validare un coupon, chiedere se un articolo è disponibile prima di mostrare il pulsante "acquista". E accetta che con gli eventi il resto del sistema si allinea un attimo dopo (**consistenza eventuale**): la dashboard può mostrare la vendita un secondo dopo l'ordine.

## Errori comuni

- **Comandi travestiti da eventi.** `SendWelcomeEmail` pubblicato "per chi ascolta" è un comando con un destinatario sconosciuto. Dai agli eventi il nome di fatti, e invia i comandi al loro unico responsabile.
- **Eventi che descrivono il codice, non il business.** `OrderRowInserted` espone il database. `OrderPlaced` è un fatto che il business capisce e che resterà vero dopo un refactoring.
- **Aspettarsi una risposta da un evento.** Se il mittente aspetta una risposta, è una richiesta travestita: usa una chiamata o un comando.
- **Eventi per tutto.** Una piccola applicazione con un solo database non ha bisogno di un sistema di messaggi per inviare un'email. Aggiungi eventi dove l'indipendenza vale le parti in movimento in più.
- **Niente id e niente orario.** Senza, non puoi deduplicare, ordinare o fare debug dei messaggi. Mettili nella busta dal primo giorno.

## Esercizio

Aggiungi un terzo listener che dà al cliente un punto fedeltà per ogni franco speso (arrotondato per difetto), ed effettua l'ordine `A-1045` per `marta@example.com` da CHF 18.90, senza modificare `placeOrder`.

<details>
<summary>Soluzione</summary>

```ts
subscribe((event) => console.log(`loyalty: ${Math.floor(event.totalCents / 100)} points for ${event.customerEmail}`));

placeOrder('A-1045', 'marta@example.com', 1890);
// order A-1045 saved
// email: confirmation to marta@example.com
// stock: reserve the items of A-1045
// loyalty: 18 points for marta@example.com
```

La nuova funzione è una riga, e il codice dell'ordine non è stato toccato. Nota l'ordine: i listener girano nell'ordine in cui si sono iscritti, e nulla lo promette più quando girano in processi separati.

</details>

## Approfondimenti

- [Un event bus](../event-bus/)
- [Design pattern: Observer](https://maku85.github.io/design-patterns/it/lessons/behavioral/observer/)
- [What do you mean by "Event-Driven"? (Martin Fowler, in inglese)](https://martinfowler.com/articles/201701-event-driven.html)
