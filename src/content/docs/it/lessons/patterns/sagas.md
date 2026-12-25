---
title: Saga
description: Coordinare un processo di business tra servizi senza una transazione distribuita - una sequenza di passi locali con compensazioni, guidata da un orchestratore o per coreografia.
sidebar:
  order: 10
---

## Cosa e perché

Il checkout coinvolge tre servizi, ciascuno con il suo database: il **magazzino** riserva gli articoli, i **pagamenti** addebitano la carta, le **spedizioni** prenotano un corriere. Dentro un solo database racchiuderesti le tre modifiche in una transazione e annulleresti tutto se la carta viene rifiutata. Tra servizi questa transazione non esiste: ogni servizio fa commit della sua modifica, e gli altri non possono annullarla.

Una **saga** è la risposta: una sequenza di transazioni locali, una per servizio, dove ogni passo ha una **compensazione** che lo annulla dal punto di vista del business. Se un passo fallisce, la saga esegue le compensazioni dei passi già fatti, in ordine inverso. La riserva di merce non viene "annullata"; viene **rilasciata**, con una nuova azione. Il pagamento non viene cancellato; viene **rimborsato**.

Ci sono due modi di eseguire una saga: un **orchestratore** che dice a ogni servizio cosa fare, o la **coreografia**, in cui i servizi reagiscono agli eventi gli uni degli altri.

## I servizi

Tre piccoli servizi in memoria. Ciascuno fa una modifica locale, o lancia un'eccezione:

```ts
const stock = new Map([['PEN-BLUE', 40]]);
const charges = new Map<string, number>();

const stockService = {
  reserve(orderId: string, sku: string, quantity: number): void {
    const left = stock.get(sku) ?? 0;
    if (left < quantity) throw new Error(`only ${left} ${sku} left`);
    stock.set(sku, left - quantity);
  },
  release(orderId: string, sku: string, quantity: number): void {
    stock.set(sku, (stock.get(sku) ?? 0) + quantity);
  },
};

const paymentService = {
  charge(orderId: string, amountCents: number, card: string): void {
    if (card === 'expired') throw new Error('card declined');
    charges.set(orderId, amountCents);
  },
  refund(orderId: string): void {
    charges.delete(orderId);
  },
};

type Checkout = { orderId: string; sku: string; quantity: number; amountCents: number; card: string };
```

## Esempio minimo: un orchestratore

L'orchestratore conosce i passi e le loro compensazioni, li esegue in ordine, e in caso di fallimento compensa quello che è stato fatto:

```ts
type Step = { name: string; run: () => void; compensate: () => void };

function runSaga(steps: Step[]): string {
  const done: Step[] = [];
  for (const step of steps) {
    try {
      step.run();
      done.push(step);
      console.log(`  done: ${step.name}`);
    } catch (error) {
      console.log(`  failed: ${step.name} (${(error as Error).message})`);
      for (const finished of done.reverse()) {
        finished.compensate();
        console.log(`  compensated: ${finished.name}`);
      }
      return 'cancelled';
    }
  }
  return 'completed';
}

function checkoutSteps(order: Checkout): Step[] {
  return [
    {
      name: 'reserve stock',
      run: () => stockService.reserve(order.orderId, order.sku, order.quantity),
      compensate: () => stockService.release(order.orderId, order.sku, order.quantity),
    },
    {
      name: 'charge card',
      run: () => paymentService.charge(order.orderId, order.amountCents, order.card),
      compensate: () => paymentService.refund(order.orderId),
    },
  ];
}

console.log('A-1043:', runSaga(checkoutSteps({ orderId: 'A-1043', sku: 'PEN-BLUE', quantity: 3, amountCents: 750, card: 'valid' })));
console.log('A-1044:', runSaga(checkoutSteps({ orderId: 'A-1044', sku: 'PEN-BLUE', quantity: 5, amountCents: 1250, card: 'expired' })));
console.log(stock.get('PEN-BLUE'), [...charges]);
//   done: reserve stock
//   done: charge card
// A-1043: completed
//   done: reserve stock
//   failed: charge card (card declined)
//   compensated: reserve stock
// A-1044: cancelled
// 37 [ [ 'A-1043', 750 ] ]
```

- A-1043 ha completato entrambi i passi. A-1044 ha riservato 5 penne, la carta è stata rifiutata, e la riserva è stata rilasciata: il magazzino è a 37, cioè 40 meno le 3 di A-1043.
- Tutto il processo si legge in un solo punto, `checkoutSteps`. Aggiungere un passo, o cambiarne l'ordine, è una modifica a quella lista.
- In un sistema reale ogni `run` è un **comando** inviato tramite una coda, e l'orchestratore aspetta l'evento di risposta. Salva il suo stato (quale passo, quale ordine) nel suo database dopo ogni passo, così dopo un crash riprende da dove era: l'orchestratore è una macchina a stati persistente. Strumenti come Temporal o AWS Step Functions gestiscono questa contabilità per te.

## Coreografia: i servizi reagiscono agli eventi

Senza orchestratore, ogni servizio ascolta gli eventi che gli interessano e pubblica i propri. Nessuno conosce l'intero processo; emerge dalle reazioni:

```ts
type Listener = (data: Checkout) => void;
const listeners = new Map<string, Listener[]>();
const on = (type: string, listener: Listener) => listeners.set(type, [...(listeners.get(type) ?? []), listener]);
const publish = (type: string, data: Checkout) => {
  console.log(`  event: ${type}`);
  for (const listener of listeners.get(type) ?? []) listener(data);
};

on('OrderPlaced', (order) => {
  try {
    stockService.reserve(order.orderId, order.sku, order.quantity);
    publish('StockReserved', order);
  } catch {
    publish('OrderRejected', order);
  }
});
on('StockReserved', (order) => {
  try {
    paymentService.charge(order.orderId, order.amountCents, order.card);
    publish('PaymentSucceeded', order);
  } catch {
    publish('PaymentFailed', order);
  }
});
on('PaymentFailed', (order) => stockService.release(order.orderId, order.sku, order.quantity));

publish('OrderPlaced', { orderId: 'A-1045', sku: 'PEN-BLUE', quantity: 2, amountCents: 500, card: 'expired' });
//   event: OrderPlaced
//   event: StockReserved
//   event: PaymentFailed
console.log(stock.get('PEN-BLUE')); // 37
```

Il servizio magazzino rilascia la riserva perché ascolta `PaymentFailed`: la compensazione è una reazione, non una chiamata. Qui il bus è sincrono per tenere leggibile l'output; in un sistema reale ogni evento passa da un broker e ogni servizio lo gestisce con i suoi tempi.

## Orchestrazione o coreografia?

| | Orchestrazione | Coreografia |
|---|---|---|
| Dove vive il processo | in un punto (l'orchestratore) | sparso tra i servizi |
| Accoppiamento | l'orchestratore conosce ogni servizio | i servizi conoscono solo eventi |
| Vedere lo stato di un ordine | chiedi all'orchestratore | ricostruiscilo dagli eventi |
| Aggiungere un passo | modifica l'orchestratore | aggiungi un listener, controlla chi altro reagisce |
| Adatta a | processi con molti passi, rami, scadenze | processi brevi, pochi servizi |

La coreografia è semplice con due o tre passi e diventa difficile da seguire oltre: "cosa succede dopo `PaymentFailed`?" non ha risposta in nessun singolo file. Molti team usano la coreografia tra aree diverse del business, e un orchestratore dentro un processo che ha passi e scadenze veri.

## Progettare le compensazioni

- **Le compensazioni sono azioni di business.** Rimborsare, rilasciare, annullare, inviare un'email di scuse. Possono essere visibili al cliente, e non sono sempre perfette: un rimborso richiede giorni, un'email non si può ritirare.
- **Metti per ultimi i passi irreversibili.** Inviare l'email di conferma o consegnare il pacco al corriere deve venire dopo tutto quello che può ancora fallire.
- **Le compensazioni devono riuscire, prima o poi.** Vengono ritentate finché non funzionano, quindi devono essere idempotenti ([Consumer idempotenti](../../reliability/idempotency/)). Un rimborso eseguito due volte non deve rimborsare due volte.
- **Le saghe non sono isolate.** Mentre una saga è in corso, altro codice può vederne lo stato intermedio (merce riservata, pagamento non ancora preso). Progetta tenendone conto: mostra la merce riservata come "riservata", non come "venduta".

## Errori comuni

- **Aspettarsi un rollback.** Tra servizi non esiste. Ogni passo ha bisogno di una compensazione esplicita, progettata e testata.
- **Passi irreversibili per primi.** Inviare l'email e poi fallire il pagamento lascia un cliente con una conferma per un ordine che non esiste.
- **Compensazioni non idempotenti.** Verranno ritentate. Rimborsa per id d'ordine, rilascia per id di riserva, e fai in modo che la seconda chiamata non faccia nulla.
- **Coreografia per processi lunghi.** Dieci servizi che reagiscono gli uni agli altri sono un processo che nessuno riesce a leggere o a correggere. Usa un orchestratore.
- **Un orchestratore che tiene lo stato in memoria.** Un riavvio dimentica quali ordini erano a metà. Salva lo stato della saga dopo ogni passo.

## Esercizio

Aggiungi un terzo passo, `book courier`, che fallisce con "no courier available" quando la quantità supera 10. Esegui l'ordine `A-1046` per 12 penne con una carta valida e controlla poi magazzino e addebiti.

<details>
<summary>Soluzione</summary>

```ts
function checkoutWithShipping(order: Checkout): Step[] {
  return [
    ...checkoutSteps(order),
    {
      name: 'book courier',
      run: () => {
        if (order.quantity > 10) throw new Error('no courier available');
      },
      compensate: () => {},
    },
  ];
}

console.log('A-1046:', runSaga(checkoutWithShipping({ orderId: 'A-1046', sku: 'PEN-BLUE', quantity: 12, amountCents: 3000, card: 'valid' })));
console.log(stock.get('PEN-BLUE'), [...charges]);
//   done: reserve stock
//   done: charge card
//   failed: book courier (no courier available)
//   compensated: charge card
//   compensated: reserve stock
// A-1046: cancelled
// 37 [ [ 'A-1043', 750 ] ]
```

Le compensazioni girano al contrario: prima il rimborso, poi il rilascio della merce, così il sistema ripercorre all'indietro gli stessi stati per cui è passato. L'ultimo passo non ha bisogno di compensazione, perché dopo di lui non c'è nulla che possa fallire: l'ultimo passo di una saga è spesso quello che non si può annullare.

</details>

## Approfondimenti

- [Transactional outbox](../../reliability/outbox/)
- [Event sourcing e CQRS](../event-sourcing/)
- [Pattern: Saga (microservices.io, in inglese)](https://microservices.io/patterns/data/saga.html)
