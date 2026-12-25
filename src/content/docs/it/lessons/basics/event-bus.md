---
title: Un event bus
description: Un event bus tipizzato nello stesso processo, perché l'EventEmitter di Node esegue i listener in modo sincrono, come isolare i listener che falliscono, e cosa un bus in memoria non può fare.
sidebar:
  order: 2
---

## Cosa e perché

In [Eventi, comandi e messaggi](../events-and-commands/) il codice dell'ordine chiamava i suoi listener da un semplice array. Un **event bus** è quell'array trasformato in un piccolo componente: i publisher inviano eventi al bus, i listener si iscrivono ai tipi di evento che gli interessano, e nessuna delle due parti conosce l'altra. È l'architettura event-driven più semplice, dentro un solo processo, e mostra due problemi che ogni sistema di messaggi deve risolvere: cosa succede quando un listener è lento, e cosa succede quando fallisce.

## L'EventEmitter di Node è sincrono

Node ha già un bus: `EventEmitter` di `node:events`. È utile, ma si comporta in modo diverso da come molti si aspettano:

```ts
import { EventEmitter } from 'node:events';

const emitter = new EventEmitter();
emitter.on('OrderPlaced', (orderId: string) => console.log(`email for ${orderId}`));
emitter.on('OrderPlaced', (orderId: string) => {
  throw new Error(`stock service down while handling ${orderId}`);
});
emitter.on('OrderPlaced', (orderId: string) => console.log(`invoice for ${orderId}`));

try {
  console.log('before emit');
  emitter.emit('OrderPlaced', 'A-1043');
  console.log('after emit');
} catch (error) {
  console.log(`placeOrder failed: ${(error as Error).message}`);
}
// before emit
// email for A-1043
// placeOrder failed: stock service down while handling A-1043
```

- `emit` chiama ogni listener in modo **sincrono**, uno dopo l'altro, prima di restituire il controllo. Un listener lento rende lento il publisher.
- Un'eccezione in un listener risale direttamente al codice che ha chiamato `emit`: il codice dell'ordine fallisce per colpa del codice del magazzino, e il listener della fattura non viene mai eseguito.

È l'accoppiamento che volevamo eliminare, rientrato dalla porta di servizio. `EventEmitter` va bene per eventi dentro un componente (uno stream, un socket); per gli eventi tra le parti di un'applicazione, il bus deve proteggere il publisher.

## Esempio minimo: un bus tipizzato

I tipi di evento e i loro dati stanno in un'unica mappa, così TypeScript controlla sia i publisher sia i listener:

```ts
type Events = {
  OrderPlaced: { orderId: string; totalCents: number };
  PaymentFailed: { orderId: string; reason: string };
};

type Listener<K extends keyof Events> = (data: Events[K]) => void | Promise<void>;

class EventBus {
  private listeners = new Map<keyof Events, Listener<never>[]>();

  subscribe<K extends keyof Events>(type: K, listener: Listener<K>): () => void {
    const list = this.listeners.get(type) ?? [];
    list.push(listener as Listener<never>);
    this.listeners.set(type, list);
    return () => list.splice(list.indexOf(listener as Listener<never>), 1);
  }

  publish<K extends keyof Events>(type: K, data: Events[K]): Promise<void> {
    const list = [...(this.listeners.get(type) ?? [])] as Listener<K>[];
    return Promise.resolve().then(() =>
      Promise.allSettled(list.map((listener) => Promise.resolve().then(() => listener(data)))).then((results) => {
        for (const result of results) {
          if (result.status === 'rejected') console.log(`listener failed on ${type}: ${result.reason.message}`);
        }
      }),
    );
  }
}

const bus = new EventBus();
bus.subscribe('OrderPlaced', (data) => console.log(`email: order ${data.orderId}`));
bus.subscribe('OrderPlaced', () => {
  throw new Error('stock service down');
});
bus.subscribe('OrderPlaced', (data) => console.log(`invoice: CHF ${(data.totalCents / 100).toFixed(2)}`));

function placeOrder(orderId: string, totalCents: number): Promise<void> {
  const delivered = bus.publish('OrderPlaced', { orderId, totalCents });
  console.log(`order ${orderId} saved, checkout done`);
  return delivered;
}

const checkout = placeOrder('A-1043', 2490).then(() => console.log('all listeners finished'));
// order A-1043 saved, checkout done
// email: order A-1043
// invoice: CHF 24.90
// listener failed on OrderPlaced: stock service down
// all listeners finished
```

- `publish` restituisce subito il controllo ed esegue i listener **dopo** il codice corrente (`Promise.resolve().then`): il checkout finisce prima che parta qualsiasi listener.
- Ogni listener viene avviato dentro una promise e raccolto con `Promise.allSettled`, quindi un listener che lancia un'eccezione (o una promise rifiutata) viene registrato nei log e gli altri continuano. Il publisher non vede mai l'errore.
- La promise restituita si risolve quando tutti i listener hanno finito. Il codice di produzione non la aspetta; i test sì, per poterne verificare gli effetti. Gli esempi che seguono partono da `checkout.then(...)` per lo stesso motivo: ciascuno aspetta il precedente, così l'output della pagina resta in ordine.
- `bus.publish('OrderPlaced', { orderId: 'A-1043' })` senza `totalCents` non compila, e nemmeno un listener che legge un campo che l'evento non ha.

## Annullare l'iscrizione

`subscribe` restituisce una funzione che rimuove il listener. I componenti che vivono meno del bus (una richiesta, un test, una connessione WebSocket) devono chiamarla, altrimenti i loro listener si accumulano e continuano a girare:

```ts
const unsubscribe = bus.subscribe('PaymentFailed', (data) => console.log(`notify customer: ${data.reason}`));

const unsubscribed = checkout
  .then(() => bus.publish('PaymentFailed', { orderId: 'A-1044', reason: 'card expired' }))
  .then(() => {
    unsubscribe();
    return bus.publish('PaymentFailed', { orderId: 'A-1045', reason: 'insufficient funds' });
  })
  .then(() => console.log('second event delivered to nobody'));
// notify customer: card expired
// second event delivered to nobody
```

## Cosa un bus in memoria non può fare

Il bus vive nella memoria di un solo processo. Questo pone limiti precisi:

- **Un crash perde gli eventi.** Se il processo si ferma dopo aver salvato l'ordine ma prima che girino i listener, l'email e la fattura non arrivano mai, e niente ricorda che dovevano esserci.
- **Nessun retry.** Un listener fallito perché il servizio magazzino è rimasto giù per un secondo non viene ritentato.
- **Un solo processo.** Un altro servizio, o una seconda istanza dello stesso servizio dietro un load balancer, non vede gli eventi.
- **Nessuna backpressure.** Se gli ordini arrivano più in fretta di quanto i listener riescano a gestirli, il lavoro si accumula in memoria.

Sono i motivi per cui esistono **code** e **broker** di messaggi, che conservano i messaggi fuori dal processo finché un consumer non conferma di averli gestiti: la prossima lezione, [Code e worker](../queues-and-workers/). Il bus nello stesso processo resta utile per gli eventi dentro un servizio, dove perderne uno in un crash è accettabile.

## Errori comuni

- **Credere che `emit` sia asincrono.** `EventEmitter` esegue i listener in modo sincrono, e le loro eccezioni arrivano al publisher.
- **Un listener che fallisce blocca gli altri.** Esegui ogni listener in isolamento e registra i suoi errori.
- **Dimenticare di annullare l'iscrizione.** Listener di breve durata su un bus di lunga durata sono un memory leak, e per questo Node avvisa dopo 10 listener sullo stesso evento di un `EventEmitter`.
- **Usare il bus per cose che devono succedere.** Una fattura o un pagamento devono sopravvivere a un crash: usa una coda durevole o un outbox, non la memoria.
- **Nomi di evento non tipizzati.** `bus.publish('orderPlaced', ...)` con un errore di battitura non arriva a nessuno, in silenzio. Una mappa di eventi tipizzata lo scopre in compilazione.

## Esercizio

Aggiungi al bus un metodo `once`: iscrive un listener che si rimuove da solo dopo il primo evento. Provalo con due eventi `PaymentFailed`.

<details>
<summary>Soluzione</summary>

```ts
class OnceBus extends EventBus {
  once<K extends keyof Events>(type: K, listener: Listener<K>): void {
    const unsubscribe = this.subscribe(type, (data) => {
      unsubscribe();
      return listener(data);
    });
  }
}

const onceBus = new OnceBus();
onceBus.once('PaymentFailed', (data) => console.log(`first failure only: ${data.orderId}`));
unsubscribed
  .then(() => onceBus.publish('PaymentFailed', { orderId: 'A-1046', reason: 'card expired' }))
  .then(() => onceBus.publish('PaymentFailed', { orderId: 'A-1047', reason: 'card expired' }))
  .then(() => console.log('done'));
// first failure only: A-1046
// done
```

Il listener annulla l'iscrizione prima di eseguire la funzione dell'utente, quindi anche se quella funzione lancia un'eccezione non viene chiamata di nuovo. `publish` copia la lista prima di eseguirla, quindi rimuovere un listener durante la consegna non fa saltare il successivo.

</details>

## Approfondimenti

- [Eventi, comandi e messaggi](../events-and-commands/)
- [Code e worker](../queues-and-workers/)
- [Events (documentazione di Node.js, in inglese)](https://nodejs.org/api/events.html)
