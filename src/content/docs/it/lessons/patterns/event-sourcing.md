---
title: Event sourcing e CQRS
description: Salvare gli eventi invece dello stato attuale, ricostruire lo stato rileggendoli, proteggere le scritture con la versione attesa e costruire i modelli di lettura come proiezioni.
sidebar:
  order: 11
---

## Cosa e perché

Una tabella normale salva lo **stato attuale**: la riga di una carta regalo dice "saldo: CHF 12.50". Come ci si è arrivati (emessa per 50, due acquisti, una ricarica) è perso, a meno di tenere anche una tabella di storico, e allora le due possono non coincidere.

L'**event sourcing** salva invece la storia, come fonte di verità: una lista di eventi, solo in aggiunta, per ogni entità (`Issued 5000`, `Redeemed 2490`, ...). Lo stato attuale non viene salvato; viene **calcolato** rileggendo gli eventi. Nulla viene mai aggiornato o cancellato, quindi hai gratis una traccia di audit completa, puoi rispondere a "qual era il saldo martedì scorso?", e puoi costruire in qualsiasi momento nuove viste del passato.

Ha dei costi, e alla maggior parte delle applicazioni non serve: questa lezione mostra come funziona e quando ne vale la pena. Di solito va in coppia con il **CQRS** (command query responsibility segregation): le scritture vanno all'event store, le letture a viste separate costruite dagli eventi.

## Esempio minimo: lo stato dagli eventi

```ts
type GiftCardEvent =
  | { type: 'Issued'; cardId: string; amountCents: number }
  | { type: 'Redeemed'; cardId: string; amountCents: number; orderId: string }
  | { type: 'ToppedUp'; cardId: string; amountCents: number };

type GiftCard = { issued: boolean; balanceCents: number };

function evolve(card: GiftCard, event: GiftCardEvent): GiftCard {
  switch (event.type) {
    case 'Issued':
      return { issued: true, balanceCents: event.amountCents };
    case 'Redeemed':
      return { ...card, balanceCents: card.balanceCents - event.amountCents };
    case 'ToppedUp':
      return { ...card, balanceCents: card.balanceCents + event.amountCents };
  }
}

const cardHistory: GiftCardEvent[] = [
  { type: 'Issued', cardId: 'GC-1', amountCents: 5000 },
  { type: 'Redeemed', cardId: 'GC-1', amountCents: 2490, orderId: 'A-1043' },
  { type: 'ToppedUp', cardId: 'GC-1', amountCents: 1000 },
];
console.log(cardHistory.reduce(evolve, { issued: false, balanceCents: 0 })); // { issued: true, balanceCents: 3510 }
```

- `evolve` è una funzione pura: stato precedente più un evento dà il nuovo stato. Rileggere tutta la lista con `reduce` dà lo stato attuale.
- Gli eventi sono fatti al passato, come in [Eventi, comandi e messaggi](../../basics/events-and-commands/). Non vengono mai modificati: un errore si corregge con un nuovo evento (`RedemptionReversed`), come una rettifica in un registro contabile.

## Comandi, decisioni e l'event store

Modificare un'entità richiede tre passi: **caricare** i suoi eventi e rileggerli, **decidere** se il comando è permesso e quali nuovi eventi produce, **aggiungerli**. Lo store rifiuta l'aggiunta se nel frattempo qualcun altro ha aggiunto eventi, usando la versione (il numero di eventi) letta al caricamento:

```ts
class EventStore {
  private streams = new Map<string, GiftCardEvent[]>();
  readonly all: GiftCardEvent[] = [];

  read(streamId: string): GiftCardEvent[] {
    return this.streams.get(streamId) ?? [];
  }

  append(streamId: string, expectedVersion: number, events: GiftCardEvent[]): void {
    const current = this.read(streamId);
    if (current.length !== expectedVersion) {
      throw new Error(`conflict on ${streamId}: expected version ${expectedVersion}, found ${current.length}`);
    }
    this.streams.set(streamId, [...current, ...events]);
    this.all.push(...events);
  }
}

function load(store: EventStore, cardId: string): { card: GiftCard; version: number } {
  const events = store.read(cardId);
  return { card: events.reduce(evolve, { issued: false, balanceCents: 0 }), version: events.length };
}

function decideRedeem(card: GiftCard, cardId: string, amountCents: number, orderId: string): GiftCardEvent[] {
  if (!card.issued) throw new Error(`${cardId} does not exist`);
  if (card.balanceCents < amountCents) throw new Error(`${cardId} has only ${card.balanceCents} left`);
  return [{ type: 'Redeemed', cardId, amountCents, orderId }];
}

const store = new EventStore();
store.append('GC-1', 0, cardHistory);

const clerk1 = load(store, 'GC-1');
const clerk2 = load(store, 'GC-1');
store.append('GC-1', clerk1.version, decideRedeem(clerk1.card, 'GC-1', 3000, 'A-1050'));
try {
  store.append('GC-1', clerk2.version, decideRedeem(clerk2.card, 'GC-1', 3000, 'A-1051'));
} catch (error) {
  console.log((error as Error).message); // conflict on GC-1: expected version 3, found 4
}
console.log(load(store, 'GC-1')); // { card: { issued: true, balanceCents: 510 }, version: 4 }
```

- Entrambi i commessi hanno visto un saldo di 3510 e hanno deciso che un utilizzo di 3000 andava bene. Senza il controllo di versione, la carta finirebbe a -2490.
- La seconda aggiunta fallisce perché lo stream è passato dalla versione 3 alla 4. Il secondo commesso ricarica, vede 510, e ora la decisione dice di no. È la **concorrenza ottimistica**, la stessa idea di una colonna di versione in una tabella normale.
- La funzione `decide` è pura e contiene le regole di business; è facile da testare con una lista di eventi passati e un comando.

## Proiezioni: modelli di lettura costruiti dagli eventi

Rileggere gli eventi a ogni lettura va bene per una carta, non per "elenca tutte le carte con meno di CHF 10". Le **proiezioni** ascoltano il log degli eventi e mantengono una vista pensata per un tipo di query, il lato di lettura del CQRS:

```ts
function lowBalanceProjection(events: GiftCardEvent[], thresholdCents: number): string[] {
  const balances = new Map<string, number>();
  for (const event of events) {
    const before = balances.get(event.cardId) ?? 0;
    if (event.type === 'Issued') balances.set(event.cardId, event.amountCents);
    if (event.type === 'Redeemed') balances.set(event.cardId, before - event.amountCents);
    if (event.type === 'ToppedUp') balances.set(event.cardId, before + event.amountCents);
  }
  return [...balances].filter(([, cents]) => cents < thresholdCents).map(([id, cents]) => `${id}: ${cents}`);
}

store.append('GC-2', 0, [{ type: 'Issued', cardId: 'GC-2', amountCents: 2000 }]);
console.log(lowBalanceProjection(store.all, 1000)); // [ 'GC-1: 510' ]
```

- Una proiezione può essere una tabella in un database, un indice di ricerca o una cache, aggiornata da un consumer degli eventi. Si può buttare via e **ricostruire da zero** rileggendo tutti gli eventi, per esempio per correggere un bug o aggiungere una nuova vista su dati vecchi.
- Le proiezioni vengono aggiornate dopo che l'evento è stato salvato, quindi sono un po' in ritardo: la classica consistenza eventuale del CQRS. Un utente che ha appena pagato può vedere per un attimo il saldo vecchio; mostra "in aggiornamento" o leggi le sue modifiche dal lato di scrittura.

## Quando usarlo, e quando no

L'event sourcing è adatto ai domini in cui la storia **è** il business: registri contabili, pagamenti, movimenti di magazzino, prenotazioni, tutto ciò che ha requisiti di audit. È poco adatto alla maggior parte delle schermate CRUD (la rubrica di un cliente, le descrizioni dei prodotti), dove conta solo lo stato attuale.

I suoi costi sono reali:

- **Gli eventi sono per sempre.** Ogni tipo di evento mai scritto deve restare leggibile: [Schemi degli eventi e versioning](../schema-versioning/) non è più facoltativo.
- **Gli stream lunghi sono lenti da caricare.** Una carta con 10.000 eventi ha bisogno di uno **snapshot**: lo stato salvato a una certa versione, così il caricamento rilegge solo gli eventi successivi.
- **Le query hanno bisogno di proiezioni.** Ogni nuovo tipo di query è una nuova proiezione da costruire, eseguire e monitorare.
- **Cancellare dati personali è difficile** in un log solo in aggiunta. Tieni i dati personali fuori dagli eventi, oppure cifrali per persona e cancella la chiave.

## Errori comuni

- **Event sourcing per tutto.** Usalo dove la storia conta, e tabelle normali altrove, anche nello stesso sistema.
- **Modificare eventi passati.** Correggi gli errori con nuovi eventi compensativi. Riscrivere la storia rompe le proiezioni e la traccia di audit.
- **Nessuna versione attesa nell'aggiunta.** Due scrittori riescono entrambi, e la regola di business ("niente saldo negativo") salta.
- **Leggere dalle proiezioni per prendere decisioni.** Le proiezioni sono in ritardo. Decidi sullo stato caricato dallo stream degli eventi.
- **Eventi che sono solo differenze di riga.** `CardUpdated { balance: 510 }` perde il motivo. Dai il nome a quello che è successo: `Redeemed`, `ToppedUp`.

## Esercizio

Scrivi `balanceAt(cardId, version)` che restituisce il saldo di una carta dopo i suoi primi `version` eventi. Qual era il saldo di `GC-1` dopo 2 eventi?

<details>
<summary>Soluzione</summary>

```ts
function balanceAt(cardId: string, version: number): number {
  return store
    .read(cardId)
    .slice(0, version)
    .reduce(evolve, { issued: false, balanceCents: 0 }).balanceCents;
}

console.log(balanceAt('GC-1', 2), balanceAt('GC-1', 4)); // 2510 510
```

È il "viaggio nel tempo" che l'event sourcing dà gratis: qualsiasi stato passato è la rilettura di un prefisso dello stream. Con un orario sugli eventi, la stessa funzione può rispondere a "qual era il saldo il 1° marzo?" per una chiamata al supporto o un audit.

</details>

## Approfondimenti

- [Schemi degli eventi e versioning](../schema-versioning/)
- [Saga](../sagas/)
- [Event Sourcing (Martin Fowler, in inglese)](https://martinfowler.com/eaaDev/EventSourcing.html)
