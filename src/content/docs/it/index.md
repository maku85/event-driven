---
title: Event-Driven Systems
description: Eventi, code e i pattern che li rendono affidabili - garanzie di consegna, idempotenza, retry, outbox, ordinamento, saga ed event sourcing - in TypeScript.
---

Queste lezioni spiegano come costruire sistemi in cui i servizi comunicano tramite eventi e code invece di chiamarsi a vicenda, e come renderli affidabili quando i processi vanno in crash, i messaggi arrivano due volte e le reti falliscono. Sono scritte per sviluppatori backend che usano (o stanno per usare) una coda di messaggi o un broker come SQS, Kafka o RabbitMQ.

**Per chi sono:** sviluppatori che conoscono [TypeScript](https://maku85.github.io/typescript/it/) e le basi delle [transazioni SQL](https://maku85.github.io/sql/it/lessons/internals/transactions/). Non serve esperienza con i broker.

**Come funzionano gli esempi:** code, partizioni e bus sono piccole versioni in memoria con le stesse regole di quelle vere, così ogni passo è visibile e l'output è sempre lo stesso; il tempo è un numero di secondi passato come `now`. Le lezioni su idempotenza e outbox usano [PGlite](https://pglite.dev/) (Postgres vero in Node, `npm install @electric-sql/pglite`). Esegui qualsiasi esempio con `node file.ts` (Node 24). L'ultima lezione ritrova tutto in Amazon SQS/SNS/EventBridge, Kafka e RabbitMQ.

| Gruppo | Lezioni |
|---|---|
| **Basi** | [Eventi, comandi e messaggi](lessons/basics/events-and-commands/), [Un event bus](lessons/basics/event-bus/), [Code e worker](lessons/basics/queues-and-workers/) |
| **Affidabilità** | [Garanzie di consegna](lessons/reliability/delivery-guarantees/), [Consumer idempotenti](lessons/reliability/idempotency/), [Retry, backoff e dead-letter queue](lessons/reliability/retries-and-dlq/), [Transactional outbox](lessons/reliability/outbox/), [Ordinamento e partizioni](lessons/reliability/ordering/) |
| **Pattern** | [Schemi degli eventi e versioning](lessons/patterns/schema-versioning/), [Saga](lessons/patterns/sagas/), [Event sourcing e CQRS](lessons/patterns/event-sourcing/), [Broker nella pratica](lessons/patterns/brokers/) |

Gli esempi vengono da un piccolo negozio online (ordini, pagamenti, magazzino, email), come nelle altre lezioni della serie.

Inizia da [Eventi, comandi e messaggi](lessons/basics/events-and-commands/).
