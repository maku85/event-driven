---
title: Schemi degli eventi e versioning
description: Trattare gli eventi come un contratto pubblico - validarli nel consumer, cambiarli in modo compatibile, leggere le versioni vecchie con gli upcaster e introdurre le modifiche incompatibili per passi.
sidebar:
  order: 9
---

## Cosa e perché

Un evento è un **contratto** tra un producer e dei consumer che non conosce. In una chiamata di funzione, cambiare un parametro rompe la build di ogni chiamante, quindi li correggi tutti insieme. Con gli eventi niente te lo dice: producer e consumer vengono rilasciati separatamente, da team diversi, in momenti diversi, e gli eventi vecchi aspettano in code, log e dead-letter queue per giorni o per sempre. Un campo rinominato oggi rompe un consumer la settimana prossima, quando legge un messaggio scritto ieri.

Quindi gli eventi richiedono la cura di un'API pubblica: una forma nota, verificata al confine, cambiata solo in modi a cui i vecchi lettori sopravvivono.

## Validare nel consumer

Un messaggio arriva come JSON: i tipi TypeScript non esistono a runtime, quindi controlla la forma prima di fidarti, come per qualsiasi input esterno:

```ts
type OrderPlacedV2 = { version: 2; orderId: string; totalCents: number; currency: string };

function parseOrderPlaced(raw: string): OrderPlacedV2 {
  const data: unknown = JSON.parse(raw);
  if (typeof data !== 'object' || data === null) throw new Error('not an object');
  const { version, orderId, totalCents, currency } = data as Record<string, unknown>;
  if (version !== 2) throw new Error(`unsupported version ${String(version)}`);
  if (typeof orderId !== 'string') throw new Error('orderId must be a string');
  if (!Number.isInteger(totalCents)) throw new Error('totalCents must be an integer');
  if (typeof currency !== 'string') throw new Error('currency must be a string');
  return { version, orderId, totalCents: totalCents as number, currency };
}

console.log(parseOrderPlaced('{"version":2,"orderId":"A-1043","totalCents":2490,"currency":"CHF","channel":"web"}'));
// { version: 2, orderId: 'A-1043', totalCents: 2490, currency: 'CHF' }
try {
  parseOrderPlaced('{"version":2,"orderId":"A-1044","totalCents":"42.50","currency":"CHF"}');
} catch (error) {
  console.log((error as Error).message); // totalCents must be an integer
}
```

- Il primo messaggio ha un campo che il consumer non conosce (`channel`), e viene semplicemente ignorato. È la regola del **tolerant reader**: leggi quello che ti serve, ignora il resto. Permette ai producer di aggiungere campi senza rompere nessuno.
- Un messaggio con il tipo sbagliato fallisce in modo evidente al confine, con un messaggio chiaro, invece di produrre `NaN` tre funzioni più avanti. Un parsing fallito è un errore permanente: manda il messaggio nella DLQ ([Retry, backoff e dead-letter queue](../../reliability/retries-and-dlq/)).
- Nel codice reale una libreria di schemi (zod, valibot o un validatore JSON Schema) lo scrive per te; le lezioni di [Sicurezza del backend](https://maku85.github.io/backend-security/it/lessons/basics/input-validation/) lo fanno a mano per lo stesso motivo.

## Modifiche compatibili e incompatibili

| Modifica | Vecchi consumer che leggono eventi nuovi | Nuovi consumer che leggono eventi vecchi |
|---|---|---|
| aggiungere un campo opzionale | ok (il tolerant reader lo ignora) | ok (trattalo come mancante) |
| aggiungere un campo obbligatorio | ok | **si rompe**: gli eventi vecchi non lo hanno |
| togliere un campo | **si rompe** se lo leggono | ok |
| rinominare un campo | **si rompe** | **si rompe** |
| cambiare un tipo o un'unità (CHF → centesimi) | **si rompe** | **si rompe** |

Il default sicuro: **aggiungere solo campi opzionali**. Tutto il resto è una nuova versione dell'evento.

## Esempio minimo: upcasting delle versioni vecchie

La versione 1 di `OrderPlaced` aveva il totale come numero decimale di franchi; la versione 2 usa centesimi interi e una valuta. I consumer devono ancora leggere la versione 1, perché ci sono ancora eventi vecchi in giro. Un **upcaster** converte un evento vecchio nella forma attuale quando viene letto, così il resto del consumer conosce solo l'ultima versione:

```ts
type OrderPlacedV1 = { version: 1; orderId: string; total: number };
type AnyOrderPlaced = OrderPlacedV1 | OrderPlacedV2;

function upcast(event: AnyOrderPlaced): OrderPlacedV2 {
  switch (event.version) {
    case 1:
      return { version: 2, orderId: event.orderId, totalCents: Math.round(event.total * 100), currency: 'CHF' };
    case 2:
      return event;
  }
}

const stored: AnyOrderPlaced[] = [
  { version: 1, orderId: 'A-0999', total: 19.99 },
  { version: 2, orderId: 'A-1043', totalCents: 2490, currency: 'CHF' },
];
for (const event of stored.map(upcast)) console.log(event.orderId, event.totalCents, event.currency);
// A-0999 1999 CHF
// A-1043 2490 CHF
```

- `Math.round` è importante: `19.99 * 100` in virgola mobile fa `1998.9999999999998`, il motivo per cui la versione 2 è passata ai centesimi interi.
- Lo `switch` copre ogni versione, e TypeScript protesta se una nuova versione viene aggiunta all'unione e non gestita.
- La versione è un campo dell'evento (o della busta di [Eventi, comandi e messaggi](../../basics/events-and-commands/)), scritto dal producer. Senza, il consumer deve indovinare la forma dai campi.

## Introdurre una modifica incompatibile

Quando devi rompere il contratto, fallo per passi, così nessun consumer si trova mai a non saper leggere quello che riceve:

1. **Prima i consumer.** Rilascia consumer che capiscono entrambe le versioni (l'upcaster qui sopra).
2. **Poi i producer.** Fai scrivere ai producer la versione 2. Se alcuni consumer non possono essere aggiornati presto, pubblica entrambe le versioni per un periodo, su due tipi di evento o due topic.
3. **Ritira la versione 1** solo quando nessun evento salvato, coda, log o DLQ la contiene più. Per i log tenuti per sempre ([Event sourcing](../event-sourcing/)) non succede mai: l'upcaster resta.

I sistemi grandi tengono gli schemi in uno **schema registry** (Confluent Schema Registry, AWS Glue Schema Registry) con Avro, Protobuf o JSON Schema. Il registry rifiuta una nuova versione dello schema che rompe la compatibilità, così una modifica incompatibile non può arrivare in produzione per sbaglio.

## Errori comuni

- **Fidarsi dell'annotazione di tipo.** `JSON.parse(raw) as OrderPlaced` non controlla nulla. Valida nel consumer.
- **Lettori rigidi.** Rifiutare eventi con campi sconosciuti significa che i producer non potranno mai aggiungerne uno. Ignora quello che non ti serve.
- **Rinominare un campo sul posto.** Rompe ogni consumer, e ogni evento salvato. Aggiungi il nuovo campo, tieni quello vecchio, e toglilo solo quando nessuno lo legge più.
- **Cambiare unità in silenzio.** `total` da franchi a centesimi con lo stesso nome moltiplica i prezzi per 100 per metà dei consumer. Un cambio di significato è un nuovo campo o una nuova versione.
- **Nessuna versione nell'evento.** Senza, i consumer non distinguono le forme vecchie da quelle nuove. Aggiungila dal primo giorno.

## Esercizio

La versione 3 aggiunge un `couponCode` opzionale. Estendi i tipi e l'upcaster in modo che `upcast` restituisca la versione 3 per tutti gli eventi, senza `couponCode` per quelli più vecchi, e verifica che un evento versione 3 con un coupon lo mantenga.

<details>
<summary>Soluzione</summary>

```ts
type OrderPlacedV3 = { version: 3; orderId: string; totalCents: number; currency: string; couponCode?: string };

function upcastV3(event: AnyOrderPlaced | OrderPlacedV3): OrderPlacedV3 {
  if (event.version === 3) return event;
  const v2 = upcast(event);
  return { ...v2, version: 3 };
}

console.log(upcastV3({ version: 1, orderId: 'A-0999', total: 19.99 }));
// { version: 3, orderId: 'A-0999', totalCents: 1999, currency: 'CHF' }
console.log(upcastV3({ version: 3, orderId: 'A-1050', totalCents: 1800, currency: 'CHF', couponCode: 'WELCOME10' }));
// {
//   version: 3,
//   orderId: 'A-1050',
//   totalCents: 1800,
//   currency: 'CHF',
//   couponCode: 'WELCOME10'
// }
```

Gli upcaster si concatenano: la versione 1 passa alla 2, poi la 2 passa alla 3, e ogni passo è piccolo e testato una volta. Aggiungere un campo opzionale era una modifica compatibile: i consumer della versione 2 che ignorano `couponCode` continuano a funzionare senza alcuna modifica.

</details>

## Approfondimenti

- [Eventi, comandi e messaggi](../../basics/events-and-commands/)
- [Event sourcing e CQRS](../event-sourcing/)
- [Schema evolution and compatibility (documentazione Confluent, in inglese)](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
