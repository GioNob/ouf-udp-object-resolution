# Rilascio della V75 (chiavi per lotto)

La V75 cambia le chiavi delle consegne e delle tabelle dei lotti. Gira all'avvio
di UDP, prima che il servizio apra la porta. È una sola transazione: riesce per
intero o non lascia nulla.

## Regola

**La versione vecchia si ferma prima della V75 e non si riaccende dopo, nemmeno
con un ritorno automatico.**

Sullo schema nuovo la versione vecchia riesce ancora a scrivere consegne, ma
ritiri, esiti e valori dei vocabolari falliscono. Alcuni di questi errori sono
trattati come rifiuti **definitivi**: un lotto corretto può restare fermo e non
riprendere da solo.

| Stato | Evento | Nuovo stato |
|---|---|---|
| Versione vecchia attiva | Traffico chiuso, tutte le repliche fermate, backup verificato | Fermo, V74 |
| Fermo, V74 | Avvio della versione nuova | Migrazione |
| Migrazione | Fine | Versione nuova attiva, V75 |
| Migrazione | Errore, blocco non ottenuto in 30 secondi, processo ucciso | Fermo, V74: si riavvia la versione nuova |
| Versione nuova attiva, V75 | Si vuole tornare indietro | Solo ripristino del backup, poi versione vecchia |

## Prima di cominciare

1. **Repliche.** Nessun contenitore della versione vecchia deve potersi
   riaccendere: né politica di riavvio, né aggiornamento graduale, né ritorno
   automatico dello strumento di rilascio.
2. **Righe presenti.** Contare le righe di `lot_delivery`, `lot_object`,
   `lot_edge` e `codelist_property_state`. Attesa e spazio dipendono da queste.
3. **Backup** del database concluso e riletto.
4. **Spazio libero** sul disco del database, secondo la tabella.
5. **Attesa di avvio** dello strumento di rilascio e dei controlli di salute,
   secondo la tabella. Se scade prima della fine, il lavoro torna indietro e
   ricomincia da zero: con un limite troppo corto non finisce mai.
6. **Riavvio automatico** della versione nuova attivo: dopo un'uccisione il
   database può finire l'istruzione in corso, e la partenza seguente può fallire
   sull'attesa di 30 secondi.

| Righe in ciascuna delle quattro tabelle | Durata misurata | Attesa di avvio da impostare | Spazio libero |
|---|---|---|---|
| fino a 100.000 | non misurata, attesi pochi secondi | 5 minuti | 1 GB |
| 1 milione | 22–23 s (900.000 consegne) | 5 minuti | 3 GB |
| 3 milioni | 124 s | 10 minuti | 8 GB |
| 9 milioni | 339 s | 30 minuti | 20 GB |

Le durate vengono da righe sintetiche su un computer condiviso. L'attesa è
almeno quattro volte la misura, perché il disco dell'installazione può essere più
lento. Lo spazio comprende indici, file temporanei e registro del database: è
stimato in proporzione da una misura con 900.000 consegne (circa 1,4 GB). Oltre
9 milioni di righe serve una prova su una copia.

## Durante e dopo

- Chi usa il servizio trova la connessione rifiutata fino alla fine.
- Ingestion conserva ciò che non ha ricevuto risposta e lo rimanda da sola. Un
  gruppo già ricevuto viene riconosciuto.
- I lotti in corso riprendono da dove erano.
- Verificare che l'ultima versione riuscita in `flyway_schema_history` sia
  almeno la 75 e che il controllo di salute risponda, poi riaprire il traffico.
- Facoltativo, a servizio acceso e in un momento tranquillo:
  `alter table ouf_udp.lot_delivery validate constraint lot_delivery_handoff`.
  Rilegge le consegne precedenti: 47 s con 3 milioni, 99 s con 9 milioni.
