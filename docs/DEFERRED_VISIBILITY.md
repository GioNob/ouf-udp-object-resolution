# UDP · Visibilità differita dei lotti

Stato sperimentale, spento. La migrazione V47 non iscrive fonti e non avvia run.
L'abilitazione richiede `ouf.udp.deferred-visibility.enabled`, il runtime delle
pubblicazioni, Gateway e IAM qualificati, il tenant del lake e il workload
Ingestion configurati. Nessun dato di installazione è incluso. Le due POST
private non fanno parte del manifest MCP.

## Autorità e confini

L'installazione governata deve fissare in `ouf_udp.lot_profile` la copia
approvata di Onboarding, tenant, fonte, riferimento nativo, terna di contratti
e abilitazione della nuova pratica. La tabella parte vuota. Nessuna richiesta
di Ingestion può iscrivere o aggiornare una pubblicazione. Il trigger impedisce
sia la sostituzione del pin sia il riuso della pubblicazione sul percorso
storico. Il ritiro permanente del pin tramite `revoked` esclude subito la
generazione dalla vista. Fermare l'ammissione a monte prima del drenaggio.

* `POST /api/internal/v1/udp/lot-handoffs` richiede `udp.candidate.write` sul run.
  L'ACK 201 segue il commit di busta, manifesto parziale, custodia del riferimento
  RAW e stato di ripresa.
* `POST /api/internal/v1/udp/lot-outcomes` richiede `ouf.udp.lot-outcome.write`.
  La ricevuta 200 vale anche se mancano consegne. Un conflitto restituisce 409.
* Il feed esistente espone le conclusioni API tramite la stessa sequenza
  delle posizioni. Le candidate non entrano nella coda di materializzazione v1.

Il worker verifica il bundle storico, il corpo del mapping e la pubblicazione
attiva tramite il client Gateway esistente. Rilegge RAW e tipi fuori transazione.
Sotto lock di fonte ricontrolla il mandato locale, il termine, il token del
worker, il manifesto congelato, la base, la sequenza e le cancellazioni.
Generazione, indici, archi e conclusioni vengono scritti in un solo commit.
I lettori HUMAN usano `lot_current` e `lot_visible_object`. La ricerca mediata
della chat non riceve istanze del nuovo ramo.

## Ripresa e limiti

Il tentativo di verifica è prenotato in DB prima delle letture. Lease di cinque
minuti, massimo 128 tentativi entro 24 ore dalla prima consegna, backoff
5/15/60/300/900 secondi più jitter fino al 20% e rispetto di Retry-After.
Solo un errore esplicitamente transitorio del client di pubblicazione
autorizza il retry. Le consegne ancora assenti lasciano il lotto in WAITING.
Una mancata corrispondenza a manifesto chiuso resta invisibile fino alla
scadenza. Ambiguità, prova mancante o errore permanente isolano il lotto.
L'unicità della sequenza impedisce di aggirare un buco cambiando ID.
La cancellazione nega l'intera partizione dipendente in attesa del ricalcolo.

Limiti interni iniziali per lotto di 10.000 consegne, 64 MiB di documenti e
64 MiB di letture RAW. L'ammissione di nuovi lotti ordinari si ferma a 128
lotti pendenti o 1 GiB pendente per fonte. Le cancellazioni conservano priorità.
La diagnostica può raggruppare per stato e motivo senza leggere i payload.

```sql
select state, reason, count(*) as lots, sum(accepted) as deliveries,
       sum(bytes) as stored_bytes, min(deadline) as earliest_deadline
from ouf_udp.lot_candidate
group by state, reason
order by state, reason;
```

Per D-080 fermare le nuove pratiche, drenare o isolare le candidate,
disabilitare il raccordo e conservare V47 con l'intera storia Flyway.
V46 non legge le tabelle dei lotti. La prova in CI mantiene il DB popolato,
un profilo disabilitato e un job v1 sospeso durante il ritorno. Il ripristino
del binario candidato non concede nuova autorità né rinnova i budget.

## Qualifica ancora necessaria

* Solo FULL_SNAPSHOT. Per il collegamento tra proiezioni serve lo stesso
  record RAW JSON verificabile e univoco. Il lettore API usa `properties`.
  Mancano una convenzione condivisa per i riferimenti alle occorrenze,
  gli array ripetuti, recordGroup, RAW CSV di intero file e delta non completi.
  Una chiave con identityScope può riusare l'identità di base solo a parità
  di pubblicazione e provenienza riconfermata. La sola presenza storica
  non fornisce un contributo corrente.
* Il profilo nativo deve attestare tipi, etichette delle relazioni e pin
  di tutti i contributi autonomi. Sono da concordare la rappresentazione
  nativa delle liste e le policy di condivisione tra fonti. Le superfici
  spaziali e di grafo avanzate restano separate dal nuovo indice.
* Restano da qualificare la distribuzione e revoca sincronizzata dei grant,
  il trasporto mTLS e Client Credentials, la ripresa HUMAN dopo esaurimento,
  la gestione di incidenti comuni a più lotti, la retention e la saturazione.
  Nessuna cancellazione automatica delle prove. Nessun invio di avvisi reali.
* Verificare con Java 21 e PostgreSQL i test LotContractTest e LotRuntimeTest,
  la regressione storica e il ritorno D-080. Il p99 nel test riguarda soltanto
  il replay locale di ACK già durevoli. Il costo in esercizio rimane da misurare.
