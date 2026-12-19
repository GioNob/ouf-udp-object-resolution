# UDP · vocabolari controllati D-158

## Installazione

La copia di `ouf.codelist.v1` proviene da `ouf-source-onboarding` al commit
`344b292`. Il confronto con i blob Git comprende il manifesto. La verifica
SHA-256 del manifesto copre i 31 file normativi. Mantenere LF anche su Windows.

Con visibilità differita, Flyway deve leggere `classpath:db/migration,classpath:db/lot`.
La prima versione libera è V55. V49–V54 appartengono già al secondo percorso.
Non vengono ricostruite occorrenze dalle vecchie anomalie UNRESOLVED_CODE.
Senza originale, posizione e autorità occorre una rilettura autorizzata.

| Proprietà sotto `ouf.udp` | Uso |
|---|---|
| `codelist-v1-enabled` | false. Abilita nuove attestazioni e installazioni. |
| `codelist-recovery-enabled` | false. Avvia il recupero con execution e deferred-visibility attivi. |
| `codelist-index-directory` | Directory locale protetta, popolata dal distributore degli artefatti verificati. |
| `codelist-identity-key` | Segreto stabile Base64 di almeno 32 byte decodificati. Fornire dal gestore dei segreti. La rotazione richiede migrazione delle identità. |
| `codelist-pending-limit` | 100000 occorrenze aperte per tenant e fonte. |
| `codelist-recheck-path` | Percorso relativo alla radice del gateway HTTPS, obbligatorio per il recupero. |
| `codelist-poll-ms` | 1000. Al massimo 16 nuove operazioni e una consegna per ciclo e istanza. |

Distribuire prima migrazione e lettori spenti. Prima del CHECK verificare
le protezioni MCP, configurare chiave e directory e installare gli artefatti
come file immutabili `<64 cifre esadecimali di H>.json` con sostituzione atomica.
Sono richiesti indice completo, ricevuta, evidenza e l'eventuale mappa locale.
Il limite locale è 64 MiB per documento. Un produttore paginato deve consegnare
l'indice completo ricomposto e attestato. Il percorso deriva dalla sola impronta.
La cache conserva al massimo 32 regole compilate. Una mancanza temporanea
restituisce indisponibilità e un contenuto discordante impedisce l'uso.

Concordare `extensions: ["ouf.codelist.v1"]` in evidence del CHECK, nelle due
attestazioni di INSTALL e nella richiesta di verifica dell'installazione per il grant.
Restano validi i controlli preesistenti di autorità, pin, THS e generazione.
L'approvazione e la verifica dell'eventuale delega additiva spettano a Onboarding.
UDP non genera approvazioni. Per il trasporto il validatore applica il profilo
esteso in Java e conserva lo schema RC3 originale. Una ripetizione del lotto
è identificata dagli indici di lotOccurrence. Una proprietà scalare ammette
una prova singola o un array di una prova per handoff.

## Esercizio e ripresa

UDP verifica il valore sulla cella RAW prima dell'ACK del lotto e nuovamente
prima della promozione. Per OBSERVED_AT usa sourceIdentity.observedAt in API
e acquiredAt in CSV. Per il percorso incrementale il job verifica il profilo
installato e l'item del lake prima della materializzazione. Restano ammessi
FULL_SNAPSHOT e le proiezioni scalari compatibili. Il delta diretto richiede
il nodo record. Non abilitare eventi parziali o liste di prove multiple sullo
stesso campo. Una dipendenza nuova in CSV richiede una nuova lettura governata.

Gli originali restano nel perimetro di provenienza protetta. Escludere le
tabelle codelist da ruoli di lettura esterni, log SQL con parametri, esportazioni
e strumenti MCP. LotServing filtra conceptStatus per proprietà. Nessuna API
di questo modulo invia dati alla chat. Verso MCP è ammesso solo il riepilogo
contrattuale di esiti e conteggi. La vista interna codelist_pending_counts
serve agli operatori, non è un payload MCP.

Abilitare il recupero dopo la prova di riconciliazione. Ingestion deve esporre
sul gateway un POST di sola rivalutazione autorizzata col token del servizio
e mTLS. Accetta RECHECK_REQUESTED, restituisce RECHECK_COMPLETED e riconcilia
su idempotencyKey. Non configurare una rotta con effetti non deduplicati.
Il riferimento all'originale è il rawObjectRef del lake. Verificare insieme
a Ingestion la selezione delle ripetizioni tramite occurrenceId e provenienza.

La pubblicazione più recente della stessa unità deve avere configRevision
superiore, stessa famiglia e stessa destinazione con etichetta e policy compatibili.
Il worker ricontrolla la prova e applica sotto lock della fonte, con versione,
fence e ricevuta atomica. Il lotto conserva la generazione immutabile e deriva
la revisione di proprietà in codelist_projection. La lettura corrente la compone
solo con autorità valida. Lo storico del lotto continua a paginare per generazione
di fonte. Il percorso API usa i normali checkpoint e delta ricostruibili, senza
avanzamento del cursore. STILL_UNRESOLVED conclude il tentativo su quella regola.

Il profilo D-155 attende 5/15/60/300/900 secondi più jitter fino al 20%,
rispettando Retry-After. A 128 tentativi o 24 ore l'operazione passa a PROBE
con incidente persistente. Le sonde ripetono la lettura idempotente alla
cadenza più lunga. La prima risposta valida avvia e conclude la sessione
successiva sullo stesso effetto. Per tornare indietro disattivare prima il
recupero e poi le nuove pubblicazioni, mantenendo lettori, artefatti, chiavi,
prove e scadenze finché le pubblicazioni installate restano attive.

## Verifiche

Con JDK 21 e dipendenze disponibili in locale, dalla radice del modulo

```powershell
mvn -o "-Dtest=LotContractTest,LotCompatibilityTest,LotValuesTest,LotCsvQualityTest,LotCsvReviewTest,CodelistValueVerifierTest,CodelistRecoveryRuntimeTest" test 2>&1 | Select-Object -Last 30
mvn -o "-Dtest=LotRuntimeTest,LotHeadPostgresTest,CanonicalMaterializerRuntimeTest,CodelistPostgresTest" test 2>&1 | Select-Object -Last 30
```

Per la seconda prova usare solo PostgreSQL/PostGIS dedicato ai test con
OUF_UDP_DB_URL, OUF_UDP_DB_USER e OUF_UDP_DB_PASSWORD. Le fixture del modulo
azzerano le tabelle di prova.

Restano da qualificare la distribuzione Semantic, le attestazioni incrociate,
la rotta di rivalutazione, il recupero di relazioni sospese, i due worker
concorrenti, arresti ai confini dell'effetto, una reale indisponibilità di più
ore, la revoca e il cambio di pubblicazione durante la pausa, la saturazione
e l'isolamento tra tenant. I test delle soglie con tempo sintetico non dimostrano
la ripresa end-to-end.
