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

### Ripresa D-174 · profilo v1

| Stato | Evento | Transizione persistente |
|---|---|---|
| READY, RUNNING scaduto | Scadenza raggiunta, meno di 128 tentativi e meno di 24 ore | RUNNING, prenotazione di due minuti al massimo, incremento dei tentativi di sessione e cumulativi |
| RUNNING | Errore temporaneo con altro tentativo ammesso | READY, causa e scadenza con attese di 5/15/60/300/900 s, jitter fino al 20% e Retry-After |
| READY, RUNNING | Limite raggiunto o prossima lettura oltre la finestra | PROBE, chiusura della sessione con incidente OPEN |
| PROBE, PROBING scaduto | Ora trascorsa e ammissione consentita | PROBING, prenotazione dell'ora prima dell'I/O, incremento delle sole sonde |
| PROBING | Indisponibilità o prova non pertinente | PROBE, resta la causa originale. Un arresto conserva l'ora prenotata |
| PROBING, PROBE | Riscontro positivo sulla stessa causa dopo l'esaurimento | READY, sessione successiva con zero tentativi. Restano storico, cumulativo e incidente |
| RUNNING | Verifica o effetto confermato | VERIFIED o esito contrattuale. Incidente risolto quando termina l'ultimo lavoro interessato |
| Stati attivi | Revoca, sostituzione, errore definitivo | REVOKED, STALE_TARGET o INVALID. Nessuna pubblicazione da una prenotazione superata |

La macchina è in `CodelistRetry.java`. V55, ancora in sviluppo, separa il
numero di sessione, il cumulativo e le sonde. `CodelistRecoveryStore` serializza
per operazione e riserva una sola sonda oraria per tenant, fonte, dipendenza e
operazione guasta. Una risposta tardiva deve superare il controllo del fence
e della scadenza. La soglia delle 24 ore include il tempo di esecuzione.
L'esito positivo consente la verifica ordinaria successiva. Non attribuisce
autorità e non produce ricevute. I controlli di autorizzazione restano necessari.

* **Occorrenze**. La sonda legge il solo artefatto guasto per impronta,
  il RAW originario, la destinazione della proiezione o una sola rivalutazione
  idempotente sulla rotta di Ingestion. La rivalutazione usa la richiesta già
  registrata e ne riconcilia la risposta. Solo il percorso ordinario applica
  l'effetto. La sostituzione della pubblicazione a parità di chiave conserva
  la sessione e la pausa. Una diversa regola autorizzata ha una chiave distinta.
* **Primo lotto**. Prima dell'ACK, Ingestion conserva la consegna. UDP restituisce
  503 per indisponibilità e riprende autonomamente la verifica del profilo
  immutabile. Anche l'INSTALL sospende la lettura del vocabolario in attesa
  dello stesso artefatto. Il worker non installa profili e non emette ACK.
* **Delta**. Il dispatcher conserva il lease del job. La sonda salta la
  materializzazione e verifica la lettura guasta. Per Semantic usa una sola
  tupla sulla rotta batch o GET fallita, senza fallback. Per un file usa
  una sola lettura con controllo d'impronta, anche a cache calda. Il limite
  per file resta 64 MiB. Le letture RAW e RECHECK dipendono dai limiti
  esistenti dei rispettivi servizi. Non esiste un endpoint di salute equivalente.

Per la disattivazione fermare prima il recupero delle occorrenze e poi le
nuove pubblicazioni. Conservare lettori, artefatti, chiavi, prove e scadenze
finché le pubblicazioni installate restano attive.

## Verifiche

Nel task 232 le sei prove iniziali sono fallite sulle transizioni precedenti
estratte dall'outbox. Le prove successive coprono anche 48 ore simulate,
una seconda sessione esaurita, Retry-After, file mancanti o alterati e
un server HTTP locale per Semantic. Su Windows passare la directory dei
temporanei alla JVM di Surefire. Usare il repository Maven della worktree
dopo avervi installato l'SDK di autorizzazione.

```powershell
New-Item -ItemType Directory -Force target/junit-tmp | Out-Null
mvn -o "-Dmaven.repo.local=$PWD/target/m2" `
  "-DargLine=-Djava.io.tmpdir=$PWD/target/junit-tmp" `
  "-Dtest=CodelistRetryTest,CodelistRecoveryRuntimeTest,CodelistValueVerifierTest,PublicationAccessFailureTest,SemanticReferenceBatchTest,CodelistProbeTest,LotContractTest,LotCompatibilityTest" test
```

Le prove PostgreSQL del task sono scritte e non eseguite localmente.
`CodelistRetryPostgresTest` verifica il conteggio dopo arresto, la sonda
condivisa, un lotto indipendente e il delta. In `LotRuntimeTest` le prove
`firstLotAndInstallWaitForTheirOwnArtifact` e
`exhaustedOccurrenceProbesOnlyItsFileAndRevocationFencesReply` verificano
i worker e una revoca durante la sonda.

Usare solo PostgreSQL/PostGIS dedicato ai test con
OUF_UDP_DB_URL, OUF_UDP_DB_USER e OUF_UDP_DB_PASSWORD. Le fixture del modulo
azzerano le tabelle di prova.

Restano da qualificare la distribuzione Semantic, le attestazioni incrociate,
la rotta di rivalutazione, il recupero di relazioni sospese, i due worker
concorrenti, arresti ai confini dell'effetto, una reale indisponibilità di più
ore, la revoca e il cambio di pubblicazione durante la pausa, la saturazione
e l'isolamento tra tenant. I test delle soglie con tempo sintetico non dimostrano
la ripresa end-to-end.
