# UDP · vocabolari controllati D-158

## Installazione

La copia di `ouf.codelist.v1` proviene da `ouf-source-onboarding` al commit
`344b292`. Il confronto con i blob Git comprende il manifesto. La verifica
SHA-256 del manifesto copre i 31 file normativi. Mantenere LF anche su Windows.

Con visibilità differita, Flyway deve leggere `classpath:db/migration,classpath:db/lot`.
V55 aggiunge le tabelle e le viste dei vocabolari nel secondo percorso.
V59 conserva le prenotazioni delle letture Semantic, le risposte temporanee
e le sessioni esaurite. Proteggere queste tabelle come la provenienza del lotto.
Non vengono ricostruite occorrenze dalle vecchie anomalie UNRESOLVED_CODE.
Senza originale, posizione e autorità occorre una rilettura autorizzata.

| Proprietà sotto `ouf.udp` | Uso |
|---|---|
| `codelist-v1-enabled` | false. Abilita nuove attestazioni e installazioni. |
| `codelist-gateway-url` | Obbligatorio con `codelist-v1-enabled=true`. Impostare `OUF_UDP_CODELIST_GATEWAY_URL` sul nome HTTPS dedicato del Gateway, senza credenziali, percorso, query o frammento. Solo MANIFEST_U, PAGE_U, ARTIFACT_U, RECHECK e PROBE_RECHECK usano questo indirizzo. Le altre rotte mantengono `execution.gateway-url`. |
| `codelist-recovery-enabled` | false. Avvia il recupero e abilita READ e PROBE con codelist-v1, execution e deferred-visibility attivi. |
| `codelist-index-directory` | Directory persistente preesistente, riservata al servizio, con pubblicazione atomica dei file. |
| `codelist-identity-key` | Segreto stabile Base64 di almeno 32 byte decodificati. Fornire dal gestore dei segreti. La rotazione richiede migrazione delle identità. |
| `codelist-pending-limit` | Rimossa: il numero di occorrenze aperte non ferma mai un lotto o un aggiornamento. Un valore ancora impostato viene ignorato. |
| `codelist-heap-fraction` | 0.4. Parte della memoria massima della JVM per i vocabolari compilati. Maggiore di 0 e minore di 1. |
| `codelist-v2-cache-bytes` | 536870912. Tetto in byte di heap: vale il minore fra questo e la parte precedente. |
| `codelist-recheck-path` | Per il recupero impostare `/api/internal/v1/ingestion/codelist/recheck`. |
| `execution.csv-token-directory` | Anche per gli scambi del vocabolario, file distinti con nome uguale allo scope esatto di ciascun POST uscente. |
| `codelist-slot-minutes` | 60. Le letture nuove da Semantic aperte insieme sono al massimo 16. Una lettura che non riesce entro questo tempo lascia il posto alle altre e continua a essere ritentata. |
| `codelist-poll-ms` | 1000. Per ciclo e istanza, circa 16 occorrenze confrontate e una consegna. Un ciclo a riposo costa pochi millisecondi, con qualunque numero di dubbi aperti e di fonti installate. |

Distribuire prima migrazione e lettori spenti. Prima del CHECK verificare
le protezioni MCP e configurare chiave e directory. CHECK ottiene da Semantic
gli artefatti mancanti e li deposita come file `<64 cifre esadecimali di H>.json`.
Sono richiesti indice completo, ricevuta, evidenza e l'eventuale mappa locale.
Il limite locale è 64 MiB per documento, compreso l'indice ricomposto da UDP.
Conservare almeno altri 64 MiB liberi sul volume. Il percorso deriva dalla sola impronta.
Una mancanza temporanea restituisce indisponibilità e un contenuto discordante impedisce l'uso.

### Memoria dei vocabolari

UDP tiene in memoria una sola copia di ogni indice, qualunque sia il numero di
fonti e regole che lo usano. Anche il motore di ricerca v3 è condiviso, quando
le regole pongono la stessa domanda allo stesso indice. Ricevute e prove restano
di ogni fonte.

Il peso è la memoria della JVM che indice e motore possono raggiungere, non i
byte JSON. Lo spazio viene riservato prima di riempirlo. Quando più vocabolari
non stanno insieme, si alternano a turni di 15 secondi e tornano dai file della
directory, senza interrogare Semantic. Un vocabolario che da solo supera il
limite è rifiutato subito: CHECK risponde 422 con `UDP_CODELIST_MEMORY_LIMIT` e
il registro riporta i byte richiesti e quelli disponibili. Il lavoro già
approvato resta in attesa con lo stesso motivo e riprende quando il limite
aumenta. Come ordine di grandezza, 35.700 concetti con le etichette chiedono
220 MB: dare alla JVM almeno 1 GB, per esempio con `-XX:MaxRAMPercentage=70` in
un contenitore da 1,5 GB. Senza questa opzione la JVM usa un quarto della
memoria del contenitore.

Un processo senza memoria termina con codice 3. `ExitOnOutOfMemoryError` vale
per l'errore esplicito. `UDP_MEMORY_EXHAUSTED` indica invece che per due minuti
almeno l'80% del tempo è servito a raccogliere memoria e che le raccolte hanno
lasciato occupato almeno l'85% della heap. Il contenitore deve avere una
politica di riavvio che riparta dopo un codice diverso da zero. Il lavoro in
corso riprende come dopo ogni altro arresto.

Concordare `extensions: ["ouf.codelist.v1"]` in publication ed evidence del CHECK, nelle due
attestazioni di INSTALL e nella richiesta di verifica dell'installazione per il grant.
Restano validi i controlli preesistenti di autorità, pin, THS e generazione.
L'approvazione e la verifica dell'eventuale delega additiva spettano a Onboarding.
UDP non genera approvazioni. Per il trasporto il validatore applica il profilo
esteso in Java e conserva lo schema RC3 originale. Una ripetizione del lotto
è identificata dagli indici di lotOccurrence. Una proprietà scalare ammette
una prova singola o un array di una prova per handoff.

## Scambio con Onboarding, Semantic e Ingestion

Il pacchetto di Onboarding è in `contracts/ouf.codelist-exchange.v1`.
Verificare il manifesto prima di eseguire `node verify.mjs`. La CI controlla
anche il collegamento al manifesto di `ouf.codelist.v1`. I selettori della
pratica con prove dei lettori viaggiano solo tra MCP, Onboarding e Semantic.
La suite verifica l'intero gruppo da PROPOSE a VERIFY, pagine e pin CSV.
Gli schemi UDP escludono questi campi aggiuntivi.

Il Gateway deve autorizzare il certificato e il token di servizio con il solo
scope corrispondente alla rotta di `routes.json`. Per UDP servono
`ouf.semantic.row-model.read`, `ouf.semantic.codelist.artifact.read`,
`ouf.ingestion.codelist.recheck` e `ouf.ingestion.codelist.recheck.probe`.
I due ultimi scope servono solo per il recupero. La lettura fallita conserva
richiesta e pagina esatte. Il worker riprende una lettura per ciclo, anche
dopo riavvio. La sonda positiva abilita una sessione successiva. Solo un
CHECK autenticato può completare il deposito e ottenere l'attestazione.
Il chiamante ripresenta lo stesso candidato dopo il 503. Il limite di ammissione
è 16 letture aperte e 1 GiB stimato per le risposte temporanee, riservando
64 MiB per lettura in corso. Dopo la rilettura del file verificato UDP libera
la copia temporanea e conserva i contatori.

### Errori transitori

UDP tratta come attesa ogni 5xx, compreso il 500 del contratto, per letture
idempotenti e comandi deduplicati. La regola vale solo per gli scambi dei
vocabolari. Un esito di trasporto sconosciuto conserva l'intento durevole. Un
corpo discordante, un diniego o una deriva restano definitivi.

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

### Dove cercare i dubbi da riprendere

`codelist_recheck` ha una riga per ogni gruppo di occorrenze aperte con la stessa
pubblicazione, generazione, proprietà e regola confrontata. La riga dice solo dove
guardare. Il permesso si legge da `codelist_target` e `lot_authorized` prima di ogni effetto.

| Stato | Evento | Transizione persistente |
|---|---|---|
| Assente | Prima occorrenza aperta | SETTLED con segnale |
| SETTLED | Segnale, stessa regola installata | SETTLED. La riga sparisce quando non resta nulla di aperto |
| SETTLED | Segnale, altra regola installata | COMPARING dalla prima occorrenza |
| COMPARING | Gruppo letto, ne restano altre | COMPARING, con il punto raggiunto salvato |
| COMPARING | Segnale durante il confronto | COMPARING. Riparte subito se la pubblicazione è cambiata, altrimenti rifà un giro alla fine |
| COMPARING | Ultima occorrenza | SETTLED se tutte permesse, altrimenti WAITING |
| COMPARING | Nessun permesso | WAITING, le operazioni escono dalla coda (`suspended`) |
| WAITING | Segnale oppure il proprio turno | Nuovo confronto |

Il segnale lo scrive la stessa transazione che cambia qualcosa: installazione, revoca
o disattivazione, controllo dell'autorità, sblocco della fonte, occorrenza aperta o cambiata.
Un permesso può tornare anche solo con il tempo: perciò ogni ciclo riprova una riga WAITING, a turno.
Ogni ciclo verifica inoltre una riga qualsiasi, a turno, contro la pubblicazione
installata: un segnale perso si recupera così. La macchina è in `CodelistRecheck.java`.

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

La macchina è in `CodelistRetry.java`. V55 separa il
numero di sessione, il cumulativo e le sonde. `CodelistRecoveryStore` serializza
per operazione e riserva una sola sonda oraria per tenant, fonte, dipendenza e
operazione guasta. PostgreSQL determina l'ora di inizio, le scadenze, le
prenotazioni e i rinnovi. La soglia delle 24 ore include il tempo di esecuzione.
Prima della lettura il worker controlla versione e autorità, consuma una sola
volta la prenotazione condivisa e fa decorrere l'ora dal controllo. Il gateway
ripete il controllo dopo le attese di ammissione, subito prima dell'invio.
Una risposta richiede ancora la stessa prenotazione valida. Alla scadenza il
lavoro resta disponibile per la ripresa automatica.
L'esito positivo consente la verifica ordinaria successiva. Non attribuisce
autorità e non produce ricevute. I controlli di autorizzazione restano necessari.

Ogni regola verificata del profilo immutabile registra il proprio avanzamento.
Il rinnovo vale fino a due minuti entro il termine della sessione. Il delta
rinnova nello stesso passaggio anche la prenotazione del dispatcher.

* **Occorrenze**. La ripresa riusa il contesto dell'occorrenza e la risposta
  verificata prima della proiezione. Sostituire la destinazione azzera questi
  dati e richiede una nuova verifica. La sonda legge il solo artefatto guasto per impronta,
  il RAW originario o la destinazione della proiezione. Per RECHECK interroga
  esclusivamente `/api/internal/v1/ingestion/codelist/probe`, legando la
  risposta alla richiesta, alla generazione e al fence. La rivalutazione
  ordinaria ripresenta la richiesta già registrata e ne riconcilia la risposta.
  Dopo la preparazione del contesto, la chiave resta vincolata al medesimo
  intento. Una diversa regola autorizzata ha una chiave distinta.
* **Primo lotto**. Prima dell'ACK, Ingestion conserva la consegna. UDP restituisce
  503 per indisponibilità e riprende autonomamente la verifica del profilo
  immutabile. Anche l'INSTALL sospende la lettura del vocabolario in attesa
  dello stesso artefatto. Il worker non installa profili e non emette ACK.
* **Delta**. Per lo stesso input il worker conserva le sole celle di provenienza
  necessarie al salvataggio. Verifica l'autorità sul contenuto esatto del profilo
  sia in lettura sia al salvataggio. Se manca, la sonda richiede lo stesso tenant,
  fonte, riferimento e impronta del profilo autorizzato. La sonda salta la
  materializzazione e verifica la lettura guasta. Per Semantic usa una sola
  tupla sulla rotta batch o GET fallita, senza fallback. Per un file usa
  una sola lettura con controllo d'impronta, anche a cache calda. Il limite
  per file resta 64 MiB. Le letture RAW e RECHECK dipendono dai limiti
  esistenti dei rispettivi servizi.

Per la disattivazione fermare prima il recupero delle occorrenze e poi le
nuove pubblicazioni. Conservare lettori, artefatti, chiavi, prove e scadenze
finché le pubblicazioni installate restano attive.

## Ritorno a main

Il ritorno supportato è al codice di `main` precedente all'introduzione dei
vocabolari. Interrompere le nuove consegne che richiedono l'estensione e
completare la disattivazione prima del cambio di versione. Conservare lo schema
e la cronologia Flyway. Il codice di `main` usa le proprie migrazioni e gestisce
la ripresa delle pubblicazioni tramite `materialization_job` e `handoff_event`.
Le operazioni dei vocabolari rimangono in PostgreSQL per la successiva
riattivazione della versione che le gestisce.
