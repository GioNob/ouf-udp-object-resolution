# UDP · Sprint 05 / 35 · qualifica offline

**Esito parziale. Profilo spento.** Base `4134e1ec46bde4af170b8950279e5a32efd44c2f`.
Nessuna prova sul sito, attestazione di rollback o autorizzazione di apertura.
[Inventario e scarti](LOT_MATRIX.md) e [registro D-065](CONFIGURATION_REGISTER.md).

## Raccordo privato proposto per 32, 34, 36 e 37

Congelare con le controparti [lo stesso vettore](../src/test/resources/lot-control.json)
prima dell'integrazione. Questi nomi e la forma dell'audit richiedono conferma.
Gateway privato, certificato client validato dal listener, token SERVICE con
issuer e audience dell'installazione, client separati e grant IAM sulla fonte.
Nessuna discovery pubblica. Il servizio verifica il certificato presente e valido
e il principal IAM. Catena di fiducia e associazione del peer al client sono
da provare nel profilo 36/37. Per un diniego di autenticazione non si accetta
l'ambito dichiarato nel messaggio come autorità di revoca. Le prove correnti
sono a scadenza e i buchi osservati chiudono la lettura.

* Per `POST /api/internal/v1/lake/objects` l'assenza di
  `X-OUF-Lake-Receipt` conserva la risposta storica. Un solo valore
  `ouf.raw-receipt.v2` richiede profilo attivo, Ingestion, `datalake.write`,
  fonte, run e zona RAW. Valore non supportato o profilo spento dà 406.
  Il corpo esteso restituisce `objectRef,contentHash,durable,typeCode,state`.
  La verifica rilegge catalogo e byte, anche su deduplica. Per COMPACTED
  verifica pack e segmento. La policy di scrittura storica può creare una
  nuova copia VERIFIED di una precedente COMPACTED.
* `POST /api/internal/v1/udp/lot-control/{producer}/{kind}` è JSON chiuso,
  senza query, fino a 2 MiB. Scope `ouf.udp.lot.<producer minuscolo>.<kind>`.
  Produttore e azione sono vincolati nel percorso. Corpo comune con
  `eventId,tenant,sourceId,bundleRef`. Un solo `Idempotency-Key` uguale a
  eventId UUID. ACK HTTP 200 dopo commit con `eventId,bodyHash,receiptRef,duplicate`,
  H del corpo intero. Il destinatario è UDP. Ripetizione identica conserva
  la ricevuta, collisione 409 con diniego persistito. L'ACK di installazione
  riguarda la presa in carico. L'esito del job deve essere INSTALLED.
* ONBOARDING/withdrawal aggiunge `sourceSequence,versionId,effectiveAt`.
  Il primo è un intero da 1 per tenant e fonte attraverso i bundle. Il
  secondo è un UUID opaco. Il diniego è conservativo già alla ricezione
  anche per decorrenza futura. Un buco blocca la fonte fino al completamento,
  il bundle ritirato rimane negato. Un conflitto di sequenza richiede intervento.
* ONBOARDING/authority e AUTHORIZATION/authority aggiungono
  `sequence,version,configRevision,effectiveAt,freshUntil,denied,withdrawalHead`.
  Sequenza da 1 e versione strettamente crescente per produttore, tenant,
  fonte e bundle. V48 conserva configRevision nel campo storico version.
  V49 registra separatamente i due contatori e la testa V61 nota, non decrescente
  (zero se ignota). Le due autorità devono risultare complete e correnti.
  Limite locale della prova positiva 24 ore. Un diniego resta tale anche con
  nuovi assensi. Testare rinnovi tempestivi e orologi con i produttori.
* ONBOARDING/install aggiunge `candidate`, busta nativa archiviata inclusi
  entrambi gli attestati. H del candidato originale esclude solo
  `evidence.attestations`. Preflight e installazione sono distinti. Il worker
  risolve storico, mapping e pubblicazione attiva fuori dalla transazione,
  verifica i pin e conclude sotto blocco di fonte. Il canale 32 garantisce
  la provenienza dell'attestazione di 34, da qualificare con l'archivio reale.
* Solo CSV richiede anche `asset={fileHash,unitProfileRef,rowHashes}`
  da 32. SHA-256 dei byte con prefisso come nel modello approvato,
  H di ogni oggetto JSON INCLUDE, stringhe originali e null, nell'ordine
  da zero prima delle esclusioni, massimo 10.000 posizioni. Il file rimane
  presso 32. Ogni handoff CSV di 34 invia `X-OUF-File-Hash`. UDP verifica
  file, unità, posizione e H della riga riletta. Un cambio su colonne escluse
  si rileva tramite il digest del file verificato dai produttori. UDP non
  possiede i byte integrali per ricalcolarlo. Una falsa attestazione di
  custodia non è rilevabile dal solo oggetto proiettato.
* AUTHORIZATION/decision aggiunge `ingestionRunId,handoffId,decisionRef,occurrenceRef,itemSha256,disposition`.
  Il grant copre il run. Serve audit locale HUMAN APPROVED con capability
  di approvazione UDP, action uguale alla disposizione e evidence_hash uguale
  a H del corpo senza eventId. Nessun audit generato dal ricevente. Occorrenza
  nativa api-page e digest nativo a 64 hex. APPLIED richiede un definitivo,
  TERMINAL_DISCARD e RETRY_AUTHORIZED richiedono HELD. Quest'ultimo non chiude
  il cursore. Da confermare con il titolare THS la produzione di questo audit.
* Handoff 201 con chiave obbligatoria ed esito 200 anche anticipato restano
  separati. H della chiave derivata conserva `sha256:`. Identità della radice
  API, digest nativo e chiave tecnica non sono intercambiabili. Rileggere
  il feed da after=0 e le conclusioni con gli stessi grant sul run.
  Il checkpoint appartiene a 34.

## Riproduzione isolata

Java 21, Maven con cache completa, PostgreSQL/PostGIS sintetico dedicato
e variabili di test `OUF_UDP_DB_URL`, `OUF_UDP_DB_USER`,
`OUF_UDP_DB_PASSWORD`. Le suite troncano tabelle della fixture. Mai usare
un DB condiviso con installazioni. Nessun contatto con servizi reali.

```sh
python -B -X utf8 -m unittest discover -s tests -v
python -B -X utf8 scripts/ci/verify-live-migration-compatibility.py
python -B -X utf8 scripts/ci/verify-pet-traceability.py
mvn -o -B -ntp test
mvn -o -B -ntp "-Dtest=Lot*Test,*Lake*Test,HandoffOutcomeApiTest" test
mvn -o -B -ntp "-Dtest=LakeLifecycleRuntimeTest#pairedRawLoad" -Dlot.load=true test
python -B scripts/test-lot-return.py <profilo-di-prova.json>
```

Gli output JUnit sono in `target/lot-exchange`. Passare raw-request.json e
raw-receipt.json senza arricchimenti a LotSource.verifiedRaw di 34, poi
ripetere con digest, tipo e stato alterati. Questi output sono disponibili
solo dopo esecuzione. Il vettore statico non costituisce una ricevuta reale.
La prova congiunta richiede anche gli altri proprietari e i loro driver.

Giro 25 f286425. Verificare prima le 51 impronte H v2. Le copie in
`src/test/resources/giro25` includono i due cataloghi e i JSON originali.
LotGiro25Test usa i piani congelati e simula l'emissione dei contributi
dei sei casi con export. Esegue LotOccurrence e LotGraph, scrive Turtle nel
sottoinsieme N-Triples dei vettori, rilegge e ordina i termini N3. Verifica
la biiezione degli ID tecnici, conserva IRI e lessico decimale. Il lettore
di test è limitato ai termini semplici presenti, senza escape complessi.
Il confronto v1 è un adattamento del piano al nucleo del grafo, non prova
il percorso v1 nativo. Il file matrix.json riporta gli array attesi e osservati.
Classificazioni, proposte e rettifiche sono di 31/32, intento e riconciliazione
di 32/33. Estensioni OUF separate in LotContractTest, LotAlignmentTest e
LotRuntimeTest. I negativi UDP verificano il rifiuto. Il motivo di riferimento
non è un codice diagnostico Java attestato.

## D-080 e installazione

La CI esistente ricostruisce revisioni fino a V47 contro V48. La sua ultima
base è `7c5832c0ce596f8bbecbc02138d123a365c3f16c`. Mancano digest
dell'immagine **in esercizio** e configurazione equivalente verificata.
**Ritorno non attestato.** Senza alterare i workflow, la migrazione V49
(CRC32 Flyway 989364107) usa una seconda posizione esplicita. Prima
dell'abilitazione impostare `SPRING_FLYWAY_LOCATIONS=classpath:db/migration,classpath:db/lot`
su tutte le repliche candidate anche nei riavvii. Conservare questa selezione
per ogni evoluzione dello schema. Coordinare l'inclusione di V49 nel treno
prima di altre migrazioni. L'avvio v2 controlla la vista lot_control_ready.
Con il solo percorso standard si resta a V48 e v2 deve restare spento.

Restano intatte tabelle, vincoli e dipendenze V1–48 di intake, RAW, audit,
materializzazione, feed e cronologia. V49 aggiunge il registro di controllo,
la prova asset e una vista, restringe l'ammissibilità delle tre viste
lot_authorized, lot_current e lot_readable_delivery senza cambiarne le colonne.
I vecchi eventi privi di prova autenticata non autorizzano letture. Nessuna
abilitazione automatica. Prima dei produttori servono Gateway privato, IAM,
mTLS e storico disponibili. Solo pratiche nuove con terna intera. D-129 e
SCHEMA non generano avvii UDP. La linea V è incompleta. DELTA_PATCH e
PROPERTY_EVENTS restano negati anche con base. Mancano contratto negoziato
degli invariati, ricalcolo dopo un buco e prova di riavvio del cursore.

Il test di ritorno richiede un profilo JSON privato con synthetic=true,
network Docker interna, postgres con etichetta ouf.synthetic=true e solo
quella rete, role, database, app, previousSchema e immagini locali
predecessor, candidate e driver per riferimento completo con digest.
predecessorProfile, candidateProfile e driverProfile sono percorsi di
profili Docker sintetici forniti dalla composizione. Profilare separatamente
host DB, storage, issuer e realm IAM anche esterni, audience, URL Gateway,
mTLS, tenant, client, porte, reti e percorsi dei materiali di prova.
Il driver 37/38 deve attendere readiness e restituire JSON con gli assert
booleani elencati nello script per seed-v1, candidate e return-v1.
Nessun pull. Il test confronta RepoDigests e Image del container, identità DB,
storia Flyway, scritture v1 e v2 e persistenza dei dinieghi.
Mancano driver composto, immagini e profilo, il solo controllo CLI non basta.

Fermare nuovi avvii, mantenere ritiri e ACK, drenare job e installazioni,
isolare le candidate incompatibili e verificare assenza di scrittori tardivi.
Tornare all'immagine esatta con v2 isolato sullo stesso DB. Conservare
mediazione e veti, provare lettura, nuova scrittura, retry e diniego del replay
piatto. Nessun SQL inverso o ripristino di backup. Se fallisce mantenere
chiuso lo scope e qualificare un ponte.

## D-082 · evidenze predisposte per il coordinatore

| Matrice UDP | Riferimento | Verifica e limite |
|---|---|---|
| PET §96 | LotRuntimeTest, LotGiro25Test | Esito anticipato, manifesto, crash, puntatore unico, indici, archi, aggregati e diniego. JUnit e PostgreSQL da eseguire |
| PET-udp-002 r.16 | lostResponseAndFailureBeforeCommitRetainOneEffect | Idempotenza e replay discordante in integrazione |
| PET-udp-015 r.29 | timeDurableReceiptSeparatelyFromAuthorizedRead | Run, receipt, handoff, lineage, visibleHash. Collegamento MCP e coppia in esercizio da 33/38 |
| PET-udp-018 r.37 | LakeLifecycleRuntimeTest | RAW verificato, copie e segmenti. Selettività NORMALIZED/CURATED da 34 |
| PET-udp-122 r.153 | LotRuntimeTest, HandoffLakeCommitRuntimeTest, HandoffOutcomeApiTest | Rollback, ACK perso e dinieghi. Watermark composto e fault injection da qualificare |

## Misure D-135 §4 · consegna a 33/37

| Tratto | p99 spento / acceso in ms | Campioni eseguiti |
|---|---|---|
| Stato, pagine e decisione | N/D, competenza 32/33 | 0 |
| RAW durevole | N/D, manca runtime | 0 |
| ACK handoff durevole | N/D, manca PostgreSQL | 0 |
| Prima lettura autorizzata | N/D, manca PostgreSQL | 0 |

Il test opt-in pairedRawLoad usa seme 3505, 3.000 run sintetici per profilo,
100 thread, 1.000 campi per oggetto, 100 oggetti preesistenti, 40 ms per verso.
Stessa JVM e DB, storage in memoria e IAM simulato. Scrive raw-off.csv e
raw-on.csv con runId, fase, stato, tempi in ns di coda e ACK RAW. Calcola
p99 nearest-rank delle risposte valide, errori e 429. Drena e ricrea il controller
a metà, senza riavvio del processo. timing.json misura separatamente le
consegne del lotto breve e il tempo dal primo invio alla lettura. Non
sommare quantili. I 100 replay locali del test storico non misurano il primo ACK.
Da eseguire confronto su processi completi, coda reale, riavvio, guasti e
misure composte con gli stessi identificatori. Nessuna soglia p99.
