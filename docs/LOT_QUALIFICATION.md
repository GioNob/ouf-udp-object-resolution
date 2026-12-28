# UDP · Sprint 05 / 43 · qualifica offline

**Esito parziale. Profilo spento.** Base `27c6606`.
Nessuna prova sul sito, attestazione di rollback o autorizzazione di apertura.
[Inventario e scarti](LOT_MATRIX.md) e [registro D-065](CONFIGURATION_REGISTER.md).

## Scambi della decisione 40

Le [quattro fixture sintetiche](../src/test/resources/exchange/) sono copie di
test. Per ripetere la verifica su un altro export impostare
`OUF_LOT_VECTORS=<directory-vettori>` e lanciare la suite Python riportata sotto.
Prima di importare una nuova copia verificare tutti i pin in
`tests/test_lot_qualification.py`. I test Java usano la stessa variabile.
Il runtime non consulta le fixture. Il precedente lot-control.json rimane
congelato e non definisce i nuovi canali.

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
* `POST /api/internal/v1/udp/row-model/{producer}/{kind}` riceve
  `onboarding/withdrawals`, `onboarding/decisions` e `authorization/decisions`.
  Scope `ouf.udp.{producer}.{kind}.write`. Per `/api/internal/v1/udp/lot-control/`
  rimangono `ONBOARDING/install` e `AUTHORIZATION/decision` con
  `ouf.udp.lot.<produttore minuscolo>.<azione>`. Limite 64 KiB, 2 MiB per install.
  JSON chiuso e senza query. Unico Idempotency-Key uguale a eventId UUID.
  Dopo commit, ACK 200 con eventId, bodyHash, receiptRef e duplicate.
  Collisione 409. La ricevuta del job conferma soltanto la presa in carico.
* I cinque POST con suffisso `/lookup` accettano fino a 4 KiB con i soli
  eventId, bodyHash, tenant e sourceId. Stessi grant, chiave e blocchi di
  evento e fonte. Il replay restituisce lo stesso riferimento con duplicate
  vero. Per decision si rivaluta il run persistito. Senza record serve un
  grant sulla fonte senza restrizione di run. Solo ABSENT 200 esatto consente
  il reinvio a parità di autorità. Un assenso superato si riconcilia senza
  ritrasmetterlo. Non inferire assenza da timeout, revoche o altri errori.
* V61 aggiunge sequence, version UUID ed effectiveAt a eventId, tenant,
  sourceId e bundleRef. Sequenza da 1 per fonte attraverso i bundle,
  ritiro immediato e persistente anche se datato nel futuro.
* V62 conserva il corpo UTF-8 e la stringa scope nel registro lot_v62.
  PUBLISH di O e MAPPING_READ di Authorization per il lettore U alimentano
  V49 con sequence e authorityVersion e V48 con configRevision e !allowed.
  Il lettore I ha una ricevuta indipendente. Il vincolo V49 di unicità per
  bundle resta intatto. Veto anticipato, lacuna, revisione o versione non
  coerente impediscono l'uso. Servono due stream contigui, correnti, durata
  positiva massima 24 ore e prefisso V61 locale almeno pari alla testa nota.
  Zero indica storico provato vuoto. L'attendibilità della testa dipende da O.
  I due identificativi di lettore devono essere distinti e stabili ai riavvii.
* ONBOARDING/install aggiunge `candidate`, busta nativa archiviata inclusi
  entrambi gli attestati. H del candidato originale esclude solo
  `evidence.attestations`. Preflight e installazione sono distinti. Il worker
  risolve storico, mapping e pubblicazione attiva fuori dalla transazione,
  verifica i pin e conclude sotto blocco di fonte. Il canale 32 garantisce
  la provenienza dell'attestazione di 34, da qualificare con l'archivio reale.
* L'archivio ths-api verifica la forma e H. I pin esecutivi ridotti
  e le ricevute synthetic non sono utilizzabili. Verificare H della
  pubblicazione decodificata, adapterProfileRef, semanticPublicationSetRef,
  regole di proprietà e policy RELATIONSHIP. Il riferimento I atteso è
  `ingestion:<H candidato senza prefisso>`. U verifica la propria
  attestazione, la scadenza e il vincolo al candidato. La provenienza di I
  va provata lungo il canale O con il produttore completo.
* Per O e Authorization è predisposto il POST privato
  `/api/internal/v1/udp/mapping-compatibility/installed/{producer}` con
  produttore maiuscolo, grant `ouf.udp.lot.<produttore minuscolo>.installed.read`
  e corpo fino a 4 KiB con tenant, sourceId, bundleRef, candidateHash,
  attestationRef di U. Restituisce gli stessi pin con state INSTALLED
  solo dopo commit del worker e con profilo autorizzato. Il percorso e
  gli scope sono proposte da concordare con 41/44, privi di grant automatici.
* Solo CSV richiede anche `asset={fileHash,unitProfileRef,rowHashes,rowGroups}`
  da Onboarding al CHECK e in INSTALL. SHA-256 dei byte con prefisso come nel modello approvato,
  H di ogni oggetto JSON INCLUDE e ID del gruppo approvato, in due array
  paralleli da zero prima delle esclusioni, massimo 10.000 posizioni.
  La cella vuota vale null. Le condizioni e le impronte delle righe conservano
  gli spazi originali. Le distribuzioni usano il valore di confronto di Ingestion.
  I due hash del contenuto sono calcolati sui byte UTF-8 canonici.
  Il file rimane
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
  il cursore. La GET per ID di una candidata HELD mostra QUARANTINED
  e le conclusioni in ordine di ricezione anche senza un definitivo.
  L'unicità terminale vale per coppia handoff e occurrenceRef.
* La busta del lotto non espone pagina e offset. Il raccordo proposto
  usa il report autenticato di I su `/api/internal/v1/handoffs/{handoffId}/conflicts`
  prima del controllo THS. Il report deve coincidere con run, fonte,
  handoff e digest nativo e con l'eventuale envelope. Nessuna coordinata
  è dedotta dall'ordinale. In assenza della prova l'approvazione è bloccata.
  Confermare con 42 la produzione anche per APPLIED e per ciascun fratello.
* L'adattatore THS propone `POST /api/udp/v1/governance/api-quarantine/lots/approvals`
  con il corpo della decisione privo di eventId, sessione HUMAN,
  guardia browser UDP e grant resolution.match.approve per fonte, run,
  tipo ed etichetta. Crea solo audit e collegamento alla prova.
  Confermare il percorso con THS e Gateway prima di abilitarlo.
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
per ogni evoluzione dello schema. V50__lot_exchange.sql
(CRC32 Flyway -1402417124) segue V49. Dipende da reject_append_only_mutation,
governance_audit, lot_delivery, lot_conclusion, lot_attestation,
lot_authority_event, lot_authority_fault, lot_stream_fault e lot_control.
Aggiunge registro, prove, colonne nullable, indice terminale e vista delle
ricevute. Restringe lot_control_ready a firma invariata. Le prove precedenti
prive dei nuovi pin rimangono chiuse. L'avvio v2 controlla il registro V50.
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
booleani elencati nello script per seed-v1, candidate, restart-candidate e return-v1.
Nessun pull. Il test confronta RepoDigests e Image del container, identità DB,
storia Flyway, scritture v1 e v2 e persistenza dei dinieghi.
Mancano driver composto, immagini e profilo, il solo controllo CLI non basta.

Con `ouf.udp.deferred-visibility.draining=true` fermare nuovi lotti,
preflight, assensi e installazioni. Mantenere ritiri, dinieghi e ACK,
drenare job e installazioni già accettati,
isolare le candidate incompatibili e verificare assenza di scrittori tardivi.
Tornare all'immagine esatta con v2 isolato sullo stesso DB. Conservare
mediazione e veti, provare lettura, nuova scrittura, retry e diniego del replay
piatto. Nessun SQL inverso o ripristino di backup. Se fallisce mantenere
chiuso lo scope e qualificare un ponte.

## D-082 · evidenze predisposte per il coordinatore

Per sprint-03/pet-matrix/ usare per tutte le righe il comando CI
`mvn -o -B -ntp "-Dtest=Lot*Test,*Lake*Test,HandoffOutcomeApiTest" test`
e conservare i report Surefire e gli output indicati. In questa working tree
sono eseguiti solo i controlli offline Python del corpus, H, segmenti e CRC.
Il verificatore storico di migrazione arriva a V48. I controlli statici PET
non cambiano lo stato della matrice. Restano aperti CI Java/PostGIS,
ritorno sul DB popolato, confronto in esercizio e prove operative.

| Matrice UDP | Riferimento | Verifica e limite |
|---|---|---|
| PET §96 | LotRuntimeTest, LotGiro25Test, LotCompatibilityTest | Esito anticipato, manifesto, crash, puntatore unico, indici, archi, aggregati e diniego. JUnit e PostgreSQL da eseguire |
| PET-udp-002 r.16 | lostResponseAndFailureBeforeCommitRetainOneEffect | Idempotenza e replay discordante in integrazione |
| PET-udp-015 r.29 | timeDurableReceiptSeparatelyFromAuthorizedRead | Run, receipt, handoff, lineage, visibleHash. Collegamento MCP e coppia in esercizio da 33/38 |
| PET-udp-018 r.37 | LakeLifecycleRuntimeTest | RAW verificato, copie e segmenti. Selettività NORMALIZED/CURATED da 34 |
| PET-udp-122 r.153 | LotRuntimeTest, HandoffLakeCommitRuntimeTest, HandoffOutcomeApiTest | Rollback, ACK perso, HELD senza finale, fratelli e dinieghi. Watermark composto e fault injection da qualificare |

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
