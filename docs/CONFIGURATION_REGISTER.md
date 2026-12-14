# Registro della configurazione UDP

## udp.install@1

Il profilo Spring `install` consuma la proiezione privata C3. I valori sono per istanza.
Il custode seleziona `SPRING_PROFILES_ACTIVE=install` e un unico
`SPRING_CONFIG_ADDITIONAL_LOCATION=file:<percorso-assoluto>.properties` obbligatorio.
Il file contiene `spring.datasource.password` letterale. UDP controlla l'origine della
proprietà effettiva e rifiuta il ripiego su `OUF_UDP_DB_PASSWORD`. Valgono file regolari
in sola lettura. La verifica del mount ro, delle radici e di UID/GID resta all'A2.
Evitare valori privati in argomenti, ambiente, log e ricevute. Proiettare solo riferimenti
ai segreti. I parametri che seguono non hanno un valore locale implicito in installazione.

| Tipo e responsabile | Contenuto e segreti | Cattura e ripristino | Prova di ripristino richiesta |
|---|---|---|---|
| Configurazione di istanza, custode UDP | `server.port` esplicito (anche `PORT`), `OUF_UDP_TENANT_ID`, `OUF_UDP_RAW_RETENTION_DAYS` (1–36500), `OUF_UDP_RAW_RETENTION_CLASS` come V10, `OUF_UDP_RAW_ACCESS_LABEL` come RuntimeLakeApi, `OUF_UDP_QUERY_BUDGET_BULKHEAD_PERMITS` e `OUF_UDP_QUERY_BUDGET_BULKHEAD_ACQUIRE_TIMEOUT_MS` positivi. Nessun segreto. | Conservare revisione privata, limiti, ruoli e digest della proiezione. Ripristinare insieme al profilo, con IAM e lake obbligatori. | Controllare porta e readiness, tenant, classe, etichetta e scadenza dell'oggetto sintetico. |
| Identità e fiducia, custodi IAM e PKI | `OUF_UDP_IAM_ISSUER` HTTPS, `OUF_UDP_IAM_AUDIENCE`, CA del processo Java e riferimenti del bundle autorizzativo SDK. Nessuna chiave privata in UDP. | Catturare ID del provider, client, realm se presente, versione bundle e impronte CA. Riallineare discovery, JWKS e grant correnti prima di ammettere traffico. | Verificare firma, audience, claim di servizio, grant e diniego tra tenant. Stesso contratto per `keycloak-ouf` ed `existing-iam`. UDP non amministra l'IdP. |
| Binding JDBC e file Spring ro, custode DB | `OUF_UDP_DB_URL` PostgreSQL con host, porta e nome espliciti, `OUF_UDP_DB_USER` applicativo. Password segreta nel solo file privato. | Conservare endpoint, ruolo e `secretRef`. Ripristinare fiducia TLS e rimaterializzare il file da custodia, con rotazione se necessario. | Verificare origine Spring, utente effettivo, DML ammesso e DDL negato. |
| Database e catalogo lake, responsabile PostgreSQL | Schema `ouf_udp`, storia Flyway, progressi, metadati e locator privati. Nessuna credenziale aggiunta. | Backup e WAL coerenti con il bucket, versioni delle estensioni, ruoli e ACL. Ripristinare base e oggetti allo stesso punto prima dei worker. | Validare storia, checksum, funzioni e riferimenti, rileggere i byte. Un riavvio a dati conservati non dimostra il PITR. |
| Catalogo storico ro, titolare dei contratti | `OUF_UDP_HISTORICAL_CONTRACT_CATALOG_PATH`, array di voci versionate con digest e stato. Nessun segreto. | Catturare versione e SHA-256 del file autorizzato. Ripristinare il file immutabile e verificare lo stato corrente delle pubblicazioni. | Risolvere schema, bundle, insieme delle pubblicazioni semantiche e profilo adattatore disponibili con il lettore nativo. |
| Risorse PROJ ro, responsabili GIS e DB | `OUF_UDP_CANONICAL_SRID`, `OUF_UDP_GRID_MANIFEST`, griglie e metadati di licenza. Nessun segreto. | Catturare pacchetto autorizzato, digest, versione PROJ e SRID. Ripristinare il pacchetto sul DB e il manifest identico in UDP. | Confrontare `ouf.proj_manifest_sha256` e trasformare i punti di controllo con la griglia prevista. |
| Bucket persistente, custode S3 | `OUF_UDP_S3_ENDPOINT` origine HTTPS, `OUF_UDP_S3_BUCKET`, `OUF_UDP_S3_REGION`, `OUF_UDP_S3_PATH_STYLE` booleano esplicito. Oggetti e metadati privati, nessuna credenziale. | Catturare policy, inventario, versioni, byte e metadati con il backup DB. Ripristinare bucket e ACL del tenant prima di UDP. | Controllare destinazione e regione, poi PUT, HEAD, GET, dimensione e SHA-256. Ripetere GET dopo riavvio, negare un'identità estranea. |
| File S3 ro, custodi PKI e S3 | `OUF_UDP_S3_CA_FILE` certificati X.509 pubblici, `OUF_UDP_S3_CREDENTIALS_FILE` file Java Properties segreto con `accessKeyId`, `secretAccessKey` e `sessionToken` per credenziali di sessione. | Catturare solo impronta CA e riferimenti in custodia. Riemettere credenziali temporanee per tenant, rimontare e riavviare prima della scadenza. Nessun rinnovo implicito SDK. | Rifiutare CA diversa, file mancante o incompleto e bucket negato. Verificare la scadenza presso il provider. |

### Verifiche dei binding prima della readiness

- Il custode IAM monta il file ro `OUF_AUTHORIZATION_BUNDLE_FILE` e proietta
  `OUF_AUTHORIZATION_BUNDLE_ID`, `OUF_AUTHORIZATION_BUNDLE_VERSION` e
  `OUF_AUTHORIZATION_BUNDLE_SHA256`. Conservare questa terna insieme alla revisione
  della policy privata. Ripristinare da fonte autorizzata, senza riattivare grant
  revocati. L'SDK verifica il bundle e la freschezza dello snapshot. All'avvio serve
  uno snapshot valido. La sonda `installAuthorization` continua a verificarlo nella
  readiness, separata dalla liveness. Verificare anche la scadenza e il ripristino
  tramite aggiornamento autorizzato dell'SDK prima del limite di freschezza.
- Con una sola voce disponibile per ciascuno dei quattro tipi obbligatori, il
  titolare del catalogo fornisce un'unica combinazione. In caso di alternative
  dichiara nel file Spring privato `ouf.udp.historical-contracts.install-refs`,
  un oggetto JSON con le quattro stringhe `sourceSchemaRef`, `bundleRef`,
  `semanticPublicationSetRef` e `adapterProfileRef`. È configurazione senza segreti.
  Catturare e ripristinare insieme selezione e digest del catalogo. Provare la
  risoluzione locale della combinazione approvata e il diniego per riferimenti
  mancanti o revocati. La verifica di avvio non consulta il Gateway. Il controllo
  delle pubblicazioni durante l'esecuzione rimane invariato.

### Precondizioni per i task 12, 13 e 23

- **12** prepara ruoli distinti, PostGIS ≥ 3.4 e pgcrypto visibili dal migratore e
  dall'applicazione. Servono `spatial_ref_sys`, `ST_TransformPipeline`, `digest` e il
  [pacchetto PROJ attestato](R2D_GOVERNED_CRS.md) con rete PROJ disabilitata.
  Predisporre USAGE sullo schema, lettura della storia, DML applicativo e privilegi
  sulle sequenze anche per gli oggetti futuri. L'applicazione non deve poter creare
  oggetti nello schema. Solo il loopback numerico può omettere la query JDBC.
  Negli altri casi servono esattamente `sslmode=verify-full` e `sslrootcert` con
  percorso assoluto codificato nell'URL. Il custode PKI conserva l'impronta della
  CA X.509 pubblica, rimonta il file ro e verifica validità, DNS e SAN con una
  connessione reale. In `install` le opzioni del driver provengono esclusivamente
  dall'URL. UDP rifiuta l'intera mappa `spring.datasource.hikari.data-source-properties`
  prima della creazione del pool. I parametri di dimensionamento del pool restano
  separati. L'A2 del DB rileva i fatti.
- **13** prepara bucket, CA, SAN per la modalità scelta e policy per servizio e tenant.
  Il file di sessione richiede tutti e tre i campi, incluso `sessionToken`.
  La verifica prima della readiness usa solo HeadBucket e richiede
  `x-amz-bucket-region` uguale alla regione configurata. La prova funzionale separata
  richiede PutObject, HeadObject e GetObject sul prefisso autorizzato. Con indirizzamento
  virtuale occorre il DNS del bucket coperto dal certificato. Ripetere con due
  sessioni valide sullo stesso bucket, letture proprie riuscite e GET incrociati
  negati in entrambe le direzioni. Il doppio HTTPS usa due destinazioni loopback
  e verifica identificativo e token di sessione. Sul banco ripetere la prova con
  lo stesso artefatto su due reti isolate distinte, cambiando endpoint e bucket.
  Registrare separatamente gli esiti del doppio e di SeaweedFS, includendo per
  il provider effettivo firma SigV4, scadenze e policy.
- **23** applica le migrazioni esistenti con identità dedicata dopo approvazione e
  registra versioni, checksum ed esito in C6. Il profilo applicativo disattiva la
  migrazione automatica ed esegue Flyway validate prima della readiness. Registrare
  separatamente `/actuator/health/readiness` e la prova oggetto. Un esito incerto
  richiede riconciliazione. Nessuna scrittura di prova automatica a ogni avvio.
  Il client S3 effettua un tentativo per chiamata con limite di 15 s. Il coordinatore
  mantiene budget e journal di ripresa senza moltiplicare i retry.

### Prove sintetiche

Eseguire `mvn -o -B -ntp "-Dtest=UdpEmptyStartTest" test` e `mvn -o -B -ntp test`
con JDK 21, keytool e cache locale. Per PostgreSQL impostare solo il percorso `OUF_UDP_INSTALL_TEST_DB_FILE`
di un file Properties sintetico ro con `port`, `name` (prefisso `udp_install_test_`),
`migrationUser`, `migrationPassword`, `appUser`, `appPassword`, `sslrootcert` e `manifest` (percorso
del manifest prodotto da `scripts/ci/r2d-grid-fixture.py` per il DB isolato).
`sslrootcert` indica il percorso assoluto della CA pubblica di prova in sola lettura.
Il certificato del server deve coprire nel SAN l'indirizzo di loopback della JVM.
La prova TLS controlla la sessione con `pg_stat_ssl`, ripete la connessione con una
CA estranea e richiede il rifiuto della factory alternativa prima dell'avvio.
Includere anche `missingExtensionName` con lo stesso prefisso, per un secondo DB
isolato e distinto sulla stessa porta, con lo stesso ruolo applicativo, PostGIS
presente e pgcrypto assente. Il test controlla le estensioni prima dell'avvio e
richiede il diniego specifico senza installare o rimuovere estensioni.
Preparare una coppia di DB isolati con schema pulito per ciascun comando Maven.
I tre casi DB usano TLS su loopback. Il test positivo conserva i dati fra i due
avvii e al riavvio abilita l'esecuzione senza pubblicazioni preesistenti.
In locale i tre casi DB si possono saltare solo se il percorso non è impostato.
Un percorso fornito ma non valido fa fallire la prova. In CI (`CI` o
`GITHUB_ACTIONS` attivo) anche l'assenza del percorso è un errore.

Nel job `java21-postgresql17` di `module-ci.yml`, la CI prepara sul servizio
PostGIS una coppia di DB da `template0` per `UdpEmptyStartTest` e una seconda
per `clean verify`. Ogni coppia ha ruoli di migrazione e applicazione propri.
La CI genera CA, chiavi, password e file Properties temporanei fuori dal
workspace. Per ripetere la prova li rigenera con `scripts/ci/prepare-installer-postgres.sh`
su un servizio effimero nuovo. Non sono dati da archiviare o ripristinare.
La griglia sintetica è quella del generatore R2d, con rete PROJ disabilitata.
Per entrambe le esecuzioni `scripts/ci/verify-installer-surefire.py` richiede
un report della classe senza skip, errori o fallimenti e un solo esito positivo
per ciascun caso DB. I report sono negli artefatti `udp-installer-focused-<run_id>`
e `udp-evidence-<run_id>` rispettivamente.

Il manifest delle prove di configurazione
non contiene una griglia utilizzabile per trasformazioni. PET-udp-035 richiede evidenza
di migrazione reale e PET-udp-014 richiede anche il ripristino congiunto sul banco.

## udp.publication-reader@1

Il custode dell'installazione UDP gestisce questi parametri nella configurazione runtime (ConfigMap o ambiente equivalente). La classe è configurazione. I parametri sono numerici e pubblicabili come schema. I valori effettivi appartengono alla distinta privata dell'installazione. Il riferimento al token M2M resta in custodia separata.

| Parametro | Unità e default del modulo | Uso |
|---|---|---|
| `OUF_UDP_PUBLICATION_BUNDLE_BYTES` | byte, 3145728 | Limite della busta HTTP completa, applicato durante la ricezione. Onboarding usa il minimo dei lettori UDP e Ingestion. |
| `OUF_UDP_PUBLICATION_MAX_REFERENCES` | riferimenti, 2049 | Profilo di capacità per una classe, 1024 proprietà di colonna e 1024 uscite di composizione. Dimensionare anche per i pin di tipi annidati e vocabolari della pubblicazione. |
| `OUF_UDP_REFERENCE_BATCH_REQUEST_BYTES` | byte, 262144 | Limite incluso del JSON UTF-8 effettivamente inviato, riducibile fino a 1. |
| `OUF_UDP_REFERENCE_BATCH_ITEMS` | elementi, 1000 | Massimo per POST, configurabile da 1 a 1000. |
| `OUF_UDP_REFERENCE_VERIFICATION_ATTEMPTS` | verifiche, 3 | Numero totale di letture coerenti tentate in caso di cambio di generazione, da 1 a 128. |
| `OUF_UDP_PUBLICATION_GATEWAY_INTERVAL_MS` | ms, 50 | Intervallo locale minimo tra inizi di richieste della stessa rotta di pubblicazione o lotto. |
| `OUF_UDP_REFERENCE_GET_INTERVAL_MS` | ms, 50 | Intervallo locale minimo sulla rotta GET puntuale. |
| `OUF_UDP_GATEWAY_RETRY_MAX_DELAY_MS` | ms, 60000 | Tetto dell'attesa chiesta dal Gateway dopo un `429` o `503`: prima `Retry-After`, poi `X-RateLimit-Reset` (APISIX `limit-count` non emette `Retry-After`), altrimenti il dosaggio durevole. |
| `OUF_UDP_GATEWAY_RETRY_JITTER_MS` | ms, 1000 | Jitter massimo aggiunto all'attesa, limitato a un decimo della finestra. |
| `OUF_UDP_PUBLICATION_RECOVERY_MAX_ATTEMPTS` | tentativi, 128 | Budget durevole per episodio del job, da 1 a 128. |
| `OUF_UDP_PUBLICATION_RECOVERY_MAX_ELAPSED_MS` | ms, 86400000 | Scadenza complessiva, da 1 ms a 24 ore. |

Catturare le chiavi effettive con la revisione della ConfigMap, il digest dell'immagine e la versione del contratto. Ripristinarle prima di avviare il worker, insieme al binding del Gateway e del tenant. Il journal di recupero del job resta nello schema UDP e va ripristinato con il database. Per la prova di ripristino verificare i limiti di byte sul filo, il rifiuto di una busta oltre il limite e la ripresa con un nuovo worker dal tentativo persistito. Le prove del modulo sono `SemanticReferenceBatchTest` e `PublicationDependencyRecoveryRuntimeTest`. I default sono definiti in [application.yml](../src/main/resources/application.yml).

## udp.api-observation@1 (V42, `ouf.delta-position.v1`)

Parametri e stato per le sorgenti API (task-61i). La classe è configurazione d'installazione; i valori effettivi stanno nella distinta privata dell'installazione, mai nel repository.

| Parametro | Unità e default del modulo | Uso |
|---|---|---|
| `OUF_UDP_INGESTION_WORKLOAD` (`ouf.udp.ingestion-workload`) | identificativo del principal di servizio, vuoto | Principal M2M dell'Ingestion autorizzato a leggere gli esiti per handoff (`GET /api/internal/v1/handoffs/{id}` con `outcome`, `GET /api/internal/v1/handoff-outcomes`). Vuoto = lettura degli esiti negata. Deve coincidere con il client IAM del workload Ingestion dell'installazione. |
| `OUF_UDP_TENANT_ID` (`ouf.udp.lake.tenant-id`) | tenant, nessun default | Già esistente. Per le sorgenti API è obbligatorio: senza tenant l'intake rifiuta `apiObservation` e il worker mette in quarantena (`UDP_API_BINDING_DRIFT`). |

Stato durevole nuovo (schema `ouf_udp`, da ripristinare con il database, mai da ricostruire):
- `api_source_object`: stato per oggetto sorgente (`lastRevision`, `ACTIVE`/`RETIRED`, `retiredBy`, `absenceSnapshotAt`, epoca, binding storico). Non scade mai: perderlo farebbe risorgere oggetti con eventi tardivi.
- `api_handoff_outcome`: un esito immutabile per handoff, con `position` crescente nell'ordine di commit per sorgente.
- `api_source_block`: blocco `EVENT_CONFLICT` per sorgente (R4), con la prova.
- `api_withdrawn_support`, `api_property_profile`: contributi ritirati e regole usate, per il ricalcolo dai sostegni superstiti.
- `materialization_job.api_tenant_id`, `api_semantics`, `api_dispatch_at`: recinto D-080 verso i worker V39 (trigger `fence_api_dispatch`).

Prove del modulo: `ApiObservationRuntimeTest`, `HandoffOutcomeApiTest`, `RuntimeIntakeAuthorizationTest`; ritorno al predecessore in `scripts/ci/predecessor-return.sh`. Dettagli in [API_OBSERVATIONS.md](API_OBSERVATIONS.md).
