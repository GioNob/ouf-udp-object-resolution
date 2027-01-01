# Registro della configurazione UDP

## ouf.udp.open-data@2

Il custode dell'installazione fornisce i valori effettivi nel profilo privato. Le chiavi seguenti hanno prefisso `ouf.udp.open-data.`. La configurazione incompleta disabilita la pubblicazione. Le repliche che servono lo stesso catalogo devono avere lo stesso profilo.

| Parametro | Valore iniziale e uso |
|---|---|
| `enabled` | `false`. Attivare solo dopo la seconda parte del 514 con identificativi stabili tra caricamenti, V79, V81, 512 e integrazione Gateway/MCP. Occorre la visibilità differita. L'anteprima richiede anche `published-data.enabled` e `links-choice` di UDP. |
| `tenant` | Obbligatorio, vuoto di serie. Un solo ente per indirizzo pubblico. Il client anonimo non può selezionarlo. |
| `min-interval` | Durata non negativa, di serie `1h`. Intervallo minimo fra edizioni automatiche. Chiusure e bozze hanno precedenza immediata. |
| `draft-hours` | Ore positive dalla preparazione alla scadenza, di serie 8. |
| `max-workers` | Intero positivo, di serie 1. Limite complessivo dei calcoli prenotati nel database, al massimo uno per partizione. |
| `max-downloads` | Intero positivo, di serie 16 per replica. Oltre il limite UDP risponde 503 con `Retry-After`. |
| `public-base-url` | Obbligatorio, HTTPS con prefisso pubblico, senza credenziali, query o frammento. |
| `organization`, `ipa` | Nome dell'ente e codice IPA, entrambi obbligatori. |
| `offices.<chiave>.name`, `offices.<chiave>.email` | Almeno un ufficio. Nome e recapito istituzionale obbligatori, mai di una persona. |
| `title`, `description` | Titolo e descrizione del catalogo, di serie «Catalogo dei dati aperti» e «Tabelle pubblicate in formato aperto». |
| `language`, `file-stem` | IRI UE della lingua (ITA) e nome comune dei file senza estensione (`dati`). |
| `license.uri`, `license.name`, `license.type`, `license.type-label` | Licenza dei file, di serie CC BY 4.0, tipo italiano A2_Attribution, etichetta «Attribuzione». Aggiornare insieme dalle voci ufficiali. |
| `themes`, `frequencies`, `hvd-categories` | Mappe da codice ufficiale a nome italiano, verificate dal custode. Di serie ECON e TRAN, CONT, DAILY e IRREG, nessuna categoria HVD. Conservare maiuscole e trattini bassi usando chiavi tra parentesi quadre. Voci mancanti rifiutate. |
| `catalog-territorial` | `false`. Filtra solo il catalogo DCAT. |
| `hold-share` | Frazione da 0 a 1, di serie 0,20. Il gestore delle edizioni confronta con questa soglia la quota di righe da decidere. |
| `national.tax-code`, `national.plate`, `national.phone` | Espressioni regolari del profilo italiano in `application.yml`. Codice fiscale con controllo finale e telefono anche nel testo, targa a cella intera. |
| `national.iban-lengths` | Lunghezza per sigla nazionale, IT 27. Per le altre sigle si applica il limite internazionale di 15–34 caratteri. Sempre verifica modulo 97. |

La consegna e il lookup richiedono `ouf.udp.onboarding.open-data.write`. La lettura anonima usa solo il prefisso `/api/public/v1/open-data/`. Ogni file richiede una nuova verifica della generazione, compreso il limite `ouf.udp.permits-not-before` dopo un ripristino. Il gestore riserva spazio temporaneo privato per i tre formati e per il conteggio dei valori unici. Il registro `open_data_file` conserva le chiavi opache EXPORT fino alla conferma della cancellazione. Le vecchie edizioni non hanno URL dedicati.

Una riga esclusa da una persona resta fuori per identificativo, qualunque valore prenda. `open_data_excluded` conserva le celle delle sole colonne scelte, come erano l'ultima volta che la riga è stata trovata, per mostrarle in anteprima a chi decide. Se una riga esclusa non si trova più, nessuna edizione automatica esce finché una persona non approva una nuova bozza: lo stato della bozza lo dice sempre con `EXCLUDED_ROWS_UNKNOWN`. Dopo l'approvazione le celle di quella riga si cancellano. Una colonna chiusa sparisce anche da quelle celle e il ritiro le cancella. `open_data_part` elenca le righe di ogni bozza per parte e si svuota con la bozza. Un'edizione rifiutata in modo definitivo scrive nel registro `UDP_OPEN_DATA_EDITION_REFUSED` con edizione, codice e motivo, mai un valore.

Il ciclo controlla la coda ogni due secondi. Una prenotazione dura cinque minuti e si rinnova durante il lavoro. `LotRetry` governa le attese del singolo lavoro e di ogni cancellazione. Dopo 128 tentativi o 24 ore `open_data_issue` registra il problema, il servizio scrive una volta `UDP_OPEN_DATA_WAITING` nei log e i tentativi continuano. Un arresto non rinnova il budget. Il passaggio a Pubblicata e la rimozione della precedente sono atomici. Una chiusura del 512 continua a togliere i file anche sulle repliche con pubblicazione spenta.

Il lettore fornisce una fotografia coerente ordinata per UUID come `LotServing.roots`, con testo sorgente anche riservato, esito del lettore approvato ed elenchi della stessa versione. Il calcolo richiede spazio temporaneo privato per contare gli unici oltre un blocco di 8.192 celle. Usa due flussi eliminati alla chiusura, fino a 72 byte complessivi per cella pubblicata non vuota, contenenti solo indice di colonna e impronta. Su guasto di lettura o scrittura il chiamante scarta i flussi parziali e riprende il lavoro secondo `LotRetry`.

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

## udp.waiting@1

| Parametro | Unità e default del modulo | Uso |
|---|---|---|
| `OUF_UDP_EXECUTION_OWNER_CLOCK_TOLERANCE_MS` | ms, 5000 | Quanto l'orologio di Onboarding può essere avanti rispetto a quello di UDP. Oltre, la risposta non si usa e la richiesta si ripete. |
| `OUF_UDP_CODELIST_SLOT_MINUTES` | minuti, 60 | Dopo questo tempo una lettura di vocabolario che non riesce lascia il posto alle altre. Continua a essere ritentata. |
| `OUF_UDP_SEARCH_SCAN_MS` | ms, 5000 | Tempo massimo per una pagina dell'elenco degli oggetti quando molti non sono leggibili da chi chiede. Se scade, la pagina è dichiarata incompleta. Tenerlo sotto i 10 secondi della transazione. |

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

## D-065 ? Visibilit? differita e controllo privato V49

| Parametro o archivio | Tipo e contenuto | Segreti | Cattura e ripristino |
|---|---|---|---|
| `OUF_UDP_AUTHORIZATION_WORKLOAD` | Stringa, principal di servizio Authorization, vuota per default | No | Versionare nel profilo IAM. Ripristinare con grant, client e vincoli di fonte, distinto da Onboarding e Ingestion |
| `OUF_UDP_ONBOARDING_WORKLOAD`, `OUF_UDP_INGESTION_WORKLOAD`, `OUF_UDP_DEFERRED_VISIBILITY_ENABLED` | Principal di servizio e booleano preesistente, default spento | No | Acquisire con il profilo e ripristinare spento, poi verificare IAM, listener e prove correnti |
| `SPRING_FLYWAY_LOCATIONS` | Lista di posizioni classpath per lo schema di prova V49-V50 | No | Acquisire con versione immagine, migrazioni e CRC. Ripristinare le due posizioni documentate prima di ogni avvio candidato |
| `lot_control`, `lot_stream_fault` | PostgreSQL append-only. Digest, scope, ID e ACK, sequenze, versioni, tempi, blocchi di fonte | No, metadati protetti | Snapshot transazionale e WAL dell'intero DB, con audit e Flyway. Verificare continuit?, scadenze e dinieghi prima delle letture. Mai ricreare contatori o cancellare veti |
| `lot_asset` | PostgreSQL append-only. H del file, unit? e array ordinato di H delle righe INCLUDE | No, impronte riservate | Stessa cattura di profilo, attestazioni e custodia RAW. Verificare riferimenti e checksum, negare in caso di lacune |
| `lot_control_ready`, `lot_authorized`, `lot_current`, `lot_readable_delivery` | Viste SQL di autorizzazione, generazione e consegne | No | Ripristinare le definizioni V49-V50 con lo schema. Nessuna cache da recuperare |
| `lot_generation.document`, `lot_object.body` | JSONB esistente con lessico decimale e descrizione SKOS locale | No, stessi vincoli di accesso delle propriet? | Snapshot coerente con indici, prove, binding, tombstone e generazioni |
| `lot.load`, `target/lot-exchange` | Booleano JVM di test spento e output sintetici JSON, TTL, CSV | No | Archiviare come evidenza CI con versione e profilo, rigenerare solo nel laboratorio |
| Profilo JSON di test D-080 | Parametri Docker, riferimenti per digest, percorsi di profili sintetici, schema e nomi logici elencati nella [procedura](LOT_QUALIFICATION.md) | Nessun segreto nel JSON. Profili esterni riservati | Conservare nel laboratorio con i pin delle immagini. Rigenerare le sole credenziali sintetiche nel canale protetto |

Conservare insieme anche gli archivi preesistenti V47?48 di installazione, autorit?,
conclusioni, incidenti, sessioni, scadenze e tentativi. Un ripristino non
riarma i budget e non sostituisce la prova di ritorno sul DB popolato.

## D-065 · Sprint 05 / 43 · integrazioni del profilo differito

| Archivio o binding | Tipo e contenuto | Segreti | Cattura e ripristino |
|---|---|---|---|
| `ouf.udp.mapping-reader`, `ouf.udp.ingestion-workload` | Client attuali di UDP e Ingestion. Obbligatori e distinti nel profilo differito | No | Allineare credenziali e policy. Per i CSV con vincolo OWNER seguire la procedura di rotazione sotto la tabella |
| `ouf.udp.deferred-visibility.draining` | Booleano di drenaggio del profilo differito, default false. Il profilo resta spento per default | No | Catturare per replica. Ripristinare a traffico chiuso e verificare coda, veti e ricevute |
| Ingressi row-model, lot-control e lookup | Rotte private, limiti, grant, client e validazione del certificato descritti nella [qualifica](LOT_QUALIFICATION.md) | Nessun segreto nei descrittori. Chiavi TLS e credenziali IAM esterne | Salvare configurazioni versionate e riferimenti protetti. Ripristinare listener e grant per tenant e fonte, verificare mTLS e run prima del traffico |
| Prova installed, report conflicts e approvazione THS | Binding privati per i due titolari, I e sessione HUMAN, origine THS e controllo CSRF | Nessun token o cookie da acquisire | Versionare percorsi e capacità con Gateway, riemettere sessioni e verificare dinieghi e hash in isolamento |
| `lot_v62`, `lot_control`, `lot_receipts`, `lot_control_ready` | PostgreSQL, corpo V62 e scope originali, UUID e contatori, testa, hash, ACK, run e decisione. Due viste ricostruite via Flyway | Metadati riservati, nessuna credenziale prevista | Snapshot protetto e WAL coerenti con V48-50 e audit. Ripristinare entrambi i percorsi Flyway, controllare CRC, lacune, lettori e veti senza azzerare sequenze |
| `ouf.udp.published-data.enabled` | Booleano, predefinito `false`. Registra il POST di lettura THS delle righe CSV solo con `true`. Richiede visibilità differita, identità HUMAN verificata da IAM e grant correnti | Nessun segreto. Escludere corpi, cursori e token dai log | Allineare tutte le repliche e riavviare. Abilitare la rotta Gateway solo dopo la verifica dei dinieghi. Per il ripristino chiudere la rotta Gateway, disattivare e riavviare |
| `ouf.udp.lot-bulk.abandon-minutes` (`OUF_UDP_LOT_BULK_ABANDON_MINUTES`) | Minuti, predefinito 60, minimo 5. Attesa prima di abbandonare un originale non completato e, di nuovo, prima di toglierne i byte. Vedere [originale di acquisizione](ORIGINAL_CUSTODY.md) | Nessun segreto | Stesso valore su tutte le repliche. Nessun intervento dopo un arresto |
| `lake_original` | PostgreSQL, una riga per copia ricevuta: esecuzione, parte, impronta, stato e lotto che la usa. Mai cancellata | No, metadati riservati | Snapshot coerente con `lake_object` e con il deposito a oggetti |
| `ouf.udp.codelist-doubts.{enabled,zone,notice-poll-ms}` | Booleano, predefinito `false`. Fuso, predefinito `Europe/Rome`. Intero, predefinito 600000. Vedere [valori dubbi](CODELIST_DOUBTS.md) | Nessun segreto | Stessi valori su tutte le repliche. Abilitare le rotte Gateway dopo i due permessi. Ripristinare spento, poi verificare elenchi e lavori in attesa |
| `ouf.udp.deferred-visibility.csv-max-rows` | Massimo di righe CSV al CHECK e di radici per ricevuta. Predefinito 10000, limite fisico 1000000 della V68. Oltre 10000 serve la consegna massiva. Il corpo ammesso a CHECK e installazione cresce con questo valore: 200 byte per riga, mai meno di 2 MiB. Un valore non positivo chiude il percorso | Nessun segreto | Usare lo stesso valore su tutte le repliche. Il limite di 10000 elementi della strada singola resta separato |
| `ouf.udp.lot-bulk.publish-workers` (`OUF_UDP_LOT_BULK_PUBLISH_WORKERS`) | Predefinito 4, minimo 1. Pezzi di un lotto massivo scritti insieme prima della pubblicazione, fuori dal lock della fonte. Ognuno usa una connessione al database | Nessun segreto | Tenere il pool di connessioni più grande di `max-in-flight` più questo valore. Cambiarlo non richiede altro: un lotto a metà riprende |
| `ouf.udp.lot-bulk.max-outcome-bytes` (`OUF_UDP_LOT_BULK_MAX_OUTCOME_BYTES`) | Predefinito 2097152. Dimensione massima dell'esito di un lotto. L'esito elenca i valori distinti di ogni colonna, circa 110 byte ciascuno: con 100.000 righe e una colonna di codici tutti diversi servono circa 11 MB per colonna | Nessun segreto | Alzarlo insieme a `csv-max-rows`, stesso valore su tutte le repliche |
| `ouf.udp.visibility.enabled` (`OUF_UDP_VISIBILITY_ENABLED`) | Booleano, predefinito `false`. Accetta le chiusure e le aperture decise da una persona per i dati già pubblicati di un file. Spento risponde 503, quindi Onboarding conserva il messaggio e lo ripete. Vedere [visibilità dopo la pubblicazione](DEFERRED_VISIBILITY.md#visibilità-dopo-la-pubblicazione) | Nessun segreto | Stesso valore su tutte le repliche. Accendere dopo il permesso `ouf.udp.onboarding.visibility.write` e la rotta Gateway. Spegnere non riapre nulla: lo stato salvato continua a valere |
| `ouf.udp.csv-row-number.enabled` (`OUF_UDP_CSV_ROW_NUMBER_ENABLED`) | Booleano, predefinito `false`. Accetta i file le cui righe non hanno un codice e assegna a ogni riga un numero permanente quando il lotto si pubblica. Spento, il CHECK rifiuta quei file con `CSV_ROW_NUMBER_DISABLED` | Nessun segreto | Stesso valore su tutte le repliche. Accendere prima di Onboarding. Spegnere non ferma i file già accettati e non cambia i numeri assegnati |
| `csv_row_range`, vista `csv_row_number` | PostgreSQL. Numeri permanenti delle righe senza codice: un intervallo per ogni lotto pubblicato, per fonte. La vista ricava il numero di ogni riga. Mai modificati, cancellati o riusati, anche quando la riga non c'è più | Riservato: non compare in risposte, file aperti, errori o log | Snapshot coerente con `csv_source`, `lot_candidate` e `lot_delivery`. Non ricostruire: l'ordine di arrivo non si ricava dagli altri dati |
| `ouf.udp.permits-not-before` (`OUF_UDP_PERMITS_NOT_BEFORE`) | Data e ora con fuso, vuoto per predefinito. I permessi con efficacia precedente non valgono, quindi i loro dati non si leggono. Serve solo dopo il ripristino del database. Un valore malformato ferma l'avvio | Nessun segreto | Impostarlo prima di avviare il servizio sul database ripristinato, uguale su tutte le repliche, con la data del ripristino. Sta nella configurazione e mai nel database, che riporterebbe la data vecchia. Onboarding riallinea la visibilità, poi arrivano i permessi nuovi. Non toglierlo finché esistono permessi più vecchi |
| `publication_visibility`, `lot_partition.read_number` | PostgreSQL. Una riga per ogni cambio di visibilità di un insieme di dati: numero, colonne e legami aperti, evento, decisione, ricevuta. Mai modificata o cancellata. `read_number` cresce a ogni cambio di ciò che si legge | Metadati riservati | Snapshot e WAL coerenti con `lot_control` e `lot_partition`. Dopo un ripristino vedere la riga precedente |
| `ouf.udp.lot-bulk.enabled`, `max-elements`, `max-in-flight` | Consegna massiva dei lotti. Rotte spente per default. Massimo di elementi per lotto 1000000. Massimo di richieste lavorate insieme 8, oltre risponde 503 con Retry-After; ogni richiesta tiene in memoria un corpo fino a 8 MiB e usa una connessione al database mentre scrive | No | Tenere il pool di connessioni più grande di `max-in-flight`. Spegnere le rotte non abbandona i lotti già annunciati, che si chiudono comunque |
| CSV con `ouf.udp.deferred-visibility.enabled` | CHECK conserva in capabilities `fileHash`, `unitHash`, `rowCount`, `rowGroups` e `csvColumns` (tipo e impronte degli eventuali valori enumerati). La testa usa i tre pin mTLS configurati per i lettori, anche con periodic-enabled spento. La chiave viene dalla richiesta autorizzata | Impronte e riferimenti riservati | Richiede V49 e V50. Un vecchio CHECK senza pin CSV richiede riconciliazione del titolare prima di una nuova esecuzione |
| `lot_attestation.capabilities`, `lot_install_request`, `lot_install_job`, `lot_installation` | JSONB e SQL, versione O, adapter, pin e stato asincrono | No, riferimenti protetti | Stessa cattura dei registri e della pubblicazione. Verificare pin, scadenze e generazioni, conservare tentativi e stato |
| `lot_page_evidence`, `lot_human_approval`, `governance_audit`, `lot_conclusion` | SQL append-only, coppia handoff e pagina, digest, attore, decisione, disposizione e indice terminale | Nessun segreto previsto, identificativi riservati | Snapshot e WAL con consegne, catalogo, manifesti e byte RAW. Ripristinare insieme e verificare digest e univocità prima delle GET |
| `OUF_LOT_VECTORS`, `src/test/resources/exchange` | Percorso facoltativo di test e quattro JSON sintetici | No | Conservare col sorgente e verificare i quattro H prima dell'importazione. Nessun caricamento in produzione |
| Profilo D-080, fase restart-candidate | JSON e riferimenti esterni per il riavvio della stessa immagine candidata sul DB popolato | No nel JSON, profili esterni riservati | Catturare digest e profili separati, ripetere solo sul banco isolato con il driver corrispondente |

### Cambiare un client per i CSV con vincolo OWNER

Avviare UDP, Ingestion e Onboarding insieme nel laboratorio vuoto. Nel messaggio `MAPPING_READ` il terzo campo è
`UDP` o `INGESTION_RUNTIME`. Ogni ruolo continua la propria sequenza per la pubblicazione. Conservare le ricevute
e il client effettivo nell'audit. Non occorre elencare i vecchi client in configurazione.

1. Aggiungere il nuovo client allo stesso ruolo nella policy del tenant. Lasciare attivo il precedente durante il passaggio.
   Mantenere anche i permessi per le singole operazioni. Verificare che ogni replica abbia ricevuto la policy.
2. Aggiornare le credenziali e la configurazione del servizio. Per UDP avviare le nuove repliche con il nuovo
   `ouf.udp.mapping-reader`. Per Ingestion aggiornare anche `ouf.udp.ingestion-workload`. Verificare issuer, audience e certificati.
3. Leggere con il nuovo client dati già pubblicati e controllare una consegna. Spostare il traffico sulle nuove repliche,
   poi togliere il vecchio client dalla policy. Verificare che abbia perso l'accesso e che le righe siano ancora leggibili.
4. Se manca una risposta, cercare prima la ricevuta con lo stesso identificativo e la stessa impronta. Riutilizzare il numero
   solo dopo conferma dell'assenza. Con HTTP 503 rispettare `Retry-After` e ripetere la richiesta senza cambiare chiave o scadenze.

UDP cerca il permesso CSV `ouf.onboarding.configuration.read` sulla risorsa `published-configuration` per il ruolo
`udp` o `ingestion`. Per distinguere due membri UDP riconosce l'ID `csv-execution-v2:<UUID del tenant>:<ruolo>:<capacità>`
e lo stesso ID con suffisso `:2`. Verificare questa convenzione con chi pubblica la policy prima dell'attivazione.

**Se il client è compromesso**, revocarlo subito indicando da quando. Bloccarne il traffico anche al Gateway durante
la propagazione della policy. UDP verifica la copia attiva locale a ogni effetto e sospende l'operazione se l'aggiornamento
fallisce. Una revoca esterna ancora in transito resta sconosciuta a UDP. Onboarding decide se chiudere la fonte in base
alla decorrenza della revoca e all'ultima sostituzione. Una fonte chiusa richiede una nuova approvazione.

## D-065 · Sprint 05 / 65 · prove INSTALLED e testa visibile

| Archivio o binding | Tipo e contenuto | Segreti | Cattura e ripristino |
|---|---|---|---|
| `ouf.udp.deferred-visibility.periodic-enabled`, `ouf.udp.deferred-visibility.periodic-partition-key` | Booleano separato, default false. Stringa senza default per la chiave di partizione nativa, comune alle repliche della verticale. Per nuove prove servono il profilo differito, una pubblicazione API PULL, terna v2 e FULL_SNAPSHOT con `syncProfile.pollInterval` positivo | No | Versionare con il profilo proprietario. Ripristinare a flag spento e confrontare chiave, pin, storia e cursore I prima di qualunque apertura |
| POST `/api/internal/v1/lake/original-custody` | Rotta privata, solo O. Attiva con `ouf.udp.deferred-visibility.enabled` e `ouf.udp.lot-bulk.enabled`. Scope esclusivo `ouf.udp.original-custody.read`, permesso ordinario approvato da una persona, JSON fino a 4096 byte, nessuna cache. Risponde stato, impronta e dimensione, mai i byte ([contratto](ORIGINAL_CUSTODY.md)) | No | Conservare descrittore e grant con Gateway e IAM. Senza permesso O conserva i propri file e riprova |
| POST `udp/mapping-compatibility/installed/{producer}`, POST `udp/lot-head/{reader}` sotto `/api/internal/v1/` | Rotte private, O/A per INSTALLED e I/O/A per Q. Scope esclusivi `ouf.udp.lot.<ruolo>.installed.read` e `ouf.udp.lot.<ruolo>.head.read`, ruolo minuscolo negli scope e maiuscolo nella rotta. JSON fino a 4096 byte, grant per fonte, nessuna cache | Nessun segreto nelle rotte o nelle prove | Conservare descrittori e grant con Gateway e IAM. Verificare identità, scope, tenant, fonte, limite, scadenze e dinieghi prima del traffico |
| `ouf.udp.deferred-visibility.periodic-{onboarding,authorization,ingestion}-certificate-sha256` e binding IAM esistenti | Tre pin distinti del DER del certificato mTLS effettivamente presentato a U, nel formato `sha256:<hex>`. Associati ai tre workload distinti, a `ouf.udp.lake.tenant-id`, `ouf.udp.iam.issuer` e `ouf.udp.iam.audience`. Binding incompleti chiudono le nuove letture e promozioni | SHA-256 e identificativi senza chiavi private. Trust, chiavi e credenziali sotto custodia TLS/IAM esterna | Catturare i pin con i riferimenti a trust, listener e grant. Ruotare e ripristinare insieme per replica. Verificare ciascuna coppia client-certificato e il diniego a certificato incrociato |
| `lot_attestation.capabilities` e registri correlati | JSONB immutabile con eventuali `periodicApi` e `periodicPartitionKey` dal CHECK a flag acceso. A flag spento le installazioni API native mantengono il lookup `installed` originale e quelle marcate come periodiche restano chiuse alle prove. Prove periodiche ricostruite da installazione, richiesta con due attestazioni, job, V61/V62 e da `lot_partition`, `lot_current`, esito, generazione, indici e finali per Q | Nessuna credenziale prevista. Identificativi, pin e riferimenti sono riservati | Snapshot e WAL coerenti con il profilo nativo e con gli archivi già registrati. Conservare storia, ritiri e scadenze. Una lacuna richiede riconciliazione governata. Nessuna tabella, vista o migrazione nuova |
| `src/test/resources/exchange/lot-head.json` | Proiezione sintetica C8 per installed, Q e tre comandi. H canonico fissato dal test | No | Conservare col sorgente e verificare H in CI. Il runtime usa i registri U |
