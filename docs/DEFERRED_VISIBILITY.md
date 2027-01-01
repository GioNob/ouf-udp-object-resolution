# UDP · Visibilità differita dei lotti

Il ramo rimane **spento**. V48 è additiva e non inizializza profili, eventi,
installazioni, assensi o run. Le consegne V47 senza coordinate e chiave restano
isolate. Non si può ricavare una prova retroattiva dai valori.

Servono `ouf.udp.deferred-visibility.enabled`, il runtime delle pubblicazioni,
IAM, Gateway, il tenant del lake, due workload distinti configurati con
`ouf.udp.onboarding-workload` e `ouf.udp.ingestion-workload`. Per il nuovo canale
si richiedono SERVICE, Client Credentials, scope della rotta, autorizzazione
sulla fonte e sul run quando presente, connessione sicura con certificato
client del peer verificato dal contenitore. Il client Java controlla la
presenza e validità del certificato locale nella sessione HTTPS del Gateway.
Le POST del raccordo sono JSON entro 2 MiB. Nessuna rotta nel manifest MCP.

## Compatibilità e installazione

`POST /api/internal/v1/udp/mapping-compatibility` riserva a Onboarding lo
scope `ouf.udp.mapping.check`. La risposta 200 contiene solo `consumer` (UDP),
`attestationRef`, `configurationHash`, `configRevision`, `bundleHash`,
`compatible` ed `expiresAt`. Il candidato ha durata massima di 24 ore per
l'installazione. La ripetizione del candidato restituisce la stessa attestazione.
Il riferimento già usato con un altro digest viene respinto.

Il preflight API riceve `{publication,mapping,evidence}`. Per CSV il candidato
include anche `asset` con `fileHash`, `unitProfileRef`, `rowHashes` e
`rowGroups`. La prova fa parte dell'impronta del candidato. La copia
esterna di `asset` in INSTALL deve coincidere con quella del CHECK.
`publication` contiene direttamente il documento
nativo con checksum e `extractionProfile.projection`. `mapping` contiene il
bundle. `evidence` contiene `contracts`, `scope`, `bundleHash`,
`onboardingVersionId`, `configRevision`, `configurationHash`, `generation`,
`authorityPolicyRef`, `changeRepresentationProfile`, `sourceSchemaRef`,
`model`, `manifest`, `receiptRef`, `thsApproval` e `nativeDecision`.
Le prove delle liste condivise sono in `model.evidence`.

La ricevuta `ths:row-model:<decisionId>` coincide con quella del modello
approvato e del mapping. Per CSV la decisione THS usa ID e hash nativi.
Per API contiene anche `version` e il suo `configurationHash` identifica
la scheda esaminata. `nativeDecision` richiede `decision` uguale ad `APPROVE`,
`decisionId`, `challengeId`, `onboardingVersionId`, `configRevision`
e `configurationHash` della configurazione nativa.

Onboarding aggiunge `evidence.attestations` dopo i due preflight.
Come in `RowExchange.evidence`, H si calcola sul candidato completo
rimuovendo solo `evidence.attestations` dalla copia di archivio.
UDP ricontrolla lo storico in installazione. Il grant di lettura non
dà accesso al modello integrale.

Solo l'adattatore fidato del proprietario, dopo commit di O e verifica delle
due attestazioni e della riserva I, può consegnare a `lot_install_request`
il riferimento UDP, H del candidato originale, mapping e `attestations`.
Il job durevole prende in carico una richiesta alla volta, rilegge storico,
mapping e pubblicazione attiva e installa la coppia in transazione. Non attiva
Ingestion. Limiti di tentativi e backoff sono quelli della promozione, entro
la scadenza dell'attestazione. Nessuna sostituzione con la versione recente.

`lot_authority_event` è l'ingresso locale per ONBOARDING e AUTHORIZATION.
L'adattatore autenticato di ciascun produttore deve limitare privilegi, tenant,
fonte e ambito al proprio flusso. Sequenza da 1 per produttore, tenant, fonte
e bundleRef, versione uguale alla revisione congelata, ID evento, decorrenza,
termine di freschezza e diniego. Buchi, prove scadute e conflitti chiudono la
lettura. I dinieghi efficaci sono persistenti sul pin. Un grant successivo
non riapre un pin ritirato. Nessun produttore viene configurato dalla migrazione.

## Consegne e visibilità

* `POST /api/internal/v1/udp/lot-handoffs` richiede `udp.candidate.write` sul run.
  L'ACK 201 segue il commit di busta, manifesto parziale, custodia del riferimento
  RAW e stato di ripresa. Un solo `Idempotency-Key` per handoff, conservato con
  la ricevuta: coincide con l'handoff (API) o con la sua occorrenza nel lotto
  (file), quindi lo rendono unico la chiave primaria e `lot_occurrence`. Una
  chiave di altra forma è rifiutata, un contenuto diverso è conflitto.
  Dalla V75 la chiave primaria di una consegna è `(candidate_id,handoff_id)`: un
  caricamento scrive solo nelle proprie pagine, quindi la sua durata non cresce
  con lo storico. L'handoff di un file è ricavato dall'occorrenza
  (`lot_delivery_handoff`) e l'occorrenza dal lotto intero
  (`lot_delivery_occurrence`, verificata a ogni scrittura dal codice e dal
  database): lo stesso handoff non entra in due lotti. Per l'aggiornamento
  vedi [Rilascio della V75](LOT_KEYS_RELEASE.md). L'handoff di un'interfaccia non dice il lotto:
  resta unico fra tutti con `lot_delivery_observation`, che contiene solo le
  consegne `api:`. Da un solo handoff si arriva alla consegna con la vista
  `lot_observation`; ogni altra query indica anche il lotto.
* `POST /api/internal/v1/udp/lot-outcomes` richiede `ouf.udp.lot-outcome.write`.
  Per CSV serve un solo `Idempotency-Key` uguale a `outcomeHash`, verificato
  prima di registrare conflitti. Per COMPLETE gli ordinali coprono tutto il
  file. Per BLOCKED si verificano gruppi e conteggi del solo prefisso letto
  e si isola il lotto senza promuoverlo.
  La ricevuta 200 vale anche se mancano consegne. Un conflitto restituisce 409.
* Il feed esistente espone le conclusioni API tramite la stessa sequenza
  delle posizioni. Il GET storico per ID `api:` recupera separatamente
  fonte, run e `conclusions[]`. La tabella `lot_conclusion` richiede il
  riferimento all'audit governato, l'occorrenza nativa e il digest senza
  prefisso. Il feed non inventa un esito all'ACK. Le candidate non entrano nella coda di materializzazione v1.

Il worker verifica il bundle storico, il corpo del mapping e la pubblicazione
attiva tramite il client Gateway esistente. Rilegge RAW e tipi fuori transazione.
Sotto lock di fonte ricontrolla il mandato locale, il termine, il token del
worker, il manifesto congelato, la base, la sequenza e le cancellazioni.
Generazione, indici, archi e conclusioni vengono scritti in un solo commit.
I lettori HUMAN usano `lot_current` e `lot_visible_object`. La ricerca mediata
della chat non riceve istanze del nuovo ramo.

### Verifica della generazione CSV

Lo stato READY di un'installazione in corso con assensi validi e ambito
esatto dà 503 con `Retry-After` sulla testa. I dinieghi restano 403.
Se cambia il bundle, le attestazioni tecniche del predecessore devono
essere valide all'istante della sua installazione. Si verificano ancora
gli assensi in vigore, i ritiri, la custodia e la generazione corrente.
Per il successore servono attestazioni valide al momento dell'effetto.

Con visibilità differita abilitata, la variante CSV di `urban.object.search` su
`POST /api/udp/v1/objects/search` richiede la ricevuta Gateway legata al corpo
originale e una delega HUMAN. I cinque campi obbligatori sono `sourceId`,
`canonicalType` (typeCode della radice), `publicationRef` (bundleRef),
`practiceRef` (onboardingVersionId) e `limit` pari a 1. Il limite si riferisce
alla ricevuta. Il conteggio riguarda tutte le radici autorizzate con almeno
una proprietà leggibile, verificando etichette, fonte, run, revisione ed
eventuale permesso geometrico. La verifica rilegge la generazione corrente
dopo le decisioni. Una generazione cambiata, ambigua, assente o senza radici
leggibili produce 404. La ricerca storica con `type` mantiene il suo percorso.

La testa CSV usa tenant, fonte, tipo e chiave di partizione. Una partizione
assente vale zero. Alla prima acquisizione la testa resta in attesa fino al
commit. Cambiare bundle conserva il predecessore della stessa partizione.
Il worker usa gli stati persistenti WAITING, READY, HELD e PROMOTED, il
fence e il budget del lotto. Il job di installazione passa da READY a
INSTALLED o HELD. Una lettura INSTALLED sul job pendente e autorizzato
restituisce 503 con Retry-After. Le letture non consumano tentativi del job.

## Visibilità dopo la pubblicazione

Le etichette approvate con una versione sono il punto di partenza. Dopo la pubblicazione di un file, una persona può
chiudere o aprire una colonna o un legame senza ricaricare i dati. Lo stato in vigore appartiene all'insieme di dati
(`lot_partition`), non a una sua versione, e sta in `publication_visibility`. Senza righe valgono le etichette approvate.

* **Regola** (`Visibility.next`, unico punto). Restano aperte le colonne richieste che erano già aperte o che la persona
  ha nominato. Una colonna ricavata da una chiusa si chiude. I legami si giudicano sulle colonne rimaste aperte, poi
  passano solo quelli richiesti e già aperti o nominati. Chiudere non apre mai nulla.
* **Letture** (`visible_body`, unico punto). `lot_visible_object` e `codelist_object_history` sostituiscono le etichette
  salvate con quelle in vigore. Una lettura nuova deve partire da queste viste: `VisibilityTest` e
  `VisibilityPostgresTest` falliscono se legge le etichette dalle tabelle. Per i valori originali dei dubbi una chiusura
  vale, un'apertura no (D-161).
* **Una lettura, uno stato.** `visibleHash` in ricevute, pagine e cursori cambia con i dati e con la visibilità. Un
  cambio durante la lettura o fra due pagine risponde 409 `PUBLISHED_DATA_CHANGED`: si riparte dalla prima pagina.
* **Versioni.** Una versione nuova porta le sue etichette solo se è stata approvata partendo dallo stato in vigore.
  Altrimenti resta chiuso ciò che è chiuso da una delle due parti. Oggi nessun lotto dice da quale stato è partito:
  con la funzione accesa una colonna pubblica nuova nasce quindi chiusa, e si apre con una decisione.
* **Ritiro.** Il ritiro della versione visibile chiude l'insieme di dati per sempre: nessun evento si applica e nessuna
  versione entra. Il ritiro di una versione diversa non tocca quella visibile. La storia resta nel database.

`POST /api/internal/v1/udp/row-model/onboarding/visibility` riceve l'evento (permesso
`ouf.udp.onboarding.visibility.write`, `Idempotency-Key` uguale a `eventId`, corpo fino a 262144 byte). La ricevuta dice
se è stato applicato e riporta sempre lo stato in vigore. `…/visibility/lookup` (4096 byte) restituisce la ricevuta di un
evento noto, oppure `ABSENT` con lo stato: serve anche a riallinearsi dopo un ripristino.

| Risposta | Significato |
|---|---|
| 200, `applied` vero | Applicato. Ripetuto, ha `duplicate` vero e la stessa ricevuta |
| 200, `applied` falso | Numero già superato, apertura decisa su uno stato vecchio, oppure dati ritirati |
| 409 | Pubblicazione non visibile o senza scelta delle colonne, oppure stesso evento con un altro contenuto |
| 503 | Funzione spenta: ripetere |

## Consegna massiva

Contratto: `contracts/ouf.lot-bulk.v1`. Le rotte `POST /api/internal/v1/udp/lot-manifests` e
`POST /api/internal/v1/udp/lot-handoff-groups` esistono solo con `ouf.udp.lot-bulk.enabled=true` (predefinito `false`) e
richiedono `udp.candidate.write` sul run. L'esito resta sulla rotta singola. Il primo elemento o il primo annuncio sceglie
la strada del lotto (`transport`, SINGLE o BULK), che poi non cambia: l'altra strada risponde 409.

| Oggetto | Da | Evento | A |
|---|---|---|---|
| lotto | assente, oppure WAITING SINGLE senza elementi | annuncio | WAITING BULK |
| lotto | HELD CAPACITY | annuncio | WAITING BULK |
| gruppo | assente | annuncio | DECLARED |
| gruppo | DECLARED | annuncio finale che non lo contiene | assente |
| gruppo | DECLARED | commit di righe, elementi, scarti e ricevuta insieme | RECEIVED, immutabile |
| lotto | WAITING, annuncio finale, tutti i gruppi RECEIVED | chiusura, conteggi e impronta uguali all'esito | READY |
| lotto | come sopra | chiusura con elementi scartati | HELD ELEMENTS_REJECTED |
| lotto | come sopra | chiusura con conteggi o impronta diversi | HELD MANIFEST_MISMATCH |

Un gruppo di aggiornamenti tiene il lock della fonte in modo condiviso: più gruppi procedono insieme, una revoca aspetta
quelli già dentro e ferma quelli dopo. Annuncio, ritiri, revoca, chiusura e promozione lo tengono in modo esclusivo.
Tutto il calcolo avviene prima del lock; permesso, profilo e stato si rileggono sotto il lock. Un'attesa oltre 5 secondi
diventa 503 e il mittente ripete lo stesso messaggio.

La chiusura parte solo dal ciclo di promozione, mai dalla richiesta dell'ultimo gruppo: due ultimi gruppi insieme e un
arresto dopo l'ultimo commit non richiedono casi speciali. Funziona anche a rotte spente.

La promozione prende anche i lotti BULK. Il contenuto di un elemento è il record della sua riga (`lot_row`), verificato con
la propria impronta e, per un file, con quella approvata. L'originale prova la provenienza e non viene mai letto al posto
della riga. A parità di dati ciò che si vede è identico al percorso singolo.

Oggetti, archi, valori controllati ed esiti si scrivono prima, a pezzi e fuori dal lock della fonte, sotto una generazione
che nessuno può ancora leggere (`lot_build`). Sotto il lock restano i controlli di sempre e il cambio di puntatore:

| Da | Evento | A |
|---|---|---|
| assente | primo tentativo | BUILDING |
| BUILDING | arresto o guasto passeggero | BUILDING, il tentativo seguente scrive solo i pezzi che mancano (`lot_build_part`) |
| BUILDING, COMPLETE | tentativo nuovo con ingressi diversi | BUILDING, svuotata |
| BUILDING | tutti i pezzi scritti e verificati | COMPLETE |
| COMPLETE | tentativo nuovo con gli stessi ingressi | COMPLETE, nessuna riscrittura |
| COMPLETE | controlli superati sotto il lock, puntatore spostato | PUBLISHED, immutabile |

Ogni pezzo ha la propria transazione e vale solo se il numero del tentativo (`fence`) è ancora il suo: di due promotori
insieme quello superato non scrive più nulla. Chi legge passa sempre da `lot_partition.visible_hash`, quindi vede la
versione vecchia intera o la nuova intera.

La preparazione può durare più del permesso, che scade in 30 secondi: non scrive nulla di visibile, quindi prosegue. Si
ferma se la prenotazione è persa, se il profilo è revocato o se la fonte risulta negata. Alla fine, a preparazione
completa, si chiede un permesso nuovo, mai quello già in memoria, e lo si ricontrolla alla conferma. Anche il confronto fra
gli elementi e i ritiri si fa nella preparazione: sotto il lock basta l'impronta dei ritiri, e se è cambiata il tentativo
seguente trova COMPLETE e rifà solo il confronto. Nel log restano inizio, pezzi già scritti, fine, durata e motivo di ogni
interruzione (`UDP_LOT_BUILD_*`), senza valori della fonte. La riga finale dice anche dove è andato il tempo, in millisecondi
sommati sui lavoratori: `places` divisione in pezzi, `identity` prima passata, `read` lettura, `verify` impronte, contratto e
vocabolari, `graph` oggetti e collegamenti, `objects`, `values` e `links` scritture, `keys` chiavi stabili, `close` chiusura,
`wait` attesa di posto in memoria. Con quattro lavoratori la somma arriva a quattro volte `ms`.

Ogni elemento si verifica per intero una volta sola, nella passata che lo scrive. La prima passata serve soltanto a sapere
dove stanno le chiavi che uniscono righe diverse e a numerare le righe uguali con un valore di vocabolario: consegne e righe
sono immutabili, quindi la seconda legge gli stessi dati e il lotto non diventa COMPLETE senza la sua verifica.

La generazione, il profilo e i due capi di un collegamento si controllano una volta per istruzione (V69), con le stesse
risposte delle chiavi esterne che prima li cercavano riga per riga. Un collegamento e la cancellazione del suo oggetto si
aspettano sulla riga di `lot_build` e chiedono `read committed`.

Sotto il lock non si scrive nulla per ogni elemento. Gli esiti di un'interfaccia restano in `lot_build_result` con il loro
posto, e la pubblicazione riserva insieme le posizioni del feed; i collegamenti verso altre partizioni restano in
`lot_external_edge`. Chi legge usa le viste `lot_result` e `lot_link`, che uniscono le due strade. Le domande sui valori
controllati si scrivono a gruppi di 5.000: i primi due con la pubblicazione, gli altri subito dopo, ognuno nella propria
transazione. Fino alla fine l'elenco delle domande del nuovo lotto è incompleto e la partizione non pubblica altro:

| Da | Evento | A |
|---|---|---|
| assente | pubblicazione | CLOSING: si chiudono le domande dei lotti precedenti |
| CLOSING | nessuna domanda precedente aperta | ASKING: si scrivono quelle del nuovo lotto |
| CLOSING, ASKING | arresto o guasto passeggero | invariato, riprende da solo dall'ultimo gruppo (`lot_question_work`) |
| ASKING | tutte scritte | assente |

`ouf.udp.lot-bulk.publish-workers` dice quanti pezzi procedono insieme, ma mai più di quanti ne entrano in un sesto della
heap. Della preparazione restano in memoria solo impronte e identificativi in tabelle compatte: circa 200 byte per riga di
file, mai le righe. Con 1 GiB di heap e 300 MB di vocabolari, 100.000 righe con quattro oggetti ciascuna ne tengono vivi circa
420 MB in tutto. La condizione è che l'esito conti i valori delle colonne libere senza elencarli.

Le righe di un file ammesse a CHECK, installazione, promozione e lettura sono `csv-max-rows`. La strada singola resta a
10.000 elementi: un file più grande passa solo dai gruppi.

La lettura di un lotto costa quanto ciò che mostra (V70). Ritiri, dinieghi e dipendenze si seguono a partire dalla
generazione chiesta, mai da tutte. Insieme agli oggetti si scrivono i loro conteggi per classe (`lot_class`,
`lot_presence`, `lot_link_class`): una classe riunisce gli oggetti che un permesso non può distinguere, cioè stesso tipo,
stesse etichette, stesse geometrie e stessi ingressi. Chi legge applica le regole di sempre una volta per classe e ne
ricava righe, colonne e collegamenti visibili; dal database prende soltanto le righe della pagina, cercate per chiave.

I conteggi non si usano quando un permesso nomina singoli oggetti o collegamenti, né per le generazioni scritte prima di
V70: in questi casi si scorrono tutte le radici, e si risponde soltanto se ne sono state viste tante quante il lotto ne
rappresenta. Anche il numero dei collegamenti torna a contarli uno per uno se dipendono da un dubbio ancora aperto, se
arrivano in un'altra partizione o se chi legge vede solo una parte degli oggetti di una classe.

La ricerca degli oggetti di un tipo, che attraversa i lotti, prende gli identificativi dall'indice e applica le regole
soltanto a quelli della pagina.

L'annuncio prende l'[originale](ORIGINAL_CUSTODY.md) già conservato, una volta per parte e nella propria transazione: un
arresto fra originale e annuncio non lascia riferimenti, e la ripetizione identica prosegue da dove si era fermata.

Sulle tre rotte nessuna risposta parte prima che il corpo sia stato letto o scartato, fino a 16 MiB dichiarati. Senza
questo, un rifiuto durante l'invio chiude la connessione e il mittente non riceve il motivo. Oltre 16 MiB, o senza
lunghezza dichiarata, la connessione si chiude subito.

Prove di carico, fuori dalla suite: `-Dtest=LotGroupBenchmark` per la ricezione e
`-Dtest=LotBuildBenchmark#hundredThousandRows` per pubblicazione e lettura. Con un valore di vocabolario per riga
(`#hundredThousandRowsWithAVocabulary`), 400.000 oggetti e 300.000 collegamenti si preparano in circa 43 secondi con quattro
lavoratori, quattro processori per PostgreSQL e 1 GiB di heap.

## Ripresa e limiti

Il tentativo di verifica è prenotato in DB prima delle letture. Lease di cinque
minuti, backoff 5/15/60/300/900 secondi più jitter fino al 20% e rispetto di
Retry-After. Nessun limite di tempo o di tentativi chiude il lotto (D-155).
Dopo 24 ore o 128 tentativi si apre un incidente in `lot_issue` e i tentativi
proseguono ogni 15 minuti. Le consegne ancora assenti lasciano il lotto in
WAITING, con motivo DELIVERIES_OVERDUE dopo 24 ore.

`LotRetry` è l'unica classificazione per promozioni e installazioni:

| Da | Evento | A |
|---|---|---|
| READY | 401, 403, token, TLS, rete, 5xx, storage, database, permesso non dimostrato | READY con motivo e prossimo tentativo |
| READY | Dato o impronta non validi, vincolo violato, ambiguità | HELD, definitivo |
| READY, WAITING | Revoca o ritiro espliciti | HELD REVOKED, definitivo |
| HELD di una versione precedente, causa non definitiva | Ciclo del worker | READY o WAITING, nuovo fence e tutte le verifiche da capo |
| READY | Tutte le verifiche superate | PROMOTED o INSTALLED |

Un conflitto, un esito rifiutato o uno scarto deciso da una persona non si
riaprono. L'installazione resta possibile solo entro le 24 ore della prova di
compatibilità, poi EXHAUSTED. Anche la promozione CSV richiede quella prova.
Un errore del database sul ciclo rallenta il worker fino a 60 secondi e non lo
spegne. Un errore causato da un lotto ferma solo quel lotto.
Anche la riapertura dei lotti HELD procede una riga alla volta.

Un lotto promosso resta leggibile solo finché sono fresche le decisioni di
ONBOARDING e AUTHORIZATION, al massimo 24 ore ciascuna. Senza riconferma il
lotto è nascosto, non cancellato. Torna visibile da solo quando arrivano
entrambe le decisioni con la sequenza successiva, senza una nuova promozione.
UDP non produce né prolunga queste decisioni.

Una mancata corrispondenza a manifesto chiuso rimane invisibile e
si rivaluta quando avanza la generazione del bundle. La verifica del contatore
sotto lock copre anche un arrivo concorrente durante la preparazione.
I riferimenti esterni dipendono dalla generazione visibile precisa. Il cambio
o ritiro del referente esclude anche i derivati fino a nuova riconciliazione. Ambiguità, prova mancante o errore permanente isolano il lotto.
La sequenza impedisce di aggirare un buco cambiando ID. In un posto della
sequenza vive un solo lotto alla volta (indice `lot_sequence`, V76):

| Posto | Evento | Nuovo stato |
|---|---|---|
| libero | Ammissione di un lotto | occupato da un lotto WAITING o READY |
| occupato | Il lotto si ferma (HELD) senza essere stato pubblicato | libero; il lotto fermato resta registrato |
| libero | Il lotto fermato riprende, se la causa non è definitiva | occupato di nuovo da quel lotto |
| libero | Ammissione di un altro lotto | occupato; il lotto fermato non può più riprendere |
| occupato | Pubblicazione | PROMOTED, non si libera mai |

Fra due processi decide l'indice del database: chi arriva secondo trova il posto
occupato. La testa letta dal mittente resta l'ultima pubblicazione, anche mentre
arriva una cancellazione. I lotti fermati non contano nel limite dei lotti
pendenti della fonte.

Una cancellazione certa nasconde subito il suo oggetto, e nient'altro (D-206, V85):

| Da | Evento | A |
|---|---|---|
| visibile | Arriva la cancellazione certa della sua riga | nascosto, nella stessa transazione |
| nascosto | Il lotto si ferma | nascosto |
| nascosto | Pubblicazione seguente | assente, con la cancellazione nella storia; di nuovo visibile solo se la riga ha un cambiamento successivo |

Con l'oggetto si nasconde ciò che descrive soltanto la sua riga. Un oggetto con chiave descritto anche da altre righe
resta finché ne resta una. Un record che altri soltanto nominano segue la propria riga. Le consegne della riga non si
leggono più, le sue domande aperte si chiudono e i collegamenti verso l'oggetto non compaiono.
`lot_hidden` contiene solo gli oggetti nascosti della versione in vigore al momento della cancellazione.

### Contratto minimo per il cambio di modello di un gestionale (D-212)

La via periodica resta disabilitata. Per attivarla, Onboarding deve completare
l'approvazione con l'ACK di `ONBOARDING/install` da UDP prima di dichiarare
efficace il modello. In caso di esito incerto usa il lookup e ripete lo stesso
evento. Il solo CHECK e la sola decisione THS locale non comunicano la chiusura
a UDP. La chiusura di una colonna si esprime togliendola da `include` nel
modello approvato. Le etichette ammesse per le consegne API restano quelle
del contratto vigente. Un modello respinto non produce un ACK di installazione.

Per ogni coppia tenant e fonte serve una sola successione di modelli periodici,
con `configRevision` strettamente crescente, in ordine e senza saltare
approvazioni intermedie. Ingestion e Onboarding devono garantire che un'identità
invariata nel profilo di risoluzione e nelle chiavi corrisponda alla stessa
regola per `sourceObjectId`. Devono dichiarare ogni dipendenza del valore,
cambiare il riferimento dell'adattatore se cambia la regola di identificazione
esterna e cambiare il percorso o la proprietà se cambia il significato di
un campo. UDP non può dedurre un cambio invisibile nei contratti attestati.

UDP applica le restrizioni nella transazione di INSTALL e conserva
l'intersezione anche se più approvazioni precedono la prima lettura utile.
Le copie espongono `warning` e `lastValidAt` (il valore di `acquiredAt`
dell'ultima consegna valida). Nel caso C8 una riga ferma priva di una presenza
valida non annulla un ritiro certo. Un conflitto fra eventi verificati segue
invece l'ordine della fonte.

Al primo esito con almeno metà delle righe ferme prima della promozione di un
nuovo modello, UDP registra un solo avviso per modello in `lot_model_warning`.
Il destinatario deve ricevere soltanto i conteggi nell'ambito autorizzato.
La pubblicazione Internet delle fonti periodiche richiede un'autorizzazione
separata secondo D-215 e rimane esclusa dal percorso open data dei CSV.

Limiti interni di un lotto della strada singola: 10.000 consegne, 64 MiB di documenti e
64 MiB di letture RAW. L'ammissione di nuovi lotti ordinari si ferma a 128
lotti pendenti o 1 GiB pendente per fonte. Le cancellazioni conservano priorità.
La diagnostica può raggruppare per stato e motivo senza leggere i payload.

```sql
select state, reason, count(*) as lots, sum(accepted) as deliveries,
       sum(bytes) as stored_bytes, min(retry_since) as since, min(due) as next_attempt
from ouf_udp.lot_candidate
group by state, reason
order by state, reason;
```

Il riarmo umano serve solo a lotti EXHAUSTED di versioni precedenti, che i worker
riprendono comunque da soli. Richiede anche `ouf.udp.materialization-recovery.enabled`.
Il POST `/api/udp/v1/governance/materialization/lots/{id}/retry` richiede
HUMAN, `udp.materialization.retry`, CSRF della sessione THS e
`operationId,expectedSession,reason,maxAttempts,maxSeconds`. Solo EXHAUSTED,
sessione iniziale 1, motivo fino a 512 caratteri, massimo 128 tentativi e
86400 secondi. Nessun anticipo di Retry-After. Storia in `lot_renewal`,
incidente persistente in `lot_issue`, stessa operazione e nuovo fence.

## Grafo e limiti del profilo

* Solo `FULL_SNAPSHOT`. Il riferimento di riga è H di lotto, unità, ID del
  gruppo e ordinale. L'ID dei figli API e di tutte le occorrenze CSV è H di
  riferimento riga, nodo, passo e indici, prefisso incluso. La chiave di dominio
  del gruppo CSV resta indipendente da questo ID.
  Per API il RAW contiene l'item nativo, per CSV la riga JSON dei soli INCLUDE.
  Il pin dell'unità e il riferimento RAW sono persistiti con la consegna.
* Il profilo limita i lettori a quelli verificabili in `LotValues.READERS`.
  La conversione di Point usa coordinate decimali lon,lat con EPSG:4326.
  LIST genera uno schema locale senza proprietà sul record, CONCEPT punta
  alla voce locale. Una lista assente richiede riesame LIST_MISSING.
* `recordGroup` risolve la chiave ordinata e tipizzata della radice bersaglio.
  Un alias può confermare proprietà uguali. Non può aggiungere valori alla
  radice. Il riuso tra partizioni richiede lo stesso bundle e identityScope.
  Nessuna fusione tra fonti o pubblicazioni. Chiavi esterne attualmente
  limitate a 10.000 per verifica. Per altre basi serve uno snapshot completo.

## D-080 e qualifica

Fermare avvii e installazioni, drenare o isolare le candidate e disabilitare
il raccordo anche sul predecessore. Conservare V48 e tutta la storia Flyway.
Lo scenario di ritorno mantiene DB popolato, profilo disabilitato, ritiro
duraturo e un job v1 sospeso. Non riattivare il predecessore sul canale v2.

Il [supplemento di qualifica V49](LOT_QUALIFICATION.md) descrive gli ingressi privati,
la prova CSV e i prerequisiti del nuovo profilo. Restano da qualificare
con i produttori gli adattatori di consegna di O e Authorization,
le decisioni per occorrenza, il vincolo indipendente al digest del file
CSV, la parità del profilo nativo con O/I, la distribuzione mTLS e IAM,
la prova THS, la gestione degli incidenti comuni a più lotti, retention,
saturazione e p99 integrato. Nessun avviso reale o scarto delle prove.
Eseguire LotContractTest, LotAlignmentTest, LotRuntimeTest e le regressioni
v1 con Java 21 e PostgreSQL prima di qualunque apertura. La verifica dei
vettori offline e del CRC non dimostra lo scambio transazionale o D-080.
