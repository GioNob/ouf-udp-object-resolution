# Chiavi e collegamenti fra elenchi CSV

## Contratto UDP 1271 e correzioni 1285

La rotta privata `POST /api/internal/v1/udp/row-model/onboarding/references/preview`
accetta [ReferenceKeysV1](../src/test/resources/e-keys.json) e restituisce
[ReferenceKeysPageV1](../src/test/resources/e-keys-page.json). Restano il permesso
di anteprima, la ricevuta HUMAN sul corpo esatto con validità massima di 30 secondi
e i controlli sulla sorgente della pratica. Il formato precedente accetta solo
`samples: []`. Gli esempi restano in Onboarding. La ricerca delle chiavi non
interroga Semantic. Prima di mostrare la proposta Onboarding deve ripetere
la ricerca con la relazione scelta.

Il servizio Onboarding usa il grant della regola CSV sulla risorsa `source`
con `sourceMode=CSV` e `sourceState=APPROVED`. UDP verifica l'identità del
servizio e la policy corrente. Per anteprima e consegna ricava sorgente e
pratica dalla ricevuta verificata. Per il lookup usa l'evento registrato o,
prima della consegna, la sorgente della pratica CSV registrata nello stesso ente.
I due attributi sono interni. I documenti di richiesta restano chiusi.

La V99 espone internamente `reference_key_publication`. La vista associa la
pubblicazione corrente alla testa CSV applicata, al bundle e all'ultima
dichiarazione di tipo del proprietario. La proiezione Java verifica il gruppo
incluso, il ruolo stabile, le componenti ordinate, le proprietà materiali sullo
stesso nodo e i lettori. Ammette anche le chiavi alternative dichiarate su
ruoli stabili supportati. Esclude i campi tecnici locali, le espressioni
costruite, i vocabolari trasformati e le liste native. Non cerca colonne univoche.

La scoperta verifica una tupla rappresentata, con identità registrata, tramite
il percorso di lettura corrente. Controlla le autorizzazioni su oggetto,
componenti, dipendenze e, se richiesta, relazione. Se un oggetto è negato, prosegue per
blocchi di 64 identificativi fino alla prima tupla autorizzata o a fine elenco.
Il bundle CSV corrente non
fornisce un titolo pubblico affidabile. UDP usa lo `sourceId` autorizzato
come etichetta. Per usare un titolo descrittivo occorre un campo esplicito
del titolare con la relativa autorizzazione. Il nome del file rimane escluso.

Le impronte usano il canonico UDP. Per le fixture la prova riproducibile è
`ReferenceKeysTest.frozenRequestAndPage`.

- `keyId = H([type, roleRef, components, readers, refs, modes])`. I riferimenti
  sono gli identificativi stabili delle componenti oppure il nome della chiave
  alternativa governata. L'impronta esclude intestazioni e ordinali.
- `snapshotHash = H([policy, [[item, generation, visibility], ...]])`. Entrano
  solo offerte autorizzate ordinate per sorgente, tipo e chiave. La fixture usa
  `policy:1`, la generazione H({}) e visibilità nulla.
- Il cursore di `PageCursor` vincola persona, filtri, pratica e impronta. Scade
  dopo 900 secondi dalla prima pagina. Ogni pagina contiene al massimo 50 chiavi.
  Senza chiave condivisa il cursore è locale al processo. Un cambio di processo
  richiede di ricominciare la lettura.

## Installazione e riesame

La consegna e il lookup conservano i corpi della V98. Solo per `INSTALL` il
`binding` della ricevuta firmata include il `keyId` dell'offerta esaminata.
Onboarding vincola lo snapshot all'anteprima locale. UDP verifica la chiave
esatta, anche fra chiavi con le stesse proprietà, e ricontrolla generazione
e visibilità sotto il blocco di pubblicazione. Al primo invio un'offerta
assente o cambiata richiede una nuova anteprima (`412 REFERENCE_PREVIEW_CHANGED`).
Il piano conserva la chiave anche se manca ancora la pubblicazione citante.
Un duplicato della stessa decisione mantiene la sua ricevuta. Lo stesso evento
con una chiave diversa produce `409 REFERENCE_EVENT_CONFLICT`.

La lettura puntuale Semantic conserva `409 REFERENCE_VERSION_CONFLICT` per
una revisione ritirata e `422 REFERENCE_DEFINITION_INVALID` per una definizione
invalida. Il diniego di autorità restituisce `403 REFERENCE_AUTHORITY`.

La coda usa `reference_plan` e la testa immutabile degli eventi. I cambi di
partizione, revoca del profilo, continuità del modello e dichiarazioni di tipo
risvegliano le teste interessate nella stessa transazione. Una verifica locale
ogni 15 minuti copre anche cambi indiretti. Il lavoratore tratta fino a otto
piani per ciclo e pagine di 2.000 oggetti. La verifica Semantic avviene al
cambio di puntatore senza transazione aperta, anche al riesame di una revisione
già attiva. Un ritiro Semantic può richiedere il ciclo periodico e il tempo
di coda per essere rilevato.

| Stato o evento | Effetto |
| --- | --- |
| `WAITING_TARGET` | Manca una pubblicazione. Conservazione dell'intenzione e dei progressi senza tentativi remoti. |
| `PREPARING` | Lettura per generazione e verifica prima dell'attivazione. |
| `ACTIVE` | Il lookup riconosce la versione installata. La navigazione controlla entrambe le estremità. |
| `NEEDS_REVIEW` | Ambiguità fra elenchi riesaminata al cambio successivo. Una scelta `REVIEW_RULE` richiede invece una nuova decisione. |
| `REVOKED` | Annullamento della prenotazione e ritiro immediato. |
| `WAITING` | Attesa persistente con intervalli di 5, 15, 60, 300 e 900 secondi, jitter fino al 20% e rispetto di Retry-After. |

Per D-155, a 128 tentativi o 24 ore di indisponibilità si apre un incidente
persistente. Il lavoro rimane in `WAITING` e riprova ogni 900 secondi o più
tardi se richiesto da `Retry-After`. La vista `reference_install_impact`
aggrega gli incidenti per ente e ambito. L'attivazione chiude l'incidente.
Il lookup traduce subito una precedente sospensione per esaurimento in
`WAITING`. Il lavoratore riprende dalla stessa posizione, conservando tentativi,
scadenza di ripresa e incidente. Non è previsto un comando di rinnovo.
Restano validi i blocchi definitivi e il controllo della prenotazione corrente.

## Qualificazione

Eseguire su database PostgreSQL di prova isolato con le variabili del contesto
`LotPostgresContext`. Le fixture azzerano tabelle di prova.

```sh
mvn -o -Dtest=ReferenceKeysPostgresTest,LotCsvVersionScaleTest,LotRuntimeTest,LotHeldRowsTest,VisibilityPostgresTest test
```

Le cento permutazioni con seme 1271 alternano disponibilità delle due teste
già pubblicate, installazione, cicli e ricostruzione del registro. Quando
la prima consegna precede il ritorno del bersaglio si verifica il 412 e
si ripete la scelta sull'offerta corrente. Il test
confronta gli identificativi degli archi nei due versi. La pubblicazione
effettiva della seconda sorgente e la sostituzione durante l'indicizzazione
sono provate separatamente. La qualifica completa con Semantic, Onboarding,
Gateway, THS e IAM resta esterna al modulo UDP.
