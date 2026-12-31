# Chiavi e collegamenti fra elenchi CSV

## Contratto UDP 1271

La rotta privata `POST /api/internal/v1/udp/row-model/onboarding/references/preview`
accetta [ReferenceKeysV1](../src/test/resources/e-keys.json) e restituisce
[ReferenceKeysPageV1](../src/test/resources/e-keys-page.json). Restano il permesso
di anteprima, la ricevuta HUMAN sul corpo esatto con validità massima di 30 secondi
e i controlli sulla sorgente della pratica. Il formato precedente accetta solo
`samples: []`. Gli esempi restano in Onboarding. La ricerca delle chiavi non
interroga Semantic. Prima di mostrare la proposta Onboarding deve ripetere
la ricerca con la relazione scelta.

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

La consegna e il lookup conservano le forme della V98. UDP verifica la
definizione puntuale e le destinazioni correnti. Per una destinazione nominata
ancora assente servono grant indipendenti sulla sorgente per relazione e proprietà.
Il binding congelato non trasporta `keyId` né `snapshotHash`. Onboarding deve
verificare la continuità fra anteprima e consegna. A partire dal primo riscontro
UDP conserva l'impronta della chiave e la prova della sorgente. Per consentire
un confronto indipendente anche prima del primo riscontro servirebbe includere
queste impronte nella prova firmata della decisione.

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
| `PAUSED_EXHAUSTED` | Installazione governata sospesa dopo 128 tentativi o 24 ore. Rimangono ingresso, incidente e checkpoint. |

La V99 applica il §3.13 specifico dell'incarico alle installazioni HUMAN.
Questo arresto è in conflitto con la ripresa automatica D-155. I tentativi
della coda locale di riconciliazione e delle regole di configurazione seguono
ancora D-155. Prima della distribuzione va risolta la divergenza col titolare.
Per allineare anche le installazioni a D-155 occorrerebbe mantenere aperto
l'incidente e continuare a 900 secondi, rendendo facoltativo il rinnovo.

Il comando esistente `POST /api/udp/v1/governance/materialization/lots/{id}/retry`
usa per queste operazioni `reference-<eventId>` come id. Servono il controllo
HUMAN già configurato, il grant per il lavoro e la sorgente, CSRF, la sessione
attesa e i limiti. La nuova sessione conserva lo storico nel lavoro e incrementa
il fence. Un rinnovo non riattiva un evento superato o revocato. La vista
`reference_install_impact` aggrega gli incidenti persistenti per ente e ambito.
La disponibilità del comando dal Gateway e i grant IAM vanno qualificati
nell'installazione. Nessun avviso esterno viene inviato.

## Qualificazione

Eseguire su database PostgreSQL di prova isolato con le variabili del contesto
`LotPostgresContext`. Le fixture azzerano tabelle di prova.

```sh
mvn -o -Dtest=ReferenceKeysPostgresTest,LotCsvVersionScaleTest,LotRuntimeTest,LotHeldRowsTest,VisibilityPostgresTest test
```

Le cento permutazioni con seme 1271 alternano disponibilità delle due teste
già pubblicate, installazione, cicli e ricostruzione del registro. Il test
confronta gli identificativi degli archi nei due versi. La pubblicazione
effettiva della seconda sorgente e la sostituzione durante l'indicizzazione
sono provate separatamente. La qualifica completa con Semantic, Onboarding,
Gateway, THS e IAM resta esterna al modulo UDP.
