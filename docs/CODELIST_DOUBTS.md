# UDP · valori dubbi decisi da una persona

Quando la regola `ouf.codelist.rule.v3` non può scegliere fra più voci, la riga si pubblica senza collegamento e la domanda
entra in coda. Una persona sceglie in THS, UDP aggiunge il collegamento ai dati già pubblicati. L'acquisizione non aspetta.

## Accensione

| Proprietà sotto `ouf.udp` | Uso |
|---|---|
| `codelist-doubts.enabled` | false. Richiede anche `codelist-v3-enabled` e `deferred-visibility.enabled`. Da spento rotte, applicazione e avviso non esistono, la coda continua a raccogliere. |
| `codelist-doubts.zone` | Europe/Rome. Fuso che decide quando inizia il giorno dell'avviso. |
| `codelist-doubts.notice-poll-ms` | 600000. Intervallo fra due controlli dell'avviso. |

V63 e V64 aggiungono la coda. Le righe raccolte prima di V63 si raggruppano da sole, a blocchi. Quelle precedenti a V64
non hanno l'identità della riga: al caricamento successivo la loro domanda si ripropone.

## Rotte

`POST /api/udp/v1/governance/codelist/doubts/` con contratto `ouf.codelist-doubts.v1`.

| Rotta | Permesso | Risposta |
|---|---|---|
| `read` | `codelist.doubt.read` | Una pagina da 50 dell'elenco della persona |
| `approve` | `codelist.doubt.read` e `codelist.doubt.decide` | Numero di scelte salvate e di dubbi già chiusi |
| `summary` | `codelist.doubt.count` | Titoli di colonna, conteggi e giorno dell'avviso. Mai valori o voci |

Solo persone, mai servizi o agenti con identità propria. La risorsa è `codelist-doubt`, con attributi `sourceRef` e
`propertyIri` e l'etichetta di accesso della colonna. Il controllo vale per la colonna del dubbio e per ogni colonna mostrata
accanto, a ogni pagina e a ogni approvazione. Chi può decidere vede solo ciò che può anche decidere.

## Stato di un dubbio

Non è conservato: si ricava dalle righe attuali, quindi non può restare indietro rispetto ai dati.

| Righe attuali | Stato |
|---|---|
| Almeno una senza risposta | Aperto |
| Tutte con risposta, collegamenti da aggiungere | Deciso |
| Tutte con risposta, nulla da aggiungere | Applicato, mostrato come `DECIDED` |
| Nessuna: dato corretto o cancellato, voce trovata dalla regola, fonte revocata | `WITHDRAWN` |

Una decisione risponde alle righe che in quel momento pongono la domanda. Righe arrivate dopo la riaprono.

## La stessa riga in un nuovo caricamento

La scelta resta se la riga è la stessa e non cambiano valore, contesto e voci proposte. La riga si riconosce dal record del
gestionale, dalla chiave dichiarata nel file oppure, senza chiave, dal suo contenuto intero. La posizione nel file non conta.
Si confronta solo il caricamento precedente di quella riga. Una riga nuova con lo stesso valore riapre la domanda.
La regola sta tutta in `CodelistPendingRepository.keepChoices`.

## Applicazione e guasti

Blocchi di 200 righe, una transazione per blocco, senza chiamate ad altri servizi. Un arresto perde solo il blocco in corso.
Una riga che non si può collegare si riprova dopo 15 minuti e non ferma le altre. Se l'autorità della fonte è sospesa il lavoro
aspetta, se la pubblicazione è revocata finisce. Ripetere un comando con la stessa chiave dà la stessa risposta.
Se la fonte è occupata da un caricamento l'approvazione risponde 503 con `Retry-After` e la pagina riprova.

`codelist_decision` conserva chi ha deciso, quando e con quale autorizzazione, e non si modifica. Salvare insieme le tabelle
`codelist_*`, le proiezioni e la chiave `codelist-identity-key`.
