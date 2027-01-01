# Originale di acquisizione (D-197)

UDP conserva l'originale una volta sola, completo e `RESTRICTED`: il file, oppure ogni pagina ricevuta da un'interfaccia.
La rotta è `ORIGINAL` di [ouf.lot-bulk.v1](../contracts/ouf.lot-bulk.v1/README.md). È spenta per difetto.

## Stati

| Da | Evento | A |
|---|---|---|
| – | richiesta con permesso valido, esecuzione aperta | `RECEIVING` |
| `RECEIVING` | stessa richiesta dopo un arresto | `RECEIVING`, stessa copia: se i byte ci sono già, non si riscrivono |
| `RECEIVING` | byte provati dal deposito e permesso ancora valido | `STORED`, l'unico stato con una ricevuta |
| `RECEIVING` | contenuto diverso, oppure nessuna ripresa entro il tempo fissato | `ABANDONED` |
| `STORED` | byte perduti prima che un lotto li usi, e nuova richiesta | `ABANDONED`, poi una nuova copia |
| `ABANDONED` | byte tolti dal deposito | `CLEANED` |

- Un contenuto diverso è un conflitto solo se il primo ha una ricevuta. Una pagina riletta dopo un arresto può cambiare.
- Dopo l'esito si completano solo le parti già registrate. Una parte nuova riceve `UDP_ORIGINAL_CLOSED`.
- Gli stessi byte ricevuti da due esecuzioni della stessa fonte occupano un solo oggetto, con la scadenza più lontana.
- Il lotto prende un riferimento per parte, una volta, con l'annuncio. Gli elementi non toccano il contatore.
- Chi legge il RAW di un elemento non riceve mai l'originale: nel modo massivo il contenuto è il record della riga.

## Come Onboarding sa che l'originale è al sicuro

`POST /api/internal/v1/lake/original-custody`, solo per il workload di Onboarding, permesso `ouf.udp.original-custody.read`.
La rotta esiste solo con entrambi gli interruttori della consegna massiva. Non fa parte di `ouf.lot-bulk.v1`.

Il permesso è ordinario e lo approva una persona. Non fa parte della regola chiusa `csv-execution-v2`: la domanda arriva
anche per pratiche finite da tempo, e un membro in più fermerebbe tutti i caricamenti fino a una nuova approvazione.

```json
{ "contract": "ouf.original-custody.v1", "sourceId": "…", "ingestionRunId": "…" }
```
```json
{ "contract": "ouf.original-custody.v1", "sourceId": "…", "ingestionRunId": "…", "state": "SAFE",
  "originals": [ { "part": 1, "contentHash": "sha256:…", "bytes": 9134211 } ] }
```

- `SAFE`: ogni parte è `STORED`, è usata dal suo lotto e il deposito ne ha confermato **durante la risposta** presenza,
  dimensione e impronta (quella calcolata alla scrittura; se il deposito non la conserva, i byte si rileggono).
  Il riferimento del lotto impedisce la cancellazione.
- `PENDING`: ogni altro caso, anche un'esecuzione sconosciuta. Un deposito irraggiungibile o una politica assente danno 503.
- Onboarding cancella la propria copia solo con `SAFE`, una sola parte, e `contentHash` e `bytes` uguali a quelli del file
  che ha approvato. In ogni altro caso conserva la copia e richiede più tardi. La risposta non si conserva.
