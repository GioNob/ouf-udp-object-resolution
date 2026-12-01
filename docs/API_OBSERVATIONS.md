# Osservazioni delle sorgenti API (V42, `ouf.delta-position.v1`)

Task-61i. Contratto vincolante: `ouf.delta-position.v1` (revisione 2, §2, §7, §9, §10; revisione 3, §14). Le sorgenti file non cambiano: senza `apiObservation` intake, claim, materializzazione e serving restano quelli della V39.

## Intake (RC3, estensione compatibile)
- `apiObservation` è un campo tipizzato della radice di `handoff-payload-v1.json` (`additionalProperties: true` già prima: il predecessore lo ignora senza errori).
- Con `apiObservation`: `sourceRevision` obbligatorio (decimale, 1…2⁶³−1), `observedAt` obbligatorio, `operation` solo `UPSERT` o `TOMBSTONE`, `TOMBSTONE` senza `canonicalPayload`, `changeRepresentation.mode` = `FULL_SNAPSHOT`, `eventSequence` = `generation`. `PRESENCE` è un `UPSERT`; `SNAPSHOT_DELETE` e `ABSENCE` sono `TOMBSTONE`; per `ABSENCE` `observedAt` = `snapshotAt`.
- `sourceObjectId` esatto: vuoto, oltre 256 code point o con caratteri di controllo → `422 UDP_CONTRACT_INVALID`.
- Il tenant dell'installazione (`ouf.udp.lake.tenant-id`) è obbligatorio; un `tenantId` diverso nell'handoff → `UDP_API_TENANT_MISMATCH`.
- Stesso `handoffId` e stesso JSON → stessa ricevuta, come oggi.

## Regole R1–R14 (`ApiObservation.decide`, `ApiSourceObjects`)
Il worker pubblicato (`PublishedResolutionLoop`) valuta l'osservazione **prima** della risoluzione d'identità e della geometria, nella stessa transazione che scrive esito, `api_source_object`, contributi, binding e proiezioni:
1. lock consultivo per (tenant, sorgente): serializza gli esiti della sorgente, così `position` cresce nell'ordine di commit;
2. blocco `EVENT_CONFLICT` della sorgente (`api_source_block`) → quarantena `UDP_EVENT_CONFLICT`;
3. lock dello scope d'identità e del binding (`GovernedIdentityScopeLock`), poi `select … for update` dello stato per oggetto sorgente; un'epoca diversa → quarantena `UDP_SOURCE_EPOCH_CHANGED`;
4. confronto con gli esiti già registrati per la stessa chiave d'osservazione e la stessa resa (R2/R4, anche per revisioni minori) e con la stessa revisione in un'altra resa (R3);
5. decisione e applicazione.

| Regola | Esito | Effetto in UDP |
|---|---|---|
| R1 | `APPLIED` | Risoluzione d'identità ordinaria (D-059) |
| R2 | `DUPLICATE` | Nessuno |
| R3 | `DUPLICATE_REPUBLISHED` | Nessuno: lo storico non si rimappa (D-093 p.8) |
| R4 | `CONFLICT` | Prova (`conflict_with`), blocco della sorgente, quarantena |
| R5 | `SUPERSEDED` | Nessuno; resta in lineage |
| R6 | `APPLIED` | Nuova revisione sullo stesso UUID |
| R7 | `RETIRED` | Contributi della sorgente allo storico (`api_withdrawn_support`); proprietà, geometrie, archi spaziali e relazioni ricalcolati dai sostegni superstiti; senza sostegni l'oggetto è `RETIRED` |
| R8 | `REACTIVATED` | Stesso UUID, binding riattivato |
| R9 | `SEEN` | Solo l'ultima generazione vista |
| R10 | `RETIRED` | Come R7, con `retiredBy=ABSENCE` e `absenceSnapshotAt` |
| R11 | `REACTIVATED` | Presenza in uno snapshot successivo |
| R12 | `REACTIVATED` o `SUPERSEDED` | `changedAt` > `absenceSnapshotAt`, confronto stretto alla precisione della fonte |
| R13 | `DUPLICATE` | `lastRevision` avanza |
| R14 | `RETIRED` | Solo lo stato, nessun UUID; un `UPSERT` successivo segue R1 |

**Proprietà tolta dal mapping (D-093 p.7):** a ogni revisione `APPLIED` o `REACTIVATED` i contributi precedenti dello stesso oggetto sorgente passano allo storico. Una proprietà non più mappata resta corrente solo se un altro sostegno corrente la sostiene; la regola usata per ricalcolarla è quella della pubblicazione che l'aveva mappata (`api_property_profile`). L'intervallo bitemporale della proprietà si chiude.

**Serving:** un oggetto `RETIRED` da sorgenti API resta risolvibile per UUID con il suo stato, senza proprietà né geometria correnti; è fuori da ricerca, spazio e relazioni correnti. La storia mostra ogni revisione, con `status` per le revisioni API.

## Esiti per handoff (§14)
- `GET /api/internal/v1/handoffs/{handoffId}`: `outcome` solo quando definitivo.
- `GET /api/internal/v1/handoffs/outcomes?sourceId=&ingestionRunId=&after=&limit=`: pagina `ouf.udp-handoff-outcomes.v1`, `limit` 1–200, ordinata per `position`.
- Autorizzazione: `SERVICE` del tenant con `udp.candidate.write` sullo scope sorgente e run, e principal = `ouf.udp.ingestion-workload`.

## D-080 e ritorno al predecessore

V42 introduce `fence_api_dispatch`. I job API in attesa escono dalla coda legacy (`PAUSED` senza `next_integrity_check_at`). I job API in esecuzione mantengono `lease_until = infinity` per i worker legacy. Il dispatcher API usa `api_dispatch_at` in V42, `api_governed_dispatch_at` da V43 e `api_delta_dispatch_at` da V45. Gli handoff precedenti a V42 mantengono `api_semantics=false`. Gli handoff API ammessi al ritorno a V39 o V41 rimangono in attesa e V45 li adotta nel tenant dell'installazione.

V43 aggiunge le decisioni HUMAN per conflitti ed epoche. V44 aggiorna gli esiti correnti dei conflitti. V45 aggiunge le occorrenze di conflitto della revisione 4. Il percorso API usa l'intake legacy e il percorso RC3 ROW conserva la verifica della provenienza editoriale prima della RAW. Un handoff che combina le due estensioni viene rifiutato prima della scrittura RAW.

Il drill `scripts/ci/predecessor-return.sh` verifica il passaggio a V45 e il ritorno alle immagini V39 e V41 e alla fixture V44. La fixture usa il codice 73e con le migrazioni del treno fino a V44. Il drill controlla history Flyway, job pendenti e ammessi durante il ritorno, ripresa al candidato e, con V39, isolamento ROW e categorie. I test `ApiObservationRuntimeTest#d080*` usano anche il predicato di claim letterale di V39.

Il contenuto SQL del treno conserva i byte della pila approvata. Le foreign key di V42 e V43 puntano a `ouf_udp.urban_object`, che V40 di main espone come vista. PostgreSQL richiede una tabella come destinazione della foreign key. Serve autorizzare il cambio di destinazione a `ouf_udp.urban_object_record` prima di poter qualificare l'upgrade con Flyway.

Il ritiro governato degli oggetti che la fonte non invierà più dopo un cambio di mapping resta un'operazione della pubblicazione (V4).
