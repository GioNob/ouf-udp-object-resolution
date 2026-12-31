# PET related search and MCP capability manifest

Normative source: UDP PET v1.3 sections 41, 48, 98, 100 and acceptance
criteria UDP-A24, UDP-A28, UDP-A37 and UDP-A38.

## Typed related search

`POST /api/udp/v1/objects/related-search` accepts only the logical relationship
pattern required to correlate known classes:

- anchor Urban Object identifier and canonical type;
- one governed `relationIri`;
- semantic direction (`INBOUND` or `OUTBOUND`);
- one or more canonical target types;
- bounded result limit.

The request contract contains no SQL, JPQL, CTE, Cypher, SPARQL, query-language,
join-order, index-hint or physical-plan field. `RelatedSearchService` translates
the DTO into a validated `LogicalQueryPlan` and selects one of two fixed,
parameterized relationship joins backed by the existing inbound/outbound
indexes. Authorization is checked before translation; anchor tenant/type,
relationship access label, target tenant/type and the cumulative correlation
budget are enforced server-side.

## Link visibility and pagination

A missing or unreadable anchor yields the same 404. Page parameters are checked
before object lookup. A readable retirement has an empty relationship page.
For computed links, only authorized distinct edges contribute to a degree, a page or the extra row
that establishes truncation. Object relationship pages seek by relationship UUID.
Each request reads a new repeatable-read snapshot and rechecks authorization.

Typed search seeks by target type, target object UUID and relationship UUID.
A further authorized hit sets `truncated`. Both this case and a scan time stop
set `partial` and return an encrypted `nextCursor`. At a time stop only the
inspected prefix can be emitted. The final page omits the cursor.

For lot searches the cursor also binds the actor, plan, policy, visible generations,
active reference documents and computed matches. When reference onboarding is
enabled, the API returns HTTP 409 `REFERENCE_CURSOR_STALE` for a changed projection
or an old ID-only token. Restart the query from the first page.

Governed references check both endpoints and their input dependencies.
`RESTRICTED` requires restricted relationship permission even with an open mapping.
`FOLLOW_COLUMNS` can open a link when CSV link choices are enabled and both sides
pass the column and relationship checks. Existing mappings still constrain access.

Doubt pages keep their frozen positions. A missing group requires a committed
decision by the reader in that list. UDP checks the original group under current
permissions by excluding the list's own decisions during validation. An unresolved
contradiction, a changed group or lost visibility yields HTTP 409 `REFERENCE_GROUP_CHANGED`.

The CSV selector returns the count of distinct readable relationships on the
paths of the requested published mapping (ouf.published-data.v2). Both the
class summary and the traversal use that mapping. A reference rule outside
the mapping does not extend its paths. Object pages and typed related search
combine stored and calculated evidence before evaluating cardinality.

## Module configuration

The reference worker requires both `ouf.udp.deferred-visibility.enabled`
and `ouf.udp.references.enabled`, and the two Flyway locations. The startup
log reports disabled operation and the separate CSV paths switch
(`ouf.udp.links-choice`). Counts report received, active, preparing and blocked
rules. The configuration value `ouf.udp.references.configuration` is a JSON
owner export. List aliases bind to the local tenant and the same four inputs
as LotIntake.Scope.partition. For example, a synthetic export follows.

```json
{
  "tenant": "fixture",
  "lists": [
    {"ente":"fixture","elenco":"a","sourceId":"s1","typeCode":"A","partitionKey":"p"},
    {"ente":"fixture","elenco":"b","sourceId":"s2","typeCode":"B","partitionKey":"p"}
  ],
  "events": [
    {"e":"tipo","ente":"fixture","elenco":"b","tipo":"B","versione":1,"decisionRef":"fixture-type",
     "chiavi":{"id":{"campi":["k"],"confronto":"identico"}}},
    {"e":"regola","id":"r","versione":1,"decisionRef":"fixture-rule","attiva":true,
     "provenienza":"ouf","da":{"ente":"fixture","elenco":"a"},"colonne":["x"],
     "a":{"ente":"fixture","elenco":"b","tipo":"B","chiave":"id"},
     "relazione":"p","inversa":"q","verso":"diretto"}
  ]
}
```

A replacement keeps the rule ID and increases the version. Withdrawal uses
an explicit inactive revision. Omission preserves installed history.
A decidi event supplies regola, numero, actor, decisionRef, testo, chi and
scelta. Each endpoint is [tenant, list alias, public UUID]. Null scelta
withdraws the citation. The approval must already exist in governance_audit
under that decisionRef, tenant and HUMAN actor, with action LOT_REFERENCE_DECISION,
outcome APPROVED, capability `reference.doubt.decide` (or `authority.override`
for historical evidence) and evidence equal to the UDP
canonical hash of [tenant, rule ID, origin partition, origin UUID, original
tuple, number, target partition, target UUID]. Both target fields are null
for a withdrawal. The configuration itself cannot issue an approval.

The HUMAN doubt route requires `reference.doubt.read` and `reference.doubt.decide`
on the originating source in the person's tenant, in addition to object and
relationship visibility. An override cannot replace either permission. UDP
revalidates the frozen group, options and grants before committing. A retry
with the same actor, tenant, command key and body rechecks authorization
and returns the original receipt even after the list expires.

`REVIEW_RULE` deactivates the entire rule. It additionally requires
`ouf.onboarding.configuration.write` on the same binding as a withdrawal.
The command records the doubt authorization. A separate
`LOT_REFERENCE_REVIEW_RULE` audit records the configuration authorization
under the receipt's decision reference, with the original event ID as its
correlation ID. This audit cannot approve a citation.

## Discovery and installation of CSV reference keys

See [Reference keys and installation](REFERENCE_KEYS.md) for the private preview,
identity evidence, indexing checkpoints and recovery introduced with V99.

## Owner authorization descriptor

[`catalogue/udp-related-search-capabilities.json`](../catalogue/udp-related-search-capabilities.json)
defines the two revisions approved by UDP for `urban.object.related_search`
under D-113. Revision 1 reproduces the historical IAM registration. Revision 2
adds `HUMAN` to `SERVICE` and `AI_AGENT`, with the same `udp` owner, `SEARCH`
operation and scope `urban.object.related_search`.

A mediated HUMAN request needs a valid route- and body-bound gateway receipt
and an applicable grant in the active policy. UDP then checks object read
permission on the anchor and both endpoints, and evaluates the relationship
grant and data access label within the same policy snapshot. The same typed
plan, tenant boundary and correlation budget apply. Authorization and
Onboarding manage registration and THS publication of the active revision
and grants in the subsequent D-113 steps.

## Capability manifest publication gate

`mcp-capability-manifest-v1.json` is the canonical description overlay for all
MCP-eligible capabilities published by `openapi-serving.yaml`. Every row contains
the seven mandatory MCP-MANIFEST-01 fields:

- `purpose`
- `useWhen`
- `doNotUseWhen`
- `preferredAlternatives`
- `operationalLimits`
- `resultSemantics`
- `securityNotes`

`verify-mcp-capability-manifest.py` fails CI when an eligible OpenAPI capability
has no manifest row, a manifest row is unpublished, a mandatory field is empty,
or the `urban.graph.traverse` description does not prohibit cross-domain use and
name both specialist alternatives. Guidance never replaces the authoritative
Router; mismatch remediation and retry-loop enforcement remain separate PET
increments.
