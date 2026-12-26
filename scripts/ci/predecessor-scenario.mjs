import assert from 'node:assert/strict';
import {createHash, randomUUID} from 'node:crypto';
import {readFileSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {setTimeout as delay} from 'node:timers/promises';

const [phase, objectId, conflictId] = process.argv.slice(2);
const directory = process.env.FIXTURE_DIR;
const predecessorSchema = process.env.PREDECESSOR_SCHEMA;
const legacyBridge = predecessorSchema === '39';
const apiRowReturn = predecessorSchema === '45';
const bearer = readFileSync(join(directory, 'bearer'), 'utf8');
const human = readFileSync(join(directory, 'human-bearer'), 'utf8');
const refs = JSON.parse(readFileSync(join(directory, 'contract-refs.json')));
const apiRefs = legacyBridge ? JSON.parse(readFileSync(join(directory, 'api-contract-refs.json'))) : refs;
const apiOptions = {observation: true, contractRefs: apiRefs};
const identity = JSON.parse(readFileSync(join(directory, 'identity.json')));
const template = JSON.parse(readFileSync('src/test/resources/pairwise/ingestion-to-udp-relationship-handoff.json'));
const lake = '/api/internal/v1/lake/objects';
const handoffs = '/api/internal/v1/handoffs';
const rowHandoffs = '/rc3/row/v1/handoff';
const file = join(directory, 'receipts.json');
const state = phase === 'seed' ? {} : JSON.parse(readFileSync(file));
async function request(path, data, token = bearer) {
  const headers = {'Content-Type': 'application/json'};
  if (token) headers.Authorization = 'Bearer ' + token;
  return fetch('http://127.0.0.1:18080' + path, {
    method: data ? 'POST' : 'GET', redirect: 'error', signal: AbortSignal.timeout(10000), headers,
    body: typeof data === 'string' ? data : data ? JSON.stringify(data) : undefined});
}
async function api(path, data, {token = bearer, status = data ? 201 : 200} = {}) {
  const response = await request(path, data, token);
  assert.equal(response.status, status, phase + ' ' + path + ' HTTP ' + response.status);
  return response.json();
}
async function checkProcessed(entry) {
  const row = await api(handoffs + '/' + entry.payload.handoffId);
  assert.equal(row.content_hash, entry.payload.contentHash);
  assert.equal(row.receipt_ref, entry.receipt.receiptRef);
  assert.ok(row.raw_lake_object_id);
  assert.ok(!row.failure_code, 'Materialization failure: ' + row.failure_code);
  return row.state === 'PROCESSED';
}
async function checkQuarantined(id, reason) {
  const row = await api(handoffs + '/' + id);
  assert.equal(row.state, 'QUARANTINED');
  assert.equal(row.failure_code, reason);
}
async function retryHandoff(entry) {
  const expected = {...entry.receipt, duplicate: true};
  // Both callers replay the same durable request, including its idempotency fields.
  const route = entry.payload.propertyProvenance && !entry.payload.apiObservation ? rowHandoffs : handoffs;
  const [one, two] = await Promise.all([api(route, entry.payload), api(route, entry.payload)]);
  assert.deepEqual(one, expected);
  assert.deepEqual(two, expected);
}
async function retry(entry) {
  await retryHandoff(entry);
  assert.deepEqual(await api(lake, entry.upload), entry.raw);
}
const rowEvidence = {
  sourceUrl: {value: 'https://example.org/catalogo/scheda', sourceField: 'fonte_struttura'},
  consultedOn: {value: '2026-11-26', sourceField: 'data_consultazione'}};
async function submit(id, value, code, sourceObjectId, {
  editorialEvidence, contractRefs = refs, observation = false, sourceType = template.sourceIdentity
} = {}) {
  const runId = randomUUID();
  const content = Buffer.from(`code,name\n${code},${value}\n`);
  const contentHash = 'sha256:' + createHash('sha256').update(content).digest('hex');
  const {sourceId, typeCode} = sourceType;
  const upload = {runId, sourceId, typeCode,
    sourceObjectId, zone: 'RAW', contentBase64: content.toString('base64'), contentHash, idempotencyKey: runId};
  const [raw, replay] = await Promise.all([api(lake, upload), api(lake, upload)]);
  assert.equal(raw.contentHash, contentHash);
  assert.equal(raw.durable, true);
  assert.match(raw.objectRef, /^lake:\/\/[0-9a-f-]{36}$/);
  assert.deepEqual(replay, raw);

  const timestamp = new Date().toISOString();
  const payload = {...template, handoffId: id, ingestionRunId: runId, ingestionId: 'ingestion-' + id,
    sourceIdentity: {sourceId, typeCode, sourceObjectId, observedAt: timestamp},
    canonicalPayload: {code, name: value}, rawObjectRef: raw.objectRef, contractRefs,
    lineageId: 'lineage-' + id, contentHash, acquiredAt: timestamp, correlationId: runId,
    changeRepresentation: {mode: 'FULL_SNAPSHOT', canonicalContentHash: contentHash}};
  if (editorialEvidence) {
    payload.publicationRef = contractRefs.bundleRef;
    payload.propertyProvenance = {version: 1, row: editorialEvidence};
  }
  if (observation) {
    payload.sourceIdentity.sourceRevision = '1';
    payload.apiObservation = {schema: 'ouf.api-observation.v1', kind: 'EVENT', epoch: 'one',
      renderedSchemaVersion: '1', itemSha256: contentHash.slice(7), generation: null, snapshotAt: null};
  }
  const receipt = await api(editorialEvidence && !observation ? rowHandoffs : handoffs, payload);
  assert.deepEqual(receipt, {durable: true, duplicate: false, receiptRef: 'udp://handoffs/' + id});
  return {upload, raw, payload, receipt};
}
async function waitProcessed(entry) {
  for (let attempt = 0; attempt < 90; attempt++) {
    if (await checkProcessed(entry)) return entry;
    await delay(500);
  }
  throw Error('Timed out waiting for materialization of ' + entry.payload.handoffId);
}
async function materialize(id, value, code = 'ci-row', sourceObjectId = code, options) {
  return waitProcessed(await submit(id, value, code, sourceObjectId, options));
}

const redactionMarker = 'ci-editorial-rejection-marker';
const encodedMarker = Array.from(redactionMarker, char => '%' + char.charCodeAt(0).toString(16)).join('');
function rowProbe(id) {
  const payload = structuredClone(state.restored.payload);
  payload.handoffId = id;
  payload.lineageId = 'lineage-' + id;
  return payload;
}
async function reject(name, path, body, status, code, token = bearer) {
  const response = await request(path, body, token);
  assert.equal(response.status, status, name + ' HTTP status');
  const text = await response.text();
  assert.ok(!text.includes(redactionMarker) && !text.includes(encodedMarker), name + ' leaked evidence');
  if (code) assert.equal(JSON.parse(text).code, code, name + ' error code');
  return response.headers;
}
async function rejectInvalidRows() {
  const invalid = 'UDP_PROPERTY_PROVENANCE_INVALID';
  const unverified = 'UDP_PROPERTY_PROVENANCE_UNVERIFIED';
  const wrongTargetRef = readFileSync(join(directory, 'wrong-target-ref'), 'utf8');
  const variants = [
    ['version', p => {p.propertyProvenance.version = 2;}, invalid],
    ['missing-row', p => {delete p.propertyProvenance.row;}, invalid],
    ['missing-block', p => {delete p.propertyProvenance;}, invalid],
    ['by-property', p => {p.propertyProvenance.byProperty = {'urn:ci:name': p.propertyProvenance.row};}, invalid],
    ['unknown-key', p => {p.propertyProvenance.row[redactionMarker] = {};}, invalid],
    ['invalid-date', p => {p.propertyProvenance.row.consultedOn.value = '2026-02-29';}, invalid],
    ['malformed-url', p => {p.propertyProvenance.row.sourceUrl.value = 'https://[' + redactionMarker;}, invalid],
    ['userinfo', p => {p.propertyProvenance.row.sourceUrl.value = 'https://' + redactionMarker + '@example.org/';}, invalid],
    ['query', p => {p.propertyProvenance.row.sourceUrl.value = 'https://example.org/?authorization_code=' + redactionMarker;}, invalid],
    ['encoded-query', p => {p.propertyProvenance.row.sourceUrl.value = 'https://example.org/?authorization%255Fcode=' + encodedMarker;}, invalid],
    ['oauth-code', p => {p.propertyProvenance.row.sourceUrl.value = 'https://example.org/?code=' + redactionMarker;}, invalid],
    ['encoded-oauth-code', p => {p.propertyProvenance.row.sourceUrl.value = 'https://example.org/#%2563ode%3D' + encodedMarker;}, invalid],
    ['fragment', p => {p.propertyProvenance.row.sourceUrl.value = 'https://example.org/#access_token=' + redactionMarker;}, invalid],
    ['encoded-fragment', p => {p.propertyProvenance.row.sourceUrl.value = 'https://example.org/#access%5Ftoken%3D' + encodedMarker;}, invalid],
    ['unknown-reference', p => {p.publicationRef = p.contractRefs.bundleRef = 'bundle://ci/unknown';}, 'UDP_PUBLICATION_REFERENCE_NOT_FOUND'],
    ['mismatched-reference', p => {p.publicationRef = 'bundle://ci/other';}, unverified],
    ['mismatched-column', p => {p.propertyProvenance.row.sourceUrl.sourceField = 'data_consultazione';}, unverified],
    ['mismatched-target', p => {p.publicationRef = p.contractRefs.bundleRef = wrongTargetRef;}, unverified],
  ];
  for (const [name, mutate, code] of variants) {
    const payload = rowProbe('rejected-' + name);
    payload.propertyProvenance.row.sourceUrl.value = 'https://example.org/' + redactionMarker;
    mutate(payload);
    await reject(name, rowHandoffs, payload, 422, code);
  }
  const duplicate = rowProbe('rejected-duplicate');
  duplicate.propertyProvenance.row.sourceUrl.value = 'https://example.org/' + redactionMarker;
  const body = JSON.stringify(duplicate).replace('"sourceUrl":{"value":', '"sourceUrl":{"value":"duplicate","value":');
  await reject('duplicate', rowHandoffs, body, 400, 'UDP_HANDOFF_JSON_INVALID');
  await reject('row-on-legacy', handoffs, rowProbe('rejected-legacy-route'), 422, 'UDP_PROPERTY_PROVENANCE_ROUTE_REQUIRED');
  await reject('unauthenticated-row', rowHandoffs, rowProbe('rejected-without-auth'), 401, undefined, '');
  writeFileSync(join(directory, 'unavailable-once'), '');
  const headers = await reject('publication-temporarily-unavailable', rowHandoffs, rowProbe('deferred-publication'),
    503, 'UDP_PUBLICATION_UNAVAILABLE');
  assert.ok(Number(headers.get('retry-after')) > 0, 'Missing publication Retry-After');
}
const preflightPath = '/api/udp/v1/governance/identity/preflight';
async function preflight(scope, indexedObjects) {
  const result = await api(preflightPath, identity[scope].preflight, {token: human, status: 200});
  assert.equal(result.valid, true);
  assert.equal(result.indexedObjects, indexedObjects);
  assert.match(result.coverageRef, /^coverage:\/\/[0-9a-f-]{36}$/);
  if (scope !== 'legacy') assert.equal(result.categoryIri, 'urn:ci:' + scope);
  return result;
}
const categories = ['kiosk', 'sensor'];
function materializeCategory(scope, id) {
  return materialize(id, id, 'ci-category-shared', id, {contractRefs: identity[scope].refs});
}
switch (phase) {
  case 'seed':
    state.seed = await materialize('return-seed', 'A', 'ci-row', 'ci-row', {observation: legacyBridge});
    assert.equal((await api(handoffs + '/return-seed')).outcome, undefined);
    if (legacyBridge) state.seedProof = await preflight('legacy', 1);
    break;
  case 'candidate':
    assert.equal(await checkProcessed(state.seed), true);
    state.changed = await materialize('return-change', 'B');
    state.restored = await materialize('return-restore', 'A', 'ci-row', 'ci-row', {editorialEvidence: legacyBridge ? rowEvidence : undefined});
    assert.equal(state.restored.raw.contentHash, state.seed.raw.contentHash);
    assert.notEqual(state.restored.raw.objectRef, state.seed.raw.objectRef);
    await materialize('return-reused-key', 'original', 'ci-reused');
    await retry(state.changed);
    if (legacyBridge) {
      state.categoryProofs = {};
      for (const scope of categories) {
        await materializeCategory(scope, 'candidate-' + scope);
        state.categoryProofs[scope] = await preflight(scope, 1);
      }
    }
    state.api = await materialize('candidate-api', 'first', 'api-row', 'api-row', apiOptions);
    assert.equal((await api(handoffs + '/candidate-api')).outcome, 'APPLIED');
    break;
  case 'reject-row':
    await rejectInvalidRows();
    break;
  case 'queue-row':
    state.pending = await submit('return-pending-row', 'pending', 'ci-pending', 'ci-pending', {editorialEvidence: rowEvidence});
    assert.equal(await checkProcessed(state.pending), false);
    break;
  case 'return-row-unavailable': {
    await reject('valid-on-predecessor', rowHandoffs, rowProbe('return-new-row'), 404);
    const invalid = rowProbe('return-new-invalid-row');
    invalid.propertyProvenance.row.sourceUrl.value = 'https://example.org/?authorization_code=' + redactionMarker;
    await reject('invalid-on-predecessor', rowHandoffs, invalid, 404);
    await reject('replay-on-predecessor', rowHandoffs, state.pending.payload, 404);
    break;
  }
  case 'pending':
    const pendingOptions = apiRowReturn ? {
      observation: true,
      ...JSON.parse(readFileSync(join(directory, 'api-row-publication.json'))),
      editorialEvidence: {sourceUrl: {value: 'https://example.org/catalogo/scheda', sourceField: 'cap'}}
    } : apiOptions;
    state.pendingApi = await submit('pending-api', 'second', 'pending-row', 'pending-row', pendingOptions);
    if (predecessorSchema === '44') {
      await submit('return-epoch-quarantine', 'next', 'api-row', 'api-row', {observation: true});
      await submit('return-conflict-quarantine', 'discordant', 'api-row', 'api-row', {observation: true});
    }
    break;
  case 'admit':
    state.admitted = await submit('return-api', 'third', 'return-row', 'return-row', apiOptions);
    if (apiRowReturn || ['46', '47'].includes(predecessorSchema)) {
      await waitProcessed(state.admitted);
      assert.equal((await api(handoffs + '/' + state.admitted.payload.handoffId)).outcome, 'APPLIED');
    } else {
      assert.equal(await checkProcessed(state.admitted), false);
    }
    break;
  case 'resume-api':
    for (const entry of [state.pendingApi, state.admitted]) {
      await waitProcessed(entry);
      assert.equal((await api(handoffs + '/' + entry.payload.handoffId)).outcome, 'APPLIED');
      await retry(entry);
    }
    break;
  case 'return': {
    if (predecessorSchema === '44') {
      await checkQuarantined('return-epoch-quarantine', 'UDP_SOURCE_EPOCH_CHANGED');
      await checkQuarantined('return-conflict-quarantine', 'UDP_EVENT_CONFLICT');
    }
    assert.equal(await checkProcessed(state.changed), true);
    assert.equal(await checkProcessed(state.restored), true);
    await retry(state.api);
    if (apiRowReturn) {
      await reject('api-row-on-train', handoffs, state.pendingApi.payload, 422, 'UDP_PROPERTY_PROVENANCE_ROUTE_REQUIRED');
    } else {
      await retry(state.pendingApi);
    }
    assert.equal(await checkProcessed(state.pendingApi), false);
    if (legacyBridge) {
      const token = readFileSync(join(directory, 'bearer-review'), 'utf8');
      const review = await api('/api/udp/v1/governance/properties/conflicts/' + conflictId, undefined, {token});
      assert.equal(review.candidates.length, 1);
      assert.equal(review.candidates[0].provenance.handoffRef, 'handoff://return-restore');
      assert.ok(!JSON.stringify(review).includes(rowEvidence.sourceUrl.value));
      assert.ok(!JSON.stringify(review).includes(rowEvidence.consultedOn.value));
    }
    const path = '/api/udp/v1/objects/' + objectId;
    const current = await api(path);
    assert.equal(current.properties.name, 'A');
    const history = (await api(path + '/history')).items;
    assert.deepEqual(history.map(row => [row.revision_no, row.properties.name]), [[3,'A'],[2,'B'],[1,'A']]);
    assert.equal(new Set(history.map(row => row.revision_id)).size, 3);
    assert.equal(history[0].revision_id, current.revisionId);
    // Replay the original legacy A handoff before checking the restored A RAW copy.
    await retryHandoff(state.seed);
    // The RAW upload remains a legacy operation, including the verified copy selected by the candidate.
    assert.deepEqual(await api(lake, state.restored.upload), state.restored.raw);
    await retry(state.changed);
    const fresh = await materialize('after-return', 'C');
    await retry(fresh);
    assert.equal((await api(path)).properties.name, 'C');
    // A new source binding forces a scoped lookup among the two equal canonical keys.
    await materialize('after-return-key', 'updated', 'ci-reused', 'ci-new-binding');
    if (legacyBridge) {
      state.legacyProof = await preflight('legacy', 2);
      assert.notEqual(state.legacyProof.coverageRef, state.seedProof.coverageRef);
      assert.equal(await checkProcessed(state.pending), false);
    }
    break;
  }
  case 'resume-row':
    await Promise.all([retry(state.pending), waitProcessed(state.pending)]);
    await retry(state.restored);
    break;
  case 'row-lineage': {
    const path = '/api/udp/v1/objects/' + objectId + '/properties/name/lineage';
    const expected = Object.fromEntries(Object.entries(rowEvidence)
      .map(([key, evidence]) => [key, {...evidence, scope: 'ROW'}]));
    for (const [file, visible] of [
      ['bearer', expected],
      ['bearer-public-lineage', {consultedOn: expected.consultedOn}],
      ['bearer-no-source', undefined],
    ]) {
      const token = readFileSync(join(directory, file), 'utf8');
      const items = await api(path, undefined, {token});
      assert.equal(items.length, 1);
      assert.equal(items[0].handoffRef, 'handoff://return-pending-row');
      assert.deepEqual(items[0].propertyProvenance, visible);
    }
    break;
  }
  case 'resume-legacy': {
    // The resumed ROW adds ci-pending to the uncategorized Worksite scope.
    const retiredProof = await api(preflightPath + '?id=' + state.legacyProof.attestationId, undefined, {token: human});
    assert.deepEqual(retiredProof, {...state.legacyProof, valid: false});
    state.resumedLegacyProof = await preflight('legacy', 3);
    assert.notEqual(state.resumedLegacyProof.coverageRef, state.legacyProof.coverageRef);
    break;
  }
  case 'return-retry': {
    assert.deepEqual(await preflight('legacy', 2), state.legacyProof);
    break;
  }
  case 'return-bound': {
    const fresh = await materialize('after-return-bound', 'updated in V39', 'ci-category-shared',
      'candidate-kiosk', {contractRefs: identity.kiosk.refs});
    await retry(fresh);
    assert.deepEqual(await preflight('legacy', 2), state.legacyProof);
    break;
  }
  case 'resume-category': {
    assert.deepEqual(await preflight('legacy', 3), state.resumedLegacyProof);
    assert.notEqual((await preflight('kiosk', 1)).coverageRef, state.categoryProofs.kiosk.coverageRef);
    assert.deepEqual(await preflight('sensor', 1), state.categoryProofs.sensor);
    for (const scope of categories) await materializeCategory(scope, 'resumed-' + scope);
    break;
  }
  default: throw Error('Unknown rollback phase');
}
writeFileSync(file, JSON.stringify(state));
console.log('Passed rollback phase ' + phase);
