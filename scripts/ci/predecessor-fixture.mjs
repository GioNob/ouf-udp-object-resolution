// External CI peers only. UDP validates the bearer, grants and publication checksums itself.
import {createHash, generateKeyPairSync, randomBytes, randomUUID, sign} from 'node:crypto';
import {appendFileSync, existsSync, readFileSync, unlinkSync, writeFileSync} from 'node:fs';
import {createServer} from 'node:http';
import {join} from 'node:path';

const directory = process.env.FIXTURE_DIR;
const issuer = 'http://127.0.0.1:18083';
const tenant = 'tenant-ci';
const subject = 'ci-ingestion';
const capabilities = ['datalake.write', 'udp.candidate.write', 'urban.object.read', 'urban.object.history.read',
  'lineage.property.read', 'lineage.source.read', 'resolution.issue.read'];
const reviewer = 'ci-identity-reviewer';
const preflightCapability = 'urban.identity.preflight';
const now = Math.floor(Date.now() / 1000);
const {privateKey, publicKey} = generateKeyPairSync('rsa', {modulusLength: 2048});
const jwk = {...publicKey.export({format: 'jwk'}), kid: randomUUID(), alg: 'RS256', use: 'sig'};
const encode = value => Buffer.from(JSON.stringify(value)).toString('base64url');
const claims = {iss: issuer, aud: 'udp-ci', iat: now, exp: now + 3600, sub: subject,
  client_id: subject, tenant_id: tenant, ouf_actor_type: 'SERVICE', acr: '1', scope: capabilities.join(' ')};
function writeBearer(file, scope, actor = subject, extraClaims = {}) {
  const signed = encode({alg: 'RS256', kid: jwk.kid}) + '.' +
    encode({...claims, sub: actor, client_id: actor, scope: scope.join(' '), ...extraClaims});
  writeFileSync(join(directory, file), signed + '.' + sign('RSA-SHA256', Buffer.from(signed), privateKey).toString('base64url'), {mode: 0o600});
}
writeBearer('bearer', capabilities);
writeBearer('human-bearer', [preflightCapability], reviewer,
  {client_id: subject, ouf_actor_type: 'HUMAN', auth_time: now});
writeBearer('bearer-review', ['urban.object.read', 'resolution.issue.read']);
const publicReader = 'ci-public-lineage';
const otherSourceReader = 'ci-no-source';
const lineage = ['lineage.property.read', 'lineage.source.read'];
writeBearer('bearer-public-lineage', lineage, publicReader);
writeBearer('bearer-no-source', lineage, otherSourceReader);

const sourceType = {sourceId: 'worksites', typeCode: 'WORKSITE'};
const instant = seconds => new Date(seconds * 1000).toISOString(); // D-244: permissions never carry numbers.
function grant(capabilityId, subjectId, constraints) {
  return {grantId: 'grant:' + subjectId + ':' + capabilityId, capabilityId,
    tenantId: tenant, subjectId, validFrom: instant(now - 5), validUntil: instant(now + 3600), constraints};
}

const policy = {bundleId: 'return-fixture', version: 1, publishedAt: now,
  capabilities: capabilities.map(capabilityId => ({capabilityId, operation: 'EXECUTE', requiredScope: capabilityId, allowedActors: ['SERVICE']})),
  grants: [...capabilities.map(capabilityId => grant(capabilityId, subject, capabilityId === 'lineage.source.read'
    ? {resourceAttributes: {sourceRef: sourceType.sourceId}, allowedDataLabels: ['OPEN', 'RESTRICTED']} : undefined)),
    grant('lineage.property.read', publicReader),
    grant('lineage.source.read', publicReader, {resourceAttributes: {sourceRef: sourceType.sourceId}, allowedDataLabels: ['OPEN']}),
    grant('lineage.property.read', otherSourceReader),
    grant('lineage.source.read', otherSourceReader, {resourceAttributes: {sourceRef: 'different-source'}})]};
policy.capabilities.push({capabilityId: preflightCapability, operation: 'EXECUTE',
  requiredScope: preflightCapability, allowedActors: ['HUMAN']});
policy.grants.push(grant(preflightCapability, reviewer));
writeFileSync(join(directory, 'policy.json'), JSON.stringify(policy), {mode: 0o444});
const gatewayToken = randomBytes(32).toString('hex');
writeFileSync(join(directory, 'gateway-token'), gatewayToken, {mode: 0o444});

const binding = {semanticId: 'ci:Worksite', semanticVersion: '1', revisionId: randomUUID(), publicationSetId: randomUUID()};
const execution = {sourceSchemaRef: 'schema://ci/1', semanticPublicationSetRef: binding.publicationSetId,
  adapterProfileRef: 'adapter://ci/1', mappingRefs: ['mapping://ci/1']};
const resolution = {strategyId: 'ATTRIBUTE_EXACT', strategyVersion: '1', policyRef: 'policy://ci/identity',
  canonicalType: binding.semanticId, canonicalKeyProperty: 'code', matchProperty: 'code'};
const materialization = {policyRef: 'policy://ci/authority', checkpointInterval: 1, bitemporalProperties: [],
  properties: [{sourceField: 'name', propertyIri: 'name', datatype: 'string', accessLabel: 'OPEN', authorityOrder: [sourceType.sourceId]}]};
const bundle = {bundleId: 'ci-publication', bundleVersion: '1', semanticReferenceBindings: [binding],
  provenanceMappings: [
    {sourceField: 'fonte_struttura', type: 'SOURCE_URL', target: 'ROW', dataAccessLabel: 'RESTRICTED'},
    {sourceField: 'data_consultazione', type: 'CONSULTED_ON', target: 'ROW', dataAccessLabel: 'OPEN'}],
  semanticMapping: {sourceType, targetClasses: [{classIri: binding.semanticId}], propertyMappings: [{targetPropertyIri: 'name'}]},
  dataAccessPolicies: [{scope: 'PROPERTY', target: 'name', label: 'OPEN'}],
  extractionProfile: {runtime: {execution, udp: {resolution, materialization}}}};
function sorted(value) {
  if (Array.isArray(value)) return value.map(sorted);
  if (value && typeof value === 'object') return Object.fromEntries(Object.keys(value).sort().map(key => [key, sorted(value[key])]));
  return value;
}
const wrongTargetBundle = structuredClone(bundle);
wrongTargetBundle.bundleVersion = '2';
wrongTargetBundle.provenanceMappings[0].target = 'name';
const checksum = value => 'sha256:' + createHash('sha256').update(JSON.stringify(sorted(value))).digest('hex');
const publications = new Map();
function publish(publication) {
  publication.checksum = checksum(publication);
  const bundleRef = [publication.bundleId, publication.bundleVersion, publication.checksum].join(':');
  publications.set(bundleRef, publication);
  return {...execution, bundleRef};
}
writeFileSync(join(directory, 'contract-refs.json'), JSON.stringify(publish(bundle)));
writeFileSync(join(directory, 'wrong-target-ref'), publish(wrongTargetBundle).bundleRef);

function categoryMapping(scope) {
  const category = scope === 'legacy' ? undefined : {schemeIri: 'urn:ci:categories', conceptIri: 'urn:ci:' + scope};
  return {...bundle.semanticMapping, targetClasses: [{classIri: binding.semanticId, category}]};
}
const {checksum: _, ...basePublication} = bundle;
function publishCategory(scope, semanticMapping) {
  return publish({...basePublication, bundleId: 'ci-publication-' + scope, semanticMapping});
}
// V39's identity preflight indexes the uncategorized scope independently of the API jobs.
writeFileSync(join(directory, 'api-contract-refs.json'), JSON.stringify(publishCategory('api', categoryMapping('api'))));

if (process.env.PREDECESSOR_SCHEMA === '45') {
  const {provenanceMappings, semanticMapping: {sourceType: apiRowType}} = JSON.parse(readFileSync(
    new URL('../../src/test/resources/onboarding-v4-approved-bundle.json', import.meta.url), 'utf8'));
  const apiRowPublication = {...basePublication, bundleVersion: '3', provenanceMappings,
    semanticMapping: {...basePublication.semanticMapping, sourceType: apiRowType}};
  writeFileSync(join(directory, 'api-row-publication.json'),
    JSON.stringify({sourceType: apiRowType, contractRefs: publish(apiRowPublication)}));
}

const identity = {};
for (const scope of ['legacy', 'kiosk', 'sensor']) {
  const semanticMapping = categoryMapping(scope);
  const policyRef = 'policy://ci/governed';
  const governedIdentity = {ref: policyRef, version: '1', tenantId: tenant, canonicalClass: binding.semanticId,
    sourceId: sourceType.sourceId, maxCandidates: 10, allowAutoNew: false,
    signals: [{id: 'name', semanticRef: 'name@' + execution.semanticPublicationSetRef,
      comparator: 'TEXT_V1', excludesOnDisagreement: false, uniqueWithinScope: false,
      assertionRef: 'assertion://ci/name'}],
    sufficientRules: [{id: 'name', signalIds: ['name'], assertionRef: 'assertion://ci/rule'}]};
  const configuration = {semanticMapping, extractionProfile: {runtime: {udp: {materialization,
    resolution: {strategyId: 'GOVERNED_IDENTITY', strategyVersion: '1', policyRef, governedIdentity}}}}};
  identity[scope] = {preflight: {sourceId: sourceType.sourceId, configurationHash: checksum(configuration), configuration}};
  if (scope !== 'legacy') identity[scope].refs = publishCategory(scope, semanticMapping);
}
writeFileSync(join(directory, 'identity.json'), JSON.stringify(identity));

const tupleKeys = ['semanticId', 'revisionId', 'publicationSetId'];
const compact = {semantic_id: binding.semanticId, semantic_version: binding.semanticVersion,
  status: 'ACTIVE', artifact_type: 'CLASS', revision_id: binding.revisionId,
  publication_set_id: binding.publicationSetId, publication_checksum: bundle.checksum, content_hash: bundle.checksum};
createServer(async (request, response) => {
  const url = new URL(request.url, issuer);
  let body;
  if (url.pathname === '/.well-known/openid-configuration') {
    body = {issuer, jwks_uri: issuer + '/keys', authorization_endpoint: issuer + '/authorize', token_endpoint: issuer + '/token',
      response_types_supported: ['code'], subject_types_supported: ['public'], id_token_signing_alg_values_supported: ['RS256']};
  } else if (url.pathname === '/keys') {
    body = {keys: [jwk]};
  } else if (request.headers.authorization !== 'Bearer ' + gatewayToken) {
    response.writeHead(401).end(); return;
  } else if (url.pathname === '/api/onboarding/v1/runtime/publications/resolve' && publications.has(url.searchParams.get('bundleRef'))) {
    const outage = join(directory, 'unavailable-once');
    if (existsSync(outage)) {
      unlinkSync(outage);
      response.writeHead(429, {'Retry-After': '1'}).end();
      return;
    }
    const publication = publications.get(url.searchParams.get('bundleRef'));
    body = {tenantId: tenant, sourceId: publication.semanticMapping.sourceType.sourceId,
      checksum: publication.checksum, bundle: publication};
  } else if (request.method === 'POST' && url.pathname === '/api/semantic/v1/references:resolve-batch') {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const data = Buffer.concat(chunks);
    if (data.length > 262144) { response.writeHead(413).end(); return; }
    let references;
    try { ({references} = JSON.parse(data)); } catch { response.writeHead(400).end(); return; }
    if (!Array.isArray(references) || references.length !== 1 ||
        !tupleKeys.every(key => references[0]?.[key] === binding[key])) {
      response.writeHead(400).end(); return;
    }
    body = {contract: 'ouf.semantic.reference-batch.v1', registryVersion: 'ci-set-1',
      results: [{index: 0, ...references[0], outcome: 'RESOLVED', resolved: compact}]};
    appendFileSync(join(directory, 'reference-methods'), 'POST\n');
  } else if (request.method === 'GET' && url.pathname === '/api/semantic/v1/references:resolve' &&
      tupleKeys.every(key => url.searchParams.get(key) === binding[key])) {
    body = compact;
    appendFileSync(join(directory, 'reference-methods'), 'GET\n');
  } else {
    response.writeHead(404).end(); return;
  }
  response.writeHead(200, {'Content-Type': 'application/json'}).end(JSON.stringify(body));
}).listen(18083, '127.0.0.1');
