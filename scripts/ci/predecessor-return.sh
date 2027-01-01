#!/usr/bin/env bash
set -euo pipefail
: "${PREDECESSOR:?}" "${PREDECESSOR_SCHEMA:?}"
CANDIDATE_SCHEMA="$(find src/main/resources/db/{migration,lot} -maxdepth 1 -type f -name 'V*__*.sql' -printf '%f\n' | sed -E 's/^V([0-9]+)__.*/\1/' | sort -n | tail -1)"
[[ "$PREDECESSOR" =~ ^[0-9a-f]{40}$ ]]
candidate=$(git rev-parse HEAD)
git merge-base --is-ancestor "$PREDECESSOR" "$candidate"
[[ "$candidate" != "$PREDECESSOR" ]]
python3 scripts/ci/verify-live-migration-compatibility.py

evidence=target/predecessor-return
mkdir -p "$evidence"
legacy_bridge=false
[[ "$PREDECESSOR_SCHEMA" != 39 ]] || legacy_bridge=true

build() (
  local sha=$1
  local context
  context=$(mktemp -d)
  trap 'rm -rf -- "$context"' EXIT
  git -c core.autocrlf=false -c core.eol=lf archive "$sha" | tar -xf - -C "$context"
  local labels=(--label "org.opencontainers.image.revision=$sha")
  if [[ "$sha" == "$PREDECESSOR" && "$PREDECESSOR_SCHEMA" == 44 ]]; then
    # The 73e archive has the original colliding V40-V42 names. For the API
    # predecessor fixture use its binary sources with the train catalog through V44.
    local migrations=src/main/resources/db/migration
    rm -f -- "$context/$migrations"/V*__*.sql
    for sql_file in "$migrations"/V*__*.sql; do
      local version=${sql_file##*/V}
      if (( ${version%%__*} <= PREDECESSOR_SCHEMA )); then
        cp -- "$sql_file" "$context/$migrations/"
      fi
    done
    (cd "$context/$migrations" && sha256sum V*__*.sql) > "$evidence/flyway-v44-fixture.sha256"
    labels+=(--label org.ouf.ci.fixture.schema=44)
  fi
  bash scripts/ci/build-module-image.sh "$context" \
    "${labels[@]}" -t "udp-return:$sha"
)

# Keep PRs and branch builds offline for predecessor selection.
# V44 always needs the synthetic migration catalog above.
if [[ "$PREDECESSOR_SCHEMA" == 44 || ( ${GITHUB_EVENT_NAME:-} != workflow_dispatch &&
      ( ${GITHUB_EVENT_NAME:-} != push || ${GITHUB_REF:-} != refs/heads/main ) ) ]]; then
  build "$PREDECESSOR"
elif python3 scripts/ci/predecessor.py restore "$PREDECESSOR"; then
  echo "Verified predecessor ZIP for $PREDECESSOR"
else
  status=$?
  [[ $status == 10 ]] || exit "$status"
  case "$PREDECESSOR" in
    256a0ef3e108cf95210d123eb2db248887e4e18f|482eff9c6e2b228b449e275794c369bdff95c735|d3fc066eb18f4c0ee86d7b67e0c9bdf1dfc6ba09|7c5832c0ce596f8bbecbc02138d123a365c3f16c)
      echo "Legacy source fixture only: $PREDECESSOR" | tee "$evidence/source-fixture.txt"
      build "$PREDECESSOR" ;;
    *) echo "Missing exact predecessor $PREDECESSOR" >&2; exit 1 ;;
  esac
fi
unset GH_TOKEN
build "$candidate"
for sha in "$PREDECESSOR" "$candidate"; do
  test "$(docker image inspect "udp-return:$sha" --format '{{index .Config.Labels "org.opencontainers.image.revision"}}')" = "$sha"
  docker image inspect "udp-return:$sha" --format '{{.Id}} {{index .Config.Labels "org.opencontainers.image.revision"}}' >> "$evidence/images.txt"
done
minio_image=$(bash scripts/ci/build-pinned-minio-image.sh)

export FIXTURE_DIR
FIXTURE_DIR=$(mktemp -d)
cleanup(){
  docker rm -fv udp-return-app udp-return-pg udp-return-s3 >/dev/null 2>&1 || true
  if [[ -n "${fixture_pid:-}" ]]; then kill "$fixture_pid" 2>/dev/null || true; fi
  rm -rf -- "$FIXTURE_DIR"
}
trap cleanup EXIT
export POSTGRES_PASSWORD AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_DEFAULT_REGION=us-east-1
POSTGRES_PASSWORD=$(openssl rand -hex 24)
AWS_ACCESS_KEY_ID=$(openssl rand -hex 12)
AWS_SECRET_ACCESS_KEY=$(openssl rand -hex 32)
docker run -d --name udp-return-pg -p 127.0.0.1:15432:5432 -e POSTGRES_PASSWORD \
  postgis/postgis:17-3.5-alpine >/dev/null
docker run -d --name udp-return-s3 -p 127.0.0.1:19000:9000 -v /data -e MINIO_ROOT_USER="$AWS_ACCESS_KEY_ID" \
  -e MINIO_ROOT_PASSWORD="$AWS_SECRET_ACCESS_KEY" "$minio_image" server /data >/dev/null

sql(){
  docker exec -e PGOPTIONS='-c default_transaction_read_only=on' udp-return-pg \
    psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres -Atc "$1"
}
for attempt in {1..60}; do
  docker exec udp-return-pg pg_isready -h 127.0.0.1 -U postgres >/dev/null && break
  sleep 1
done
test "$(sql "select current_setting('server_version_num')::int / 10000")" = 17
test "$(sql "select to_regnamespace('ouf_udp') is null")" = t
curl -fsS --retry 30 --retry-connrefused --retry-delay 1 http://127.0.0.1:19000/minio/health/live >/dev/null
aws --endpoint-url http://127.0.0.1:19000 s3api create-bucket --bucket udp-return-fixture >/dev/null
node scripts/ci/predecessor-fixture.mjs &
fixture_pid=$!
curl -fsS --retry 15 --retry-connrefused --retry-delay 1 http://127.0.0.1:18083/.well-known/openid-configuration >/dev/null

start(){
  local sha=$1 version=$2 maintenance_delay=${3:-3600000} execution_delay=${4:-1000}
  docker run -d --name udp-return-app --network host \
    -e PORT=18080 -e SERVER_ADDRESS=127.0.0.1 \
    -e OUF_UDP_DB_URL=jdbc:postgresql://127.0.0.1:15432/postgres \
    -e OUF_UDP_DB_USER=postgres -e OUF_UDP_DB_PASSWORD="$POSTGRES_PASSWORD" \
    -e SPRING_FLYWAY_ENABLED=true -e SPRING_FLYWAY_VALIDATE_ON_MIGRATE=true \
    -e OUF_UDP_S3_BUCKET=udp-return-fixture -e OUF_UDP_S3_ENDPOINT=http://127.0.0.1:19000 \
    -e OUF_UDP_S3_PATH_STYLE=true -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
    -e OUF_UDP_LAKE_REQUIRED=true -e OUF_UDP_RAW_RETENTION_DAYS=1 \
    -e OUF_UDP_RAW_RETENTION_CLASS=AUDIT -e OUF_UDP_RAW_ACCESS_LABEL=OPEN -e OUF_UDP_TENANT_ID=tenant-ci \
    -e OUF_UDP_LAKE_MAINTENANCE_INITIAL_DELAY_MS="$maintenance_delay" \
    -e OUF_UDP_IAM_ENABLED=true -e OUF_UDP_IAM_ISSUER=http://127.0.0.1:18083 -e OUF_UDP_IAM_AUDIENCE=udp-ci \
    -e OUF_AUTHORIZATION_BUNDLE_FILE=/tmp/policy.json -e OUF_AUTHORIZATION_BUNDLE_ID=return-fixture \
    -e OUF_AUTHORIZATION_BUNDLE_VERSION=1 -e OUF_AUTHORIZATION_BUNDLE_SHA256="$(sha256sum "$FIXTURE_DIR/policy.json" | cut -d' ' -f1)" \
    -v "$FIXTURE_DIR/policy.json:/tmp/policy.json:ro" -v "$FIXTURE_DIR/gateway-token:/tmp/gateway-token:ro" \
    -e OUF_UDP_PROPERTY_PROVENANCE_ENABLED=true \
    -e OUF_UDP_EXECUTION_ENABLED=true -e OUF_UDP_EXECUTION_GATEWAY_URL=http://127.0.0.1:18083 \
    -e OUF_UDP_EXECUTION_INITIAL_DELAY_MS="$execution_delay" -e OUF_UDP_INGESTION_WORKLOAD=ci-ingestion \
    -e OUF_UDP_EXECUTION_TOKEN_FILE=/tmp/gateway-token "udp-return:$sha" \
    '--spring.flyway.ignore-migration-patterns=*:future' "--ouf.udp.execution.initial-delay-ms=$execution_delay" >/dev/null
  for attempt in {1..120}; do
    if curl -fsS http://127.0.0.1:18080/actuator/health/readiness 2>/dev/null | jq -e '.status=="UP"' >/dev/null; then
      test "$(sql "select version from ouf_udp.flyway_schema_history where version is not null and success order by installed_rank desc limit 1")" = "$version"
      return
    fi
    test "$(docker inspect -f '{{.State.Running}}' udp-return-app)" = true || break
    sleep 1
  done
  echo "Readiness failed for $sha" >&2
  docker logs --tail 200 udp-return-app 2>&1 | grep -E "ERROR|WARN|Caused by|Exception|FAILED" | tail -n 30 | cut -c1-500 >&2 || true
  return 1
}
stop(){ docker stop -t 60 udp-return-app >/dev/null && docker rm udp-return-app >/dev/null; }
history(){ sql 'select installed_rank,version,script,checksum,success from ouf_udp.flyway_schema_history order by installed_rank'; }
source_raw(){
  sql "select o.$2 from ouf_udp.handoff_intake h join ouf_udp.lake_object o
    on o.lake_object_id=h.source_raw_lake_object_id where h.handoff_id='$1'"
}
copy_lineage(){
  sql "select h.handoff_id,o.lake_object_id,o.copy_no,o.state,o.locator,o.state_version,o.blocking_lineage_refs
    from ouf_udp.handoff_intake h join ouf_udp.lake_object o on o.lake_object_id=h.source_raw_lake_object_id
    where h.handoff_id in ('return-seed','return-restore') order by o.copy_no"
}
verified_type(){
  sql "select safe_detail->>'canonicalType' from ouf_udp.handoff_event
    where handoff_id='return-change' and event_type='MATERIALIZATION_TYPE_VERIFIED'"
}
row_provenance(){
  sql "select provenance_json->'propertyProvenance' from ouf_udp.property_contribution_record
    where handoff_id='$1' and property_iri='name'"
}
raw_inventory(){
  aws --endpoint-url http://127.0.0.1:19000 s3api list-objects-v2 --bucket udp-return-fixture --prefix lake/tenant-ci/raw/ --output json |
    jq -ce '[(.Contents // [])[] | {Key,ETag,Size,LastModified}] | sort_by(.Key)'
}
row_writes(){
  sql "select 'handoffs',count(*) from ouf_udp.handoff_intake
    union all select 'jobs',count(*) from ouf_udp.materialization_job
    union all select 'observations',count(*) from ouf_udp.materialization_observation
    union all select 'contributions',count(*) from ouf_udp.property_contribution
    union all select 'handoff_events',count(*) from ouf_udp.handoff_event
    union all select 'lake_events',count(*) from ouf_udp.lake_object_event
    union all select 'serving_audit',count(*) from ouf_udp.serving_access_audit
    union all select 'governance_audit',count(*) from ouf_udp.governance_audit"
  sql "select lake_object_id,state,state_version,blocking_lineage_refs from ouf_udp.lake_object
    where tier='RAW' order by lake_object_id"
  raw_inventory
}
assert_safe_rejection_logs(){
  local marker='ci-editorial-rejection-marker' encoded='%63%69%2d%65%64%69%74%6f%72%69%61%6c%2d%72%65%6a%65%63%74%69%6f%6e%2d%6d%61%72%6b%65%72'
  local logs
  logs=$(docker logs udp-return-app 2>&1; docker logs udp-return-pg 2>&1)
  [[ "$logs" != *"$marker"* && "$logs" != *"$encoded"* ]]
}
pending_job(){
  sql "select j.state,j.attempts,j.state_version,h.state,
      (select count(*) from ouf_udp.property_contribution c where c.handoff_id=j.handoff_id)
    from ouf_udp.materialization_job j join ouf_udp.handoff_intake h using(handoff_id)
    where j.handoff_id='return-pending-row'"
}
api_return_jobs(){
  sql "select j.handoff_id,j.state,j.attempts,j.state_version,coalesce(o.outcome,'-')
    from ouf_udp.materialization_job j left join ouf_udp.api_handoff_outcome o using(handoff_id)
    where j.handoff_id in ('candidate-api','pending-api') order by j.handoff_id"
}
category_objects(){
  sql "select category_iri,urban_object_id from ouf_udp.urban_object_record
    where tenant_id='tenant-ci' and canonical_type='ci:Worksite' and status='ACTIVE'
      and category_canonical_key='ci-category-shared' and category_match_key='ci-category-shared'
    order by category_iri"
}
identity_lookup(){
  local prefix=$1 table
  for table in coverage token shape shape_catalog; do
    sql "select coalesce(jsonb_agg(to_jsonb(t) order by to_jsonb(t)), '[]'::jsonb)
      from ouf_udp.${prefix}identity_lookup_${table} t where policy_ref='policy://ci/governed'" || return
  done
}

admit_api_during_return(){
  test "$(sql "select attempts from ouf_udp.materialization_job where handoff_id='pending-api'")" = 0
  test "$(sql "select count(*) from ouf_udp.api_handoff_outcome where handoff_id='pending-api'")" = 0
  node scripts/ci/predecessor-scenario.mjs admit
  case "$PREDECESSOR_SCHEMA" in
    45|46|47)
      test "$(sql "select count(*) from ouf_udp.api_handoff_outcome
        where handoff_id='return-api' and outcome='APPLIED'")" = 1
      return ;;
    39|41) expected_tenant_null=true ;;
    44) expected_tenant_null=false ;;
    *) exit 1 ;;
  esac
  test "$(sql "select state||':'||attempts||':'||api_semantics||':'||(api_tenant_id is null) from ouf_udp.materialization_job
    where handoff_id='return-api'")" = "PAUSED:0:true:$expected_tenant_null"
}

start "$PREDECESSOR" "$PREDECESSOR_SCHEMA"
node scripts/ci/predecessor-scenario.mjs seed
cp "$FIXTURE_DIR/reference-methods" "$evidence/references-predecessor.txt"
test "$(sort -u "$evidence/references-predecessor.txt")" = POST
: > "$FIXTURE_DIR/reference-methods"
history > "$evidence/flyway-predecessor.txt"
stop
# Two synthetic preconditions. UDP itself detects the damaged bytes, allocates
# the replacement and resolves the reused key through its authenticated inputs.
seed_key=$(source_raw return-seed locator)
test "$(source_raw return-seed copy_no)" = 0
test -n "$seed_key"
printf '%s' 'damaged CI fixture' > "$FIXTURE_DIR/damaged"
aws --endpoint-url http://127.0.0.1:19000 s3api put-object --bucket udp-return-fixture \
  --key "$seed_key" --body "$FIXTURE_DIR/damaged" >/dev/null
docker exec udp-return-pg psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres -c \
  "insert into ouf_udp.urban_object(urban_object_id,tenant_id,canonical_type,canonical_key,match_key,status)
   values(gen_random_uuid(),'tenant-ci','ci:Worksite','ci-reused','ci-reused','RETIRED')" >/dev/null
start "$candidate" "$CANDIDATE_SCHEMA" 1000
expected_migrations=$(printf '%s\n' \
  '40|V40__identity_category_scope.sql' '41|V41__row_provenance_rollback.sql' \
  '42|V42__api_source_object_state.sql' '43|V43__api_quarantine_decisions.sql' \
  '44|V44__api_current_conflict_outcomes.sql' '45|V45__api_delta_rev4.sql' \
  '46|V46__api_property_retirement.sql' '47|V47__deferred_visibility.sql' '48|V48__lot_alignment.sql')
test "$(sql "select version,script from ouf_udp.flyway_schema_history
  where version::int between 40 and 48 and success order by installed_rank")" = "$expected_migrations"
for attempt in {1..30}; do
  [[ "$(source_raw return-seed state)" == QUARANTINED ]] && break
  sleep 1
done
test "$(source_raw return-seed state)" = QUARANTINED
copy_lineage > "$evidence/copy-quarantined.txt"
touch "$FIXTURE_DIR/unavailable-once"
node scripts/ci/predecessor-scenario.mjs candidate
cp "$FIXTURE_DIR/reference-methods" "$evidence/references-candidate.txt"
test "$(sort -u "$evidence/references-candidate.txt")" = POST
: > "$FIXTURE_DIR/reference-methods"
test "$(verified_type)" = 'ci:Worksite'
verified_type > "$evidence/materialization-type-candidate.txt"
object_id=$(sql "select urban_object_id from ouf_udp.urban_object where tenant_id='tenant-ci' and canonical_type='ci:Worksite'
  and canonical_key='ci-row' and status='ACTIVE'")
test "$(sql "select count(distinct (canonical_hash,authority_hash)) from ouf_udp.object_revision where urban_object_id='$object_id'")" = 2
test "$(sql "select count(*) from ouf_udp.object_revision where urban_object_id='$object_id'")" = 3
test "$(source_raw return-restore copy_no)" = 1
test "$(source_raw return-restore state)" = VERIFIED
test "$(source_raw return-restore locator)" != "$seed_key"
test "$(source_raw return-seed blocking_lineage_refs)" = 1
test "$(source_raw return-restore blocking_lineage_refs)" = 1
if "$legacy_bridge"; then
  test "$(row_provenance return-restore | jq -r '.sourceUrl.scope + "/" + .consultedOn.scope')" = ROW/ROW
  test "$(sql "select count(*) from ouf_udp.handoff_intake h,
    jsonb_object_keys(h.payload_json#>'{propertyProvenance,row}')
    where h.handoff_id='return-restore' and h.payload_json#>>'{propertyProvenance,version}'='1'")" = 2
  row_provenance return-restore > "$evidence/provenance-candidate.json"
fi
test "$(sql "select count(*) from ouf_udp.urban_object where tenant_id='tenant-ci' and canonical_type='ci:Worksite' and canonical_key='ci-reused'")" = 2
if "$legacy_bridge"; then
  categorized_objects=$(category_objects)
  test "$(printf '%s\n' "$categorized_objects" | cut -d'|' -f1)" = "$(printf '%s\n' urn:ci:kiosk urn:ci:sensor)"
  test "$(printf '%s\n' "$categorized_objects" | cut -d'|' -f2 | sort -u | wc -l)" = 2
  test "$(sql "select count(*) from ouf_udp.category_identity_lookup_coverage where complete and indexed_objects=1")" = 2
  categorized_lookup=$(identity_lookup category_)
fi
copy_lineage > "$evidence/copies-candidate.txt"
head -n 1 "$evidence/copies-candidate.txt" | diff -u "$evidence/copy-quarantined.txt" -
history > "$evidence/flyway-candidate.txt"
head -n "$(wc -l < "$evidence/flyway-predecessor.txt")" "$evidence/flyway-candidate.txt" |
  diff -u "$evidence/flyway-predecessor.txt" -
stop

conflict_id=""
if "$legacy_bridge"; then
  # The conflict points at the real candidate contribution. The reviewer only has OPEN/ANONYMOUS.
  conflict_id=$(docker exec udp-return-pg psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres -Atq -c "
    insert into ouf_udp.property_conflict(conflict_id,urban_object_id,property_iri,
        contribution_refs,policy_ref,evidence_hash,materialization_profile)
    select gen_random_uuid(),urban_object_id,property_iri,jsonb_build_array(contribution_id),
        'policy://ci/authority','ci-property-conflict',
        '{\"policyRef\":\"policy://ci/authority\",\"bitemporalProperties\":[],\"checkpointInterval\":1,
          \"properties\":[{\"sourceField\":\"name\",\"propertyIri\":\"name\",\"datatype\":\"string\",
          \"accessLabel\":\"OPEN\",\"authorityOrder\":[\"worksites\"]}]}'::jsonb
      from ouf_udp.property_contribution where handoff_id='return-restore' and property_iri='name'
    returning conflict_id")
  test -n "$conflict_id"
fi
start "$candidate" "$CANDIDATE_SCHEMA" 3600000 3600000
if "$legacy_bridge"; then
  before_rejection=$(row_writes)
  node scripts/ci/predecessor-scenario.mjs reject-row
  test "$(row_writes)" = "$before_rejection"
  assert_safe_rejection_logs
  node scripts/ci/predecessor-scenario.mjs queue-row
  queued_job=$(pending_job)
  test "$queued_job" = 'ROW_READY|0|0|DURABLE|0'
fi
node scripts/ci/predecessor-scenario.mjs pending
if [[ "$PREDECESSOR_SCHEMA" == 46 || "$PREDECESSOR_SCHEMA" == 47 ]]; then
  # The v1 queue is shared by V46 through V48. Park the test job explicitly across return.
  docker exec udp-return-pg psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres -c "update ouf_udp.materialization_job set api_delta_dispatch_at='infinity'
       where handoff_id='pending-api' and state='PAUSED'"
  # Populate the isolated, disabled v2 profile. Neither binary may dispatch it.
  pinned=$(jq -c . src/test/resources/deferred/esempi/bundle-attesa.json)
  docker exec -i udp-return-pg psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres -v pin="$pinned" <<'SQL'
insert into ouf_udp.lot_profile(tenant_id,source_id,bundle_ref,bundle,outcome_contract)
select b#>>'{scope,tenant}',b#>>'{scope,sourceId}',b#>>'{scope,bundleRef}',b,'ouf.lot-outcome.v1'
from (select :'pin'::jsonb b) fixture;
insert into ouf_udp.lot_authority_event(producer,event_id,tenant_id,source_id,bundle_ref,version,seq,
  effective_at,fresh_until,denied)
select 'ONBOARDING',gen_random_uuid(),tenant_id,source_id,bundle_ref,(bundle->>'configRevision')::bigint,
  1,clock_timestamp(),clock_timestamp(),true from ouf_udp.lot_profile where not enabled;
SQL
fi
api_return_jobs > "$evidence/api-jobs-before-return.txt"
pending_api_state=PAUSED
if [[ "$PREDECESSOR_SCHEMA" == 45 ]]; then pending_api_state=ROW_PAUSED; fi
cut -d'|' -f1,2,5 "$evidence/api-jobs-before-return.txt" | diff -u <(printf '%s\n' \
  'candidate-api|SUCCEEDED|APPLIED' "pending-api|$pending_api_state|-") -
stop
if [[ "$PREDECESSOR_SCHEMA" == 44 ]]; then
  # The API predecessor must still read quarantines without a release decision.
  docker exec udp-return-pg psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres -c \
    "update ouf_udp.materialization_job set state='QUARANTINED',state_version=state_version+1,
     safe_failure_code=case handoff_id when 'return-epoch-quarantine' then 'UDP_SOURCE_EPOCH_CHANGED'
       else 'UDP_EVENT_CONFLICT' end
     where handoff_id in ('return-epoch-quarantine','return-conflict-quarantine')" >/dev/null
fi

start "$PREDECESSOR" "$CANDIDATE_SCHEMA"
if "$legacy_bridge"; then
  before_rejection=$(row_writes)
  node scripts/ci/predecessor-scenario.mjs return-row-unavailable
  test "$(row_writes)" = "$before_rejection"
  assert_safe_rejection_logs
fi
touch "$FIXTURE_DIR/unavailable-once"
node scripts/ci/predecessor-scenario.mjs return "$object_id" "$conflict_id"
api_return_jobs | diff -u "$evidence/api-jobs-before-return.txt" -
if "$legacy_bridge"; then
  test "$(pending_job)" = "$queued_job"
  row_provenance return-restore > "$evidence/provenance-return.json"
  diff -u "$evidence/provenance-candidate.json" "$evidence/provenance-return.json"
  test "$(sql "select count(*) from ouf_udp.identity_lookup_coverage where complete and policy_ref='policy://ci/governed' and indexed_objects=2")" = 1
  test "$(sql "select count(*) from ouf_udp.identity_lookup_token where policy_ref='policy://ci/governed'")" = 2
  test "$(sql "select count(*) from ouf_udp.identity_lookup_shape_catalog where policy_ref='policy://ci/governed' and indexed_objects=2")" = 1
  legacy_lookup=$(identity_lookup '')
  test "$(identity_lookup category_)" = "$categorized_lookup"
  node scripts/ci/predecessor-scenario.mjs return-retry
  test "$(identity_lookup '')" = "$legacy_lookup"
  test "$(identity_lookup category_)" = "$categorized_lookup"
  node scripts/ci/predecessor-scenario.mjs return-bound
  test "$(sql "select count(*) from ouf_udp.resolution_decision d
    join ouf_udp.source_binding b on b.urban_object_id=d.target_urban_object_id
    join ouf_udp.urban_object_record o on o.urban_object_id=b.urban_object_id
    join ouf_udp.object_revision r on r.revision_id=o.current_revision_id
    where d.handoff_id='after-return-bound' and d.strategy_id='ATTRIBUTE_EXACT' and d.outcome='MATCH'
      and b.first_handoff_id='candidate-kiosk' and b.state='ACTIVE' and o.category_iri='urn:ci:kiosk'
      and r.source_handoff_id=d.handoff_id")" = 1
  test "$(identity_lookup '')" = "$legacy_lookup"
  test "$(sql "select category_iri from ouf_udp.category_identity_lookup_coverage where complete")" = urn:ci:sensor
fi
cp "$FIXTURE_DIR/reference-methods" "$evidence/references-return.txt"
test "$(sort -u "$evidence/references-return.txt")" = POST
: > "$FIXTURE_DIR/reference-methods"
verified_type > "$evidence/materialization-type-return.txt"
diff -u "$evidence/materialization-type-candidate.txt" "$evidence/materialization-type-return.txt"
retry_events=$(sql "select handoff_id,event_type from ouf_udp.handoff_event
  where handoff_id in ('return-change','after-return') and event_type like 'PUBLICATION_DEPENDENCY_%'
  order by handoff_id,created_at,event_type")
test "$retry_events" = "$(printf '%s\n' \
  'after-return|PUBLICATION_DEPENDENCY_RETRY_WAIT' 'after-return|PUBLICATION_DEPENDENCY_RECOVERED' \
  'return-change|PUBLICATION_DEPENDENCY_RETRY_WAIT' 'return-change|PUBLICATION_DEPENDENCY_RECOVERED')"
echo "$retry_events" > "$evidence/retry-events.txt"
copy_lineage > "$evidence/copies-return.txt"
diff -u "$evidence/copies-candidate.txt" "$evidence/copies-return.txt"
aws --endpoint-url http://127.0.0.1:19000 s3api get-object --bucket udp-return-fixture \
  --key "$seed_key" "$FIXTURE_DIR/after-return" >/dev/null
cmp "$FIXTURE_DIR/damaged" "$FIXTURE_DIR/after-return"
test "$(source_raw after-return copy_no)" = 0
test "$(sql 'select count(*) from ouf_udp.lake_object where copy_no>0')" = 1
test "$(sql "select count(*) from ouf_udp.source_binding b join ouf_udp.urban_object u using(urban_object_id)
  where u.status='ACTIVE' and u.canonical_key='ci-reused' and b.source_object_id in ('ci-reused','ci-new-binding')")" = 2
expected_succeeded=7
if "$legacy_bridge"; then expected_succeeded=10; fi
test "$(sql 'select count(*) from ouf_udp.materialization_observation')" = "$expected_succeeded"
test "$(sql "select count(*) from ouf_udp.materialization_job where state='SUCCEEDED'")" = "$expected_succeeded"
history > "$evidence/flyway-return.txt"
diff -u "$evidence/flyway-candidate.txt" "$evidence/flyway-return.txt"
admit_api_during_return
if [[ "$PREDECESSOR_SCHEMA" == 46 || "$PREDECESSOR_SCHEMA" == 47 ]]; then
  test "$(sql 'select count(*) from ouf_udp.lot_profile where not enabled')" = 1
  test "$(sql 'select count(*) from ouf_udp.lot_candidate')" = 0
  test "$(sql 'select count(*) from ouf_udp.lot_authority_event where denied')" = 1
  test "$(sql 'select count(*) from ouf_udp.lot_authorized')" = 0
  test "$(sql 'select count(*) from ouf_udp.lot_install_job')" = 0
fi
stop
if "$legacy_bridge"; then
  start "$candidate" "$CANDIDATE_SCHEMA" 3600000 3600000
  node scripts/ci/predecessor-scenario.mjs return-retry
  test "$(identity_lookup '')" = "$legacy_lookup"
  test "$(pending_job)" = "$queued_job"
  stop

  start "$candidate" "$CANDIDATE_SCHEMA"
  before_replay=$(raw_inventory)
  node scripts/ci/predecessor-scenario.mjs resume-row
  test "$(raw_inventory)" = "$before_replay"
  test "$(row_provenance return-pending-row)" = "$(row_provenance return-restore)"
  test "$(pending_job)" = 'SUCCEEDED|1|2|PROCESSED|1'
  test "$(sql "select count(*) from ouf_udp.materialization_observation where handoff_id='return-pending-row'")" = 1
  test "$(sql "select count(*) from ouf_udp.handoff_event where handoff_id='return-pending-row' and event_type='HANDOFF_DURABLE'")" = 1
  pending_object=$(sql "select urban_object_id from ouf_udp.materialization_observation where handoff_id='return-pending-row'")
  node scripts/ci/predecessor-scenario.mjs row-lineage "$pending_object"
  history | diff -u "$evidence/flyway-candidate.txt" -
  node scripts/ci/predecessor-scenario.mjs resume-legacy
  test "$(sql "select count(*) from ouf_udp.identity_lookup_token t
    join ouf_udp.urban_object_record o using(urban_object_id)
    where t.policy_ref='policy://ci/governed' and t.property_iri='name'
      and t.urban_object_id='$pending_object' and t.revision_id=o.current_revision_id
      and o.category_iri is null")" = 1
  resumed_legacy_lookup=$(identity_lookup '')
  node scripts/ci/predecessor-scenario.mjs resume-category
  test "$(category_objects)" = "$categorized_objects"
  test "$(identity_lookup '')" = "$resumed_legacy_lookup"
  test "$(sql "select count(*) from ouf_udp.materialization_observation a
    join ouf_udp.materialization_observation b using(urban_object_id)
    where a.handoff_id in ('candidate-kiosk','candidate-sensor')
      and b.handoff_id=replace(a.handoff_id,'candidate-','resumed-')")" = 2
  history | diff -u "$evidence/flyway-candidate.txt" -
  echo 'PASS: RC3 ROW isolation, pre-RAW rejection, governed lineage and replay, V39 governed backfill and category isolation' >> "$evidence/result.txt"
  stop
fi
start "$candidate" "$CANDIDATE_SCHEMA"
if [[ "$PREDECESSOR_SCHEMA" == 46 || "$PREDECESSOR_SCHEMA" == 47 ]]; then
  docker exec udp-return-pg psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres -c "update ouf_udp.materialization_job set api_delta_dispatch_at=clock_timestamp() where handoff_id='pending-api'"
fi
node scripts/ci/predecessor-scenario.mjs resume-api
if [[ "$PREDECESSOR_SCHEMA" == 45 ]]; then
  test "$(row_provenance pending-api | jq -r '.sourceUrl.sourceField + "/" + .sourceUrl.dataAccessLabel')" = cap/SENSITIVE
  test "$(sql "select attempts from ouf_udp.materialization_job where handoff_id='pending-api'")" = 1
  test "$(sql "select count(*) from ouf_udp.materialization_observation where handoff_id='pending-api'")" = 1
  echo 'PASS: V45 leaves queued API ROW on its original publication, V46 resumes once with D-081 lineage' >> "$evidence/result.txt"
fi
sql "select handoff_id,outcome from ouf_udp.api_handoff_outcome order by position" > "$evidence/api-outcomes.txt"
history | diff -u "$evidence/flyway-candidate.txt" -
echo 'PASS: fenced API jobs admitted before and during return, V46 resume and adoption, A/B/A history, B8 copies and lineage, scoped canonical key and Flyway history' >> "$evidence/result.txt"
