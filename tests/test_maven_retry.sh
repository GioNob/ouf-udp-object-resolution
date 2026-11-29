#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

fail() {
  printf '%s\n' "$1" >&2
  exit 1
}

test_wide_identity_retry_budget() {
  local workflow=.github/workflows/wide-profile-1024.yml
  local job_minutes sdk_timeout resolver max_wait_ms retry_count retry_codes
  job_minutes=$(awk '$1 == "timeout-minutes:" {print $2}' "$workflow")
  sdk_timeout=$(awk '$1 == "AUTHORIZATION_SDK_INSTALL_TIMEOUT:" {print $2}' "$workflow")
  [[ $job_minutes =~ ^[0-9]+$ && $sdk_timeout =~ ^([0-9]+)m$ ]] \
    || fail 'wide-identity must set finite job and SDK timeouts'
  local sdk_minutes=${BASH_REMATCH[1]}

  for resolver in connector transport; do
    max_wait_ms=$(awk -F= -v resolver="$resolver" '$1 ~ (resolver "[.]http[.]retryHandler[.]intervalMax$") {print $2}' "$workflow")
    retry_count=$(awk -F= -v resolver="$resolver" '$1 ~ (resolver "[.]http[.]retryHandler[.]count$") {print $2}' "$workflow")
    retry_codes=$(awk -F= -v resolver="$resolver" '$1 ~ (resolver "[.]http[.]retryHandler[.]serviceUnavailable$") {print $2}' "$workflow")
    [[ ,$retry_codes, == *,429,* ]] && (( retry_count > 0 && max_wait_ms >= 900000 )) \
      || fail "Resolver $resolver must allow a retry after 900 seconds"
    (( sdk_minutes * 60000 > retry_count * max_wait_ms && (job_minutes - sdk_minutes) * 60000 > max_wait_ms )) \
      || fail "Resolver $resolver retry waits must fit the SDK and job timeouts"
  done

  # Run the real SDK launcher with a local checksummed fixture and a timer stub.
  local fixture
  fixture=$(mktemp -d)
  (
    trap 'rm -f "$fixture/bin/timeout" "$fixture/scripts/install-authorization-sdk.sh" "$fixture/vendor/authorization-sdk/SOURCE_SHA256SUMS"; rmdir "$fixture/bin" "$fixture/scripts" "$fixture/vendor/authorization-sdk" "$fixture/vendor" "$fixture"' EXIT
    mkdir -p "$fixture/bin" "$fixture/scripts" "$fixture/vendor/authorization-sdk"
    cp scripts/install-authorization-sdk.sh "$fixture/scripts/"
    (cd "$fixture/vendor/authorization-sdk" && sha256sum /dev/null > SOURCE_SHA256SUMS)
    printf '#!/usr/bin/env bash\nprintf "%%s\\n" "$3"\n' > "$fixture/bin/timeout"
    chmod +x "$fixture/bin/timeout"
    export PATH="$fixture/bin:$PATH" AUTHORIZATION_SDK_INSTALL_TIMEOUT="$sdk_timeout"
    [[ $(bash "$fixture/scripts/install-authorization-sdk.sh" | tail -n 1) == "$sdk_timeout" ]]
  ) || fail 'the SDK launcher must use the wide-identity timeout'
}

test_container_retry_jitter() {
  local wrapper=scripts/ci/maven-with-retry-jitter.sh
  local container_wrapper=/usr/local/bin/maven-with-retry-jitter.sh
  local run args connector_delay transport_delay first_delay='' varied=false
  grep -Fxq "COPY $wrapper $container_wrapper" Dockerfile || fail 'Docker must copy the jitter wrapper'
  local -a maven_runs
  mapfile -t maven_runs < <(grep -E '^RUN .*\bmvn\b' Dockerfile)
  (( ${#maven_runs[@]} > 0 )) || fail 'Docker build must contain Maven commands'
  for run in "${maven_runs[@]}"; do
    [[ $run == *"bash $container_wrapper mvn "* ]] || fail "Missing jitter on $run"
  done

  for _ in {1..8}; do
    args=$(bash "$wrapper" printf '%s\n' -B clean install)
    connector_delay=$(sed -n 's/^-Daether\.connector\.http\.retryHandler\.interval=//p' <<< "$args")
    transport_delay=$(sed -n 's/^-Daether\.transport\.http\.retryHandler\.interval=//p' <<< "$args")
    [[ $connector_delay =~ ^[0-9]+$ && $transport_delay == "$connector_delay" ]] \
      || fail 'both Resolver namespaces must receive the same numeric fallback interval'
    (( connector_delay >= 5000 && connector_delay <= 6000 )) || fail 'fallback jitter must stay within 20%'
    [[ $args == $'-B\nclean\ninstall\n'* ]] || fail 'the wrapper must forward the Maven arguments'
    first_delay=${first_delay:-$connector_delay}
    if [[ $connector_delay != "$first_delay" ]]; then varied=true; fi
  done
  [[ $varied == true ]] || fail 'fallback interval must vary across Maven invocations'
}

test_wide_identity_retry_budget
printf '%s\n' 'PASS wide-identity retry budget'
test_container_retry_jitter
printf '%s\n' 'PASS Docker Maven retry jitter'
