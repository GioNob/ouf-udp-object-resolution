# CI Maven Central profile v3. Five retries allow cold downloads to recover
# from throttling within the existing CI time limits. Resolver increases the
# fallback delay linearly, honors Retry-After and gives up on waits over 5m.
# Maven 3.9 (Docker) and 3.10 (hosted runner) use different Resolver prefixes.
# Apply the same budget to the mirror when the job selects it in Maven settings.
central_repository_id=${MAVEN_CENTRAL_REPOSITORY_ID:-central}
central_retry_interval_ms=$((20000 + RANDOM % 4001))
central_retry_opts=()
for prefix in aether.connector.http aether.transport.http; do
  central_retry_opts+=(
    "-D$prefix.retryHandler.count.$central_repository_id=5"
    "-D$prefix.retryHandler.interval.$central_repository_id=$central_retry_interval_ms"
    "-D$prefix.retryHandler.intervalMax.$central_repository_id=300000"
    "-D$prefix.retryHandler.serviceUnavailable.$central_repository_id=429,502,503,504"
  )
done
