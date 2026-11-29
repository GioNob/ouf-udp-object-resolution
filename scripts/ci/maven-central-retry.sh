# CI Maven Central profile v2. Five retries allow cold downloads to recover
# from throttling within the existing CI time limits. Resolver increases the
# fallback delay linearly, honors Retry-After and gives up on waits over 5m.
# Maven 3.9 (Docker) and 3.10 (hosted runner) use different Resolver prefixes.
central_retry_interval_ms=$((20000 + RANDOM % 4001))
central_retry_opts=()
for prefix in aether.connector.http aether.transport.http; do
  central_retry_opts+=(
    "-D$prefix.retryHandler.count.central=5"
    "-D$prefix.retryHandler.interval.central=$central_retry_interval_ms"
    "-D$prefix.retryHandler.intervalMax.central=300000"
    "-D$prefix.retryHandler.serviceUnavailable.central=429,502,503,504"
  )
done
