# CI Maven Central profile v1. Five retries allow cold downloads to recover
# from throttling within the existing CI time limits. Resolver increases the
# fallback delay linearly, honors Retry-After and gives up on waits over 5m.
central_retry_interval_ms=$((20000 + RANDOM % 4001))
central_retry_opts=(
  -Daether.connector.http.retryHandler.count.central=5
  "-Daether.connector.http.retryHandler.interval.central=$central_retry_interval_ms"
  -Daether.connector.http.retryHandler.intervalMax.central=300000
  -Daether.connector.http.retryHandler.serviceUnavailable.central=429,502,503,504
)
