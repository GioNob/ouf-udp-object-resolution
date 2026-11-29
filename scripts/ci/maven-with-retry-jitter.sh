#!/usr/bin/env bash
set -euo pipefail

# Sample up to 20% jitter per invocation to stagger concurrent builds.
# Resolver scales this fallback for each retry and handles Retry-After itself.
retry_interval_ms=$((5000 + RANDOM % 1001))
exec "$@" \
  "-Daether.connector.http.retryHandler.interval=$retry_interval_ms" \
  "-Daether.transport.http.retryHandler.interval=$retry_interval_ms"
