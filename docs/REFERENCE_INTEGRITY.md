# Materialization reference-integrity gate

The UDP checks every referenced contract at the point of use, after a worker has
claimed a durable materialization job and before resolution or canonical
materialization configuration is requested.

The gate resolves the exact source schema, bundle, semantic publication set,
adapter profile and any mapping, authority-policy or relationship-strategy
references present in the HandoffPayload. Resolution uses the governed catalog
mounted through `OUF_UDP_HISTORICAL_CONTRACT_CATALOG_PATH`; it never substitutes
an `ACTIVE` version.

Missing local references and transient publication failures share a durable read
episode (`ouf.publication-read-retry.v2`). The worker releases its claim in
`PAUSED` and honours the persisted due time, including the API dispatch clock.
Delays are 5, 15, 60, 300 and 900 seconds with up to 20% jitter and a
`Retry-After` floor. The old `OUF_UDP_REFERENCE_INTEGRITY_MAX_ATTEMPTS` and
`OUF_UDP_REFERENCE_INTEGRITY_RETRY_BASE_MS` settings are retired.

On a failed read at 128 attempts or 24 hours (earlier reporting can be configured
with `OUF_UDP_PUBLICATION_RECOVERY_MAX_ATTEMPTS` and
`OUF_UDP_PUBLICATION_RECOVERY_MAX_ELAPSED_MS`), UDP records one
`PUBLICATION_DEPENDENCY_ISSUE_OPEN` in the handoff journal keyed by episode UUID.
Retries continue at the longest interval. A successful reference and profile check
records `PUBLICATION_DEPENDENCY_RECOVERED` and clears the active episode while
keeping cumulative attempts. The episode identifies one handoff. It does not
establish that separate handoffs share a root cause.

The normal worker also rechecks old unclaimed `UDP_REFERENCE_INTEGRITY_MISSING`
quarantines with persisted missing hashes and `UDP_PUBLICATION_RETRY_EXHAUSTED`
with a persisted episode after at least 15 minutes. This requires a durable
intake and no canonical effects. Historical exhaustion did not retain the
server's retry deadline. The worker applies the current source gates, verifies
the exact references again and checks any saved baseline before proceeding.

An explicit local `REVOKED` produces `UDP_REFERENCE_INTEGRITY_REVOKED`.
Revocation, access denial, invalid contracts, rejected semantic pins and baseline
drift stop the affected job. Only selected technical failures qualify for
[human review](materialization-recovery.md) after successful revalidation.

Local catalog evidence includes the baseline hash, hashed missing-reference identifiers,
the attempt number and a safe failure code. The live publication gate records
the failed semantic pin in the authorized job review and quarantine event.
See [published semantic references](NATIVE_SEMANTIC_REFERENCE_BOUND.md). Resolution and materialization ports
are not invoked on a failed gate. Kubernetes readiness remains local and does
not synchronously ping all cross-module dependencies.
