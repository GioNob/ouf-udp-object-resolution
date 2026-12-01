#!/usr/bin/env python3
"""Keep deployed UDP Flyway checksums and the candidate sequence pinned."""

from pathlib import Path
import re
import zlib


root = Path(__file__).resolve().parents[2] / "src/main/resources/db/migration"
files = list(root.glob("V*__*.sql"))
versions = {}
for path in files:
    match = re.fullmatch(r"V(\d+)__[A-Za-z0-9_]+\.sql", path.name)
    if match is None:
        raise SystemExit("MIGRATION_FILENAME_INVALID")
    version = int(match.group(1))
    if version in versions:
        raise SystemExit(f"MIGRATION_VERSION_REUSED={version}")
    versions[version] = path

latest = 41
if set(versions) != set(range(1, latest + 1)):
    raise SystemExit("MIGRATION_SEQUENCE_INCOMPLETE")
if versions[40].name != "V40__identity_category_scope.sql":
    raise SystemExit("V40_RESERVED_FOR_78C")
if versions[latest].name != "V41__row_provenance_rollback.sql":
    raise SystemExit("V41_RESERVED_FOR_79C")

# V22 is pinned to the live image 944c2f5. V23–V26 were also checked
# against the applied flyway_schema_history on 2026-09-29.
deployed = {
    22: ("V22__weighted_identity_evidence.sql", -252379595),
    23: ("V23__geometry_authority_conflict.sql", 561679179),
    24: ("V24__human_geometry_decisions.sql", -835784960),
    25: ("V25__human_property_decisions.sql", -1491487699),
    26: ("V26__geometry_roles_and_validity.sql", -369310849),
    # V27–V36 are pinned from the installed migration sources (D-055).
    27: ("V27__identity_scope_serialization.sql", -971238326),
    28: ("V28__identity_value_lookup.sql", 1298756818),
    29: ("V29__identity_field_shape_catalog.sql", 2068388741),
    30: ("V30__resolution_review_package.sql", -419854425),
    31: ("V31__serialize_identity_coverage_invalidation.sql", 80452861),
    32: ("V32__governed_identity_preactivation_attestation.sql", 909978875),
    33: ("V33__human_new_identity_decision.sql", -819055726),
    34: ("V34__repeat_human_review_after_stale_coverage.sql", 592479726),
    35: ("V35__linked_property_reconciliation.sql", -376865285),
    36: ("V36__publication_dependency_recovery.sql", -1335086670),
    37: ("V37__repeatable_materialization.sql", 1985595747),  # Bridge 7809a0fd
    38: ("V38__lake_copy_and_active_identity_contract.sql", -81279437),  # D-080 ebc5a322
    39: ("V39__lake_failed_restage.sql", -1862540699),  # D-080 e18f7032
}
for version, (filename, expected) in deployed.items():
    path = versions[version]
    # Flyway's SQL checksum calculates CRC32 across decoded lines without
    # line separators. The checked-in migrations are UTF-8 without a BOM.
    normalized = b"".join(path.read_bytes().splitlines())
    value = zlib.crc32(normalized)
    signed = value if value < 2**31 else value - 2**32
    if path.name != filename or signed != expected:
        raise SystemExit(f"DEPLOYED_MIGRATION_CHANGED={version}")

print(f"LIVE_MIGRATIONS_V22_TO_V39_IMMUTABLE=PASS LATEST=V{latest}")

