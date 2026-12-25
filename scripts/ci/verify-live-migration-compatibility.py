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

latest = 48
if set(versions) != set(range(1, latest + 1)):
    raise SystemExit("MIGRATION_SEQUENCE_INCOMPLETE")
if versions[40].name != "V40__identity_category_scope.sql":
    raise SystemExit("V40_RESERVED_FOR_78C")
if versions[41].name != "V41__row_provenance_rollback.sql":
    raise SystemExit("V41_RESERVED_FOR_79C")

# V22 is pinned to the live image 944c2f5. V23–V26 were also checked
# against the applied flyway_schema_history on 2026-09-29.
# Pin the accepted train migrations as well as the deployed baseline.
pinned = {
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
    40: ("V40__identity_category_scope.sql", -53658358),
    41: ("V41__row_provenance_rollback.sql", -674734382),
    42: ("V42__api_source_object_state.sql", 1427640745),
    43: ("V43__api_quarantine_decisions.sql", -1814986166),
    44: ("V44__api_current_conflict_outcomes.sql", -941352826),
    45: ("V45__api_delta_rev4.sql", -997527096),
    46: ("V46__api_property_retirement.sql", -293295223),
    47: ("V47__deferred_visibility.sql", 460863074),
    48: ("V48__lot_alignment.sql", 188485382),
}
for version, (filename, expected) in pinned.items():
    path = versions[version]
    # Flyway's SQL checksum calculates CRC32 across decoded lines without
    # line separators. The checked-in migrations are UTF-8 without a BOM.
    normalized = b"".join(path.read_bytes().splitlines())
    value = zlib.crc32(normalized)
    signed = value if value < 2**31 else value - 2**32
    if path.name != filename or signed != expected:
        raise SystemExit(f"DEPLOYED_MIGRATION_CHANGED={version}")

print(f"LIVE_MIGRATIONS_V22_TO_V41_IMMUTABLE=PASS TRAIN_V42_TO_V48_IMMUTABLE=PASS LATEST=V{latest}")

