"""Print one comma-separated Maven -Dtest selector for this module."""
import argparse
from pathlib import Path

# Measured in CI on 2026-12-29. Alphabetical shards lasted from 3 to more than 20 minutes.
SECONDS = {
    "LotBulkPromotionTest": 329, "LotHeadPostgresTest": 271, "CodelistRecheckPostgresTest": 221,
    "LotCsvEmptyCellsTest": 214, "LotAheadTest": 200, "LotReadingTest": 195, "OpenDataPostgresTest": 161,
    "VisibilityPostgresTest": 95, "LotRuntimeTest": 91, "LotHeldRowsTest": 81, "LotCsvHeldRowsTest": 70,
    "MemoryGuardTest": 68, "LotWithdrawalTest": 32, "CodelistMemoryTest": 29, "LotCsvRowNumberTest": 29,
    "CodelistDoubtGroupedPostgresTest": 26, "CodelistDoubtPostgresTest": 26, "LotCsvVersionScaleTest": 24,
    "LotGroupPostgresTest": 22, "LotGroupApiTest": 17, "ApiObservationRuntimeTest": 15,
}


def shards(root):
    classes = sorted(
        ".".join(path.relative_to(root).with_suffix("").parts)
        for path in root.rglob("*.java")
        if "$" not in path.name and (
            path.stem.startswith("Test") or path.stem.endswith(("Test", "Tests", "TestCase"))
        )
    )
    # Longest first, each to the emptiest shard. An unlisted class counts as a short one.
    parts, load = [[] for _ in range(4)], [0] * 4
    for name in sorted(classes, key=lambda n: (-SECONDS.get(n.rsplit(".", 1)[-1], 2), n)):
        i = load.index(min(load))
        parts[i].append(name)
        load[i] += SECONDS.get(name.rsplit(".", 1)[-1], 2)
    assigned = [name for part in parts for name in part]
    if not all(parts) or sorted(assigned) != classes or len(set(assigned)) != len(classes):
        raise ValueError("Expected four nonempty shards covering each test class exactly once")
    return parts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("part", type=int, choices=range(1, 5))
    args = parser.parse_args()
    print(",".join(shards(Path("src/test/java"))[args.part - 1]))
