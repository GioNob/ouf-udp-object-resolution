"""Print one comma-separated Maven -Dtest selector for this module."""
import argparse
from pathlib import Path


def shards(root):
    classes = sorted(
        ".".join(path.relative_to(root).with_suffix("").parts)
        for path in root.rglob("*.java")
        if "$" not in path.name and (
            path.stem.startswith("Test") or path.stem.endswith(("Test", "Tests", "TestCase"))
        )
    )
    parts = [classes[i::4] for i in range(4)]
    assigned = [name for part in parts for name in part]
    if not all(parts) or sorted(assigned) != classes or len(set(assigned)) != len(classes):
        raise ValueError("Expected four nonempty shards covering each test class exactly once")
    return parts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("part", type=int, choices=range(1, 5))
    args = parser.parse_args()
    print(",".join(shards(Path("src/test/java"))[args.part - 1]))
