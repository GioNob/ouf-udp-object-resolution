#!/usr/bin/env python3
"""Require a successful UdpEmptyStartTest report, including each PostgreSQL case."""

from collections import Counter
from pathlib import Path
import re
import sys
import xml.etree.ElementTree as ET


SUITE = "it.comune.trieste.ouf.udp.UdpEmptyStartTest"
REQUIRED = (
    "postgresRejectsForeignCaAndInstallRejectsFactoryOverride",
    "postgisWithoutPgcryptoCannotStart",
    "emptyPostgisThenApplicationRoleRestart",
)


def verify(directory):
    root = ET.parse(directory / f"TEST-{SUITE}.xml").getroot()
    if root.tag != "testsuite" or root.get("name") != SUITE:
        raise ValueError("unexpected Surefire suite")
    cases = root.findall("testcase")
    if int(root.attrib["tests"]) != len(cases):
        raise ValueError("inconsistent testcase count")
    names = Counter()
    for case in cases:
        if case.get("classname") != SUITE:
            raise ValueError("unexpected testcase class")
        # JUnit providers can include the injected parameter in the method name.
        name = re.sub(r"\((?:org\.springframework\.boot\.test\.system\.)?CapturedOutput\)$",
                      "", case.attrib["name"])
        if any(child.tag not in ("system-out", "system-err", "properties") for child in case):
            raise ValueError(f"{name} skipped or unsuccessful")
        names[name] += 1
    for name in REQUIRED:
        if names[name] != 1:
            raise ValueError(f"expected exactly one {name}, found {names[name]}")
    if any(int(root.attrib[key]) != 0 for key in ("failures", "errors", "skipped")):
        raise ValueError("nonzero failures, errors or skips")
    print(f"{SUITE}: tests={len(cases)} failures=0 errors=0 skipped=0")
    for name in REQUIRED:
        print(f"PASS {name}")


if __name__ == "__main__":
    try:
        verify(Path(sys.argv[1]))
    except (OSError, ET.ParseError, KeyError, ValueError) as error:
        sys.exit(f"Installer qualification failed: {error}")
