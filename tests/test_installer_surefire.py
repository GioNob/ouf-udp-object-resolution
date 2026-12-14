from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET


SCRIPT = Path(__file__).resolve().parents[1] / "scripts/ci/verify-installer-surefire.py"
SUITE = "it.comune.trieste.ouf.udp.UdpEmptyStartTest"
METHODS = (
    "postgresRejectsForeignCaAndInstallRejectsFactoryOverride",
    "postgisWithoutPgcryptoCannotStart",
    "emptyPostgisThenApplicationRoleRestart",
)


class InstallerSurefireTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.file = Path(directory.name) / f"TEST-{SUITE}.xml"

    def run_gate(self, names=None, **counts):
        if names is not None:
            root = ET.Element("testsuite", name=SUITE, tests=str(len(names)),
                              errors="0", failures="0", skipped="0")
            root.attrib.update(counts)
            for name in names:
                ET.SubElement(root, "testcase", classname=SUITE, name=name)
            ET.ElementTree(root).write(self.file)
        return subprocess.run([sys.executable, str(SCRIPT), str(self.file.parent)],
                              capture_output=True, text=True).returncode

    def test_requires_report(self):
        self.assertNotEqual(self.run_gate(), 0)
        self.file.write_text("<testsuite>")
        self.assertNotEqual(self.run_gate(), 0)

    def test_accepts_complete_run(self):
        self.assertEqual(self.run_gate((*METHODS, "anotherTest")), 0)
        self.assertEqual(self.run_gate([name + "(CapturedOutput)" for name in METHODS]), 0)

    def test_requires_each_method_once_even_when_total_matches(self):
        for method in METHODS:
            with self.subTest(method=method):
                others = [name for name in METHODS if name != method]
                self.assertNotEqual(self.run_gate([*others, "anotherTest"]), 0)
                self.assertNotEqual(self.run_gate([*METHODS, method]), 0)

    def test_rejects_unsuccessful_cases_even_with_green_totals(self):
        for status in ("skipped", "failure", "error"):
            with self.subTest(status=status):
                self.assertEqual(self.run_gate(METHODS), 0)
                report = ET.parse(self.file)
                ET.SubElement(report.getroot()[0], status)
                report.write(self.file)
                self.assertNotEqual(self.run_gate(), 0)

    def test_rejects_inconsistent_totals(self):
        for key in ("skipped", "failures", "errors", "tests"):
            with self.subTest(key=key):
                self.assertNotEqual(self.run_gate(METHODS, **{key: "1"}), 0)
