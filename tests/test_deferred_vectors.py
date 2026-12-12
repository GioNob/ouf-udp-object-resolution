"""Offline integrity of the UDP subset of the shared contract. No module calls."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
VECTORS = ROOT / "src/test/resources/deferred"
SCHEMAS = ROOT / "contracts/deferred"


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate key")
    return obj


def ordered(value):
    if isinstance(value, dict):
        return {k: ordered(value[k]) for k in sorted(value, key=lambda x: x.encode("utf-16-be"))}
    if isinstance(value, list):
        return [ordered(item) for item in value]
    if type(value) is float or type(value) is int and abs(value) >= 2**53:
        raise ValueError("unsafe number")
    return value


def digest(value):
    body = json.dumps(ordered(value), ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return "sha256:" + hashlib.sha256(body.encode()).hexdigest()


def read(path):
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique)


class DeferredVectors(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        hashes = read(VECTORS / "impronte.json")
        for root in (VECTORS, SCHEMAS):
            for file in root.rglob("*.json"):
                if file.name == "impronte.json":
                    continue
                key = file.relative_to(root).as_posix()
                if digest(read(file)) != hashes[key]:
                    raise AssertionError(key)
        cls.bundle = read(VECTORS / "esempi/bundle-attesa.json")

    def test_onboarding_binding_and_graph_obligations(self):
        model = read(VECTORS / "casi-riferimento/attesa.json")["model"]
        self.assertEqual(self.bundle["model"]["approval"], model["result"]["approval"])
        self.assertEqual(self.bundle["obligations"], [
            rule for rule in model["result"]["rules"] if rule["status"] == "DEFERRED"])
        self.assertIn("GRAPH_RECONCILIATION", {
            r["code"] for r in self.bundle["obligations"] if r["owner"] == "UDP"})
        self.assertEqual(self.bundle["bundleHash"], digest({
            k: v for k, v in self.bundle.items() if k != "bundleHash"}))

    def test_ingestion_manifests_and_last_valid_base(self):
        visible = None
        for lot, name, status in (("sintetico", "esito", "COMPLETE"),
                                  ("duplicato", "esito-bloccato", "BLOCKED")):
            fixture = read(VECTORS / f"lotto-{lot}.json")
            event = read(VECTORS / f"esempi/{name}.json")
            self.assertEqual(status, event["status"])
            self.assertEqual(visible, event["lot"]["baseVisibleHash"])
            self.assertEqual(self.bundle["bundleHash"], event["lot"]["bundleHash"])
            self.assertEqual(event["outcomeHash"], digest({
                k: v for k, v in event.items() if k != "outcomeHash"}))
            manifest = sorted(fixture["manifest"], key=lambda i: i["handoffId"].encode("utf-16-be"))
            self.assertEqual(len({i["handoffId"] for i in manifest}), event["handoffCount"])
            self.assertEqual(digest(manifest), event["handoffsHash"])
            self.assertEqual(Counter(i["payloadHash"] for i in manifest), Counter(
                digest([record, projection]) for record in fixture["records"]
                for projection in self.bundle["projections"]))
            self.assertEqual(fixture["records"][1]["tono"], " Z ")
            if status == "COMPLETE":
                visible = digest(["visible", event["outcomeHash"]])
                self.assertEqual({r["ruleHash"] for r in event["results"] if r["status"] == "PASS"},
                                 {digest(r) for r in self.bundle["obligations"] if r["owner"] == "INGESTION"})
            else:
                self.assertGreater(event["duplicateRows"], 0)
                self.assertTrue(event["blocks"])

    def test_occurrence_hashes_bind_the_frozen_unit_and_original_ordinal(self):
        lot = read(VECTORS / "esempi/esito.json")["lot"]
        unit = self.bundle["source"]["unitProfileRef"]
        row = digest([lot, unit, "all", 0])
        self.assertEqual(row, "sha256:8e33edc3f9923217ac8801e699fb7e8e2ad5827142ed60508eaf98732d062fa4")
        child = digest([row, "ente", 1, []])
        self.assertEqual(child, "sha256:2db89bf08938db1786c63542b0e0d22cf502904810703f61a2bf2c0caaf3a73a")
        self.assertNotEqual(row, digest([lot, unit, "all", 1]))
        self.assertNotEqual(row, digest([lot, unit, "other", 0]))
        self.assertNotEqual(row, digest([lot, dict(unit, profileVersion=2), "all", 0]))
        occurrence = dict(ordinal=0, group="all", indices=[], node="ente", step=1)
        self.assertNotEqual(digest({"lotOccurrence": occurrence}),
                            digest({"lotOccurrence": dict(occurrence, indices=[0])}))

    def test_inverted_path_and_ordered_constructor_inputs(self):
        plan = read(VECTORS / "casi-riferimento/array.json")["model"]["plan"]
        node, = plan["nodes"]
        self.assertEqual(node["portion"], "/letture/*")
        self.assertEqual([hop["direction"] for hop in node["path"]], ["FORWARD", "INVERSE"])
        model = read(VECTORS / "esempi/composizione.json")
        target, = [leaf for leaf in model["plan"]["leaves"] if "constructor" in leaf]
        spec = target["constructor"]
        self.assertEqual(spec["constructorId"], "TEXT_JOIN_V1")
        self.assertEqual([i["fieldName"] for i in spec["inputs"]], [*target["dependsOn"], target["field"]])
        rows = read(VECTORS / "lotto-sintetico.json")["records"]
        self.assertEqual([spec["params"]["separator"].join(row[i["fieldName"][1:]] for i in spec["inputs"])
                          for row in rows], ["E01 Alfa", "E02 Beta"])
