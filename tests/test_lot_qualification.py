"""Integrity checks and inventory only. Runtime observations come exclusively from JUnit."""
import base64
import csv
import hashlib
import io
import os
import runpy
from pathlib import Path
import unittest
import zlib

from test_deferred_vectors import CSV_130, ROOT, csv_pins, digest, read

CORPUS = ROOT / "src/test/resources/giro25"
EXCHANGE = Path(os.environ.get("OUF_LOT_VECTORS", ROOT / "src/test/resources/exchange"))
PINS = {
    "withdrawals": "1763b960c939ae2fc01bcea5a45b1cde2422a2d0e189a84b3f1e053ab3a12aa6",
    "lot-control": "edae37df0bc824bedebcb1478cc7983f3d3c16e5093015903e6abeee8178e9e1",
    "row-model-exchange": "f440f6ce332e1e01ef1e725a4210518ddba0c3c17d5b1df54456fe500666267d",
    "ths-api": "7fd05c34cdbbe375b432066819929259581ceee7ad6c3368e6691ddde58acbe6"
}


def exchange():
    docs = {}
    for name, pin in PINS.items():
        doc = read(EXCHANGE / (name + ".json"))
        if digest(doc) != "sha256:" + pin:
            raise ValueError("EXCHANGE_HASH_" + name)
        docs[name] = doc
    return docs


def originals():
    v2 = CORPUS / "v2"
    pins = read(v2 / "impronte.json")
    if len(pins) != 51 or digest(pins) != "sha256:13c3b274aab5f3727469dbe9578f198acd016015dd087cef9f27566b1bd30f04":
        raise ValueError("V2_INVENTORY")
    supplemental = {}
    for name, pin in csv_pins().items():
        path = (v2 if name.endswith(".schema.json") else CSV_130) / name
        supplemental[path.relative_to(v2).as_posix()] = pin
    for version in ("v2", "v1"):
        base = CORPUS / version
        actual = {f.relative_to(base).as_posix(): digest(read(f))
                  for f in base.rglob("*.json") if f.name != "impronte.json"}
        if version == "v2":
            for key, pin in supplemental.items():
                if "sha256:" + hashlib.sha256((v2 / key).read_bytes()).hexdigest() != pin:
                    raise ValueError("CSV_130_HASH_" + key)
                actual.pop(key)
            if actual != pins:
                raise ValueError("V2_HASHES")
        if version == "v1" and digest(actual) != "sha256:aa25e69d1131f8b0c1ac767263ed6643cc597ee701ffc5eed575ea59a38bec40":
            raise ValueError("V1_HASHES")


def matrix():
    originals()
    yield "# Giro 25 f286425 · UDP"
    yield ""
    yield "Inventario offline. N/D indica esecuzione Java assente. Le impronte verificano solo gli input."
    yield ""
    yield "| Caso | Atteso | Osservato UDP | Scarto | Prova o rinvio |"
    yield "|---|---|---|---|---|"
    for version in ("v1", "v2"):
        base = CORPUS / version
        for path in sorted((base / "casi-riferimento").glob("*.json")):
            exp = read(path)["expected"]
            n = len(exp["triples"])
            owner = "LotGiro25Test" if n else "31/32, nessun grafo esportato"
            yield f"| {version}/{path.stem} | {exp['verification']}, {n} triple | N/D | N/D | {owner} |"
        reasons = read(base / "esempi/motivi.json")
        for path in sorted((base / "esempi").glob("*.json")):
            if path.name == "motivi.json":
                continue
            doc = read(path)
            reason = reasons.get(path.name, {})
            wanted = reason.get("error") or reason.get("code") or reason.get("keyword") or doc.get("status", "valido")
            owner = ("31/32, modello di riga" if doc["contract"].startswith("ouf.row-model")
                     else "LotContractTest, LotGiro25Test")
            yield f"| {version}/esempi/{path.stem} | {wanted} | N/D | N/D | {owner} |"
    yield "| v2/intento | H(PROPOSE) | H coincide | 0 sul digest | 32/33 per riconciliazione |"
    yield "| v2/lotto-sintetico | PROMOTED | N/D | N/D | LotRuntimeTest |"
    yield "| v2/lotto-duplicato | HELD, base conservata | N/D | N/D | LotRuntimeTest |"


class Qualification(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        originals()

    def test_inventory(self):
        for version, count in (("v1", 8), ("v2", 10)):
            base = CORPUS / version
            cases = list((base / "casi-riferimento").glob("*.json"))
            self.assertEqual(len(cases), count)
            self.assertEqual(set(read(base / "esempi/motivi.json")),
                             {f.name for f in (base / "esempi").glob("no-*.json")})
            for path in cases:
                case = read(path)
                if "csv" in case["input"]:
                    file_hash = hashlib.sha256(case["input"]["csv"].encode()).hexdigest()
                    self.assertEqual(case["model"]["source"]["observed"]["fileHash"], "sha256:" + file_hash)
        intent = read(CORPUS / "v2/intento.json")
        self.assertEqual(digest(["PROPOSE", intent["propose"]]), intent["reconcile"]["requestHash"])

    def test_exchange(self):
        docs = exchange()
        proof = docs["lot-control"]
        streams = docs["withdrawals"]
        archive = docs["ths-api"]
        archive["evidence"].pop("attestations")
        grant = streams["ingestionCheck"]["grant"]
        self.assertEqual(digest(archive), grant["candidateHash"])
        self.assertEqual(digest(archive["evidence"]), grant["evidenceHash"])
        install = docs["row-model-exchange"]["installation"]
        archive["evidence"]["attestations"] = install["attestations"]
        self.assertEqual(digest(dict(install["fields"], candidate=archive)), install["bodyHash"])
        for case in proof["resolution"]["decisions"]:
            body = case["body"].copy()
            self.assertEqual(digest(body), case["ack"]["bodyHash"])
            del body["eventId"]
            self.assertEqual(digest(body), case["audit"]["evidence_hash"])
        self.assertEqual("sha256:" + hashlib.sha256(proof["csvUtf8"].encode()).hexdigest(), proof["asset"]["fileHash"])
        rows = list(csv.DictReader(io.StringIO(proof["csvUtf8"]), delimiter=";"))
        self.assertEqual(list(map(digest, rows)), proof["asset"]["rowHashes"])
        self.assertNotEqual(list(map(digest, reversed(rows))), proof["asset"]["rowHashes"])
        for item in [*proof["csvRows"], proof["apiChild"]]:
            at = item["lotOccurrence"]
            row = digest([item["lot"], item["unitProfileRef"], at["group"], at["ordinal"]])
            self.assertEqual(row, item["rowRef"])
            self.assertEqual(digest([row, at["node"], at["step"], at["indices"]]), item["sourceObjectId"])
        for event in streams["withdrawals"] + streams["decisions"]:
            self.assertEqual(digest(event["body"]), event["bodyHash"])
        self.assertEqual([x["body"]["sequence"] for x in streams["withdrawals"]], [1, 2])

    def test_csv_profile_to_command_and_occurrences(self):
        proof = exchange()["lot-control"]
        bundle = read(CORPUS / "v2/esempi/bundle-liste.json")
        model = read(CORPUS / "v2/esempi/liste.json")
        asset, source = proof["asset"], model["source"]
        self.assertEqual(set(asset), {"fileHash", "unitProfileRef", "rowHashes"})
        self.assertEqual(source["schemaHash"], digest({k: source[k] for k in ("schemaVersion", "projection")}))
        self.assertEqual(source["observed"]["fileHash"], asset["fileHash"])
        self.assertEqual(source["observed"]["rowCount"], len(asset["rowHashes"]))
        self.assertEqual(bundle["source"]["unitProfileRef"], asset["unitProfileRef"])
        self.assertEqual(bundle["model"]["binding"]["profileHash"], digest(source))
        self.assertEqual(bundle["model"]["approval"]["rulesHash"], digest(model["result"]["rules"]))
        self.assertEqual(bundle["obligations"], [])
        self.assertEqual(proof["csvHeaders"], {"X-OUF-File-Hash": asset["fileHash"]})
        for item, original in zip(proof["csvRows"], proof["csvInclude"], strict=True):
            lot = item["lot"]
            self.assertEqual(lot["scope"], bundle["scope"])
            self.assertEqual(lot["bundleHash"], bundle["bundleHash"])
            self.assertEqual(lot["revision"], model["revision"])
            self.assertNotEqual(lot["lotId"], lot["ingestionRunId"])
            self.assertEqual(digest({"lot": lot}),
                             "sha256:87e2d20e852fec5c77d3bef1fb732d5539885805bb10b6932f658342570c544c")
            self.assertEqual(digest(original), asset["rowHashes"][item["lotOccurrence"]["ordinal"]])
            self.assertNotIn(item["sourceObjectId"], original.values())

    def test_pack_and_segment_are_independent(self):
        raw = exchange()["lot-control"]["raw"]
        proof = raw["packProof"]
        pack = base64.b64decode(proof["packBase64"], validate=True)
        start, size = proof["offset"], proof["length"]
        self.assertEqual(len(pack), proof["packSize"])
        self.assertGreaterEqual(start, 0)
        self.assertLessEqual(start + size, len(pack))
        self.assertEqual(pack[start:start + size], base64.b64decode(raw["request"]["contentBase64"], validate=True))
        self.assertEqual("sha256:" + hashlib.sha256(pack).hexdigest(), proof["packHash"])
        self.assertEqual("sha256:" + hashlib.sha256(pack[start:start + size]).hexdigest(), proof["segmentHash"])
        self.assertNotEqual(hashlib.sha256(pack[start - 1:start - 1 + size]).digest(),
                            hashlib.sha256(pack[start:start + size]).digest())

    def test_control_migration(self):
        sql = ROOT / "src/main/resources/db/lot/V49__lot_control.sql"
        self.assertEqual(zlib.crc32(b"".join(sql.read_bytes().splitlines())), 989364107)

        migration = sql.with_name("V50__lot_exchange.sql")
        checksum = zlib.crc32(b"".join(migration.read_bytes().splitlines()))
        self.assertEqual(int.from_bytes(checksum.to_bytes(4, "big"), "big", signed=True), -1402417124)

    def test_return_verifies_all_migrations_including_owner(self):
        module = runpy.run_path(str(ROOT / "scripts/test-lot-return.py"))
        db = ROOT / "src/main/resources/db"
        rows = module["migration_history"](db)
        self.assertEqual(rows[54:59], ["55|339990765", "56|1236294670", "57|-1910330116",
                                        "58|-2061061339", "59|347291376"])
        self.assertEqual(rows[47:50], ["48|188485382", "49|989364107", "50|-1402417124"])
        owner = (db / "lot/V51__csv_owner_run.sql").read_bytes()
        checksum = zlib.crc32(b"".join(owner.splitlines()))
        self.assertEqual(rows[50], f"51|{int.from_bytes(checksum.to_bytes(4, 'big'), 'big', signed=True)}")
        self.assertEqual(len(rows), len(list(db.glob("*/V*__*.sql"))))
        verify = module["verify_candidate_history"]
        verify("\n".join(rows), db)
        for bad in (rows[:50] + rows[51:], rows[:50] + ["51|0"] + rows[51:], ["1|0"] + rows[1:]):
            with self.assertRaisesRegex(RuntimeError, "migration history drift"):
                verify("\n".join(bad), db)

    def test_matrix(self):
        self.assertEqual((ROOT / "docs/LOT_MATRIX.md").read_text(encoding="utf-8"), "\n".join(matrix()) + "\n")


if __name__ == "__main__":
    print("\n".join(matrix()))
