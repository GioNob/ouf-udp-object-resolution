"""Integrity checks and inventory only. Runtime observations come exclusively from JUnit."""
import csv
import hashlib
import io
import unittest
import zlib

from test_deferred_vectors import ROOT, digest, read

CORPUS = ROOT / "src/test/resources/giro25"
EXCHANGE = ROOT / "src/test/resources/lot-control.json"


def originals():
    v2 = CORPUS / "v2"
    pins = read(v2 / "impronte.json")
    if len(pins) != 51 or digest(pins) != "sha256:13c3b274aab5f3727469dbe9578f198acd016015dd087cef9f27566b1bd30f04":
        raise ValueError("V2_INVENTORY")
    for version in ("v2", "v1"):
        base = CORPUS / version
        actual = {f.relative_to(base).as_posix(): digest(read(f))
                  for f in base.rglob("*.json") if f.name != "impronte.json"}
        if version == "v2" and actual != pins:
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
        proof = read(EXCHANGE)
        self.assertEqual(digest(proof), "sha256:fd218e121539556f8963e1216651fa021bcca10628391b93243bfa116ce5610b")
        case = read(CORPUS / "v2/casi-riferimento/liste.json")
        rows = list(csv.DictReader(io.StringIO(case["input"]["csv"]), delimiter=";"))
        self.assertEqual(list(map(digest, rows)), proof["asset"]["rowHashes"])
        self.assertNotEqual(list(map(digest, reversed(rows))), proof["asset"]["rowHashes"])
        for item in [*proof["csvRows"], proof["apiChild"]]:
            at = item["lotOccurrence"]
            row = digest([item["lot"], item["unitProfileRef"], at["group"], at["ordinal"]])
            self.assertEqual(row, item["rowRef"])
            self.assertEqual(digest([row, at["node"], at["step"], at["indices"]]), item["sourceObjectId"])
        for event in proof["withdrawals"]:
            self.assertEqual(digest(event["body"]), event["bodyHash"])
        self.assertEqual([x["body"]["sourceSequence"] for x in proof["withdrawals"]], [1, 2])

    def test_control_migration(self):
        sql = ROOT / "src/main/resources/db/lot/V49__lot_control.sql"
        self.assertEqual(zlib.crc32(b"".join(sql.read_bytes().splitlines())), 989364107)

    def test_matrix(self):
        self.assertEqual((ROOT / "docs/LOT_MATRIX.md").read_text(encoding="utf-8"), "\n".join(matrix()) + "\n")


if __name__ == "__main__":
    print("\n".join(matrix()))
