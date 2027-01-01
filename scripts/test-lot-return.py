"""Opt-in D-080 test. Requires a private synthetic fixture and already cached images."""
import argparse
import json
import re
import subprocess
import time
import zlib
from pathlib import Path


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


NEVER_DELIVERED = {95}


def migration_history(db):
    """Flyway SQL checksum over UTF-8 lines without line separators, as signed int32."""
    rows = {}
    for location in ("migration", "lot"):
        for path in (db / location).glob("V*__*.sql"):
            match = re.fullmatch(r"V([1-9][0-9]*)__.+[.]sql", path.name)
            require(match is not None, "invalid migration name")
            version = int(match[1])
            require(version not in rows, "duplicate migration version")
            crc = zlib.crc32(b"".join(path.read_bytes().splitlines()))
            rows[version] = f"{version}|{crc if crc < 2**31 else crc - 2**32}"
    # A hole in the sequence means a lost file. Declared numbers were assigned and never delivered.
    require(rows and set(range(1, max(rows) + 1)) - set(rows) == NEVER_DELIVERED, "migration gap")
    return [rows[n] for n in sorted(rows)]


def verify_candidate_history(history, db):
    require(history.splitlines() == migration_history(db), "migration history drift")


def docker(*args):
    result = subprocess.run(["docker", *args], capture_output=True, timeout=180, text=True)
    require(result.returncode == 0, "docker " + args[0] + " failed")
    return result.stdout.strip()


def inspect(kind, name, template):
    return docker(kind, "inspect", "--format", template, name)


def image_id(ref):
    require(re.fullmatch(r"[^\s@]+@sha256:[0-9a-f]{64}", ref), "need a pinned image")
    require(ref in json.loads(inspect("image", ref, "{{json .RepoDigests}}")), "digest mismatch")
    return inspect("image", ref, "{{.Id}}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("profile", type=Path)
    p = json.loads(parser.parse_args().profile.read_text(encoding="utf-8"))
    require(p["synthetic"] is True, "fixture only")
    network, pg = p["network"], p["postgres"]
    require(inspect("network", network, "{{.Internal}}") == "true", "isolated network required")
    require(inspect("container", pg, '{{index .Config.Labels "ouf.synthetic"}}') == "true", "synthetic DB only")
    require(set(json.loads(inspect("container", pg, "{{json .NetworkSettings.Networks}}"))) == {network},
            "unexpected DB network")
    pred, candidate, driver = (p[k] for k in ("predecessor", "candidate", "driver"))
    pins = {ref: image_id(ref) for ref in (pred, candidate, driver)}
    require(pins[pred] != pins[candidate], "same binary")
    pg_id = inspect("container", pg, "{{.Id}}")

    def query(sql):
        return docker("exec", "-e", "PGOPTIONS=-c default_transaction_read_only=on", pg_id,
                      "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-U", p["role"], "-d", p["database"], "-c", sql)

    def history():
        return query("select version,checksum from ouf_udp.flyway_schema_history "
                     "where version is not null and success order by installed_rank")

    def v1():
        return int(query("select count(*) from ouf_udp.handoff_intake"))

    def denied():
        return query("""select not exists(select from ouf_udp.lot_current)
          and exists(select from ouf_udp.lot_profile where revoked)
          and exists(select from ouf_udp.lot_control where kind='withdrawal')
          and not exists(select from ouf_udp.lot_candidate where state in ('READY','WAITING'))
          and not exists(select from ouf_udp.lot_install_job where state='READY')
          and exists(select from ouf_udp.lot_delivery)
          and exists(select from ouf_udp.lot_generation)""") == "t"

    def run(ref, phase, settings, checks):
        cid = docker("run", "--pull=never", "--rm", "-d", "--network", network, "--name", p["app"],
                     "--env-file", p[settings], ref)
        try:
            require(inspect("container", cid, "{{.Image}}") == pins[ref], "running image mismatch")
            require(inspect("container", cid, "{{.Config.Image}}") == ref, "wrong reference")
            for _ in range(90):
                if inspect("container", cid, "{{.State.Running}}") == "true":
                    state = inspect("container", cid, "{{if .State.Health}}{{.State.Health.Status}}{{else}}driver{{end}}")
                    if state in ("healthy", "driver"):
                        break
                time.sleep(1)
            else:
                raise RuntimeError("not ready")
            # The driver owns readiness, mTLS, native fixtures and authenticated API assertions.
            report = json.loads(docker("run", "--pull=never", "--rm", "--network", network,
                                       "--env-file", p["driverProfile"], driver, phase))
            require(all(report.get(k) is True for k in checks), "incomplete assertions for " + phase)
            require(inspect("container", pg, "{{.Id}}") == pg_id, "DB replaced")
            print(json.dumps(dict(phase=phase, image=ref, imageId=pins[ref], checks=checks)))
        finally:
            docker("stop", cid)

    require(query("select to_regnamespace('ouf_udp') is null") == "t", "fresh fixture required")
    run(pred, "seed-v1", "predecessorProfile", ["read", "write", "retry", "denied"])
    before, initial = history(), v1()
    require(initial > 0 and before.splitlines()[-1].split("|")[0] == str(p["previousSchema"]), "bad baseline")
    db = Path(__file__).resolve().parents[1] / "src/main/resources/db"
    expected = migration_history(db)
    require(before.splitlines() == expected[:int(p["previousSchema"])], "predecessor history drift")
    require(int(p["previousSchema"]) < 50, "expected predecessor before lot exchange")
    run(candidate, "candidate", "candidateProfile",
        ["read", "write", "retry", "v2Ack", "visible", "withdrawn", "admissionStopped", "drained", "denied"])
    expanded, written = history(), v1()
    verify_candidate_history(expanded, db)
    require(written > initial and denied(), "candidate not isolated")
    require(query("select exists(select from ouf_udp.lot_v62 where applies) "
                  "and exists(select from ouf_udp.lot_install_job where state='INSTALLED')") == "t",
            "candidate did not exercise V50")
    run(candidate, "restart-candidate", "candidateProfile",
        ["read", "retry", "denied", "withdrawn", "drained", "bothFlywayLocations"])
    require(history() == expanded and denied(), "candidate restart mismatch")
    written = v1()
    run(pred, "return-v1", "predecessorProfile", ["read", "write", "retry", "denied", "noFlatReplay"])
    require(history() == expanded and v1() > written and denied(), "return mismatch")
    print("SYNTHETIC_RETURN_VERIFIED")


if __name__ == "__main__":
    main()
