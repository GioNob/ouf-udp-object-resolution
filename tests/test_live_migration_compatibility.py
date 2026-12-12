from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


class LiveMigrationCompatibilityTest(unittest.TestCase):
    def test_v48_requires_complete_unchanged_history(self):
        repository = Path(__file__).resolve().parents[1]
        migration_dir = Path("src/main/resources/db/migration")
        script = Path("scripts/ci/verify-live-migration-compatibility.py")
        with tempfile.TemporaryDirectory() as directory:
            fixture = Path(directory)
            shutil.copytree(repository / migration_dir, fixture / migration_dir)
            (fixture / script.parent).mkdir(parents=True)
            shutil.copy2(repository / script, fixture / script)
            command = [sys.executable, str(fixture / script)]

            v40 = fixture / migration_dir / "V40__identity_category_scope.sql"
            v41 = fixture / migration_dir / "V41__row_provenance_rollback.sql"
            v45 = fixture / migration_dir / "V45__api_delta_rev4.sql"
            v46 = fixture / migration_dir / "V46__api_property_retirement.sql"
            v47 = fixture / migration_dir / "V47__deferred_visibility.sql"
            v48 = fixture / migration_dir / "V48__lot_alignment.sql"
            complete = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(complete.returncode, 0, complete.stderr)
            self.assertIn("LATEST=V48", complete.stdout)

            for migration in (v40, v45, v46, v47, v48):
                with self.subTest(missing=migration.name):
                    content = migration.read_bytes()
                    migration.unlink()
                    gap = subprocess.run(command, capture_output=True, text=True)
                    self.assertEqual(gap.returncode, 1)
                    self.assertEqual(gap.stderr.strip(), "MIGRATION_SEQUENCE_INCOMPLETE")
                    migration.write_bytes(content)

            with v41.open("ab") as migration:
                migration.write(b"\n-- changed deployed migration\n")
            changed = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(changed.returncode, 1)
            self.assertEqual(changed.stderr.strip(), "DEPLOYED_MIGRATION_CHANGED=41")
