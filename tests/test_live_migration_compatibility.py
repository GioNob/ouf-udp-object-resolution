from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


class LiveMigrationCompatibilityTest(unittest.TestCase):
    def test_v41_requires_v40(self):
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
            v40.touch(exist_ok=True)
            complete = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(complete.returncode, 0, complete.stderr)

            v40.unlink()
            gap = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(gap.returncode, 1)
            self.assertEqual(gap.stderr.strip(), "MIGRATION_SEQUENCE_INCOMPLETE")
