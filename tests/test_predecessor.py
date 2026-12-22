import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts/ci'))
from predecessor import Predecessor

SHA = 'a' * 40
REPO = 'owner/udp'
NAME = 'udp-governed-image-42'
TAG = 'predecessor/udp-aaaaaaa'


class WorkflowTests(unittest.TestCase):
    def test_publisher_matches_producer(self):
        workflows = Path(__file__).resolve().parents[1] / '.github/workflows'
        producer = (workflows / 'module-ci.yml').read_text(encoding='utf-8')
        publisher = (workflows / 'publish-predecessor.yml').read_text(encoding='utf-8')
        name = producer.splitlines()[0].removeprefix('name: ')
        self.assertIn(f"workflows: ['{name}']", publisher)
        self.assertIn('branches: [main]', publisher)
        self.assertIn("workflow_run.conclusion == 'success'", publisher)
        self.assertIn('workflow_run.head_repository.full_name == github.repository', publisher)
        self.assertIn('permissions: {}', publisher.split('jobs:')[0])
        self.assertIn('permissions: {actions: read, contents: write}', publisher.split('jobs:')[1])
        self.assertIn('runs-on: ubuntu-24.04', publisher)
        for line in publisher.splitlines():
            if 'uses:' in line:
                self.assertRegex(line, r'@[0-9a-f]{40}(?: |$)')
        self.assertIn('name: udp-governed-image-${{ github.run_id }}', producer)
        self.assertEqual(producer.count("|| github.ref == 'refs/heads/main'"), 2)


def sha(data):
    return hashlib.sha256(data).hexdigest()


class PredecessorTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.info = None
        self.asset = None
        self.calls = []
        self.status = 404
        self.corrupt = False
        config = b'{}'
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode='w:gz') as tar:
            entry = tarfile.TarInfo('blobs/sha256/' + sha(config))
            entry.size = len(config)
            tar.addfile(entry, io.BytesIO(config))
        self.archive = archive.getvalue()
        self.manifest = dict(schema='ouf.udp-tested-image.v1', repository=REPO,
                             reviewedSourceCommit=SHA, testedCommit=SHA, imageRevisionLabel=SHA,
                             imageTag='ouf-udp:' + SHA, workflowRunId='42', imageId='sha256:' + sha(config),
                             archiveName='image.tar.gz', archiveBytes=len(self.archive),
                             archiveSha256=sha(self.archive), flywayMigrations=[])
        self.item = dict(id=19, name=NAME, expired=False,
                         workflow_run=dict(id=42, head_sha=SHA, head_branch='main'))
        self.pack()
        mock = patch('predecessor.subprocess.run', side_effect=self.gh)
        mock.start()
        self.addCleanup(mock.stop)

    def pack(self):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, 'w') as z:
            z.writestr('manifest.json', json.dumps(self.manifest))
            z.writestr('image.tar.gz', self.archive)
        self.payload = buf.getvalue()
        self.item['digest'] = 'sha256:' + sha(self.payload)

    def client(self):
        return Predecessor(REPO, SHA, Path(tempfile.mkdtemp(dir=self.root)))

    def gh(self, cmd, **kwargs):
        self.assertEqual(cmd[0], 'gh')
        op = cmd[2]
        self.calls.append(op)
        if cmd[1] == 'api':
            path = op.removeprefix('repos/' + REPO + '/')
            if path == 'releases/tags/' + TAG:
                if not self.info:
                    return subprocess.CompletedProcess(cmd, 1, b'', f'(HTTP {self.status})'.encode())
                data = self.info
            elif path == 'actions/runs/42/artifacts?name=' + NAME:
                data = dict(total_count=1, artifacts=[self.item])
            elif path == 'actions/artifacts/19/zip':
                kwargs['stdout'].write(self.payload)
                data = None
            elif path.startswith('actions/workflows/module-ci.yml/runs?'):
                self.assertIn('head_sha=' + SHA, path)
                data = dict(workflow_runs=[dict(id=42, event='push', head_repository=dict(full_name=REPO))])
            else:
                self.fail(path)
            return subprocess.CompletedProcess(cmd, 0, json.dumps(data).encode(), b'')
        self.assertEqual(cmd[3], TAG)
        self.assertEqual(cmd[-2:], ['-R', REPO])
        if op == 'create':
            self.assertIn('--prerelease', cmd)
            self.assertIn('--latest=false', cmd)
            self.assertEqual(cmd[cmd.index('--target') + 1], SHA)
            body = Path(cmd[cmd.index('--notes-file') + 1]).read_text()
            self.info = dict(body=body, prerelease=True, draft=False, assets=[])
        elif op == 'upload':
            self.assertNotIn('--clobber', cmd)
            self.asset = Path(cmd[4]).read_bytes()
            self.info['assets'] = [dict(name=Path(cmd[4]).name, state='uploaded')]
        elif op == 'download':
            self.assertEqual(cmd[5], NAME + '.zip')
            (Path(cmd[7]) / cmd[5]).write_bytes(b'bad' if self.corrupt else self.asset)
        else:
            self.fail(op)

    def test_publish_idempotent_and_restore_without_actions(self):
        self.client().publish('42')
        self.assertEqual(self.payload, self.asset)
        self.assertIn(self.manifest['imageId'], self.info['body'])
        self.client().publish('42')
        self.assertEqual(self.calls.count('create'), 1)
        self.assertEqual(self.calls.count('upload'), 1)
        self.assertEqual(self.calls.count('download'), 2)
        self.calls.clear()
        archive, image = self.client().restore()
        self.assertEqual(archive.read_bytes(), self.archive)
        self.assertEqual(image, self.manifest['imageId'])
        self.assertFalse(any('/actions/' in c for c in self.calls))

    def test_collision(self):
        self.client().publish('42')
        self.asset = b'other'
        with self.assertRaisesRegex(ValueError, 'SHA-256'):
            self.client().publish('42')
        self.assertEqual(self.calls.count('upload'), 1)

    def test_invalid_actions_digest(self):
        self.item['digest'] = 'sha256:' + '0' * 64
        with self.assertRaisesRegex(ValueError, 'digest'):
            self.client().publish('42')
        self.assertNotIn('create', self.calls)

    def test_corrupt_readback_and_no_fallback(self):
        self.corrupt = True
        with self.assertRaisesRegex(ValueError, 'SHA-256'):
            self.client().publish('42')
        self.calls.clear()
        with self.assertRaisesRegex(ValueError, 'SHA-256'):
            self.client().restore()
        self.assertFalse(any('/actions/' in c for c in self.calls))

    def test_only_absence_allows_actions(self):
        self.status = 403
        with self.assertRaises(subprocess.CalledProcessError):
            self.client().restore()
        self.assertEqual(len(self.calls), 1)
        self.status = 404
        self.assertEqual(self.client().restore()[0].read_bytes(), self.archive)
        self.client().publish('42')
        self.info['assets'] = []
        self.assertEqual(self.client().restore()[0].read_bytes(), self.archive)
        self.client().publish('42')
        self.assertEqual(self.calls.count('create'), 1)

    def test_wrong_run_or_image(self):
        self.item['workflow_run']['id'] = 43
        with self.assertRaises(ValueError):
            self.client().publish('42')
        self.item['workflow_run']['id'] = 42
        self.manifest['imageId'] = 'sha256:' + '1' * 64
        self.pack()
        with self.assertRaisesRegex(ValueError, 'configuration'):
            self.client().publish('42')
        self.assertNotIn('create', self.calls)
