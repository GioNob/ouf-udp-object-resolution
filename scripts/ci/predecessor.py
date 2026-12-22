"""D-130: preserve and restore the original UDP Actions ZIP without executing it."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


class Predecessor:
    def __init__(self, repo, sha, directory):
        require(re.fullmatch('[0-9a-f]{40}', sha), 'Invalid revision')
        self.repo, self.sha, self.directory = repo, sha, directory
        self.tag = f'predecessor/udp-{sha[:7]}'

    def api(self, path, *, optional=False, output=None):
        result = subprocess.run(['gh', 'api', f'repos/{self.repo}/{path}'],
                                stdout=output or subprocess.PIPE, stderr=subprocess.PIPE)
        if optional and result.returncode and b'(HTTP 404)' in result.stderr:
            return None
        result.check_returncode()
        if output is None:
            return json.loads(result.stdout)

    def release(self, *args):
        subprocess.run(['gh', 'release', *args, '-R', self.repo], check=True)

    def lookup(self):
        info = self.api(f'releases/tags/{self.tag}', optional=True)
        if info is None:
            return None
        body = info['body'].replace('\r', '')
        require(info['prerelease'] and not info['draft'] and
                f'- commit: {self.sha}' in body.splitlines(), 'Unexpected release or tag collision')
        run = re.search(r'^- run: ([0-9]+)$', body, re.M)[1]
        checksum = re.search(r'^- SHA-256 zip: ([a-f0-9]{64})$', body, re.M)[1]
        name = f'udp-governed-image-{run}.zip'
        images = [a for a in info['assets'] if a['name'].startswith('udp-governed-image-')]
        if images:
            require(len(images) == 1 and images[0]['name'] == name and
                    images[0]['state'] == 'uploaded', 'Unexpected or incomplete asset')
        return run, checksum, bool(images)

    def artifact(self, run):
        name = f'udp-governed-image-{run}'
        data = self.api(f'actions/runs/{run}/artifacts?name={name}')
        if data['total_count'] == 0:
            return None
        require(data['total_count'] == 1, 'Ambiguous artifact')
        item, = data['artifacts']
        source = item['workflow_run']
        require(item['name'] == name and not item['expired'] and str(source['id']) == run and
                source['head_sha'] == self.sha and source['head_branch'] == 'main',
                'Expired or unrelated artifact')
        path = self.directory / (name + '.zip')
        with path.open('wb') as out:
            self.api(f"actions/artifacts/{item['id']}/zip", output=out)
        checksum = digest(path)
        require(item['digest'] == 'sha256:' + checksum, 'Actions digest mismatch')
        return path, item['id'], checksum

    def verify_image(self, path, run):
        archive = self.directory / 'image.tar.gz'
        with zipfile.ZipFile(path) as z:
            manifest = json.loads(z.read('manifest.json'))
            expected = dict(schema='ouf.udp-tested-image.v1', repository=self.repo,
                            workflowRunId=run, reviewedSourceCommit=self.sha, testedCommit=self.sha,
                            imageRevisionLabel=self.sha, imageTag='ouf-udp:' + self.sha,
                            archiveName=archive.name)
            require(expected.items() <= manifest.items() and
                    re.fullmatch('sha256:[0-9a-f]{64}', manifest['imageId']), 'Invalid image manifest')
            with z.open(archive.name) as src, archive.open('wb') as dst:
                shutil.copyfileobj(src, dst)
            require(archive.stat().st_size == manifest['archiveBytes'] and
                    digest(archive) == manifest['archiveSha256'], 'Invalid image archive')
        # docker save uses either classic <digest>.json or an OCI blob.
        config = manifest['imageId'].split(':')[1]
        found = False
        with tarfile.open(archive, 'r|gz') as tar:
            for member in tar:
                if member.name in (config + '.json', 'blobs/sha256/' + config):
                    require(member.isfile() and member.size <= 16 * 1024 * 1024, 'Invalid config')
                    raw = tar.extractfile(member).read()
                    require(hashlib.sha256(raw).hexdigest() == config, 'Image ID mismatch')
                    found = True
                    break
        require(found, 'Missing image configuration')
        return archive, manifest['imageId']

    def readback(self, run, checksum):
        name = f'udp-governed-image-{run}.zip'
        folder = self.directory / 'readback'
        folder.mkdir()
        self.release('download', self.tag, '-p', name, '-D', str(folder))
        path = folder / name
        require(digest(path) == checksum, 'Release SHA-256 mismatch')
        return self.verify_image(path, run)

    def publish(self, run):
        require(run.isdecimal(), 'Invalid run')
        artifact = self.artifact(run)
        require(artifact, 'Missing governed image')
        path, identifier, checksum = artifact
        existing = self.lookup()
        if existing:
            require(existing[:2] == (run, checksum), 'Predecessor collision')
            if existing[2]:
                self.readback(run, checksum)
                print('GIA_PRESENTE', self.tag, checksum)
                return
        _, image = self.verify_image(path, run)
        if not existing:
            notes = self.directory / 'notes.md'
            notes.write_text(f"""Immagine predecessore conservata (D-130).

- commit: {self.sha}
- run: {run}
- artefatto: {identifier} ({path.stem})
- SHA-256 zip: {checksum}
- digest Actions: sha256:{checksum}
- image ID: {image}
""", encoding='utf-8')
            self.release('create', self.tag, '--target', self.sha, '--prerelease', '--latest=false',
                         '--title', self.tag, '--notes-file', str(notes))
        self.release('upload', self.tag, str(path))
        self.readback(run, checksum)
        print('CONSERVATO', self.tag, path.name, checksum)

    def restore(self):
        existing = self.lookup()
        if existing and existing[2]:
            return self.readback(*existing[:2])
        if existing:
            runs = [existing[0]]
        else:
            query = f'branch=main&head_sha={self.sha}&status=success&per_page=100'
            data = self.api('actions/workflows/module-ci.yml/runs?' + query)
            runs = [str(r['id']) for r in data['workflow_runs']
                    if r['event'] in ('push', 'workflow_dispatch') and
                    r['head_repository']['full_name'] == self.repo]
        for run in runs:
            artifact = self.artifact(run)
            if artifact:
                require(not existing or existing[1] == artifact[2], 'Release digest mismatch')
                return self.verify_image(artifact[0], run)
        require(not existing, 'Missing recorded artifact')
        return None


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as work:
        action, revision, *args = sys.argv[1:]
        client = Predecessor(os.environ['GITHUB_REPOSITORY'], revision, Path(work))
        if action == 'publish':
            client.publish(*args)
        elif action == 'restore':
            result = client.restore()
            if result is None:
                sys.exit(10)
            archive, image = result
            subprocess.run(['docker', 'load', '-i', str(archive)], check=True)
            actual = subprocess.check_output(['docker', 'image', 'inspect', 'ouf-udp:' + revision,
                                              '--format', '{{.Id}}'], text=True).strip()
            require(actual == image, 'Loaded image ID mismatch')
            subprocess.run(['docker', 'tag', image, 'udp-return:' + revision], check=True)
        else:
            sys.exit('Unknown action')
