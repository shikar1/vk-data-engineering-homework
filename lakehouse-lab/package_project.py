import hashlib
import json
import zipfile
from pathlib import Path

root = Path(__file__).resolve().parent
repo = root.parent
target = repo.parent / 'Nimeeva_Batch_Lakehouse_PROJECT.zip'
files = [p for p in root.rglob('*') if p.is_file() and not ({'runs', 'restore-checks', 'data', '__pycache__', 'preview', 'preview-final', '.venv'} & set(p.relative_to(root).parts)) and p.name not in {'Nimeeva_Batch_Lakehouse_Status.pdf', 'build_report.py'}]
reference = repo / 'devops-lab'
for folder, manifest_name in (('results-20261021-165303-339', 'manifest.json'), ('salary-results-20261021-170808-263', 'completion.json')):
    manifest_path = reference / folder / manifest_name
    manifest = json.loads(manifest_path.read_text(encoding='utf-8-sig'))
    files.append(manifest_path)
    files.extend(reference / folder / name for name in manifest['files'])
files.extend(reference / name for name in ('README.md', 'mapreduce.py', 'analysis-source.sql', 'salary.sql', 'analysis_run.py'))
manifest = {}
with zipfile.ZipFile(target, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
    for path in sorted(set(files)):
        name = path.relative_to(repo).as_posix()
        payload = path.read_bytes()
        archive.writestr(name, payload)
        manifest[name] = hashlib.sha256(payload).hexdigest()
    archive.writestr('PROJECT_MANIFEST.json', json.dumps(manifest, ensure_ascii=False, indent=2))
with zipfile.ZipFile(target) as archive:
    assert archive.testzip() is None
    for name, digest in manifest.items():
        assert hashlib.sha256(archive.read(name)).hexdigest() == digest
print(json.dumps({'archive': str(target), 'files': len(manifest), 'bytes': target.stat().st_size,
                  'sha256': hashlib.sha256(target.read_bytes()).hexdigest(), 'verified': True}, ensure_ascii=False))
