import argparse
import hashlib
import json
import zipfile
from pathlib import Path
from pyiceberg.catalog import load_catalog

parser=argparse.ArgumentParser()
parser.add_argument('--run',type=Path,required=True)
parser.add_argument('--archive',type=Path)
args=parser.parse_args()
root=args.run.resolve()
status=json.loads((root/'status.json').read_text())
assert status['state']=='PASS'
manifest=json.loads((root/'manifest.json').read_text())
archive_path=args.archive or Path(str(root)+'-tables.zip')
with zipfile.ZipFile(archive_path) as archive:
    assert archive.testzip() is None
    for name,digest in manifest.items():
        with (root/name).open('rb') as stream:
            assert hashlib.file_digest(stream,'sha256').hexdigest()==digest,name
        with archive.open(name) as stream:
            assert hashlib.file_digest(stream,'sha256').hexdigest()==digest,name
catalog=load_catalog('local',type='sql',uri=f'sqlite:///{root / "catalog.db"}',warehouse=(root/'warehouse').as_uri())
counts={}
for name in ('bronze.vacancies','silver.vacancies','gold.stacks'):
    table=catalog.load_table(name)
    counts[name]=table.scan().count()
gold=catalog.load_table('gold.stacks')
old=gold.snapshot_by_name('hw3').snapshot_id
assert gold.scan(snapshot_id=old).count()==counts['gold.stacks']
assert old!=gold.current_snapshot().snapshot_id
catalog.engine.dispose()
with archive_path.open('rb') as stream:
    archive_sha=hashlib.file_digest(stream,'sha256').hexdigest()
print(json.dumps({'verified':True,'synthetic':status['synthetic'],'files_verified':len(manifest),'rows':counts,
                  'hw3_snapshot':old,'archive_bytes':archive_path.stat().st_size,'archive_sha256':archive_sha}))
