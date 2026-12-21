import hashlib
import json
import shutil
import sys
from pathlib import Path

sys.path.insert(0, '/reference')
from mapreduce import S3

target = Path('/data/it_vacancies_2024.csv')
if target.exists():
    raise SystemExit('Refusing to overwrite an existing source file')
client = S3()
with client.request('HEAD', 'hh-lake', target.name) as response:
    expected = int(response.headers['Content-Length'])
    etag = response.headers.get('ETag')
partial = target.with_suffix('.partial')
with client.request('GET', 'hh-lake', target.name) as response, partial.open('wb') as stream:
    shutil.copyfileobj(response, stream, length=4*1024*1024)
if partial.stat().st_size != expected:
    raise ValueError('Incomplete download')
partial.rename(target)
with target.open('rb') as stream:
    digest = hashlib.file_digest(stream, 'sha256').hexdigest()
result = {'source': 's3://hh-lake/' + target.name, 'bytes': expected, 'etag': etag, 'sha256': digest}
(target.parent / 'source.json').write_text(json.dumps(result, indent=2), encoding='utf-8')
print(json.dumps(result))
