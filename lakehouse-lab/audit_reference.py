import json
from pathlib import Path
from verify import check_hashes, read_csv

root = Path(__file__).resolve().parent
reference = root.parent / 'devops-lab'
out = root / 'evidence'
out.mkdir(exist_ok=True)
hashes = check_hashes(reference)
(out / 'hw3_hashes.json').write_text(json.dumps(hashes, ensure_ascii=False, indent=2), encoding='utf-8')
tops = []
for size, name in ((1, 'skills'), (2, 'pairs'), (3, 'triples')):
    rows = read_csv(reference / 'results-20261021-165303-339' / (name + '.csv'))
    rows.sort(key=lambda r: (-int(r['count']), tuple(r[f'skill_{i}'] for i in range(1, size + 1))))
    for rank, r in enumerate(rows[:10], 1):
        tops.append({'size': size, 'rank': rank, 'stack': [r[f'skill_{i}'] for i in range(1, size + 1)], 'vacancies': int(r['count'])})
(out / 'hw3_previous_top10.json').write_text(json.dumps(tops, ensure_ascii=False, indent=2), encoding='utf-8')
print(json.dumps({'hw3_artifacts_sha256_verified':len(hashes),'previous_top10_rows':len(tops)}))
