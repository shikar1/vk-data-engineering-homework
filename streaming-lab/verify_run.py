import csv,json,sys
from pathlib import Path
from collections import Counter
from datetime import datetime
folder=Path(sys.argv[1])
def read(name):
    return (folder/name).read_text(encoding="utf-8-sig").splitlines()
def events(name,kind):
    return [tuple(map(int,s.split()[2:4])) for s in read(name+".log") if len(s.split())>=4 and s.split()[1]==kind]
ids=json.loads((folder/"selection.json").read_text())["ids"]
assert len(ids)==len(set(ids))==150
assert [(int(s.split()[1]),int(s.split()[2])) for s in read("producer.log")]==list(enumerate(ids))
lag=list(csv.DictReader(read("lag.csv")))
stop=next(r for r in lag if r["stage"]=="killed")
saved=int(stop["committed"])
assert 70<=saved<=80
assert all(int(r["committed"])==saved for r in lag if r["stage"]=="pause")
assert float(next(r for r in lag if r["stage"]=="after")["elapsed_s"])-float(stop["elapsed_s"])>=119.9
assert events("decision2","read")[0]==(saved,ids[saved])
assert events("decision1","committed")+events("decision2","committed")==list(enumerate(ids,1))
assert lag[-1]["lag"]==lag[-1]["remaining_to_iceberg"]=="0"
records=csv.DictReader(read("answers.csv"))
schema=json.loads(Path("answers.json").read_text())
assert records.fieldnames==schema["required"]
rows=list(records)
assert Counter(int(r["vacancy_id"]) for r in rows)==Counter(ids)
for r in rows:
    for key in ["grade","work_format"]:
        assert r[key] in schema["properties"][key]["enum"]
    datetime.fromisoformat(r["answered_at"])
    assert r["model"]=="regex-devops-v1"
print("PASS",len(rows),saved,Counter(r["grade"] for r in rows),Counter(r["work_format"] for r in rows))
