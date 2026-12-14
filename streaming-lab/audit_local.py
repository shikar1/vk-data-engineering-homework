import sys,csv,json,sqlite3
from pathlib import Path
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.serializers import FromInputFile
from rules import select

folder=Path(sys.argv[1])
run=sys.argv[2] if len(sys.argv)>2 else "20261209-051151-212"
base=Path("../lakehouse-lab/runs").resolve()
def local(uri):
    return base/uri.split("/runs/")[1]
class Reader(PyArrowFileIO):
    def new_input(self,location):
        return super().new_input("../"+local(location).relative_to(Path.cwd().parent).as_posix())
db=sqlite3.connect((base/run/"catalog.db").as_uri()+"?mode=ro",uri=True)
def read(ns,table,cols=None):
    uri,=db.execute("SELECT metadata_location FROM iceberg_tables WHERE table_namespace=? AND table_name=?",(ns,table)).fetchone()
    io=Reader()
    snap=FromInputFile.table_metadata(io.new_input(uri)).current_snapshot()
    rows=[]
    for m in snap.manifests(io):
        for e in m.fetch_manifest_entry(io,discard_deleted=True):
            assert e.data_file.content==0
            rows.extend(pq.ParquetFile(local(e.data_file.file_path)).read(columns=cols).to_pylist())
    print(ns,table,snap.snapshot_id,len(rows))
    return rows
source=read("silver","vacancies",["published_date","vacancy_id","name","description","role"])
assert all(r["role"].strip().lower()=="devops-инженер" for r in source)
ids=[r["vacancy_id"] for r in select(source)]
assert ids==json.loads((folder/"selection.json").read_text())["ids"]
rows=read("gold","answers_"+folder.name)
if (folder/"answers.csv").exists():
    with (folder/"answers.csv").open(encoding="utf-8-sig",newline="") as f:
        exported=[dict(r,vacancy_id=int(r["vacancy_id"])) for r in csv.DictReader(f)]
    assert sorted(rows,key=lambda r:r["vacancy_id"])==exported
    assert sorted(ids)==[r["vacancy_id"] for r in exported]
    print("PASS: all columns, all IDs")
else:
    print("No CSV yet")
