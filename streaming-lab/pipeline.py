import os, json, time, sys
from pathlib import Path
from datetime import datetime, timezone
from confluent_kafka import Producer, Consumer, TopicPartition
from jsonschema import Draft202012Validator, FormatChecker
from rules import decide, select

broker = {"bootstrap.servers":"kafka:9092"}
run = os.environ["RUN_ID"]
test = os.environ["TEST_ID"]
out = Path("/results")/test
target = "gold.answers_"+test
validators = {t:Draft202012Validator(json.loads(Path(t+".json").read_text()),format_checker=FormatChecker())
              for t in ("vacancies","answers")}

def now():
    return datetime.now(timezone.utc).isoformat()

def db():
    from pyiceberg.catalog import load_catalog
    base = Path("/runs")/run
    if not (base/"catalog.db").is_file():
        raise FileNotFoundError(base)
    return load_catalog("local",type="sql",uri=f"sqlite:///{base}/catalog.db",warehouse=(base/"warehouse").as_uri())

def prepare():
    import pyarrow as pa
    cat = db()
    silver = cat.load_table("silver.vacancies")
    rows = silver.scan(selected_fields=("published_date","vacancy_id","name","description","role")).to_arrow().to_pylist()
    if not all(r["role"].strip().lower()=="devops-инженер" for r in rows):
        raise ValueError("Wrong segment")
    batch = select(rows)
    for r in batch:
        validators["vacancies"].validate(dict(r,sent_at=now()))
    info = dict(snapshot=silver.current_snapshot().snapshot_id, rows=len(rows), ids=[r["vacancy_id"] for r in batch])
    (out/"selection.json").write_text(json.dumps(info,indent=2))
    cat.create_table(target,schema=pa.schema([(k,pa.int64() if k=="vacancy_id" else pa.string())
                       for k in validators["answers"].schema["required"]]))
    return batch

def sender():
    return Producer({**broker,"enable.idempotence":True,"acks":"all","message.timeout.ms":30000,"linger.ms":0})

def send(p,topic,row):
    validators[topic].validate(row)
    errors = []
    p.produce(topic,key=str(row["vacancy_id"]),value=json.dumps(row,ensure_ascii=False).encode(),
              on_delivery=lambda err,msg: errors.append(str(err)) if err else None)
    if p.flush(35) or errors:
        raise RuntimeError(errors)

def produce(batch):
    p = sender()
    with (out/"producer.log").open("w") as log:
        for i,r in enumerate(batch):
            sent = now()
            send(p,"vacancies",dict(r,sent_at=sent))
            print(sent,i,r["vacancy_id"],file=log,flush=True)

def reader(group):
    return Consumer({**broker,"group.id":group,"enable.auto.commit":False,
                     "auto.offset.reset":"earliest","session.timeout.ms":10000})

def worker(mode):
    decision = mode=="decision"
    topic = "vacancies" if decision else "answers"
    if decision:
        p = sender()
    else:
        import pyarrow as pa
        table = db().load_table(target)
        seen = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
        schema = pa.schema([(k,pa.int64() if k=="vacancy_id" else pa.string()) for k in validators["answers"].schema["required"]])
    c = reader(mode)
    c.subscribe([topic])
    try:
        while True:
            msg = c.poll(2)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            row = json.loads(msg.value())
            validators[topic].validate(row)
            uid = row["vacancy_id"]
            print(now(),"read",msg.offset(),uid,flush=True)
            if decision:
                time.sleep(1)
                grade,fmt = decide(row["name"],row["description"])
                send(p,"answers",dict(vacancy_id=uid,grade=grade,work_format=fmt,
                                       model="regex-devops-v1",answered_at=now()))
            elif uid not in seen:
                table.append(pa.Table.from_pylist([row],schema=schema))
                seen.add(uid)
            else:
                print(now(),"replay",uid,flush=True)
            c.commit(message=msg,asynchronous=False)
            print(now(),"committed",msg.offset()+1,uid,flush=True)
            if decision and msg.offset()==149 or not decision and len(seen)==150:
                return
    finally:
        c.close()

if __name__=="__main__":
    worker(sys.argv[1])
