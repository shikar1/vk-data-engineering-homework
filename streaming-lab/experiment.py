import csv
import subprocess
from collections import Counter
from pipeline import *

children = []

def start(role, suffix=""):
    with (out/(role+suffix+".log")).open("w") as log:
        proc = subprocess.Popen([sys.executable,"-u","pipeline.py",role],stdout=log,stderr=subprocess.STDOUT)
    children.append(proc)
    return proc

def first_offset(name):
    for line in (out/name).read_text().splitlines():
        if " read " in line:
            return int(line.split()[2])
    raise RuntimeError(name)

def experiment():
    out.mkdir(exist_ok=False)
    batch = prepare()
    produce(batch)
    observer = reader("decision")
    tp = TopicPartition("vacancies",0)
    def offset():
        return max(0,observer.committed([tp],timeout=10)[0].offset)
    high = observer.get_watermark_offsets(tp,timeout=10)[1]
    if high != 150:
        raise RuntimeError("Expected a fresh broker")
    sink = start("sink")
    begin = time.monotonic()
    model = start("decision","1")
    metrics = (out/"lag.csv").open("w",newline="")
    writer = csv.writer(metrics)
    writer.writerow(["utc","elapsed_s","stage","committed","lag","iceberg_rows","remaining_to_iceberg"])
    table = db().load_table(target)
    def sample(stage):
        pos = offset()
        n = table.refresh().scan().count()
        elapsed = time.monotonic()-begin
        writer.writerow([now(),round(elapsed,3),stage,pos,high-pos,n,high-n])
        metrics.flush()
        print(now(),stage,pos,high-pos,n,flush=True)
        if elapsed>900 or sink.poll() not in (0,None):
            raise RuntimeError("Timeout or sink failure")
        return pos,n
    while sample("before")[0]<75:
        if model.poll() is not None:
            raise RuntimeError("See decision1.log")
        time.sleep(0.35)
    model.kill()
    model.wait()
    stopped = time.monotonic()
    saved,_ = sample("killed")
    if not 70<=saved<=80:
        raise RuntimeError("Unexpected checkpoint")
    while time.monotonic()-stopped<120:
        time.sleep(min(10,max(0,120-(time.monotonic()-stopped))))
        if sample("pause")[0]!=saved:
            raise RuntimeError("Offset changed during pause")
    model = start("decision","2")
    pause = time.monotonic()-stopped
    while True:
        pos,n = sample("after")
        if pos==high:
            break
        if model.poll() not in (None,0):
            raise RuntimeError("See decision2.log")
        time.sleep(1)
    duration = time.monotonic()-begin
    if model.wait(timeout=30) or sink.wait(timeout=120):
        raise RuntimeError("Worker failed")
    final,n = sample("done")
    metrics.close()
    resumed = first_offset("decision2.log")
    if first_offset("decision1.log")!=0 or resumed!=saved or final!=150:
        raise RuntimeError("Restart verification failed")
    rows = table.refresh().scan().to_arrow().to_pylist()
    expected = Counter(r["vacancy_id"] for r in batch)
    actual = Counter(r["vacancy_id"] for r in rows)
    checks = dict(missing=list((expected-actual).elements()),extra=list((actual-expected).elements()),
                  duplicates=[k for k,v in actual.items() if v>1],count=len(rows),unique=len(actual))
    (out/"checks.json").write_text(json.dumps(checks,indent=2))
    if actual!=expected:
        raise RuntimeError(checks)
    with (out/"answers.csv").open("w",encoding="utf-8",newline="") as f:
        w = csv.DictWriter(f,fieldnames=validators["answers"].schema["required"])
        w.writeheader()
        for row in sorted(rows,key=lambda r:r["vacancy_id"]):
            validators["answers"].validate(row)
            w.writerow(row)
    sent_answers = observer.get_watermark_offsets(TopicPartition("answers",0),timeout=10)[1]
    observer.close()
    info = json.loads((out/"selection.json").read_text())
    (out/"report.md").write_text(f"""# Потоковая обработка вакансий DevOps

## Данные и метод
В каталоге {run} прочитано {info['rows']} строк silver.vacancies, снимок {info['snapshot']}.
Сортировка по published_date и числовому vacancy_id по убыванию, затем удаление точных
повторов description и отбор первых 150 записей. Таблица результатов — {target}.

Для запуска на CPU выбран regex-devops-v1. На каждую вакансию добавлена пауза 1 с.
Правила учитывают русские окончания и английские синонимы. Для грейда приоритет у названия,
для формата — у явного гибрида, затем удалённой работы. При отсутствии признаков
возвращаются unknown и «не указано». Упоминание офиса компании может дать ложное
срабатывание. Проверка 20 длинных описаний и нарезка не проводились, поскольку
регулярные выражения просматривают весь текст без ограничения контекста.

## Скорость и отставание
От запуска decision до наблюдения последнего подтверждения прошло {duration:.2f} с.
Средняя скорость с остановкой — {9000/duration:.2f} вакансий/мин,
за вычетом паузы — {9000/(duration-pause):.2f} вакансий/мин.
Начальный лаг группы decision составил 150, при остановке {150-saved}, в конце {150-final}.
В lag.csv приведены разность конечного и подтверждённого offset и отдельно число
вакансий, ещё не записанных в Iceberg. Замеры выполняются последовательно.

## Остановка и контроль
После SIGKILL подтверждённый offset составил {saved}. За {pause:.2f} с паузы он
не изменился. После запуска та же группа впервые прочитала offset {resumed}
(см. decision2.log). Нумерация начинается с нуля.
В answers опубликовано {sent_answers} сообщений. Повторных публикаций сверх 150 — {sent_answers-150}.
При остановке между публикацией и commit возможна повторная доставка.
Единственный sink проверяет ID перед добавлением и подтверждает сообщение после записи.
В Iceberg {len(rows)} строк, {len(actual)} уникальных ID. Пропусков, лишних ID и дублей нет.
Проверены все ID относительно selection.json. Файл answers.csv выгружен из Iceberg.
""",encoding="utf8")
    print("PASS",out)

if __name__=="__main__":
    try:
        experiment()
    finally:
        for proc in children:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
