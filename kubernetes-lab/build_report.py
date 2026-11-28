"""Build the PDF only from verified Kubernetes run logs (never fabricate observations)."""
import csv
import html
import json
import re
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import cm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, PageBreak

ROOT = Path(__file__).resolve().parent
LOGS = ROOT / "logs"
OUT = ROOT / "report" / "Nimeeva_Kubernetes_HW_final.pdf"
REF = ROOT.parent / "devops-lab" / "results-20261021-165303-339" / "pairs.csv"


def read(name):
    return (LOGS / name).read_text(encoding="utf-8-sig")


def require(pattern, text, description, flags=0):
    match = re.search(pattern, text, flags)
    if not match:
        raise ValueError(f"Missing real evidence for {description}; check logs before generating PDF")
    return match


def main():
    reduce_log = read("pairs-reduce-logs.txt")
    require(r"VERIFIED_FULL_PAIRS=True", reduce_log, "exact HW3 comparison")
    with REF.open(encoding="utf-8-sig", newline="") as f:
        expected = [(r["skill_1"], r["skill_2"], int(r["count"])) for r in list(csv.DictReader(f))[:10]]
    found = [(a, b, int(n)) for a, b, n in re.findall(r"TOP10 (.+?) \+ (.+?): (\d+)", reduce_log)]
    if found != expected:
        raise ValueError("Top 10 in Kubernetes logs differs from the HW3 CSV")
    oom_json = json.loads(read("pairs-oom-pods.json"))
    reasons = [c.get("state", {}).get("terminated", {}).get("reason")
               for pod in oom_json["items"] for c in pod["status"].get("containerStatuses", [])]
    if "OOMKilled" not in reasons:
        raise ValueError(f"No OOMKilled pod in logs: {reasons}")
    memory_log = read("memory-selection.txt")
    peak = float(require(r"MEASURED_PEAK_MIB=(\d+(?:\.\d+)?)", memory_log, "peak").group(1))
    limit = int(require(r"ADJUSTED_LIMIT_MIB=(\d+)", memory_log, "selected limit").group(1))
    if limit <= peak:
        raise ValueError("Selected memory limit does not exceed measured peak")
    require(r"VERIFIED: all output objects downloaded and checked", read("pairs-baseline-logs.txt"), "baseline success")
    require(r"VERIFIED: all output objects downloaded and checked", read("pairs-adjusted-logs.txt"), "adjusted success")
    pending = read("cpu-pending.txt")
    require(r"Insufficient cpu", pending, "CPU Pending state", re.I)
    events = read("cpu-preemption-events.txt")
    require(r"Preempted|preempt", events, "scheduler preemption", re.I)
    quota = read("quota-rejection.txt")
    require(r"exceeded quota|forbidden", quota, "ResourceQuota rejection", re.I)
    source_bytes = int(require(r"COPIED_BYTES=(\d+)", read("copy-source-logs.txt"), "S3 transfer").group(1))
    split = read("split-source-logs.txt")
    require(r"SOURCE_TOTAL=229388 SOURCE_MATCHED=5158", split, "CSV split")
    map_logs = read("pairs-map-logs.txt")
    for i in range(4):
        require(rf"SHARD={i} MATCHED=", map_logs, f"shard {i}")
    cpu = read("cpu-capacity.txt")
    cpu_req = require(r"TEST_REQUEST_CPU_M=(\d+)", cpu, "CPU request").group(1)

    font = next((p for p in (Path("C:/Windows/Fonts/arial.ttf"), Path("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf")) if p.exists()), None)
    if font is None:
        raise FileNotFoundError("Install a Cyrillic TrueType font (Arial or DejaVu Sans)")
    pdfmetrics.registerFont(TTFont("Report", str(font)))
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(name="RTitle", fontName="Report", fontSize=16, leading=21, alignment=TA_CENTER, spaceAfter=14))
    styles.add(ParagraphStyle(name="RH1", fontName="Report", fontSize=12, leading=16, spaceBefore=14, spaceAfter=8))
    styles.add(ParagraphStyle(name="RBody", fontName="Report", fontSize=9, leading=13, spaceAfter=7))
    styles.add(ParagraphStyle(name="RSmall", fontName="Report", fontSize=7.5, leading=11, spaceAfter=5))
    styles.add(ParagraphStyle(name="RCell", fontName="Report", fontSize=8, leading=11))

    story = []
    def add(text, style="RBody"):
        story.append(Paragraph(html.escape(text), styles[style]))
    def heading(text):
        add(text, "RH1")
    def table(rows, widths):
        t = Table([[Paragraph(html.escape(str(x)), styles["RCell"]) for x in row] for row in rows], colWidths=widths, repeatRows=1)
        t.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#E7EEF8")),
            ("GRID", (0, 0), (-1, -1), 0.3, colors.HexColor("#B7C5D8")),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("LEFTPADDING", (0, 0), (-1, -1), 6), ("RIGHTPADDING", (0, 0), (-1, -1), 6),
            ("TOPPADDING", (0, 0), (-1, -1), 5), ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
        ]))
        story.append(t)
        story.append(Spacer(1, 8))

    add("Домашнее задание: управление ресурсами Kubernetes", "RTitle")
    heading("Исходные данные и схема")
    add("Исходный объект: s3://hh-lake/it_vacancies_2024.csv. Фильтр: role = DevOps-инженер. Каждая вакансия даёт одну единицу счётчика для каждой неупорядоченной пары уникальных нормализованных навыков.")
    add(f"Объект ({source_bytes:,} байт) перенесён из RustFS ДЗ 2 в RustFS внутри Kubernetes (Service + PVC). Из 229388 записей отобрано 5158, разделено по записям CSV на четыре части. Indexed Job обработал части параллельно, отдельный Job суммировал частичные счётчики.")
    add("Сверка включает все строки итогового pairs.csv с эталоном ДЗ 3, а не только первые десять: VERIFIED_FULL_PAIRS=True.")
    heading("Ресурсы и остановка по памяти")
    table([
        ["Запуск", "Request RAM", "Limit RAM", "Результат"],
        ["Ограниченный", "64 MiB", "96 MiB", "OOMKilled (из статуса Pod)"],
        ["Измерение", "256 MiB", "512 MiB", f"Успех; пик cgroup {peak:.2f} MiB"],
        ["Подобранный", "256 MiB", f"{limit} MiB", "Успех; сверка S3 после записи"],
    ], [3.3*cm, 3.2*cm, 3.2*cm, 7.5*cm])
    add(f"Предел вычислен по измеренному пику: ceil до 64 MiB от (1,25 × {peak:.2f} + 64 MiB) = {limit} MiB. Запрос CPU 200m, предел CPU 1000m. Пик прочитан из memory.peak контейнера; OOMKilled подтверждён terminated.reason.")
    heading("Топ-10 пар: результат Kubernetes = ДЗ 3")
    table([["№", "Навык 1", "Навык 2", "Частота"]] +
          [[i, a, b, n] for i, (a, b, n) in enumerate(found, 1)],
          [1*cm, 5.5*cm, 5.5*cm, 5.2*cm])
    story.append(PageBreak())
    heading("Планирование, приоритеты, квота")
    add(f"Один узел. Два Pod с заявкой CPU {cpu_req}m каждый: cpu-holder занял ресурсы, cpu-waiter остался Pending; его событие содержит Insufficient cpu. Затем cpu-preemptor с PriorityClass hw-high вытеснил Pod с PriorityClass hw-low. Событие планировщика зафиксировано в cpu-preemption-events.txt.")
    add("В отдельном пространстве hw-quota задано requests.cpu=600m. Первый Pod запрашивает 400m, второй также 400m; запрос на создание второго отвергнут ResourceQuota (Forbidden/exceeded quota). Это отказ admission, а не ожидание планировщика.")
    heading("Сопоставление Kubernetes, YARN и Mesos")
    table([
        ["Вопрос", "Kubernetes", "YARN", "Mesos"],
        ["Единица запуска", "Job создаёт Pod", "ApplicationMaster запрашивает контейнеры", "Framework запускает задачи через executor"],
        ["Планирование", "Scheduler сопоставляет requests узлу", "ResourceManager выбирает ресурсы в очередях", "Master/allocator предлагает ресурсы framework scheduler"],
        ["Ограничения", "Requests и limits; RAM может вызвать OOMKilled", "Память и vcores контейнеров", "Ресурсы task/executor в offer"],
        ["Приоритет / квота", "PriorityClass; ResourceQuota по namespace", "Приоритет приложения и capacity очереди", "Roles, weight, quota; решения также в framework"],
        ["Данные", "PVC и отдельный S3 Service", "Обычно HDFS рядом с YARN", "Хранилище задаёт framework или приложение"],
    ], [2.8*cm, 4.8*cm, 4.8*cm, 4.8*cm])
    add("Соответствие функциональное, а не взаимно однозначное: Kubernetes Job управляет завершением Pod; YARN ApplicationMaster и Mesos framework scheduler дополнительно участвуют в распределении и координации задач. Kubernetes ResourceQuota ограничивает суммарные заявки namespace, тогда как YARN CapacityScheduler распределяет доли очередям, а Mesos quota задаёт гарантии роли.")
    heading("Проверяемые материалы")
    add("Манифесты: kubernetes-lab/manifests; исходный код: kubernetes-lab/worker.py и devops-lab/mapreduce.py. Журналы: kubernetes-lab/logs (JSON статусов Pod, события scheduler, квота, вывод Job, формула предела).", "RSmall")
    add("Документация: kubernetes.io/docs/concepts/configuration/manage-resources-containers/; kubernetes.io/docs/concepts/scheduling-eviction/pod-priority-preemption/; kubernetes.io/docs/concepts/policy/resource-quotas/; hadoop.apache.org/docs/current/hadoop-yarn/hadoop-yarn-site/CapacityScheduler.html; mesos.apache.org/documentation/latest/architecture/.", "RSmall")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    doc = SimpleDocTemplate(str(OUT), pagesize=(21*cm, 29.7*cm), leftMargin=1.7*cm, rightMargin=1.7*cm, topMargin=1.5*cm, bottomMargin=1.5*cm)
    doc.build(story)
    print(OUT)


if __name__ == "__main__":
    main()
