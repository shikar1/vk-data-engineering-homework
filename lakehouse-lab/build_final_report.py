import argparse
import json
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import SimpleDocTemplate, Paragraph, Table, TableStyle, PageBreak, Spacer

parser = argparse.ArgumentParser()
parser.add_argument('--run', type=Path, required=True)
args = parser.parse_args()
run = args.run.resolve()
root = Path(__file__).resolve().parent
def read(name):
    return json.loads((run / (name + '.json')).read_text(encoding='utf-8'))
status = read('status')
assert status['state'] == 'PASS' and not status['synthetic']
facts, quality, comp = read('facts'), read('quality'), read('hw3_comparison')
change, tops, totals = read('snapshot_comparison'), read('hw3_top10'), read('stack_totals')
font = next(p for p in (Path('C:/Windows/Fonts/arial.ttf'), Path('/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf')) if p.exists())
pdfmetrics.registerFont(TTFont('Body', str(font)))
styles = {name: ParagraphStyle(name, fontName='Body', fontSize=size, leading=leading, spaceAfter=8,
          textColor=colors.HexColor('#16324f') if name=='H' else colors.black)
          for name,size,leading in [('H',19,24),('B',10,15),('S',8,11)]}
story=[]
def p(text, style='B'):
    story.append(Paragraph(escape(str(text)), styles[style]))
def h(text):
    p(text,'H')
def table(rows,widths):
    t=Table([[Paragraph(escape(str(c)),styles['S']) for c in r] for r in rows],colWidths=widths,repeatRows=1,hAlign='LEFT')
    t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#e8eff5')),('VALIGN',(0,0),(-1,-1),'TOP'),
      ('BOTTOMPADDING',(0,0),(-1,-1),7),('TOPPADDING',(0,0),(-1,-1),7),('LINEBELOW',(0,0),(-1,-1),.3,colors.lightgrey)]))
    story.append(t)
    story.append(Spacer(1,10))
def money(value):
    return 'NULL' if value is None else f'{value:,.0f}'.replace(',',' ')
def page(title):
    story.append(PageBreak());h(title)

h('Пакетная обработка больших данных')
p('Нимеева Ангелина Борисовна | Вариант: DevOps-инженер')
p('Цель работы - перенести расчёт частот и медианных зарплат для отдельных навыков, их пар и троек из ДЗ3 в PySpark и организовать хранение исходных данных и результатов в Apache Iceberg.')
p('Использован файл it_vacancies_2024.csv: '+str(facts['bronze_rows'])+' ИТ-вакансий. Расчёты выполняются в локальном PySpark; каталог таблиц хранится в SQLite, запись и управление версиями выполняются через PyIceberg.')
table([['Слой','Реализация','Результат'],
       ['Bronze','Все исходные колонки сохранены строками. PyIceberg записывает данные в Parquet и создаёт метаданные Iceberg.',str(facts['bronze_rows'])+' строк'],
       ['Silver','PySpark отбирает сегмент, преобразует даты, числовые зарплаты и gross, очищает навыки и рассчитывает зарплату на руки. Партиционирование: month(published_date).',str(facts['selected_rows'])+' вакансий; 10 месячных партиций'],
       ['Gold','PySpark формирует стеки длиной 1, 2 и 3, считает число вакансий, число непустых зарплат и точную медиану.',str(facts['stack_rows'])+' стеков']], [60,325,125])
p('Во всех слоях созданы таблицы Iceberg. При чтении Bronze проверены количество записей и строковые типы всех колонок, при чтении Silver - сохранность количества отобранных вакансий.')
p('Результат сверки с ДЗ3: '+str(comp['frequency_differences'])+' различий частот и '+str(comp['compatible_salary_differences'])+' различий медиан при прежних правилах. При снижении порога с 30 до 10 зарплат стали доступны '+str(change['newly_visible_medians'])+' дополнительных медиан.')
p('Использованы PySpark '+facts['spark_version']+', PyIceberg 0.10.0, Arrow 19.0.1 и Iceberg Spark runtime 1.8.1. Spark работает в режиме local[2].')

page('Алгоритм и проверки качества')
p('Роль: точное равенство DevOps-инженер после strip/casefold. Единица наблюдения - строка CSV; повторные vacancy_id не удаляются. Навыки: разделение по ; или разбор списка, схлопывание пробелов, casefold, уникализация и сортировка. Стеки формируются Spark UDF на workers, groupBy и percentile(x,0.5) выполняются Spark. Для чётного числа зарплат используется среднее двух центральных значений.')
labels={'mandatory':('ID и роль','Проверка заполненности обязательных полей для идентификации записи и определения сегмента.'),
        'publication_date':('Дата','Распознавание даты и проверка, что она не позже '+facts['as_of']+'; выявляет ошибки датировки.'),
        'skills':('Навыки','Проверка формата списка и уникальности навыков, чтобы не искажать частоты сочетаний.'),
        'salary_bounds':('Границы','Исключение нечисловых, неположительных, бесконечных и перевёрнутых вилок, искажающих медиану.'),
        'salary_range':('Диапазон','Проверка суммы на руки в пределах 10000-2000000 руб. для выявления аномальных значений.'),
        'salary_basis':('Валюта/gross','Проверка валюты и налогового основания для сопоставимости зарплат.') }
table([['Проверка','Нарушений','Логика']] + [[labels[k][0],quality[k],labels[k][1]] for k in labels],[105,65,340])
p('Назначение каждой проверки пояснено в комментариях к коду. Флаги качества сохраняются в Silver. Неверный список навыков останавливает расчёт, неподходящая зарплата заменяется на NULL, ошибки дат и обязательных полей отмечаются флагами. Частоты вакансий сохраняются. У 4047 вакансий зарплата отсутствует; ещё 74 зарплаты исключены из рублёвой выборки из-за другой валюты.')
s=facts['salary_overview']
p('Зарплата определяется как середина вилки или единственная указанная граница. Для RUB/RUR суммы с gross=false сохраняются, с gross=true умножаются на '+str(facts['gross_net_factor'])+'. Коэффициент принят как учебное допущение; годовой доход и вычеты не учитываются. Для сверки отдельно повторён алгоритм ДЗ3, который учитывал только gross=false.')
table([['Зарплатная выборка','Наблюдений','Медиана, руб.'],['Прежнее правило ДЗ3',s['hw3_salary_count'],money(s['hw3_median'])],
       ['Новое правило',s['new_salary_count'],money(s['new_median'])]], [270,100,140])
p('В новой выборке '+str(s['converted_gross_rows'])+' пересчитанных gross-строк. Фильтр диапазона исключил '+str(quality['salary_range'])+' зарплат. Всего стеков с изменением числа зарплат или немаскированной медианы: '+str(comp['new_rule_differences'])+'. Различия объясняются новой зарплатной выборкой; совместимый расчёт совпал с ДЗ3.')

for size,label in ((1,'Топ-10 навыков'),(2,'Топ-10 пар'),(3,'Топ-10 троек')):
    page(label+' и сверка с ДЗ3')
    summary=next(r for r in totals if r['stack_size']==size)
    p('Уникальных сочетаний: '+str(summary['combinations'])+'; сумма частот: '+str(summary['occurrences'])+'. Рейтинг по частоте убыванию, при равенстве - лексикографически. Порядок и частоты топа совпали с ДЗ3; полная сверка также не выявила расхождений.')
    table([['Стек','Частота','n ДЗ3','Медиана ДЗ3','n новая','Медиана >=30']] +
          [[' + '.join(r['stack']),r['new_vacancies'],r['salary_count_hw3'],money(r['hw3_median']),r['salary_count_new'],money(r['median_at_30'])]
           for r in tops if r['size']==size],[210,48,42,70,50,90])
    p('n - количество непустых зарплат. Медианы приведены в рублях. В последнем столбце медиана выводится только при n >= 30; различия с ДЗ3 обусловлены включением пересчитанных gross-зарплат.')
    if size == 1:
        p('В исходном stack-salaries.csv медианы сохранялись без порога. Порог 20 в ДЗ3 относился к отдельному рейтингу эффектов навыков. Для этой работы использованы пороги 30 и 10 из условия задания. Полная сверка прежнего алгоритма выполнена по всем стекам, включая сочетания вне топ-10.')

page('Снапшоты, метка hw3 и Spark SQL')
snapshots=read('snapshots')
table([['Snapshot ID','Операция','Время UTC']]+[[snap['snapshot_id'],snap['operation'],snap['committed_at']] for snap in snapshots], [180,75,255])
p('Метка hw3 указывает на '+str(change['hw3'])+'. Текущая версия: '+str(change['current'])+'. Первая версия создаётся с порогом 30, затем PyIceberg overwrite сохраняет новую версию с порогом 10. Промежуточный delete и итоговый append созданы операцией overwrite; начальная версия сохранена тегом.')
table([['Проверка версий','Результат'],['Количество строк обеих версий',change['rows']],['Изменение частот',change['frequency_changes']],
       ['Изменение уже видимых медиан',change['existing_median_changes']],['Впервые видимая медиана (10 <= n < 30)',change['newly_visible_medians']]], [350,160])
p('Результаты запросов Spark SQL к обеим версиям витрины:')
old_sql={r['stack_size']:r for r in read('spark_sql_hw3')}
new_sql=read('spark_sql_current')
table([['Размер стека','Стеков','Медиан при 30','Медиан при 10']] +
      [[r['stack_size'],r['stacks'],old_sql[r['stack_size']]['with_median'],r['with_median']] for r in new_sql],[100,130,140,140])
p('Выбранное усложнение - работа с таблицами напрямую из Spark SQL. Оно позволяет проверить совместимость чтения Iceberg через Spark и PyIceberg. SQL использует источник iceberg и metadata-файл таблицы; старая версия выбирается по snapshot-id, полученному из метки hw3. Обе полные SQL-выборки совпали с PyIceberg по стекам, частотам, числу зарплат, медианам и порогам.')
p('Основная техническая сложность - согласовать версию таблицы при чтении двумя движками: SQL-представление привязано к конкретному metadata-файлу. После записи новой версии представления пересоздаются с актуальным путём; для прежней версии явно задаётся snapshot-id. Каталог SQLite остаётся единым каталогом записи PyIceberg.')

page('Партиционирование и материалы работы')
partitions=read('silver_partitions')
p('Silver разделён на '+str(len(partitions))+' партиций преобразованием month(published_date). Распределение записей получено из метаданных таблицы Iceberg:')
partitions.sort(key=lambda r:r['partition']['published_month_partition'])
table([['Месяц (Iceberg month)','Строк','Файлов']] + [[f"{1970+r['partition']['published_month_partition']//12}-{r['partition']['published_month_partition']%12+1:02d}",r['record_count'],r['file_count']] for r in partitions], [280,115,115])
p('Суммарно в партициях сохранены все 5158 вакансий сегмента. Партиционирование позволяет ограничивать чтение нужными месяцами публикации.')
p('К работе подготовлен архив 20261209-051151-212-tables.zip (213 МБ), содержащий каталог SQLite и таблицы Bronze, Silver и Gold. Проверено чтение таблиц после распаковки, включая версию с меткой hw3.')
table([['Материал в проекте','Содержание'],
       ['pipeline.py','Реализация слоёв, проверки качества и работа со снапшотами.'],
       ['evidence/real-run/hw3_top10.json','Топ-10 каждого разреза и сверка с ДЗ3.'],
       ['evidence/real-run/snapshots.json; refs.json; snapshot_comparison.json','История, метка hw3 и сравнение версий.'],
       ['evidence/real-run/queries.sql; spark_sql_plan.txt','Запросы Spark SQL и план чтения Iceberg.'],
       ['evidence/real-run/spark_sql_hw3.json; spark_sql_current.json','Результаты запросов к обеим версиям.']], [265,245])
p('Документация: py.iceberg.apache.org/api/; iceberg.apache.org/docs/1.8.1/spark-queries/.','S')

def footer(canvas,doc):
    canvas.setFont('Body',8);canvas.setFillColor(colors.grey)
    canvas.drawRightString(552,25,str(doc.page))
target=root/'report/nimeeva lab 8.pdf'
SimpleDocTemplate(str(target),pagesize=(595,842),leftMargin=42,rightMargin=42,topMargin=42,bottomMargin=45,
                  title='Пакетная обработка: DevOps Lakehouse',author='Нимеева Ангелина Борисовна').build(story,onFirstPage=footer,onLaterPages=footer)
print(target)
