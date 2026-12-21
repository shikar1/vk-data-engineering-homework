import csv
from pathlib import Path


def make(path):
    fields = ['vacancy_id', 'role', 'published_at', 'salary_from', 'salary_to', 'currency', 'gross', 'key_skills']
    rows = []
    for i in range(35):
        rows.append([str(i), 'DevOps-инженер', '2024-01-15T12:00:00+0300', str(100000+i*1000), '', 'RUR', 'false', ' Linux ; Docker ; Kubernetes;linux'])
    for i in range(12):
        rows.append([str(100+i), 'DevOps-инженер', '2024-02-20T12:00:00+0300', '200000', '', 'RUB', 'true', 'Linux;Terraform'])
    rows.extend([
        ['201', 'DevOps-инженер', '2024-02-01', '', '', 'RUR', 'false', 'Linux'],
        ['202', 'DevOps-инженер', '2024-02-01', '200000', '100000', 'RUR', 'false', 'Linux'],
        ['203', 'DevOps-инженер', '2099-01-01', '3000', '', 'RUR', 'false', 'Linux'],
        ['204', 'аналитик', '2024-01-01', '100000', '', 'RUR', 'false', 'SQL'],
    ])
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(fields)
        writer.writerows(rows)


if __name__ == '__main__':
    make(Path(__file__).resolve().parent / 'data/SYNTHETIC.csv')
