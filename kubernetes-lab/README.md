# ДЗ: Kubernetes и ресурсы, вариант DevOps-инженер

Исходная программа ДЗ 3: `../devops-lab/mapreduce.py`. Источник ДЗ 2:
`s3://hh-lake/it_vacancies_2024.csv` в старом контейнере `rustfs-lab2`.
Эталон: `../devops-lab/results-20261021-165303-339/pairs.csv`.

## Что запускается

1. `Dockerfile` собирает образ с исходной программой и дополнительным обработчиком.
2. RustFS запускается в Kubernetes с постоянным томом 8 GiB. Задание
   `copy-source` потоково переносит исходный объект из старого RustFS в новый
   через S3 multipart upload. Оно проверяет размер копии.
3. `split-source` читает CSV по записям (корректно для кавычек и переводов строк
   внутри поля), отбирает DevOps-вакансии и записывает четыре отдельных CSV
   объекта в новый S3. `pairs-map` запускается как Indexed Job с четырьмя Pod.
   `pairs-reduce` суммирует счётчики и побайтно сверяет весь `pairs.csv` с ДЗ 3.
4. `pairs-oom` запускает **исходную программу ДЗ 3** с пределом 96 MiB.
   `pairs-baseline` измеряет пик `memory.peak` с пределом 512 MiB.
   `pairs-adjusted` получает предел по формуле `ceil64(1.25 × пик + 64 MiB)`.
5. Сценарий планирования создаёт `cpu-holder`, `cpu-waiter`, `cpu-preemptor`
   с заявкой CPU, вычисленной из свободной ёмкости единственного узла.
   `hw-quota` демонстрирует отказ второго Pod при превышении requests.cpu.

## Запуск в вашем PowerShell

В Docker Desktop включите **Linux containers** и **Kubernetes** с провижинером
**kubeadm** (один узел, локальный Docker image store). Дождитесь состояния Ready.
Проверьте, что на диске достаточно места для дополнительной копии исходного
объекта и PVC 8 GiB. Команды выполнять из корня репозитория:

```powershell
kubectl config use-context docker-desktop
kubectl get nodes
./kubernetes-lab/run.ps1 -Stage setup
./kubernetes-lab/run.ps1 -Stage workload
./kubernetes-lab/run.ps1 -Stage scheduling
python -m pip install reportlab
python ./kubernetes-lab/build_report.py
```

Если PowerShell запрещает запуск `.ps1`, используйте в **этом же окне**:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
```

`setup` читает ключи из `rustfs-lab2` и создаёт Kubernetes Secret, не записывая
их в репозиторий. Не сохраняйте вывод `docker inspect` и содержимое Secret.

Журналы появляются в `logs/`. Скрипт PDF **отказывается** создавать отчёт,
пока в журналах нет подтверждения каждого опыта: `OOMKilled`, измеренного пика,
успешного повторного запуска, совпадения всех пар, ожидания по CPU,
вытеснения и отказа квоты. Готовый файл будет в `report/`.

Проверенный запуск: [отчёт в PDF](report/Nimeeva_Kubernetes_HW_final.pdf). Полные
журналы собраны через `run.ps1 -Stage collect`; исходный файл перенесён
полностью (847619384 байта), все 20454 пары совпали с результатом ДЗ 3.

Если сценарий останавливается, сохраните сообщение ошибки и файлы `logs/`:
по ним можно исправить конкретную проблему, затем повторить нужный этап.
При повторном запуске `workload` старые Job удаляются, но PVC с данными
остаётся; перенос исходного CSV выполняется заново.

## Источники для сопоставления систем

- [Kubernetes: requests и limits](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/)
- [Kubernetes: приоритеты и вытеснение](https://kubernetes.io/docs/concepts/scheduling-eviction/pod-priority-preemption/)
- [Kubernetes: квоты](https://kubernetes.io/docs/concepts/policy/resource-quotas/)
- [YARN CapacityScheduler](https://hadoop.apache.org/docs/current/hadoop-yarn/hadoop-yarn-site/CapacityScheduler.html)
- [Mesos architecture](https://mesos.apache.org/documentation/latest/architecture/)
