FROM python:3.12-slim
RUN pip install --no-cache-dir 'boto3>=1.34,<2'
WORKDIR /app
COPY devops-lab/mapreduce.py /app/mapreduce.py
COPY devops-lab/results-20261021-165303-339/pairs.csv /app/reference-pairs.csv
COPY kubernetes-lab/worker.py /app/worker.py
ENV PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8
ENTRYPOINT ["python", "/app/worker.py"]
