FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir 'pyiceberg[sql-sqlite,pyarrow]==0.10.0' pyarrow==19.0.1 confluent-kafka==2.8.2 'jsonschema[format]==4.23.0'
COPY *.py *.json ./
CMD ["python","-u","experiment.py"]
