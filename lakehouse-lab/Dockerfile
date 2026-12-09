FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless fonts-dejavu-core curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN mkdir -p /opt/jars && curl -fL --retry 3 https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.8.1/iceberg-spark-runtime-3.5_2.12-1.8.1.jar -o /opt/jars/iceberg.jar
ENV ICEBERG_JAR=/opt/jars/iceberg.jar SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=python
COPY . .
CMD ["python", "pipeline.py", "--help"]
