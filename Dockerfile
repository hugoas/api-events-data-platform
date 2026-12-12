# syntax=docker/dockerfile:1
FROM eclipse-temurin:17-jre-jammy AS java

FROM apache/airflow:2.10.5-python3.11

USER root
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}" \
    PYTHONPATH=/opt/project \
    PYTHONDONTWRITEBYTECODE=1

RUN install -d -o airflow -g root -m 0775 /opt/pipeline-venv \
    /opt/airflow/lake/bronze /opt/airflow/lake/silver \
    /opt/airflow/lake/gold /opt/airflow/lake/serving \
    && chown airflow:root /opt/airflow/lake

ADD --checksum=sha256:088e187da689a347a6a8556dcb22318e3dfcfb995d807f5e2c19b4d0a7ee9499 \
    https://repo.maven.apache.org/maven2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar /opt/delta/delta-spark_2.12-3.2.1.jar
ADD --checksum=sha256:4dcc179fc4076bda5060a4038f979c53e1f5916cf04971e28f9441db390763c7 \
    https://repo.maven.apache.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar /opt/delta/delta-storage-3.2.1.jar
RUN chmod 0644 /opt/delta/*.jar

USER airflow
WORKDIR /opt/project
COPY requirements.txt ./
RUN python -m pip install --dry-run --constraint "${HOME}/constraints.txt" 'apache-airflow[postgres]==2.10.5' \
    && python -m pip check \
    && python -m venv /opt/pipeline-venv \
    && /opt/pipeline-venv/bin/python -m pip install --dry-run -r requirements.txt \
    && /opt/pipeline-venv/bin/python -m pip install --no-cache-dir -r requirements.txt \
    && /opt/pipeline-venv/bin/python -m pip check

# Spark already supplies these exact Scala and ANTLR runtime versions.
RUN spark_jars="$(/opt/pipeline-venv/bin/python -c 'import pathlib,pyspark; print(pathlib.Path(pyspark.__file__).parent / "jars")')" \
    && test -f "${spark_jars}/scala-library-2.12.18.jar" \
    && test -f "${spark_jars}/antlr4-runtime-4.9.3.jar" \
    && cp /opt/delta/*.jar "${spark_jars}/" \
    && java -version

COPY src ./src
COPY scripts/init_airflow.py ./scripts/init_airflow.py
COPY tests ./tests
COPY sql ./sql
