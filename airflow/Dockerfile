FROM bitnami/spark:3.5.0 AS spark-base
FROM apache/airflow:2.8.0-python3.10

USER root
# Copia Java e Spark da base do bitnami
COPY --from=spark-base /opt/bitnami/java /opt/bitnami/java
COPY --from=spark-base /opt/bitnami/spark /opt/spark

ENV JAVA_HOME=/opt/bitnami/java
ENV SPARK_HOME=/opt/spark
ENV PATH="${PATH}:${JAVA_HOME}/bin:${SPARK_HOME}/bin:${SPARK_HOME}/sbin"

# Diretório onde o JAR Scala será montado via volume
RUN mkdir -p /opt/spark-app && chown -R airflow:root /opt/spark-app

# Instala apenas se necessário para outras ferramentas
RUN mkdir -p /var/lib/apt/lists/partial && \
    apt-get update && \
    apt-get install -y --no-install-recommends procps wget && \
    rm -rf /var/lib/apt/lists/*

USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Se optar por baixar JARs manualmente, mantenha este bloco;
# caso contrário, comente ou remova e use `packages` no DAG.
# RUN cd /opt/spark/jars && \
#     wget -q https://jdbc.postgresql.org/download/postgresql-42.6.0.jar && \
#     wget -q https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.0.0/delta-spark_2.12-3.0.0.jar && \
#     wget -q https://repo1.maven.org/maven2/io/delta/delta-storage/3.0.0/delta-storage-3.0.0.jar && \
#     wget -q https://repo1.maven.org/maven2/org/antlr/antlr4-runtime/4.9.3/antlr4-runtime-4.9.3.jar



COPY init-airflow.sh /opt/airflow/init-airflow.sh
