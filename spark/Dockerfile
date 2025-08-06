FROM bitnami/spark:3.5.0

# Mudar para root para instalar dependências
USER root

# Instalar ferramentas necessárias
RUN install_packages wget curl ca-certificates procps

# Instalar SBT
ENV SBT_VERSION=1.9.7
RUN cd /tmp && \
    wget https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz && \
    tar xzf sbt-${SBT_VERSION}.tgz && \
    mv sbt /usr/local/ && \
    ln -s /usr/local/sbt/bin/sbt /usr/local/bin/sbt && \
    rm -rf /tmp/*

# Baixar JARs necessários com verificação
RUN cd /opt/bitnami/spark/jars && \
    echo "Baixando PostgreSQL driver..." && \
    wget -q --timeout=60 --tries=3 https://jdbc.postgresql.org/download/postgresql-42.6.0.jar && \
    echo "Baixando Delta Spark..." && \
    wget -q --timeout=60 --tries=3 https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.0.0/delta-spark_2.12-3.0.0.jar && \
    echo "Baixando Delta Storage..." && \
    wget -q --timeout=60 --tries=3 https://repo1.maven.org/maven2/io/delta/delta-storage/3.0.0/delta-storage-3.0.0.jar && \
    echo "Baixando ANTLR Runtime..." && \
    wget -q --timeout=60 --tries=3 https://repo1.maven.org/maven2/org/antlr/antlr4-runtime/4.9.3/antlr4-runtime-4.9.3.jar && \
    echo "Baixando Checker Qual..." && \
    wget -q --timeout=60 --tries=3 https://repo1.maven.org/maven2/org/checkerframework/checker-qual/3.31.0/checker-qual-3.31.0.jar && \
    chmod 644 *.jar && \
    echo "Verificando JARs baixados:" && \
    ls -la *.jar && \
    echo "Verificando se JARs não estão corrompidos:" && \
    for jar in *.jar; do \
        if [ ! -s "$jar" ]; then \
            echo "ERRO: $jar está vazio ou corrompido!" && exit 1; \
        else \
            echo "OK: $jar ($(stat -c%s "$jar") bytes)"; \
        fi; \
    done

# Criar diretórios necessários
RUN mkdir -p /data/bronze /data/silver /data/gold /data/quality && \
    chmod -R 777 /data && \
    mkdir -p /app && \
    chmod -R 777 /app

# Copiar código fonte
COPY --chown=1001:root app /app

# Compilar a aplicação
WORKDIR /app
RUN sbt compile && \
    sbt package && \
    # Copiar JAR para local acessível pelo Airflow
    mkdir -p /opt/spark-app/target/scala-2.12 && \
    cp target/scala-2.12/*.jar /opt/spark-app/target/scala-2.12/ && \
    chmod -R 755 /opt/spark-app && \
    echo "JAR compilado:" && \
    ls -la /opt/spark-app/target/scala-2.12/

# Verificação final dos JARs
RUN echo "=== VERIFICAÇÃO FINAL DOS JARS ===" && \
    ls -la /opt/bitnami/spark/jars/ && \
    echo "Total de JARs:" && \
    ls -1 /opt/bitnami/spark/jars/*.jar | wc -l

# Voltar para o usuário padrão
USER 1001

WORKDIR /opt/bitnami/spark

# Manter o entrypoint padrão
ENTRYPOINT [ "/opt/bitnami/scripts/spark/entrypoint.sh" ]
CMD [ "/opt/bitnami/scripts/spark/run.sh" ]