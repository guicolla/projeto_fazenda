from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.task_group import TaskGroup
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'medallion_pipeline',
    default_args=default_args,
    description='Pipeline Medallion executando jobs Scala via spark-submit',
    schedule_interval='@daily',
    catchup=False,
    tags=['medallion', 'spark', 'scala']
)

# Verificação de saúde do PostgreSQL
check_postgres = PostgresOperator(
    task_id='check_postgres_health',
    postgres_conn_id='postgres_rural',
    sql="SELECT COUNT(*) FROM produtores;",
    dag=dag
)

# Configurações comuns do Spark
spark_conf = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
}

spark_jars = "/opt/bitnami/spark/jars/postgresql-42.6.0.jar,/opt/bitnami/spark/jars/delta-spark_2.12-3.0.0.jar,/opt/bitnami/spark/jars/delta-storage-3.0.0.jar,/opt/bitnami/spark/jars/antlr4-runtime-4.9.3.jar"

# ============================= Bronze Layer =============================
with TaskGroup("bronze_layer", dag=dag) as bronze_layer:
    extract_produtores = SparkSubmitOperator(
        task_id="extract_produtores",
        application="/opt/spark-app/target/scala-2.12/rural-analytics-medallion_2.12-1.0.jar",
        java_class="pipeline.BronzeLayer",
        name="bronze_extract_produtores",
        application_args=["produtores"],
        jars=spark_jars,  
        conf=spark_conf,
        conn_id="spark_default",
        dag=dag,
    )

    extract_fazendas = SparkSubmitOperator(
        task_id="extract_fazendas",
        application="/opt/spark-app/target/scala-2.12/rural-analytics-medallion_2.12-1.0.jar",
        java_class="pipeline.BronzeLayer",
        name="bronze_extract_fazendas",
        application_args=["fazendas"],
        jars=spark_jars,  
        conf=spark_conf,
        conn_id="spark_default",
        dag=dag,
    )

    extract_safras = SparkSubmitOperator(
        task_id="extract_safras",
        application="/opt/spark-app/target/scala-2.12/rural-analytics-medallion_2.12-1.0.jar",
        java_class="pipeline.BronzeLayer",
        name="bronze_extract_safras",
        application_args=["safras"],
        jars=spark_jars,  
        conf=spark_conf,
        conn_id="spark_default",
        dag=dag,
    )

    extract_culturas = SparkSubmitOperator(
        task_id="extract_culturas",
        application="/opt/spark-app/target/scala-2.12/rural-analytics-medallion_2.12-1.0.jar",
        java_class="pipeline.BronzeLayer",
        name="bronze_extract_culturas",
        application_args=["culturas"],
        jars=spark_jars,  
        conf=spark_conf,
        conn_id="spark_default",
        dag=dag,
    )

# ============================= Silver Layer =============================
with TaskGroup("silver_layer", dag=dag) as silver_layer:
    process_produtores = SparkSubmitOperator(
        task_id="process_produtores",
        application="/opt/spark-app/target/scala-2.12/rural-analytics-medallion_2.12-1.0.jar",
        java_class="pipeline.SilverLayer",
        name="silver_process_produtores",
        application_args=["produtores"],
        jars=spark_jars,  
        conf=spark_conf,
        conn_id="spark_default",
        dag=dag,
    )

    process_fazendas = SparkSubmitOperator(
        task_id="process_fazendas",
        application="/opt/spark-app/target/scala-2.12/rural-analytics-medallion_2.12-1.0.jar",
        java_class="pipeline.SilverLayer",
        name="silver_process_fazendas",
        application_args=["fazendas"],
        jars=spark_jars,  
        conf=spark_conf,
        conn_id="spark_default",
        dag=dag,
    )

    process_culturas = SparkSubmitOperator(
        task_id="process_culturas_safra",
        application="/opt/spark-app/target/scala-2.12/rural-analytics-medallion_2.12-1.0.jar",
        java_class="pipeline.SilverLayer",
        name="silver_process_culturas",
        application_args=["culturas_safra"],
        jars=spark_jars,  
        conf=spark_conf,
        conn_id="spark_default",
        dag=dag,
    )

    process_produtores >> process_fazendas >> process_culturas

# ============================= Gold Layer ==============================
with TaskGroup("gold_layer", dag=dag) as gold_layer:
    calculate_metrics = SparkSubmitOperator(
        task_id="calculate_dashboard_metrics",
        application="/opt/spark-app/target/scala-2.12/rural-analytics-medallion_2.12-1.0.jar",
        java_class="pipeline.GoldLayer",
        name="gold_calculate_metrics",
        application_args=["dashboard_metrics"],
        jars=spark_jars,  
        conf=spark_conf,
        conn_id="spark_default",
        dag=dag,
    )

    calculate_distributions = SparkSubmitOperator(
        task_id="calculate_distributions",
        application="/opt/spark-app/target/scala-2.12/rural-analytics-medallion_2.12-1.0.jar",
        java_class="pipeline.GoldLayer",
        name="gold_calculate_distributions",
        application_args=["distributions"],
        jars=spark_jars,  
        conf=spark_conf,
        conn_id="spark_default",
        dag=dag,
    )

    [calculate_metrics, calculate_distributions]

# ============================= Qualidade e notificações =============================
data_quality_check = SparkSubmitOperator(
    task_id="data_quality_check",
    application="/opt/spark-app/target/scala-2.12/rural-analytics-medallion_2.12-1.0.jar",
    java_class="quality.DataQualityChecker",
    name="data_quality_check",
    application_args=["full"],
    jars=spark_jars,  
    conf=spark_conf,
    conn_id="spark_default",
    dag=dag,
)


check_postgres >> bronze_layer >> silver_layer >> gold_layer >> data_quality_check 