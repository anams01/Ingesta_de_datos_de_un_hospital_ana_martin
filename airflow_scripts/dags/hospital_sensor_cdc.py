"""SQL Server CDC -> Delta Bronze -> Silver -> Gold para lecturas de sensores."""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG


APPS = "/opt/spark-apps"
PY_FILES = f"{APPS}/comun.py,{APPS}/sensor_cdc_common.py"
JARS_DRIVER = "/opt/spark/jars/*"
CORES = 1

DEFAULTS = {
    "owner": "arquitectura-big-data",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=15),
}


def job(task_id, script):
    return SparkSubmitOperator(
        task_id=task_id,
        application=f"{APPS}/{script}",
        conn_id="spark_default",
        py_files=PY_FILES,
        driver_class_path=JARS_DRIVER,
        name=f"{{{{ dag.dag_id }}}}.{task_id}",
        application_args=["--cores", str(CORES)],
        verbose=False,
    )


with DAG(
    dag_id="hospital_sensor_cdc",
    description="SQL Server CDC -> Delta medallion para sensor_readings",
    default_args=DEFAULTS,
    start_date=datetime(2026, 1, 1),
    schedule=timedelta(minutes=5),
    catchup=False,
    max_active_runs=1,
    tags=["hospital", "sqlserver", "cdc", "delta", "medallion"],
    doc_md=__doc__,
) as dag:
    bronze = job("sensor_bronze", "sensor_01_bronze.py")
    silver = job("sensor_silver", "sensor_02_silver.py")
    gold = job("sensor_gold", "sensor_03_gold.py")

    bronze >> silver >> gold
