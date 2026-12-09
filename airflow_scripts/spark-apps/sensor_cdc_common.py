"""Utilidades compartidas para extraer y aplicar CDC de sensor_readings."""
import os

from delta.tables import DeltaTable
from pyspark.sql import functions as F


JDBC_URL = os.getenv(
    "SQLSERVER_JDBC_URL",
    "jdbc:sqlserver://sqlserver:1433;databaseName=hospital;"
    "encrypt=true;trustServerCertificate=true",
)
JDBC_USER = os.getenv("SQLSERVER_USER", "sa")

BRONZE = "s3a://hospital/bronze/sensor_readings_cdc"
BRONZE_STATE = "s3a://hospital/bronze/sensor_readings_cdc_state"
SILVER = "s3a://hospital/silver/sensor_readings"
SILVER_STATE = "s3a://hospital/silver/sensor_readings_cdc_state"
GOLD_DAILY = "s3a://hospital/gold/sensor_readings_daily"
GOLD_ALERTS = "s3a://hospital/gold/sensor_readings_alerts"

CHECKPOINT_ID = "sensor_readings"


def jdbc_password():
    password = os.getenv("SQLSERVER_PASSWORD")
    if not password:
        raise RuntimeError(
            "Falta SQLSERVER_PASSWORD en el entorno de Airflow. "
            "Configura MSSQL_SA_PASSWORD en Docker Compose."
        )
    return password


def read_jdbc_query(spark, query):
    """Ejecuta un SELECT JDBC dentro de la red Docker."""
    return (spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("user", JDBC_USER)
        .option("password", jdbc_password())
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
        .option("fetchsize", "10000")
        .option("dbtable", f"({query}) AS jdbc_source")
        .load())


def read_capture_bounds(spark):
    """Devuelve los límites LSN procesados por la instancia CDC."""
    query = """
        SELECT
            sys.fn_varbintohexstr(
                sys.fn_cdc_get_min_lsn(N'dbo_sensor_readings')
            ) AS min_lsn,
            sys.fn_varbintohexstr(sys.fn_cdc_get_max_lsn()) AS max_lsn
    """
    row = read_jdbc_query(spark, query).first()
    if row is None or row["min_lsn"] is None or row["max_lsn"] is None:
        raise RuntimeError(
            "CDC no devuelve límites para dbo_sensor_readings. "
            "Comprueba que CDC esté habilitado y que exista la instancia de captura."
        )
    return row["min_lsn"], row["max_lsn"]


def read_cdc_changes(spark, min_lsn, max_lsn, last_lsn=None):
    """Lee la tabla de captura dentro de un intervalo LSN acotado."""
    predicates = [
        f"[__$start_lsn] >= CONVERT(binary(10), '{min_lsn}', 1)",
        f"[__$start_lsn] <= CONVERT(binary(10), '{max_lsn}', 1)",
    ]
    if last_lsn:
        predicates.append(
            f"[__$start_lsn] > CONVERT(binary(10), '{last_lsn}', 1)"
        )

    query = f"""
        SELECT
            CONVERT(varchar(22), [__$start_lsn], 1) AS cdc_start_lsn,
            CONVERT(varchar(22), [__$seqval], 1) AS cdc_seqval,
            [__$operation] AS cdc_operation,
            CONVERT(varchar(258), [__$update_mask], 1) AS cdc_update_mask,
            reading_id,
            paciente_id,
            reading_timestamp,
            ecg_signal,
            pulse_rate
        FROM cdc.dbo_sensor_readings_CT
        WHERE {' AND '.join(predicates)}
    """
    return read_jdbc_query(spark, query)


def read_watermark(spark, path):
    if not DeltaTable.isDeltaTable(spark, path):
        return None
    row = (spark.read.format("delta").load(path)
        .filter(F.col("checkpoint_id") == CHECKPOINT_ID)
        .select("last_lsn")
        .first())
    return row["last_lsn"] if row else None


def write_watermark(spark, path, last_lsn):
    """Avanza el watermark solo después de confirmar la escritura de la capa."""
    checkpoint = spark.createDataFrame(
        [(CHECKPOINT_ID, last_lsn)],
        ["checkpoint_id", "last_lsn"],
    )
    if DeltaTable.isDeltaTable(spark, path):
        (DeltaTable.forPath(spark, path).alias("target")
            .merge(checkpoint.alias("source"),
                   "target.checkpoint_id = source.checkpoint_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    else:
        checkpoint.write.format("delta").mode("errorifexists").save(path)


def parse_arguments(description):
    import argparse

    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--cores", type=int, default=1)
    return parser
