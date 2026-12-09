"""Valida los eventos Bronze y mantiene el estado Silver por reading_id."""
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

import comun
import sensor_cdc_common as cdc


ECG_MIN = 0.0
ECG_MAX = 5.0
PULSE_MIN = 0
PULSE_MAX = 300


def main():
    args = cdc.parse_arguments(__doc__).parse_args()
    spark = comun.crear_sesion("sensor-cdc-silver", cores=args.cores)
    try:
        last_lsn = cdc.read_watermark(spark, cdc.SILVER_STATE)
        changes = spark.read.format("delta").load(cdc.BRONZE)
        if last_lsn:
            changes = changes.filter(F.col("cdc_start_lsn") > last_lsn)

        if not changes.limit(1).count():
            print("Silver: no hay eventos Bronze pendientes.")
            return

        # CDC emite operation=3/4 para el before/after de un UPDATE.
        # El before-image no se aplica al estado actual de Silver.
        latest = (changes
            .filter(F.col("cdc_operation").isin(1, 2, 4))
            .withColumn(
                "_row_number",
                F.row_number().over(
                    Window.partitionBy("reading_id").orderBy(
                        F.col("cdc_start_lsn").desc(),
                        F.col("cdc_seqval").desc(),
                        F.col("cdc_operation").desc(),
                    )
                ),
            )
            .filter(F.col("_row_number") == 1)
            .drop("_row_number"))

        deletes = (latest
            .filter(F.col("cdc_operation") == 1)
            .select("reading_id")
            .dropDuplicates(["reading_id"]))

        upserts = latest.filter(F.col("cdc_operation") != 1)
        valid = (
            F.col("reading_id").isNotNull()
            & F.col("paciente_id").isNotNull()
            & F.col("reading_timestamp").isNotNull()
            & F.col("ecg_signal").isNotNull()
            & ~F.isnan("ecg_signal")
            & F.col("ecg_signal").between(ECG_MIN, ECG_MAX)
            & F.col("pulse_rate").isNotNull()
            & F.col("pulse_rate").between(PULSE_MIN, PULSE_MAX)
        )
        invalid_count = upserts.filter(~valid).count()
        print(f"Silver: {invalid_count} cambios descartados por validación.")

        silver_upserts = (upserts
            .filter(valid)
            .select(
                "reading_id",
                "paciente_id",
                "reading_timestamp",
                "ecg_signal",
                "pulse_rate",
                "cdc_start_lsn",
                "cdc_seqval",
                F.col("ingest_time").alias("source_ingest_time"),
            )
            .dropDuplicates(["reading_id"]))

        silver_exists = DeltaTable.isDeltaTable(spark, cdc.SILVER)
        if not silver_exists:
            silver_upserts.write.format("delta").mode("errorifexists").save(
                cdc.SILVER
            )
        else:
            silver = DeltaTable.forPath(spark, cdc.SILVER)
            (silver.alias("target")
                .merge(deletes.alias("source"),
                       "target.reading_id = source.reading_id")
                .whenMatchedDelete()
                .execute())

            (silver.alias("target")
                .merge(silver_upserts.alias("source"),
                       "target.reading_id = source.reading_id")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute())

        max_lsn_row = changes.agg(F.max("cdc_start_lsn").alias("max_lsn")).first()
        if max_lsn_row and max_lsn_row["max_lsn"]:
            cdc.write_watermark(spark, cdc.SILVER_STATE, max_lsn_row["max_lsn"])
            print(f"Silver: aplicada hasta LSN {max_lsn_row['max_lsn']}.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
