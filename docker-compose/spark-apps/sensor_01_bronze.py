"""Ingesta incremental de la tabla CDC de sensor_readings a Delta Bronze."""
from pyspark.sql import functions as F

import comun
import sensor_cdc_common as cdc


def main():
    args = cdc.parse_arguments(__doc__).parse_args()
    spark = comun.crear_sesion("sensor-cdc-bronze", cores=args.cores)
    try:
        min_lsn, max_lsn = cdc.read_capture_bounds(spark)
        last_lsn = cdc.read_watermark(spark, cdc.BRONZE_STATE)
        if max_lsn < min_lsn:
            print("Bronze: CDC aún no tiene un intervalo LSN disponible.")
            return
        if last_lsn and last_lsn < min_lsn:
            raise RuntimeError(
                f"El watermark Bronze {last_lsn} es anterior al mínimo CDC "
                f"disponible {min_lsn}; la retención de CDC ha expirado. "
                "Hace falta una carga completa de reconciliación."
            )
        changes = cdc.read_cdc_changes(spark, min_lsn, max_lsn, last_lsn)

        if changes.limit(1).count():
            batch_id = f"{min_lsn}_{max_lsn}"
            bronze_batch = (changes
                .withColumn("ingest_time", F.current_timestamp())
                .withColumn("batch_id", F.lit(batch_id))
                .dropDuplicates([
                    "cdc_start_lsn", "cdc_seqval", "cdc_operation", "reading_id"
                ]))

            if cdc.DeltaTable.isDeltaTable(spark, cdc.BRONZE):
                (cdc.DeltaTable.forPath(spark, cdc.BRONZE).alias("target")
                    .merge(
                        bronze_batch.alias("source"),
                        "target.cdc_start_lsn = source.cdc_start_lsn "
                        "AND target.cdc_seqval = source.cdc_seqval "
                        "AND target.cdc_operation = source.cdc_operation "
                        "AND target.reading_id = source.reading_id",
                    )
                    .whenNotMatchedInsertAll()
                    .execute())
            else:
                bronze_batch.write.format("delta").mode("errorifexists").save(
                    cdc.BRONZE
                )

            print(f"Bronze: cambios CDC guardados para el rango hasta {max_lsn}.")
        else:
            print(f"Bronze: sin cambios CDC nuevos hasta {max_lsn}.")

        # Si la escritura Bronze falla, el watermark no se avanza y el rango se reintenta.
        cdc.write_watermark(spark, cdc.BRONZE_STATE, max_lsn)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
