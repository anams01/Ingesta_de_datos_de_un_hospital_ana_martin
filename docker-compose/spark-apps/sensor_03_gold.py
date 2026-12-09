"""Agregaciones SQL de lecturas diarias y alertas de pulso en Delta Gold."""
import comun
import sensor_cdc_common as cdc


def main():
    args = cdc.parse_arguments(__doc__).parse_args()
    spark = comun.crear_sesion("sensor-cdc-gold", cores=args.cores)
    try:
        (spark.read.format("delta").load(cdc.SILVER)
            .createOrReplaceTempView("sensor_readings_silver"))

        daily = spark.sql("""
            SELECT
                paciente_id,
                CAST(reading_timestamp AS DATE) AS reading_date,
                AVG(ecg_signal) AS avg_ecg_signal,
                AVG(CAST(pulse_rate AS DOUBLE)) AS avg_pulse_rate,
                COUNT(*) AS reading_count
            FROM sensor_readings_silver
            GROUP BY paciente_id, CAST(reading_timestamp AS DATE)
        """)

        alerts = spark.sql("""
            SELECT
                reading_id,
                paciente_id,
                reading_timestamp,
                ecg_signal,
                pulse_rate,
                CASE
                    WHEN pulse_rate < 40 THEN 'PULSO_BAJO'
                    WHEN pulse_rate > 180 THEN 'PULSO_ALTO'
                END AS alert_type
            FROM sensor_readings_silver
            WHERE pulse_rate < 40 OR pulse_rate > 180
        """)

        (daily.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(cdc.GOLD_DAILY))
        (alerts.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(cdc.GOLD_ALERTS))

        print(f"Gold: agregados diarios y {alerts.count()} alertas de pulso.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
