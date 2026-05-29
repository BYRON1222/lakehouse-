"""
02_capa_bronze.py  —  Ingesta Cruda (Bronze Layer)
Principio: persistir los datos exactamente como llegan, sin ninguna modificación.
Se usa Delta Lake para garantizar transacciones ACID, versionado y auditabilidad.
Esta capa es la fuente de verdad histórica; nunca se altera una vez escrita.
"""

from jobs.spark_config import iniciar_spark

RUTA_CSV = "data/ventas_brutas.csv"
DESTINO_BRONZE = "delta/bronze/transacciones_raw"


def main() -> None:
    spark = iniciar_spark("TechNova — Ingesta Bronze")

    df_raw = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("encoding", "UTF-8")
        .csv(RUTA_CSV)
    )

    (
        df_raw.write
        .format("delta")
        .mode("overwrite")
        .save(DESTINO_BRONZE)
    )

    total = df_raw.count()
    print(f"[Bronze] Ruta Delta: {DESTINO_BRONZE}")
    print(f"[Bronze] Registros ingresados: {total:,}")
    print(f"[Bronze] Columnas: {', '.join(df_raw.columns)}")

    spark.stop()


if __name__ == "__main__":
    main()
