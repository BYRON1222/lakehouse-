"""
03_capa_silver.py  —  Limpieza y Enriquecimiento (Silver Layer)
Responsabilidades:
  - Remover transacciones con orden_id duplicado
  - Castear tipos correctos (fecha, numéricos, texto)
  - Estandarizar campos de texto (trim + capitalización consistente)
  - Calcular campo derivado: ingreso_cop = cantidad * precio_cop
  - Añadir dimensiones temporales: anio, trimestre, mes, dia_semana
  - Clasificar ventas por monto: ticket_nivel (Bajo / Medio / Alto / Premium)
  - Descartar filas inválidas (fecha nula, precio o cantidad <= 0)
"""

from pyspark.sql import functions as F
from jobs.spark_config import iniciar_spark

FUENTE_BRONZE = "delta/bronze/transacciones_raw"
DESTINO_SILVER = "delta/silver/transacciones_limpias"


def main() -> None:
    spark = iniciar_spark("TechNova — Limpieza Silver")

    df_bronze = spark.read.format("delta").load(FUENTE_BRONZE)

    df_enriquecido = (
        df_bronze
        # Deduplicar por clave de negocio
        .dropDuplicates(["orden_id"])
        # Normalizar fecha
        .withColumn("fecha_venta", F.to_date("fecha_venta", "yyyy-MM-dd"))
        # Limpiar campos de texto
        .withColumn("pais", F.initcap(F.trim("pais")))
        .withColumn("tienda_codigo", F.upper(F.trim("tienda_codigo")))
        .withColumn("producto", F.trim("producto"))
        .withColumn("categoria", F.initcap(F.trim("categoria")))
        .withColumn("canal_venta", F.trim("canal_venta"))
        .withColumn("metodo_pago", F.trim("metodo_pago"))
        .withColumn("segmento_cliente", F.trim("segmento_cliente"))
        # Tipos numéricos
        .withColumn("cantidad", F.col("cantidad").cast("int"))
        .withColumn("precio_cop", F.col("precio_cop").cast("long"))
        # Ingreso total de la línea
        .withColumn("ingreso_cop", F.col("cantidad") * F.col("precio_cop"))
        # Dimensiones temporales
        .withColumn("anio", F.year("fecha_venta"))
        .withColumn("trimestre", F.quarter("fecha_venta"))
        .withColumn("mes", F.month("fecha_venta"))
        .withColumn("dia_semana", F.dayofweek("fecha_venta"))
        # Clasificar nivel de ticket por ingreso de la línea
        .withColumn(
            "ticket_nivel",
            F.when(F.col("ingreso_cop") < 200_000, "Bajo")
             .when(F.col("ingreso_cop") < 800_000, "Medio")
             .when(F.col("ingreso_cop") < 2_000_000, "Alto")
             .otherwise("Premium"),
        )
        # Filtros de calidad
        .filter(F.col("fecha_venta").isNotNull())
        .filter(F.col("cantidad") > 0)
        .filter(F.col("precio_cop") > 0)
    )

    df_enriquecido.write.format("delta").mode("overwrite").save(DESTINO_SILVER)

    print(f"[Silver] Tabla en: {DESTINO_SILVER}")
    print(f"[Silver] Registros limpios: {df_enriquecido.count():,}")

    spark.stop()


if __name__ == "__main__":
    main()
