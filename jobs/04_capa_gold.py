"""
04_capa_gold.py  —  Tablas Analíticas y KPIs Ejecutivos (Gold Layer)
Genera seis vistas listas para consumo por dashboards, reportes y modelos de IA:
  1. resumen_ejecutivo     — métricas maestras del negocio TechNova
  2. ventas_por_categoria  — performance por línea de producto
  3. ventas_por_pais       — comparativa entre los 5 países sudamericanos
  4. ventas_por_mes        — evolución mensual del negocio
  5. ranking_productos     — top 10 SKUs por ingreso generado
  6. comportamiento_canal  — participación y eficiencia de cada canal

Cada tabla se persiste en Delta Lake y se exporta como CSV de evidencia.
"""

from pyspark.sql import functions as F
from jobs.spark_config import iniciar_spark

FUENTE_SILVER = "delta/silver/transacciones_limpias"
BASE_GOLD = "delta/gold"
BASE_CSV = "output"


def persistir(df, nombre: str) -> None:
    """Escribe la tabla en Delta Lake y como CSV de evidencia."""
    df.write.format("delta").mode("overwrite").save(f"{BASE_GOLD}/{nombre}")
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{BASE_CSV}/{nombre}")
    print(f"  ✓ {nombre}")


def main() -> None:
    spark = iniciar_spark("TechNova — Tablas Gold")
    df = spark.read.format("delta").load(FUENTE_SILVER)

    # 1. Resumen ejecutivo del negocio
    resumen_ejecutivo = df.agg(
        F.count("orden_id").alias("total_ordenes"),
        F.round(F.sum("ingreso_cop") / 1_000_000, 2).alias("ingresos_millones_cop"),
        F.round(F.avg("ingreso_cop"), 0).alias("ticket_promedio_cop"),
        F.sum("cantidad").alias("unidades_vendidas"),
        F.countDistinct("cliente_id").alias("clientes_unicos"),
        F.countDistinct("tienda_codigo").alias("tiendas_activas"),
        F.countDistinct("producto").alias("skus_activos"),
    )

    # 2. Performance por categoría de producto
    ventas_por_categoria = (
        df.groupBy("categoria")
        .agg(
            F.count("orden_id").alias("ordenes"),
            F.sum("cantidad").alias("unidades"),
            F.round(F.sum("ingreso_cop") / 1_000_000, 2).alias("ingresos_mill_cop"),
            F.round(F.avg("ingreso_cop"), 0).alias("ticket_promedio_cop"),
            F.countDistinct("cliente_id").alias("clientes"),
        )
        .orderBy(F.desc("ingresos_mill_cop"))
    )

    # 3. Comparativa entre países
    ventas_por_pais = (
        df.groupBy("pais")
        .agg(
            F.count("orden_id").alias("ordenes"),
            F.round(F.sum("ingreso_cop") / 1_000_000, 2).alias("ingresos_mill_cop"),
            F.countDistinct("cliente_id").alias("clientes_unicos"),
            F.countDistinct("tienda_codigo").alias("tiendas"),
            F.round(F.avg("ingreso_cop"), 0).alias("ticket_promedio_cop"),
        )
        .orderBy(F.desc("ingresos_mill_cop"))
    )

    # 4. Evolución mensual
    ventas_por_mes = (
        df.groupBy("anio", "mes")
        .agg(
            F.count("orden_id").alias("ordenes"),
            F.sum("cantidad").alias("unidades"),
            F.round(F.sum("ingreso_cop") / 1_000_000, 2).alias("ingresos_mill_cop"),
        )
        .orderBy("anio", "mes")
    )

    # 5. Ranking top 10 SKUs
    ranking_productos = (
        df.groupBy("producto", "categoria")
        .agg(
            F.sum("cantidad").alias("unidades_vendidas"),
            F.round(F.sum("ingreso_cop") / 1_000_000, 2).alias("ingresos_mill_cop"),
            F.count("orden_id").alias("ordenes"),
        )
        .orderBy(F.desc("ingresos_mill_cop"))
        .limit(10)
    )

    # 6. Eficiencia por canal de venta
    comportamiento_canal = (
        df.groupBy("canal_venta")
        .agg(
            F.count("orden_id").alias("ordenes"),
            F.round(F.sum("ingreso_cop") / 1_000_000, 2).alias("ingresos_mill_cop"),
            F.round(F.avg("ingreso_cop"), 0).alias("ticket_promedio_cop"),
            F.round(F.avg("cantidad"), 2).alias("unidades_promedio"),
        )
        .orderBy(F.desc("ingresos_mill_cop"))
    )

    print("[Gold] Guardando tablas analíticas...")
    persistir(resumen_ejecutivo,    "resumen_ejecutivo")
    persistir(ventas_por_categoria, "ventas_por_categoria")
    persistir(ventas_por_pais,      "ventas_por_pais")
    persistir(ventas_por_mes,       "ventas_por_mes")
    persistir(ranking_productos,    "ranking_productos")
    persistir(comportamiento_canal, "comportamiento_canal")

    print("\n[Gold] Resumen Ejecutivo TechNova:")
    resumen_ejecutivo.show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
