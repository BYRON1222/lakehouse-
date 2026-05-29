"""
05_verificar_gold.py  —  Validación de la Capa Gold
Lee cada tabla Delta de la capa Gold y muestra un preview de resultados.
Permite verificar que el pipeline completo ejecutó correctamente.
"""

from jobs.spark_config import iniciar_spark

TABLAS_GOLD = [
    ("delta/gold/resumen_ejecutivo",    "Resumen Ejecutivo del Negocio"),
    ("delta/gold/ventas_por_categoria", "Performance por Categoría de Producto"),
    ("delta/gold/ventas_por_pais",      "Comparativa por País Sudamericano"),
    ("delta/gold/ventas_por_mes",       "Evolución Mensual de Ventas"),
    ("delta/gold/ranking_productos",    "Top 10 Productos por Ingreso"),
    ("delta/gold/comportamiento_canal", "Eficiencia por Canal de Venta"),
]


def main() -> None:
    spark = iniciar_spark("TechNova — Verificación Gold")

    for ruta, titulo in TABLAS_GOLD:
        linea = "─" * 65
        print(f"\n{linea}")
        print(f"  📊 {titulo}")
        print(f"  {ruta}")
        print(linea)
        spark.read.format("delta").load(ruta).show(20, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
