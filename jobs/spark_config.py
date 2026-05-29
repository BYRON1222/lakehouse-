from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def iniciar_spark(nombre: str = "TechNova DataOps Lakehouse") -> SparkSession:
    """
    Construye y retorna una SparkSession con Delta Lake habilitado.
    Modo local con todos los núcleos disponibles.
    """
    builder = (
        SparkSession.builder
        .appName(nombre)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.driver.memory", "2g")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
