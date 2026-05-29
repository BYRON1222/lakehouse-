# TechNova DataOps Lakehouse — Apache Spark + Delta Lake

Proyecto académico que implementa una arquitectura **Data Lakehouse** con patrón **Medallion** (Bronze → Silver → Gold) para **TechNova**, una cadena de tiendas de electrónica con operaciones en Colombia, Perú, Chile, Ecuador y Bolivia.

El sistema genera **1,000,000 de transacciones de ventas simuladas** (productos tecnológicos, accesorios y periféricos) y las procesa con Apache Spark y Delta Lake, produciendo tablas analíticas listas para dashboards e inteligencia de negocios.

---

## Tecnologías utilizadas

- Docker y Docker Compose
- Python 3.11
- Apache Spark 3.5 / PySpark
- Delta Lake 3.1
- Arquitectura Medallion: Bronze, Silver y Gold

---

## Estructura del proyecto

```text
technova_lakehouse/
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── README.md
├── ejecutar_pipeline.py        # Orquestador del pipeline completo
├── jobs/
│   ├── spark_config.py         # Fábrica de SparkSession con Delta Lake
│   ├── 01_generar_datos.py     # Generador de 1M de ventas simuladas
│   ├── 02_capa_bronze.py       # Ingesta cruda sin transformar
│   ├── 03_capa_silver.py       # Limpieza, tipado, enriquecimiento
│   ├── 04_capa_gold.py         # KPIs y tablas analíticas ejecutivas
│   └── 05_verificar_gold.py    # Verificación de resultados Gold
├── data/                       # CSV crudo generado
├── delta/                      # Tablas Delta Lake Bronze/Silver/Gold
└── output/                     # CSV de evidencias por tabla Gold
```

---

## Requisitos previos

1. **Docker Desktop** instalado y en ejecución.
2. Terminal abierta en la carpeta raíz del proyecto.

---

## Ejecución paso a paso

### 1. Construir la imagen Docker

```bash
docker compose build
```

### 2. Levantar el contenedor

```bash
docker compose up -d
```

### 3. Ingresar al contenedor

```bash
docker exec -it technova_lakehouse_spark bash
```

### 4. Prueba rápida (5,000 registros)

```bash
python ejecutar_pipeline.py --rows 5000
```

### 5. Pipeline completo con 1 millón de registros

```bash
python ejecutar_pipeline.py --rows 1000000
```

---

## Resultados esperados

Al finalizar correctamente se generan las siguientes rutas:

```text
data/
  ventas_brutas.csv

delta/
  bronze/transacciones_raw/
  silver/transacciones_limpias/
  gold/resumen_ejecutivo/
  gold/ventas_por_categoria/
  gold/ventas_por_pais/
  gold/ventas_por_mes/
  gold/ranking_productos/
  gold/comportamiento_canal/

output/
  resumen_ejecutivo/
  ventas_por_categoria/
  ventas_por_pais/
  ventas_por_mes/
  ranking_productos/
  comportamiento_canal/
```

---

## Explicación de cada capa

| Capa | Responsabilidad |
|------|----------------|
| **Bronze** | Almacena el CSV crudo sin modificación. Garantiza trazabilidad e inmutabilidad del origen de datos. |
| **Silver** | Elimina duplicados, normaliza tipos, estandariza texto, calcula `ingreso_cop` y clasifica el `ticket_nivel` de cada compra. |
| **Gold** | Genera 6 tablas analíticas: Resumen Ejecutivo, ventas por categoría, por país, por mes, ranking de productos y eficiencia por canal. |

---

## Dataset simulado

El dataset representa ventas de electrónica con los siguientes atributos:

- **20 productos** de categorías: Celulares, Computadores, Audio, Accesorios, Almacenamiento, Fotografía, Wearables, etc.
- **5 países** sudamericanos: Colombia, Perú, Chile, Ecuador, Bolivia
- **5 canales**: Tienda Física, App TechNova, Sitio Web, Marketplace, Televentas
- **5 métodos de pago**: Efectivo, Tarjeta Débito, Tarjeta Crédito, Cuotas Sin Interés, Nequi/Yape/Khipu
- **5 segmentos**: Consumidor Final, PYME, Estudiante, Gamer, Profesional
- Precios en **Pesos Colombianos (COP)** con variación de ±10%