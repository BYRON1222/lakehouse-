"""
01_generar_datos.py
Genera un dataset simulado de ventas de electrónica para TechNova Sudamérica.
Se producen N registros con datos de productos tecnológicos, tiendas y canales digitales.
"""

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

# Catálogo de productos: (nombre, categoría, precio_base_COP)
CATALOGO_PRODUCTOS = [
    ("Smartphone Samsung A35", "Celulares y Tablets", 1_200_000),
    ("Tablet Lenovo Tab M10", "Celulares y Tablets", 850_000),
    ("Laptop HP 15 Core i5", "Computadores", 2_800_000),
    ("Laptop Asus VivoBook 14", "Computadores", 2_400_000),
    ("Monitor LG 24\" FHD", "Monitores y TV", 680_000),
    ("Televisor TCL 43\" 4K", "Monitores y TV", 1_500_000),
    ("Auriculares Sony WH-1000XM5", "Audio", 950_000),
    ("Bocina JBL Flip 6", "Audio", 420_000),
    ("Teclado Mecánico Redragon", "Accesorios PC", 180_000),
    ("Mouse Logitech MX Master 3", "Accesorios PC", 310_000),
    ("Impresora HP LaserJet Pro", "Impresoras", 740_000),
    ("Cámara Canon EOS M50", "Fotografía", 1_900_000),
    ("Smartwatch Garmin Forerunner", "Wearables", 1_100_000),
    ("Router TP-Link Archer AX55", "Redes y Conectividad", 290_000),
    ("SSD Kingston 1TB", "Almacenamiento", 210_000),
    ("Memoria RAM Corsair 16GB", "Componentes", 175_000),
    ("Cargador Inalámbrico 15W", "Accesorios Móviles", 65_000),
    ("Funda MacBook Pro 14", "Accesorios Móviles", 45_000),
    ("Webcam Logitech C920", "Periféricos", 230_000),
    ("Hub USB-C 7 en 1", "Periféricos", 95_000),
]

PAISES_SUDAMERICA = ["Colombia", "Perú", "Chile", "Ecuador", "Bolivia"]

CANALES_VENTA = ["Tienda Física", "App TechNova", "Sitio Web", "Marketplace", "Televentas"]

METODOS_PAGO = ["Efectivo", "Tarjeta Débito", "Tarjeta Crédito", "Cuotas Sin Interés", "Nequi/Yape/Khipu"]

SEGMENTO_CLIENTE = ["Consumidor Final", "Empresas PYME", "Estudiante", "Gamer", "Profesional"]


def generar_dataset(num_registros: int, ruta_salida: str) -> None:
    """
    Genera el CSV de ventas brutas y lo escribe en ruta_salida.
    Cada fila representa una transacción individual en una tienda TechNova.
    """
    Path(ruta_salida).parent.mkdir(parents=True, exist_ok=True)

    random.seed(7777)

    fecha_inicio = datetime(2024, 1, 1)

    with open(ruta_salida, "w", newline="", encoding="utf-8") as archivo:
        escritor = csv.writer(archivo)
        escritor.writerow([
            "orden_id", "fecha_venta", "cliente_id", "pais",
            "tienda_codigo", "producto", "categoria", "cantidad",
            "precio_cop", "canal_venta", "metodo_pago", "segmento_cliente"
        ])

        for i in range(1, num_registros + 1):
            producto, categoria, precio_base = random.choice(CATALOGO_PRODUCTOS)
            cantidad = random.randint(1, 5)
            # Variación de precio entre ±10% del precio base
            precio = round(precio_base * random.uniform(0.90, 1.10), -2)
            dias_offset = random.randint(0, 365)
            fecha = fecha_inicio + timedelta(days=dias_offset)
            pais = random.choice(PAISES_SUDAMERICA)
            tienda = f"TN-{pais[:2].upper()}-{random.randint(1, 30):03d}"
            cliente = f"CLI-{random.randint(100000, 999999)}"
            canal = random.choice(CANALES_VENTA)
            pago = random.choice(METODOS_PAGO)
            segmento = random.choice(SEGMENTO_CLIENTE)

            escritor.writerow([
                i, fecha.strftime("%Y-%m-%d"), cliente, pais, tienda,
                producto, categoria, cantidad, precio, canal, pago, segmento
            ])

    print(f"[OK] Dataset generado en: {ruta_salida} — {num_registros:,} registros")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Genera dataset de ventas TechNova")
    parser.add_argument("--rows", type=int, default=1_000_000, help="Número de registros")
    parser.add_argument("--output", default="data/ventas_brutas.csv", help="Ruta CSV de salida")
    args = parser.parse_args()

    generar_dataset(args.rows, args.output)
