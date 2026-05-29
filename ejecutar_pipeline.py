"""
ejecutar_pipeline.py  —  Orquestador del Pipeline TechNova DataOps Lakehouse
Corre en secuencia las cinco etapas del pipeline Medallion:
  01 → Generación del dataset de ventas de electrónica (CSV)
  02 → Ingesta Bronze (Delta Lake, sin modificar)
  03 → Limpieza y enriquecimiento Silver (Delta Lake)
  04 → Tablas analíticas Gold (Delta + CSV de evidencia)
  05 → Verificación de resultados Gold

Uso:
  python ejecutar_pipeline.py --rows 1000000   # producción completa
  python ejecutar_pipeline.py --rows 5000      # prueba rápida
"""

import argparse
import subprocess
import sys
from pathlib import Path


def correr_paso(cmd: list[str]) -> None:
    """Ejecuta un comando y aborta el pipeline si falla."""
    print(f"\n▶ {' '.join(cmd)}")
    resultado = subprocess.run(cmd)
    if resultado.returncode != 0:
        print(f"[FALLO] Código de salida: {resultado.returncode}. Pipeline abortado.")
        raise SystemExit(resultado.returncode)


def main() -> None:
    parser = argparse.ArgumentParser(description="Pipeline TechNova Lakehouse")
    parser.add_argument("--rows", type=int, default=1_000_000)
    args = parser.parse_args()

    for carpeta in ["data", "delta", "output"]:
        Path(carpeta).mkdir(exist_ok=True)

    separador = "═" * 60
    print(separador)
    print("  TechNova DataOps Lakehouse — Pipeline Medallion")
    print(f"  Registros configurados: {args.rows:,}")
    print(separador)

    correr_paso([sys.executable, "jobs/01_generar_datos.py", "--rows", str(args.rows)])
    correr_paso([sys.executable, "-m", "jobs.02_capa_bronze"])
    correr_paso([sys.executable, "-m", "jobs.03_capa_silver"])
    correr_paso([sys.executable, "-m", "jobs.04_capa_gold"])
    correr_paso([sys.executable, "-m", "jobs.05_verificar_gold"])

    print(f"\n{separador}")
    print("  Pipeline completado exitosamente ✓")
    print("  Revisa delta/ y output/ para los resultados.")
    print(separador)


if __name__ == "__main__":
    main()
