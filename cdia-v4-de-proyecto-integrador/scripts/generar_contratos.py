"""Publica en cada contrato (contracts/*.yaml) el esquema real de sus vistas Gold leído de Unity Catalog.

Uso (desde la raíz del repo, con la Databricks CLI autenticada):
    python scripts/generar_contratos.py [--catalog g1_catalog] [--schema gold]

La sección `esquema` (nombre, tipo, descripción de cada columna) queda como la "promesa" del
contrato: en cada ejecución del workflow la tarea `gobierno_calidad` compara Unity Catalog con
esta sección y falla si una vista cambia de forma incompatible.
"""

import argparse
import glob
import os
import sys

import yaml

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import uc_sql  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="g1_catalog")
    parser.add_argument("--schema", default="gold")
    args = parser.parse_args()

    wh = uc_sql.warehouse_id()
    for ruta in sorted(glob.glob(os.path.join(ROOT, "contracts", "*.yaml"))):
        with open(ruta, encoding="utf-8") as fh:
            texto = fh.read()
        contrato = yaml.safe_load(texto)
        vistas = contrato["salida"]["vistas"]
        filtro = ", ".join(f"'{v}'" for v in vistas)
        filas = uc_sql.query(
            f"SELECT table_name, column_name, lower(data_type) AS tipo, comment, ordinal_position "
            f"FROM {args.catalog}.information_schema.columns "
            f"WHERE table_schema = '{args.schema}' AND table_name IN ({filtro}) ORDER BY table_name, ordinal_position",
            wh,
        )
        esquema = {v: [] for v in vistas}
        for f in filas:
            esquema[f["table_name"]].append({"nombre": f["column_name"], "tipo": f["tipo"], "descripcion": f["comment"]})
        faltantes = [v for v, cols in esquema.items() if not cols]
        if faltantes:
            raise SystemExit(f"{os.path.basename(ruta)}: vistas inexistentes en Unity Catalog: {faltantes}")

        base = texto.split("\nesquema:", 1)[0].rstrip() + "\n"
        bloque = yaml.safe_dump({"esquema": esquema}, allow_unicode=True, sort_keys=False, width=200)
        encabezado = "# --- Generado desde Unity Catalog (scripts/generar_contratos.py): no editar a mano ---\n"
        if encabezado.strip() in base:
            base = base.replace(encabezado, "")
        with open(ruta, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(base + encabezado + bloque)
        print(f"{os.path.basename(ruta)}: {sum(len(c) for c in esquema.values())} columnas en {len(vistas)} vistas")


if __name__ == "__main__":
    main()
