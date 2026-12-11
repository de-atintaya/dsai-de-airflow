"""Genera docs/diccionario_datos.md a partir de los COMMENT registrados en Unity Catalog.

Uso (desde la raíz del repo, con la Databricks CLI autenticada):
    python scripts/generar_diccionario.py [--catalog g1_catalog]

El diccionario no se escribe a mano: es una exportación de la documentación que el pipeline
mantiene en Unity Catalog (tablas Bronze/Silver y vistas Gold de los Data Products).
"""

import argparse
import datetime as dt
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import uc_sql  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
OBJETOS = {
    "bronze": ["lds_clientes_libres_raw", "lds_maximetros_raw"],
    "silver": ["dim_suministro", "fact_lectura_15min", "consumo_diario_suministro", "lecturas_cuarentena", "dq_resultados"],
    "gold": [
        "dp_consumo_diario_suministro", "dp_consumo_mensual_suministro",
        "dp_maxima_demanda_mensual", "dp_alertas_maxima_demanda", "dp_curva_carga_segmento",
        "dp_salud_telemetria_suministro", "dp_salud_telemetria_resumen",
    ],
}


def esc(texto):
    return (texto or "").replace("|", "\\|").replace("\n", " ")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="g1_catalog")
    args = parser.parse_args()
    wh = uc_sql.warehouse_id()
    filtro = " OR ".join(f"(table_schema = '{s}' AND table_name IN ({', '.join(repr(t) for t in ts)}))" for s, ts in OBJETOS.items())
    tablas = {
        (r["table_schema"], r["table_name"]): r
        for r in uc_sql.query(f"SELECT table_schema, table_name, table_type, comment FROM {args.catalog}.information_schema.tables WHERE {filtro}", wh)
    }
    columnas = uc_sql.query(
        f"SELECT table_schema, table_name, column_name, full_data_type, comment, ordinal_position "
        f"FROM {args.catalog}.information_schema.columns WHERE {filtro} ORDER BY table_schema, table_name, ordinal_position",
        wh,
    )
    total_cols = len(columnas)
    sin_comment = sum(1 for c in columnas if not (c["comment"] or "").strip())

    lineas = [
        "# Diccionario de datos · `" + args.catalog + "`",
        "",
        f"> Exportado desde Unity Catalog el {dt.date.today().isoformat()} con scripts/generar_diccionario.py.",
        f"> {len(tablas)} objetos · {total_cols} columnas · columnas sin COMMENT: **{sin_comment}**.",
        "",
        "| Capa | Objeto | Tipo | Descripción |",
        "|---|---|---|---|",
    ]
    for schema, nombres in OBJETOS.items():
        for nombre in nombres:
            t = tablas.get((schema, nombre))
            if t:
                lineas.append(f"| {schema} | [`{nombre}`](#{schema}{nombre}) | {t['table_type']} | {esc(t['comment'])} |")
    for schema, nombres in OBJETOS.items():
        lineas += ["", f"## Capa {schema.capitalize()}"]
        for nombre in nombres:
            t = tablas.get((schema, nombre))
            if not t:
                continue
            lineas += [
                "",
                f'<a id="{schema}{nombre}"></a>',
                f"### `{args.catalog}.{schema}.{nombre}` ({t['table_type']})",
                "",
                esc(t["comment"]),
                "",
                "| # | Columna | Tipo | Descripción |",
                "|---|---|---|---|",
            ]
            for c in columnas:
                if c["table_schema"] == schema and c["table_name"] == nombre:
                    lineas.append(f"| {c['ordinal_position']} | `{c['column_name']}` | `{c['full_data_type']}` | {esc(c['comment'])} |")
    destino = os.path.join(ROOT, "docs", "diccionario_datos.md")
    with open(destino, "w", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(lineas) + "\n")
    print(f"Diccionario generado: {destino} ({len(tablas)} objetos, {total_cols} columnas, {sin_comment} sin COMMENT)")


if __name__ == "__main__":
    main()
