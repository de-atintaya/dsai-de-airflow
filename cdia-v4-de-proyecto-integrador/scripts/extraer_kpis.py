"""Extrae de Unity Catalog y de la API de Jobs las cifras que usan las presentaciones.

Uso (desde la raíz del repo, con la Databricks CLI autenticada):
    python scripts/extraer_kpis.py --run-id <id de la ejecución del workflow>

Escribe presentation/datos/kpis.json. Las presentaciones (scripts/build_presentations.py) se
construyen solo a partir de ese archivo: cada cifra de las diapositivas es trazable a una
consulta de este script sobre las vistas Gold o las tablas de calidad.
"""

import argparse
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import uc_sql  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

CONSULTAS = {
    "lecturas": """
        SELECT segmento, count(*) AS lecturas, count(DISTINCT suministro_id) AS suministros,
               min(fecha_operativa) AS desde, max(fecha_operativa) AS hasta
        FROM {c}.silver.fact_lectura_15min GROUP BY segmento ORDER BY segmento""",
    "bronze": """
        SELECT 'clientes_libres' AS fuente, count(*) AS filas FROM {c}.bronze.lds_clientes_libres_raw
        UNION ALL SELECT 'maximetros', count(*) FROM {c}.bronze.lds_maximetros_raw""",
    "mensual": """
        SELECT segmento, count(*) AS suministros, round(sum(energia_kwh) / 1e6, 2) AS energia_gwh,
               round(100 * sum(energia_hp_kwh) / sum(energia_kwh), 2) AS pct_energia_hp,
               round(avg(factor_carga_mensual), 3) AS factor_carga_promedio
        FROM {c}.gold.dp_consumo_mensual_suministro GROUP BY segmento ORDER BY segmento""",
    "alertas_consumo": """
        SELECT segmento, alerta_consumo, count(*) AS dias
        FROM {c}.gold.dp_consumo_diario_suministro GROUP BY ALL ORDER BY 1, 3 DESC""",
    "alertas_por_dia": """
        SELECT fecha, count_if(alerta_consumo = 'ALTA') AS alta, count_if(alerta_consumo = 'MEDIA') AS media
        FROM {c}.gold.dp_consumo_diario_suministro GROUP BY fecha ORDER BY fecha""",
    "prioridad_telemetria": """
        SELECT segmento, prioridad_atencion, count(*) AS suministros
        FROM {c}.gold.dp_salud_telemetria_suministro GROUP BY ALL ORDER BY 1, 2""",
    "calificacion": """
        SELECT segmento, tarifa, count(*) AS suministros,
               count_if(calificacion_estimada IS NOT NULL) AS calificables,
               count_if(calificacion_estimada = 'PRESENTE_EN_PUNTA') AS presente_en_punta,
               count_if(posible_recalificacion) AS posible_recalificacion,
               count_if(pico_en_hora_punta) AS pico_en_hora_punta
        FROM {c}.gold.dp_maxima_demanda_mensual GROUP BY ALL ORDER BY 1, 2""",
    "alertas_demanda": """
        SELECT segmento, severidad, count(*) AS picos, count(DISTINCT suministro_id) AS suministros,
               count_if(es_maximo_del_mes) AS definen_maximo_mes
        FROM {c}.gold.dp_alertas_maxima_demanda GROUP BY ALL ORDER BY 1, 2""",
    "telemetria": """
        SELECT segmento, estado_telemetria, suministros, pct_suministros, completitud_promedio_pct,
               intervalos_faltantes, round(energia_mes_kwh / 1e3, 1) AS energia_mwh
        FROM {c}.gold.dp_salud_telemetria_resumen ORDER BY segmento, suministros DESC""",
    "curva_laborable": """
        SELECT segmento, intervalo_dia, any_value(hora_inicio) AS hora, bool_or(es_hora_punta) AS hora_punta,
               round(sum(demanda_agregada_kw) / 1000, 2) AS demanda_mw
        FROM {c}.gold.dp_curva_carga_segmento WHERE tipo_dia = 'LABORABLE'
        GROUP BY ALL ORDER BY 1, 2""",
    "comentarios": """
        SELECT table_schema AS capa, count(DISTINCT table_name) AS objetos, count(*) AS columnas,
               count_if(comment IS NULL OR trim(comment) = '') AS columnas_sin_comment
        FROM {c}.information_schema.columns
        WHERE (table_schema = 'bronze' AND table_name LIKE 'lds_%')
           OR (table_schema = 'silver' AND table_name IN ('dim_suministro', 'fact_lectura_15min',
               'consumo_diario_suministro', 'lecturas_cuarentena', 'dq_resultados'))
           OR (table_schema = 'gold' AND table_name LIKE 'dp_%')
        GROUP BY table_schema ORDER BY 1""",
    "merge_fact": """
        SELECT version, timestamp, operationMetrics.numSourceRows AS filas_origen,
               operationMetrics.numTargetRowsInserted AS insertadas, operationMetrics.numTargetRowsUpdated AS actualizadas
        FROM (DESCRIBE HISTORY {c}.silver.fact_lectura_15min) WHERE operation = 'MERGE' ORDER BY version DESC LIMIT 5""",
    "vistas_gold": """
        SELECT table_name AS vista, table_type AS tipo, comment
        FROM {c}.information_schema.tables WHERE table_schema = 'gold' AND table_name LIKE 'dp_%' ORDER BY 1""",
}


def cli_json(*args):
    out = subprocess.run(["databricks", *args, "-o", "json"], capture_output=True, text=True, encoding="utf-8", check=True)
    return json.loads(out.stdout.lstrip("﻿"))


def resumen_run(run_id):
    run = cli_json("jobs", "get-run", str(run_id))
    tareas = []
    for t in run.get("tasks", []):
        ini, fin = t.get("start_time") or 0, t.get("end_time") or 0
        tareas.append({
            "tarea": t["task_key"],
            "estado": (t.get("state") or {}).get("result_state"),
            "duracion_s": round((fin - ini) / 1000) if ini and fin else None,
            "depende_de": [d["task_key"] for d in t.get("depends_on", [])],
        })
    ini, fin = run.get("start_time") or 0, run.get("end_time") or 0
    return {
        "job_id": run.get("job_id"),
        "run_id": run.get("run_id"),
        "nombre": run.get("run_name"),
        "url": run.get("run_page_url"),
        "estado": (run.get("state") or {}).get("result_state"),
        "inicio_ms": ini,
        "duracion_total_s": round((fin - ini) / 1000) if ini and fin else None,
        "tareas": tareas,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="g1_catalog")
    parser.add_argument("--run-id", required=True, help="Ejecución del workflow cuyas cifras se documentan")
    parser.add_argument("--destino", default=os.path.join(ROOT, "presentation", "datos", "kpis.json"))
    args = parser.parse_args()
    wh = uc_sql.warehouse_id()
    datos = {nombre: uc_sql.query(sql.format(c=args.catalog), wh) for nombre, sql in CONSULTAS.items()}
    datos["dq"] = uc_sql.query(
        f"SELECT capa, objeto, regla, descripcion, valor, umbral, estado FROM {args.catalog}.silver.dq_resultados "
        f"WHERE run_id = '{args.run_id}' ORDER BY evaluado_at, regla", wh)
    datos["run"] = resumen_run(args.run_id)
    destino = args.destino
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    with open(destino, "w", encoding="utf-8", newline="\n") as fh:
        json.dump(datos, fh, ensure_ascii=False, indent=1)
    print(f"KPIs escritos en {destino}: {len(datos['dq'])} resultados de calidad, run {datos['run']['estado']}")


if __name__ == "__main__":
    main()
