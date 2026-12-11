# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold · Publicación de los Data Products (solo vistas)
# MAGIC
# MAGIC La capa Gold contiene **exclusivamente vistas** (`CREATE OR REPLACE VIEW`) sobre Silver,
# MAGIC cada una con `COMMENT` de vista y de **cada columna**:
# MAGIC
# MAGIC | Data Product | Dominio | Vistas |
# MAGIC |---|---|---|
# MAGIC | 1 · Consumo Diario de Clientes | Comercial · Grandes Clientes | `dp_consumo_diario_suministro`, `dp_consumo_mensual_suministro` |
# MAGIC | 2 · Monitoreo de Máxima Demanda | Comercial · Tarifas | `dp_maxima_demanda_mensual`, `dp_alertas_maxima_demanda`, `dp_curva_carga_segmento` |
# MAGIC | 3 · Salud de la Telemetría | Operaciones · Medición | `dp_salud_telemetria_suministro`, `dp_salud_telemetria_resumen` |
# MAGIC
# MAGIC Las vistas no necesitan recalcularse: siempre leen la versión vigente de Silver.

# COMMAND ----------

import os
import re
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..")))

from g1lds import calidad, sql_runner  # noqa: E402
from g1lds.config import fq, get_params, resolver_fecha_carga_tabla  # noqa: E402

params = get_params(dbutils)  # noqa: F821
fecha_carga = resolver_fecha_carga_tabla(spark, fq(params, "bronze", "lds_maximetros_raw"), params["fecha_carga"])  # noqa: F821

ARCHIVOS_GOLD = [
    "gold/01_dp_consumo_diario.sql",
    "gold/02_dp_maxima_demanda.sql",
    "gold/03_dp_salud_telemetria.sql",
]

# COMMAND ----------

vistas = []
patron_vista = re.compile(r"CREATE\s+OR\s+REPLACE\s+VIEW\s+([\w.`]+)", re.IGNORECASE)
for archivo in ARCHIVOS_GOLD:
    for stmt in sql_runner.run_sql_file(spark, archivo, params):  # noqa: F821
        match = patron_vista.search(stmt)
        if match:
            vistas.append(match.group(1).replace("`", ""))
print(f"Vistas publicadas ({len(vistas)}):", *vistas, sep="\n  ")

# COMMAND ----------

# MAGIC %md ## Prueba de humo: cada vista responde y tiene filas

# COMMAND ----------

resultados = []
for vista in vistas:
    filas = spark.sql(f"SELECT count(*) AS n FROM {vista}").collect()[0]["n"]  # noqa: F821
    print(f"{vista}: {filas:,} filas")
    resultados.append(
        calidad.resultado("gold", vista, "G00_VISTA_CON_DATOS", "La vista del Data Product responde y devuelve filas", filas, "> 0", filas > 0)
    )
calidad.registrar(spark, fq(params, "silver", "dq_resultados"), params["run_id"], fecha_carga, resultados)  # noqa: F821
dbutils.jobs.taskValues.set(key="vistas_gold", value=vistas)  # noqa: F821
calidad.fallar_si_hay_errores(resultados, "gold")
