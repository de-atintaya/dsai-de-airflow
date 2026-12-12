# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gobierno computacional y calidad del Data Product
# MAGIC
# MAGIC Controles automáticos (políticas globales de la plataforma + contratos de cada dominio):
# MAGIC
# MAGIC | Código | Control | Si falla |
# MAGIC |---|---|---|
# MAGIC | G01 | Toda tabla/vista del pipeline (Bronze, Silver, Gold) tiene `COMMENT` | ERROR |
# MAGIC | G02 | Toda **columna** de esas tablas/vistas tiene `COMMENT` | ERROR |
# MAGIC | G03 | Los objetos Gold de los Data Products son **vistas** | ERROR |
# MAGIC | G04 | Objetos físicos ajenos al pipeline presentes en el esquema Gold | ALERTA |
# MAGIC | G05 | Etiquetas de Unity Catalog (dominio, data product, clasificación) aplicadas | ALERTA |
# MAGIC | C01-C08 | Contrato: existencia, tipo vista, esquema, no nulos, unicidad, rangos, dominios, frescura | ERROR / ALERTA |

# COMMAND ----------

# MAGIC %pip install -q pyyaml==6.0.2

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..")))

from g1lds import calidad, gobierno, sql_runner  # noqa: E402
from g1lds.config import fq, get_params, resolver_fecha_carga_tabla  # noqa: E402

params = get_params(dbutils)  # noqa: F821
catalog, gold_schema = params["catalog"], params["gold_schema"]
fecha_carga = resolver_fecha_carga_tabla(spark, fq(params, "bronze", "lds_maximetros_raw"), params["fecha_carga"])  # noqa: F821
T_DQ = fq(params, "silver", "dq_resultados")

contratos = gobierno.cargar_contratos()
print("Contratos:", [c["_archivo"] for c in contratos])

# COMMAND ----------

# MAGIC %md ## 1. Documentación al 100 % (COMMENT en tablas, vistas y columnas)

# COMMAND ----------

objetos = []
for ddl_file in ["bronze/01_ddl_bronze.sql", "silver/01_ddl_silver.sql"]:
    for stmt in sql_runner.split_statements(sql_runner.render(sql_runner.read_sql(ddl_file), params)):
        parsed = sql_runner.parse_table_comments(stmt)
        if parsed:
            _, schema, name = parsed[0].split(".")
            objetos.append((schema, name))
vistas_gold = [(gold_schema, v) for c in contratos for v in c["salida"]["vistas"]]
objetos += vistas_gold
print(f"Objetos gobernados: {len(objetos)}")

sin_comment_obj, sin_comment_col = gobierno.cobertura_comentarios(spark, catalog, objetos)  # noqa: F821
total_columnas = spark.sql(  # noqa: F821
    f"SELECT count(*) AS n FROM {catalog}.information_schema.columns WHERE "
    + " OR ".join(f"(table_schema = '{s}' AND table_name = '{n}')" for s, n in objetos)
).collect()[0]["n"]
print(f"Columnas evaluadas: {total_columnas} | sin COMMENT: {len(sin_comment_col)}")
for faltante in sin_comment_col[:20]:
    print("  sin COMMENT:", ".".join(faltante))

resultados = [
    calidad.resultado(
        "gobierno", f"{catalog}.*", "G01_COMMENT_TABLAS_VISTAS",
        f"Tablas/vistas del pipeline sin COMMENT (de {len(objetos)})", len(sin_comment_obj), "= 0", not sin_comment_obj,
    ),
    calidad.resultado(
        "gobierno", f"{catalog}.*", "G02_COMMENT_COLUMNAS",
        f"Columnas del pipeline sin COMMENT (de {total_columnas})", len(sin_comment_col), "= 0", not sin_comment_col,
    ),
]

# COMMAND ----------

# MAGIC %md ## 2. Gold = solo vistas

# COMMAND ----------

nombres_dp = [v for _, v in vistas_gold]
tipos_gold = spark.sql(  # noqa: F821
    f"SELECT table_name, table_type FROM {catalog}.information_schema.tables WHERE table_schema = '{gold_schema}'"
).collect()
dp_no_vista = [r["table_name"] for r in tipos_gold if r["table_name"] in nombres_dp and r["table_type"] != "VIEW"]
ajenos_fisicos = [r["table_name"] for r in tipos_gold if r["table_name"] not in nombres_dp and r["table_type"] != "VIEW"]
resultados += [
    calidad.resultado(
        "gobierno", f"{catalog}.{gold_schema}", "G03_GOLD_SOLO_VISTAS",
        "Objetos Gold de los Data Products que no son vistas", len(dp_no_vista), "= 0", not dp_no_vista,
    ),
    calidad.resultado(
        "gobierno", f"{catalog}.{gold_schema}", "G04_GOLD_OBJETOS_AJENOS",
        "Tablas físicas en Gold que no pertenecen a estos Data Products (heredadas de otros trabajos)" + (f": {ajenos_fisicos}" if ajenos_fisicos else ""),
        len(ajenos_fisicos), "= 0", not ajenos_fisicos, severidad_falla="ALERTA",
    ),
]

# COMMAND ----------

# MAGIC %md ## 3. Etiquetas de Unity Catalog y contratos de datos

# COMMAND ----------

errores_tags = []
for contrato in contratos:
    _, errores = gobierno.aplicar_etiquetas(spark, contrato, catalog, gold_schema)  # noqa: F821
    errores_tags += errores
for e in errores_tags[:5]:
    print("  [TAG]", e)
resultados.append(
    calidad.resultado(
        "gobierno", f"{catalog}.{gold_schema}", "G05_ETIQUETAS_UC",
        "Vistas Gold sin las etiquetas del contrato (dominio, data_product, clasificación)", len(errores_tags), "= 0",
        not errores_tags, severidad_falla="ALERTA",
    )
)

for contrato in contratos:
    resultados += gobierno.validar_contrato(spark, contrato, catalog, gold_schema)  # noqa: F821

calidad.registrar(spark, T_DQ, params["run_id"], fecha_carga, resultados)  # noqa: F821

# COMMAND ----------

# MAGIC %md ## 4. Resumen de calidad de la ejecución

# COMMAND ----------

display(  # noqa: F821
    spark.sql(  # noqa: F821
        f"SELECT capa, estado, count(*) AS controles FROM {T_DQ} WHERE run_id = '{params['run_id']}' GROUP BY ALL ORDER BY capa, estado"
    )
)
display(  # noqa: F821
    spark.sql(  # noqa: F821
        f"SELECT capa, regla, valor, umbral, estado, objeto FROM {T_DQ} "
        f"WHERE run_id = '{params['run_id']}' AND estado <> 'OK' ORDER BY estado, regla"
    )
)
calidad.fallar_si_hay_errores(resultados, "gobierno")
