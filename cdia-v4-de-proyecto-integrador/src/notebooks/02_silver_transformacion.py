# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver · Limpieza, conformación y carga incremental
# MAGIC
# MAGIC Transforma las lecturas crudas de **Clientes Libres** y **Maxímetros** (Bronze) en un modelo
# MAGIC conformado y tipado:
# MAGIC
# MAGIC | Paso | Detalle |
# MAGIC |---|---|
# MAGIC | Tipado estricto | `numero_cliente → BIGINT`, `fecha + hora → TIMESTAMP`, `kwh → DOUBLE` (con `try_*`, sin fallar por un valor malo) |
# MAGIC | snake_case | `CODIGO_CLI → codigo_cliente`, `HP_HFP / HP_FHP → bandera_hp_fuente`, `numero_cliente → suministro_id` |
# MAGIC | Normalización temporal | Cada fuente usa otra convención de hora (fin vs inicio del intervalo); ambas se llevan a `ts_inicio`, `ts_fin`, `fecha_operativa` e `intervalo_dia` 1-96 |
# MAGIC | Reglas de calidad | R01-R07 → los registros inválidos van a `lecturas_cuarentena` con su motivo |
# MAGIC | Deduplicación | 1 lectura por `(segmento, suministro_id, ts_inicio)`; gana la ingesta más reciente |
# MAGIC | Conformación | Ambas fuentes se unifican en `fact_lectura_15min` + `dim_suministro` (segmento CLIENTE_LIBRE / REGULADO_MAXIMETRO) |
# MAGIC | Incremental | `MERGE` sobre la clave lógica (solo inserta lo nuevo y actualiza lo que cambió) |
# MAGIC | Agregado diario | `consumo_diario_suministro` se recalcula solo para los periodos afectados |

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..")))

from functools import reduce  # noqa: E402

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from g1lds import calidad  # noqa: E402
from g1lds.config import FUENTES, KWH_MAX_FISICO_15MIN, fq, get_params, resolver_fecha_carga_tabla  # noqa: E402

params = get_params(dbutils)  # noqa: F821
T_FACT = fq(params, "silver", "fact_lectura_15min")
T_DIM = fq(params, "silver", "dim_suministro")
T_DIARIO = fq(params, "silver", "consumo_diario_suministro")
T_CUARENTENA = fq(params, "silver", "lecturas_cuarentena")
T_DQ = fq(params, "silver", "dq_resultados")

fecha_carga = resolver_fecha_carga_tabla(
    spark, fq(params, "bronze", FUENTES["maximetros"]["tabla_bronze"]), params["fecha_carga"]  # noqa: F821
)
print(f"fecha_carga a procesar: {fecha_carga}")

# COMMAND ----------

# MAGIC %md ## 1. Tipado, normalización temporal y reglas de calidad por fuente

# COMMAND ----------


def preparar_fuente(fuente):
    """Lee la partición de Bronze de una fuente y devuelve el DataFrame tipado con sus motivos de rechazo."""
    cfg = FUENTES[fuente]
    bronze = spark.table(fq(params, "bronze", cfg["tabla_bronze"])).where(  # noqa: F821
        F.col("fecha_carga") == F.lit(fecha_carga).cast("date")
    )

    hora_txt = F.trim(F.col("hora"))
    hora_norm = F.when(F.length(hora_txt) == 5, F.concat(hora_txt, F.lit(":00"))).otherwise(hora_txt)
    ts_etiqueta = F.expr("try_to_timestamp(concat(trim(fecha), ' ', hora_norm), 'yyyy-MM-dd HH:mm:ss')")

    df = (
        bronze.withColumn("hora_norm", hora_norm)
        .withColumn("ts_etiqueta", ts_etiqueta)
        .withColumn("segmento", F.lit(cfg["segmento"]))
        .withColumn("suministro_id", F.expr("try_cast(trim(numero_cliente) AS BIGINT)"))
        .withColumn("energia_kwh", F.expr("try_cast(trim(kwh_del_int) AS DOUBLE)"))
        .withColumn("periodo_dt", F.expr("try_to_date(trim(periodo), 'yyyy-MM-dd')"))
        .withColumn("codigo_cliente", F.expr("nullif(trim(CODIGO_CLI), '')"))
        .withColumn("bandera_hp_fuente", F.upper(F.trim(F.col(cfg["columna_hp"]))))
    )

    # Convención de la fuente: la hora es FIN (clientes libres) o INICIO (maxímetros) del intervalo.
    if cfg["convencion_hora"] == "fin":
        df = df.withColumn("ts_inicio", F.col("ts_etiqueta") - F.expr("INTERVAL 15 MINUTES"))
    else:
        df = df.withColumn("ts_inicio", F.col("ts_etiqueta"))
    df = (
        df.withColumn("ts_fin", F.col("ts_inicio") + F.expr("INTERVAL 15 MINUTES"))
        .withColumn("fecha_operativa", F.to_date("ts_inicio"))
    )

    vacio = lambda c: F.col(c).isNull() | (F.trim(F.col(c)) == "")  # noqa: E731
    reglas = [
        ("R01_CLAVE_NULA", vacio("numero_cliente") | vacio("fecha") | vacio("hora")),
        ("R02_SUMINISTRO_INVALIDO", F.col("suministro_id").isNull() | (F.col("suministro_id") <= 0)),
        (
            "R03_FECHA_HORA_INVALIDA",
            F.col("ts_etiqueta").isNull()
            | (F.minute("ts_etiqueta") % 15 != 0)
            | (F.second("ts_etiqueta") != 0),
        ),
        ("R04_KWH_NO_NUMERICO", F.col("energia_kwh").isNull()),
        ("R05_KWH_NEGATIVO", F.col("energia_kwh") < 0),
        ("R06_KWH_FUERA_DE_RANGO", F.col("energia_kwh") > F.lit(KWH_MAX_FISICO_15MIN)),
        (
            "R07_FUERA_DE_PERIODO",
            F.col("periodo_dt").isNull()
            | (F.col("fecha_operativa") < F.col("periodo_dt"))
            | (F.col("fecha_operativa") > F.last_day("periodo_dt")),
        ),
    ]
    motivos = F.array_compact(F.array(*[F.when(F.coalesce(cond, F.lit(False)), F.lit(codigo)) for codigo, cond in reglas]))
    # Proyección común a ambas fuentes (cada CSV nombra distinto la bandera horaria: HP_HFP / HP_FHP).
    return df.withColumn("motivos_rechazo", motivos).select(
        "segmento", "numero_cliente", "fecha", "hora", "kwh_del_int", "tarifa", "nivel_tension", "sector_tipico",
        "indica_califica", "codigo_cliente", "bandera_hp_fuente", "suministro_id", "energia_kwh", "periodo_dt",
        "ts_inicio", "ts_fin", "fecha_operativa", "motivos_rechazo", "fecha_carga", "_source_file", "_ingested_at",
    )


preparadas = {fuente: preparar_fuente(fuente) for fuente in FUENTES}
todas = reduce(lambda a, b: a.unionByName(b), preparadas.values())

# COMMAND ----------

# MAGIC %md ## 2. Cuarentena de registros inválidos

# COMMAND ----------

rechazados = todas.where(F.size("motivos_rechazo") > 0).select(
    "segmento", "numero_cliente", "fecha", "hora", "kwh_del_int", "motivos_rechazo",
    "fecha_carga", "_source_file", "_ingested_at", F.current_timestamp().alias("_quarantined_at"),
)
segmentos = [cfg["segmento"] for cfg in FUENTES.values()]
(
    rechazados.write.format("delta")
    .mode("overwrite")
    .option("replaceWhere", f"fecha_carga = DATE'{fecha_carga}' AND segmento IN ({', '.join(repr(s) for s in segmentos)})")
    .saveAsTable(T_CUARENTENA)
)
display(  # noqa: F821
    spark.table(T_CUARENTENA)  # noqa: F821
    .where(F.col("fecha_carga") == F.lit(fecha_carga).cast("date"))
    .select("segmento", F.explode("motivos_rechazo").alias("motivo"))
    .groupBy("segmento", "motivo").count()
)

# COMMAND ----------

# MAGIC %md ## 3. Deduplicación y columnas derivadas

# COMMAND ----------

validos = todas.where(F.size("motivos_rechazo") == 0)
clave = ["segmento", "suministro_id", "ts_inicio"]
ventana = Window.partitionBy(*clave).orderBy(F.col("_ingested_at").desc(), F.col("_source_file").desc())

minutos_inicio = F.hour("ts_inicio") * 60 + F.minute("ts_inicio")
dia_semana = F.dayofweek("fecha_operativa")  # 1 = domingo ... 7 = sábado

stg = (
    validos.withColumn("_rn", F.row_number().over(ventana))
    .where(F.col("_rn") == 1)
    .select(
        "suministro_id",
        "segmento",
        F.col("periodo_dt").alias("periodo"),
        "fecha_operativa",
        (F.floor(minutos_inicio / 15) + 1).cast("int").alias("intervalo_dia"),
        "ts_inicio",
        "ts_fin",
        "energia_kwh",
        (F.col("energia_kwh") * 4).alias("demanda_kw"),
        # Hora punta regulada: lunes a sábado, 18:00-23:00 (inicio del intervalo 18:00 a 22:45).
        ((dia_semana != 1) & (minutos_inicio >= 18 * 60) & (minutos_inicio < 23 * 60)).alias("es_hora_punta"),
        "bandera_hp_fuente",
        F.when(dia_semana == 1, "DOMINGO").when(dia_semana == 7, "SABADO").otherwise("LABORABLE").alias("tipo_dia"),
        "fecha_carga",
        "_source_file",
        "_ingested_at",
        # atributos para la dimensión
        "codigo_cliente",
        F.trim("tarifa").alias("tarifa"),
        F.trim("nivel_tension").alias("nivel_tension"),
        F.expr("try_cast(trim(sector_tipico) AS INT)").alias("sector_tipico"),
        F.upper(F.trim("indica_califica")).alias("indica_califica"),
    )
)
stg.createOrReplaceTempView("stg_lecturas")

conteos = (
    todas.groupBy("segmento")
    .agg(
        F.count("*").alias("filas_bronze"),
        F.sum(F.when(F.size("motivos_rechazo") > 0, 1).otherwise(0)).alias("rechazados"),
    )
    .join(validos.groupBy("segmento").agg(F.count("*").alias("validos")), "segmento", "left")
    .join(spark.table("stg_lecturas").groupBy("segmento").agg(F.count("*").alias("unicos")), "segmento", "left")  # noqa: F821
    .fillna(0)
    .collect()
)
for c in conteos:
    print(c.asDict())

# COMMAND ----------

# MAGIC %md ## 4. MERGE incremental a `fact_lectura_15min` y `dim_suministro`

# COMMAND ----------

merge_fact = spark.sql(f"""
MERGE INTO {T_FACT} AS t
USING stg_lecturas AS s
  ON t.segmento = s.segmento AND t.suministro_id = s.suministro_id AND t.ts_inicio = s.ts_inicio
WHEN MATCHED AND NOT (t.energia_kwh <=> s.energia_kwh AND t.bandera_hp_fuente <=> s.bandera_hp_fuente) THEN UPDATE SET
  t.periodo = s.periodo, t.fecha_operativa = s.fecha_operativa, t.intervalo_dia = s.intervalo_dia,
  t.ts_fin = s.ts_fin, t.energia_kwh = s.energia_kwh, t.demanda_kw = s.demanda_kw,
  t.es_hora_punta = s.es_hora_punta, t.bandera_hp_fuente = s.bandera_hp_fuente, t.tipo_dia = s.tipo_dia,
  t.fecha_carga = s.fecha_carga, t._source_file = s._source_file, t._ingested_at = s._ingested_at,
  t._silver_updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
  suministro_id, segmento, periodo, fecha_operativa, intervalo_dia, ts_inicio, ts_fin, energia_kwh, demanda_kw,
  es_hora_punta, bandera_hp_fuente, tipo_dia, fecha_carga, _source_file, _ingested_at, _silver_updated_at
) VALUES (
  s.suministro_id, s.segmento, s.periodo, s.fecha_operativa, s.intervalo_dia, s.ts_inicio, s.ts_fin, s.energia_kwh, s.demanda_kw,
  s.es_hora_punta, s.bandera_hp_fuente, s.tipo_dia, s.fecha_carga, s._source_file, s._ingested_at, current_timestamp()
)
""").collect()[0].asDict()
print("MERGE fact_lectura_15min:", merge_fact)

merge_dim = spark.sql(f"""
MERGE INTO {T_DIM} AS t
USING (
  SELECT
    suministro_id,
    segmento,
    max_by(codigo_cliente, ts_inicio) FILTER (WHERE codigo_cliente IS NOT NULL) AS codigo_cliente,
    max_by(tarifa, ts_inicio) AS tarifa,
    max_by(nivel_tension, ts_inicio) AS nivel_tension,
    max_by(sector_tipico, ts_inicio) AS sector_tipico,
    max_by(indica_califica, ts_inicio) AS indica_califica,
    max_by(tarifa, ts_inicio) IN ('BT3', 'BT4', 'MT3', 'MT4') AS aplica_calificacion,
    min(ts_inicio) AS primera_lectura_ts,
    max(ts_inicio) AS ultima_lectura_ts,
    max(fecha_carga) AS fecha_carga
  FROM stg_lecturas
  GROUP BY suministro_id, segmento
) AS s
  ON t.suministro_id = s.suministro_id AND t.segmento = s.segmento
WHEN MATCHED THEN UPDATE SET
  t.codigo_cliente = coalesce(s.codigo_cliente, t.codigo_cliente),
  t.tarifa = s.tarifa, t.nivel_tension = s.nivel_tension, t.sector_tipico = s.sector_tipico,
  t.indica_califica = s.indica_califica, t.aplica_calificacion = s.aplica_calificacion,
  t.primera_lectura_ts = least(t.primera_lectura_ts, s.primera_lectura_ts),
  t.ultima_lectura_ts = greatest(t.ultima_lectura_ts, s.ultima_lectura_ts),
  t.fecha_carga = s.fecha_carga, t._silver_updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
  suministro_id, segmento, codigo_cliente, tarifa, nivel_tension, sector_tipico, indica_califica,
  aplica_calificacion, primera_lectura_ts, ultima_lectura_ts, fecha_carga, _silver_updated_at
) VALUES (
  s.suministro_id, s.segmento, s.codigo_cliente, s.tarifa, s.nivel_tension, s.sector_tipico, s.indica_califica,
  s.aplica_calificacion, s.primera_lectura_ts, s.ultima_lectura_ts, s.fecha_carga, current_timestamp()
)
""").collect()[0].asDict()
print("MERGE dim_suministro:", merge_dim)

# COMMAND ----------

# MAGIC %md ## 5. Agregado diario (solo periodos afectados)

# COMMAND ----------

periodos = [r["periodo"] for r in spark.table("stg_lecturas").select("periodo").distinct().collect()]  # noqa: F821
filtro_periodos = ", ".join(f"DATE'{p.isoformat()}'" for p in periodos)
print("Periodos a recalcular:", filtro_periodos)

diario = spark.sql(f"""
SELECT
  suministro_id,
  segmento,
  periodo,
  fecha_operativa,
  first(tipo_dia) AS tipo_dia,
  CAST(count(*) AS INT) AS intervalos_reportados,
  CAST(count_if(energia_kwh = 0) AS INT) AS intervalos_cero,
  -- Sumas redondeadas a 6 decimales: elimina el ruido de punto flotante del orden de suma
  -- distribuido, para que alertas y umbrales de Gold den el mismo resultado en cada re-ejecución.
  round(sum(energia_kwh), 6) AS energia_kwh,
  round(coalesce(sum(energia_kwh) FILTER (WHERE es_hora_punta), 0D), 6) AS energia_hp_kwh,
  round(coalesce(sum(energia_kwh) FILTER (WHERE NOT es_hora_punta), 0D), 6) AS energia_fhp_kwh,
  max(demanda_kw) AS demanda_max_kw,
  max_by(ts_inicio, struct(demanda_kw, -unix_timestamp(ts_inicio))) AS ts_demanda_max,
  max(demanda_kw) FILTER (WHERE es_hora_punta) AS demanda_max_hp_kw,
  round(sum(energia_kwh), 6) / (count(*) * 0.25) AS demanda_media_kw,
  CASE WHEN max(demanda_kw) > 0 THEN (round(sum(energia_kwh), 6) / (count(*) * 0.25)) / max(demanda_kw) END AS factor_carga,
  current_timestamp() AS _silver_updated_at
FROM {T_FACT}
WHERE periodo IN ({filtro_periodos})
GROUP BY suministro_id, segmento, periodo, fecha_operativa
""")
(
    diario.write.format("delta")
    .mode("overwrite")
    .option("replaceWhere", f"periodo IN ({filtro_periodos})")
    .saveAsTable(T_DIARIO)
)
print("Filas diarias:", spark.table(T_DIARIO).where(f"periodo IN ({filtro_periodos})").count())  # noqa: F821

# COMMAND ----------

# MAGIC %md ## 6. Controles de calidad de Silver (bitácora `dq_resultados`)

# COMMAND ----------

resultados = []
for c in conteos:
    seg = c["segmento"]
    pct_rech = 100.0 * c["rechazados"] / c["filas_bronze"] if c["filas_bronze"] else 0.0
    dups = c["validos"] - c["unicos"]
    resultados += [
        calidad.resultado(
            "silver", T_FACT, f"S01_RECONCILIACION_{seg}",
            "Filas Bronze - (válidas + cuarentena) para la fecha_carga", c["filas_bronze"] - c["validos"] - c["rechazados"], "= 0",
            c["filas_bronze"] == c["validos"] + c["rechazados"],
        ),
        calidad.resultado(
            "silver", T_CUARENTENA, f"S02_PCT_CUARENTENA_{seg}",
            "Porcentaje de filas enviadas a cuarentena", pct_rech, "<= 1", pct_rech <= 1.0, severidad_falla="ALERTA",
        ),
        calidad.resultado(
            "silver", T_FACT, f"S03_DUPLICADOS_REMOVIDOS_{seg}",
            "Lecturas duplicadas por (suministro, ts_inicio) descartadas en la deduplicación", dups, "= 0", dups == 0,
            severidad_falla="ALERTA",
        ),
    ]

dup_fact = spark.sql(f"""
SELECT count(*) AS n FROM (
  SELECT segmento, suministro_id, ts_inicio FROM {T_FACT} WHERE periodo IN ({filtro_periodos})
  GROUP BY ALL HAVING count(*) > 1)
""").collect()[0]["n"]
resultados.append(
    calidad.resultado("silver", T_FACT, "S04_UNICIDAD_CLAVE", "Claves (segmento, suministro, ts_inicio) repetidas en Silver", dup_fact, "= 0", dup_fact == 0)
)

metricas = spark.sql(f"""
WITH esperado AS (
  SELECT segmento, periodo, count(DISTINCT suministro_id) * day(last_day(periodo)) * 96 AS esperados
  FROM {T_FACT} WHERE periodo IN ({filtro_periodos}) GROUP BY segmento, periodo
)
SELECT f.segmento,
       100.0 * count(*) / max(e.esperados) AS completitud_pct,
       100.0 * count_if(f.energia_kwh = 0) / count(*) AS pct_cero,
       100.0 * count_if((f.bandera_hp_fuente = 'P') <> f.es_hora_punta) / count(*) AS pct_hp_discrepante
FROM {T_FACT} f JOIN esperado e ON f.segmento = e.segmento AND f.periodo = e.periodo
GROUP BY f.segmento
""").collect()
for m in metricas:
    seg = m["segmento"]
    resultados += [
        calidad.resultado(
            "silver", T_FACT, f"S05_COMPLETITUD_{seg}",
            "Intervalos reportados / esperados (suministros x días del mes x 96)", m["completitud_pct"], ">= 95",
            m["completitud_pct"] >= 95, severidad_falla="ALERTA",
        ),
        calidad.resultado(
            "silver", T_FACT, f"S06_PCT_INTERVALOS_CERO_{seg}",
            "Porcentaje de intervalos con 0 kWh (posible medidor sin consumo o con falla)", m["pct_cero"], "<= 10",
            m["pct_cero"] <= 10, severidad_falla="ALERTA",
        ),
        calidad.resultado(
            "silver", T_FACT, f"S07_BANDERA_HP_FUENTE_{seg}",
            "Porcentaje de intervalos cuya bandera P/FP de la fuente difiere de la hora punta regulada", m["pct_hp_discrepante"], "= 0",
            m["pct_hp_discrepante"] == 0, severidad_falla="ALERTA",
        ),
    ]

calidad.registrar(spark, T_DQ, params["run_id"], fecha_carga, resultados)  # noqa: F821
calidad.fallar_si_hay_errores(resultados, "silver")
