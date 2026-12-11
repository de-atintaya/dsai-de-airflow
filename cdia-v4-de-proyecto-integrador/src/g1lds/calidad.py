"""Registro de controles de calidad en la bitácora ``silver.dq_resultados``.

Cada control produce un resultado con estado:
  - OK     : cumple el umbral.
  - ALERTA : no cumple, pero no bloquea (se monitorea y se comunica al owner del dominio).
  - ERROR  : no cumple y detiene el pipeline (el Data Product no se publica con datos inválidos).
"""

from datetime import date

DQ_SCHEMA = (
    "run_id STRING, fecha_carga DATE, capa STRING, objeto STRING, regla STRING, "
    "descripcion STRING, valor DOUBLE, umbral STRING, estado STRING"
)


def resultado(capa, objeto, regla, descripcion, valor, umbral, ok, severidad_falla="ERROR"):
    """Construye un resultado. ``ok`` es el booleano del control; si falla toma ``severidad_falla``."""
    return {
        "capa": capa,
        "objeto": objeto,
        "regla": regla,
        "descripcion": descripcion,
        "valor": None if valor is None else float(valor),
        "umbral": umbral,
        "estado": "OK" if ok else severidad_falla,
    }


def registrar(spark, tabla_dq, run_id, fecha_carga, resultados):
    """Agrega los resultados a la bitácora y los imprime como tabla legible."""
    if not resultados:
        return
    fc = date.fromisoformat(fecha_carga) if isinstance(fecha_carga, str) else fecha_carga
    rows = [
        (run_id, fc, r["capa"], r["objeto"], r["regla"], r["descripcion"], r["valor"], r["umbral"], r["estado"])
        for r in resultados
    ]
    df = spark.createDataFrame(rows, DQ_SCHEMA)
    df.createOrReplaceTempView("_dq_nuevos")
    spark.sql(
        f"INSERT INTO {tabla_dq} (run_id, fecha_carga, capa, objeto, regla, descripcion, valor, umbral, estado, evaluado_at) "
        "SELECT run_id, fecha_carga, capa, objeto, regla, descripcion, valor, umbral, estado, current_timestamp() FROM _dq_nuevos"
    )
    width = max(len(r["regla"]) for r in resultados)
    for r in resultados:
        valor = "" if r["valor"] is None else f"{r['valor']:,.4f}".rstrip("0").rstrip(".")
        print(f"[{r['estado']:<6}] {r['regla']:<{width}}  valor={valor:<14} umbral {r['umbral']:<10} {r['objeto']}")


def fallar_si_hay_errores(resultados, etapa):
    errores = [r for r in resultados if r["estado"] == "ERROR"]
    if errores:
        detalle = "; ".join(f"{r['regla']} ({r['objeto']}) valor={r['valor']}" for r in errores)
        raise RuntimeError(f"[{etapa}] {len(errores)} control(es) de calidad en ERROR: {detalle}")
