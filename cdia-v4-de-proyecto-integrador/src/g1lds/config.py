"""Configuración del pipeline: parámetros del job y metadatos de cada fuente.

Los parámetros llegan como parámetros del job (Databricks Workflows) y se leen con
``dbutils.widgets``. Los valores por defecto permiten ejecutar cada notebook de forma
interactiva con la misma configuración del bundle.
"""

PARAM_DEFAULTS = {
    "catalog": "g1_catalog",
    "bronze_schema": "bronze",
    "silver_schema": "silver",
    "gold_schema": "gold",
    "storage_root": "abfss://datalake@stmcdiade.dfs.core.windows.net/raw/airflow/G1/mediciones",
    "fecha_carga": "2026-12-07",
    "archivo_clientes_libres": "202503 Clientes Libres LDS.csv",
    "archivo_maximetros": "202503 maximetros LDS_lote_0.csv",
    "run_id": "manual",
}

# Metadatos por fuente. "convencion_hora" documenta qué representa la columna hora:
#   - "fin":    la hora es el FIN del intervalo de 15 min (00:15 ... 24:00 -> 00:00 del día siguiente)
#   - "inicio": la hora es el INICIO del intervalo de 15 min (00:00 ... 23:45)
# Se determinó perfilando la data completa: Clientes Libres trae 03-01 00:15 hasta 04-01 00:00
# (96 lecturas por día operativo); Maxímetros trae 03-01 00:00 hasta 03-31 23:45.
FUENTES = {
    "clientes_libres": {
        "segmento": "CLIENTE_LIBRE",
        "archivo_param": "archivo_clientes_libres",
        "tabla_bronze": "lds_clientes_libres_raw",
        "separador_esperado": ";",
        "columna_hp": "HP_HFP",
        "convencion_hora": "fin",
        "columnas_esperadas": [
            "periodo", "numero_cliente", "fecha", "hora", "kwh_del_int", "tarifa",
            "nivel_tension", "sector_tipico", "indica_califica", "CODIGO_CLI", "HP_HFP",
        ],
    },
    "maximetros": {
        "segmento": "REGULADO_MAXIMETRO",
        "archivo_param": "archivo_maximetros",
        "tabla_bronze": "lds_maximetros_raw",
        "separador_esperado": ",",
        "columna_hp": "HP_FHP",
        "convencion_hora": "inicio",
        "columnas_esperadas": [
            "periodo", "numero_cliente", "fecha", "hora", "kwh_del_int", "tarifa",
            "nivel_tension", "sector_tipico", "indica_califica", "CODIGO_CLI", "HP_FHP",
        ],
    },
}

# Columnas de metadatos que Bronze agrega a cada registro.
COLUMNAS_METADATOS_BRONZE = ["_rescued_data", "_source_file", "_source_file_modified_at", "_ingested_at", "fecha_carga"]

# Umbral físico de validación: 50 000 kWh en 15 min equivale a 200 MW de demanda,
# muy por encima del mayor suministro observado (~66 MW). Valores mayores se envían a cuarentena.
KWH_MAX_FISICO_15MIN = 50000.0


def get_params(dbutils, extra=None):
    """Crea los widgets (si no existen) y devuelve un dict con los parámetros resueltos."""
    defaults = dict(PARAM_DEFAULTS)
    if extra:
        defaults.update(extra)
    params = {}
    for name, default in defaults.items():
        try:
            dbutils.widgets.text(name, default)
        except Exception:  # el widget ya existe (parámetro del job)
            pass
        value = dbutils.widgets.get(name)
        params[name] = value.strip() if isinstance(value, str) else value
    return params


def validar_fecha(valor):
    """Valida el formato YYYY-MM-DD y devuelve el mismo texto."""
    from datetime import date

    date.fromisoformat(valor)
    return valor


def resolver_fecha_carga_raw(dbutils, storage_root, valor):
    """Devuelve la fecha_carga a procesar. 'latest' toma la partición más reciente en Raw."""
    if valor.lower() != "latest":
        return validar_fecha(valor)
    particiones = [
        f.name.rstrip("/").split("=", 1)[1]
        for f in dbutils.fs.ls(storage_root.rstrip("/") + "/")
        if f.name.startswith("fecha_carga=")
    ]
    if not particiones:
        raise FileNotFoundError(f"No hay particiones fecha_carga= en {storage_root}")
    return validar_fecha(max(particiones))


def resolver_fecha_carga_tabla(spark, tabla, valor):
    """Devuelve la fecha_carga a procesar. 'latest' toma la máxima fecha_carga cargada en la tabla."""
    if valor.lower() != "latest":
        return validar_fecha(valor)
    maxima = spark.sql(f"SELECT CAST(max(fecha_carga) AS STRING) AS f FROM {tabla}").collect()[0]["f"]
    if maxima is None:
        raise ValueError(f"La tabla {tabla} no tiene cargas")
    return maxima


def fq(params, layer, name):
    """Nombre totalmente calificado catalog.schema.objeto para una capa (bronze/silver/gold)."""
    return f"{params['catalog']}.{params[layer + '_schema']}.{name}"
