"""Gobierno computacional federado: COMMENTs, Gold solo vistas y contratos de datos.

Las reglas globales (documentación al 100 %, Gold solo vistas) las define la plataforma; cada
dominio declara su contrato (contracts/*.yaml) y el pipeline lo verifica en cada ejecución.
"""

import glob
import os

from g1lds.calidad import resultado


def contracts_dir():
    """Ruta de la carpeta contracts/ en la raíz del bundle (cwd del notebook = src/notebooks)."""
    here = os.path.dirname(os.path.abspath(__file__))
    return os.path.abspath(os.path.join(here, "..", "..", "contracts"))


def cargar_contratos(directorio=None):
    import yaml  # PyYAML se instala en el notebook de gobierno

    directorio = directorio or contracts_dir()
    contratos = []
    for ruta in sorted(glob.glob(os.path.join(directorio, "*.yaml"))):
        with open(ruta, encoding="utf-8") as fh:
            contrato = yaml.safe_load(fh)
        contrato["_archivo"] = os.path.basename(ruta)
        contratos.append(contrato)
    if not contratos:
        raise FileNotFoundError(f"No se encontraron contratos en {directorio}")
    return contratos


def _sql_list(values):
    return ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)


def cobertura_comentarios(spark, catalog, objetos):
    """Devuelve (objetos_sin_comment, columnas_sin_comment) para una lista de (schema, nombre)."""
    if not objetos:
        return [], []
    filtro = " OR ".join(f"(table_schema = '{s}' AND table_name = '{n}')" for s, n in objetos)
    sin_tabla = spark.sql(
        f"SELECT table_schema, table_name FROM {catalog}.information_schema.tables "
        f"WHERE ({filtro}) AND (comment IS NULL OR trim(comment) = '')"
    ).collect()
    sin_columna = spark.sql(
        f"SELECT table_schema, table_name, column_name FROM {catalog}.information_schema.columns "
        f"WHERE ({filtro}) AND (comment IS NULL OR trim(comment) = '')"
    ).collect()
    return [tuple(r) for r in sin_tabla], [tuple(r) for r in sin_columna]


def validar_contrato(spark, contrato, catalog, gold_schema):
    """Valida un contrato contra Unity Catalog y los datos. Devuelve una lista de resultados."""
    resultados = []
    dp = contrato["data_product"]["id"]
    vistas = contrato["salida"]["vistas"]
    esquema_contrato = contrato.get("esquema") or {}
    expectativas = contrato.get("expectativas") or {}
    slo = contrato.get("slo") or {}

    existentes = {
        r["table_name"]: r["table_type"]
        for r in spark.sql(
            f"SELECT table_name, table_type FROM {catalog}.information_schema.tables "
            f"WHERE table_schema = '{gold_schema}' AND table_name IN ({_sql_list(vistas)})"
        ).collect()
    }

    for vista in vistas:
        fqn = f"{catalog}.{gold_schema}.{vista}"
        existe = vista in existentes
        resultados.append(resultado("gold", fqn, f"C01_EXISTE_{dp}", "La vista declarada en el contrato existe en Gold", int(existe), "= 1", existe))
        if not existe:
            continue
        es_vista = existentes[vista] == "VIEW"
        resultados.append(resultado("gold", fqn, f"C02_ES_VISTA_{dp}", "El objeto Gold del contrato es una VISTA (no tabla física)", int(es_vista), "= 1", es_vista))

        # Esquema: nombres y tipos de columnas iguales a los publicados en el contrato.
        if vista in esquema_contrato:
            reales = {
                r["column_name"]: r["data_type"].lower()
                for r in spark.sql(
                    f"SELECT column_name, data_type FROM {catalog}.information_schema.columns "
                    f"WHERE table_schema = '{gold_schema}' AND table_name = '{vista}'"
                ).collect()
            }
            declaradas = {c["nombre"]: str(c["tipo"]).lower() for c in esquema_contrato[vista]}
            diferencias = sorted(
                set(declaradas.items()) ^ set(reales.items())
            )
            resultados.append(
                resultado(
                    "gold", fqn, f"C03_ESQUEMA_{dp}",
                    "Columnas y tipos de la vista iguales al contrato (cambio incompatible = ERROR)" + (f": {diferencias[:6]}" if diferencias else ""),
                    len(diferencias), "= 0", not diferencias,
                )
            )
        else:
            resultados.append(resultado("gold", fqn, f"C03_ESQUEMA_{dp}", "El contrato aún no publica el esquema de la vista", 1, "= 0", False, "ALERTA"))

        exp = expectativas.get(vista, {})
        for col in exp.get("no_nulos", []):
            n = spark.sql(f"SELECT count(*) AS n FROM {fqn} WHERE `{col}` IS NULL").collect()[0]["n"]
            resultados.append(resultado("gold", fqn, f"C04_NO_NULO_{dp}.{vista}.{col}", f"Valores nulos en {col}", n, "= 0", n == 0))
        for claves in exp.get("unicos", []):
            cols = ", ".join(f"`{c}`" for c in claves)
            n = spark.sql(f"SELECT count(*) AS n FROM (SELECT {cols} FROM {fqn} GROUP BY {cols} HAVING count(*) > 1)").collect()[0]["n"]
            resultados.append(resultado("gold", fqn, f"C05_UNICO_{dp}.{vista}", f"Claves repetidas en ({', '.join(claves)})", n, "= 0", n == 0))
        for col, rango in (exp.get("rangos") or {}).items():
            condiciones = []
            if "min" in rango:
                condiciones.append(f"`{col}` < {rango['min']}")
            if "max" in rango:
                condiciones.append(f"`{col}` > {rango['max']}")
            n = spark.sql(f"SELECT count(*) AS n FROM {fqn} WHERE {' OR '.join(condiciones)}").collect()[0]["n"]
            resultados.append(resultado("gold", fqn, f"C06_RANGO_{dp}.{vista}.{col}", f"Valores de {col} fuera de {rango}", n, "= 0", n == 0))
        for col, permitidos in (exp.get("valores_permitidos") or {}).items():
            n = spark.sql(
                f"SELECT count(*) AS n FROM {fqn} WHERE `{col}` IS NOT NULL AND `{col}` NOT IN ({_sql_list(permitidos)})"
            ).collect()[0]["n"]
            resultados.append(resultado("gold", fqn, f"C07_DOMINIO_{dp}.{vista}.{col}", f"Valores de {col} fuera del dominio permitido", n, "= 0", n == 0))

        # SLO de frescura: el dato se recalculó dentro de la ventana comprometida.
        if "frescura_max_horas" in slo:
            horas = spark.sql(
                f"SELECT (unix_timestamp(current_timestamp()) - unix_timestamp(max(actualizado_at))) / 3600.0 AS h FROM {fqn}"
            ).collect()[0]["h"]
            ok = horas is not None and horas <= slo["frescura_max_horas"]
            resultados.append(
                resultado("gold", fqn, f"C08_FRESCURA_{dp}.{vista}", "Horas desde la última actualización del dato", horas, f"<= {slo['frescura_max_horas']}", ok, "ALERTA")
            )
    return resultados


def aplicar_etiquetas(spark, contrato, catalog, gold_schema, log=print):
    """Aplica las etiquetas del contrato (dominio, data_product, clasificación) a cada vista Gold."""
    etiquetas = contrato.get("etiquetas") or {}
    if not etiquetas:
        return 0, []
    tags = ", ".join(f"'{k}' = '{v}'" for k, v in etiquetas.items())
    aplicadas, errores = 0, []
    for vista in contrato["salida"]["vistas"]:
        fqn = f"{catalog}.{gold_schema}.{vista}"
        try:
            spark.sql(f"ALTER VIEW {fqn} SET TAGS ({tags})")
            aplicadas += 1
        except Exception as exc:  # p.ej. políticas de tags gobernados de la cuenta
            errores.append(f"{fqn}: {str(exc).splitlines()[0][:200]}")
    log(f"[TAGS] {contrato['data_product']['id']}: {aplicadas} vistas etiquetadas, {len(errores)} errores")
    return aplicadas, errores
