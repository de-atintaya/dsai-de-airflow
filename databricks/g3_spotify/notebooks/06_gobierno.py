# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.dropdown("aplicar_grants", "true", ["true", "false"], "Aplicar permisos a grupos")

import yaml

CONTRATOS = [("../contracts/spotify_market_intelligence.yaml", catalog),
             ("../contracts/artist_scouting_radar.yaml", catalog_aar)]


def intentar(sql):
    try:
        spark.sql(sql)
        return True
    except Exception:
        print(f"Omitido (sin permiso): {sql[:80]}...")
        return False

# COMMAND ----------

for ruta, cat in CONTRATOS:
    c = yaml.safe_load(open(ruta))
    etiquetas = f"'data_product' = '{c['data_product']}', 'domain' = '{c['domain']}', 'owner' = 'grupo3'"
    print(f"== {c['data_product']} -> {cat}")

    # Diccionario de datos: el contrato es la fuente y se publica como comentarios en Unity Catalog
    intentar(f"COMMENT ON CATALOG {cat} IS '{c['description'].strip()}'")
    intentar(f"ALTER CATALOG {cat} SET TAGS ({etiquetas})")
    for esquema, texto in c["schemas"].items():
        intentar(f"COMMENT ON SCHEMA {cat}.{esquema} IS '{texto}'")

    for t in c["tables"]:
        nombre = f"{cat}.gold.{t['name']}"
        spark.sql(f"COMMENT ON TABLE {nombre} IS '{t['description']}'")
        spark.sql(f"ALTER TABLE {nombre} SET TAGS ({etiquetas}, 'layer' = 'gold')")
        for col in t["columns"]:
            spark.sql(f"ALTER TABLE {nombre} ALTER COLUMN {col['name']} COMMENT '{col['description']}'")

    # Accesos por capa según el contrato
    if dbutils.widgets.get("aplicar_grants") == "true":
        for capa, grupos in c["access"].items():
            for g in grupos:
                intentar(f"GRANT USE CATALOG ON CATALOG {cat} TO `{g}`")
                intentar(f"GRANT USE SCHEMA, SELECT ON SCHEMA {cat}.{capa} TO `{g}`")

# COMMAND ----------

display(spark.sql(f"DESCRIBE TABLE EXTENDED {catalog_aar}.gold.artist_scouting_radar"))
