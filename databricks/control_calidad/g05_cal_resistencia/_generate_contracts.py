# Databricks notebook source
# MAGIC %md
# MAGIC # Contratos de datos · g05_cal_resistencia
# MAGIC Genera un contrato por cada vista de Gold con la función `get_data_contract` de la plataforma del curso
# MAGIC y lo guarda como `<vista>.yaml` junto a este notebook. Ejecutar en `DSAI's Cluster`, después de `04_gold_recetas_costo`.

# COMMAND ----------

# MAGIC %run /Shared/12_datamesh_architecture/data_platform/data_contracts

# COMMAND ----------

help(get_data_contract)

# COMMAND ----------

import yaml

print([t.name for t in spark.catalog.listTables("g05_cal_resistencia.gold")])

def guardar_contrato(contrato, vista):
    texto = contrato if isinstance(contrato, str) else yaml.safe_dump(contrato, allow_unicode=True, sort_keys=False)
    with open(f'{vista}.yaml', 'w', encoding='utf-8') as archivo:
        archivo.write(texto)
    print(texto)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Contract: Recetas por costo

# COMMAND ----------

data_contract = get_data_contract(
    catalog_name = 'g05_cal_resistencia',
    schema_name = 'gold',
    table_name = 'vw_recetas_costo',
    data_product_name = 'resistencia',
    domain_name = 'calidad',
    owner_email = 'edwin.tapia@utec.edu.pe',
    freshness = 'updated_daily',
    rules_field_not_null = ['receta_id', 'grupo_resistencia', 'cemento_kg_m3', 'resistencia_28d_mpa', 'es_candidata', 'costo_m3'],
    rules_field_email = None,
    rules_field_dob = None
    )
guardar_contrato(data_contract, 'vw_recetas_costo')

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Contract: Ahorro por grupo de resistencia

# COMMAND ----------

data_contract = get_data_contract(
    catalog_name = 'g05_cal_resistencia',
    schema_name = 'gold',
    table_name = 'vw_ahorro_por_grupo',
    data_product_name = 'resistencia',
    domain_name = 'calidad',
    owner_email = 'edwin.tapia@utec.edu.pe',
    freshness = 'updated_daily',
    rules_field_not_null = ['grupo_orden', 'grupo_resistencia', 'recetas', 'costo_tipico_m3'],
    rules_field_email = None,
    rules_field_dob = None
    )
guardar_contrato(data_contract, 'vw_ahorro_por_grupo')

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Contract: Efecto por material

# COMMAND ----------

data_contract = get_data_contract(
    catalog_name = 'g05_cal_resistencia',
    schema_name = 'gold',
    table_name = 'vw_efecto_por_material',
    data_product_name = 'resistencia',
    domain_name = 'calidad',
    owner_email = 'edwin.tapia@utec.edu.pe',
    freshness = 'updated_daily',
    rules_field_not_null = ['material', 'precio_soles_kg', 'efecto_soles_m3'],
    rules_field_email = None,
    rules_field_dob = None
    )
guardar_contrato(data_contract, 'vw_efecto_por_material')

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Contract: Ahorro anual

# COMMAND ----------

data_contract = get_data_contract(
    catalog_name = 'g05_cal_resistencia',
    schema_name = 'gold',
    table_name = 'vw_ahorro_anual',
    data_product_name = 'resistencia',
    domain_name = 'calidad',
    owner_email = 'edwin.tapia@utec.edu.pe',
    freshness = 'updated_daily',
    rules_field_not_null = ['volumen_anual_m3', 'recetas_28d', 'ahorro_anual_soles'],
    rules_field_email = None,
    rules_field_dob = None
    )
guardar_contrato(data_contract, 'vw_ahorro_anual')
