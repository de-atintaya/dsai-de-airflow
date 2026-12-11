# Databricks notebook source
# MAGIC %md
# MAGIC # 00_parametros — G05 · Data Product `g05_cal_resistencia`
# MAGIC Único lugar donde se definen el catálogo, la ruta del Data Lake, los nombres de tablas y vistas
# MAGIC y los **supuestos de costo**. Los otros notebooks lo cargan con `%run ./00_parametros`.
# MAGIC
# MAGIC **Nombre del catálogo** (regla de la plataforma): `<grupo>_<código del dominio>_<data product>`
# MAGIC
# MAGIC | Parte | Valor | Regla |
# MAGIC |---|---|---|
# MAGIC | Grupo | `g05` | del G01 al G06 |
# MAGIC | Código del dominio | `cal` | tres caracteres en minúscula (Control de Calidad) |
# MAGIC | Data product | `resistencia` | máximo 20 caracteres |
# MAGIC
# MAGIC **Los precios, el volumen y la adopción son supuestos del equipo, no datos de la empresa.**
# MAGIC Se definen aquí como parámetros (no como archivo) y quedan guardados en
# MAGIC `silver.tb_parametros_costo` para que cualquiera pueda ver con qué valores se calculó.

# COMMAND ----------

# Catálogo del Data Product. Debe ser idéntico al que se pidió en "Share Data Product Request".
my_catalog = 'g05_cal_resistencia'

# Carpeta del Data Lake donde el DAG de Airflow `g5_consolidar_plantas` deja un archivo por día:
# ensayos_resistencia_consolidado_AAAAMMDD.csv (cada archivo trae la foto completa de las 12 plantas).
source_path = 'abfss://datalake@stmcdiade.dfs.core.windows.net/raw/airflow/G5/'
source_files = 'ensayos_resistencia_consolidado_*.csv'

# COMMAND ----------

# Bronze: dato crudo tal como llegó al Data Lake
table_bronze_ensayos = f'{my_catalog}.bronze.tb_raw_ensayos_resistencia'

# Silver: ensayos limpios, supuestos de costo y recetas con costo
table_silver_ensayos = f'{my_catalog}.silver.tb_ensayos_resistencia'
table_rechazados = f'{my_catalog}.silver.tb_ensayos_rechazados'
table_dq = f'{my_catalog}.silver.tb_dq_resultados'
table_parametros = f'{my_catalog}.silver.tb_parametros_costo'
table_recetas = f'{my_catalog}.silver.tb_recetas_costo'

# Gold: solo vistas
view_recetas = f'{my_catalog}.gold.vw_recetas_costo'
view_grupo = f'{my_catalog}.gold.vw_ahorro_por_grupo'
view_material = f'{my_catalog}.gold.vw_efecto_por_material'
view_anual = f'{my_catalog}.gold.vw_ahorro_anual'

# COMMAND ----------

# Controles de calidad: si uno no se cumple, Silver no se actualiza.
plantas_esperadas = 12   # plantas que deben venir en el archivo del día
minimo_validos = 0.95    # proporción mínima de ensayos válidos

# COMMAND ----------

# Columnas de la tabla Silver de ensayos que usa el cálculo de costo.
COL = {
    'cemento': 'cemento_kg_m3',
    'escoria': 'escoria_alto_horno_kg_m3',
    'ceniza': 'ceniza_volante_kg_m3',
    'agua': 'agua_kg_m3',
    'aditivo': 'superplastificante_kg_m3',
    'piedra': 'agregado_grueso_kg_m3',
    'arena': 'agregado_fino_kg_m3',
    'edad': 'edad_dias',
    'resistencia': 'resistencia_compresion_mpa',
}

# COMMAND ----------

# (parámetro, valor, unidad, descripción). Las descripciones no deben llevar comillas simples.
PARAMETROS = [
    ('precio_cemento', 0.62, 'S/ por kg', 'Precio supuesto del cemento. Es el usado en la presentacion ejecutiva.'),
    ('precio_escoria', 0.30, 'S/ por kg', 'Precio supuesto de la escoria de alto horno. Por validar con Compras.'),
    ('precio_ceniza', 0.20, 'S/ por kg', 'Precio supuesto de la ceniza volante. Por validar con Compras.'),
    ('precio_aditivo', 8.00, 'S/ por kg', 'Precio supuesto del superplastificante. Por validar con Compras.'),
    ('precio_piedra', 0.06, 'S/ por kg', 'Precio supuesto del agregado grueso. Por validar con Compras.'),
    ('precio_arena', 0.05, 'S/ por kg', 'Precio supuesto del agregado fino. Por validar con Compras.'),
    ('precio_agua', 0.005, 'S/ por kg', 'Precio supuesto del agua. Por validar con Compras.'),
    ('volumen_anual_m3', 300000, 'm3 por año', 'Volumen anual supuesto de concreto. Se reparte por igual entre las recetas.'),
    ('adopcion', 0.61, 'proporcion', 'Parte del volumen de recetas candidatas que se redisena. Meta de la presentacion.'),
    ('resistencia_minima_meta_mpa', 21, 'MPa', 'Solo las recetas con esta resistencia o mas entran en la meta de ahorro.'),
]

# Subconsulta que deja los parámetros como una sola fila (una columna por parámetro).
sql_parametros = (
    'SELECT '
    + ', '.join(f"MAX(CASE WHEN parametro = '{p}' THEN valor END) AS {p}" for p, _, _, _ in PARAMETROS)
    + f' FROM {table_parametros}'
)

# COMMAND ----------

print('Catálogo          :', my_catalog)
print('Data Lake         :', source_path + source_files)
print('Bronze ensayos    :', table_bronze_ensayos)
print('Silver ensayos    :', table_silver_ensayos)
print('Silver rechazados :', table_rechazados)
print('Silver controles  :', table_dq)
print('Silver parámetros :', table_parametros)
print('Silver recetas    :', table_recetas)
for p, v, u, _ in PARAMETROS:
    print(f'  {p:<28} {v:>10} {u}')
