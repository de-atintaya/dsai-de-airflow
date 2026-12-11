-- =============================================================================
-- BRONZE - Tablas de ingesta cruda (todas las columnas de negocio como STRING).
-- Se preserva el nombre original de cada columna del CSV (fidelidad con la fuente)
-- y se agregan metadatos de ingesta. Cada carga reemplaza solo su partición lógica
-- fecha_carga (replaceWhere), por lo que reprocesar una fecha es idempotente.
-- =============================================================================

CREATE TABLE IF NOT EXISTS ${catalog}.${bronze_schema}.lds_clientes_libres_raw (
  periodo STRING COMMENT 'Periodo de facturación informado por la fuente, primer día del mes en texto yyyy-MM-dd (ej. 2025-03-01).',
  numero_cliente STRING COMMENT 'Número de suministro (punto de medición) del cliente libre, tal como llega en el CSV.',
  fecha STRING COMMENT 'Fecha de la lectura en texto yyyy-MM-dd. En esta fuente la hora es el FIN del intervalo, por eso el último intervalo del mes llega con fecha del día siguiente.',
  hora STRING COMMENT 'Hora de la lectura en texto HH:mm. Corresponde al FIN del intervalo de 15 minutos (00:15 a 24:00, donde 24:00 llega como 00:00 del día siguiente).',
  kwh_del_int STRING COMMENT 'Energía activa entregada en el intervalo de 15 minutos, en kWh, como texto sin tipar.',
  tarifa STRING COMMENT 'Código de opción tarifaria del suministro informado por la fuente (MT1, TD1, BT1).',
  nivel_tension STRING COMMENT 'Nivel de tensión del suministro: AT (alta), MT (media) o BT (baja tensión).',
  sector_tipico STRING COMMENT 'Sector típico de distribución definido por la regulación (1, 2 o 3).',
  indica_califica STRING COMMENT 'Indicador de calificación tarifaria informado por la fuente (S o N).',
  CODIGO_CLI STRING COMMENT 'Código comercial del cliente libre. Un mismo cliente puede agrupar varios suministros.',
  HP_HFP STRING COMMENT 'Bandera horaria de la fuente: P = hora punta, FP = fuera de punta.',
  _rescued_data STRING COMMENT 'Valores que no encajaron en el esquema esperado (columnas extra o tipos mal formados), capturados por el lector CSV en formato JSON para no perder información.',
  _source_file STRING COMMENT 'Ruta completa del archivo CSV de origen en ADLS Gen2 (zona Raw).',
  _source_file_modified_at TIMESTAMP COMMENT 'Fecha y hora de última modificación del archivo de origen en ADLS Gen2.',
  _ingested_at TIMESTAMP COMMENT 'Fecha y hora (UTC) en que el registro fue ingerido a Bronze por el pipeline.',
  fecha_carga DATE COMMENT 'Fecha de la partición de carga en Raw (carpeta fecha_carga=YYYY-MM-DD creada por Airflow).'
)
COMMENT 'Bronze - Lecturas de 15 minutos de Clientes Libres de Luz del Sur (CSV separado por punto y coma), copia fiel de la zona Raw con metadatos de ingesta. Fuente: raw/airflow/G1/mediciones/fecha_carga=*/... Clientes Libres LDS.csv'
CLUSTER BY (fecha_carga)
TBLPROPERTIES ('capa' = 'bronze', 'fuente' = 'clientes_libres', 'delta.enableChangeDataFeed' = 'true');

CREATE TABLE IF NOT EXISTS ${catalog}.${bronze_schema}.lds_maximetros_raw (
  periodo STRING COMMENT 'Periodo de facturación informado por la fuente, primer día del mes en texto yyyy-MM-dd (ej. 2025-03-01).',
  numero_cliente STRING COMMENT 'Número de suministro (punto de medición) del cliente regulado con maxímetro, tal como llega en el CSV.',
  fecha STRING COMMENT 'Fecha de la lectura en texto yyyy-MM-dd. En esta fuente la hora es el INICIO del intervalo (00:00 a 23:45).',
  hora STRING COMMENT 'Hora de la lectura en texto HH:mm:ss. Corresponde al INICIO del intervalo de 15 minutos.',
  kwh_del_int STRING COMMENT 'Energía activa entregada en el intervalo de 15 minutos, en kWh, como texto sin tipar.',
  tarifa STRING COMMENT 'Código de opción tarifaria regulada del suministro (BT2, BT3, BT4, BT5A, MT2, MT3, MT4).',
  nivel_tension STRING COMMENT 'Nivel de tensión del suministro: MT (media) o BT (baja tensión).',
  sector_tipico STRING COMMENT 'Sector típico de distribución definido por la regulación (1, 2 o 3).',
  indica_califica STRING COMMENT 'Indicador de calificación tarifaria informado por la fuente (S o N); solo aparece en S para opciones tarifarias con calificación (BT3, BT4, MT3, MT4).',
  CODIGO_CLI STRING COMMENT 'Código comercial del cliente. En esta fuente llega vacío en todos los registros.',
  HP_FHP STRING COMMENT 'Bandera horaria de la fuente: P = hora punta, FP = fuera de punta.',
  _rescued_data STRING COMMENT 'Valores que no encajaron en el esquema esperado (columnas extra o tipos mal formados), capturados por el lector CSV en formato JSON para no perder información.',
  _source_file STRING COMMENT 'Ruta completa del archivo CSV de origen en ADLS Gen2 (zona Raw).',
  _source_file_modified_at TIMESTAMP COMMENT 'Fecha y hora de última modificación del archivo de origen en ADLS Gen2.',
  _ingested_at TIMESTAMP COMMENT 'Fecha y hora (UTC) en que el registro fue ingerido a Bronze por el pipeline.',
  fecha_carga DATE COMMENT 'Fecha de la partición de carga en Raw (carpeta fecha_carga=YYYY-MM-DD creada por Airflow).'
)
COMMENT 'Bronze - Lecturas de 15 minutos de clientes regulados con maxímetro de Luz del Sur (CSV separado por comas), copia fiel de la zona Raw con metadatos de ingesta. Fuente: raw/airflow/G1/mediciones/fecha_carga=*/... maximetros LDS_lote_*.csv'
CLUSTER BY (fecha_carga)
TBLPROPERTIES ('capa' = 'bronze', 'fuente' = 'maximetros', 'delta.enableChangeDataFeed' = 'true');
