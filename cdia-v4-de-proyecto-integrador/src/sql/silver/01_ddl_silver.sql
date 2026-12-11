-- =============================================================================
-- SILVER - Modelo conformado de mediciones (Clientes Libres + Maxímetros).
--   dim_suministro              : 1 fila por suministro (SCD tipo 1, MERGE)
--   fact_lectura_15min          : 1 fila por suministro e intervalo de 15 min (MERGE incremental)
--   consumo_diario_suministro   : agregado diario por suministro (recalculado por periodo)
--   lecturas_cuarentena         : registros rechazados por reglas de calidad, con motivo
--   dq_resultados               : bitácora de controles de calidad por ejecución
-- =============================================================================

CREATE TABLE IF NOT EXISTS ${catalog}.${silver_schema}.dim_suministro (
  suministro_id BIGINT NOT NULL COMMENT 'Identificador del suministro (punto de medición), numero_cliente de la fuente convertido a entero. Clave de la dimensión.',
  segmento STRING NOT NULL COMMENT 'Segmento comercial del suministro: CLIENTE_LIBRE (mercado libre) o REGULADO_MAXIMETRO (cliente regulado con medidor de máxima demanda).',
  codigo_cliente STRING COMMENT 'Código comercial del cliente (CODIGO_CLI). Solo existe para clientes libres; un cliente puede tener varios suministros.',
  tarifa STRING COMMENT 'Opción tarifaria vigente del suministro según la última lectura (ej. MT3, BT4, TD1).',
  nivel_tension STRING COMMENT 'Nivel de tensión: AT (alta), MT (media) o BT (baja tensión).',
  sector_tipico INT COMMENT 'Sector típico de distribución definido por la regulación (1, 2 o 3).',
  indica_califica STRING COMMENT 'Indicador de calificación tarifaria declarado por la fuente (S o N). Se interpreta S = calificado presente en punta; interpretación a confirmar con el área comercial.',
  aplica_calificacion BOOLEAN COMMENT 'TRUE si la opción tarifaria exige calificación presente/fuera de punta (BT3, BT4, MT3, MT4).',
  primera_lectura_ts TIMESTAMP COMMENT 'Inicio del primer intervalo de 15 min registrado para el suministro.',
  ultima_lectura_ts TIMESTAMP COMMENT 'Inicio del último intervalo de 15 min registrado para el suministro.',
  fecha_carga DATE COMMENT 'Última partición fecha_carga de Raw que actualizó el suministro.',
  _silver_updated_at TIMESTAMP COMMENT 'Fecha y hora (UTC) de la última actualización del registro en Silver.'
)
COMMENT 'Silver - Dimensión de suministros (puntos de medición) de Clientes Libres y Maxímetros con sus atributos tarifarios. Una fila por suministro, actualizada por MERGE (SCD tipo 1).'
TBLPROPERTIES ('capa' = 'silver', 'delta.enableChangeDataFeed' = 'true');

CREATE TABLE IF NOT EXISTS ${catalog}.${silver_schema}.fact_lectura_15min (
  suministro_id BIGINT NOT NULL COMMENT 'Identificador del suministro (FK a dim_suministro).',
  segmento STRING NOT NULL COMMENT 'Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO.',
  periodo DATE COMMENT 'Mes de facturación al que pertenece la lectura (primer día del mes).',
  fecha_operativa DATE NOT NULL COMMENT 'Día al que pertenece el intervalo, calculado con la hora de inicio del intervalo (normaliza las convenciones de cada fuente).',
  intervalo_dia INT NOT NULL COMMENT 'Número de intervalo de 15 min dentro del día operativo, de 1 (00:00-00:15) a 96 (23:45-24:00).',
  ts_inicio TIMESTAMP NOT NULL COMMENT 'Fecha y hora local de inicio del intervalo de 15 minutos.',
  ts_fin TIMESTAMP NOT NULL COMMENT 'Fecha y hora local de fin del intervalo de 15 minutos.',
  energia_kwh DOUBLE COMMENT 'Energía activa consumida en el intervalo, en kWh.',
  demanda_kw DOUBLE COMMENT 'Demanda media del intervalo en kW (energia_kwh x 4).',
  es_hora_punta BOOLEAN COMMENT 'TRUE si el intervalo cae en hora punta regulada: lunes a sábado, de 18:00 a 23:00 (inicio del intervalo entre 18:00 y 22:45).',
  bandera_hp_fuente STRING COMMENT 'Bandera horaria original de la fuente (P o FP), conservada para auditoría.',
  tipo_dia STRING COMMENT 'Tipo de día operativo: LABORABLE (lunes a viernes), SABADO o DOMINGO.',
  fecha_carga DATE COMMENT 'Partición fecha_carga de Raw de la que proviene la versión vigente de la lectura.',
  _source_file STRING COMMENT 'Archivo CSV de origen de la versión vigente de la lectura.',
  _ingested_at TIMESTAMP COMMENT 'Momento de ingesta a Bronze de la versión vigente de la lectura.',
  _silver_updated_at TIMESTAMP COMMENT 'Fecha y hora (UTC) de la última inserción o actualización del registro en Silver.'
)
COMMENT 'Silver - Hechos de lecturas de 15 minutos de ambos segmentos, tipadas, validadas, deduplicadas y normalizadas a intervalos 1-96 por día operativo. Clave lógica: (segmento, suministro_id, ts_inicio). Carga incremental por MERGE.'
CLUSTER BY (fecha_operativa, suministro_id)
TBLPROPERTIES ('capa' = 'silver', 'delta.enableChangeDataFeed' = 'true');

CREATE TABLE IF NOT EXISTS ${catalog}.${silver_schema}.consumo_diario_suministro (
  suministro_id BIGINT NOT NULL COMMENT 'Identificador del suministro (FK a dim_suministro).',
  segmento STRING NOT NULL COMMENT 'Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO.',
  periodo DATE COMMENT 'Mes de facturación (primer día del mes).',
  fecha_operativa DATE NOT NULL COMMENT 'Día operativo agregado.',
  tipo_dia STRING COMMENT 'Tipo de día: LABORABLE, SABADO o DOMINGO.',
  intervalos_reportados INT COMMENT 'Cantidad de intervalos de 15 min con lectura válida en el día (máximo 96).',
  intervalos_cero INT COMMENT 'Cantidad de intervalos con energía igual a 0 kWh.',
  energia_kwh DOUBLE COMMENT 'Energía activa total del día, en kWh.',
  energia_hp_kwh DOUBLE COMMENT 'Energía activa consumida en hora punta (lunes a sábado 18:00-23:00), en kWh.',
  energia_fhp_kwh DOUBLE COMMENT 'Energía activa consumida fuera de hora punta, en kWh.',
  demanda_max_kw DOUBLE COMMENT 'Máxima demanda de 15 minutos del día, en kW.',
  ts_demanda_max TIMESTAMP COMMENT 'Inicio del intervalo en que ocurrió la máxima demanda del día.',
  demanda_max_hp_kw DOUBLE COMMENT 'Máxima demanda de 15 minutos dentro de hora punta, en kW (nulo en domingos).',
  demanda_media_kw DOUBLE COMMENT 'Demanda media del día en kW: energia_kwh / (intervalos_reportados x 0.25 h).',
  factor_carga DOUBLE COMMENT 'Factor de carga diario: demanda_media_kw / demanda_max_kw (0 a 1).',
  _silver_updated_at TIMESTAMP COMMENT 'Fecha y hora (UTC) de cálculo del agregado.'
)
COMMENT 'Silver - Agregado diario por suministro (energía, energía en punta y fuera de punta, máxima demanda, factor de carga y completitud). Se recalcula por periodo afectado en cada carga.'
CLUSTER BY (periodo, suministro_id)
TBLPROPERTIES ('capa' = 'silver');

CREATE TABLE IF NOT EXISTS ${catalog}.${silver_schema}.lecturas_cuarentena (
  segmento STRING COMMENT 'Segmento de la fuente del registro rechazado: CLIENTE_LIBRE o REGULADO_MAXIMETRO.',
  numero_cliente STRING COMMENT 'Valor original de numero_cliente del registro rechazado.',
  fecha STRING COMMENT 'Valor original de fecha del registro rechazado.',
  hora STRING COMMENT 'Valor original de hora del registro rechazado.',
  kwh_del_int STRING COMMENT 'Valor original de energía del intervalo del registro rechazado.',
  motivos_rechazo ARRAY<STRING> COMMENT 'Códigos de las reglas de calidad incumplidas (ej. R03_FECHA_HORA_INVALIDA, R05_KWH_NEGATIVO).',
  fecha_carga DATE COMMENT 'Partición fecha_carga de Raw del registro rechazado.',
  _source_file STRING COMMENT 'Archivo CSV de origen del registro rechazado.',
  _ingested_at TIMESTAMP COMMENT 'Momento de ingesta a Bronze del registro rechazado.',
  _quarantined_at TIMESTAMP COMMENT 'Fecha y hora (UTC) en que el registro fue enviado a cuarentena.'
)
COMMENT 'Silver - Cuarentena de lecturas que incumplen reglas de calidad (claves nulas, fecha u hora inválida, energía no numérica, negativa o físicamente imposible). Se reemplaza por fecha_carga y segmento para permitir corrección y reproceso.'
TBLPROPERTIES ('capa' = 'silver');

CREATE TABLE IF NOT EXISTS ${catalog}.${silver_schema}.dq_resultados (
  run_id STRING COMMENT 'Identificador de la ejecución del job de Databricks que evaluó el control.',
  fecha_carga DATE COMMENT 'Partición fecha_carga evaluada.',
  capa STRING COMMENT 'Capa evaluada: bronze, silver o gold.',
  objeto STRING COMMENT 'Tabla o vista evaluada (nombre totalmente calificado).',
  regla STRING COMMENT 'Código de la regla o control de calidad (ej. DQ01_RECONCILIACION).',
  descripcion STRING COMMENT 'Descripción legible del control evaluado.',
  valor DOUBLE COMMENT 'Valor medido por el control (conteo, porcentaje o ratio).',
  umbral STRING COMMENT 'Condición esperada para aprobar el control (ej. = 0, >= 95).',
  estado STRING COMMENT 'Resultado del control: OK, ALERTA (no bloquea) o ERROR (detiene el pipeline).',
  evaluado_at TIMESTAMP COMMENT 'Fecha y hora (UTC) de evaluación del control.'
)
COMMENT 'Silver - Bitácora de controles de calidad y gobierno por ejecución del pipeline (reconciliación, duplicados, completitud, cobertura de COMMENT, contratos). Alimenta el monitoreo del Data Product.'
TBLPROPERTIES ('capa' = 'silver');
