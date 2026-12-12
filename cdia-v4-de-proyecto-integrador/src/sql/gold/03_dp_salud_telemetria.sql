-- =============================================================================
-- GOLD · DATA PRODUCT 3 · SALUD DE LA TELEMETRÍA DE MEDIDORES
-- Dominio: Operaciones · Medición              Owner: Jefatura de Medición y Telemedida
-- Problema de negocio: medidores que dejan de comunicar o reportan 0 kWh se detectan
-- recién al facturar (consumos estimados, reclamos y energía no facturada).
-- =============================================================================

CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.dp_salud_telemetria_suministro (
  suministro_id COMMENT 'Identificador del suministro (punto de medición).',
  codigo_cliente COMMENT 'Código comercial del cliente libre (nulo para clientes regulados).',
  segmento COMMENT 'Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO.',
  tarifa COMMENT 'Opción tarifaria del suministro.',
  nivel_tension COMMENT 'Nivel de tensión: AT, MT o BT.',
  sector_tipico COMMENT 'Sector típico de distribución (1, 2 o 3).',
  periodo COMMENT 'Mes evaluado (primer día del mes).',
  intervalos_esperados COMMENT 'Intervalos de 15 min esperados en el mes (días del mes x 96).',
  intervalos_reportados COMMENT 'Intervalos de 15 min con lectura válida en el mes.',
  intervalos_faltantes COMMENT 'Intervalos esperados sin lectura (huecos de comunicación).',
  completitud_pct COMMENT 'Porcentaje de intervalos reportados sobre los esperados.',
  dias_sin_lectura COMMENT 'Días del mes sin ninguna lectura del medidor.',
  dias_incompletos COMMENT 'Días con lectura pero con menos de 96 intervalos.',
  dias_todo_cero COMMENT 'Días en que todas las lecturas fueron 0 kWh.',
  pct_intervalos_cero COMMENT 'Porcentaje de intervalos reportados con 0 kWh.',
  energia_mes_kwh COMMENT 'Energía registrada en el mes, en kWh (para dimensionar el impacto en facturación).',
  ultima_lectura_ts COMMENT 'Inicio del último intervalo leído del suministro (histórico).',
  estado_telemetria COMMENT 'Diagnóstico: SIN_COMUNICACION (completitud < 50 %), SIN_CONSUMO_REGISTRADO (todas las lecturas en 0), INTERMITENTE (completitud < 98 %), CEROS_FRECUENTES (>= 50 % de intervalos en 0) u OK.',
  prioridad_atencion COMMENT 'Prioridad para la cuadrilla de medición: 1 = alta, 2 = media, 3 = sin acción.',
  accion_sugerida COMMENT 'Acción operativa sugerida según el diagnóstico.',
  actualizado_at COMMENT 'Fecha y hora (UTC) en que Silver calculó el dato.'
)
COMMENT 'Data Product 3 - Salud de la Telemetría de Medidores (dominio Operaciones - Medición). Una fila por suministro y mes con completitud de lecturas, huecos, días en cero y un diagnóstico con prioridad y acción sugerida. Consumidores: jefatura de medición, cuadrillas de campo y facturación (para evitar consumos estimados). Fuente: silver.consumo_diario_suministro + silver.dim_suministro.'
AS
WITH periodos AS (
  SELECT DISTINCT periodo FROM ${catalog}.${silver_schema}.consumo_diario_suministro
),
base AS (
  -- Todos los suministros conocidos x cada mes desde su primera lectura: un medidor que deja
  -- de comunicar por completo también aparece (con 0 % de completitud).
  SELECT s.suministro_id, s.segmento, p.periodo
  FROM ${catalog}.${silver_schema}.dim_suministro s
  CROSS JOIN periodos p
  WHERE p.periodo >= trunc(s.primera_lectura_ts, 'MM')
),
agg AS (
  SELECT
    d.suministro_id, d.segmento, d.periodo,
    count(*) AS dias_con_lectura,
    count_if(d.intervalos_reportados < 96) AS dias_incompletos,
    count_if(d.intervalos_cero = d.intervalos_reportados) AS dias_todo_cero,
    sum(d.intervalos_reportados) AS intervalos_reportados,
    sum(d.intervalos_cero) AS intervalos_cero,
    round(sum(d.energia_kwh), 6) AS energia_kwh,
    max(d._silver_updated_at) AS actualizado_at
  FROM ${catalog}.${silver_schema}.consumo_diario_suministro d
  GROUP BY d.suministro_id, d.segmento, d.periodo
),
diag AS (
  SELECT
    b.suministro_id, b.segmento, b.periodo,
    day(last_day(b.periodo)) * 96 AS intervalos_esperados,
    coalesce(a.intervalos_reportados, 0) AS intervalos_reportados,
    coalesce(a.intervalos_cero, 0) AS intervalos_cero,
    day(last_day(b.periodo)) - coalesce(a.dias_con_lectura, 0) AS dias_sin_lectura,
    coalesce(a.dias_incompletos, 0) AS dias_incompletos,
    coalesce(a.dias_todo_cero, 0) AS dias_todo_cero,
    coalesce(a.energia_kwh, 0D) AS energia_kwh,
    a.actualizado_at
  FROM base b
  LEFT JOIN agg a ON a.suministro_id = b.suministro_id AND a.segmento = b.segmento AND a.periodo = b.periodo
),
estado AS (
  SELECT
    diag.*,
    100.0 * intervalos_reportados / intervalos_esperados AS completitud,
    100.0 * intervalos_cero / nullif(intervalos_reportados, 0) AS pct_cero,
    CASE
      WHEN 100.0 * intervalos_reportados / intervalos_esperados < 50 THEN 'SIN_COMUNICACION'
      WHEN intervalos_cero = intervalos_reportados THEN 'SIN_CONSUMO_REGISTRADO'
      WHEN 100.0 * intervalos_reportados / intervalos_esperados < 98 THEN 'INTERMITENTE'
      WHEN 100.0 * intervalos_cero / intervalos_reportados >= 50 THEN 'CEROS_FRECUENTES'
      ELSE 'OK'
    END AS estado_telemetria
  FROM diag
)
SELECT
  e.suministro_id,
  s.codigo_cliente,
  e.segmento,
  s.tarifa,
  s.nivel_tension,
  s.sector_tipico,
  e.periodo,
  CAST(e.intervalos_esperados AS INT) AS intervalos_esperados,
  CAST(e.intervalos_reportados AS INT) AS intervalos_reportados,
  CAST(e.intervalos_esperados - e.intervalos_reportados AS INT) AS intervalos_faltantes,
  round(e.completitud, 2) AS completitud_pct,
  CAST(e.dias_sin_lectura AS INT) AS dias_sin_lectura,
  CAST(e.dias_incompletos AS INT) AS dias_incompletos,
  CAST(e.dias_todo_cero AS INT) AS dias_todo_cero,
  round(e.pct_cero, 2) AS pct_intervalos_cero,
  round(e.energia_kwh, 3) AS energia_mes_kwh,
  s.ultima_lectura_ts,
  e.estado_telemetria,
  CASE e.estado_telemetria
    WHEN 'SIN_COMUNICACION' THEN 1
    WHEN 'SIN_CONSUMO_REGISTRADO' THEN 1
    WHEN 'INTERMITENTE' THEN 2
    WHEN 'CEROS_FRECUENTES' THEN 2
    ELSE 3
  END AS prioridad_atencion,
  CASE e.estado_telemetria
    WHEN 'SIN_COMUNICACION' THEN 'Revisar comunicación del medidor (módem, SIM, antena) y programar lectura en sitio.'
    WHEN 'SIN_CONSUMO_REGISTRADO' THEN 'Verificar si el suministro está activo; inspeccionar medidor, transformadores de medida y posibles conexiones directas.'
    WHEN 'INTERMITENTE' THEN 'Revisar calidad de enlace y descargar memoria del medidor para completar huecos.'
    WHEN 'CEROS_FRECUENTES' THEN 'Contrastar con el perfil histórico del cliente; validar operación estacional o falla de medición.'
    ELSE 'Sin acción: telemetría completa y consistente.'
  END AS accion_sugerida,
  e.actualizado_at
FROM estado e
JOIN ${catalog}.${silver_schema}.dim_suministro s
  ON s.suministro_id = e.suministro_id AND s.segmento = e.segmento;

CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.dp_salud_telemetria_resumen (
  periodo COMMENT 'Mes evaluado (primer día del mes).',
  segmento COMMENT 'Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO.',
  estado_telemetria COMMENT 'Diagnóstico de telemetría (SIN_COMUNICACION, SIN_CONSUMO_REGISTRADO, INTERMITENTE, CEROS_FRECUENTES, OK).',
  suministros COMMENT 'Cantidad de suministros en el estado.',
  pct_suministros COMMENT 'Porcentaje de suministros del segmento y mes en el estado.',
  completitud_promedio_pct COMMENT 'Completitud promedio de lecturas de los suministros en el estado.',
  intervalos_faltantes COMMENT 'Total de intervalos de 15 min sin lectura en el estado.',
  energia_mes_kwh COMMENT 'Energía registrada en el mes por los suministros del estado, en kWh.',
  actualizado_at COMMENT 'Fecha y hora (UTC) de la última actualización del dato en Silver.'
)
COMMENT 'Data Product 3 - Salud de la Telemetría: resumen ejecutivo por mes, segmento y diagnóstico (cuántos medidores están sin comunicación, sin consumo, intermitentes u OK). Indicador de gestión para la jefatura de medición. Fuente: gold.dp_salud_telemetria_suministro.'
AS
SELECT
  periodo,
  segmento,
  estado_telemetria,
  CAST(count(*) AS INT) AS suministros,
  round(100.0 * count(*) / sum(count(*)) OVER (PARTITION BY periodo, segmento), 2) AS pct_suministros,
  round(avg(completitud_pct), 2) AS completitud_promedio_pct,
  CAST(sum(intervalos_faltantes) AS BIGINT) AS intervalos_faltantes,
  round(sum(energia_mes_kwh), 3) AS energia_mes_kwh,
  max(actualizado_at) AS actualizado_at
FROM ${catalog}.${gold_schema}.dp_salud_telemetria_suministro
GROUP BY periodo, segmento, estado_telemetria;
