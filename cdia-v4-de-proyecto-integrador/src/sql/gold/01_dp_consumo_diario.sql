-- =============================================================================
-- GOLD · DATA PRODUCT 1 · CONSUMO DIARIO DE CLIENTES
-- Dominio: Comercial · Grandes Clientes        Owner: Jefatura de Grandes Clientes
-- Problema de negocio: no se cuenta con visibilidad diaria y oportuna del consumo de
-- los clientes; hoy el consumo se conoce recién al cierre de facturación mensual.
-- Solo vistas (sin tablas físicas en Gold), documentadas a nivel de vista y columna.
-- =============================================================================

CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.dp_consumo_diario_suministro (
  suministro_id COMMENT 'Identificador del suministro (punto de medición).',
  codigo_cliente COMMENT 'Código comercial del cliente libre que agrupa suministros (nulo para clientes regulados).',
  segmento COMMENT 'Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO.',
  tarifa COMMENT 'Opción tarifaria del suministro (ej. MT3, BT4, TD1).',
  nivel_tension COMMENT 'Nivel de tensión: AT, MT o BT.',
  sector_tipico COMMENT 'Sector típico de distribución (1, 2 o 3).',
  periodo COMMENT 'Mes de facturación (primer día del mes).',
  fecha COMMENT 'Día operativo del consumo.',
  tipo_dia COMMENT 'Tipo de día: LABORABLE, SABADO o DOMINGO.',
  energia_kwh COMMENT 'Energía activa consumida en el día, en kWh.',
  energia_hp_kwh COMMENT 'Energía consumida en hora punta (lunes a sábado 18:00-23:00), en kWh.',
  energia_fhp_kwh COMMENT 'Energía consumida fuera de hora punta, en kWh.',
  pct_energia_hp COMMENT 'Porcentaje de la energía del día consumida en hora punta.',
  demanda_max_kw COMMENT 'Máxima demanda de 15 minutos del día, en kW.',
  hora_demanda_max COMMENT 'Hora de inicio (HH:mm) del intervalo de máxima demanda del día.',
  factor_carga COMMENT 'Factor de carga del día (demanda media / demanda máxima, 0 a 1). Valores bajos indican consumo concentrado en picos.',
  energia_ref_mismo_dia_kwh COMMENT 'Energía promedio de hasta 4 mismos días de semana anteriores (referencia de comportamiento habitual), en kWh.',
  variacion_vs_ref_pct COMMENT 'Variación porcentual de la energía del día frente a la referencia del mismo día de semana.',
  alerta_consumo COMMENT 'Clasificación de la variación: SIN_HISTORIA (menos de 2 semanas previas), NORMAL (<25 %), MEDIA (25-50 %), ALTA (>=50 %), REACTIVACION (consumo tras días sin consumo).',
  intervalos_reportados COMMENT 'Intervalos de 15 min con lectura válida en el día (de 96 posibles).',
  completitud_pct COMMENT 'Porcentaje de intervalos reportados sobre los 96 esperados del día.',
  es_dia_completo COMMENT 'TRUE si el día tiene las 96 lecturas de 15 minutos.',
  actualizado_at COMMENT 'Fecha y hora (UTC) en que Silver calculó el dato (frescura del Data Product).'
)
COMMENT 'Data Product 1 - Consumo Diario de Clientes (dominio Comercial - Grandes Clientes). Una fila por suministro y día con energía total, en punta y fuera de punta, máxima demanda, factor de carga, completitud y alerta de variación frente al mismo día de semana. Consumidores: ejecutivos de grandes clientes, facturación y atención al cliente. Fuente: silver.consumo_diario_suministro + silver.dim_suministro.'
AS
WITH d AS (
  SELECT
    c.*,
    avg(c.energia_kwh) OVER w AS energia_ref,
    count(*) OVER w AS semanas_ref
  FROM ${catalog}.${silver_schema}.consumo_diario_suministro c
  WINDOW w AS (
    PARTITION BY c.segmento, c.suministro_id, dayofweek(c.fecha_operativa)
    ORDER BY c.fecha_operativa ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING
  )
)
SELECT
  d.suministro_id,
  s.codigo_cliente,
  d.segmento,
  s.tarifa,
  s.nivel_tension,
  s.sector_tipico,
  d.periodo,
  d.fecha_operativa AS fecha,
  d.tipo_dia,
  round(d.energia_kwh, 3) AS energia_kwh,
  round(d.energia_hp_kwh, 3) AS energia_hp_kwh,
  round(d.energia_fhp_kwh, 3) AS energia_fhp_kwh,
  round(100 * d.energia_hp_kwh / nullif(d.energia_kwh, 0), 2) AS pct_energia_hp,
  round(d.demanda_max_kw, 3) AS demanda_max_kw,
  date_format(d.ts_demanda_max, 'HH:mm') AS hora_demanda_max,
  round(d.factor_carga, 4) AS factor_carga,
  round(d.energia_ref, 3) AS energia_ref_mismo_dia_kwh,
  round(100 * (d.energia_kwh - d.energia_ref) / nullif(d.energia_ref, 0), 2) AS variacion_vs_ref_pct,
  CASE
    WHEN d.semanas_ref < 2 THEN 'SIN_HISTORIA'
    WHEN d.energia_ref = 0 AND d.energia_kwh > 0 THEN 'REACTIVACION'
    WHEN abs(d.energia_kwh - d.energia_ref) / nullif(d.energia_ref, 0) >= 0.50 THEN 'ALTA'
    WHEN abs(d.energia_kwh - d.energia_ref) / nullif(d.energia_ref, 0) >= 0.25 THEN 'MEDIA'
    ELSE 'NORMAL'
  END AS alerta_consumo,
  d.intervalos_reportados,
  round(100 * d.intervalos_reportados / 96, 2) AS completitud_pct,
  d.intervalos_reportados = 96 AS es_dia_completo,
  d._silver_updated_at AS actualizado_at
FROM d
JOIN ${catalog}.${silver_schema}.dim_suministro s
  ON s.suministro_id = d.suministro_id AND s.segmento = d.segmento;

CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.dp_consumo_mensual_suministro (
  suministro_id COMMENT 'Identificador del suministro (punto de medición).',
  codigo_cliente COMMENT 'Código comercial del cliente libre que agrupa suministros (nulo para clientes regulados).',
  segmento COMMENT 'Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO.',
  tarifa COMMENT 'Opción tarifaria del suministro.',
  nivel_tension COMMENT 'Nivel de tensión: AT, MT o BT.',
  sector_tipico COMMENT 'Sector típico de distribución (1, 2 o 3).',
  periodo COMMENT 'Mes de facturación (primer día del mes).',
  dias_con_lectura COMMENT 'Días del mes con al menos una lectura válida.',
  dias_completos COMMENT 'Días del mes con las 96 lecturas de 15 minutos.',
  energia_kwh COMMENT 'Energía activa total del mes, en kWh.',
  energia_hp_kwh COMMENT 'Energía del mes consumida en hora punta, en kWh.',
  energia_fhp_kwh COMMENT 'Energía del mes consumida fuera de hora punta, en kWh.',
  pct_energia_hp COMMENT 'Porcentaje de la energía del mes consumida en hora punta.',
  energia_promedio_diaria_kwh COMMENT 'Energía promedio por día con lectura, en kWh.',
  demanda_max_kw COMMENT 'Máxima demanda de 15 minutos del mes, en kW.',
  fecha_hora_demanda_max COMMENT 'Inicio del intervalo de máxima demanda del mes.',
  factor_carga_mensual COMMENT 'Factor de carga del mes: demanda media del mes / máxima demanda del mes.',
  completitud_pct COMMENT 'Intervalos reportados sobre los esperados del mes (días del mes x 96), en porcentaje.',
  actualizado_at COMMENT 'Fecha y hora (UTC) en que Silver calculó el dato.'
)
COMMENT 'Data Product 1 - Consumo Diario de Clientes: vista de resumen mensual por suministro (energía total y en punta, máxima demanda, factor de carga y completitud). Sirve para conciliar con facturación y priorizar la gestión comercial. Fuente: silver.consumo_diario_suministro + silver.dim_suministro.'
AS
SELECT
  d.suministro_id,
  s.codigo_cliente,
  d.segmento,
  s.tarifa,
  s.nivel_tension,
  s.sector_tipico,
  d.periodo,
  CAST(count(*) AS INT) AS dias_con_lectura,
  CAST(count_if(d.intervalos_reportados = 96) AS INT) AS dias_completos,
  round(sum(d.energia_kwh), 3) AS energia_kwh,
  round(sum(d.energia_hp_kwh), 3) AS energia_hp_kwh,
  round(sum(d.energia_fhp_kwh), 3) AS energia_fhp_kwh,
  round(100 * sum(d.energia_hp_kwh) / nullif(sum(d.energia_kwh), 0), 2) AS pct_energia_hp,
  round(avg(d.energia_kwh), 3) AS energia_promedio_diaria_kwh,
  round(max(d.demanda_max_kw), 3) AS demanda_max_kw,
  max_by(d.ts_demanda_max, d.demanda_max_kw) AS fecha_hora_demanda_max,
  round((sum(d.energia_kwh) / (sum(d.intervalos_reportados) * 0.25)) / nullif(max(d.demanda_max_kw), 0), 4) AS factor_carga_mensual,
  round(100 * sum(d.intervalos_reportados) / (day(last_day(d.periodo)) * 96), 2) AS completitud_pct,
  max(d._silver_updated_at) AS actualizado_at
FROM ${catalog}.${silver_schema}.consumo_diario_suministro d
JOIN ${catalog}.${silver_schema}.dim_suministro s
  ON s.suministro_id = d.suministro_id AND s.segmento = d.segmento
GROUP BY d.suministro_id, s.codigo_cliente, d.segmento, s.tarifa, s.nivel_tension, s.sector_tipico, d.periodo;
