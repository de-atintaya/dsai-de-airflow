-- =============================================================================
-- GOLD · DATA PRODUCT 2 · MONITOREO DE MÁXIMA DEMANDA (MAXÍMETROS)
-- Dominio: Comercial · Tarifas y Grandes Clientes     Owner: Jefatura de Gestión Tarifaria
-- Problema de negocio: la máxima demanda (kW) define el cargo por potencia y la
-- calificación tarifaria (presente / fuera de punta), pero hoy solo se conoce al
-- facturar; no hay alertas tempranas de picos ni control de calificaciones erradas.
-- =============================================================================

CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.dp_maxima_demanda_mensual (
  suministro_id COMMENT 'Identificador del suministro (punto de medición).',
  codigo_cliente COMMENT 'Código comercial del cliente libre (nulo para clientes regulados).',
  segmento COMMENT 'Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO.',
  tarifa COMMENT 'Opción tarifaria del suministro.',
  nivel_tension COMMENT 'Nivel de tensión: AT, MT o BT.',
  periodo COMMENT 'Mes de facturación (primer día del mes).',
  demanda_max_kw COMMENT 'Máxima demanda de 15 minutos del mes, en kW (base del cargo por potencia).',
  fecha_hora_demanda_max COMMENT 'Inicio del intervalo de 15 min en que ocurrió la máxima demanda del mes.',
  demanda_max_hp_kw COMMENT 'Máxima demanda registrada dentro de hora punta (lunes a sábado 18:00-23:00), en kW.',
  fecha_hora_demanda_max_hp COMMENT 'Inicio del intervalo de la máxima demanda en hora punta.',
  pico_en_hora_punta COMMENT 'TRUE si la máxima demanda del mes ocurrió en hora punta.',
  energia_hp_kwh COMMENT 'Energía del mes consumida en hora punta, en kWh.',
  horas_punta_mes COMMENT 'Horas de punta del mes: días de lunes a sábado x 5 horas.',
  demanda_media_hp_kw COMMENT 'Demanda media en hora punta: energia_hp_kwh / horas_punta_mes, en kW.',
  factor_calificacion COMMENT 'Cociente demanda_media_hp_kw / demanda_max_kw usado para calificar al usuario (>= 0.5 presente en punta).',
  calificacion_estimada COMMENT 'Calificación tarifaria estimada con la medición: PRESENTE_EN_PUNTA o FUERA_DE_PUNTA (solo opciones BT3, BT4, MT3, MT4; nulo si no aplica).',
  indica_califica COMMENT 'Indicador de calificación declarado por la fuente (S = presente en punta, N = fuera de punta; interpretación a confirmar con el área comercial).',
  posible_recalificacion COMMENT 'TRUE si la calificación estimada difiere de la declarada: candidato a revisión tarifaria (riesgo de ingreso o reclamo).',
  ranking_demanda_tarifa COMMENT 'Posición del suministro por máxima demanda dentro de su opción tarifaria en el mes (1 = mayor demanda).',
  actualizado_at COMMENT 'Fecha y hora (UTC) en que Silver calculó el dato.'
)
COMMENT 'Data Product 2 - Monitoreo de Máxima Demanda (dominio Comercial - Tarifas). Una fila por suministro y mes con la máxima demanda total y en punta, su momento, la demanda media en punta y la calificación tarifaria estimada frente a la declarada. Consumidores: gestión tarifaria, ejecutivos de grandes clientes y planeamiento de red. Fuente: silver.consumo_diario_suministro + silver.dim_suministro.'
AS
WITH m AS (
  SELECT
    d.suministro_id,
    d.segmento,
    d.periodo,
    max(d.demanda_max_kw) AS demanda_max_kw,
    max_by(d.ts_demanda_max, d.demanda_max_kw) AS fecha_hora_demanda_max,
    max(d.demanda_max_hp_kw) AS demanda_max_hp_kw,
    round(sum(d.energia_hp_kwh), 6) AS energia_hp_kwh,
    max(d._silver_updated_at) AS actualizado_at
  FROM ${catalog}.${silver_schema}.consumo_diario_suministro d
  GROUP BY d.suministro_id, d.segmento, d.periodo
),
pico_hp AS (
  SELECT f.suministro_id, f.segmento, f.periodo,
         max_by(f.ts_inicio, struct(f.demanda_kw, -unix_timestamp(f.ts_inicio))) AS fecha_hora_demanda_max_hp
  FROM ${catalog}.${silver_schema}.fact_lectura_15min f
  WHERE f.es_hora_punta
  GROUP BY f.suministro_id, f.segmento, f.periodo
),
calc AS (
  SELECT
    m.*,
    p.fecha_hora_demanda_max_hp,
    size(filter(sequence(m.periodo, last_day(m.periodo)), x -> dayofweek(x) <> 1)) * 5 AS horas_punta_mes
  FROM m
  LEFT JOIN pico_hp p ON p.suministro_id = m.suministro_id AND p.segmento = m.segmento AND p.periodo = m.periodo
)
SELECT
  c.suministro_id,
  s.codigo_cliente,
  c.segmento,
  s.tarifa,
  s.nivel_tension,
  c.periodo,
  round(c.demanda_max_kw, 3) AS demanda_max_kw,
  c.fecha_hora_demanda_max,
  round(c.demanda_max_hp_kw, 3) AS demanda_max_hp_kw,
  c.fecha_hora_demanda_max_hp,
  coalesce(c.demanda_max_hp_kw >= c.demanda_max_kw, FALSE) AS pico_en_hora_punta,
  round(c.energia_hp_kwh, 3) AS energia_hp_kwh,
  c.horas_punta_mes,
  round(c.energia_hp_kwh / c.horas_punta_mes, 3) AS demanda_media_hp_kw,
  round((c.energia_hp_kwh / c.horas_punta_mes) / nullif(c.demanda_max_kw, 0), 4) AS factor_calificacion,
  CASE
    WHEN NOT s.aplica_calificacion OR c.demanda_max_kw = 0 THEN NULL
    WHEN (c.energia_hp_kwh / c.horas_punta_mes) / c.demanda_max_kw >= 0.5 THEN 'PRESENTE_EN_PUNTA'
    ELSE 'FUERA_DE_PUNTA'
  END AS calificacion_estimada,
  s.indica_califica,
  CASE
    WHEN NOT s.aplica_calificacion OR c.demanda_max_kw = 0 THEN FALSE
    ELSE ((c.energia_hp_kwh / c.horas_punta_mes) / c.demanda_max_kw >= 0.5) <> (s.indica_califica = 'S')
  END AS posible_recalificacion,
  CAST(rank() OVER (PARTITION BY s.tarifa, c.periodo ORDER BY c.demanda_max_kw DESC) AS INT) AS ranking_demanda_tarifa,
  c.actualizado_at
FROM calc c
JOIN ${catalog}.${silver_schema}.dim_suministro s
  ON s.suministro_id = c.suministro_id AND s.segmento = c.segmento;

CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.dp_alertas_maxima_demanda (
  suministro_id COMMENT 'Identificador del suministro (punto de medición).',
  segmento COMMENT 'Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO.',
  tarifa COMMENT 'Opción tarifaria del suministro.',
  nivel_tension COMMENT 'Nivel de tensión: AT, MT o BT.',
  periodo COMMENT 'Mes de facturación (primer día del mes).',
  fecha COMMENT 'Día en que se registró el pico atípico.',
  demanda_max_kw COMMENT 'Máxima demanda de 15 minutos del día, en kW.',
  hora_demanda_max COMMENT 'Hora de inicio (HH:mm) del intervalo del pico.',
  pico_en_hora_punta COMMENT 'TRUE si el pico del día ocurrió en hora punta (lunes a sábado 18:00-23:00).',
  mediana_diaria_mes_kw COMMENT 'Mediana de las máximas demandas diarias del suministro en el mes, en kW (comportamiento típico).',
  ratio_vs_mediana COMMENT 'Cociente demanda_max_kw / mediana_diaria_mes_kw.',
  es_maximo_del_mes COMMENT 'TRUE si este pico es la máxima demanda del mes (el que define el cargo por potencia).',
  severidad COMMENT 'Severidad del pico atípico: BAJA (>= 1.5 veces la mediana), MEDIA (>= 2 veces), ALTA (>= 3 veces).',
  actualizado_at COMMENT 'Fecha y hora (UTC) en que Silver calculó el dato.'
)
COMMENT 'Data Product 2 - Monitoreo de Máxima Demanda: alertas de picos atípicos diarios (máxima demanda del día >= 1.5 veces la mediana diaria del mes y >= 5 kW). Permite contactar al cliente antes del cierre para gestionar su carga y anticipar reclamos por cargo de potencia. Fuente: silver.consumo_diario_suministro + silver.dim_suministro.'
AS
WITH d AS (
  SELECT
    c.*,
    percentile_approx(c.demanda_max_kw, 0.5) OVER (PARTITION BY c.segmento, c.suministro_id, c.periodo) AS mediana,
    max(c.demanda_max_kw) OVER (PARTITION BY c.segmento, c.suministro_id, c.periodo) AS max_mes
  FROM ${catalog}.${silver_schema}.consumo_diario_suministro c
  WHERE c.intervalos_reportados >= 48
)
SELECT
  d.suministro_id,
  d.segmento,
  s.tarifa,
  s.nivel_tension,
  d.periodo,
  d.fecha_operativa AS fecha,
  round(d.demanda_max_kw, 3) AS demanda_max_kw,
  date_format(d.ts_demanda_max, 'HH:mm') AS hora_demanda_max,
  coalesce(d.demanda_max_hp_kw >= d.demanda_max_kw, FALSE) AS pico_en_hora_punta,
  round(d.mediana, 3) AS mediana_diaria_mes_kw,
  round(d.demanda_max_kw / d.mediana, 2) AS ratio_vs_mediana,
  d.demanda_max_kw = d.max_mes AS es_maximo_del_mes,
  CASE
    WHEN d.demanda_max_kw / d.mediana >= 3 THEN 'ALTA'
    WHEN d.demanda_max_kw / d.mediana >= 2 THEN 'MEDIA'
    ELSE 'BAJA'
  END AS severidad,
  d._silver_updated_at AS actualizado_at
FROM d
JOIN ${catalog}.${silver_schema}.dim_suministro s
  ON s.suministro_id = d.suministro_id AND s.segmento = d.segmento
WHERE d.mediana > 0
  AND d.demanda_max_kw >= 5
  AND d.demanda_max_kw / d.mediana >= 1.5;

CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.dp_curva_carga_segmento (
  periodo COMMENT 'Mes de facturación (primer día del mes).',
  segmento COMMENT 'Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO.',
  tarifa COMMENT 'Opción tarifaria.',
  nivel_tension COMMENT 'Nivel de tensión: AT, MT o BT.',
  tipo_dia COMMENT 'Tipo de día: LABORABLE, SABADO o DOMINGO.',
  intervalo_dia COMMENT 'Intervalo de 15 minutos del día (1 = 00:00-00:15 ... 96 = 23:45-24:00).',
  hora_inicio COMMENT 'Hora de inicio del intervalo en formato HH:mm.',
  es_hora_punta COMMENT 'TRUE si el intervalo pertenece a la hora punta regulada para ese tipo de día.',
  suministros COMMENT 'Cantidad de suministros con lectura en el intervalo.',
  demanda_promedio_kw COMMENT 'Demanda promedio por suministro en el intervalo, en kW.',
  demanda_p95_kw COMMENT 'Percentil 95 de la demanda por suministro en el intervalo, en kW.',
  demanda_agregada_kw COMMENT 'Demanda agregada promedio del segmento en el intervalo (suma de suministros por día, promediada), en kW.',
  actualizado_at COMMENT 'Fecha y hora (UTC) de la última actualización de las lecturas en Silver.'
)
COMMENT 'Data Product 2 - Monitoreo de Máxima Demanda: curva de carga típica por segmento, tarifa, nivel de tensión y tipo de día en intervalos de 15 minutos. Muestra cuándo se forma la punta del sistema y qué segmentos la explican, para planeamiento de red y programas de gestión de demanda. Fuente: silver.fact_lectura_15min + silver.dim_suministro.'
AS
WITH por_dia AS (
  SELECT
    f.periodo, f.segmento, s.tarifa, s.nivel_tension, f.tipo_dia, f.intervalo_dia, f.fecha_operativa,
    max(f.es_hora_punta) AS es_hora_punta,
    count(*) AS suministros_dia,
    avg(f.demanda_kw) AS demanda_promedio_dia,
    sum(f.demanda_kw) AS demanda_agregada_dia,
    percentile_approx(f.demanda_kw, 0.95) AS p95_dia,
    max(f._silver_updated_at) AS actualizado_at
  FROM ${catalog}.${silver_schema}.fact_lectura_15min f
  JOIN ${catalog}.${silver_schema}.dim_suministro s
    ON s.suministro_id = f.suministro_id AND s.segmento = f.segmento
  GROUP BY f.periodo, f.segmento, s.tarifa, s.nivel_tension, f.tipo_dia, f.intervalo_dia, f.fecha_operativa
)
SELECT
  periodo,
  segmento,
  tarifa,
  nivel_tension,
  tipo_dia,
  intervalo_dia,
  format_string('%02d:%02d', CAST(floor((intervalo_dia - 1) * 15 / 60) AS INT), CAST(((intervalo_dia - 1) * 15) % 60 AS INT)) AS hora_inicio,
  max(es_hora_punta) AS es_hora_punta,
  CAST(round(avg(suministros_dia)) AS INT) AS suministros,
  round(avg(demanda_promedio_dia), 3) AS demanda_promedio_kw,
  round(avg(p95_dia), 3) AS demanda_p95_kw,
  round(avg(demanda_agregada_dia), 3) AS demanda_agregada_kw,
  max(actualizado_at) AS actualizado_at
FROM por_dia
GROUP BY periodo, segmento, tarifa, nivel_tension, tipo_dia, intervalo_dia;
