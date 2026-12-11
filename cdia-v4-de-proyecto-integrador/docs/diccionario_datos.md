# Diccionario de datos · `g1_catalog`

> Exportado desde Unity Catalog el 2026-12-11 con scripts/generar_diccionario.py.
> 14 objetos · 215 columnas · columnas sin COMMENT: **0**.

| Capa | Objeto | Tipo | Descripción |
|---|---|---|---|
| bronze | [`lds_clientes_libres_raw`](#bronzelds_clientes_libres_raw) | MANAGED | Bronze - Lecturas de 15 minutos de Clientes Libres de Luz del Sur (CSV separado por punto y coma), copia fiel de la zona Raw con metadatos de ingesta. Fuente: raw/airflow/G1/mediciones/fecha_carga=*/... Clientes Libres LDS.csv |
| bronze | [`lds_maximetros_raw`](#bronzelds_maximetros_raw) | MANAGED | Bronze - Lecturas de 15 minutos de clientes regulados con maxímetro de Luz del Sur (CSV separado por comas), copia fiel de la zona Raw con metadatos de ingesta. Fuente: raw/airflow/G1/mediciones/fecha_carga=*/... maximetros LDS_lote_*.csv |
| silver | [`dim_suministro`](#silverdim_suministro) | MANAGED | Silver - Dimensión de suministros (puntos de medición) de Clientes Libres y Maxímetros con sus atributos tarifarios. Una fila por suministro, actualizada por MERGE (SCD tipo 1). |
| silver | [`fact_lectura_15min`](#silverfact_lectura_15min) | MANAGED | Silver - Hechos de lecturas de 15 minutos de ambos segmentos, tipadas, validadas, deduplicadas y normalizadas a intervalos 1-96 por día operativo. Clave lógica: (segmento, suministro_id, ts_inicio). Carga incremental por MERGE. |
| silver | [`consumo_diario_suministro`](#silverconsumo_diario_suministro) | MANAGED | Silver - Agregado diario por suministro (energía, energía en punta y fuera de punta, máxima demanda, factor de carga y completitud). Se recalcula por periodo afectado en cada carga. |
| silver | [`lecturas_cuarentena`](#silverlecturas_cuarentena) | MANAGED | Silver - Cuarentena de lecturas que incumplen reglas de calidad (claves nulas, fecha u hora inválida, energía no numérica, negativa o físicamente imposible). Se reemplaza por fecha_carga y segmento para permitir corrección y reproceso. |
| silver | [`dq_resultados`](#silverdq_resultados) | MANAGED | Silver - Bitácora de controles de calidad y gobierno por ejecución del pipeline (reconciliación, duplicados, completitud, cobertura de COMMENT, contratos). Alimenta el monitoreo del Data Product. |
| gold | [`dp_consumo_diario_suministro`](#golddp_consumo_diario_suministro) | VIEW | Data Product 1 - Consumo Diario de Clientes (dominio Comercial - Grandes Clientes). Una fila por suministro y día con energía total, en punta y fuera de punta, máxima demanda, factor de carga, completitud y alerta de variación frente al mismo día de semana. Consumidores: ejecutivos de grandes clientes, facturación y atención al cliente. Fuente: silver.consumo_diario_suministro + silver.dim_suministro. |
| gold | [`dp_consumo_mensual_suministro`](#golddp_consumo_mensual_suministro) | VIEW | Data Product 1 - Consumo Diario de Clientes: vista de resumen mensual por suministro (energía total y en punta, máxima demanda, factor de carga y completitud). Sirve para conciliar con facturación y priorizar la gestión comercial. Fuente: silver.consumo_diario_suministro + silver.dim_suministro. |
| gold | [`dp_maxima_demanda_mensual`](#golddp_maxima_demanda_mensual) | VIEW | Data Product 2 - Monitoreo de Máxima Demanda (dominio Comercial - Tarifas). Una fila por suministro y mes con la máxima demanda total y en punta, su momento, la demanda media en punta y la calificación tarifaria estimada frente a la declarada. Consumidores: gestión tarifaria, ejecutivos de grandes clientes y planeamiento de red. Fuente: silver.consumo_diario_suministro + silver.dim_suministro. |
| gold | [`dp_alertas_maxima_demanda`](#golddp_alertas_maxima_demanda) | VIEW | Data Product 2 - Monitoreo de Máxima Demanda: alertas de picos atípicos diarios (máxima demanda del día >= 1.5 veces la mediana diaria del mes y >= 5 kW). Permite contactar al cliente antes del cierre para gestionar su carga y anticipar reclamos por cargo de potencia. Fuente: silver.consumo_diario_suministro + silver.dim_suministro. |
| gold | [`dp_curva_carga_segmento`](#golddp_curva_carga_segmento) | VIEW | Data Product 2 - Monitoreo de Máxima Demanda: curva de carga típica por segmento, tarifa, nivel de tensión y tipo de día en intervalos de 15 minutos. Muestra cuándo se forma la punta del sistema y qué segmentos la explican, para planeamiento de red y programas de gestión de demanda. Fuente: silver.fact_lectura_15min + silver.dim_suministro. |
| gold | [`dp_salud_telemetria_suministro`](#golddp_salud_telemetria_suministro) | VIEW | Data Product 3 - Salud de la Telemetría de Medidores (dominio Operaciones - Medición). Una fila por suministro y mes con completitud de lecturas, huecos, días en cero y un diagnóstico con prioridad y acción sugerida. Consumidores: jefatura de medición, cuadrillas de campo y facturación (para evitar consumos estimados). Fuente: silver.consumo_diario_suministro + silver.dim_suministro. |
| gold | [`dp_salud_telemetria_resumen`](#golddp_salud_telemetria_resumen) | VIEW | Data Product 3 - Salud de la Telemetría: resumen ejecutivo por mes, segmento y diagnóstico (cuántos medidores están sin comunicación, sin consumo, intermitentes u OK). Indicador de gestión para la jefatura de medición. Fuente: gold.dp_salud_telemetria_suministro. |

## Capa Bronze

<a id="bronzelds_clientes_libres_raw"></a>
### `g1_catalog.bronze.lds_clientes_libres_raw` (MANAGED)

Bronze - Lecturas de 15 minutos de Clientes Libres de Luz del Sur (CSV separado por punto y coma), copia fiel de la zona Raw con metadatos de ingesta. Fuente: raw/airflow/G1/mediciones/fecha_carga=*/... Clientes Libres LDS.csv

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `periodo` | `string` | Periodo de facturación informado por la fuente, primer día del mes en texto yyyy-MM-dd (ej. 2025-03-01). |
| 1 | `numero_cliente` | `string` | Número de suministro (punto de medición) del cliente libre, tal como llega en el CSV. |
| 2 | `fecha` | `string` | Fecha de la lectura en texto yyyy-MM-dd. En esta fuente la hora es el FIN del intervalo, por eso el último intervalo del mes llega con fecha del día siguiente. |
| 3 | `hora` | `string` | Hora de la lectura en texto HH:mm. Corresponde al FIN del intervalo de 15 minutos (00:15 a 24:00, donde 24:00 llega como 00:00 del día siguiente). |
| 4 | `kwh_del_int` | `string` | Energía activa entregada en el intervalo de 15 minutos, en kWh, como texto sin tipar. |
| 5 | `tarifa` | `string` | Código de opción tarifaria del suministro informado por la fuente (MT1, TD1, BT1). |
| 6 | `nivel_tension` | `string` | Nivel de tensión del suministro: AT (alta), MT (media) o BT (baja tensión). |
| 7 | `sector_tipico` | `string` | Sector típico de distribución definido por la regulación (1, 2 o 3). |
| 8 | `indica_califica` | `string` | Indicador de calificación tarifaria informado por la fuente (S o N). |
| 9 | `CODIGO_CLI` | `string` | Código comercial del cliente libre. Un mismo cliente puede agrupar varios suministros. |
| 10 | `HP_HFP` | `string` | Bandera horaria de la fuente: P = hora punta, FP = fuera de punta. |
| 11 | `_rescued_data` | `string` | Valores que no encajaron en el esquema esperado (columnas extra o tipos mal formados), capturados por el lector CSV en formato JSON para no perder información. |
| 12 | `_source_file` | `string` | Ruta completa del archivo CSV de origen en ADLS Gen2 (zona Raw). |
| 13 | `_source_file_modified_at` | `timestamp` | Fecha y hora de última modificación del archivo de origen en ADLS Gen2. |
| 14 | `_ingested_at` | `timestamp` | Fecha y hora (UTC) en que el registro fue ingerido a Bronze por el pipeline. |
| 15 | `fecha_carga` | `date` | Fecha de la partición de carga en Raw (carpeta fecha_carga=YYYY-MM-DD creada por Airflow). |

<a id="bronzelds_maximetros_raw"></a>
### `g1_catalog.bronze.lds_maximetros_raw` (MANAGED)

Bronze - Lecturas de 15 minutos de clientes regulados con maxímetro de Luz del Sur (CSV separado por comas), copia fiel de la zona Raw con metadatos de ingesta. Fuente: raw/airflow/G1/mediciones/fecha_carga=*/... maximetros LDS_lote_*.csv

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `periodo` | `string` | Periodo de facturación informado por la fuente, primer día del mes en texto yyyy-MM-dd (ej. 2025-03-01). |
| 1 | `numero_cliente` | `string` | Número de suministro (punto de medición) del cliente regulado con maxímetro, tal como llega en el CSV. |
| 2 | `fecha` | `string` | Fecha de la lectura en texto yyyy-MM-dd. En esta fuente la hora es el INICIO del intervalo (00:00 a 23:45). |
| 3 | `hora` | `string` | Hora de la lectura en texto HH:mm:ss. Corresponde al INICIO del intervalo de 15 minutos. |
| 4 | `kwh_del_int` | `string` | Energía activa entregada en el intervalo de 15 minutos, en kWh, como texto sin tipar. |
| 5 | `tarifa` | `string` | Código de opción tarifaria regulada del suministro (BT2, BT3, BT4, BT5A, MT2, MT3, MT4). |
| 6 | `nivel_tension` | `string` | Nivel de tensión del suministro: MT (media) o BT (baja tensión). |
| 7 | `sector_tipico` | `string` | Sector típico de distribución definido por la regulación (1, 2 o 3). |
| 8 | `indica_califica` | `string` | Indicador de calificación tarifaria informado por la fuente (S o N); solo aparece en S para opciones tarifarias con calificación (BT3, BT4, MT3, MT4). |
| 9 | `CODIGO_CLI` | `string` | Código comercial del cliente. En esta fuente llega vacío en todos los registros. |
| 10 | `HP_FHP` | `string` | Bandera horaria de la fuente: P = hora punta, FP = fuera de punta. |
| 11 | `_rescued_data` | `string` | Valores que no encajaron en el esquema esperado (columnas extra o tipos mal formados), capturados por el lector CSV en formato JSON para no perder información. |
| 12 | `_source_file` | `string` | Ruta completa del archivo CSV de origen en ADLS Gen2 (zona Raw). |
| 13 | `_source_file_modified_at` | `timestamp` | Fecha y hora de última modificación del archivo de origen en ADLS Gen2. |
| 14 | `_ingested_at` | `timestamp` | Fecha y hora (UTC) en que el registro fue ingerido a Bronze por el pipeline. |
| 15 | `fecha_carga` | `date` | Fecha de la partición de carga en Raw (carpeta fecha_carga=YYYY-MM-DD creada por Airflow). |

## Capa Silver

<a id="silverdim_suministro"></a>
### `g1_catalog.silver.dim_suministro` (MANAGED)

Silver - Dimensión de suministros (puntos de medición) de Clientes Libres y Maxímetros con sus atributos tarifarios. Una fila por suministro, actualizada por MERGE (SCD tipo 1).

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `suministro_id` | `bigint` | Identificador del suministro (punto de medición), numero_cliente de la fuente convertido a entero. Clave de la dimensión. |
| 1 | `segmento` | `string` | Segmento comercial del suministro: CLIENTE_LIBRE (mercado libre) o REGULADO_MAXIMETRO (cliente regulado con medidor de máxima demanda). |
| 2 | `codigo_cliente` | `string` | Código comercial del cliente (CODIGO_CLI). Solo existe para clientes libres; un cliente puede tener varios suministros. |
| 3 | `tarifa` | `string` | Opción tarifaria vigente del suministro según la última lectura (ej. MT3, BT4, TD1). |
| 4 | `nivel_tension` | `string` | Nivel de tensión: AT (alta), MT (media) o BT (baja tensión). |
| 5 | `sector_tipico` | `int` | Sector típico de distribución definido por la regulación (1, 2 o 3). |
| 6 | `indica_califica` | `string` | Indicador de calificación tarifaria declarado por la fuente (S o N). Se interpreta S = calificado presente en punta; interpretación a confirmar con el área comercial. |
| 7 | `aplica_calificacion` | `boolean` | TRUE si la opción tarifaria exige calificación presente/fuera de punta (BT3, BT4, MT3, MT4). |
| 8 | `primera_lectura_ts` | `timestamp` | Inicio del primer intervalo de 15 min registrado para el suministro. |
| 9 | `ultima_lectura_ts` | `timestamp` | Inicio del último intervalo de 15 min registrado para el suministro. |
| 10 | `fecha_carga` | `date` | Última partición fecha_carga de Raw que actualizó el suministro. |
| 11 | `_silver_updated_at` | `timestamp` | Fecha y hora (UTC) de la última actualización del registro en Silver. |

<a id="silverfact_lectura_15min"></a>
### `g1_catalog.silver.fact_lectura_15min` (MANAGED)

Silver - Hechos de lecturas de 15 minutos de ambos segmentos, tipadas, validadas, deduplicadas y normalizadas a intervalos 1-96 por día operativo. Clave lógica: (segmento, suministro_id, ts_inicio). Carga incremental por MERGE.

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `suministro_id` | `bigint` | Identificador del suministro (FK a dim_suministro). |
| 1 | `segmento` | `string` | Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO. |
| 2 | `periodo` | `date` | Mes de facturación al que pertenece la lectura (primer día del mes). |
| 3 | `fecha_operativa` | `date` | Día al que pertenece el intervalo, calculado con la hora de inicio del intervalo (normaliza las convenciones de cada fuente). |
| 4 | `intervalo_dia` | `int` | Número de intervalo de 15 min dentro del día operativo, de 1 (00:00-00:15) a 96 (23:45-24:00). |
| 5 | `ts_inicio` | `timestamp` | Fecha y hora local de inicio del intervalo de 15 minutos. |
| 6 | `ts_fin` | `timestamp` | Fecha y hora local de fin del intervalo de 15 minutos. |
| 7 | `energia_kwh` | `double` | Energía activa consumida en el intervalo, en kWh. |
| 8 | `demanda_kw` | `double` | Demanda media del intervalo en kW (energia_kwh x 4). |
| 9 | `es_hora_punta` | `boolean` | TRUE si el intervalo cae en hora punta regulada: lunes a sábado, de 18:00 a 23:00 (inicio del intervalo entre 18:00 y 22:45). |
| 10 | `bandera_hp_fuente` | `string` | Bandera horaria original de la fuente (P o FP), conservada para auditoría. |
| 11 | `tipo_dia` | `string` | Tipo de día operativo: LABORABLE (lunes a viernes), SABADO o DOMINGO. |
| 12 | `fecha_carga` | `date` | Partición fecha_carga de Raw de la que proviene la versión vigente de la lectura. |
| 13 | `_source_file` | `string` | Archivo CSV de origen de la versión vigente de la lectura. |
| 14 | `_ingested_at` | `timestamp` | Momento de ingesta a Bronze de la versión vigente de la lectura. |
| 15 | `_silver_updated_at` | `timestamp` | Fecha y hora (UTC) de la última inserción o actualización del registro en Silver. |

<a id="silverconsumo_diario_suministro"></a>
### `g1_catalog.silver.consumo_diario_suministro` (MANAGED)

Silver - Agregado diario por suministro (energía, energía en punta y fuera de punta, máxima demanda, factor de carga y completitud). Se recalcula por periodo afectado en cada carga.

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `suministro_id` | `bigint` | Identificador del suministro (FK a dim_suministro). |
| 1 | `segmento` | `string` | Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO. |
| 2 | `periodo` | `date` | Mes de facturación (primer día del mes). |
| 3 | `fecha_operativa` | `date` | Día operativo agregado. |
| 4 | `tipo_dia` | `string` | Tipo de día: LABORABLE, SABADO o DOMINGO. |
| 5 | `intervalos_reportados` | `int` | Cantidad de intervalos de 15 min con lectura válida en el día (máximo 96). |
| 6 | `intervalos_cero` | `int` | Cantidad de intervalos con energía igual a 0 kWh. |
| 7 | `energia_kwh` | `double` | Energía activa total del día, en kWh. |
| 8 | `energia_hp_kwh` | `double` | Energía activa consumida en hora punta (lunes a sábado 18:00-23:00), en kWh. |
| 9 | `energia_fhp_kwh` | `double` | Energía activa consumida fuera de hora punta, en kWh. |
| 10 | `demanda_max_kw` | `double` | Máxima demanda de 15 minutos del día, en kW. |
| 11 | `ts_demanda_max` | `timestamp` | Inicio del intervalo en que ocurrió la máxima demanda del día. |
| 12 | `demanda_max_hp_kw` | `double` | Máxima demanda de 15 minutos dentro de hora punta, en kW (nulo en domingos). |
| 13 | `demanda_media_kw` | `double` | Demanda media del día en kW: energia_kwh / (intervalos_reportados x 0.25 h). |
| 14 | `factor_carga` | `double` | Factor de carga diario: demanda_media_kw / demanda_max_kw (0 a 1). |
| 15 | `_silver_updated_at` | `timestamp` | Fecha y hora (UTC) de cálculo del agregado. |

<a id="silverlecturas_cuarentena"></a>
### `g1_catalog.silver.lecturas_cuarentena` (MANAGED)

Silver - Cuarentena de lecturas que incumplen reglas de calidad (claves nulas, fecha u hora inválida, energía no numérica, negativa o físicamente imposible). Se reemplaza por fecha_carga y segmento para permitir corrección y reproceso.

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `segmento` | `string` | Segmento de la fuente del registro rechazado: CLIENTE_LIBRE o REGULADO_MAXIMETRO. |
| 1 | `numero_cliente` | `string` | Valor original de numero_cliente del registro rechazado. |
| 2 | `fecha` | `string` | Valor original de fecha del registro rechazado. |
| 3 | `hora` | `string` | Valor original de hora del registro rechazado. |
| 4 | `kwh_del_int` | `string` | Valor original de energía del intervalo del registro rechazado. |
| 5 | `motivos_rechazo` | `array<string>` | Códigos de las reglas de calidad incumplidas (ej. R03_FECHA_HORA_INVALIDA, R05_KWH_NEGATIVO). |
| 6 | `fecha_carga` | `date` | Partición fecha_carga de Raw del registro rechazado. |
| 7 | `_source_file` | `string` | Archivo CSV de origen del registro rechazado. |
| 8 | `_ingested_at` | `timestamp` | Momento de ingesta a Bronze del registro rechazado. |
| 9 | `_quarantined_at` | `timestamp` | Fecha y hora (UTC) en que el registro fue enviado a cuarentena. |

<a id="silverdq_resultados"></a>
### `g1_catalog.silver.dq_resultados` (MANAGED)

Silver - Bitácora de controles de calidad y gobierno por ejecución del pipeline (reconciliación, duplicados, completitud, cobertura de COMMENT, contratos). Alimenta el monitoreo del Data Product.

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `run_id` | `string` | Identificador de la ejecución del job de Databricks que evaluó el control. |
| 1 | `fecha_carga` | `date` | Partición fecha_carga evaluada. |
| 2 | `capa` | `string` | Capa evaluada: bronze, silver o gold. |
| 3 | `objeto` | `string` | Tabla o vista evaluada (nombre totalmente calificado). |
| 4 | `regla` | `string` | Código de la regla o control de calidad (ej. DQ01_RECONCILIACION). |
| 5 | `descripcion` | `string` | Descripción legible del control evaluado. |
| 6 | `valor` | `double` | Valor medido por el control (conteo, porcentaje o ratio). |
| 7 | `umbral` | `string` | Condición esperada para aprobar el control (ej. = 0, >= 95). |
| 8 | `estado` | `string` | Resultado del control: OK, ALERTA (no bloquea) o ERROR (detiene el pipeline). |
| 9 | `evaluado_at` | `timestamp` | Fecha y hora (UTC) de evaluación del control. |

## Capa Gold

<a id="golddp_consumo_diario_suministro"></a>
### `g1_catalog.gold.dp_consumo_diario_suministro` (VIEW)

Data Product 1 - Consumo Diario de Clientes (dominio Comercial - Grandes Clientes). Una fila por suministro y día con energía total, en punta y fuera de punta, máxima demanda, factor de carga, completitud y alerta de variación frente al mismo día de semana. Consumidores: ejecutivos de grandes clientes, facturación y atención al cliente. Fuente: silver.consumo_diario_suministro + silver.dim_suministro.

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `suministro_id` | `bigint` | Identificador del suministro (punto de medición). |
| 1 | `codigo_cliente` | `string` | Código comercial del cliente libre que agrupa suministros (nulo para clientes regulados). |
| 2 | `segmento` | `string` | Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO. |
| 3 | `tarifa` | `string` | Opción tarifaria del suministro (ej. MT3, BT4, TD1). |
| 4 | `nivel_tension` | `string` | Nivel de tensión: AT, MT o BT. |
| 5 | `sector_tipico` | `int` | Sector típico de distribución (1, 2 o 3). |
| 6 | `periodo` | `date` | Mes de facturación (primer día del mes). |
| 7 | `fecha` | `date` | Día operativo del consumo. |
| 8 | `tipo_dia` | `string` | Tipo de día: LABORABLE, SABADO o DOMINGO. |
| 9 | `energia_kwh` | `double` | Energía activa consumida en el día, en kWh. |
| 10 | `energia_hp_kwh` | `double` | Energía consumida en hora punta (lunes a sábado 18:00-23:00), en kWh. |
| 11 | `energia_fhp_kwh` | `double` | Energía consumida fuera de hora punta, en kWh. |
| 12 | `pct_energia_hp` | `double` | Porcentaje de la energía del día consumida en hora punta. |
| 13 | `demanda_max_kw` | `double` | Máxima demanda de 15 minutos del día, en kW. |
| 14 | `hora_demanda_max` | `string` | Hora de inicio (HH:mm) del intervalo de máxima demanda del día. |
| 15 | `factor_carga` | `double` | Factor de carga del día (demanda media / demanda máxima, 0 a 1). Valores bajos indican consumo concentrado en picos. |
| 16 | `energia_ref_mismo_dia_kwh` | `double` | Energía promedio de hasta 4 mismos días de semana anteriores (referencia de comportamiento habitual), en kWh. |
| 17 | `variacion_vs_ref_pct` | `double` | Variación porcentual de la energía del día frente a la referencia del mismo día de semana. |
| 18 | `alerta_consumo` | `string` | Clasificación de la variación: SIN_HISTORIA (menos de 2 semanas previas), NORMAL (<25 %), MEDIA (25-50 %), ALTA (>=50 %), REACTIVACION (consumo tras días sin consumo). |
| 19 | `intervalos_reportados` | `int` | Intervalos de 15 min con lectura válida en el día (de 96 posibles). |
| 20 | `completitud_pct` | `double` | Porcentaje de intervalos reportados sobre los 96 esperados del día. |
| 21 | `es_dia_completo` | `boolean` | TRUE si el día tiene las 96 lecturas de 15 minutos. |
| 22 | `actualizado_at` | `timestamp` | Fecha y hora (UTC) en que Silver calculó el dato (frescura del Data Product). |

<a id="golddp_consumo_mensual_suministro"></a>
### `g1_catalog.gold.dp_consumo_mensual_suministro` (VIEW)

Data Product 1 - Consumo Diario de Clientes: vista de resumen mensual por suministro (energía total y en punta, máxima demanda, factor de carga y completitud). Sirve para conciliar con facturación y priorizar la gestión comercial. Fuente: silver.consumo_diario_suministro + silver.dim_suministro.

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `suministro_id` | `bigint` | Identificador del suministro (punto de medición). |
| 1 | `codigo_cliente` | `string` | Código comercial del cliente libre que agrupa suministros (nulo para clientes regulados). |
| 2 | `segmento` | `string` | Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO. |
| 3 | `tarifa` | `string` | Opción tarifaria del suministro. |
| 4 | `nivel_tension` | `string` | Nivel de tensión: AT, MT o BT. |
| 5 | `sector_tipico` | `int` | Sector típico de distribución (1, 2 o 3). |
| 6 | `periodo` | `date` | Mes de facturación (primer día del mes). |
| 7 | `dias_con_lectura` | `int` | Días del mes con al menos una lectura válida. |
| 8 | `dias_completos` | `int` | Días del mes con las 96 lecturas de 15 minutos. |
| 9 | `energia_kwh` | `double` | Energía activa total del mes, en kWh. |
| 10 | `energia_hp_kwh` | `double` | Energía del mes consumida en hora punta, en kWh. |
| 11 | `energia_fhp_kwh` | `double` | Energía del mes consumida fuera de hora punta, en kWh. |
| 12 | `pct_energia_hp` | `double` | Porcentaje de la energía del mes consumida en hora punta. |
| 13 | `energia_promedio_diaria_kwh` | `double` | Energía promedio por día con lectura, en kWh. |
| 14 | `demanda_max_kw` | `double` | Máxima demanda de 15 minutos del mes, en kW. |
| 15 | `fecha_hora_demanda_max` | `timestamp` | Inicio del intervalo de máxima demanda del mes. |
| 16 | `factor_carga_mensual` | `double` | Factor de carga del mes: demanda media del mes / máxima demanda del mes. |
| 17 | `completitud_pct` | `double` | Intervalos reportados sobre los esperados del mes (días del mes x 96), en porcentaje. |
| 18 | `actualizado_at` | `timestamp` | Fecha y hora (UTC) en que Silver calculó el dato. |

<a id="golddp_maxima_demanda_mensual"></a>
### `g1_catalog.gold.dp_maxima_demanda_mensual` (VIEW)

Data Product 2 - Monitoreo de Máxima Demanda (dominio Comercial - Tarifas). Una fila por suministro y mes con la máxima demanda total y en punta, su momento, la demanda media en punta y la calificación tarifaria estimada frente a la declarada. Consumidores: gestión tarifaria, ejecutivos de grandes clientes y planeamiento de red. Fuente: silver.consumo_diario_suministro + silver.dim_suministro.

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `suministro_id` | `bigint` | Identificador del suministro (punto de medición). |
| 1 | `codigo_cliente` | `string` | Código comercial del cliente libre (nulo para clientes regulados). |
| 2 | `segmento` | `string` | Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO. |
| 3 | `tarifa` | `string` | Opción tarifaria del suministro. |
| 4 | `nivel_tension` | `string` | Nivel de tensión: AT, MT o BT. |
| 5 | `periodo` | `date` | Mes de facturación (primer día del mes). |
| 6 | `demanda_max_kw` | `double` | Máxima demanda de 15 minutos del mes, en kW (base del cargo por potencia). |
| 7 | `fecha_hora_demanda_max` | `timestamp` | Inicio del intervalo de 15 min en que ocurrió la máxima demanda del mes. |
| 8 | `demanda_max_hp_kw` | `double` | Máxima demanda registrada dentro de hora punta (lunes a sábado 18:00-23:00), en kW. |
| 9 | `fecha_hora_demanda_max_hp` | `timestamp` | Inicio del intervalo de la máxima demanda en hora punta. |
| 10 | `pico_en_hora_punta` | `boolean` | TRUE si la máxima demanda del mes ocurrió en hora punta. |
| 11 | `energia_hp_kwh` | `double` | Energía del mes consumida en hora punta, en kWh. |
| 12 | `horas_punta_mes` | `int` | Horas de punta del mes: días de lunes a sábado x 5 horas. |
| 13 | `demanda_media_hp_kw` | `double` | Demanda media en hora punta: energia_hp_kwh / horas_punta_mes, en kW. |
| 14 | `factor_calificacion` | `double` | Cociente demanda_media_hp_kw / demanda_max_kw usado para calificar al usuario (>= 0.5 presente en punta). |
| 15 | `calificacion_estimada` | `string` | Calificación tarifaria estimada con la medición: PRESENTE_EN_PUNTA o FUERA_DE_PUNTA (solo opciones BT3, BT4, MT3, MT4; nulo si no aplica). |
| 16 | `indica_califica` | `string` | Indicador de calificación declarado por la fuente (S = presente en punta, N = fuera de punta; interpretación a confirmar con el área comercial). |
| 17 | `posible_recalificacion` | `boolean` | TRUE si la calificación estimada difiere de la declarada: candidato a revisión tarifaria (riesgo de ingreso o reclamo). |
| 18 | `ranking_demanda_tarifa` | `int` | Posición del suministro por máxima demanda dentro de su opción tarifaria en el mes (1 = mayor demanda). |
| 19 | `actualizado_at` | `timestamp` | Fecha y hora (UTC) en que Silver calculó el dato. |

<a id="golddp_alertas_maxima_demanda"></a>
### `g1_catalog.gold.dp_alertas_maxima_demanda` (VIEW)

Data Product 2 - Monitoreo de Máxima Demanda: alertas de picos atípicos diarios (máxima demanda del día >= 1.5 veces la mediana diaria del mes y >= 5 kW). Permite contactar al cliente antes del cierre para gestionar su carga y anticipar reclamos por cargo de potencia. Fuente: silver.consumo_diario_suministro + silver.dim_suministro.

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `suministro_id` | `bigint` | Identificador del suministro (punto de medición). |
| 1 | `segmento` | `string` | Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO. |
| 2 | `tarifa` | `string` | Opción tarifaria del suministro. |
| 3 | `nivel_tension` | `string` | Nivel de tensión: AT, MT o BT. |
| 4 | `periodo` | `date` | Mes de facturación (primer día del mes). |
| 5 | `fecha` | `date` | Día en que se registró el pico atípico. |
| 6 | `demanda_max_kw` | `double` | Máxima demanda de 15 minutos del día, en kW. |
| 7 | `hora_demanda_max` | `string` | Hora de inicio (HH:mm) del intervalo del pico. |
| 8 | `pico_en_hora_punta` | `boolean` | TRUE si el pico del día ocurrió en hora punta (lunes a sábado 18:00-23:00). |
| 9 | `mediana_diaria_mes_kw` | `double` | Mediana de las máximas demandas diarias del suministro en el mes, en kW (comportamiento típico). |
| 10 | `ratio_vs_mediana` | `double` | Cociente demanda_max_kw / mediana_diaria_mes_kw. |
| 11 | `es_maximo_del_mes` | `boolean` | TRUE si este pico es la máxima demanda del mes (el que define el cargo por potencia). |
| 12 | `severidad` | `string` | Severidad del pico atípico: BAJA (>= 1.5 veces la mediana), MEDIA (>= 2 veces), ALTA (>= 3 veces). |
| 13 | `actualizado_at` | `timestamp` | Fecha y hora (UTC) en que Silver calculó el dato. |

<a id="golddp_curva_carga_segmento"></a>
### `g1_catalog.gold.dp_curva_carga_segmento` (VIEW)

Data Product 2 - Monitoreo de Máxima Demanda: curva de carga típica por segmento, tarifa, nivel de tensión y tipo de día en intervalos de 15 minutos. Muestra cuándo se forma la punta del sistema y qué segmentos la explican, para planeamiento de red y programas de gestión de demanda. Fuente: silver.fact_lectura_15min + silver.dim_suministro.

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `periodo` | `date` | Mes de facturación (primer día del mes). |
| 1 | `segmento` | `string` | Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO. |
| 2 | `tarifa` | `string` | Opción tarifaria. |
| 3 | `nivel_tension` | `string` | Nivel de tensión: AT, MT o BT. |
| 4 | `tipo_dia` | `string` | Tipo de día: LABORABLE, SABADO o DOMINGO. |
| 5 | `intervalo_dia` | `int` | Intervalo de 15 minutos del día (1 = 00:00-00:15 ... 96 = 23:45-24:00). |
| 6 | `hora_inicio` | `string` | Hora de inicio del intervalo en formato HH:mm. |
| 7 | `es_hora_punta` | `boolean` | TRUE si el intervalo pertenece a la hora punta regulada para ese tipo de día. |
| 8 | `suministros` | `int` | Cantidad de suministros con lectura en el intervalo. |
| 9 | `demanda_promedio_kw` | `double` | Demanda promedio por suministro en el intervalo, en kW. |
| 10 | `demanda_p95_kw` | `double` | Percentil 95 de la demanda por suministro en el intervalo, en kW. |
| 11 | `demanda_agregada_kw` | `double` | Demanda agregada promedio del segmento en el intervalo (suma de suministros por día, promediada), en kW. |
| 12 | `actualizado_at` | `timestamp` | Fecha y hora (UTC) de la última actualización de las lecturas en Silver. |

<a id="golddp_salud_telemetria_suministro"></a>
### `g1_catalog.gold.dp_salud_telemetria_suministro` (VIEW)

Data Product 3 - Salud de la Telemetría de Medidores (dominio Operaciones - Medición). Una fila por suministro y mes con completitud de lecturas, huecos, días en cero y un diagnóstico con prioridad y acción sugerida. Consumidores: jefatura de medición, cuadrillas de campo y facturación (para evitar consumos estimados). Fuente: silver.consumo_diario_suministro + silver.dim_suministro.

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `suministro_id` | `bigint` | Identificador del suministro (punto de medición). |
| 1 | `codigo_cliente` | `string` | Código comercial del cliente libre (nulo para clientes regulados). |
| 2 | `segmento` | `string` | Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO. |
| 3 | `tarifa` | `string` | Opción tarifaria del suministro. |
| 4 | `nivel_tension` | `string` | Nivel de tensión: AT, MT o BT. |
| 5 | `sector_tipico` | `int` | Sector típico de distribución (1, 2 o 3). |
| 6 | `periodo` | `date` | Mes evaluado (primer día del mes). |
| 7 | `intervalos_esperados` | `int` | Intervalos de 15 min esperados en el mes (días del mes x 96). |
| 8 | `intervalos_reportados` | `int` | Intervalos de 15 min con lectura válida en el mes. |
| 9 | `intervalos_faltantes` | `int` | Intervalos esperados sin lectura (huecos de comunicación). |
| 10 | `completitud_pct` | `decimal(27,2)` | Porcentaje de intervalos reportados sobre los esperados. |
| 11 | `dias_sin_lectura` | `int` | Días del mes sin ninguna lectura del medidor. |
| 12 | `dias_incompletos` | `int` | Días con lectura pero con menos de 96 intervalos. |
| 13 | `dias_todo_cero` | `int` | Días en que todas las lecturas fueron 0 kWh. |
| 14 | `pct_intervalos_cero` | `decimal(27,2)` | Porcentaje de intervalos reportados con 0 kWh. |
| 15 | `energia_mes_kwh` | `double` | Energía registrada en el mes, en kWh (para dimensionar el impacto en facturación). |
| 16 | `ultima_lectura_ts` | `timestamp` | Inicio del último intervalo leído del suministro (histórico). |
| 17 | `estado_telemetria` | `string` | Diagnóstico: SIN_COMUNICACION (completitud < 50 %), SIN_CONSUMO_REGISTRADO (todas las lecturas en 0), INTERMITENTE (completitud < 98 %), CEROS_FRECUENTES (>= 50 % de intervalos en 0) u OK. |
| 18 | `prioridad_atencion` | `int` | Prioridad para la cuadrilla de medición: 1 = alta, 2 = media, 3 = sin acción. |
| 19 | `accion_sugerida` | `string` | Acción operativa sugerida según el diagnóstico. |
| 20 | `actualizado_at` | `timestamp` | Fecha y hora (UTC) en que Silver calculó el dato. |

<a id="golddp_salud_telemetria_resumen"></a>
### `g1_catalog.gold.dp_salud_telemetria_resumen` (VIEW)

Data Product 3 - Salud de la Telemetría: resumen ejecutivo por mes, segmento y diagnóstico (cuántos medidores están sin comunicación, sin consumo, intermitentes u OK). Indicador de gestión para la jefatura de medición. Fuente: gold.dp_salud_telemetria_suministro.

| # | Columna | Tipo | Descripción |
|---|---|---|---|
| 0 | `periodo` | `date` | Mes evaluado (primer día del mes). |
| 1 | `segmento` | `string` | Segmento comercial: CLIENTE_LIBRE o REGULADO_MAXIMETRO. |
| 2 | `estado_telemetria` | `string` | Diagnóstico de telemetría (SIN_COMUNICACION, SIN_CONSUMO_REGISTRADO, INTERMITENTE, CEROS_FRECUENTES, OK). |
| 3 | `suministros` | `int` | Cantidad de suministros en el estado. |
| 4 | `pct_suministros` | `decimal(27,2)` | Porcentaje de suministros del segmento y mes en el estado. |
| 5 | `completitud_promedio_pct` | `decimal(28,2)` | Completitud promedio de lecturas de los suministros en el estado. |
| 6 | `intervalos_faltantes` | `bigint` | Total de intervalos de 15 min sin lectura en el estado. |
| 7 | `energia_mes_kwh` | `double` | Energía registrada en el mes por los suministros del estado, en kWh. |
| 8 | `actualizado_at` | `timestamp` | Fecha y hora (UTC) de la última actualización del dato en Silver. |
