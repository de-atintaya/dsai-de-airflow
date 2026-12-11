# Decisiones técnicas · Data Products de grandes clientes en Databricks

**Proyecto Integrador · Grupo 1 (AJREAR)** · Maestría CDIA v4 · Ingeniería de Datos · UTEC Posgrado

Docente: Mg. Angel Tintaya Monroy · Repositorio: `cdia-v4-de-proyecto-integrador`

Este documento recoge las decisiones técnicas tomadas para construir los tres Data Products y su malla (Data Mesh)
en Databricks. Cada decisión sigue el formato de un registro de decisión de arquitectura (ADR): contexto, decisión,
alternativas descartadas y consecuencias. Las cifras corresponden a la ejecución documentada
`556161393079224` (SUCCESS, ~7 min, 128 reglas de calidad: 124 OK, 4 ALERTA, 0 ERROR) sobre las mediciones de
marzo 2025.

## 1. Contexto

### 1.1 Problema de negocio

No se cuenta con visibilidad diaria y oportuna del consumo, la máxima demanda y el estado de la medición de los
grandes clientes de Luz del Sur: hoy se conocen al facturar, cuando ya es tarde para anticipar reclamos,
recalificaciones tarifarias o fallas de los medidores. (El avance parcial describía un síntoma: "las lecturas llegan
apiladas y en desorden". Por el feedback del docente se reformuló como necesidad de negocio.)

### 1.2 Fuentes

| | Clientes Libres | Maxímetros (regulados) |
|---|---|---|
| Archivo | `202503 Clientes Libres LDS.csv` | `202503 maximetros LDS_lote_0.csv` |
| Volumen | 3,228,960 lecturas · 1,085 suministros | 10,723,882 lecturas · 3,842 suministros |
| Formato | separador `;`, hora `HH:mm` | separador `,`, hora `HH:mm:ss` |
| Convención horaria | fin del intervalo (00:15 … 24:00) | inicio del intervalo (00:00 … 23:45) |
| Atributos propios | código de cliente, sector típico, bandera HP | indicador de calificación, bandera HP |

Ambas fuentes tienen el mismo grano (suministro × 15 minutos), pero no la misma forma.

### 1.3 Resultado

| Capa | Objetos en `g1_catalog` |
|---|---|
| Bronze | `lds_clientes_libres_raw`, `lds_maximetros_raw` |
| Silver | `dim_suministro`, `fact_lectura_15min`, `consumo_diario_suministro`, `lecturas_cuarentena`, `dq_resultados` |
| Gold (solo vistas) | DP1: `dp_consumo_diario_suministro`, `dp_consumo_mensual_suministro` · DP2: `dp_maxima_demanda_mensual`, `dp_alertas_maxima_demanda`, `dp_curva_carga_segmento` · DP3: `dp_salud_telemetria_suministro`, `dp_salud_telemetria_resumen` |
| Consumo | Tablero AI/BI `G1 · Grandes clientes Luz del Sur` (en el bundle), SQL Warehouse, Catalog Explorer |

## 2. Decisiones de ingesta y Medallion

### D01 · Airflow deposita en Raw y Databricks lee por `fecha_carga`

- **Contexto.** El avance parcial ya tenía un DAG de Airflow (`g1_ajrear_parcial`, lunes 06:00 America/Lima) que
  valida cada CSV (cabecera, separador, columnas mínimas) y lo sube a ADLS Gen2 con `expand()`, una tarea por archivo
  y 3 reintentos con backoff.
- **Decisión.** El contrato entre Airflow y Databricks es la ruta
  `raw/airflow/G1/mediciones/fecha_carga=AAAA-MM-DD/`. El job recibe `fecha_carga` como parámetro (o `latest`). En
  prod se dispara solo, con un trigger `file_arrival` sobre esa ruta.
- **Alternativas descartadas.** Que Airflow ejecute el job por API: acopla los dos orquestadores y obliga a guardar
  credenciales de Databricks en Airflow. Volver a ingerir desde el origen: duplica la carga.
- **Consecuencias.** Cada sistema se puede reintentar por separado. Reprocesar una fecha es pasar otro valor de
  `fecha_carga`.

### D02 · Arquitectura Medallion: Raw → Bronze → Silver → Gold

- **Decisión.** Cuatro zonas con responsabilidades separadas: Raw (archivo original, inmutable), Bronze (copia
  fiel en Delta), Silver (modelo limpio y conformado) y Gold (productos de consumo).
- **Por qué.** Cada capa se puede volver a construir desde la anterior. Las reglas de calidad tienen un lugar
  claro, y el consumidor ve solo Gold.

### D03 · Bronze es una copia fiel: todo `STRING` más linaje

- **Decisión.** Se leen todas las columnas como `STRING` con `rescuedDataColumn = _rescued_data`, y se agregan
  `_source_file`, `_source_file_modified_at`, `_ingested_at` y `fecha_carga`. La escritura usa
  `replaceWhere fecha_carga = …`.
- **Alternativas descartadas.** Tipar en Bronze: un valor mal formado haría fallar la carga o se perdería en
  silencio. Auto Loader con checkpoint: el volumen semanal de dos archivos no lo justifica, y `replaceWhere` hace la
  re-ejecución trivial.
- **Consecuencias.** No se pierde ninguna fila (B04 concilia filas del archivo contra filas de Bronze) y repetir
  una carga no duplica datos.

### D04 · Evolución de esquema controlada

- **Decisión.** Las columnas nuevas se agregan con `mergeSchema`, reciben un COMMENT automático y generan una
  ALERTA (B02). Las columnas esperadas que falten detienen la carga antes de escribir (B01, ERROR). Silver
  selecciona las columnas de forma explícita.
- **Consecuencias.** La fuente puede crecer sin romper el pipeline, y Gold no cambia sin una decisión explícita.

### D05 · Un solo modelo Silver para ambos segmentos

- **Decisión.** Clientes Libres y Maxímetros conforman la misma dimensión (`dim_suministro`) y los mismos hechos
  (`fact_lectura_15min`), con la columna `segmento`.
- **Alternativas descartadas.** Un modelo por fuente: duplica reglas, vistas y consultas, y complica las
  comparaciones entre segmentos.
- **Consecuencias.** Las reglas de calidad y los Data Products se escriben una sola vez. La clave lógica es
  `(segmento, suministro_id, ts_inicio)`.

### D06 · Normalización horaria y hora punta recalculada

- **Contexto.** Clientes Libres marca el fin del intervalo y Maxímetros el inicio. La bandera HP de Maxímetros
  difiere en 1.7 % de los intervalos de la hora punta regulada.
- **Decisión.** Todo intervalo se expresa por `ts_inicio` y `ts_fin` (intervalo 1–96 del día operativo), y
  `es_hora_punta` se recalcula: lunes a sábado de 18:00 a 23:00. La bandera de la fuente se conserva y se mide
  (S07, ALERTA).
- **Consecuencias.** La energía en punta y la máxima demanda en punta son comparables entre segmentos.

### D07 · Validación por fila con cuarentena

- **Decisión.** Siete reglas por fila (R01 clave nula, R02 suministro inválido, R03 fecha inválida, R04 kWh no
  numérico, R05 negativo, R06 > 50,000 kWh por intervalo, R07 fuera del periodo). Las filas que fallan van a
  `silver.lecturas_cuarentena` con un `ARRAY` de motivos; el resto continúa.
- **Alternativas descartadas.** Descartar filas en silencio, o fallar todo el lote por una sola fila.
- **Consecuencias.** La pérdida es medible (S02: 0 % en cuarentena en la ejecución documentada) y cada rechazo
  tiene su causa.

### D08 · Carga incremental con `MERGE`

- **Decisión.** Se deduplica con `row_number()` por la clave lógica (gana la ingesta más reciente) y se hace
  `MERGE` a hechos y dimensión. En hechos solo se actualiza la fila si cambian `energia_kwh` o
  `bandera_hp_fuente` (comparación null-safe `<=>`). El agregado diario se recalcula solo en los periodos afectados
  (`replaceWhere periodo IN (…)`).
- **Evidencia.** La primera carga insertó 13,952,842 lecturas. La re-ejecución leyó 13,952,842 y no insertó ni
  actualizó ninguna (0 / 0).

### D09 · Agregados deterministas

- **Decisión.** Las sumas del agregado diario se redondean a 6 decimales antes de derivar demanda media y factor de
  carga, y las vistas Gold redondean a 3 decimales (kWh y kW).
- **Por qué.** La suma en punto flotante depende del orden en Spark. Sin redondeo, dos ejecuciones idénticas
  producían diferencias en el último decimal y el `MERGE` las trataba como cambios.

## 3. Decisiones de Data Products y Data Mesh

### D10 · Gold contiene solo vistas

- **Decisión.** Las 7 salidas son `CREATE OR REPLACE VIEW` sobre Silver, con la lógica versionada en
  `src/sql/gold/`. La regla G03 falla si aparece una tabla gestionada por el pipeline en Gold.
- **Alternativas descartadas.** Tablas materializadas: duplican almacenamiento y pueden quedar desfasadas.
  Vistas materializadas: requieren un pipeline declarativo y no hacen falta para este volumen.
- **Consecuencias.** Gold siempre es consistente con Silver y el linaje en Unity Catalog es directo. Si el
  consumo crece, el primer candidato a materializar es `dp_consumo_diario_suministro`.

### D11 · Un Data Product por decisión de negocio y por dominio

| DP | Dominio · owner | Pregunta | Grano principal |
|---|---|---|---|
| DP1 Consumo Diario | Comercial · Grandes Clientes · Jefatura de Grandes Clientes | ¿A quién llamar hoy? | suministro × día |
| DP2 Máxima Demanda | Comercial · Tarifas · Gestión Tarifaria | ¿Qué tarifa revisar? | suministro × mes |
| DP3 Salud de la Telemetría | Operaciones · Medición · Medición y Telemedida | ¿Qué medidor visitar primero? | suministro × mes |

- **Por qué.** Cada producto tiene un owner distinto, un consumidor distinto y un ciclo de cambio distinto.
  Separarlos permite versionarlos, darles acceso y medir su uso de forma independiente.

### D12 · Reglas de negocio explícitas y documentadas

| Regla | Definición |
|---|---|
| Alerta de consumo (DP1) | Referencia = promedio de hasta 4 mismos días de semana anteriores. ALTA si la variación es ≥ 50 %, MEDIA si es ≥ 25 %. `SIN_HISTORIA` si hay menos de 2 semanas de referencia; `REACTIVACION` si la referencia es 0 |
| Calificación tarifaria (DP2) | Factor = (energía en punta / horas punta del mes) / máxima demanda. ≥ 0.5 → presente en punta. Posible recalificación si la calificación estimada difiere de la declarada (solo tarifas con calificación) |
| Pico atípico (DP2) | Máxima demanda diaria ≥ 1.5 veces la mediana diaria del mes. Severidad ALTA ≥ 3 veces, MEDIA ≥ 2 veces |
| Estado de telemetría (DP3) | SIN_COMUNICACION si la completitud es < 50 %; SIN_CONSUMO_REGISTRADO si todos los intervalos están en cero; INTERMITENTE si la completitud es < 98 %; CEROS_FRECUENTES si ≥ 50 % de los intervalos están en cero. Prioridad 1 para los dos primeros, 2 para los dos siguientes y 3 para OK |

Cada umbral está en el COMMENT de su columna y en el contrato del producto, así que el consumidor lo ve en Catalog
Explorer.

### D13 · Contratos de datos como código

- **Decisión.** Hay un YAML por producto en `contracts/`: propósito, problema de negocio, dominio, owner,
  consumidores, SLO (frescura ≤ 192 h, completitud ≥ 95 %), acceso, expectativas y esquema publicado. El notebook
  `04_gobierno_calidad` los valida en cada ejecución (C01 existe, C02 es vista, C03 esquema, C04 no nulos, C05
  únicos, C06 rangos, C07 valores permitidos, C08 frescura).
- **Evidencia.** 91 de 91 validaciones de contrato en OK.

### D14 · Gobierno federado computacional

- **Decisión.** Las políticas globales se validan como código en cada ejecución: COMMENT en todos los objetos y
  columnas (G01, G02), Gold solo con vistas (G03), objetos ajenos en Gold (G04) y etiquetas de dominio (G05). Cada
  dominio decide sus reglas de negocio dentro de esos límites.
- **Evidencia.** 14 tablas y vistas con COMMENT, 215 columnas documentadas, 0 sin COMMENT.

### D15 · Severidad explícita: ERROR detiene, ALERTA informa

- **Decisión.** Cada regla declara su severidad. Un ERROR lanza una excepción (`calidad.fallar_si_hay_errores`)
  y corta las tareas dependientes. Una ALERTA se publica como hallazgo en `silver.dq_resultados` con `run_id`,
  capa, objeto, valor y umbral.
- **Clasificación.** ERROR: columnas faltantes (B01), conciliación de filas (B04), volumen mínimo (B06), clave
  duplicada (S04), vistas sin datos (G00), COMMENT faltante (G01, G02), tablas en Gold (G03) y contratos rotos.
  ALERTA: columnas nuevas, separador, filas rescatadas, completitud, ceros, bandera HP, objetos ajenos y etiquetas.
- **Por qué.** Un hallazgo de la medición (por ejemplo, 22.2 % de intervalos en cero en Maxímetros) es
  información de negocio, no un fallo del pipeline.

## 4. Decisiones de plataforma y despliegue

### D16 · Todo como código con Databricks Asset Bundles

- **Decisión.** `databricks.yml` define variables (catálogo, esquemas, `storage_root`, `fecha_carga`, archivos y
  `warehouse_id`) y dos targets. `resources/` contiene el job y el tablero AI/BI.
- **dev.** `mode: development`, recursos con prefijo de usuario, cómputo serverless `PERFORMANCE_OPTIMIZED` (lo
  espera una persona).
- **prod.** Job cluster 17.3 LTS (autoscale 1–4), trigger `file_arrival`, `run_as`, permisos explícitos y correo
  `on_failure`.

### D17 · Robustez del workflow

- **Decisión.** `max_concurrent_runs = 1` con cola habilitada (dos cargas nunca escriben a la vez), timeout de 2 h,
  1 reintento en las tareas Bronze (lectura de ADLS) y las dos fuentes en paralelo con un mismo notebook
  parametrizado (el patrón `expand()` del avance parcial, llevado a Databricks).
- **Recuperación.** Con "repair run" se reanudan solo las tareas fallidas. Como todas las escrituras son
  idempotentes, re-ejecutar es seguro.

### D18 · Liquid clustering y Change Data Feed

- **Decisión.** Bronze se agrupa por `fecha_carga`; los hechos por `(fecha_operativa, suministro_id)`; el agregado
  diario por `(periodo, suministro_id)`. Change Data Feed está habilitado.
- **Por qué.** Son los filtros reales de las vistas y de los `replaceWhere`. El CDF deja preparada una futura
  propagación incremental a Gold materializado.

### D19 · Acceso por grupos y enmascaramiento (propuesta)

- **Decisión.** Hay grupos `reader / writer / admin` por Data Product. Los reader tienen solo `SELECT` sobre las
  vistas Gold de su producto. El código de cliente se enmascara con SHA-256 fuera del dominio Comercial, mediante
  una column mask de Unity Catalog (`governance/grants_propuesta.sql`).
- **Limitación.** Crear grupos de cuenta requiere privilegios de administración. Lo ejecuta Data Platform; el
  workflow no lo aplica.

### D20 · Tablero AI/BI versionado en el bundle

- **Decisión.** El tablero `G1 · Grandes clientes Luz del Sur` es un recurso del bundle
  (`resources/g1_grandes_clientes.dashboard.yml` + `src/dashboards/g1_grandes_clientes.lvdash.json`). Sus consultas
  usan nombres de vista sin catálogo; el catálogo y el esquema vienen de las variables del bundle.
- **Contenido.** La página *Resumen* tiene 4 KPIs (suministros monitoreados, días-suministro con desvío alto,
  posibles recalificaciones, maxímetros a revisar), 3 gráficos (uno por pregunta de negocio) y la lista de trabajo
  de Medición. La página *Listas de trabajo* tiene recalificaciones y desvíos ALTOS. Filtros por segmento y tarifa.
- **Por qué.** Se despliega igual que el pipeline y en dev y prod apunta a su propio catálogo.

### D21 · Documentación y presentaciones generadas desde los datos

- **Decisión.** `scripts/extraer_kpis.py` consulta Unity Catalog y la API de Jobs, y escribe
  `presentation/datos/kpis.json`. Las presentaciones, el guion y este documento en Word se generan desde esos
  datos (`build_presentations.py`, `build_documentos.py`). El diccionario se exporta desde los COMMENT de UC
  (`generar_diccionario.py`).
- **Por qué.** Ninguna cifra se copia a mano: si el pipeline se vuelve a ejecutar, la documentación se regenera.

## 5. Supuestos y limitaciones

- Hay un solo mes de datos (marzo 2025): las primeras semanas de DP1 quedan como `SIN_HISTORIA` (las alertas
  existen desde el 15 de marzo).
- La calificación tarifaria es una estimación: el indicador `S` de la fuente se interpreta como "presente en
  punta". Debe validarse con Gestión Tarifaria.
- `g1_catalog` ya existía. El setup verifica su existencia, porque `CREATE CATALOG` requiere una ubicación de
  almacenamiento del metastore.
- En `gold` hay 5 tablas físicas previas (avance parcial y otros ejercicios) que este pipeline no gestiona. G04 las
  reporta como ALERTA para retirarlas con sus usuarios.
- El target prod está definido pero no desplegado. El RBAC es una propuesta.

## 6. Trazabilidad

| Requisito | Dónde se cumple |
|---|---|
| Medallion con COMMENT en todos los objetos | `src/sql/bronze`, `src/sql/silver`, `src/sql/gold`; reglas G01–G02 |
| Gold solo con vistas | `src/sql/gold/*.sql`; regla G03; `tests/test_sql_y_gobierno.py` |
| Tres Data Products con dominio y owner | `contracts/*.yaml`; etiquetas en Gold |
| Validaciones y manejo de errores | `src/g1lds/calidad.py`; reglas B, R, S, G y C; `silver.dq_resultados` |
| Workflow como código | `databricks.yml`, `resources/lds_medallion.job.yml` |
| Tablero | `resources/g1_grandes_clientes.dashboard.yml`, `src/dashboards/` |
| Evidencia de ejecución | Run `556161393079224`; `presentation/evidencia/ejecucion_exitosa.png` |
