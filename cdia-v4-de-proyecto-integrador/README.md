# Proyecto Integrador G1 · Data Products de grandes clientes (Luz del Sur)

Maestría en Ciencia de Datos e IA (CDIA v4) · Curso **Ingeniería de Datos** · UTEC Posgrado
Docente: Mg. Angel Tintaya Monroy · **Grupo 1 (AJREAR)**: Rodrigo Zambrano, Enrique Huasupoma, Alvaro Colquicocha, Jair Hurtado, Alex Valdez, Ruben Coquil.

Este repositorio extiende el avance parcial (DAG de Airflow que deposita los CSV en la zona Raw de ADLS) con una
**arquitectura Medallion en Databricks** (Bronze → Silver → Gold) y **tres Data Products** diseñados con los
principios de **Data Mesh**, desplegados como código con **Databricks Asset Bundles**.

## Problema de negocio

> **No se cuenta con visibilidad diaria y oportuna del consumo, la máxima demanda y el estado de la medición de
> los grandes clientes**: hoy se conocen al facturar, cuando ya es tarde para anticipar reclamos, recalificaciones
> tarifarias o fallas de los medidores.

(El avance parcial describía un síntoma: "las lecturas llegan apiladas y en desorden". Por el feedback recibido,
el problema se reformuló como necesidad de negocio, con un consumidor y una decisión por Data Product.)

## Data Products

| # | Data Product | Dominio · owner | Vistas Gold (`g1_catalog.gold`) | Decisión que habilita |
|---|---|---|---|---|
| 1 | Consumo Diario de Clientes | Comercial · Grandes Clientes | `dp_consumo_diario_suministro`, `dp_consumo_mensual_suministro` | Contacto proactivo ante desvíos de consumo; conciliación antes del cierre |
| 2 | Monitoreo de Máxima Demanda | Comercial · Tarifas | `dp_maxima_demanda_mensual`, `dp_alertas_maxima_demanda`, `dp_curva_carga_segmento` | Revisar la calificación tarifaria; asesorar para desplazar picos fuera de punta |
| 3 | Salud de la Telemetría | Operaciones · Medición | `dp_salud_telemetria_suministro`, `dp_salud_telemetria_resumen` | Priorizar visitas de campo a medidores sin comunicación o en cero |

Cada producto tiene un **contrato de datos** en [`contracts/`](contracts/) (propósito, dominio, owner, consumidores,
SLO, acceso, expectativas y esquema publicado), que el workflow valida automáticamente en cada ejecución.

**Consumo:** tablero AI/BI **«G1 · Grandes clientes Luz del Sur»**, definido como código en el bundle
([`resources/g1_grandes_clientes.dashboard.yml`](resources/g1_grandes_clientes.dashboard.yml) +
[`src/dashboards/g1_grandes_clientes.lvdash.json`](src/dashboards/g1_grandes_clientes.lvdash.json)). La página
*Resumen* tiene 4 KPIs, un gráfico por pregunta de negocio (¿a quién llamar hoy?, ¿qué tarifa revisar?, ¿qué medidor
visitar primero?) y la lista de trabajo de Medición. La página *Listas de trabajo* tiene las recalificaciones y los
desvíos ALTOS. Filtros por segmento y tarifa. Las consultas usan nombres de vista sin catálogo: el bundle completa
`catalog`/`gold_schema`, así el mismo tablero sirve en dev y prod.

## Arquitectura

```mermaid
flowchart LR
  A["Airflow (avance parcial)"] --> R["Raw · ADLS Gen2<br/>raw/airflow/G1/mediciones/fecha_carga=…/"]
  R --> B["Bronze<br/>lds_clientes_libres_raw<br/>lds_maximetros_raw"]
  B --> S["Silver<br/>dim_suministro · fact_lectura_15min<br/>consumo_diario_suministro<br/>lecturas_cuarentena · dq_resultados"]
  S --> G["Gold (solo vistas)<br/>7 vistas · 3 Data Products"]
  G --> C["Consumidores<br/>Comercial · Tarifas · Operaciones"]
```

| Capa | Qué hace | Decisiones clave |
|---|---|---|
| **Bronze** | Copia fiel de ambos CSV (todo `STRING`) con `_rescued_data`, `_source_file`, `_source_file_modified_at`, `_ingested_at`, `fecha_carga` | Escritura idempotente (`replaceWhere` por `fecha_carga`); evolución de esquema con `mergeSchema` + COMMENT automático + ALERTA |
| **Silver** | Tipado seguro, normalización de hora, 7 reglas de validación (R01–R07), cuarentena, deduplicación, `MERGE` incremental a dimensión y hechos, agregado diario | Clientes Libres reportan el **fin** del intervalo y Maxímetros el **inicio**: todo se normaliza a `ts_inicio`; la hora punta se recalcula (lunes a sábado 18:00–23:00) |
| **Gold** | 7 vistas `CREATE OR REPLACE VIEW` con COMMENT en la vista y en cada columna | Gold no tiene tablas físicas: siempre consistente con Silver y con linaje directo |

Gobierno transversal en Unity Catalog: COMMENT en las 14 tablas/vistas y sus 215 columnas, etiquetas
(`dominio`, `data_product`, `clasificacion`, `capa`), linaje automático y resultados de calidad por ejecución
en `silver.dq_resultados`.

## Workflow (Databricks Asset Bundles)

`setup_catalogo` → `bronze_clientes_libres` ∥ `bronze_maximetros` → `silver_transformacion` → `gold_data_products` → `gobierno_calidad`

- **dev**: cómputo serverless (`PERFORMANCE_OPTIMIZED`), recursos con prefijo `[dev usuario]`.
- **prod**: job cluster 17.3 LTS (autoscale 1–4), disparo `file_arrival` sobre la zona Raw, notificación por
  correo ante fallas, `run_as` y permisos explícitos.
- Parámetros del job: `catalog`, `bronze_schema`, `silver_schema`, `gold_schema`, `storage_root`,
  `fecha_carga` (o `latest`), `archivo_clientes_libres`, `archivo_maximetros`, `run_id`.

```bash
databricks bundle validate --strict -t dev
databricks bundle deploy -t dev          # job + tablero AI/BI
databricks bundle run lds_medallion -t dev
```

El tablero usa la variable `warehouse_id`, que el bundle resuelve por nombre (`Serverless Starter Warehouse`).
Tablero publicado en dev: [G1 · Grandes clientes Luz del Sur](https://adb-7405606514929835.15.azuredatabricks.net/dashboardsv3/01f1f5b256491373b477f77d311170c3/published).

Última ejecución documentada (dev): run `556161393079224`, SUCCESS en ~7 min ([ver en Databricks](https://adb-7405606514929835.15.azuredatabricks.net/jobs/740145459721594/runs/556161393079224?o=7405606514929835)).

## Calidad de datos

| Familia | Reglas | Comportamiento |
|---|---|---|
| Bronze | B01 columnas faltantes · B02 columnas nuevas · B03 separador · B04 conciliación · B05 filas rescatadas · B06 volumen | ERROR detiene la carga; ALERTA se registra |
| Silver | R01–R07 por fila (→ `lecturas_cuarentena` con motivos) · S01 conciliación · S02 % cuarentena · S03 duplicados · S04 unicidad de clave · S05 completitud · S06 % intervalos en cero · S07 bandera HP de la fuente | S04 es ERROR; completitud, ceros y bandera HP son hallazgos (ALERTA) |
| Gold / gobierno | G00 vistas con datos · G01/G02 COMMENT en objetos y columnas · G03 Gold solo vistas · G04 objetos ajenos en Gold · G05 etiquetas | Las políticas de gobierno se validan como código |
| Contratos | C01 existe · C02 es vista · C03 esquema · C04 no nulos · C05 únicos · C06 rangos · C07 valores permitidos · C08 frescura | Un contrato roto (ERROR) detiene el workflow |

Hallazgos de la medición (marzo 2025): completitud 100 % en Clientes Libres vs 93.8 % en Maxímetros; 22.2 % de
intervalos en cero en Maxímetros; la bandera HP de la fuente de Maxímetros difiere de la hora punta normalizada
en 1.7 % de los intervalos.

## Gobierno y acceso

Propuesta RBAC en [`governance/grants_propuesta.sql`](governance/grants_propuesta.sql): grupos
`reader / writer / admin` por Data Product, lectura solo sobre vistas Gold y **column mask** del código de cliente
fuera del dominio Comercial. No lo ejecuta el workflow: lo aplica Data Platform al crear los grupos de cuenta.

## Estructura del repositorio

```
databricks.yml              bundle: variables y targets dev / prod
resources/                  workflow (job) y tablero AI/BI
src/notebooks/              00_setup_catalogo · 01_bronze_ingesta · 02_silver_transformacion · 03_gold_data_products · 04_gobierno_calidad
src/sql/                    DDL Bronze/Silver con COMMENT y vistas Gold de los Data Products
src/g1lds/                  utilidades: parámetros, ejecución de SQL, calidad y gobierno
src/dashboards/             tablero AI/BI (.lvdash.json)
contracts/                  contratos de datos YAML (uno por Data Product)
governance/                 propuesta de GRANTs y enmascaramiento
docs/diccionario_datos.md   diccionario exportado desde Unity Catalog
docs/decisiones_tecnicas.md decisiones técnicas (D01–D21) del Data Product / Data Mesh
scripts/                    KPIs, contratos, diccionario, presentaciones y documentos (generados desde UC)
presentation/               presentaciones ejecutiva y técnica, guion, documento técnico, KPIs y evidencia
tests/                      pruebas unitarias y lint de COMMENT / Gold solo vistas
```

## Presentaciones y documentos

| Archivo en [`presentation/`](presentation/) | Contenido |
|---|---|
| `G1_Presentacion_Ejecutiva.pptx` | 10 diapositivas, 6 minutos, un expositor (estructura de la asesoría final); guion en las notas |
| `G1_Presentacion_Tecnica.pptx` | Detalle técnico: negocio y DPs, Data Mesh, fuentes y pipelines, validaciones y errores, resultados y evidencia |
| `G1_Guion_Presentacion_Ejecutiva.md` / `.docx` | Guion cronometrado (5:50), cifras clave, recomendaciones y preguntas probables |
| `G1_Documento_Tecnico_Decisiones.docx` | [`docs/decisiones_tecnicas.md`](docs/decisiones_tecnicas.md) en Word |
| `datos/kpis.json` | Cifras extraídas de Unity Catalog y de la API de Jobs (fuente única de los documentos) |
| `evidencia/` | Capturas de Databricks: `ejecucion_exitosa.png` y, opcionalmente, `tablero.png`, `catalogo.png`, `linaje.png` |

Todo se regenera desde los datos (requiere la CLI de Databricks autenticada y `python-pptx`, `python-docx`, `pyyaml`,
`Pillow`):

```bash
python scripts/extraer_kpis.py --run-id <run_id>   # 1) cifras -> presentation/datos/kpis.json
python scripts/build_presentations.py              # 2) presentaciones (.pptx)
python scripts/build_documentos.py                 # 3) guion y documento técnico (.md / .docx)
python scripts/generar_contratos.py                # esquema publicado de los contratos, desde UC
python scripts/generar_diccionario.py              # docs/diccionario_datos.md, desde UC
```

Las presentaciones usan la plantilla UTEC Posgrado de las clases (`scripts/assets/plantilla_utec.pptx`) e iconos
Lucide en PNG (`scripts/assets/iconos/<nombre>_<color>.png`, licencia ISC). `scripts/assets/` **no se versiona**: para
regenerar las presentaciones hay que colocar ahí la plantilla y los iconos (o pasar otra plantilla con
`--plantilla`). Si existen capturas en `presentation/evidencia/`, se insertan sin deformarse; si no, se usan gráficos
nativos con las mismas consultas del tablero.

## Pruebas locales

```bash
python -m unittest discover -s tests -v
```

## Supuestos y limitaciones

- Se dispone de un solo mes (marzo 2025): las primeras semanas de DP1 quedan como `SIN_HISTORIA`.
- La **calificación tarifaria** se estima con factor = (energía en punta / horas punta) / máxima demanda ≥ 0.5
  → presente en punta; el indicador `S` de la fuente se interpreta como "presente en punta". Debe validarse con
  Gestión Tarifaria.
- `g1_catalog` ya existía: el setup verifica su existencia, porque `CREATE CATALOG` requiere una ubicación de
  almacenamiento del metastore.
- En `gold` existen tablas físicas previas (avance parcial y otros ejercicios) que este pipeline no gestiona;
  la regla G04 las reporta como ALERTA para retirarlas con sus usuarios.
- El target `prod` está definido pero no desplegado. La propuesta RBAC requiere que Data Platform cree los grupos de
  cuenta.
