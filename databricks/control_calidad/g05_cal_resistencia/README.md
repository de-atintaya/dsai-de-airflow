# Data Product `g05_cal_resistencia`

Proyecto final del Grupo 5 · Ingeniería de Datos (UTEC Posgrado).
Dominio: Control de Calidad (`cal`) · Data product: `resistencia`.

Toma el consolidado de ensayos de las 12 plantas que el DAG `g5_consolidar_plantas` deja en el Data Lake, lo limpia, le pone costo a cada receta de concreto y publica en Gold qué recetas cuestan más que la típica de su misma resistencia.

## Notebooks

| Orden | Notebook | Qué hace | En el job |
|---|---|---|---|
| — | `00_parametros` | Catálogo, ruta del Data Lake, nombres de tablas y supuestos de costo. Lo llaman los demás con `%run`. | — |
| 0 | `00_verificar_datalake` | Solo lee: confirma que el archivo existe, cuántas filas y plantas trae y que están las columnas necesarias. | No |
| 1 | `01_bronze_ensayos` | Copia los consolidados tal cual a `bronze.tb_raw_ensayos_resistencia`. | `bronze_ensayos` |
| 2 | `02_silver_ensayos` | Tipa, separa rechazados, evalúa los controles de calidad y escribe `silver.tb_ensayos_resistencia`. | `silver_ensayos` |
| 3 | `03_silver_recetas_costo` | Guarda los supuestos en `silver.tb_parametros_costo` y calcula `silver.tb_recetas_costo`. | `silver_recetas_costo` |
| 4 | `04_gold_recetas_costo` | Crea las cuatro vistas de Gold, con comentario en cada vista y cada columna. | No (se ejecuta una vez) |
| 5 | `_generate_contracts` | Genera un contrato de datos por vista de Gold. | No |

## Objetos

- **Entrada:** `abfss://datalake@stmcdiade.dfs.core.windows.net/raw/airflow/G5/ensayos_resistencia_consolidado_AAAAMMDD.csv`
- **Bronze:** `tb_raw_ensayos_resistencia`
- **Silver:** `tb_ensayos_resistencia`, `tb_ensayos_rechazados`, `tb_dq_resultados`, `tb_parametros_costo`, `tb_recetas_costo`
- **Gold:** `vw_recetas_costo`, `vw_ahorro_por_grupo`, `vw_efecto_por_material`, `vw_ahorro_anual`
- **Contratos:** `contracts/<vista>.yaml`, uno por vista de Gold

## Controles de calidad

`02_silver_ensayos` registra tres controles en `silver.tb_dq_resultados`. Si uno falla, el notebook se detiene y Silver queda como estaba.

1. Las 12 plantas presentes.
2. Registros válidos: mínimo 95 %.
3. Lo que entra = válidos + rechazados.

## Cómo desplegarlo

1. Pedir el catálogo con `submit_request` (grupo `g05`, dominio `cal`, data product `resistencia`) y esperar a que el job *Manage Data Products* lo cree.
2. Importar los notebooks en una misma carpeta del workspace y usar el clúster del curso.
3. Ejecutar `00_verificar_datalake`.
4. Crear el job `g05_cal_resistencia` con las tareas `bronze_ensayos → silver_ensayos → silver_recetas_costo` y ejecutarlo.
5. Ejecutar `04_gold_recetas_costo` y luego `_generate_contracts`.

## Qué es supuesto y qué falta

- Los precios de materiales, el volumen anual (300 000 m³) y la adopción (61 %) son supuestos del equipo. Están en `00_parametros`.
- El job se ejecuta a mano; falta programarlo a diario, que es la frecuencia que declaran los contratos.
- En el Data Lake hay un solo consolidado (24/10/2026). La carga de un segundo archivo y el caso de una planta faltante se probaron en local, no en Databricks.
