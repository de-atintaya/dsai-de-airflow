# Grupo 2 · Monitor de Cobranza por Agencia (Banco Andino)

Proyecto integrador del curso **Ingeniería de Datos**, Maestría en Ciencia de Datos e Inteligencia Artificial (UTEC).
*Banco Andino es un banco ficticio y todos los datos son sintéticos.*

**Integrantes:** Armando Canales · Piero Freundt · Joshi Lopez · Renato Miranda · Marco Ruiz · Diego Trujillo

| Etapa | Qué se construyó | Dónde |
|---|---|---|
| Proyecto parcial | Ingesta diaria del servidor de contingencia a la zona Raw de Azure Data Lake con Airflow | `dags/g2_utec.py`, `scripts/generar_datos_mora.py` |
| Proyecto final | Arquitectura Medallion (Bronze, Silver, Gold) en Azure Databricks y el Data Product **Monitor de Cobranza por Agencia**, catalogado y gobernado en Unity Catalog | `databricks_g2/` |

## 1. Problema de negocio

El área de cobranzas del banco recibe la mora de cada agencia con días de retraso y armada
a mano. Así, los administradores de agencia actúan tarde y la cartera vencida crece.

Este proyecto automatiza la carga diaria de la información de créditos, cuotas y pagos
desde el **servidor de contingencia** hasta la zona **Raw** del Data Lake en Azure. El
servidor de contingencia es una réplica de producción, así que extraer de él no afecta la
operación del banco. En el proyecto final, esa información se procesa en Databricks y se
publica como un Data Product que dice, cada mañana y por agencia, cuánto se cobró y cuánto de
eso correspondía a cuotas ya vencidas.

La idea parte de un caso real: una extracción diaria desde un servidor de contingencia para
enviar a cada administrador de agencia un Excel con su mora y priorizar la cobranza.

## 2. Arquitectura

```
 Servidor de contingencia       Apache Airflow (Docker)        Azure Data Lake          Azure Databricks · Unity Catalog
 (simulado: data/incoming) ---> DAG g2_utec, 06:00      --->  datalake/raw/       ---> Job g2_mro_pipeline
 5 CSV por día                  tarea call_upload             airflow/G2/              Bronze -> Silver -> Gold
                                                                                       catálogo g2_catalog
```

| Componente | Rol | Por qué |
|---|---|---|
| Carpeta `data/incoming` | Fuente (servidor de contingencia simulado) | Una réplica no carga la base de producción en horario de atención |
| Apache Airflow 3 en Docker | Orquestador | Programa, reintenta y registra cada ejecución |
| Azure Data Lake, contenedor `datalake` | Almacenamiento, zona Raw | Barato y escalable; guarda el dato original para auditoría y reprocesos |
| Azure Databricks + Unity Catalog | Procesamiento Medallion y publicación del Data Product | Plataforma compartida; catálogo, linaje, permisos y diccionario en un solo lugar |

## 3. Datos

Cada día llegan 5 archivos CSV con la **fecha de corte** en el nombre (`AAAAMMDD`):

| Archivo | Contenido | Tipo |
|---|---|---|
| `agencies_AAAAMMDD.csv` | Agencias, región y administrador | Maestro (copia completa diaria) |
| `customers_AAAAMMDD.csv` | Clientes y agencia asignada | Maestro (copia completa diaria) |
| `loans_AAAAMMDD.csv` | Créditos desembolsados | Transaccional |
| `installments_AAAAMMDD.csv` | Cronograma de cuotas y vencimientos | Transaccional |
| `payments_AAAAMMDD.csv` | Pagos recibidos ese día | Transaccional |

Los datos se generan con `scripts/generar_datos_mora.py`, que solo usa la biblioteca estándar
de Python. Son deterministas (la misma fecha produce siempre los mismos archivos) y simulan
12 agencias con una mora de entre 1% y 6%.

Los CSV **no se versionan en Git**: la carpeta `data/` está en `.gitignore`. El lugar de los
datos es el Data Lake, y en un banco real serían información confidencial.

## 4. Ingesta a Raw: DAG `g2_utec` (proyecto parcial)

Archivo: `dags/g2_utec.py`

```
data/incoming  --->  call_upload  --->  upload_to_adls  --->  datalake/raw/airflow/G2/
(5 CSV)              (tarea)            (función del curso)
```

1. La tarea `call_upload` busca los CSV en `/opt/airflow/data/incoming`.
2. Verifica que estén los 5 tipos de archivo esperados (`agencies`, `customers`, `installments`,
   `loans` y `payments`). Si falta alguno, falla indicando cuál y no carga nada.
3. Sube cada archivo, sin transformarlo, con la función del curso `scripts/azure_upload.py`
   (`upload_to_adls`), a `datalake/raw/airflow/G2/<nombre_del_archivo>`.

| Parámetro | Valor |
|---|---|
| Frecuencia | Diaria a las 06:00 (UTC-5), antes de que empiece la gestión de cobranzas |
| Zona horaria | `America/Bogota`, definida en `start_date` (misma hora que Lima) |
| Reintentos | 1, después de 1 minuto |
| `catchup` | `False` (no ejecuta días pasados) |
| Conexión | `utec_blob_storage` (tipo `wasb`) |

### Errores contemplados

| Error posible | Cómo se maneja |
|---|---|
| Falta alguno de los 5 archivos | La tarea falla indicando cuál falta y no carga nada |
| Falla de conexión con Azure | Reintento automático después de 1 minuto |
| El mismo día se carga dos veces | Se sobrescribe el archivo (`overwrite=True`), sin duplicados |
| Exposición de credenciales | La connection string vive en la conexión de Airflow, nunca en el código |

## 5. Cómo ejecutar la ingesta

Requisitos: el entorno de Airflow del curso levantado con Docker Compose
(ver `README.md`) y acceso a la cuenta de almacenamiento del curso.

**1. Levantar Airflow**
```
docker compose up -d
```
La interfaz queda en http://localhost:8080.

**2. Crear la conexión** (solo la primera vez), en **Admin → Connections → +**:
- Connection Id: `utec_blob_storage`
- Connection Type: `wasb`
- Extra: `{"connection_string": "<connection string de la cuenta de almacenamiento>"}`

**3. Generar los datos del día anterior**
```
docker exec dsai-de-airflow-airflow-worker-1 python /opt/airflow/scripts/generar_datos_mora.py --salida /opt/airflow/data/incoming
```
Opciones: `--fecha 2026-10-21` (una fecha específica), `--dias 7` (varios días seguidos),
`--corromper columnas` o `--corromper vacio` (genera un archivo dañado, para pruebas).

**4. Ejecutar el DAG:** en Airflow, activa `g2_utec` y haz clic en **Trigger**.

**5. Verificar la zona Raw**
```
docker exec dsai-de-airflow-airflow-scheduler-1 python -c "from airflow.providers.microsoft.azure.hooks.wasb import WasbHook; [print(b) for b in WasbHook(wasb_conn_id='utec_blob_storage').get_blobs_list('datalake', prefix='raw/airflow/G2/')]"
```

## 6. Resultados de la ingesta

Ejecución final del 23/10/2026: tarea `call_upload` en estado **success**, 5 de 5 archivos
cargados en 16 segundos, al primer intento.

```
datalake/raw/airflow/G2/agencies_20261021.csv
datalake/raw/airflow/G2/customers_20261021.csv
datalake/raw/airflow/G2/installments_20261021.csv
datalake/raw/airflow/G2/loans_20261021.csv
datalake/raw/airflow/G2/payments_20261021.csv
```

## 7. Data Product en Databricks (proyecto final)

### 7.1 El Data Product

| Elemento | Definición |
|---|---|
| Nombre | **Monitor de Cobranza por Agencia** (`monitor_cobranza_agencia`) |
| Dominio | Cobranzas |
| Necesidad que resuelve | Saber cada mañana, por agencia, cuánto se cobró y cuánto llegó con atraso, por tramo de mora |
| Owner de negocio | `gerencia_cobranzas` |
| Equipo de datos | `equipo_datos_cobranzas_g2` (Grupo 2) |
| Consumidores | `administradores_agencia`, `gerencia_cobranzas`, `riesgos` |
| Publicación | Tablas Gold en `g2_catalog.gold` |
| Frecuencia | Diaria |

### 7.2 Arquitectura Medallion

| Capa | Tablas (`g2_catalog`) | Qué contiene |
|---|---|---|
| Raw | `datalake/raw/airflow/G2/*.csv` | Los CSV tal como los entrega Airflow |
| Bronze | `bronze.mro_agencies`, `mro_loans`, `mro_installments`, `mro_payments` | Copia fiel de Raw con esquema explícito, archivo de origen y fecha de carga |
| Silver | `silver.mro_agencias`, `mro_creditos`, `mro_cuotas`, `mro_pagos` | Datos limpios, sin duplicados, en soles y con las reglas de negocio de mora |
| Gold | `gold.mro_recaudacion_agencia`, `gold.mro_cartera_agencia` | **Data Product:** recaudación y atraso por agencia; cartera por agencia |

`customers` no se usa: el producto no lo necesita y contiene datos personales.

### 7.3 Notebooks (`databricks_g2/`)

| Notebook | Tarea del Job | Qué hace | Parámetros (widgets) |
|---|---|---|---|
| `00_clean.py` | Auxiliar | Borra las 10 tablas para reiniciar | `catalogo`, `prefijo` |
| `01_extraer.py` | `task_bronze` | Lee los CSV con `read_files` desde `abfss://` y valida filas y claves | + `fecha_corte`, `ruta_raw` |
| `02_transformar.py` | `task_silver` | Limpieza y reglas de mora | + `tipo_cambio` |
| `03_resumir.py` | `task_gold` | Agrega por agencia | + `fecha_corte` |
| `04_gobierno.py` | `task_gobierno` | Diccionario de datos, metadatos de Data Mesh y permisos | + `aplicar_permisos` |

Valores por defecto: `catalogo = g2_catalog`, `prefijo = mro`, `fecha_corte = 20261021`,
`ruta_raw = abfss://datalake@stmcdiade.dfs.core.windows.net/raw/airflow/G2`, `tipo_cambio = 3.75`,
`aplicar_permisos = no`.

### 7.4 Transformaciones en Silver

- Estandarización de texto (`trim`, mayúsculas en códigos, minúsculas en correos).
- Filtro de claves nulas y de valores inválidos (montos, plazos y cuotas mayores a cero).
- Eliminación de duplicados con `row_number()`, conservando la fila más reciente.
- Conversión de USD a soles con el parámetro `tipo_cambio`.
- Integridad referencial: solo pagos de cuotas y créditos que existen.
- Reglas de negocio de mora en `silver.mro_pagos`: `dias_atraso`, `tramo_atraso` (Al día, 1-30, 31-60,
  61-90, Más de 90), `con_atraso`, `monto_con_atraso_pen` y `dias_atraso_si_atrasado`. Gold solo agrega.

### 7.5 Pipeline: Job `g2_mro_pipeline`

```
task_bronze  ->  task_silver  ->  task_gold  ->  task_gobierno
01_extraer       02_transformar   03_resumir     04_gobierno
```

- **Enlace:** https://adb-7405606514929835.15.azuredatabricks.net/jobs/1082324402900469?o=7405606514929835
- **Ejecución validada:** 11/12/2026, de 20:28 a 20:40, estado *Satisfactorio*, 4 de 4 tareas.
- `task_gobierno` va al final porque cada ejecución recrea las tablas y hay que volver a aplicar el diccionario.

### 7.6 Gobierno y diccionario en Unity Catalog

`04_gobierno.py` publica el Data Product en Unity Catalog:

- **Diccionario de datos:** comentario en las 10 tablas y en las 66 columnas de Silver y Gold.
- **Metadatos de Data Mesh** como propiedades de cada tabla: `data_mesh.dominio`, `data_mesh.data_product`,
  `data_mesh.owner`, `data_mesh.equipo`, `data_mesh.capa` y `data_mesh.contiene_pii`.
- **Permisos:** `GRANT SELECT` sobre Gold para los tres grupos de consumidores. Se aplican solo con
  `aplicar_permisos = si`, porque requieren que los grupos existan en el workspace.

### 7.7 Resultados (corte del 21/10/2026)

| Indicador | Valor |
|---|---|
| Pagos del día | 42, por S/ 105,073.57 |
| Pagos con atraso | 8 (19.0%), por S/ 16,527.25 (15.7% de lo recaudado) |
| Agencias con pagos atrasados | 7 de 12 |
| Cartera | 1,531 créditos de 1,218 clientes, por S/ 95.9 millones |

Las filas cuadran entre capas: Bronze y Silver tienen 12, 1,531, 31,992 y 42 filas, y la recaudación
total es la misma en Silver y en Gold.

### 7.8 Cómo ejecutarlo en Databricks

1. Confirmar que los 5 CSV de la fecha de corte están en `datalake/raw/airflow/G2/` (sección 5).
2. Importar los notebooks de `databricks_g2/` en el workspace (**Workspace → Importar → Archivo**).
3. Crear el Job con las 4 tareas encadenadas (sección 7.5) y los parámetros `catalogo`, `prefijo` y `fecha_corte`.
4. Ejecutar el Job y revisar las tablas en **Catalog → g2_catalog**.

Consulta de ejemplo:

```sql
SELECT nombre_agencia, pagos, pagos_con_atraso, monto_con_atraso_pen
FROM g2_catalog.gold.mro_recaudacion_agencia
ORDER BY monto_con_atraso_pen DESC;
```

## 8. Control de versiones (Gitflow)

| Rama | Uso |
|---|---|
| `main` | Versión estable |
| `develop` | Integración del trabajo de los grupos |
| `feature/dag-g2-mora-MFRO` | Rama de trabajo del grupo 2, creada desde `develop` |

El trabajo de ambas etapas se integra a `develop` mediante el **Pull Request #64**, revisado antes del merge.

Archivos del grupo 2 en este repositorio:

```
dags/g2_utec.py                  DAG de ingesta a Raw (proyecto parcial)
scripts/generar_datos_mora.py    generador de datos sintéticos
databricks_g2/                   notebooks Bronze, Silver, Gold y gobierno (proyecto final)
README_G2.md                     este documento
```

## 9. Desafíos y aprendizajes

| Desafío | Cómo se resolvió |
|---|---|
| La conexión `utec_blob_storage` no existía | Se creó en Airflow, tipo `wasb`, con la connection string |
| Azure respondió `AccountIsDisabled` | El log mostró que el error era de la cuenta, no del código; se obtuvo una cadena nueva |
| Sin cuenta de Azure activa para probar | Se montó Azurite (emulador local) como alternativa; la carga final fue en Azure real |

## 10. Próximos pasos

- **Mora acumulada:** acumular los pagos diarios en Silver para calcular la cartera vencida por tramo (hoy Raw guarda un solo día de pagos).
- **Fecha automática:** derivar `fecha_corte` de la fecha de ejecución y programar el Job a las 07:00, después de Airflow.
- **Reporte por correo:** enviar a cada administrador la fila de su agencia desde Gold.
- **Permisos:** crear los grupos de consumidores, aplicar los `GRANT` y un filtro por fila por agencia.
- **Calidad:** expectativas de calidad declarativas y alertas cuando una validación falle.
