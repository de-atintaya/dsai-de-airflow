# G06 · Puntualidad de las entregas de Olist

Operaciones usa el mes de entrega prometido para investigar retrasos por destino, ruta y vendedor. El origen aproximado es el estado del vendedor único y el destino es el estado del cliente. Los pedidos con varios vendedores conservan el origen indeterminado. Luis Santos es el responsable técnico y único integrante de G06. [Contrato del producto y permisos](docs/Contrato_Olist_G6.md)

## Del parcial a Gold

El [DAG de Airflow del parcial](../../dags/G6_LAST_olist.py) depositó cinco CSV en Azure Raw. El Job de Databricks lee cuatro desde `abfss://datalake@stmcdiade.dfs.core.windows.net/raw/G6/olist`. Los archivos de este directorio son copias de los notebooks ejecutados en el Workspace. [Diagrama de arquitectura](docs/Arquitectura_Olist_G6.svg)

| Orden en el Job | Notebook | Resultado |
|---|---|---|
| 1 · Bronze | [01_bronze_olist](notebooks/01_bronze_olist.py) | Cuatro tablas Delta de pedidos, clientes, ítems y vendedores. Se contrastan filas y claves con Raw. |
| 2 · Silver | [02_silver_olist](notebooks/02_silver_olist.py) | Una fila por pedido. Los ítems se agrupan antes de asignar vendedor, ruta, elegibilidad y señal de traspaso. |
| 3 · Gold | [03_gold_olist](notebooks/03_gold_olist.py) | Una fila por mes prometido, origen, destino y vendedor o categoría. Las tres consultas SQL consumen esta tabla. |

El run manual `527284902010751` terminó con las tres tareas en estado `Succeeded` en 3 min 12 s sobre `DSAI's Cluster`. La captura de linaje muestra las cuatro entradas Bronze a Silver y la conexión de Silver a Gold. [Job](https://adb-7405606514929835.15.azuredatabricks.net/jobs/850775041447231?o=7405606514929835) · [Run integrado](https://adb-7405606514929835.15.azuredatabricks.net/jobs/850775041447231/runs/527284902010751?o=7405606514929835) · [Captura del run](evidencias/Run_Olist_G6_527284902010751.jpg) · [Captura del linaje](evidencias/Linaje_Olist_G6_Bronze_Silver_Gold.jpg)

## Reproducir marzo de 2018

1. Para revisar la ejecución registrada, abrir los [resultados de Gold](https://adb-7405606514929835.15.azuredatabricks.net/jobs/850775041447231/runs/346247899659112/results-only?o=7405606514929835). La salida `GOLD_MARZO_OK` confirma ocho referencias conciliadas.
2. Para consultar la Gold publicada, abrir el [notebook Gold en Databricks](https://adb-7405606514929835.15.azuredatabricks.net/editor/notebooks/2722220225000519?o=7405606514929835). Con acceso de lectura y cómputo autorizado, ejecutar la celda de widgets y fijar `catalogo_producto=g06_ops_entregas`, `mes_consulta=2018-03-01`, `destino_consulta=SP` y `origen_consulta=RJ`.
3. Ejecutar solo las tres celdas `%sql` tituladas por pregunta. Consultan `g06_ops_entregas.gold.last_olist_retrasos_ruta_vendedor_mes`. Para comparar vendedores de otra ruta hacia SP, cambiar el origen y repetir la tercera consulta.

| Consulta | Resultado de referencia | Qué revisaría Operaciones |
|---|---|---|
| Destinos del mes | SP registró 338 tardíos entre 3.450 elegibles. | Elegir un destino por volumen de incumplimientos. |
| Rutas hacia SP | SP → SP registró 252 de 2.481 (10,16 %). RJ → SP registró 35 de 115 (30,43 %). | Contrastar dónde se acumulan más casos y dónde es más frecuente el retraso. |
| Vendedores de la ruta | En RJ → SP, el vendedor de Petrópolis tuvo 11 tardíos de 39 elegibles. En PR → SP, el de Maringá tuvo 11 de 44. | En Petrópolis los 11 traspasos ocurrieron dentro del plazo, lo que orienta la revisión hacia tránsito y promesa. En Maringá los 11 fueron posteriores, lo que orienta la revisión hacia preparación y recojo. |

El control nacional de marzo contabilizó **8.556 entregados elegibles y 1.415 tardíos (16,54 %)**. Entre los tardíos, 1.208 traspasos ocurrieron dentro del plazo, 204 después y 3 quedaron sin evidencia suficiente. La tasa se calcula dividiendo la suma de tardíos por la suma de elegibles.
