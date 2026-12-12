# G06 · Puntualidad de las entregas de Olist

[Notebook Gold de la versión 2](https://adb-7405606514929835.15.azuredatabricks.net/editor/notebooks/4437917196368730?o=7405606514929835) · [Run integrado de la versión 2](https://adb-7405606514929835.15.azuredatabricks.net/jobs/850775041447231/runs/817263110799793?o=7405606514929835)

El run 817263110799793 terminó con estado **Succeeded** en 6 min 36 s en DSAI's Cluster. Las tres tareas pasaron sus controles. Bronze concilió cinco fuentes. Silver conservó 99.441 pedidos únicos y Gold concilió las diez medidas por mes y ruta. Los diccionarios de Unity Catalog cubren las 30 columnas Silver y las 14 Gold. El grafo muestra las cinco tablas Bronze, incluida `raw_olist_order_reviews`, como entradas de Silver y la conexión de Silver a Gold. [Captura del run](evidencias/Run_Olist_G6_817263110799793.png) · [Captura del linaje](evidencias/Linaje_Olist_G6_Cinco_Fuentes.png)

Operaciones usa el mes de entrega prometido para investigar retrasos por destino, ruta y vendedor. El origen aproximado es el estado del vendedor único y el destino es el estado del cliente. Los pedidos con varios vendedores conservan el origen indeterminado. Luis Santos es el responsable técnico y único integrante de G06. [Contrato del producto y permisos](docs/Contrato_Olist_G6.md)

## Del parcial a Gold

El [DAG de Airflow del parcial](../../dags/G6_LAST_olist.py) depositó cinco CSV en Azure Raw. El Job de Databricks procesa los cinco desde `abfss://datalake@stmcdiade.dfs.core.windows.net/raw/G6/olist`. La versión 2 incorpora las reseñas del parcial. [Diagrama de arquitectura](docs/Arquitectura_Olist_G6.svg)

| Orden en el Job | Notebook | Resultado |
|---|---|---|
| 1 · Bronze | [01_bronze_olist](notebooks/01_bronze_olist.py) | Cinco tablas Delta de pedidos, clientes, ítems, vendedores y reseñas. Se contrastan filas y claves con Raw. |
| 2 · Silver | [02_silver_olist](notebooks/02_silver_olist.py) | Una fila por pedido. Los ítems y las reseñas se agrupan por separado antes de asignar vendedor, ruta, elegibilidad y señal de traspaso. |
| 3 · Gold | [03_gold_olist](notebooks/03_gold_olist.py) | Una fila por mes prometido, origen, destino y vendedor o categoría. Las consultas obtienen duración media y porcentajes a partir de sumas. |

Evidencia histórica de la versión 1. El run manual `527284902010751` terminó con las tres tareas en estado `Succeeded` en 3 min 12 s sobre `DSAI's Cluster`. La captura de linaje muestra las cuatro entradas Bronze a Silver y la conexión de Silver a Gold. [Job](https://adb-7405606514929835.15.azuredatabricks.net/jobs/850775041447231?o=7405606514929835) · [Run integrado](https://adb-7405606514929835.15.azuredatabricks.net/jobs/850775041447231/runs/527284902010751?o=7405606514929835) · [Captura del run](evidencias/Run_Olist_G6_527284902010751.jpg) · [Captura del linaje](evidencias/Linaje_Olist_G6_Bronze_Silver_Gold.jpg)

## Consultar la versión 2

En el notebook Gold, fijar el mes prometido con `mes_consulta`. La consulta nacional compara puntualidad, duración y porcentaje de reseñas bajas. Para las consultas de rutas y vendedores usar, por ejemplo, destino RJ y origen SP. Los parámetros afectan las consultas y la carga procesa el histórico completo.

En marzo de 2018 hubo 1.415 tardíos entre 8.556 entregados elegibles y se acumularon 17.116 días de atraso (12,10 por tardío). En SP → RJ hubo 306 tardíos entre 681 pedidos y 5.332 días de atraso. Entre los pedidos con una reseña, recibieron una o dos estrellas 964 de 1.375 tardíos y 741 de 7.015 puntuales. Los 68 pedidos sin reseña y los 98 con varias se conservan en los indicadores de entrega.
