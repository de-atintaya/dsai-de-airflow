# Contrato del data product de entregas de Olist

[Notebook Gold de la versión 2](https://adb-7405606514929835.15.azuredatabricks.net/editor/notebooks/4437917196368730?o=7405606514929835) · [Run integrado de la versión 2](https://adb-7405606514929835.15.azuredatabricks.net/jobs/850775041447231/runs/817263110799793?o=7405606514929835)

El run 817263110799793 terminó con estado **Succeeded** en 6 min 36 s en DSAI's Cluster. Las tres tareas pasaron sus controles. Bronze concilió cinco fuentes. Silver conservó 99.441 pedidos únicos y Gold concilió las diez medidas por mes y ruta. Los diccionarios de Unity Catalog cubren las 30 columnas Silver y las 14 Gold. El grafo muestra las cinco tablas Bronze, incluida `raw_olist_order_reviews`, como entradas de Silver y la conexión de Silver a Gold. [Captura del run](../evidencias/Run_Olist_G6_817263110799793.png) · [Captura del linaje](../evidencias/Linaje_Olist_G6_Cinco_Fuentes.png)

**Versión funcional 2 · 11 de diciembre de 2026**

Operaciones mide qué proporción de pedidos llega tarde y cuántos días dura la demora, compara la frecuencia y duración por ruta y vendedor y contrasta las calificaciones de entregas tardías y puntuales. El mes prometido delimita la consulta. Las comparaciones describen asociaciones.

| Elemento | Acuerdo |
|---|---|
| Dominio y consumidor | Operaciones de Olist. Logística interpreta los indicadores y determina qué investigar. |
| Responsable técnico | Luis Alberto Santos Tito, único integrante de G06. Contacto: luis.santos@utec.edu.pe. |
| Fuentes | Pedidos, clientes, ítems, vendedores y reseñas de Olist. Histórico fijo de 2016–2018. |
| Servicio | Job a demanda en DSAI's Cluster. Recarga completa en orden Bronze → Silver → Gold. |
| Interfaz | Tabla Delta `g06_ops_entregas.gold.last_olist_retrasos_ruta_vendedor_mes`. Una fila por mes prometido, origen, destino y vendedor o categoría. |

## Reglas para Operaciones

- Un pedido es elegible si está entregado y tiene promesa y entrega válidas. Una entrega posterior al día prometido es tardía. Silver conserva un pedido por fila.
- La ruta utiliza el estado del vendedor único y el del cliente. Con varios vendedores, el origen queda indeterminado y el pedido cuenta una vez. Los grupos indeterminados participan en los totales.
- Tasa de tardanza = suma de `tardios` / suma de `entregados_elegibles`. Duración media entre tardíos = suma de `dias_atraso_total` / suma de `tardios`. Multiplicar por 100 para expresar una proporción como porcentaje. La mediana puede calcularse desde el detalle Silver.
- Cada pedido con una única reseña tiene una calificación de 1 a 5. Las notas bajas son 1 y 2. Para cada grupo, dividir la suma de `tardios_nota_baja` o `puntuales_nota_baja` por la suma del correspondiente `tardios_evaluados` o `puntuales_evaluados`. Un denominador cero produce un indicador nulo.
- El traspaso sigue disponible para profundizar en los tardíos. Las columnas `traspaso_dentro`, `traspaso_posterior` y `sin_evidencia` comparan el traspaso real con el día límite de despacho. Sus conteos reconcilian con los tardíos.
- Bronze conserva las 99.224 filas de reseñas y su clave compuesta de pedido y reseña. Silver resume las reseñas antes de unirlas. Gold conserva únicamente medidas agregadas.

## Permisos verificados

Gold es la interfaz de consumo de Operaciones. Los permisos del catálogo del curso también alcanzan las capas intermedias. La matriz recoge lo observado desde la sesión de Luis y el resultado del aprovisionamiento.

| Recurso y titular | Permisos observados | Alcance para el producto |
|---|---|---|
| Unity Catalog · `g06_ops_entregas_reader` | El catálogo concede `BROWSE`, `EXECUTE`, `READ VOLUME`, `SELECT`, `USE CATALOG` y `USE SCHEMA`. Gold muestra `SELECT` heredado. El aprovisionamiento incorporó al grupo del curso `utec-de` a reader. | Permite consultar Gold, Bronze y Silver. |
| Unity Catalog · `g06_ops_entregas_writer` | La tabla Gold muestra `SELECT`, `MODIFY`, `APPLY TAG` y `REFRESH` heredados del catálogo. | Lectura y modificación de Gold. La verificación de este grupo cubre los privilegios visibles sobre la tabla. |
| Unity Catalog · `g06_ops_entregas_admin` | `ALL PRIVILEGES` en el catálogo y heredado en Gold. El aprovisionamiento incorporó a Luis al grupo. | Luis mantiene las tablas y sus comentarios. |
| Catálogo y esquema `gold` · Ángel Tintaya Monroy | Figura como propietario de ambos. | Puede administrar sus permisos. La lectura efectiva de filas con su cuenta queda pendiente. |
| Job integrado y resultados del run | Luis figura como `Is Owner` y el grupo del workspace `Admins` con `Can Manage` heredado. Para consultar los resultados del run basta `Can View` sobre el Job. | El acceso personal del docente al Job y al run queda pendiente. Los permisos del Job se administran por separado de los grupos del producto en Unity Catalog. |

[Permisos de Gold](https://adb-7405606514929835.15.azuredatabricks.net/explore/data/g06_ops_entregas/gold/last_olist_retrasos_ruta_vendedor_mes?o=7405606514929835&activeTab=permissions) · [Job y permisos](https://adb-7405606514929835.15.azuredatabricks.net/jobs/850775041447231?o=7405606514929835)

## Criterios de publicación

Conciliar las cinco fuentes y sus claves entre Raw y Bronze. Silver debe conservar 99.441 pedidos únicos y 96.470 elegibles. Gold debe conciliar sus diez medidas con Silver por mes y ruta y conservar los grupos indeterminados. Validar el diccionario completo de ambas tablas en Unity Catalog.

En marzo de 2018 hubo 1.415 tardíos entre 8.556 entregados elegibles y se acumularon 17.116 días de atraso (12,10 por tardío). En SP → RJ hubo 306 tardíos entre 681 pedidos y 5.332 días de atraso. Entre los pedidos con una reseña, recibieron una o dos estrellas 964 de 1.375 tardíos y 741 de 7.015 puntuales. Los 68 pedidos sin reseña y los 98 con varias se conservan en los indicadores de entrega.
