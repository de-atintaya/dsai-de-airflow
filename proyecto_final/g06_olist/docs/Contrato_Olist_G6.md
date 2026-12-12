# Contrato del data product de entregas de Olist

**Versión funcional 1 · Gobierno revisado el 11 de diciembre de 2026**

| Campo | Acuerdo |
|---|---|
| Producto y dominio | `g06_ops_entregas` · Operaciones. Permite priorizar investigaciones de retrasos por destino, ruta y vendedor. |
| Responsable técnico | Luis Alberto Santos Tito, único integrante de G06. Mantiene los notebooks, el Job, los controles y el diccionario. Contacto: `luis.santos@utec.edu.pe`. |
| Responsable funcional en el caso de negocio | Logística define la promesa, las exclusiones y la investigación que corresponde a cada señal. |
| Consumidor | El analista de Operaciones revisa mensualmente los pedidos por mes prometido. Las tres consultas SQL de `03_gold_olist` permiten pasar de destino a ruta y de ruta a vendedor. |
| Cobertura y publicación | Histórico fijo de 2016–2018. El Job `g06_ops_entregas_olist` ejecuta una recarga completa a demanda en `DSAI's Cluster`. |
| Interfaz publicada | `g06_ops_entregas.gold.last_olist_retrasos_ruta_vendedor_mes`. Dimensiones: `mes_prometido`, `origen`, `destino`, `vendedor_o_categoria`. Conteos: `entregados_elegibles`, `tardios`, `traspaso_dentro`, `traspaso_posterior`, `sin_evidencia`. |

## Reglas de cálculo y consumo

| Criterio operativo | Regla para el consumidor |
|---|---|
| 1. Cantidad de pedidos tardíos | Contar una vez cada pedido entregado cuyo día de entrega al cliente sea posterior al prometido. El conteo indica dónde se concentran los incumplimientos. |
| 2. Tasa de tardanza | Dividir tardíos entre entregados elegibles y multiplicar por 100. Mostrar siempre el denominador. Para agrupar vendedores o rutas, sumar primero los conteos. Con cero elegibles, la tasa queda nula. |
| 3. Señal de traspaso al transportista | Para cada tardío, clasificar el traspaso como **dentro del plazo** (incluye el día límite), **posterior al plazo** o **sin evidencia suficiente**. La primera señal orienta la revisión de tránsito y promesa. La segunda orienta la revisión de preparación y recojo. Para la tercera, conservar el pedido en el total y registrar qué evidencia falta. |

| Elemento | Definición verificable |
|---|---|
| Cuatro fuentes del parcial | Pedidos aporta promesa, entrega al cliente y traspaso al transportista. Clientes aporta el estado de destino vía `customer_id`. Ítems aporta `seller_id` y `shipping_limit_date`. Vendedores aporta ciudad y estado del vendedor vía `seller_id`. La ruta dirigida usa `seller_state` como origen aproximado y `customer_state` como destino. El histórico identifica el domicilio registrado del vendedor; el almacén real de salida es desconocido. SP → RJ y RJ → SP son rutas distintas. SP → SP también es una ruta válida. |
| Grano y cobertura | Una fila por pedido en Silver. Resumir los ítems por pedido antes del cruce. Asignar el vendedor cuando todos los ítems identifican al mismo vendedor. Conservar los casos multivendedor y los que carecen de vendedor en categorías separadas. Asignar origen indeterminado a ambos, incluso si varios vendedores comparten estado, para mantener una regla auditable a nivel de pedido. Para un vendedor único sin estado válido conservar su identificador y marcar origen indeterminado. Si falta el estado del cliente, conservar el pedido con destino indeterminado. Cada pedido elegible contribuye una sola vez. En marzo hubo 67 pedidos multivendedor entre los 8.556 elegibles. |
| Entrega tardía | Entregados con fecha real y prometida válidas. Comparar días calendario bajo la misma convención horaria. Es tardío si el día de entrega al cliente supera el prometido. La misma regla se aplica a todas las rutas. Agrupar por mes prometido. Mostrar descartes por motivo y conservar destinos desconocidos. |
| Señal de despacho | Solo para un pedido tardío de vendedor único. Comparar el día de `order_delivered_carrier_date` con el de `shipping_limit_date`. Clasificar «traspaso dentro del plazo», «traspaso posterior al plazo» o «sin evidencia suficiente». Usar esta última si falta información, los límites de los ítems difieren en día o la secuencia temporal es incoherente. El traspaso está registrado a nivel de pedido. |
| Producto Gold | Tabla Delta publicada en `g06_ops_entregas.gold.last_olist_retrasos_ruta_vendedor_mes`. Una fila por mes prometido, estado de origen aproximado, estado de destino y vendedor o categoría de asignación. Guardar el total de entregados elegibles, el total de tardíos y los conteos de tardíos en las tres categorías de traspaso. Las consultas agregan esta misma tabla para pasar de destino a ruta y de ruta a vendedor. Calcular tasas a partir de sumas. |
| Priorización | Ordenar los estados por número de tardíos y mostrar su tasa y volumen. Dentro del destino, ordenar rutas por tardíos y contrastar sus tasas. Dentro de la ruta, ordenar vendedores por tardíos con tasa y denominador visibles. Mostrar los casos indeterminados al conciliar y señalar su volumen por separado al seleccionar rutas conocidas. |
| Consumo y control | Operaciones ve origen aproximado, destino, vendedor, volumen, tasa y distribución de señales. El equipo productor audita la secuencia de fechas desde Silver. El consumidor operativo consulta Gold. Unicidad de pedido en Silver y de la clave compuesta en Gold. Los conteos por vendedor o categoría deben sumar el total de su ruta y los conteos por ruta el total de su destino, incluidos los indeterminados. En cada nivel, cada tardío debe tener una señal o una razón de indeterminación. |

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

## Criterios de publicación y evidencia

1. Bronze conserva las filas y claves de los cuatro CSV de Azure Raw.
2. Silver publica una fila por pedido, conserva los multivendedor con origen indeterminado y concilia elegibles y excluidos.
3. Gold concilia los conteos con Silver. Las tres señales de traspaso suman el total de tardíos. En marzo de 2018 hubo **8.556 elegibles y 1.415 tardíos (16,54 %)**. Entre los tardíos, hubo 1.208 traspasos dentro del plazo, 204 posteriores y 3 sin evidencia suficiente.
4. La publicación se acredita con el run exitoso y los controles de los notebooks. Unity Catalog conserva el diccionario y el linaje de las cuatro tablas Bronze hacia Silver y Gold.

[Diagrama de arquitectura](Arquitectura_Olist_G6.svg) · [Linaje verificado](../evidencias/Linaje_Olist_G6_Bronze_Silver_Gold.jpg) · [Resultados de Gold del run validado](https://adb-7405606514929835.15.azuredatabricks.net/jobs/850775041447231/runs/346247899659112/results-only?o=7405606514929835)
