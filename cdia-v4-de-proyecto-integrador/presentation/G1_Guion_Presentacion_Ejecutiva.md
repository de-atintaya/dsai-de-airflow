# Guion · Presentación ejecutiva

**Proyecto Integrador · Grupo 1 (AJREAR)** · Visibilidad diaria de grandes clientes · Luz del Sur

Un expositor · 10 diapositivas · duración objetivo **5:50 min** (límite: 6:00). El mismo texto está en las notas del orador de `G1_Presentacion_Ejecutiva.pptx`.

## Tiempos

| # | Diapositiva | Seg. | Min. | Idea central |
|---|---|---|---|---|
| 1 | Portada | 20 | 0:20 | Presentarse y nombrar el producto. |
| 2 | Gancho | 35 | 0:55 | El contraste: el medidor mide cada 15 minutos, pero se mira al facturar. |
| 3 | El problema de negocio | 45 | 1:40 | No hay visibilidad oportuna. Cuatro síntomas medidos con un solo mes de datos. |
| 4 | Nuestra propuesta | 45 | 2:25 | Tres Data Products, uno por decisión, cada uno con su consumidor. |
| 5 | Valor generado | 40 | 3:05 | Beneficios esperados, dimensionados con datos reales; el impacto en soles se mide en el piloto. |
| 6 | Construcción del Data Product | 40 | 3:45 | Del archivo al tablero en pasos automáticos; Data Mesh: cada dominio es dueño de su producto. |
| 7 | Integración de datos | 30 | 4:15 | Dos fuentes distintas, un solo modelo: todas las áreas usan las mismas cifras. |
| 8 | Tablero | 45 | 5:00 | Tres preguntas, tres respuestas accionables. |
| 9 | Roadmap | 30 | 5:30 | Hecho, actual y próximos pasos con fecha. |
| 10 | Cierre | 20 | 5:50 | Mensaje final y las dos decisiones que pedimos. |

## Texto hablado

### 1. Portada · 20 s

**Idea:** Presentarse y nombrar el producto.

Buenas tardes. Soy [nombre del expositor] y hablo en nombre del Grupo 1. Les presentamos «Visibilidad diaria de grandes clientes»: cómo Luz del Sur puede enterarse a tiempo de lo que pasa con los clientes que más energía consumen, usando datos que ya tiene.

### 2. Gancho · 35 s

**Idea:** El contraste: el medidor mide cada 15 minutos, pero se mira al facturar.

Empiezo con una pregunta: ¿cuánto tarda hoy la empresa en ver un problema de un gran cliente? Cada medidor envía una lectura cada quince minutos. Pero esa información se revisa, en la práctica, recién al facturar: hasta un mes después. Solo en marzo de 2025 fueron 14 millones de lecturas de 4,927 grandes clientes. El dato existe; lo que falta es convertirlo en decisiones a tiempo.

### 3. El problema de negocio · 45 s

**Idea:** No hay visibilidad oportuna. Cuatro síntomas medidos con un solo mes de datos.

Ese es el problema de negocio: no hay visibilidad oportuna del consumo, la demanda y la medición de los grandes clientes. Con un solo mes de datos encontramos cuatro síntomas. Uno: 1,181 medidores con maxímetro, casi uno de cada tres, no comunican, no registran consumo o tienen huecos. Dos: 177 clientes cuya demanda medida no coincide con la calificación tarifaria declarada. Tres: 5,129 días con cambios bruscos de consumo que nadie vio a tiempo. Y cuatro: la información llega en dos fuentes con formatos distintos.

### 4. Nuestra propuesta · 45 s

**Idea:** Tres Data Products, uno por decisión, cada uno con su consumidor.

Nuestra propuesta une ambas fuentes en una sola plataforma y entrega tres productos de datos, uno por decisión. El primero, Consumo Diario, lo usan los ejecutivos de cuenta para saber a quién llamar hoy. El segundo, Máxima Demanda, lo usa Gestión Tarifaria para decidir qué tarifas revisar. El tercero, Salud de la Telemetría, lo usa el área de Medición para decidir qué medidor visitar primero. Cada producto tiene un dueño en el negocio, un contrato y un nivel de servicio.

### 5. Valor generado · 40 s

**Idea:** Beneficios esperados, dimensionados con datos reales; el impacto en soles se mide en el piloto.

¿Qué gana la empresa? Más ingreso por potencia, al corregir 177 tarifas. Menos energía sin facturar, al reparar primero los 809 medidores urgentes. Clientes atendidos antes de que reclamen, gracias a las alertas de consumo. Y, sobre todo, detectar en días lo que hoy se ve al facturar. Son beneficios esperados: el impacto en soles lo mediremos en un piloto con cada área.

### 6. Construcción del Data Product · 40 s

**Idea:** Del archivo al tablero en pasos automáticos; Data Mesh: cada dominio es dueño de su producto.

¿Cómo se construye? Los archivos de medición llegan cada semana y Airflow los deposita automáticamente en el Data Lake de Azure. En Databricks pasan por tres capas: una copia fiel, una versión limpia y unificada, y la capa final, donde se publican los tres productos. Sobre esa base aplicamos Data Mesh: cada dominio del negocio es dueño de su producto y la plataforma aplica las mismas reglas de calidad y gobierno para todos.

### 7. Integración de datos · 30 s

**Idea:** Dos fuentes distintas, un solo modelo: todas las áreas usan las mismas cifras.

Así se integran las fuentes. Clientes Libres y Maxímetros llegan con formatos y horarios distintos. Los unificamos en un solo modelo: un registro por suministro, 14 millones de lecturas con la hora normalizada y un consumo diario por cliente. De ese modelo único salen los tres productos; así todas las áreas trabajan con las mismas cifras.

### 8. Tablero · 45 s

**Idea:** Tres preguntas, tres respuestas accionables.

Y así lo ve el usuario final. El tablero responde tres preguntas. ¿A quién llamar hoy? Cada día aparecen alrededor de 302 clientes con un desvío fuerte de consumo. ¿Qué tarifa revisar? Las 177 posibles recalificaciones, concentradas en las tarifas BT4 y BT3. ¿Qué medidor visitar primero? La lista priorizada: primero los que no comunican o no registran consumo.

### 9. Roadmap · 30 s

**Idea:** Hecho, actual y próximos pasos con fecha.

¿Dónde estamos? En octubre automatizamos la ingesta; hoy los tres productos, la calidad y el tablero están funcionando. El próximo trimestre pasamos a producción: el proceso correrá solo al llegar cada archivo y cada área tendrá su propio acceso. Después sumaremos doce meses de historia y un pronóstico de demanda.

### 10. Cierre · 20 s

**Idea:** Mensaje final y las dos decisiones que pedimos.

En resumen: los datos ya existen y nuestra solución permite ver en días lo que hoy se ve al facturar. Para avanzar pedimos dos decisiones: nombrar a los dueños de los tres dominios y aprobar el paso a producción. Muchas gracias.

## Cifras que conviene recordar

- **14 millones** de lecturas de 15 minutos en un mes; **4,927** grandes clientes (Clientes Libres 1,085 · Maxímetros 3,842).
- **1,181** maxímetros con fallas de medición (30.7 %); **809** en prioridad 1.
- **177** posibles recalificaciones tarifarias de 2,908 suministros calificables.
- **5,129** días-suministro con desvío de consumo ALTO (≥ 50 %).
- Calidad: **128** reglas por ejecución; última ejecución con **0** errores.

## Recomendaciones para la exposición

- Ensayar con cronómetro: si el ensayo pasa de 5:45, recortar las diapositivas 6 y 7, nunca el cierre.
- Hablar de decisiones y personas (a quién llamar, qué tarifa, qué medidor), no de tablas ni capas técnicas.
- En el tablero, señalar una barra concreta de cada gráfico: el público recuerda el ejemplo, no el promedio.
- Decir "estimado" cada vez que se mencione la recalificación o el impacto económico.
- Terminar con la decisión que se pide y quedarse en la diapositiva de cierre durante las preguntas.

## Preguntas probables

- **¿Qué tan confiables son estas cifras?** Cada ejecución evalúa 128 reglas de calidad y deja el resultado en una tabla; la última terminó con 0 errores. Las lecturas inválidas no se pierden: van a cuarentena con su motivo.
- **¿La recalificación tarifaria ya está confirmada?** No: es una estimación con la medición real. La regla se validará con Gestión Tarifaria antes de usarla para facturar.
- **¿Por qué el tablero está en Databricks y no en Power BI?** Vive junto a los datos y respeta los permisos de Unity Catalog. Power BI puede conectarse a las mismas vistas mediante el SQL Warehouse.
- **¿Qué se necesita para pasar a producción?** Nombrar a los owners de dominio, crear los grupos de acceso y activar el disparo automático al llegar cada archivo. La configuración de producción ya está escrita en el repositorio.
- **¿Cada cuánto se actualiza?** Hoy, cada vez que llegan archivos (envío semanal). El nivel de servicio comprometido es de 8 días como máximo.
