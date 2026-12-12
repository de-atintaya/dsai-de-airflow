"""Guion de la presentación ejecutiva (6 minutos, un solo expositor).

Fuente única del guion: build_presentations.py lo coloca en las notas de cada diapositiva y
build_documentos.py lo publica como documento (Markdown y Word). Las cifras salen de kpis.json.
"""


def n(x):
    return f"{int(round(float(x))):,}"


def guion(D):
    """Lista de diapositivas: número, título, duración en segundos, idea clave y texto hablado."""
    dias_con_alerta = [d for d in D.alertas_dia if d[1] > 0]
    alertas_por_dia = round(sum(d[1] for d in dias_con_alerta) / len(dias_con_alerta)) if dias_con_alerta else 0
    top = sorted(D.recalif_tarifa, key=lambda t: -t[1])[:2]
    return [
        {"n": 1, "titulo": "Portada", "seg": 20,
         "idea": "Presentarse y nombrar el producto.",
         "texto": "Buenas tardes. Soy [nombre del expositor] y hablo en nombre del Grupo 1. Les presentamos «Visibilidad diaria "
                  "de grandes clientes»: cómo Luz del Sur puede enterarse a tiempo de lo que pasa con los clientes que más "
                  "energía consumen, usando datos que ya tiene."},
        {"n": 2, "titulo": "Gancho", "seg": 35,
         "idea": "El contraste: el medidor mide cada 15 minutos, pero se mira al facturar.",
         "texto": "Empiezo con una pregunta: ¿cuánto tarda hoy la empresa en ver un problema de un gran cliente? Cada medidor "
                  "envía una lectura cada quince minutos. Pero esa información se revisa, en la práctica, recién al facturar: "
                  f"hasta un mes después. Solo en marzo de 2025 fueron {D.total_lecturas / 1e6:.0f} millones de lecturas de "
                  f"{n(D.total_sum)} grandes clientes. El dato existe; lo que falta es convertirlo en decisiones a tiempo."},
        {"n": 3, "titulo": "El problema de negocio", "seg": 45,
         "idea": "No hay visibilidad oportuna. Cuatro síntomas medidos con un solo mes de datos.",
         "texto": "Ese es el problema de negocio: no hay visibilidad oportuna del consumo, la demanda y la medición de los "
                  f"grandes clientes. Con un solo mes de datos encontramos cuatro síntomas. Uno: {n(D.mx_atencion)} medidores "
                  "con maxímetro, casi uno de cada tres, no comunican, no registran consumo o tienen huecos. Dos: "
                  f"{n(D.recalif)} clientes cuya demanda medida no coincide con la calificación tarifaria declarada. Tres: "
                  f"{n(D.dias_alta)} días con cambios bruscos de consumo que nadie vio a tiempo. Y cuatro: la información "
                  "llega en dos fuentes con formatos distintos."},
        {"n": 4, "titulo": "Nuestra propuesta", "seg": 45,
         "idea": "Tres Data Products, uno por decisión, cada uno con su consumidor.",
         "texto": "Nuestra propuesta une ambas fuentes en una sola plataforma y entrega tres productos de datos, uno por "
                  "decisión. El primero, Consumo Diario, lo usan los ejecutivos de cuenta para saber a quién llamar hoy. "
                  "El segundo, Máxima Demanda, lo usa Gestión Tarifaria para decidir qué tarifas revisar. El tercero, Salud "
                  "de la Telemetría, lo usa el área de Medición para decidir qué medidor visitar primero. Cada producto "
                  "tiene un dueño en el negocio, un contrato y un nivel de servicio."},
        {"n": 5, "titulo": "Valor generado", "seg": 40,
         "idea": "Beneficios esperados, dimensionados con datos reales; el impacto en soles se mide en el piloto.",
         "texto": f"¿Qué gana la empresa? Más ingreso por potencia, al corregir {n(D.recalif)} tarifas. Menos energía sin "
                  f"facturar, al reparar primero los {n(D.prio1)} medidores urgentes. Clientes atendidos antes de que "
                  "reclamen, gracias a las alertas de consumo. Y, sobre todo, detectar en días lo que hoy se ve al facturar. "
                  "Son beneficios esperados: el impacto en soles lo mediremos en un piloto con cada área."},
        {"n": 6, "titulo": "Construcción del Data Product", "seg": 40,
         "idea": "Del archivo al tablero en pasos automáticos; Data Mesh: cada dominio es dueño de su producto.",
         "texto": "¿Cómo se construye? Los archivos de medición llegan cada semana y Airflow los deposita automáticamente "
                  "en el Data Lake de Azure. En Databricks pasan por tres capas: una copia fiel, una versión limpia y "
                  "unificada, y la capa final, donde se publican los tres productos. Sobre esa base aplicamos Data Mesh: "
                  "cada dominio del negocio es dueño de su producto y la plataforma aplica las mismas reglas de calidad y "
                  "gobierno para todos."},
        {"n": 7, "titulo": "Integración de datos", "seg": 30,
         "idea": "Dos fuentes distintas, un solo modelo: todas las áreas usan las mismas cifras.",
         "texto": "Así se integran las fuentes. Clientes Libres y Maxímetros llegan con formatos y horarios distintos. Los "
                  f"unificamos en un solo modelo: un registro por suministro, {D.total_lecturas / 1e6:.0f} millones de lecturas "
                  "con la hora normalizada y un consumo diario por cliente. De ese modelo único salen los tres productos; "
                  "así todas las áreas trabajan con las mismas cifras."},
        {"n": 8, "titulo": "Tablero", "seg": 45,
         "idea": "Tres preguntas, tres respuestas accionables.",
         "texto": "Y así lo ve el usuario final. El tablero responde tres preguntas. ¿A quién llamar hoy? Cada día aparecen "
                  f"alrededor de {n(alertas_por_dia)} clientes con un desvío fuerte de consumo. ¿Qué tarifa revisar? Las "
                  f"{n(D.recalif)} posibles recalificaciones, concentradas en las tarifas {top[0][0]} y {top[1][0]}. ¿Qué "
                  "medidor visitar primero? La lista priorizada: primero los que no comunican o no registran consumo."},
        {"n": 9, "titulo": "Roadmap", "seg": 30,
         "idea": "Hecho, actual y próximos pasos con fecha.",
         "texto": "¿Dónde estamos? En octubre automatizamos la ingesta; hoy los tres productos, la calidad y el tablero "
                  "están funcionando. El próximo trimestre pasamos a producción: el proceso correrá solo al llegar cada "
                  "archivo y cada área tendrá su propio acceso. Después sumaremos doce meses de historia y un pronóstico "
                  "de demanda."},
        {"n": 10, "titulo": "Cierre", "seg": 20,
         "idea": "Mensaje final y las dos decisiones que pedimos.",
         "texto": "En resumen: los datos ya existen y nuestra solución permite ver en días lo que hoy se ve al facturar. "
                  "Para avanzar pedimos dos decisiones: nombrar a los dueños de los tres dominios y aprobar el paso a "
                  "producción. Muchas gracias."},
    ]


PREGUNTAS = [
    ("¿Qué tan confiables son estas cifras?",
     "Cada ejecución evalúa {reglas} reglas de calidad y deja el resultado en una tabla; la última terminó con 0 errores. "
     "Las lecturas inválidas no se pierden: van a cuarentena con su motivo."),
    ("¿La recalificación tarifaria ya está confirmada?",
     "No: es una estimación con la medición real. La regla se validará con Gestión Tarifaria antes de usarla para facturar."),
    ("¿Por qué el tablero está en Databricks y no en Power BI?",
     "Vive junto a los datos y respeta los permisos de Unity Catalog. Power BI puede conectarse a las mismas vistas mediante el SQL Warehouse."),
    ("¿Qué se necesita para pasar a producción?",
     "Nombrar a los owners de dominio, crear los grupos de acceso y activar el disparo automático al llegar cada archivo. "
     "La configuración de producción ya está escrita en el repositorio."),
    ("¿Cada cuánto se actualiza?",
     "Hoy, cada vez que llegan archivos (envío semanal). El nivel de servicio comprometido es de 8 días como máximo."),
]
