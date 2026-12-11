# Pull request: `g5_consolidar_plantas`

Quien abre este PR no aprueba su propio cambio. Otro integrante revisa el código y el resultado de CI antes de mezclar a `develop`.

## Qué cambia

<!-- Qué tarea del DAG se toca y por qué. -->

## Contrato de la carga

- **DAG ID:** `g5_consolidar_plantas`
- **Schedule:** `0 7 * * *` (07:00, America/Lima)
- **Origen:** CSV de las 12 plantas en el servidor central
- **Destino:** contenedor `datalake`, blob `raw/airflow/G5/ensayos_resistencia_consolidado_YYYYMMDD.csv`
- **Conexión:** `utec_blob_storage` (la clave vive en Airflow, no en el código)

## Checklist

- [ ] CI en verde: sintaxis, flake8, pytest, nombres `g5_`, bandit y safety
- [ ] El consolidado sigue en 1 030 filas y 12 plantas
- [ ] No se agregaron claves, cadenas de conexión ni `|| true` al workflow
- [ ] Otro integrante revisó el diff
