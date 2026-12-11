# Medallion en Databricks (G3)

```
notebooks/
  00_config.py         parámetros y funciones comunes
  01_setup_catalog.py  esquemas bronze / silver / gold en los dos catálogos (los crea el docente)
  02_bronze.py         COPY INTO desde ADLS Raw + reconciliación con el registro de Airflow
  03_silver.py         tipos, reglas de calidad, duplicados, tablas *_rechazados
  04_gold.py           producto 1: 3 tablas Gold + controles de calidad
  05_scouting_radar.py producto 2: artist_scouting_radar, lee solo el Gold del producto 1
  06_gobierno.py       diccionario, tags y permisos de los dos productos desde sus contratos
contracts/             un contrato YAML por data product
databricks.yml         job g3_spotify_medallion (Asset Bundle)
```

## Desplegar
1. En `databricks.yml` poner la URL del workspace.
2. `databricks bundle deploy --var storage_account=<cuenta>` y luego `databricks bundle run g3_spotify_medallion`.
   Sin CLI: importar la carpeta `notebooks/` (Git folder) y crear el job en Workflows con las 6 tareas en orden y los parámetros `catalog`, `catalog_aar` y `storage_account`.
3. Si el workspace no tiene external location para el contenedor, pasar el parámetro `secret` (`scope/clave` con la access key).
4. Los permisos se aplican en `06_gobierno` (`aplicar_grants = true` por defecto). Los grupos los crea la solicitud de data products del docente.

## Catálogos
| Producto | Catálogo |
|---|---|
| 1 · Spotify Market Intelligence | `g03_mkt_spotify_intel` |
| 2 · Artist Scouting Radar | `g03_aar_artist_scouting` |
