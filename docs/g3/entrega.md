# Entrega final: rúbrica y evidencias

| Criterio (peso) | Dónde se cubre |
|---|---|
| Valor del Data Product (15%) | [data_product.md](data_product.md) |
| Diseño y Data Mesh (30%) | [arquitectura.md](arquitectura.md), contrato YAML |
| Comunicación (15%) | Presentación ejecutiva (≤10 slides) y técnica |
| Pipeline Medallion (20%) | `databricks/g3_spotify/notebooks/02_bronze` a `04_gold` |
| Calidad en Databricks (20%) | Job `g3_spotify_medallion`, catálogos `g03_mkt_spotify_intel` y `g03_aar_artist_scouting`, comentarios en Unity Catalog (`06_gobierno`) |

## Evidencias que faltan (se toman en el workspace)
- [ ] Captura de la ejecución exitosa del job
- [ ] Enlace al job en Databricks
- [ ] Captura del catálogo y del diccionario de datos en Catalog Explorer
- [ ] Captura del DAG `g3_spotify_ingesta` → `g3_spotify_medallion` en Airflow

## Presentación ejecutiva (Why – What – How – When, 10 slides)
1. Portada: empresa, grupo, data product
2. **Why:** 400 posiciones de ranking al día y ningún día recuperable
3. **Why:** qué gana el negocio
4. **What:** el producto: datos de entrada, tablas Gold y decisiones
5. **What:** ejemplo de decisión con `campaign_opportunities` (resultado real)
6. **How:** del archivo a la decisión, sin pasos manuales
7. **How:** 4 áreas, 3 data products y principios de Data Mesh
8. **How:** demo del job en Databricks
9. **When:** construido, operando y evolución
10. Cierre
