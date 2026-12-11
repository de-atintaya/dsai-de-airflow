# Arquitectura y gobierno – Spotify Market Intelligence

## Flujo de punta a punta (sin cargas manuales)

```mermaid
flowchart LR
    A[data/g3/incoming<br/>servidor simulado] --> B[Airflow<br/>g3_spotify_ingesta]
    B -->|valida, deduplica, carga| C[(ADLS<br/>raw/airflow/G3)]
    B -->|TriggerDagRun| D[Airflow<br/>g3_spotify_medallion]
    D -->|run-now| E[Databricks Job<br/>g3_spotify_medallion]
    C --> E
    subgraph UC1[Producto 1 · catálogo g03_mkt_spotify_intel]
      F[bronze<br/>charts · tracks · artists · registro_cargas] --> G[silver<br/>charts · tracks · artists<br/>*_rechazados · dq_log] --> H[gold<br/>campaign_opportunities<br/>artist_country_daily<br/>track_longevity]
    end
    subgraph UC2[Producto 2 · catálogo g03_aar_artist_scouting]
      J[gold<br/>artist_scouting_radar]
    end
    E --> UC1
    H -->|solo lee el Gold, por contrato| J
    H --> I[Marketing · CDO]
    J --> K[A&R]
```

Airflow carga el Raw y, al terminar, dispara el job de Databricks. Bronze lee directo de ADLS: no se sube ningún archivo a Databricks a mano.

## Capas

| Capa | Qué contiene | Decisión |
|---|---|---|
| Bronze | Copia del Raw, todo texto, con `_source_file` y `_ingested_at` | `COPY INTO` es idempotente. Se reconcilia contra el `registro_cargas` de Airflow |
| Silver | Tipos correctos, `country` vacío = `GLOBAL`, artistas en lista, géneros en arreglo, sin duplicados | Lo que rompe una regla va a `*_rechazados` con su motivo, no se pierde |
| Gold | 3 tablas en el producto 1 y 1 tabla en el producto 2 | Falla el job si se rompe una llave o un rango |

Reglas de Silver (charts): `spotify_id` presente, `daily_rank` 1–50, `snapshot_date` válida e igual a la fecha del archivo. Ejemplo real: `charts_2025-06-13.csv` trae filas con fecha 2025-06-09 y queda rechazado.

## Data Mesh

| Principio | Cómo se aplica |
|---|---|
| Dominio | `marketing_analytics` es dueño del producto 1 y `artistas_repertorio` del producto 2: cada uno con su catálogo, sus reglas y sus tablas Gold |
| Data as a product | Cada catálogo es un producto (`g03_mkt_spotify_intel` y `g03_aar_artist_scouting`) con su contrato, dueño, SLOs, diccionario y esquema de consumo |
| Plataforma self-service | Airflow + Databricks Job + Unity Catalog; el job se despliega con un bundle (`databricks.yml`) |
| Gobierno federado | Reglas de calidad y permisos por catálogo con los grupos reader/writer/admin de cada producto y acceso por capa declarado en el contrato. El producto 2 consume el Gold del 1 sin copiar el pipeline |

## Gobierno

Los grupos los crea la plataforma del docente al aprobar la solicitud de cada data product.

| Producto | Capa | Owner | Acceso |
|---|---|---|---|
| 1 · `g03_mkt_spotify_intel` | Bronze / Silver | Equipo de datos G3 | `g03_mkt_spotify_intel_writer` |
| 1 · `g03_mkt_spotify_intel` | Gold | Dominio Marketing Analytics | `g03_mkt_spotify_intel_reader` (solo lectura) |
| 2 · `g03_aar_artist_scouting` | Gold | Dominio A&R | `g03_aar_artist_scouting_reader` (solo lectura) |

Trazabilidad: Gold → Silver → Bronze (`_source_file`) → `registro_cargas` → archivo en `incoming/`. El linaje de tablas lo muestra Unity Catalog.

## Limitaciones conocidas
- `charts` no trae id de artista: el perfil (seguidores, géneros) se cruza por nombre y cubre solo parte de los artistas (`has_artist_profile`).
- Con pocos días de histórico, `momentum` compara el último día contra pocos días previos.
- Silver se reconstruye completo en cada corrida. Con más volumen conviene `MERGE` incremental.
