# Data Product: Spotify Market Intelligence

**Dominio:** marketing_analytics ([portafolio y áreas](empresa_y_dominios.md)) · **Owner:** Grupo 3 · **Contrato:** [`spotify_market_intelligence.yaml`](../../databricks/g3_spotify/contracts/spotify_market_intelligence.yaml)

## Valor
- **Problema:** SoundWave Records decide en qué artistas y países invertir publicidad mirando rankings a mano. Las decisiones llegan tarde y un día sin descargar es un dato perdido.
- **Consumidores:** Marketing (campañas por país), A&R (artistas en alza), CDO (seguimiento).
- **Decisiones que facilita:** en qué país lanzar campaña, a qué artista empujar hoy y cuánto dura una canción en el Top 50.
- **Origen:** rankings diarios (Kaggle) → carpeta local → Airflow → ADLS Raw.

## Esquema de consumo (`g03_mkt_spotify_intel.gold`)

| Tabla | Pregunta que responde |
|---|---|
| `campaign_opportunities` | ¿Dónde conviene invertir hoy? (score y prioridad por artista y país) |
| `artist_country_daily` | ¿Cómo evoluciona cada artista en cada país? |
| `track_longevity` | ¿Cuánto se mantiene una canción en el Top 50? |

```sql
SELECT country, artist, score, priority
FROM g03_mkt_spotify_intel.gold.campaign_opportunities
WHERE priority = 'Alta' ORDER BY score DESC;
```

El producto 2, **Artist Scouting Radar** (`g03_aar_artist_scouting.gold.artist_scouting_radar`), se construye solo con este Gold. Su contrato es [`artist_scouting_radar.yaml`](../../databricks/g3_spotify/contracts/artist_scouting_radar.yaml).

## SLOs
Datos del día en Gold antes de las 08:00 (Lima) · ranking diario completo · filas rechazadas visibles en `silver.*_rechazados` y `silver.dq_log`.
