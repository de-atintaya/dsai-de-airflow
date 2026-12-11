# SoundWave Records: áreas, dominios y portafolio de data products

Sello musical independiente (empresa ficticia) que promociona artistas latinoamericanos y decide su inversión publicitaria con datos de Spotify.

## Áreas de la empresa y dominios de datos

| Área | Dominio de datos | Qué decide | Rol en el mesh |
|---|---|---|---|
| Marketing y Promoción | `marketing_analytics` | En qué artistas y países invertir publicidad | Productor y consumidor |
| A&R (Artistas y Repertorio) | `artistas_repertorio` | A qué artistas fichar o impulsar | Productor y consumidor |
| Finanzas | `finance` | Retorno de las campañas y regalías | Consumidor, futuro productor |
| Tecnología / Datos | `data_platform` | Qué herramientas comunes usan todos | Plataforma self-service (no produce data products de negocio) |

La plataforma común ya existe: Airflow, ADLS, Databricks, Unity Catalog y el contrato YAML como plantilla.

## Portafolio: 3 data products

| # | Data product | Dominio | Consumidores | Estado |
|---|---|---|---|---|
| 1 | **Spotify Market Intelligence** | marketing_analytics | Marketing, CDO, Artist Scouting Radar | **Implementado** (Bronze → Silver → Gold en Databricks, catálogo `g03_mkt_spotify_intel`) |
| 2 | **Artist Scouting Radar** | artistas_repertorio | A&R | **Implementado** (catálogo `g03_aar_artist_scouting`). Lee solo el Gold del #1; el roster del sello es una mejora futura |
| 3 | Campaign Performance | finance + marketing | Finanzas, Marketing, CDO | Diseñado. Cruza `campaign_opportunities` del #1 con gasto y regalías (datos internos) |

Por qué dos implementados y uno diseñado: la guía pide al menos un data product completo. Implementamos los dos que se pueden construir con los datos que tenemos; el tercero necesita gasto y regalías, que son datos internos de Finanzas.

Lo que demuestra Data Mesh: los productos #2 y #3 **consumen las tablas Gold del #1 por contrato** (el #2 ya lo hace), sin copiar el pipeline. El dominio dueño (Marketing) responde por la calidad y los cambios.

```mermaid
flowchart LR
    P1[1 · Spotify Market Intelligence<br/>marketing_analytics] --> P2[2 · Artist Scouting Radar<br/>artist_scouting]
    P1 --> P3[3 · Campaign Performance<br/>finance + marketing]
    X[(Roster del sello, mejora futura)] -.-> P2
    Y[(Gasto y regalías)] --> P3
```

## Why – What – How – When (a nivel portafolio)

| | Respuesta |
|---|---|
| **Why** | Las decisiones de inversión se toman tarde, a mano y sin histórico. Cada área armaría su propio Excel con números distintos |
| **What** | 3 data products por dominio; hoy 2 en producción, cada uno con su catálogo, contrato, SLOs y diccionario |
| **How** | Medallion en Databricks + Unity Catalog; Airflow como ingesta y disparador; contrato YAML que genera el diccionario de datos |
| **When** | Hoy: #1 y #2 funcionando. Siguiente: #3 al conectar gasto y regalías, y el roster en el #2 |
