-- =============================================================================
-- Esquemas Medallion del catálogo del Grupo 1.
-- El catálogo se crea (si no existe) desde el notebook 00_setup_catalogo con
--   CREATE CATALOG IF NOT EXISTS ${catalog}
-- porque en este metastore la sentencia exige una ubicación de almacenamiento y solo
-- debe ejecutarse cuando el catálogo realmente falta.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS ${catalog}.${bronze_schema}
COMMENT 'Capa Bronze: copia fiel de los CSV de medición (Clientes Libres y Maxímetros) de la zona Raw de ADLS Gen2, con metadatos de ingesta (_ingested_at, _source_file, fecha_carga).';

CREATE SCHEMA IF NOT EXISTS ${catalog}.${silver_schema}
COMMENT 'Capa Silver: lecturas de 15 minutos tipadas, validadas, deduplicadas y conformadas en un modelo dimensional (dim_suministro, fact_lectura_15min) más cuarentena y resultados de calidad.';

CREATE SCHEMA IF NOT EXISTS ${catalog}.${gold_schema}
COMMENT 'Capa Gold: solo vistas de consumo de los Data Products (consumo diario, máxima demanda y salud de telemetría), documentadas a nivel de vista y columna.';
