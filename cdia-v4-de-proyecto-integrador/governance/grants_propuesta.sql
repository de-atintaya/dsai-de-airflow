-- =============================================================================
-- PROPUESTA DE GOBIERNO DE ACCESO (RBAC) - Data Products G1
-- -----------------------------------------------------------------------------
-- Modelo del curso (Etapa 5 - Acceso gobernado): por cada Data Product, el equipo de
-- Data Platform crea tres grupos de cuenta (admin, writer, reader). El acceso se otorga
-- SOLO a través de esos grupos:
--   * admin / writer : miembros del dominio dueño (equipo G1 y owner de negocio).
--   * reader         : consumidores externos al dominio (solo vistas Gold).
-- Este script NO lo ejecuta el workflow: lo aplica Data Platform cuando crea los grupos
-- (requiere privilegios de administrador de cuenta / owner del catálogo).
-- =============================================================================

-- ---------- Lectura para consumidores (solo Gold, nunca Bronze/Silver) ----------
GRANT USE CATALOG ON CATALOG g1_catalog TO `g1_cmc_consumo_reader`;
GRANT USE SCHEMA ON SCHEMA g1_catalog.gold TO `g1_cmc_consumo_reader`;
GRANT SELECT ON TABLE g1_catalog.gold.dp_consumo_diario_suministro TO `g1_cmc_consumo_reader`;
GRANT SELECT ON TABLE g1_catalog.gold.dp_consumo_mensual_suministro TO `g1_cmc_consumo_reader`;

GRANT USE CATALOG ON CATALOG g1_catalog TO `g1_cmc_demanda_reader`;
GRANT USE SCHEMA ON SCHEMA g1_catalog.gold TO `g1_cmc_demanda_reader`;
GRANT SELECT ON TABLE g1_catalog.gold.dp_maxima_demanda_mensual TO `g1_cmc_demanda_reader`;
GRANT SELECT ON TABLE g1_catalog.gold.dp_alertas_maxima_demanda TO `g1_cmc_demanda_reader`;
GRANT SELECT ON TABLE g1_catalog.gold.dp_curva_carga_segmento TO `g1_cmc_demanda_reader`;

GRANT USE CATALOG ON CATALOG g1_catalog TO `g1_ops_telemetria_reader`;
GRANT USE SCHEMA ON SCHEMA g1_catalog.gold TO `g1_ops_telemetria_reader`;
GRANT SELECT ON TABLE g1_catalog.gold.dp_salud_telemetria_suministro TO `g1_ops_telemetria_reader`;
GRANT SELECT ON TABLE g1_catalog.gold.dp_salud_telemetria_resumen TO `g1_ops_telemetria_reader`;

-- ---------- Escritura para el equipo del dominio (pipeline y mantenimiento) ----------
GRANT USE CATALOG, USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON CATALOG g1_catalog TO `g1_cmc_consumo_writer`;
GRANT USE CATALOG, USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON CATALOG g1_catalog TO `g1_cmc_demanda_writer`;
GRANT USE CATALOG, USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON CATALOG g1_catalog TO `g1_ops_telemetria_writer`;

-- ---------- Protección de columnas identificatorias (column-level security) ----------
-- El código comercial del cliente solo se muestra a miembros del dominio Comercial;
-- el resto de consumidores ve un valor enmascarado (hash), suficiente para cruzar datos.
CREATE FUNCTION IF NOT EXISTS g1_catalog.silver.mask_codigo_cliente(codigo STRING)
  RETURNS STRING
  COMMENT 'Enmascara el código comercial del cliente salvo para miembros del dominio Comercial (g1_cmc_*_writer).'
  RETURN CASE
    WHEN is_account_group_member('g1_cmc_consumo_writer') OR is_account_group_member('g1_cmc_demanda_writer') THEN codigo
    ELSE sha2(codigo, 256)
  END;

ALTER TABLE g1_catalog.silver.dim_suministro ALTER COLUMN codigo_cliente SET MASK g1_catalog.silver.mask_codigo_cliente;
