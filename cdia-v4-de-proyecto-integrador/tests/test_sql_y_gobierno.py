"""Pruebas locales (sin Databricks) del runner SQL y del gobierno estático del DDL.

Ejecutar desde la raíz del repositorio:
    python -m unittest discover -s tests -v
"""

import glob
import os
import re
import sys
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "src"))

from g1lds import sql_runner  # noqa: E402

PARAMS = {"catalog": "g1_catalog", "bronze_schema": "bronze", "silver_schema": "silver", "gold_schema": "gold"}
SQL_FILES = sorted(glob.glob(os.path.join(ROOT, "src", "sql", "**", "*.sql"), recursive=True))


def statements(path):
    with open(path, encoding="utf-8") as fh:
        return sql_runner.split_statements(sql_runner.render(fh.read(), PARAMS))


class TestSqlRunner(unittest.TestCase):
    def test_split_respeta_literales_y_comentarios(self):
        sql = "-- comentario; con punto y coma\nSELECT 'a;b' AS x;\n/* bloque ; */ SELECT 2;"
        self.assertEqual(sql_runner.split_statements(sql), ["SELECT 'a;b' AS x", "SELECT 2"])

    def test_split_comilla_escapada(self):
        self.assertEqual(sql_runner.split_statements("SELECT 'it''s; ok'; SELECT 1"), ["SELECT 'it''s; ok'", "SELECT 1"])

    def test_render_falla_si_falta_parametro(self):
        with self.assertRaises(KeyError):
            sql_runner.render("SELECT * FROM ${catalog}.${otro}.t", PARAMS)

    def test_parse_table_comments(self):
        ddl = (
            "CREATE TABLE IF NOT EXISTS c.s.t (\n"
            "  a BIGINT NOT NULL COMMENT 'Clave',\n"
            "  b ARRAY<STRING> COMMENT 'Lista',\n"
            "  c DECIMAL(18,4) COMMENT 'Monto'\n"
            ")\nCOMMENT 'Tabla de prueba'\nTBLPROPERTIES ('x' = 'y')"
        )
        tabla, comentario, columnas = sql_runner.parse_table_comments(ddl)
        self.assertEqual(tabla, "c.s.t")
        self.assertEqual(comentario, "Tabla de prueba")
        self.assertEqual(columnas, {"a": "Clave", "b": "Lista", "c": "Monto"})


class TestGobiernoEstatico(unittest.TestCase):
    """Las mismas reglas que valida el workflow, pero sobre el código antes de desplegar."""

    def test_hay_scripts_sql(self):
        self.assertTrue(SQL_FILES)

    def test_tablas_bronze_silver_documentadas(self):
        for path in SQL_FILES:
            for stmt in statements(path):
                if not re.match(r"CREATE\s+TABLE", stmt, re.IGNORECASE):
                    continue
                tabla, comentario, columnas = sql_runner.parse_table_comments(stmt)
                definiciones = [
                    linea for linea in stmt.splitlines()[1:]
                    if re.match(r"^\s+[A-Za-z_]\w*\s+[A-Z]", linea) and not linea.strip().startswith(("COMMENT", "CLUSTER", "TBLPROPERTIES"))
                ]
                with self.subTest(tabla=tabla):
                    self.assertTrue(comentario, f"{tabla} sin COMMENT de tabla")
                    self.assertEqual(len(columnas), len(definiciones), f"{tabla}: hay columnas sin COMMENT")

    def test_gold_solo_vistas_documentadas(self):
        for path in [p for p in SQL_FILES if os.sep + "gold" + os.sep in p]:
            for stmt in statements(path):
                with self.subTest(archivo=os.path.basename(path), sentencia=stmt[:60]):
                    self.assertRegex(stmt, r"^CREATE\s+OR\s+REPLACE\s+VIEW", "Gold solo admite vistas")
                    cabecera = stmt.split("\nAS\n", 1)[0]
                    columnas = re.findall(r"^\s+(\w+)\s+COMMENT\s+'", cabecera, re.MULTILINE)
                    lineas_columna = re.findall(r"^\s+\w+(?:\s+COMMENT\s+'.*')?,?$", cabecera.split("(", 1)[1].rsplit(")", 1)[0], re.MULTILINE)
                    self.assertTrue(columnas, "La vista debe declarar su lista de columnas con COMMENT")
                    self.assertEqual(len(columnas), len(lineas_columna), "Todas las columnas de la vista requieren COMMENT")
                    self.assertRegex(cabecera, r"\)\s*\nCOMMENT\s+'", "La vista requiere COMMENT de vista")


if __name__ == "__main__":
    unittest.main()
