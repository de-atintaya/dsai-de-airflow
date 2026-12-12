"""Ejecución de los scripts SQL versionados en ``src/sql``.

Los .sql usan placeholders ``${catalog}``, ``${bronze_schema}``, ``${silver_schema}``,
``${gold_schema}`` que se reemplazan con los parámetros del job. Así el mismo DDL sirve
para cualquier target del bundle (dev/prod) y también puede ejecutarse a mano en el
SQL Editor reemplazando los placeholders.
"""

import os
import re

_PLACEHOLDER = re.compile(r"\$\{(\w+)\}")

# Línea de definición de columna en un CREATE TABLE con el formato del proyecto:
#   nombre TIPO [NOT NULL] COMMENT 'descripción',
_COLUMN_LINE = re.compile(
    r"^\s*(?P<name>[A-Za-z_][A-Za-z0-9_]*)\s+(?P<type>[A-Z][A-Z0-9_]*(?:<[^>]+>)?(?:\(\s*\d+(?:\s*,\s*\d+)?\s*\))?)"
    r"(?:\s+NOT\s+NULL)?\s+COMMENT\s+'(?P<comment>(?:[^']|'')*)'\s*,?\s*$"
)
_CREATE_TABLE = re.compile(
    r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?P<table>[\w.`]+)", re.IGNORECASE
)
_TABLE_COMMENT = re.compile(r"^\s*\)\s*(?:.*?\s)?COMMENT\s+'(?P<comment>(?:[^']|'')*)'", re.IGNORECASE | re.MULTILINE)


def sql_dir():
    """Ruta absoluta de src/sql (los notebooks corren con cwd = src/notebooks)."""
    here = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(os.path.dirname(here), "sql")


def read_sql(relative_path):
    with open(os.path.join(sql_dir(), relative_path), encoding="utf-8") as fh:
        return fh.read()


def render(sql_text, params):
    """Reemplaza ${param}. Falla si queda algún placeholder sin valor."""

    def _sub(match):
        key = match.group(1)
        if key not in params:
            raise KeyError(f"Placeholder sin valor en el SQL: ${{{key}}}")
        return str(params[key])

    return _PLACEHOLDER.sub(_sub, sql_text)


def split_statements(sql_text):
    """Divide un script en sentencias por ';' respetando literales y comentarios."""
    statements, buf = [], []
    i, n = 0, len(sql_text)
    in_single = in_double = in_backtick = False
    while i < n:
        ch = sql_text[i]
        nxt = sql_text[i + 1] if i + 1 < n else ""
        if not (in_single or in_double or in_backtick):
            if ch == "-" and nxt == "-":  # comentario de línea
                end = sql_text.find("\n", i)
                i = n if end == -1 else end
                continue
            if ch == "/" and nxt == "*":  # comentario de bloque
                end = sql_text.find("*/", i + 2)
                i = n if end == -1 else end + 2
                continue
            if ch == ";":
                stmt = "".join(buf).strip()
                if stmt:
                    statements.append(stmt)
                buf = []
                i += 1
                continue
        if ch == "'" and not (in_double or in_backtick):
            if in_single and nxt == "'":  # comilla escapada ''
                buf.append("''")
                i += 2
                continue
            in_single = not in_single
        elif ch == '"' and not (in_single or in_backtick):
            in_double = not in_double
        elif ch == "`" and not (in_single or in_double):
            in_backtick = not in_backtick
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def run_sql(spark, sql_text, params, log=print):
    """Renderiza y ejecuta todas las sentencias de un script. Devuelve la lista ejecutada."""
    executed = []
    for stmt in split_statements(render(sql_text, params)):
        first_line = stmt.splitlines()[0][:140]
        log(f"[SQL] {first_line}")
        spark.sql(stmt)
        executed.append(stmt)
    return executed


def run_sql_file(spark, relative_path, params, log=print):
    return run_sql(spark, read_sql(relative_path), params, log=log)


def parse_table_comments(create_statement):
    """Extrae (tabla, comentario de tabla, {columna: comentario}) de un CREATE TABLE del proyecto."""
    match = _CREATE_TABLE.search(create_statement)
    if not match:
        return None
    table = match.group("table").replace("`", "")
    columns = {}
    for line in create_statement.splitlines():
        col = _COLUMN_LINE.match(line)
        if col:
            columns[col.group("name")] = col.group("comment").replace("''", "'")
    table_comment = None
    tc = _TABLE_COMMENT.search(create_statement)
    if tc:
        table_comment = tc.group("comment").replace("''", "'")
    return table, table_comment, columns


def _quote(text):
    return "'" + text.replace("'", "''") + "'"


def sync_comments(spark, sql_text, params, log=print):
    """Re-aplica los COMMENT del DDL (tabla y columnas) sobre tablas existentes.

    ``CREATE TABLE IF NOT EXISTS`` no actualiza la documentación de una tabla ya creada;
    esta función mantiene Unity Catalog alineado con el DDL versionado en cada ejecución.
    """
    applied = 0
    for stmt in split_statements(render(sql_text, params)):
        parsed = parse_table_comments(stmt)
        if not parsed:
            continue
        table, table_comment, columns = parsed
        if table_comment:
            spark.sql(f"COMMENT ON TABLE {table} IS {_quote(table_comment)}")
            applied += 1
        for col, comment in columns.items():
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{col}` COMMENT {_quote(comment)}")
            applied += 1
        log(f"[COMMENT] {table}: tabla + {len(columns)} columnas")
    return applied
