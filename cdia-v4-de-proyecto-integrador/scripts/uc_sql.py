"""Cliente mínimo para ejecutar SQL en un SQL Warehouse vía la Databricks CLI (perfil autenticado).

Usa la API Statement Execution (POST /api/2.0/sql/statements) a través de `databricks api`,
así los scripts locales reutilizan la misma autenticación que `databricks bundle`.
"""

import json
import os
import subprocess
import time

DEFAULT_WAREHOUSE_NAME = "Serverless Starter Warehouse"


def _cli(*args):
    out = subprocess.run(["databricks", *args, "-o", "json"], capture_output=True, text=True, encoding="utf-8")
    if out.returncode != 0:
        raise RuntimeError(out.stderr.strip()[:2000])
    return json.loads(out.stdout.lstrip("﻿"))


def warehouse_id(name=None):
    """Id del warehouse: variable de entorno DATABRICKS_WAREHOUSE_ID o búsqueda por nombre."""
    if os.environ.get("DATABRICKS_WAREHOUSE_ID"):
        return os.environ["DATABRICKS_WAREHOUSE_ID"]
    data = _cli("warehouses", "list")
    items = data if isinstance(data, list) else data.get("warehouses", [])
    name = name or DEFAULT_WAREHOUSE_NAME
    for wh in items:
        if wh["name"] == name:
            return wh["id"]
    raise LookupError(f"No se encontró el SQL Warehouse '{name}'")


def query(statement, wh_id=None):
    """Ejecuta una sentencia y devuelve una lista de dicts (columna -> valor)."""
    wh_id = wh_id or warehouse_id()
    body = json.dumps({
        "warehouse_id": wh_id, "statement": statement, "wait_timeout": "50s",
        "format": "JSON_ARRAY", "disposition": "INLINE",
    })
    res = _cli("api", "post", "/api/2.0/sql/statements", "--json", body)
    while res.get("status", {}).get("state") in ("PENDING", "RUNNING"):
        time.sleep(3)
        res = _cli("api", "get", f"/api/2.0/sql/statements/{res['statement_id']}")
    status = res.get("status", {})
    if status.get("state") != "SUCCEEDED":
        raise RuntimeError(f"{status.get('state')}: {status.get('error', {}).get('message', '')[:2000]}")
    cols = [c["name"] for c in res["manifest"]["schema"]["columns"]]
    rows = list(res.get("result", {}).get("data_array") or [])
    # Resultados grandes llegan en varios chunks.
    next_link = res.get("result", {}).get("next_chunk_internal_link")
    while next_link:
        chunk = _cli("api", "get", next_link)
        rows += chunk.get("data_array") or []
        next_link = chunk.get("next_chunk_internal_link")
    return [dict(zip(cols, r)) for r in rows]
