"""Contrato de la carga que publica g5_consolidar_plantas."""

from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from scripts.helpers import (
    COLUMNAS_ESPERADAS,
    FILAS_ESPERADAS,
    PLANTAS_ESPERADAS,
    abortar_corrida,
    add_date_suffix,
    consolidar_plantas,
    listar_csv_plantas,
    ruta_trabajo_parcial,
    validar_consolidado,
)

PLANTAS_REALES = (
    Path(__file__).resolve().parents[3]
    / "parcial"
    / "concretera_pacifico"
    / "data"
    / "servidor_central"
)
DAG = (
    Path(__file__).resolve().parents[1]
    / "dags"
    / "g5_consolidar_plantas.py"
)


def _fila(planta: str, n: int) -> dict:
    return {
        "id_ensayo": n,
        "planta_id": planta,
        "planta_nombre": planta,
        "ciudad": "Lima",
        "departamento": "Lima",
        "cemento_kg_m3": 300,
        "escoria_alto_horno_kg_m3": 0,
        "ceniza_volante_kg_m3": 0,
        "agua_kg_m3": 180,
        "superplastificante_kg_m3": 2,
        "agregado_grueso_kg_m3": 1000,
        "agregado_fino_kg_m3": 700,
        "edad_dias": 28,
        "resistencia_compresion_mpa": 30,
    }


def _escribir_plantas(directorio: Path, cantidades: list[int]) -> None:
    directorio.mkdir(parents=True, exist_ok=True)
    for indice, cantidad in enumerate(cantidades, start=1):
        planta = f"CDP-{indice:02d}"
        carpeta = directorio / planta
        carpeta.mkdir()
        filas = [_fila(planta, indice * 1000 + i) for i in range(cantidad)]
        pd.DataFrame(filas, columns=COLUMNAS_ESPERADAS).to_csv(
            carpeta / "ensayos_resistencia.csv",
            index=False,
        )


def test_el_sufijo_de_fecha_queda_antes_de_la_extension():
    nombre = add_date_suffix(
        "raw/airflow/G5/ensayos_resistencia_consolidado.csv",
        date=datetime(2026, 12, 8),
    )
    esperado = (
        "raw/airflow/G5/ensayos_resistencia_consolidado_20261208.csv"
    )
    assert nombre == esperado


def test_un_consolidado_de_12_plantas_y_1030_filas_pasa(tmp_path):
    cantidades = [85] * 10 + [90, 90]
    assert sum(cantidades) == FILAS_ESPERADAS
    assert len(cantidades) == PLANTAS_ESPERADAS
    _escribir_plantas(tmp_path / "servidor", cantidades)
    rutas = listar_csv_plantas(tmp_path / "servidor")
    resumen = consolidar_plantas(rutas, tmp_path / "consolidado.csv")
    resultado = validar_consolidado(resumen)
    assert resultado["filas"] == FILAS_ESPERADAS
    assert len(resultado["plantas"]) == PLANTAS_ESPERADAS
    marco = pd.read_csv(tmp_path / "consolidado.csv")
    assert "archivo_origen" in marco.columns


def test_faltan_plantas_y_la_validacion_falla(tmp_path):
    _escribir_plantas(tmp_path / "servidor", [10] * 11)
    rutas = listar_csv_plantas(tmp_path / "servidor")
    resumen = consolidar_plantas(rutas, tmp_path / "consolidado.csv")
    with pytest.raises(ValueError, match="Faltan plantas"):
        validar_consolidado(resumen)


def test_el_conteo_de_filas_distinto_de_1030_falla(tmp_path):
    _escribir_plantas(tmp_path / "servidor", [10] * 12)
    rutas = listar_csv_plantas(tmp_path / "servidor")
    resumen = consolidar_plantas(rutas, tmp_path / "consolidado.csv")
    with pytest.raises(ValueError, match="no 1030"):
        validar_consolidado(resumen)


def test_un_csv_sin_columna_no_se_consolida(tmp_path):
    _escribir_plantas(tmp_path / "servidor", [2] * 12)
    incompleto = tmp_path / "servidor" / "CDP-01" / "ensayos_resistencia.csv"
    marco = pd.read_csv(incompleto).drop(columns=["cemento_kg_m3"])
    marco.to_csv(incompleto, index=False)
    rutas = listar_csv_plantas(tmp_path / "servidor")
    with pytest.raises(ValueError, match="no trae las columnas"):
        consolidar_plantas(rutas, tmp_path / "consolidado.csv")


def test_el_dag_declara_el_lote_de_las_07_y_no_guarda_claves():
    texto = DAG.read_text(encoding="utf-8")
    assert 'dag_id="g5_consolidar_plantas"' in texto
    assert 'schedule="0 7 * * *"' in texto
    assert "utec_blob_storage" in texto
    assert "AccountKey" not in texto
    assert "password" not in texto.lower()


def test_un_id_ensayo_repetido_no_se_consolida(tmp_path):
    _escribir_plantas(tmp_path / "servidor", [2, 2])
    primero = tmp_path / "servidor" / "CDP-01" / "ensayos_resistencia.csv"
    segundo = tmp_path / "servidor" / "CDP-02" / "ensayos_resistencia.csv"
    marco = pd.read_csv(segundo)
    marco["id_ensayo"] = pd.read_csv(primero)["id_ensayo"].to_numpy()
    marco.to_csv(segundo, index=False)
    rutas = listar_csv_plantas(tmp_path / "servidor")
    with pytest.raises(ValueError, match="id_ensayo repetido"):
        consolidar_plantas(rutas, tmp_path / "consolidado.csv")


def test_un_servidor_inexistente_falla(tmp_path):
    with pytest.raises(FileNotFoundError, match="No existe el servidor central"):
        listar_csv_plantas(tmp_path / "no_esta")


def test_la_lista_vacia_no_se_consolida(tmp_path):
    with pytest.raises(ValueError, match="está vacía"):
        consolidar_plantas([], tmp_path / "consolidado.csv")


def test_ignora_parciales_y_archivos_internos(tmp_path):
    _escribir_plantas(tmp_path / "servidor", [2])
    planta = tmp_path / "servidor" / "CDP-01"
    (planta / "_notas.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    (planta / "ensayos_resistencia.csv.parcial").write_text("x\n", encoding="utf-8")
    rutas = listar_csv_plantas(tmp_path / "servidor")
    assert rutas == [str(planta / "ensayos_resistencia.csv")]


def test_sin_reintento_se_borra_el_trabajo_y_el_error_sigue(tmp_path, monkeypatch):
    monkeypatch.setattr("scripts.helpers._airflow_reintentara", lambda: False)
    salida = tmp_path / "consolidado.csv"
    salida.write_text("id\n1\n", encoding="utf-8")
    parcial = ruta_trabajo_parcial(salida)
    parcial.write_text("tmp\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="fallo"):
        abortar_corrida("consolidar", RuntimeError("fallo"), str(salida), str(parcial))
    assert not salida.exists()
    assert not parcial.exists()


def test_si_hay_reintento_se_conserva_el_consolidado(tmp_path, monkeypatch):
    monkeypatch.setattr("scripts.helpers._airflow_reintentara", lambda: True)
    salida = tmp_path / "consolidado.csv"
    salida.write_text("id\n1\n", encoding="utf-8")
    parcial = ruta_trabajo_parcial(salida)
    parcial.write_text("tmp\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="fallo"):
        abortar_corrida("consolidar", RuntimeError("fallo"), str(salida), str(parcial))
    assert salida.exists()
    assert not parcial.exists()


def _hay_csv_del_caso() -> bool:
    if not PLANTAS_REALES.is_dir():
        return False
    try:
        return any(True for _ in PLANTAS_REALES.rglob("*.csv"))
    except OSError:
        return False


@pytest.mark.skipif(
    not _hay_csv_del_caso(),
    reason="Los CSV del parcial no están en este checkout",
)
def test_las_12_plantas_del_caso_cumplen_el_contrato(tmp_path):
    rutas = listar_csv_plantas(PLANTAS_REALES)
    assert len(rutas) == PLANTAS_ESPERADAS
    resumen = consolidar_plantas(rutas, tmp_path / "consolidado.csv")
    validar_consolidado(resumen)
    marco = pd.read_csv(tmp_path / "consolidado.csv")
    assert len(marco) == FILAS_ESPERADAS
    assert marco["planta_id"].nunique() == PLANTAS_ESPERADAS
