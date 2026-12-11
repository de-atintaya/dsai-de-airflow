"""La convención de nombres del DAG del grupo.

En la clase el ejemplo usaba el prefijo ``dag_``. Aquí el archivo y el
``dag_id`` del caso usan ``g5_``. Los ejemplos de clase ``g0_*.py`` no
entran en esa regla.
"""

from pathlib import Path

PREFIJO = "g5_"
DAGS = Path(__file__).resolve().parents[1] / "dags"


def errores_de_nombres(directorio_dags: Path | None = None) -> list[str]:
    """Devuelve un mensaje por cada archivo que no cumple la convención."""
    carpeta = Path(directorio_dags) if directorio_dags else DAGS
    errores = []
    archivos = sorted(
        ruta
        for ruta in carpeta.glob("*.py")
        if ruta.is_file() and not ruta.name.startswith("g0_")
    )
    if not archivos:
        return [f"No hay DAG en {carpeta}"]

    for ruta in archivos:
        if not ruta.name.startswith(PREFIJO):
            errores.append(f"{ruta.name} debe empezar con {PREFIJO}")
        texto = ruta.read_text(encoding="utf-8")
        marca = f'dag_id="{PREFIJO}'
        if marca not in texto:
            errores.append(f"{ruta.name} debe declarar {marca}...")
    return errores


def test_el_dag_del_grupo_usa_el_prefijo_g5():
    assert PREFIJO == "g5_"
    assert errores_de_nombres() == []


def test_un_archivo_sin_prefijo_g5_no_pasa(tmp_path):
    archivo = tmp_path / "dag_saludar.py"
    archivo.write_text('dag_id="dag_saludar"\n', encoding="utf-8")
    errores = errores_de_nombres(tmp_path)
    assert any("g5_" in error for error in errores)
