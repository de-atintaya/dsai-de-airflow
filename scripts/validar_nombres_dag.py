"""Comprueba la convención de nombres de los DAG del grupo.

En la clase el ejemplo exigía el prefijo ``dag_``. En este proyecto el
archivo y el ``dag_id`` usan ``g5_``. Los ejemplos de clase ``g0_*.py``
no entran en esa regla.
"""

from pathlib import Path
import sys

RAIZ = Path(__file__).resolve().parents[1]
PREFIJO = "g5_"


def errores_de_nombres(directorio_dags: Path | None = None) -> list[str]:
    """Devuelve un mensaje por cada archivo que no cumple la convención."""
    carpeta = Path(directorio_dags) if directorio_dags else RAIZ / "dags"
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


def main() -> int:
    errores = errores_de_nombres()
    if errores:
        print("Los siguientes DAG no cumplen la convención g5_:")
        for error in errores:
            print(f"- {error}")
        return 1
    print("Convención de nombres correcta: prefijo g5_.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
