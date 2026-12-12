"""Genera los documentos de apoyo de la presentación final en presentation/.

Uso (desde la raíz del repo, después de scripts/extraer_kpis.py):
    python scripts/build_documentos.py

Salidas:
- G1_Guion_Presentacion_Ejecutiva.md / .docx: guion de 6 minutos para la presentación ejecutiva (tiempos,
  texto hablado, cifras clave, recomendaciones y preguntas probables). El texto sale de
  scripts/guion_ejecutivo.py, el mismo que va en las notas del .pptx.
- G1_Documento_Tecnico_Decisiones.docx: docs/decisiones_tecnicas.md convertido a Word.

Solo depende de python-docx (sin pandoc). El conversor de Markdown cubre lo que usan estos documentos:
títulos, párrafos, listas, tablas, bloques de código, **negrita** y `código`.
"""
import argparse
import os
import re
import sys

from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import guion_ejecutivo  # noqa: E402
from build_presentations import Datos  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
FUENTE = "Arial"
MONO = "Consolas"
TINTA = RGBColor(0x4E, 0x4B, 0x4C)
ACENTO = RGBColor(0x00, 0x70, 0xA8)
CABECERA = "00C2EE"


# ----------------------------------------------------------------- Markdown -> docx
def _sombrear(celda, color):
    tcPr = celda._tc.get_or_add_tcPr()
    shd = OxmlElement("w:shd")
    shd.set(qn("w:val"), "clear")
    shd.set(qn("w:color"), "auto")
    shd.set(qn("w:fill"), color)
    tcPr.append(shd)


def _runs(par, texto, size=None, color=None):
    """Agrega texto con **negrita**, *cursiva* y `código` en línea."""
    for parte in re.split(r"(\*\*[^*]+\*\*|\*[^*\s][^*]*\*|`[^`]+`)", texto):
        if not parte:
            continue
        if parte.startswith("**"):
            r = par.add_run(parte[2:-2])
            r.bold = True
        elif parte.startswith("*"):
            r = par.add_run(parte[1:-1])
            r.italic = True
        elif parte.startswith("`"):
            r = par.add_run(parte[1:-1])
            r.font.name = MONO
            r.font.size = Pt((size or 10.5) - 1)
        else:
            r = par.add_run(parte)
        if size and not parte.startswith("`"):
            r.font.size = Pt(size)
        if color is not None:
            r.font.color.rgb = color
    return par


def nuevo_documento(titulo):
    doc = Document()
    sec = doc.sections[0]
    sec.page_width, sec.page_height = Cm(21.0), Cm(29.7)
    for lado in ("left_margin", "right_margin"):
        setattr(sec, lado, Cm(2.2))
    sec.top_margin, sec.bottom_margin = Cm(2.0), Cm(2.0)
    est = doc.styles["Normal"]
    est.font.name = FUENTE
    est.font.size = Pt(10.5)
    est.element.rPr.rFonts.set(qn("w:eastAsia"), FUENTE)
    est.paragraph_format.space_after = Pt(4)
    for nivel, tam in ((1, 18), (2, 14), (3, 12)):
        h = doc.styles[f"Heading {nivel}"]
        h.font.name = FUENTE
        h.font.size = Pt(tam)
        h.font.bold = True
        h.font.color.rgb = TINTA if nivel != 2 else ACENTO
        rfonts = h.element.rPr.rFonts
        for att in ("w:asciiTheme", "w:hAnsiTheme", "w:eastAsiaTheme", "w:cstheme"):
            rfonts.attrib.pop(qn(att), None)  # sin fuente de tema: Arial también en títulos
        h.paragraph_format.space_before = Pt(14 if nivel < 3 else 10)
        h.paragraph_format.space_after = Pt(4)
    doc.core_properties.title = titulo
    doc.core_properties.author = "Grupo 1 (AJREAR)"
    pie = sec.footer.paragraphs[0]
    pie.alignment = WD_ALIGN_PARAGRAPH.RIGHT
    _runs(pie, f"{titulo} · Proyecto Integrador G1 · UTEC Posgrado", size=8, color=RGBColor(0x8A, 0x87, 0x88))
    return doc


ANCHO_UTIL_CM = 16.6


def _anchos(filas):
    """Anchos proporcionales al texto más largo de cada columna (con mínimo y máximo)."""
    largos = [max(len(re.sub(r"[*`]", "", f[j])) for f in filas) for j in range(len(filas[0]))]
    pesos = [min(max(x, 4), 70) + 3 for x in largos]  # +3: margen de celda y negrita de la cabecera
    return [ANCHO_UTIL_CM * p_ / sum(pesos) for p_ in pesos]


def tabla(doc, filas, anchos=None):
    t = doc.add_table(rows=len(filas), cols=len(filas[0]))
    t.style = "Table Grid"
    t.alignment = WD_TABLE_ALIGNMENT.CENTER
    t.autofit = False
    anchos = anchos or _anchos(filas)
    for j, col in enumerate(t.columns):
        col.width = Cm(anchos[j])
    for i, fila in enumerate(filas):
        for j, valor in enumerate(fila):
            celda = t.cell(i, j)
            celda.paragraphs[0].text = ""
            _runs(celda.paragraphs[0], valor, size=9.5)
            celda.paragraphs[0].paragraph_format.space_after = Pt(0)
            if i == 0:
                _sombrear(celda, CABECERA)
                for r in celda.paragraphs[0].runs:
                    r.bold = True
            if anchos:
                celda.width = Cm(anchos[j])
    # repetir cabecera en cada página
    trPr = t.rows[0]._tr.get_or_add_trPr()
    th = OxmlElement("w:tblHeader")
    th.set(qn("w:val"), "true")
    trPr.append(th)
    doc.add_paragraph().paragraph_format.space_after = Pt(2)
    return t


def markdown_a_docx(doc, md):
    lineas = md.splitlines()
    i = 0
    while i < len(lineas):
        ln = lineas[i]
        if ln.startswith("```"):
            bloque = []
            i += 1
            while i < len(lineas) and not lineas[i].startswith("```"):
                bloque.append(lineas[i])
                i += 1
            p = doc.add_paragraph()
            r = p.add_run("\n".join(bloque))
            r.font.name = MONO
            r.font.size = Pt(9)
            i += 1
            continue
        m = re.match(r"^(#{1,3}) (.*)", ln)
        if m:
            h = doc.add_heading("", level=len(m.group(1)))
            _runs(h, m.group(2).strip())
        elif ln.startswith("|"):
            filas = []
            while i < len(lineas) and lineas[i].startswith("|"):
                celdas = [c.strip() for c in lineas[i].strip().strip("|").split("|")]
                if not all(re.fullmatch(r":?-{3,}:?", c) for c in celdas):
                    filas.append(celdas)
                i += 1
            tabla(doc, filas)
            continue
        elif re.match(r"^\s*- ", ln):
            nivel = (len(ln) - len(ln.lstrip())) // 2
            texto = ln.strip()[2:]
            # continuación de la viñeta en líneas sangradas
            while i + 1 < len(lineas) and lineas[i + 1].startswith("  ") and not re.match(r"^\s*- ", lineas[i + 1]):
                i += 1
                texto += " " + lineas[i].strip()
            p = doc.add_paragraph(style="List Bullet" if nivel == 0 else "List Bullet 2")
            _runs(p, texto)
            p.paragraph_format.space_after = Pt(2)
        elif ln.strip():
            texto = ln.strip()
            while i + 1 < len(lineas) and lineas[i + 1].strip() and not re.match(r"^(#|\||\s*- |```)", lineas[i + 1]):
                i += 1
                texto += " " + lineas[i].strip()
            _runs(doc.add_paragraph(), texto)
        i += 1


# ----------------------------------------------------------------- guion
def guion_markdown(D):
    g = guion_ejecutivo.guion(D)
    total = sum(x["seg"] for x in g)
    reglas = len(D.dq)
    out = [
        "# Guion · Presentación ejecutiva",
        "",
        "**Proyecto Integrador · Grupo 1 (AJREAR)** · Visibilidad diaria de grandes clientes · Luz del Sur",
        "",
        f"Un expositor · 10 diapositivas · duración objetivo **{total // 60}:{total % 60:02d} min** (límite: 6:00). "
        "El mismo texto está en las notas del orador de `G1_Presentacion_Ejecutiva.pptx`.",
        "",
        "## Tiempos",
        "",
        "| # | Diapositiva | Seg. | Min. | Idea central |",
        "|---|---|---|---|---|",
    ]
    acum = 0
    for x in g:
        acum += x["seg"]
        out.append(f"| {x['n']} | {x['titulo']} | {x['seg']} | {acum // 60}:{acum % 60:02d} | {x['idea']} |")
    out += ["", "## Texto hablado", ""]
    for x in g:
        out += [f"### {x['n']}. {x['titulo']} · {x['seg']} s", "", f"**Idea:** {x['idea']}", "", x["texto"], ""]
    out += [
        "## Cifras que conviene recordar",
        "",
        f"- **{D.total_lecturas / 1e6:.0f} millones** de lecturas de 15 minutos en un mes; **{D.total_sum:,}** grandes clientes "
        f"(Clientes Libres {int(D.lect['CLIENTE_LIBRE']['suministros']):,} · Maxímetros {int(D.lect['REGULADO_MAXIMETRO']['suministros']):,}).",
        f"- **{D.mx_atencion:,}** maxímetros con fallas de medición ({100 * D.mx_atencion / D.mx_total:.1f} %); **{D.prio1:,}** en prioridad 1.",
        f"- **{D.recalif:,}** posibles recalificaciones tarifarias de {D.calificables:,} suministros calificables.",
        f"- **{D.dias_alta:,}** días-suministro con desvío de consumo ALTO (≥ 50 %).",
        f"- Calidad: **{reglas}** reglas por ejecución; última ejecución con **{len(D.dq_error)}** errores.",
        "",
        "## Recomendaciones para la exposición",
        "",
        "- Ensayar con cronómetro: si el ensayo pasa de 5:45, recortar las diapositivas 6 y 7, nunca el cierre.",
        "- Hablar de decisiones y personas (a quién llamar, qué tarifa, qué medidor), no de tablas ni capas técnicas.",
        "- En el tablero, señalar una barra concreta de cada gráfico: el público recuerda el ejemplo, no el promedio.",
        "- Decir \"estimado\" cada vez que se mencione la recalificación o el impacto económico.",
        "- Terminar con la decisión que se pide y quedarse en la diapositiva de cierre durante las preguntas.",
        "",
        "## Preguntas probables",
        "",
    ]
    for preg, resp in guion_ejecutivo.PREGUNTAS:
        out += [f"- **{preg}** {resp.format(reglas=reglas)}"]
    return "\n".join(out) + "\n"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kpis", default=os.path.join(ROOT, "presentation", "datos", "kpis.json"))
    parser.add_argument("--salida", default=os.path.join(ROOT, "presentation"))
    args = parser.parse_args()
    D = Datos(args.kpis)

    md = guion_markdown(D)
    ruta_md = os.path.join(args.salida, "G1_Guion_Presentacion_Ejecutiva.md")
    with open(ruta_md, "w", encoding="utf-8") as f:
        f.write(md)
    doc = nuevo_documento("Guion de la presentación ejecutiva")
    markdown_a_docx(doc, md)
    doc.save(os.path.join(args.salida, "G1_Guion_Presentacion_Ejecutiva.docx"))

    with open(os.path.join(ROOT, "docs", "decisiones_tecnicas.md"), encoding="utf-8") as f:
        md_tec = f.read()
    doc = nuevo_documento("Documento técnico de decisiones")
    markdown_a_docx(doc, md_tec)
    doc.save(os.path.join(args.salida, "G1_Documento_Tecnico_Decisiones.docx"))
    print(f"Guion (md + docx) y documento técnico (docx) -> {args.salida}")


if __name__ == "__main__":
    main()
