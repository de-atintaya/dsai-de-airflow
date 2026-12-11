"""Construye las presentaciones finales (ejecutiva y técnica) en presentation/.

Uso (desde la raíz del repo):
    python scripts/extraer_kpis.py --run-id <id>    # 1) cifras desde Unity Catalog y la API de Jobs
    python scripts/build_presentations.py           # 2) genera los .pptx

- Plantilla: scripts/assets/plantilla_utec.pptx (diseño UTEC Posgrado de las clases, tomado del
  avance parcial): se conservan su patrón y diseños, y se reemplazan todas las diapositivas.
  scripts/assets/ (plantilla e iconos) no se versiona: debe existir en local para generar los .pptx.
- Ejecutiva: 10 diapositivas con la estructura de la asesoría final (gancho, problema, propuesta,
  valor, construcción, integración, tablero, roadmap, cierre); el guion va en las notas
  (scripts/guion_ejecutivo.py). Técnica: negocio y DPs, Data Mesh, fuentes y pipelines,
  validaciones y errores, resultados y evidencia.
- Todas las cifras salen de presentation/datos/kpis.json; los gráficos son nativos de PowerPoint
  (editables). Iconos: scripts/assets/iconos (Lucide, licencia ISC).
- Capturas opcionales en presentation/evidencia/: ejecucion_exitosa.png, tablero.png, catalogo.png y
  linaje.png. Si existen, se insertan sin deformarse; si no, se usan gráficos nativos.
"""

import argparse
import copy
import io
import json
import os
import re
import sys

import yaml
from lxml import etree
from PIL import Image
from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION, XL_LEGEND_POSITION, XL_MARKER_STYLE, XL_TICK_MARK
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE, PP_PLACEHOLDER
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.util import Emu, Inches, Pt

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import guion_ejecutivo  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
ASSETS = os.path.join(ROOT, "scripts", "assets")
PLANTILLA_DEFECTO = os.path.join(ASSETS, "plantilla_utec.pptx")
ICONOS = os.path.join(ASSETS, "iconos")

# ---------------------------------------------------------------- estilo (plantilla UTEC)
FONT = "Arial"
MONO = "Consolas"
INK = "4E4B4C"        # texto principal de la plantilla
INK2 = "6B6869"       # texto secundario
MUTED = "8C8A8B"
CYAN = "00E1FF"       # acento de la plantilla (badges, etiquetas)
CYAN_B = "02BFFF"     # viñetas
BORDER = "C9C7C8"
WHITE = "FFFFFF"
SOFT = "F3F3F3"
DARK_TXT = "C9C7C8"
ACENTO = "0089B8"     # texto destacado (azul con contraste AA sobre gris claro)
SERIE_CL = "0092C7"   # Clientes Libres (validado con dataviz: CVD ΔE 21, contraste >= 3:1)
SERIE_MX = "D9662B"   # Maxímetros
NEUTRO = "BDBBBC"     # barras de contexto (no resaltadas)
BANDA_HP = "D7F4FC"   # sombreado de hora punta
CAPA = {"raw": "CDEFFA", "bronze": "EBCDAE", "silver": "DCDDE0", "gold": "F3DE8E", "cons": "FFFFFF"}

X0, XR = 0.81, 12.52
W = XR - X0
CT, CB = 2.4, 6.35

INTEGRANTES = ["Rodrigo Zambrano", "Enrique Huasupoma", "Alvaro Colquicocha", "Jair Hurtado", "Alex Valdez", "Ruben Coquil"]
EVIDENCIA_MESH = [
    ["contracts/*.yaml → dominio", "tag dominio en gold"],
    ["contracts/*.yaml", "COMMENT de vistas y columnas"],
    ["databricks.yml", "resources/*.job.yml"],
    ["04_gobierno_calidad", "reglas G01–G05, C01–C08"],
]
VISTAS_DP = {
    "01": ["gold.dp_consumo_diario_suministro", "gold.dp_consumo_mensual_suministro"],
    "02": ["gold.dp_maxima_demanda_mensual", "gold.dp_alertas_maxima_demanda", "gold.dp_curva_carga_segmento"],
    "03": ["gold.dp_salud_telemetria_suministro", "gold.dp_salud_telemetria_resumen"],
}
ESTADOS = {
    "OK": "OK",
    "SIN_CONSUMO_REGISTRADO": "Sin consumo registrado",
    "SIN_COMUNICACION": "Sin comunicación",
    "CEROS_FRECUENTES": "Ceros frecuentes",
    "INTERMITENTE": "Intermitente",
}


def rgb(h):
    return RGBColor.from_string(h)


def n(x):
    return f"{int(round(float(x))):,}"


def pct(x, d=1):
    return f"{float(x):.{d}f}\u00a0%"


# ---------------------------------------------------------------- datos
class Datos:
    def __init__(self, ruta):
        with open(ruta, encoding="utf-8") as fh:
            self.d = json.load(fh)
        d = self.d
        self.lect = {r["segmento"]: r for r in d["lecturas"]}
        self.mes = {r["segmento"]: r for r in d["mensual"]}
        self.total_lecturas = sum(int(r["lecturas"]) for r in d["lecturas"])
        self.total_sum = sum(int(r["suministros"]) for r in d["mensual"])
        self.total_gwh = sum(float(r["energia_gwh"]) for r in d["mensual"])
        self.tel = [r for r in d["telemetria"]]
        mx = [r for r in self.tel if r["segmento"] == "REGULADO_MAXIMETRO"]
        self.tel_mx = sorted(mx, key=lambda r: -int(r["suministros"]))
        self.mx_total = sum(int(r["suministros"]) for r in mx)
        self.mx_atencion = sum(int(r["suministros"]) for r in mx if r["estado_telemetria"] != "OK")
        cl = [r for r in self.tel if r["segmento"] == "CLIENTE_LIBRE"]
        self.cl_ok_pct = next(float(r["pct_suministros"]) for r in cl if r["estado_telemetria"] == "OK")
        self.mx_tel = {r["estado_telemetria"]: r for r in mx}
        cal = d["calificacion"]
        self.calificables = sum(int(r["calificables"]) for r in cal)
        self.recalif = sum(int(r["posible_recalificacion"]) for r in cal)
        self.recalif_tarifa = [(r["tarifa"], int(r["posible_recalificacion"]), int(r["calificables"])) for r in cal if int(r["calificables"]) > 0]
        ac = d["alertas_consumo"]
        self.dias = sum(int(r["dias"]) for r in ac)
        self.dias_alta = sum(int(r["dias"]) for r in ac if r["alerta_consumo"] == "ALTA")
        self.dias_media = sum(int(r["dias"]) for r in ac if r["alerta_consumo"] == "MEDIA")
        self.reactiv = sum(int(r["dias"]) for r in ac if r["alerta_consumo"] == "REACTIVACION")
        ad = d["alertas_demanda"]
        self.picos = sum(int(r["picos"]) for r in ad)
        self.picos_alta = sum(int(r["picos"]) for r in ad if r["severidad"] == "ALTA")
        self.picos_def_max = sum(int(r["definen_maximo_mes"]) for r in ad)
        self.dq = d["dq"]
        self.dq_ok = sum(1 for r in self.dq if r["estado"] == "OK")
        self.dq_alerta = [r for r in self.dq if r["estado"] == "ALERTA"]
        self.dq_error = [r for r in self.dq if r["estado"] == "ERROR"]
        self.dq_val = {r["regla"]: float(r["valor"]) for r in self.dq if r["valor"] not in (None, "")}
        self.vista_filas = {r["objeto"].split(".")[-1]: int(float(r["valor"])) for r in self.dq if r["regla"] == "G00_VISTA_CON_DATOS"}
        self.cols = sum(int(r["columnas"]) for r in d["comentarios"])
        self.cols_sin = sum(int(r["columnas_sin_comment"]) for r in d["comentarios"])
        self.objetos = sum(int(r["objetos"]) for r in d["comentarios"])
        self.run = d["run"]
        self.tareas = {t["tarea"]: t for t in self.run["tareas"]}
        self.merge = d.get("merge_fact", [])
        curva = {}
        for r in d["curva_laborable"]:
            curva.setdefault(r["segmento"], []).append((r["hora"], float(r["demanda_mw"]), r["hora_punta"] in (True, "true")))
        self.curva = curva
        self.prio = {(r["segmento"], int(r["prioridad_atencion"])): int(r["suministros"]) for r in d.get("prioridad_telemetria", [])}
        self.prio1 = sum(v for (_, p), v in self.prio.items() if p == 1)
        self.alertas_dia = [(r["fecha"], int(r["alta"]), int(r["media"])) for r in d.get("alertas_por_dia", [])]

    def regla(self, nombre):
        return self.dq_val.get(nombre)


# ---------------------------------------------------------------- utilidades de texto
def _runs(texto):
    """'texto **negrita** texto' -> [(texto, bold)]"""
    partes = re.split(r"(\*\*[^*]+\*\*)", texto)
    return [(p[2:-2], True) if p.startswith("**") else (p, False) for p in partes if p]


def _bullet(para, color=CYAN_B, indent=0.2, char="•"):
    pPr = para._p.get_or_add_pPr()
    pPr.set("marL", str(int(Inches(indent))))
    pPr.set("indent", str(-int(Inches(indent))))
    buClr = etree.SubElement(pPr, qn("a:buClr"))
    etree.SubElement(buClr, qn("a:srgbClr")).set("val", color)
    etree.SubElement(pPr, qn("a:buFont")).set("typeface", "Arial")
    etree.SubElement(pPr, qn("a:buChar")).set("char", char)


def _no_bullet(para):
    pPr = para._p.get_or_add_pPr()
    etree.SubElement(pPr, qn("a:buNone"))


def fill_tf(tf, paras, size=13, color=INK, bold=False, align="l", font=FONT, space_after=4, line=None):
    """paras: str | list de str/dict. dict: t (texto con **negrita**), s, c, b, bullet, sa, al, f, i."""
    if isinstance(paras, (str, dict)):
        paras = [paras]
    first = True
    for p in paras:
        if isinstance(p, str):
            p = {"t": p}
        para = tf.paragraphs[0] if first else tf.add_paragraph()
        first = False
        al = p.get("al", align)
        para.alignment = {"l": PP_ALIGN.LEFT, "c": PP_ALIGN.CENTER, "r": PP_ALIGN.RIGHT}[al]
        para.space_after = Pt(p.get("sa", space_after))
        if p.get("line", line):
            para.line_spacing = p.get("line", line)
        if p.get("bullet"):
            _bullet(para, color=p.get("bc", CYAN_B), indent=p.get("ind", 0.2))
        for txt, bb in _runs(p.get("t", "")):
            r = para.add_run()
            r.text = txt
            f = r.font
            f.name = p.get("f", font)
            f.size = Pt(p.get("s", size))
            f.bold = True if bb else p.get("b", bold)
            f.italic = p.get("i", False)
            f.color.rgb = rgb(p.get("c", color))
    return tf


def text(slide, x, y, w, h, paras, anchor="t", inset=0.04, name=None, wrap=True, **kw):
    tb = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = tb.text_frame
    tf.word_wrap = wrap
    tf.margin_left = tf.margin_right = Inches(inset)
    tf.margin_top = tf.margin_bottom = Inches(0.02)
    tf.vertical_anchor = {"t": MSO_ANCHOR.TOP, "m": MSO_ANCHOR.MIDDLE, "b": MSO_ANCHOR.BOTTOM}[anchor]
    fill_tf(tf, paras, **kw)
    if name:
        tb.name = name
    return tb


def _no_shadow(shape):
    spPr = shape._element.spPr
    if spPr.find(qn("a:effectLst")) is None:
        spPr.append(etree.Element(qn("a:effectLst")))


def box(slide, x, y, w, h, fill=WHITE, line=BORDER, radius=0.05, lw=0.75, shape=MSO_SHAPE.ROUNDED_RECTANGLE, name=None,
        paras=None, anchor="m", inset=0.1, **kw):
    s = slide.shapes.add_shape(shape, Inches(x), Inches(y), Inches(w), Inches(h))
    if shape == MSO_SHAPE.ROUNDED_RECTANGLE and radius is not None:
        s.adjustments[0] = radius
    if fill:
        s.fill.solid()
        s.fill.fore_color.rgb = rgb(fill)
    else:
        s.fill.background()
    if line:
        s.line.color.rgb = rgb(line)
        s.line.width = Pt(lw)
    else:
        s.line.fill.background()
    _no_shadow(s)
    if name:
        s.name = name
    tf = s.text_frame
    tf.word_wrap = True
    tf.margin_left = tf.margin_right = Inches(inset)
    tf.margin_top = tf.margin_bottom = Inches(0.04)
    tf.vertical_anchor = {"t": MSO_ANCHOR.TOP, "m": MSO_ANCHOR.MIDDLE, "b": MSO_ANCHOR.BOTTOM}[anchor]
    if paras is not None:
        fill_tf(tf, paras, **kw)
    return s


def badge(slide, x, y, label, d=0.42, fill=CYAN, color=INK, size=13):
    return box(slide, x, y, d, d, fill=fill, line=None, shape=MSO_SHAPE.OVAL, radius=None, inset=0,
               paras={"t": label, "b": True, "al": "c", "s": size, "c": color}, space_after=0)


def pill(slide, x, y, label, fill=CYAN, color=INK, size=11, h=0.3, w=None):
    w = w or (0.36 + 0.095 * len(label) * size / 11)
    p = box(slide, x, y, w, h, fill=fill, line=None, radius=0.5, inset=0.02,
            paras={"t": label, "b": True, "al": "c", "s": size, "c": color}, space_after=0)
    p.text_frame.word_wrap = False
    return p


def arrow(slide, x1, y1, x2, y2, color=INK2, w=1.5, name=None):
    c = slide.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, Inches(x1), Inches(y1), Inches(x2), Inches(y2))
    c.line.color.rgb = rgb(color)
    c.line.width = Pt(w)
    ln = c.line._get_or_add_ln()
    tail = etree.SubElement(ln, qn("a:tailEnd"))
    tail.set("type", "triangle")
    tail.set("w", "med")
    tail.set("len", "med")
    if name:
        c.name = name
    return c


def line(slide, x1, y1, x2, y2, color=BORDER, w=1.0):
    c = slide.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, Inches(x1), Inches(y1), Inches(x2), Inches(y2))
    c.line.color.rgb = rgb(color)
    c.line.width = Pt(w)
    return c


def table(slide, x, y, w, rows, col_w, header=True, size=11, row_h=0.3, head_fill="02BFFF", zebra=None, name=None,
          head_size=None, valign="m"):
    nrows, ncols = len(rows), len(rows[0])
    gf = slide.shapes.add_table(nrows, ncols, Inches(x), Inches(y), Inches(w), Inches(row_h * nrows))
    if name:
        gf.name = name
    tbl = gf.table
    tblPr = tbl._tbl.tblPr
    sid = tblPr.find(qn("a:tableStyleId"))
    if sid is None:
        sid = etree.SubElement(tblPr, qn("a:tableStyleId"))
    sid.text = "{2D5ABB26-0587-4C30-8999-92F81FD0307C}"
    tbl.first_row = header
    tbl.horz_banding = False
    total = sum(col_w)
    for i, cw in enumerate(col_w):
        tbl.columns[i].width = Emu(int(Inches(w) * cw / total))
    for r in range(nrows):
        tbl.rows[r].height = Inches(row_h)
        for c in range(ncols):
            cell = tbl.cell(r, c)
            val = rows[r][c]
            cell.margin_left = cell.margin_right = Inches(0.07)
            cell.margin_top = cell.margin_bottom = Inches(0.035)
            cell.vertical_anchor = {"t": MSO_ANCHOR.TOP, "m": MSO_ANCHOR.MIDDLE}[valign]
            is_head = header and r == 0
            cell.fill.solid()
            cell.fill.fore_color.rgb = rgb(head_fill if is_head else (zebra if zebra and r % 2 == 0 else WHITE))
            tf = cell.text_frame
            tf.word_wrap = True
            spec = val if isinstance(val, (dict, list)) else {"t": str(val)}
            if is_head:
                spec = {"t": str(val), "b": True, "s": head_size or size, "c": INK}
            fill_tf(tf, spec, size=size, color=INK, space_after=1)
            tcPr = cell._tc.get_or_add_tcPr()
            for tag in ("a:lnB", "a:lnT", "a:lnR", "a:lnL"):
                ln = etree.Element(qn(tag), w=str(int(Pt(0.75))), cap="flat", cmpd="sng", algn="ctr")
                sf = etree.SubElement(ln, qn("a:solidFill"))
                etree.SubElement(sf, qn("a:srgbClr")).set("val", BORDER)
                tcPr.insert(0, ln)
    return gf


# ---------------------------------------------------------------- gráficos nativos
C_NS = "http://schemas.openxmlformats.org/drawingml/2006/chart"
A_NS = "http://schemas.openxmlformats.org/drawingml/2006/main"


def _chart_sin_fondo(chart):
    cs = chart._chartSpace
    sp = etree.fromstring(f'<c:spPr xmlns:c="{C_NS}" xmlns:a="{A_NS}"><a:noFill/><a:ln><a:noFill/></a:ln></c:spPr>')
    cs.find(qn("c:chart")).addnext(sp)
    pa = cs.find(qn("c:chart")).find(qn("c:plotArea"))
    pa.append(etree.fromstring(f'<c:spPr xmlns:c="{C_NS}" xmlns:a="{A_NS}"><a:noFill/><a:ln><a:noFill/></a:ln></c:spPr>'))


def _plot_layout(chart, x, y, w, h):
    pa = chart._chartSpace.find(qn("c:chart")).find(qn("c:plotArea"))
    lay = pa.find(qn("c:layout"))
    if lay is None:
        lay = etree.Element(qn("c:layout"))
        pa.insert(0, lay)
    for ch in list(lay):
        lay.remove(ch)
    ml = etree.SubElement(lay, qn("c:manualLayout"))
    for tag, val in (("layoutTarget", "inner"), ("xMode", "edge"), ("yMode", "edge"), ("x", x), ("y", y), ("w", w), ("h", h)):
        etree.SubElement(ml, qn(f"c:{tag}")).set("val", str(val))


def _alt(gf, descr):
    gf._element.find(".//" + qn("p:cNvPr")).set("descr", descr)


def _estilo_base(chart, size=11):
    chart.font.name = FONT
    chart.font.size = Pt(size)
    chart.font.color.rgb = rgb(INK2)
    _chart_sin_fondo(chart)


def bar_chart(slide, x, y, w, h, cats, vals, colores, fmt="#,##0", horizontal=True, gap=45, alt="", vmax=None,
              size=11, plot=None, etiquetas=True):
    cd = CategoryChartData()
    cd.categories = cats
    cd.add_series("Serie", vals)
    tipo = XL_CHART_TYPE.BAR_CLUSTERED if horizontal else XL_CHART_TYPE.COLUMN_CLUSTERED
    gf = slide.shapes.add_chart(tipo, Inches(x), Inches(y), Inches(w), Inches(h), cd)
    _alt(gf, alt)
    ch = gf.chart
    _estilo_base(ch, size)
    ch.has_title = False
    ch.has_legend = False
    p = ch.plots[0]
    p.gap_width = gap
    p.vary_by_categories = False
    p.has_data_labels = etiquetas
    if etiquetas:
        dl = p.data_labels
        dl.number_format = fmt
        dl.number_format_is_linked = False
        dl.position = XL_LABEL_POSITION.OUTSIDE_END
        dl.font.size = Pt(size)
        dl.font.color.rgb = rgb(INK)
    s = p.series[0]
    for i, col in enumerate(colores):
        pt = s.points[i]
        pt.format.fill.solid()
        pt.format.fill.fore_color.rgb = rgb(col)
    va = ch.value_axis
    # sin etiquetas de datos, el eje de valores (con rejilla suave) da la escala
    va.visible = not etiquetas
    va.has_major_gridlines = not etiquetas
    if not etiquetas:
        va.major_gridlines.format.line.color.rgb = rgb("E3E3E3")
        va.major_gridlines.format.line.width = Pt(0.75)
        va.format.line.fill.background()
        va.major_tick_mark = XL_TICK_MARK.NONE
        va.tick_labels.font.size = Pt(size)
        va.tick_labels.number_format = fmt
        va.tick_labels.number_format_is_linked = False
    va.minimum_scale = 0
    if vmax:
        va.maximum_scale = vmax
    ca = ch.category_axis
    ca.major_tick_mark = XL_TICK_MARK.NONE
    ca.format.line.color.rgb = rgb(BORDER)
    ca.tick_labels.font.size = Pt(size)
    ca.tick_labels.font.color.rgb = rgb(INK)
    if horizontal:
        ca.reverse_order = True
    if plot:
        _plot_layout(ch, *plot)
    return gf


def clustered_chart(slide, x, y, w, h, cats, series, fmt="0.0", alt="", size=11, vmax=None, horizontal=False):
    cd = CategoryChartData()
    cd.categories = cats
    for nombre, vals, _ in series:
        cd.add_series(nombre, vals)
    tipo = XL_CHART_TYPE.BAR_CLUSTERED if horizontal else XL_CHART_TYPE.COLUMN_CLUSTERED
    gf = slide.shapes.add_chart(tipo, Inches(x), Inches(y), Inches(w), Inches(h), cd)
    _alt(gf, alt)
    ch = gf.chart
    _estilo_base(ch, size)
    ch.has_title = False
    ch.has_legend = True
    ch.legend.position = XL_LEGEND_POSITION.TOP
    ch.legend.include_in_layout = False
    ch.legend.font.size = Pt(size)
    ch.legend.font.color.rgb = rgb(INK)
    p = ch.plots[0]
    p.gap_width = 60
    p.overlap = -8
    p.has_data_labels = True
    dl = p.data_labels
    dl.number_format = fmt
    dl.number_format_is_linked = False
    dl.position = XL_LABEL_POSITION.OUTSIDE_END
    dl.font.size = Pt(size)
    dl.font.color.rgb = rgb(INK)
    for s, (_, _, col) in zip(p.series, series):
        s.format.fill.solid()
        s.format.fill.fore_color.rgb = rgb(col)
    va = ch.value_axis
    va.visible = False
    va.has_major_gridlines = False
    va.minimum_scale = 0
    if vmax:
        va.maximum_scale = vmax
    ca = ch.category_axis
    ca.major_tick_mark = XL_TICK_MARK.NONE
    ca.format.line.color.rgb = rgb(BORDER)
    ca.tick_labels.font.size = Pt(size)
    ca.tick_labels.font.color.rgb = rgb(INK)
    if horizontal:
        ca.reverse_order = True
    return gf


def curva_chart(slide, x, y, w, h, datos, alt=""):
    """Curva de carga laborable normalizada (% del pico de cada segmento) con la franja de hora punta sombreada."""
    px, py, pw, ph = 0.07, 0.13, 0.9, 0.72
    cl, mx = datos.curva["CLIENTE_LIBRE"], datos.curva["REGULADO_MAXIMETRO"]
    horas = [h_ for h_, _, _ in cl]
    hp_idx = [i for i, (_, _, hp) in enumerate(cl) if hp]
    # sombreado de hora punta detrás del gráfico (posición exacta gracias al layout manual del área de trazado)
    i0, i1 = min(hp_idx), max(hp_idx) + 1
    bx = x + w * (px + pw * i0 / len(horas))
    bw = w * pw * (i1 - i0) / len(horas)
    box(slide, bx, y + h * py, bw, h * ph, fill=BANDA_HP, line=None, shape=MSO_SHAPE.RECTANGLE, radius=None, name="BandaHoraPunta")
    text(slide, bx - 0.4, y + h * py + 0.04, bw + 0.8, 0.3, {"t": "Hora punta 18:00–23:00", "s": 10, "c": INK2, "al": "c", "b": True})
    cd = CategoryChartData()
    cd.categories = horas
    pico_cl = max(v for _, v, _ in cl)
    pico_mx = max(v for _, v, _ in mx)
    cd.add_series("Clientes Libres", [round(100 * v / pico_cl, 1) for _, v, _ in cl])
    cd.add_series("Maxímetros", [round(100 * v / pico_mx, 1) for _, v, _ in mx])
    gf = slide.shapes.add_chart(XL_CHART_TYPE.LINE, Inches(x), Inches(y), Inches(w), Inches(h), cd)
    _alt(gf, alt)
    ch = gf.chart
    _estilo_base(ch, 11)
    ch.has_title = False
    _plot_layout(ch, px, py, pw, ph)
    ch.has_legend = True
    ch.legend.position = XL_LEGEND_POSITION.TOP
    ch.legend.include_in_layout = True
    ch.legend.font.size = Pt(11)
    ch.legend.font.color.rgb = rgb(INK)
    for s, col in zip(ch.plots[0].series, (SERIE_CL, SERIE_MX)):
        s.smooth = False
        s.marker.style = XL_MARKER_STYLE.NONE
        s.format.line.color.rgb = rgb(col)
        s.format.line.width = Pt(2.25)
    va = ch.value_axis
    va.minimum_scale = 0
    va.maximum_scale = 100
    va.major_unit = 25
    va.has_major_gridlines = True
    va.major_gridlines.format.line.color.rgb = rgb("E3E3E3")
    va.major_gridlines.format.line.width = Pt(0.75)
    va.format.line.fill.background()
    va.tick_labels.number_format = '0"%"'
    va.tick_labels.number_format_is_linked = False
    va.tick_labels.font.size = Pt(10)
    va.major_tick_mark = XL_TICK_MARK.NONE
    ca = ch.category_axis
    ca.major_tick_mark = XL_TICK_MARK.NONE
    ca.format.line.color.rgb = rgb(BORDER)
    ca.tick_labels.font.size = Pt(10)
    cat_ax = ch._chartSpace.find(".//" + qn("c:catAx"))
    nomulti = cat_ax.find(qn("c:noMultiLvlLbl"))
    for tag, val in (("tickLblSkip", 8), ("tickMarkSkip", 4)):
        el = etree.Element(qn(f"c:{tag}"))
        el.set("val", str(val))
        if nomulti is not None:
            nomulti.addprevious(el)
        else:
            cat_ax.append(el)
    return gf


# ---------------------------------------------------------------- armado de diapositivas
class Deck:
    def __init__(self, plantilla, titulo):
        self.prs = Presentation(plantilla)
        prs = self.prs
        # recursos gráficos de la plantilla (logo y mira blancos para fondos oscuros)
        s1, s3 = prs.slides[0], prs.slides[2]
        self.logo_blanco = next(s.image.blob for s in s1.shapes if s.shape_type == 13)
        self.mira_blanca = next(s.image.blob for s in s3.shapes if s.shape_type == 13 and s.image.size[0] < 400)
        s2 = prs.slides[1]
        self.portada_xml = {s.name: copy.deepcopy(s._element) for s in s2.shapes}
        # eliminar todas las diapositivas del avance (se conservan patrón y diseños)
        lst = prs.slides._sldIdLst
        for sid in list(lst):
            prs.part.drop_rel(sid.rId)
            lst.remove(sid)
        self.lay = {l.name: l for l in prs.slide_layouts}
        prs.core_properties.title = titulo
        prs.core_properties.author = "Grupo 1 (AJREAR) - Ingeniería de Datos UTEC"
        prs.core_properties.subject = "Proyecto Integrador - Luz del Sur - Clientes Libres y Maxímetros"

    def _numero(self, slide):
        for ph in slide.slide_layout.placeholders:
            if ph.placeholder_format.type == PP_PLACEHOLDER.SLIDE_NUMBER:
                slide.shapes._spTree.append(copy.deepcopy(ph._element))

    def _limpiar_placeholders(self, slide):
        for ph in list(slide.placeholders):
            ph._element.getparent().remove(ph._element)

    def contenido(self, etiqueta, titulo, notas=None):
        s = self.prs.slides.add_slide(self.lay["Title only"])
        self._limpiar_placeholders(s)
        self._numero(s)
        if etiqueta:
            pill(s, X0 + 0.04, 1.17, etiqueta)
        text(s, X0, 1.52, W, 0.7, {"t": titulo, "s": 28, "b": True, "c": INK}, name="Titulo")
        if notas:
            s.notes_slide.notes_text_frame.text = notas
        return s

    def oscura(self, notas=None):
        s = self.prs.slides.add_slide(self.lay["TITLE"])
        self._limpiar_placeholders(s)
        s.background.fill.solid()
        s.background.fill.fore_color.rgb = rgb("4D4B4C")
        if notas:
            s.notes_slide.notes_text_frame.text = notas
        return s

    def marca_oscura(self, s):
        s.shapes.add_picture(io.BytesIO(self.logo_blanco), Inches(0.77), Inches(0.4), Inches(3.16), Inches(0.77))
        s.shapes.add_picture(io.BytesIO(self.mira_blanca), Inches(11.96), Inches(0.57), Inches(0.55), Inches(0.58))

    def portada(self, subtitulo, linea1, linea2, notas=None):
        s = self.prs.slides.add_slide(self.lay["Título"])
        self._limpiar_placeholders(s)
        self._numero(s)
        for nombre in ("Google Shape;55;p10", "Google Shape;56;p10"):
            s.shapes._spTree.append(copy.deepcopy(self.portada_xml[nombre]))
        text(s, 8.45, 2.75, 4.4, 0.4, {"t": subtitulo, "s": 14, "b": True, "c": CYAN})
        text(s, 8.45, 3.15, 4.4, 1.0, [{"t": linea1, "s": 13, "c": WHITE, "b": True, "sa": 2}, {"t": linea2, "s": 12, "c": WHITE}])
        text(s, 8.45, 4.3, 4.4, 0.35, {"t": "Integrantes", "s": 13, "b": True, "c": CYAN})
        text(s, 8.45, 4.65, 4.4, 1.75, [{"t": nm, "s": 13, "c": WHITE, "bullet": True, "sa": 1} for nm in INTEGRANTES])
        if notas:
            s.notes_slide.notes_text_frame.text = notas
        return s

    def separador(self, numero, titulo, items, notas=None):
        s = self.oscura(notas)
        self.marca_oscura(s)
        text(s, X0, 1.9, 3, 1.2, {"t": numero, "s": 72, "b": True, "c": CYAN})
        text(s, X0, 3.15, 11.5, 0.9, {"t": titulo, "s": 36, "b": True, "c": WHITE})
        text(s, X0, 4.2, 11.5, 2.2, [{"t": it, "s": 15, "c": DARK_TXT, "bullet": True, "bc": CYAN, "sa": 5} for it in items])
        return s

    def gracias(self, extra=None):
        s = self.oscura()
        text(s, 1, 2.75, 11.33, 1.3, {"t": "¡Gracias!", "s": 66, "c": WHITE, "al": "c"})
        if extra:
            text(s, 1, 4.2, 11.33, 0.9, {"t": extra, "s": 14, "c": DARK_TXT, "al": "c"})
        return s

    def guardar(self, ruta):
        self.prs.save(ruta)


def card(s, x, y, w, h, num, titulo, cuerpo, size=12.5, tit_size=15, fill=WHITE):
    box(s, x, y, w, h, fill=fill)
    if num:
        badge(s, x + 0.2, y + 0.2, num)
        text(s, x + 0.72, y + 0.17, w - 0.85, 0.5, {"t": titulo, "s": tit_size, "b": True}, anchor="m")
    else:
        text(s, x + 0.2, y + 0.17, w - 0.35, 0.5, {"t": titulo, "s": tit_size, "b": True}, anchor="m")
    if cuerpo:
        paras = [c if isinstance(c, dict) else {"t": c, "bullet": True, "sa": 6} for c in cuerpo]
        text(s, x + 0.2, y + 0.8, w - 0.38, h - 0.95, paras, size=size)


def stat(s, x, y, w, valor, etiqueta, fill=WHITE, h=1.3, vsize=30, lsize=12, vcolor=INK, line=BORDER):
    box(s, x, y, w, h, fill=fill, line=line)
    text(s, x + 0.15, y + 0.12, w - 0.3, 0.6, {"t": valor, "s": vsize, "b": True, "c": vcolor})
    text(s, x + 0.15, y + 0.72, w - 0.3, h - 0.8, {"t": etiqueta, "s": lsize, "c": INK2, "line": 1.0}, space_after=0)


def flecha_derecha(s, x, y, w=0.3, color=INK2):
    arrow(s, x, y, x + w, y, color=color, w=1.75)


def icono(s, nombre, x, y, d, color="tinta"):
    """Icono Lucide en PNG (scripts/assets/iconos/<nombre>_<color>.png)."""
    return s.shapes.add_picture(os.path.join(ICONOS, f"{nombre}_{color}.png"), Inches(x), Inches(y), Inches(d), Inches(d))


def circulo(s, x, y, d, nombre, fill=CYAN, color="tinta", line=None, lw=1.75, pad=0.24):
    """Icono dentro de un círculo: el motivo visual que se repite en la presentación ejecutiva."""
    box(s, x, y, d, d, fill=fill, line=line, lw=lw, shape=MSO_SHAPE.OVAL, radius=None)
    icono(s, nombre, x + d * pad, y + d * pad, d * (1 - 2 * pad), color)


def imagen(s, ruta, x, y, w, h, alt=""):
    """Inserta una captura ajustada al área sin deformarla (centrada)."""
    iw, ih = Image.open(ruta).size
    esc = min(w / iw, h / ih)
    ww, hh = iw * esc, ih * esc
    pic = s.shapes.add_picture(ruta, Inches(x + (w - ww) / 2), Inches(y + (h - hh) / 2), Inches(ww), Inches(hh))
    pic.line.color.rgb = rgb(BORDER)
    pic.line.width = Pt(0.75)
    if alt:
        pic._element.find(".//" + qn("p:cNvPr")).set("descr", alt)
    return pic


def centrado(s, cx, y, w, h, paras, **kw):
    return text(s, cx - w / 2, y, w, h, paras, align="c", **kw)


def panel_titulo(s, x, y, w, titulo, sub):
    text(s, x + 0.18, y + 0.1, w - 0.3, 0.62, [{"t": titulo, "s": 14, "b": True, "sa": 0}, {"t": sub, "s": 11, "c": INK2}])


def paneles_tablero(s, D, y, h):
    """Las tres visualizaciones del tablero AI/BI (mismas consultas sobre las vistas Gold), una por pregunta."""
    pw = (W - 2 * 0.3) / 3
    dias = [(f[8:10], a) for f, a, _ in D.alertas_dia if a > 0]
    paneles = [
        ("¿A quién llamar hoy?", "Suministros con desvío alto de consumo por día (marzo)"),
        ("¿Qué tarifa revisar?", "Posibles recalificaciones por tarifa"),
        ("¿Qué medidor visitar primero?", "Maxímetros por estado de la telemetría"),
    ]
    for i, (tit, sub) in enumerate(paneles):
        x = X0 + i * (pw + 0.3)
        box(s, x, y, pw, h)
        panel_titulo(s, x, y, pw, tit, sub)
    ch_y, ch_h = y + 0.75, h - 0.85
    bar_chart(s, X0 + 0.05, ch_y, pw - 0.1, ch_h, [d for d, _ in dias], [a for _, a in dias], [SERIE_MX] * len(dias),
              horizontal=False, gap=35, etiquetas=False, size=10,
              alt="Columnas: suministros con desvío de consumo alto (>= 50 %) por día de marzo 2025")
    x2 = X0 + pw + 0.3
    bar_chart(s, x2 + 0.05, ch_y, pw - 0.1, ch_h, [t for t, _, _ in D.recalif_tarifa], [v for _, v, _ in D.recalif_tarifa],
              [SERIE_CL] * len(D.recalif_tarifa), horizontal=False, gap=60, size=11,
              alt="Columnas: posibles recalificaciones tarifarias por opción tarifaria")
    x3 = X0 + 2 * (pw + 0.3)
    bar_chart(s, x3 + 0.05, ch_y, pw - 0.1, ch_h, [ESTADOS[r["estado_telemetria"]] for r in D.tel_mx],
              [int(r["suministros"]) for r in D.tel_mx],
              [NEUTRO if r["estado_telemetria"] == "OK" else SERIE_MX for r in D.tel_mx], size=10,
              alt="Barras: maxímetros por estado de la telemetría")


# ================================================================ PRESENTACIÓN EJECUTIVA
def ejecutiva(plantilla, D, destino, capturas):
    """10 diapositivas, 6 minutos, un expositor: estructura de la asesoría final (ver asesoria final/)."""
    k = Deck(plantilla, "Proyecto Integrador G1 - Presentación ejecutiva")
    notas = {g["n"]: f"[{g['seg']} s] {g['texto']}" for g in guion_ejecutivo.guion(D)}
    pct_mx = 100 * D.mx_atencion / D.mx_total
    cl, mx = D.lect["CLIENTE_LIBRE"], D.lect["REGULADO_MAXIMETRO"]

    # 1 Portada
    k.portada("PROYECTO INTEGRADOR · FINAL", "Visibilidad diaria de grandes clientes · Luz del Sur",
              "Presentación ejecutiva · Grupo 1 (AJREAR) · Docente: Mg. Angel Tintaya Monroy", notas=notas[1])

    # 2 Gancho
    s = k.contenido("LA PREGUNTA", "¿Cuánto tarda en verse un problema de un gran cliente?", notas=notas[2])
    mitad = (W - 0.4) / 2
    for i, (ic, fill, col_ic, valor, col_v, etiqueta) in enumerate([
            ("clock", CYAN, "tinta", "15 min", SERIE_CL, "cada cuánto mide cada medidor"),
            ("calendardays", SERIE_MX, "blanco", "1 mes", SERIE_MX, "lo que puede tardar hoy en verse:\nrecién al facturar")]):
        cx = X0 + mitad / 2 + i * (mitad + 0.4)
        circulo(s, cx - 0.5, 2.45, 1.0, ic, fill=fill, color=col_ic)
        centrado(s, cx, 3.55, mitad, 1.2, {"t": valor, "s": 66, "b": True, "c": col_v}, anchor="m")
        centrado(s, cx, 4.8, mitad, 0.75, [{"t": ln_, "s": 17, "c": INK, "sa": 0} for ln_ in etiqueta.split("\n")])
    line(s, X0 + mitad + 0.2, 2.6, X0 + mitad + 0.2, 5.4, color=BORDER, w=1.0)
    box(s, X0, 5.68, W, 0.67, fill=SOFT, line=None, inset=0.25, anchor="m", paras={
        "t": f"**{D.total_lecturas / 1e6:.0f} millones de lecturas** en un solo mes de **{n(D.total_sum)} grandes clientes**: "
             "el dato existe, falta convertirlo en decisiones oportunas.", "s": 15, "al": "c"})

    # 3 Problema de negocio
    s = k.contenido("PROBLEMA DE NEGOCIO", "Decidimos tarde sobre los clientes que más consumen", notas=notas[3])
    text(s, X0, 2.3, W, 0.5, {"t": "No hay visibilidad oportuna del consumo, la demanda y la medición de los grandes clientes.",
                              "s": 17, "b": True, "c": ACENTO})
    problemas = [
        ("wifioff", n(D.mx_atencion), "medidores con fallas", f"{pct(pct_mx)} de los maxímetros: sin comunicación, sin consumo o con huecos"),
        ("receipt", n(D.recalif), "tarifas por revisar", "la demanda medida no coincide con la calificación declarada"),
        ("trendingup", n(D.dias_alta), "cambios bruscos", "días de consumo con ≥ 50 % de diferencia frente a lo habitual"),
        ("files", "2 fuentes", "información dispersa", f"formatos y horarios distintos; {D.total_lecturas / 1e6:.0f} M de filas al mes"),
    ]
    tw = (W - 3 * 0.3) / 4
    for i, (ic, valor, etiqueta, sub) in enumerate(problemas):
        x = X0 + i * (tw + 0.3)
        box(s, x, 3.0, tw, 3.35)
        circulo(s, x + 0.25, 3.25, 0.85, ic, fill=SERIE_MX, color="blanco")
        text(s, x + 0.22, 4.2, tw - 0.4, 0.62, {"t": valor, "s": 30, "b": True})
        text(s, x + 0.22, 4.85, tw - 0.4, 0.4, {"t": etiqueta, "s": 14, "b": True}, space_after=0)
        text(s, x + 0.22, 5.28, tw - 0.4, 1.0, {"t": sub, "s": 12, "c": INK2}, space_after=0)

    # 4 Propuesta
    s = k.contenido("LA SOLUCIÓN", "Nuestra propuesta: tres Data Products, uno por decisión", notas=notas[4])
    for x, t in ((X0, "FUENTES"), (X0 + 2.85, "PLATAFORMA"), (X0 + 6.0, "DATA PRODUCT  →  QUIÉN LO USA Y PARA QUÉ")):
        text(s, x, 2.25, 5.5, 0.3, {"t": t, "s": 11, "b": True, "c": INK2})
    for i, (nom, sub) in enumerate([("Clientes Libres", f"{n(cl['suministros'])} suministros"),
                                    ("Maxímetros", f"{n(mx['suministros'])} suministros")]):
        y = 2.75 + i * 1.7
        box(s, X0, y, 2.3, 1.15)
        icono(s, "filespreadsheet", X0 + 0.18, y + 0.35, 0.45, "azul")
        text(s, X0 + 0.75, y + 0.2, 1.5, 0.8, [{"t": nom, "s": 14, "b": True, "sa": 2}, {"t": sub, "s": 12, "c": INK2}], anchor="m")
        arrow(s, X0 + 2.33, y + 0.575, X0 + 2.82, y + 0.575, color=INK2, w=1.75)
    px = X0 + 2.85
    box(s, px, 2.75, 2.55, 2.85, fill=CYAN, line=None)
    icono(s, "layers", px + 0.97, 2.95, 0.6, "tinta")
    centrado(s, px + 1.275, 3.65, 2.4, 1.8, [{"t": "Plataforma de datos", "s": 16, "b": True, "sa": 2},
                                             {"t": "Grandes Clientes", "s": 14, "sa": 8},
                                             {"t": "Medición limpia y unificada", "s": 12, "sa": 2},
                                             {"t": "Databricks + Unity Catalog", "s": 12}])
    dps = [("01", "Consumo Diario", "Comercial · Grandes Clientes", "briefcase", "Ejecutivos de cuenta", "¿a quién llamar hoy?"),
           ("02", "Máxima Demanda", "Comercial · Tarifas", "calculator", "Gestión Tarifaria", "¿qué tarifa revisar?"),
           ("03", "Salud de la Telemetría", "Operaciones · Medición", "wrench", "Medición y cuadrillas", "¿qué medidor visitar primero?")]
    rx, rw = X0 + 6.0, W - 6.0
    for i, (num, nom, dom, ic, quien, pregunta) in enumerate(dps):
        y = 2.65 + i * 1.1
        box(s, rx, y, rw, 1.0)
        badge(s, rx + 0.18, y + 0.29, num)
        text(s, rx + 0.72, y + 0.12, 2.15, 0.78, [{"t": nom, "s": 14, "b": True, "sa": 1}, {"t": dom, "s": 11, "c": INK2}], anchor="m")
        line(s, rx + 2.9, y + 0.18, rx + 2.9, y + 0.82, color="E3E3E3", w=0.75)
        icono(s, ic, rx + 3.03, y + 0.29, 0.42, "azul")
        text(s, rx + 3.53, y + 0.12, rw - 3.6, 0.78, [{"t": quien, "s": 12.5, "b": True, "sa": 1}, {"t": pregunta, "s": 11.5, "c": INK2}], anchor="m")
        arrow(s, px + 2.58, y + 0.5, rx - 0.03, y + 0.5, color=INK2, w=1.5)
    text(s, X0, 6.0, W, 0.35, {"t": "Cada Data Product tiene dueño de negocio, contrato de datos y nivel de servicio (SLO).", "s": 13, "c": INK2})

    # 5 Valor generado
    s = k.contenido("BUSINESS OUTCOME", "Valor generado: de reaccionar a anticipar", notas=notas[5])
    text(s, X0, 2.25, W, 0.4, {"t": "Beneficios esperados, dimensionados con los datos reales de marzo 2025", "s": 14, "c": INK2})
    valores = [
        ("trendingup", "Más ingreso por potencia", f"{n(D.recalif)} tarifas para recalificar"),
        ("shieldcheck", "Menos energía sin facturar", f"{n(D.mx_atencion)} medidores a corregir, {n(D.prio1)} urgentes"),
        ("phonecall", "Clientes atendidos antes del reclamo", f"{n(D.dias_alta)} desvíos de consumo para contacto proactivo"),
        ("hourglass", "Detección en días, no al facturar", "se actualiza al llegar cada archivo (SLO ≤ 8 días)"),
    ]
    cw = W / 4
    for i, (ic, etiqueta, dato) in enumerate(valores):
        cx = X0 + cw * (i + 0.5)
        circulo(s, cx - 0.62, 2.85, 1.24, ic, fill=WHITE, color="azul", line=CYAN_B, pad=0.27)
        centrado(s, cx, 4.3, cw - 0.25, 0.75, {"t": etiqueta, "s": 17, "b": True, "line": 1.0}, anchor="t")
        centrado(s, cx, 5.1, cw - 0.35, 0.8, {"t": dato, "s": 13, "c": INK2})
    text(s, X0, 6.02, W, 0.33, {"t": "Estimaciones de alcance; el impacto económico se medirá en un piloto con cada área.", "s": 11, "c": MUTED})

    # 6 Construcción del Data Product
    s = k.contenido("CONSTRUCCIÓN", "Cómo se construye: del archivo al tablero", notas=notas[6])
    etapas = [("filespreadsheet", "CSV", "2 archivos de medición", "cons"), ("workflow", "Airflow", "carga semanal", "cons"),
              ("cloud", "Data Lake", "Azure · zona Raw", "raw"), ("database", "Bronze", "copia fiel", "bronze"),
              ("layers", "Silver", "limpio y unificado", "silver"), ("filecheck", "Gold", "3 Data Products", "gold"),
              ("layoutdashboard", "Tablero", "AI/BI y SQL", "cons")]
    ew, gap = 1.45, (W - 7 * 1.45) / 6
    for i, (ic, tit, sub, capa) in enumerate(etapas):
        x = X0 + i * (ew + gap)
        box(s, x, 2.35, ew, 1.35, fill=CAPA[capa])
        icono(s, ic, x + ew / 2 - 0.22, 2.48, 0.44, "tinta")
        centrado(s, x + ew / 2, 2.98, ew - 0.08, 0.7, [{"t": tit, "s": 13, "b": True, "sa": 0}, {"t": sub, "s": 10, "c": INK2, "line": 0.95}])
        if i < 6:
            arrow(s, x + ew + 0.02, 3.02, x + ew + gap - 0.02, 3.02, color=INK2, w=1.5)
    gx = X0 + 5 * (ew + gap) + ew / 2
    arrow(s, gx, 3.72, gx, 4.03, color=INK2, w=1.5)
    box(s, X0, 4.05, W, 0.55, fill=SOFT, line=None, inset=0.2, anchor="m", paras={
        "t": "**DATA MESH:** cada dominio es dueño de su Data Product; la plataforma aplica las mismas reglas de calidad y gobierno",
        "s": 12.5, "al": "c"})
    dw = (W - 2 * 0.3) / 3
    dominios = [("briefcase", "Comercial · Grandes Clientes", "DP1 Consumo Diario", "Ejecutivos de cuenta y facturación"),
                ("calculator", "Comercial · Tarifas", "DP2 Máxima Demanda", "Gestión Tarifaria y planeamiento"),
                ("wrench", "Operaciones · Medición", "DP3 Salud de la Telemetría", "Jefatura de medición y cuadrillas")]
    for i, (ic, dom, dp, quien) in enumerate(dominios):
        x = X0 + i * (dw + 0.3)
        arrow(s, x + dw / 2, 4.62, x + dw / 2, 4.93, color=INK2, w=1.5)
        box(s, x, 4.95, dw, 1.4)
        circulo(s, x + 0.2, 5.22, 0.8, ic, fill=CYAN)
        text(s, x + 1.15, 5.05, dw - 1.25, 1.2, [{"t": dom, "s": 13.5, "b": True, "sa": 2}, {"t": dp, "s": 12, "sa": 2},
                                                {"t": quien, "s": 11, "c": INK2}], anchor="m")

    # 7 Integración de datos
    s = k.contenido("INTEGRACIÓN", "Cómo se integran las fuentes en los Data Products", notas=notas[7])
    archivos = [("202503 Clientes Libres LDS.csv", f"{float(cl['lecturas']) / 1e6:.1f} M lecturas cada 15 min", "separador ‘;’ · hora al final del intervalo"),
                ("202503 maximetros LDS_lote_0.csv", f"{float(mx['lecturas']) / 1e6:.1f} M lecturas cada 15 min", "separador ‘,’ · hora al inicio del intervalo")]
    for i, (nom, l1, l2) in enumerate(archivos):
        y = 2.75 + i * 1.8
        box(s, X0, y, 3.3, 1.15)
        icono(s, "filespreadsheet", X0 + 0.15, y + 0.35, 0.45, "azul")
        text(s, X0 + 0.7, y + 0.1, 2.55, 0.95, [{"t": nom, "s": 10.5, "b": True, "f": MONO, "sa": 3}, {"t": l1, "s": 11, "c": INK2, "sa": 0},
                                               {"t": l2, "s": 10.5, "c": INK2}], anchor="m")
        arrow(s, X0 + 3.33, y + 0.575, X0 + 3.92, y + 0.575, color=INK2, w=1.75)
    mx0 = X0 + 3.95
    box(s, mx0, 2.35, 3.5, 4.0, fill=CAPA["silver"], line=BORDER)
    text(s, mx0 + 0.2, 2.45, 3.1, 0.4, {"t": "Un solo modelo (capa Silver)", "s": 14, "b": True})
    entidades = [("users", "Suministros", f"{n(D.total_sum)} · dimensión común"),
                 ("activity", "Lecturas de 15 min", f"{n(D.total_lecturas)} · hora normalizada"),
                 ("calendardays", "Consumo diario", f"{n(D.dias)} suministro-día")]
    for i, (ic, nom, sub) in enumerate(entidades):
        y = 2.95 + i * 1.08
        box(s, mx0 + 0.2, y, 3.1, 0.92)
        icono(s, ic, mx0 + 0.35, y + 0.25, 0.42, "azul")
        text(s, mx0 + 0.9, y + 0.08, 2.35, 0.78, [{"t": nom, "s": 13, "b": True, "sa": 1}, {"t": sub, "s": 11, "c": INK2}], anchor="m")
    rx = X0 + 8.1
    for i, (num, nom, sub) in enumerate([("01", "Consumo Diario", "2 vistas · Comercial · Grandes Clientes"),
                                         ("02", "Máxima Demanda", "3 vistas · Comercial · Tarifas"),
                                         ("03", "Salud de la Telemetría", "2 vistas · Operaciones · Medición")]):
        y = 2.55 + i * 1.3
        box(s, rx, y, W - 8.1, 1.0, fill=CAPA["gold"])
        badge(s, rx + 0.18, y + 0.29, num, fill=WHITE)
        text(s, rx + 0.72, y + 0.1, W - 8.95, 0.8, [{"t": nom, "s": 13.5, "b": True, "sa": 1}, {"t": sub, "s": 10.5, "c": INK2}], anchor="m")
        arrow(s, mx0 + 3.53, y + 0.5, rx - 0.03, y + 0.5, color=INK2, w=1.5)

    # 8 Tablero
    s = k.contenido("TABLERO", "El tablero responde tres preguntas de negocio", notas=notas[8])
    if capturas.get("tablero"):
        text(s, X0, 2.25, W, 0.4, {"t": "¿A quién llamar hoy?  ·  ¿Qué tarifa revisar?  ·  ¿Qué medidor visitar primero?", "s": 15, "b": True, "c": ACENTO})
        imagen(s, capturas["tablero"], X0, 2.75, W, 3.6, alt="Captura del tablero AI/BI G1 · Grandes clientes Luz del Sur en Databricks")
    else:
        paneles_tablero(s, D, 2.3, 4.05)
    text(s, X0, 6.4, 10.8, 0.3, {"t": "Tablero AI/BI «G1 · Grandes clientes Luz del Sur» en Databricks, sobre las vistas Gold de los tres Data Products",
                                 "s": 10.5, "c": MUTED})

    # 9 Roadmap
    s = k.contenido("ROADMAP", "Hoja de ruta: del piloto a la operación", notas=notas[9])
    hitos = [("Oct 2026", "COMPLETADO", True, "check", ["Ingesta automática con Airflow", "Datos crudos en Azure Data Lake"]),
             ("Dic 2026", "ACTUAL", True, "check", ["3 Data Products en Databricks", "Calidad y contratos automáticos", "Tablero para las áreas"]),
             ("Q1 2027", "PRÓXIMO", False, "arrowright", ["Producción: corre al llegar cada archivo", "Accesos por grupo y dominio", "Alertas por correo a cada área"]),
             ("Q2 2027", "SIGUIENTE", False, "rocket", ["12 meses de historia", "Validar reglas con Gestión Tarifaria", "Pronóstico de demanda (ML)"])]
    cw = W / 4
    arrow(s, X0 + cw * 0.5 + 0.5, 2.95, X0 + cw * 3.5 - 0.5, 2.95, color=BORDER, w=2.0)
    for i, (fecha, estado, hecho, ic, items) in enumerate(hitos):
        cx = X0 + cw * (i + 0.5)
        if hecho:
            circulo(s, cx - 0.45, 2.5, 0.9, ic, fill=CYAN)
        else:
            circulo(s, cx - 0.45, 2.5, 0.9, ic, fill=WHITE, color="azul", line=CYAN_B)
        centrado(s, cx, 3.55, cw - 0.2, 0.45, {"t": fecha, "s": 20, "b": True})
        pw_ = 0.36 + 0.095 * len(estado) * 10 / 11
        pill(s, cx - pw_ / 2, 4.05, estado, fill=CYAN if hecho else SOFT, size=10, h=0.28, w=pw_)
        text(s, cx - cw / 2 + 0.2, 4.55, cw - 0.4, 1.8, [{"t": it, "bullet": True, "sa": 5} for it in items], size=12.5)

    # 10 Cierre
    s = k.oscura(notas=notas[10])
    k.marca_oscura(s)
    text(s, X0, 1.85, W, 0.45, {"t": "DE LOS DATOS A MEJORES DECISIONES", "s": 16, "b": True, "c": CYAN})
    text(s, X0, 2.4, W, 1.7, {"t": "Ver en días lo que hoy vemos al facturar.", "s": 44, "b": True, "c": WHITE, "line": 1.0})
    text(s, X0, 4.2, 9.5, 0.9, {"t": "**Decisión que pedimos:** nombrar a los owners de los tres dominios y aprobar el paso a producción.",
                                "s": 17, "c": DARK_TXT})
    text(s, X0, 5.35, 6, 0.8, {"t": "¡Gracias!", "s": 34, "c": WHITE})
    k.guardar(destino)
    return len(k.prs.slides)


# ================================================================ PRESENTACIÓN TÉCNICA
def tecnica(plantilla, D, destino, capturas):
    k = Deck(plantilla, "Proyecto Integrador G1 - Presentación técnica")
    run = D.run
    cl, mx = D.lect["CLIENTE_LIBRE"], D.lect["REGULADO_MAXIMETRO"]

    k.portada("PROYECTO INTEGRADOR · FINAL", "Data Products de grandes clientes · Luz del Sur",
              "Presentación técnica · Grupo 1 (AJREAR) · Docente: Mg. Angel Tintaya Monroy")

    s = k.contenido(None, "Contenido")
    agenda = [
        ("1", "Negocio y Data Products", "Problema, consumidores, productos y valor medido"),
        ("2", "Arquitectura Data Mesh", "Dominios, principios, Medallion, consumo y gobierno"),
        ("3", "Fuentes y pipelines", "Airflow, workflow en Databricks, Bronze, Silver y Gold"),
        ("4", "Validaciones y manejo de errores", "Reglas por capa, cuarentena, contratos y severidades"),
        ("5", "Resultados y evidencia", "Hallazgos, tablero, ejecución, catálogo y diccionario"),
        ("6", "Anexos", "Asesoría y feedback aplicados, rúbrica y supuestos"),
    ]
    aw = (W - 0.3) / 2
    for i, (num, tit, sub) in enumerate(agenda):
        col, fila = i % 2, i // 2
        x, y = X0 + col * (aw + 0.3), CT + fila * 1.32
        box(s, x, y, aw, 1.1)
        badge(s, x + 0.25, y + 0.33, num)
        text(s, x + 0.85, y + 0.14, aw - 1.0, 0.45, {"t": tit, "s": 16, "b": True})
        text(s, x + 0.85, y + 0.56, aw - 1.0, 0.45, {"t": sub, "s": 12, "c": INK2})

    # ================= 1. Negocio y Data Products
    k.separador("01", "Negocio y Data Products", [
        "Problema de negocio que resuelve", "Consumidores y decisiones que facilita",
        "Los tres Data Products", "Valor demostrado con los datos de marzo 2025"])

    s = k.contenido("NEGOCIO", "Del síntoma al problema de negocio")
    box(s, X0, CT, 4.6, 3.95, fill=SOFT)
    text(s, X0 + 0.25, CT + 0.2, 4.1, 0.35, {"t": "AVANCE PARCIAL · SÍNTOMA", "s": 12, "b": True, "c": INK2})
    text(s, X0 + 0.25, CT + 0.6, 4.1, 1.4, {"t": "“Las lecturas llegan apiladas y en desorden, una fila por intervalo de 15 minutos.”", "s": 15, "i": True, "c": INK2})
    text(s, X0 + 0.25, CT + 2.0, 4.1, 1.9, [
        {"t": "Feedback del docente:", "b": True, "s": 12.5, "sa": 3},
        {"t": "“Reformular el problema como problema del negocio y no síntoma, ej. ‘No se cuenta con visibilidad diaria y oportuna del consumo de los clientes’.”", "s": 12.5, "c": INK2},
    ])
    flecha_derecha(s, X0 + 4.68, CT + 1.95, 0.4)
    x2 = X0 + 5.2
    box(s, x2, CT, W - 5.2, 3.95)
    text(s, x2 + 0.25, CT + 0.2, 6.0, 0.35, {"t": "PROYECTO FINAL · PROBLEMA DE NEGOCIO", "s": 12, "b": True, "c": ACENTO})
    text(s, x2 + 0.25, CT + 0.6, 6.1, 1.1, {"t": "No se cuenta con visibilidad diaria y oportuna del consumo, la máxima demanda y el estado de "
                                               "la medición de los grandes clientes: hoy se conocen al facturar.", "s": 15, "b": True})
    text(s, x2 + 0.25, CT + 1.8, 6.1, 2.1, [
        {"t": "Preguntas de negocio que responde cada Data Product", "b": True, "s": 12.5, "sa": 5},
        {"t": "**DP1:** ¿qué cliente consume hoy distinto a su patrón habitual?", "bullet": True, "sa": 4},
        {"t": "**DP2:** ¿quién supera su demanda típica o tiene la calificación tarifaria desactualizada?", "bullet": True, "sa": 4},
        {"t": "**DP3:** ¿qué medidores dejaron de comunicar o registran cero, y cuáles atender primero?", "bullet": True},
    ], size=12.5)

    s = k.contenido("NEGOCIO", "Consumidores, uso y decisiones que facilita")
    filas = [["Data Product", "Consumidor", "Cómo usa la información", "Decisión que facilita"]]
    for ruta in sorted(os.listdir(os.path.join(ROOT, "contracts"))):
        c = yaml.safe_load(open(os.path.join(ROOT, "contracts", ruta), encoding="utf-8"))
        dec = {
            "dp_consumo_diario": ["Contactar al cliente ante alerta ALTA", "Conciliar energía antes del cierre", "Responder reclamos con evidencia"],
            "dp_maxima_demanda": ["Recalificar o confirmar la tarifa", "Recomendar desplazar carga", "Dimensionar la red por franja"],
            "dp_salud_telemetria": ["Priorizar la revisión del medidor", "Programar la visita de campo", "Anticipar facturas estimadas"],
        }[c["data_product"]["id"]]
        for j, con in enumerate(c["consumidores"]):
            filas.append([{"t": c["data_product"]["nombre"], "b": True} if j == 0 else "", con["rol"], con["uso"], dec[j]])
    table(s, X0, CT, W, filas, [2.2, 2.6, 4.6, 2.9], size=10.5, row_h=0.33, name="TablaConsumidores")

    s = k.contenido("DATA PRODUCTS", "Tres Data Products, uno por decisión de negocio")
    dps = [
        ("01", "Consumo Diario de Clientes", "Comercial · Grandes Clientes",
         ["**Consume:** ejecutivos de cuenta, facturación, atención al cliente",
          "**Decide:** contacto proactivo ante desvíos y conciliación antes del cierre",
          f"**Hoy:** {n(D.dias)} días-suministro evaluados; {n(D.dias_alta)} con desvío ALTO"]),
        ("02", "Monitoreo de Máxima Demanda", "Comercial · Tarifas",
         ["**Consume:** gestión tarifaria, ejecutivos de cuenta, planeamiento de red",
          "**Decide:** revisar calificaciones y asesorar para desplazar picos fuera de punta",
          f"**Hoy:** {n(D.picos)} picos atípicos, {n(D.picos_alta)} de severidad alta"]),
        ("03", "Salud de la Telemetría", "Operaciones · Medición",
         ["**Consume:** jefatura de medición, cuadrillas de campo, facturación",
          "**Decide:** qué medidores visitar primero (prioridad 1 a 3)",
          f"**Hoy:** {n(D.mx_atencion)} maxímetros priorizados, {n(D.prio1)} en prioridad 1"]),
    ]
    cw = (W - 2 * 0.3) / 3
    for i, (num, nom, dom, cuerpo) in enumerate(dps):
        x = X0 + i * (cw + 0.3)
        box(s, x, CT, cw, 3.65)
        badge(s, x + 0.2, CT + 0.2, num)
        text(s, x + 0.72, CT + 0.15, cw - 0.85, 0.55, {"t": nom, "s": 15, "b": True}, anchor="m")
        pill(s, x + 0.22, CT + 0.82, dom, fill=SOFT, size=10.5, h=0.28)
        text(s, x + 0.2, CT + 1.3, cw - 0.38, 1.6, [{"t": c, "bullet": True, "sa": 7} for c in cuerpo], size=12)
        line(s, x + 0.2, CT + 2.82, x + cw - 0.2, CT + 2.82, color="E3E3E3", w=0.75)
        text(s, x + 0.2, CT + 2.87, cw - 0.38, 0.75, [{"t": v, "f": MONO, "s": 9.5, "c": INK2, "sa": 0} for v in VISTAS_DP[num]])
    text(s, X0, CT + 3.8, W, 0.3, {"t": "SLO común: actualización al llegar archivos (hoy semanal) · frescura ≤ 192 h · completitud ≥ 95 % · contrato YAML validado en cada ejecución",
                                   "s": 11, "c": INK2})

    s = k.contenido("VALOR", "Valor demostrado con los datos de marzo 2025")
    sw = (W - 2 * 0.3) / 3
    val = [
        (n(D.dias), "días-suministro evaluados (DP1)", f"{n(D.dias_alta)} con desvío ALTO (≥ 50 %) y {n(D.reactiv)} reactivaciones"),
        (n(D.recalif), "recalificaciones posibles (DP2)", f"{pct(100 * D.recalif / D.calificables)} de {n(D.calificables)} suministros calificables"),
        (n(D.picos), "picos atípicos de demanda (DP2)", f"{n(D.picos_alta)} de severidad ALTA (≥ 3 veces la mediana)"),
        (n(D.mx_atencion), "maxímetros a revisar (DP3)", f"{pct(100 * D.mx_atencion / D.mx_total)} del parque; {n(D.mx_tel['SIN_COMUNICACION']['suministros'])} sin comunicación"),
        (pct(D.cl_ok_pct), "Clientes Libres con telemetría OK", "la brecha de calidad está en los maxímetros"),
        (f"{D.total_gwh:,.0f} GWh", "energía del mes por suministro", f"{n(D.total_lecturas)} lecturas de 15 minutos"),
    ]
    for i, (v, et, sub) in enumerate(val):
        col, fila = i % 3, i // 3
        x, y = X0 + col * (sw + 0.3), CT + fila * 2.05
        box(s, x, y, sw, 1.8)
        text(s, x + 0.2, y + 0.12, sw - 0.4, 0.6, {"t": v, "s": 30, "b": True})
        text(s, x + 0.2, y + 0.75, sw - 0.4, 0.4, {"t": et, "s": 13, "b": True}, space_after=0)
        text(s, x + 0.2, y + 1.12, sw - 0.4, 0.62, {"t": sub, "s": 11.5, "c": INK2}, space_after=0)

    # ================= 2. Arquitectura Data Mesh
    k.separador("02", "Arquitectura Data Mesh", [
        "Dominios y owners  ·  Principios de Data Mesh", "Arquitectura Medallion y justificación del diseño",
        "Esquema de consumo  ·  Gobierno del dato"])

    s = k.contenido("DATA MESH", "Dominios dueños de cada Data Product")
    dominios = [
        ("Comercial · Grandes Clientes", "Jefatura de Grandes Clientes", "DP1 · Consumo Diario de Clientes", "dp_consumo_diario_suministro\ndp_consumo_mensual_suministro", "g1_cmc_consumo_*"),
        ("Comercial · Tarifas", "Jefatura de Gestión Tarifaria", "DP2 · Monitoreo de Máxima Demanda", "dp_maxima_demanda_mensual\ndp_alertas_maxima_demanda\ndp_curva_carga_segmento", "g1_cmc_demanda_*"),
        ("Operaciones · Medición", "Jefatura de Medición y Telemedida", "DP3 · Salud de la Telemetría", "dp_salud_telemetria_suministro\ndp_salud_telemetria_resumen", "g1_ops_telemetria_*"),
    ]
    dw = (W - 2 * 0.3) / 3
    for i, (dom, owner, dp, vistas, grupos) in enumerate(dominios):
        x = X0 + i * (dw + 0.3)
        box(s, x, CT, dw, 2.75)
        text(s, x + 0.2, CT + 0.15, dw - 0.4, 0.4, {"t": dom, "s": 15, "b": True})
        text(s, x + 0.2, CT + 0.6, dw - 0.4, 2.35, [
            {"t": f"**Owner:** {owner}", "sa": 4},
            {"t": f"**Producto:** {dp}", "sa": 4},
            {"t": "**Vistas Gold:**", "sa": 1},
            *[{"t": v, "f": MONO, "s": 10.5, "sa": 1} for v in vistas.split("\n")],
            {"t": f"**Grupos:** {grupos}", "sa": 0},
        ], size=12)
    box(s, X0, CT + 3.05, W, 0.8, fill=SOFT, inset=0.2, anchor="m", paras=[
        {"t": "**Equipo de datos del dominio:** Grupo 1 (AJREAR) construye y opera los tres productos sobre la plataforma común "
              "(Databricks + Unity Catalog), con una fuente compartida: las mediciones de 15 minutos.", "s": 12.5}])

    s = k.contenido("DATA MESH", "Los cuatro principios de Data Mesh aplicados")
    principios = [
        ("Propiedad por dominio", ["Cada DP tiene dominio, owner y equipo responsable en su contrato", "Etiqueta dominio en Unity Catalog"]),
        ("Datos como producto", ["Contrato YAML: propósito, consumidores, SLO y esquema", "Vistas descubribles y documentadas columna a columna"]),
        ("Plataforma self-service", ["Databricks serverless + Unity Catalog", "Asset Bundles: pipeline y tablero se despliegan con un comando"]),
        ("Gobierno federado computacional", ["Políticas como código: COMMENT obligatorio, Gold solo vistas, contratos", "Se validan solas en cada ejecución"]),
    ]
    pw_ = (W - 3 * 0.3) / 4
    for i, (tit, items) in enumerate(principios):
        x = X0 + i * (pw_ + 0.3)
        card(s, x, CT, pw_, 3.95, f"{i + 1:02d}", tit, items, size=12, tit_size=14)
        line(s, x + 0.2, CT + 2.85, x + pw_ - 0.2, CT + 2.85, color="E3E3E3", w=0.75)
        text(s, x + 0.2, CT + 2.92, pw_ - 0.35, 0.95, [{"t": "Evidencia", "s": 10.5, "b": True, "c": INK2, "sa": 1}] +
             [{"t": ev, "f": MONO, "s": 9.5, "c": INK2, "sa": 0} for ev in EVIDENCIA_MESH[i]])

    s = k.contenido("ARQUITECTURA", "Arquitectura Medallion: Raw → Bronze → Silver → Gold")
    cols5 = [
        ("raw", "Raw · ADLS Gen2", ["datalake@stmcdiade", "raw/airflow/G1/", "mediciones/", "fecha_carga=…/", "2 CSV (CL y MX)", "Carga: DAG Airflow"]),
        ("bronze", "Bronze", ["lds_clientes_libres_raw", "lds_maximetros_raw", "Todo STRING", "+ _rescued_data", "+ linaje de archivo", "replaceWhere por fecha"]),
        ("silver", "Silver", ["dim_suministro", "fact_lectura_15min", "consumo_diario_", "  suministro", "lecturas_cuarentena", "dq_resultados"]),
        ("gold", "Gold · vistas", ["DP1: 2 vistas", "DP2: 3 vistas", "DP3: 2 vistas", "COMMENT en todo", "Tags y contrato"]),
        ("cons", "Consumo", ["Tablero AI/BI", "SQL Warehouse", "Catalog Explorer", "Genie (propuesto)", "Grupos reader"]),
    ]
    ew, gap = 2.04, 0.38
    for i, (capa, tit, items) in enumerate(cols5):
        x = X0 + i * (ew + gap)
        box(s, x, CT, ew, 2.9)
        box(s, x, CT, ew, 0.5, fill=CAPA[capa], line=BORDER, radius=0.15, paras={"t": tit, "b": True, "s": 13, "al": "c"}, space_after=0)
        es_mono = {"raw": [0, 1, 2, 3], "bronze": [0, 1], "silver": [0, 1, 2, 3, 4, 5]}.get(capa, [])
        text(s, x + 0.1, CT + 0.6, ew - 0.18, 2.25, [{"t": it, "s": 10 if j in es_mono else 12, "f": MONO if j in es_mono else FONT,
                                                      "sa": 0 if (capa == "silver" and j == 2) or (capa == "raw" and j < 3) else 4} for j, it in enumerate(items)])
        if i < 4:
            flecha_derecha(s, x + ew + 0.04, CT + 1.4, gap - 0.08)
    box(s, X0, CT + 3.15, W, 0.8, fill=SOFT, inset=0.2, anchor="m", paras=[
        {"t": "**Transversal · Unity Catalog g1_catalog:** COMMENT en tablas, vistas y columnas · etiquetas de dominio y clasificación · "
              "linaje automático · contratos validados · resultados de calidad en silver.dq_resultados", "s": 12.5}])

    s = k.contenido("DISEÑO", "Justificación del diseño")
    decisiones = [
        ("Un producto por decisión", "Cada DP responde a un owner y a una decisión distinta; separarlos permite versionar, dar acceso y medir su uso de forma independiente."),
        ("Granos de negocio", "Suministro-día y suministro-mes: el grano en que se gestiona y factura; el detalle de 15 min queda en Silver para quien lo necesite."),
        ("Un modelo para ambos segmentos", "Clientes Libres y maxímetros conforman la misma dimensión y hechos, con la columna segmento: consultas y reglas únicas."),
        ("Gold solo con vistas", "Sin copias físicas: siempre consistentes con Silver, sin costo de almacenamiento y con linaje directo en Unity Catalog."),
        ("Hora normalizada", "Todo intervalo se expresa por su inicio (1–96 por día) y la hora punta se recalcula: lunes a sábado 18:00–23:00."),
        ("Reglas explícitas", "Umbrales de alerta, calificación y diagnóstico documentados en el COMMENT de cada columna y en el contrato."),
    ]
    dw = (W - 0.3) / 2
    for i, (tit, cuerpo) in enumerate(decisiones):
        col, fila = i % 2, i // 2
        x, y = X0 + col * (dw + 0.3), CT + fila * 1.33
        box(s, x, y, dw, 1.15)
        badge(s, x + 0.2, y + 0.2, str(i + 1), d=0.38, size=12)
        text(s, x + 0.72, y + 0.13, dw - 0.9, 0.38, {"t": tit, "s": 14, "b": True})
        text(s, x + 0.72, y + 0.5, dw - 0.9, 0.62, {"t": cuerpo, "s": 11.5, "c": INK2}, space_after=0)

    s = k.contenido("CONSUMO", "Esquema de consumo de los Data Products")
    box(s, X0, CT + 0.6, 2.7, 2.6, fill=CAPA["gold"], paras=[
        {"t": "Vistas Gold", "b": True, "s": 15, "al": "c", "sa": 6},
        {"t": "g1_catalog.gold.dp_*", "f": MONO, "s": 11, "al": "c", "sa": 6},
        {"t": "7 vistas · 3 productos", "s": 12, "al": "c"}])
    canales = [
        ("Tablero AI/BI", "Resumen y listas de trabajo por dominio (en el bundle)", "Implementado"),
        ("SQL Warehouse serverless", "Consultas SQL y conexión desde Excel / Power BI", "Implementado"),
        ("Catalog Explorer", "Descubrimiento: descripción, columnas, tags y linaje", "Implementado"),
        ("Genie", "Preguntas en lenguaje natural sobre las vistas", "Propuesto"),
    ]
    for i, (canal, uso, estado) in enumerate(canales):
        y = CT + i * 1.02
        box(s, X0 + 3.4, y, 4.9, 0.85)
        text(s, X0 + 3.55, y + 0.07, 3.4, 0.35, {"t": canal, "s": 13, "b": True})
        text(s, X0 + 3.55, y + 0.42, 4.6, 0.4, {"t": uso, "s": 11, "c": INK2})
        pill(s, X0 + 7.0, y + 0.1, estado, fill=CYAN if estado == "Implementado" else SOFT, size=9.5, h=0.26, w=1.15)
        arrow(s, X0 + 2.75, CT + 1.9, X0 + 3.35, y + 0.42, color=MUTED, w=1.0)
        arrow(s, X0 + 8.35, y + 0.42, X0 + 8.95, CT + 1.9, color=MUTED, w=1.0)
    box(s, X0 + 9.0, CT, W - 9.0, 3.95, paras=[
        {"t": "Consumidores", "b": True, "s": 15, "sa": 8},
        {"t": "Ejecutivos de grandes clientes", "bullet": True, "sa": 5},
        {"t": "Facturación y atención al cliente", "bullet": True, "sa": 5},
        {"t": "Gestión tarifaria", "bullet": True, "sa": 5},
        {"t": "Planeamiento de red", "bullet": True, "sa": 5},
        {"t": "Medición y cuadrillas de campo", "bullet": True}], anchor="t", inset=0.2, size=12.5)

    s = k.contenido("GOBIERNO", "Propuesta de gobierno del dato")
    filas = [["Data Product", "Dominio · owner", "Consumidores", "Acceso (grupos de cuenta)", "Clasificación"]]
    for ruta in sorted(os.listdir(os.path.join(ROOT, "contracts"))):
        c = yaml.safe_load(open(os.path.join(ROOT, "contracts", ruta), encoding="utf-8"))
        filas.append([
            {"t": c["data_product"]["nombre"], "b": True},
            f"{c['dominio']['nombre']} · {c['dominio']['owner'].replace(' (Luz del Sur)', '')}",
            ", ".join(x["rol"] for x in c["consumidores"]),
            [{"t": f"reader: {c['acceso']['grupo_reader']}", "f": MONO, "s": 10, "sa": 1},
             {"t": f"writer: {c['acceso']['grupo_writer']}", "f": MONO, "s": 10, "sa": 1},
             {"t": f"admin: {c['acceso']['grupo_admin']}", "f": MONO, "s": 10, "sa": 0}],
            c["acceso"]["clasificacion"],
        ])
    table(s, X0, CT, W, filas, [2.0, 2.6, 3.0, 2.9, 1.5], size=11, row_h=0.4, valign="t", name="TablaGobierno")
    text(s, X0, CT + 2.85, W, 1.1, [
        {"t": "**Reglas:** los reader solo tienen SELECT sobre vistas Gold; Bronze y Silver quedan para el equipo del dominio. "
              "El código de cliente se enmascara (SHA-256) fuera del dominio Comercial con una column mask de Unity Catalog.", "bullet": True, "sa": 4},
        {"t": "**Implementación:** governance/grants_propuesta.sql. Lo ejecuta Data Platform al crear los grupos de cuenta, "
              "porque requiere privilegios de administración.", "bullet": True},
    ], size=12)

    # ================= 3. Fuentes y pipelines
    k.separador("03", "Fuentes y pipelines", [
        "Fuentes de datos e ingesta con Airflow", "Workflow en Databricks definido como código",
        "Bronze, transformaciones Silver y vistas Gold", "Organización del repositorio"])

    s = k.contenido("FUENTES", "Datos que alimentan los Data Products")
    filas = [
        ["", "Clientes Libres", "Maxímetros (clientes regulados)"],
        ["Archivo", "202503 Clientes Libres LDS.csv", "202503 maximetros LDS_lote_0.csv"],
        ["Lecturas · suministros", f"{n(cl['lecturas'])} · {n(cl['suministros'])}", f"{n(mx['lecturas'])} · {n(mx['suministros'])}"],
        ["Formato", "CSV separado por ‘;’, hora HH:mm", "CSV separado por ‘,’, hora HH:mm:ss"],
        ["Convención de hora", "Fin del intervalo (00:15 … 24:00)", "Inicio del intervalo (00:00 … 23:45)"],
        ["Tarifas · tensión", "MT1, TD1, BT1 · AT / MT / BT", "BT2–BT5A, MT2–MT4 · MT / BT"],
        ["Atributos", "Código de cliente, sector típico, bandera HP", "Indicador de calificación, bandera HP"],
    ]
    table(s, X0, CT, 8.1, filas, [2.0, 3.0, 3.1], size=11.5, row_h=0.42, name="TablaFuentes")
    box(s, X0 + 8.4, CT, W - 8.4, 2.95, fill=WHITE)
    text(s, X0 + 8.6, CT + 0.15, 3.0, 0.4, {"t": "Origen", "s": 14, "b": True})
    text(s, X0 + 8.6, CT + 0.55, 3.0, 3.3, [
        {"t": "Medición remota de 15 min de Luz del Sur, periodo marzo 2025.", "bullet": True, "sa": 6},
        {"t": "El DAG de Airflow deposita los CSV en ADLS:", "bullet": True, "sa": 3},
        {"t": "raw/airflow/G1/mediciones/ fecha_carga=AAAA-MM-DD/", "f": MONO, "s": 10.5, "c": INK, "sa": 6},
        {"t": "Databricks lee esa ruta vía external location de Unity Catalog.", "bullet": True},
    ], size=12)
    text(s, X0, CT + 3.2, W, 0.7, {"t": "Ambas fuentes comparten la granularidad (suministro × 15 min) pero no la forma: separador, formato y convención de hora "
                                         "distintos. Silver las conforma en un solo modelo con la columna segmento.", "s": 12, "c": INK2})

    s = k.contenido("INGESTA", "Ingesta a la zona Raw con Airflow")
    nodos = [(X0, CT + 0.5, 2.0, "listar_archivos", "*.csv de data/G1/mediciones"),
             (X0 + 2.6, CT, 2.35, "validar_archivo[0]", "Clientes Libres"), (X0 + 2.6, CT + 1.05, 2.35, "validar_archivo[1]", "Maxímetros"),
             (X0 + 5.55, CT, 2.35, "cargar_archivo[0]", "→ ADLS Raw"), (X0 + 5.55, CT + 1.05, 2.35, "cargar_archivo[1]", "→ ADLS Raw")]
    for x, y, w_, nom, sub in nodos:
        box(s, x, y, w_, 0.85, fill=WHITE, line="0092C7", lw=1.25)
        centrado(s, x + w_ / 2, y + 0.08, w_ - 0.1, 0.7, [{"t": nom, "s": 11, "b": True, "f": MONO, "sa": 1}, {"t": sub, "s": 10.5, "c": INK2}], anchor="m")
    for y in (CT + 0.425, CT + 1.475):
        arrow(s, X0 + 2.03, CT + 0.925, X0 + 2.57, y, color=MUTED, w=1.25)
        arrow(s, X0 + 4.98, y, X0 + 5.52, y, color=MUTED, w=1.25)
    detalle = [
        (X0, 2.3, ["Recorre la carpeta (rglob)", "Sin archivos: AirflowSkipException"]),
        (X0 + 2.6, 2.6, ["expand(): una tarea por archivo", "Lee cabecera y 1.ª fila; detecta ‘;’ o ‘,’", "Columnas mínimas; retries = 0"]),
        (X0 + 5.55, 2.4, ["WasbHook, overwrite = True", "3 reintentos con backoff, timeout 2 h", "Metadato timestamp_carga"]),
    ]
    for x, w_, items in detalle:
        text(s, x, CT + 2.05, w_, 1.25, [{"t": it, "bullet": True, "sa": 3} for it in items], size=11)
    text(s, X0, CT + 3.3, 7.9, 0.65, {"t": "Contrato Airflow → Databricks: la partición fecha_carga=AAAA-MM-DD. El job la recibe como parámetro "
                                           "(o «latest»); en prod se dispara solo cuando llega un archivo (file_arrival).", "s": 11.5, "c": INK2})
    x2 = X0 + 8.2
    box(s, x2, CT, W - 8.2, 3.95, fill="2F2D2E", line=None)
    cfg = ["dag_id: g1_ajrear_parcial", "schedule: 0 6 * * 1", "  (lunes 06:00, America/Lima)", "catchup: False",
           "max_active_runs: 1", "conn: utec_blob_storage (wasb)", "", "destino:", "  datalake/raw/airflow/G1/", "  mediciones/fecha_carga={{ds}}/",
           "", "repo: de-atintaya/dsai-de-airflow", "dags/g1_AJREAR_parcial.py"]
    text(s, x2 + 0.15, CT + 0.15, W - 8.5, 3.7, [{"t": ln_, "f": MONO, "s": 10, "c": "E8E8E8", "sa": 0} for ln_ in cfg])

    s = k.contenido("PIPELINE", "Flujo de datos de Bronze a Gold")
    capas = [
        ("bronze", "Bronze · 01_bronze_ingesta", [
            "Una tarea por fuente, en paralelo (mismo notebook parametrizado)",
            "Detecta separador y valida columnas contra el contrato de la fuente",
            "Lee todo como STRING; lo mal formado va a _rescued_data",
            "Escritura idempotente: replaceWhere por fecha_carga"]),
        ("silver", "Silver · 02_silver_transformacion", [
            "Tipa, normaliza la hora y valida 7 reglas (R01–R07)",
            "Inválidos a cuarentena; deduplica por clave lógica",
            "MERGE incremental a hechos y dimensión",
            "Recalcula el agregado diario solo en los periodos afectados"]),
        ("gold", "Gold · 03_gold_data_products", [
            "Publica 7 vistas (CREATE OR REPLACE VIEW) con COMMENT",
            "Prueba de humo: cada vista devuelve filas (G00)",
            "04_gobierno_calidad valida COMMENT, contratos, tags y que Gold solo tenga vistas"]),
    ]
    cw = (W - 2 * 0.38) / 3
    for i, (capa, tit, items) in enumerate(capas):
        x = X0 + i * (cw + 0.38)
        box(s, x, CT, cw, 2.95)
        box(s, x, CT, cw, 0.5, fill=CAPA[capa], line=BORDER, radius=0.15, paras={"t": tit, "b": True, "s": 13, "al": "c"}, space_after=0)
        text(s, x + 0.15, CT + 0.65, cw - 0.28, 2.6, [{"t": it, "bullet": True, "sa": 6} for it in items], size=12)
        if i < 2:
            flecha_derecha(s, x + cw + 0.05, CT + 1.6, 0.28)
    ins = next((m for m in reversed(D.merge) if int(m["insertadas"]) > 0), None)
    ult = D.merge[0] if D.merge else None
    texto_merge = (f"**Idempotencia comprobada:** la primera carga insertó {n(ins['insertadas'])} lecturas; la re-ejecución del "
                   f"{ult['timestamp'][:10]} leyó {n(ult['filas_origen'])} y no insertó ni actualizó ninguna ({n(ult['insertadas'])} / {n(ult['actualizadas'])}).") if ins and ult else ""
    box(s, X0, CT + 3.2, W, 0.7, fill=SOFT, inset=0.2, anchor="m", paras={"t": texto_merge, "s": 12.5})

    s = k.contenido("WORKFLOW", "Workflow definido como código: Databricks Asset Bundles")
    box(s, X0, CT, 3.9, 3.95, fill="2F2D2E", line=None)
    yml = ["bundle: g1_lds_medallion", "variables:", "  catalog: g1_catalog", "  storage_root: abfss://…/G1/mediciones",
           "  fecha_carga: 2026-12-07 | latest", "resources: job + tablero AI/BI", "targets:", "  dev:   serverless, modo development",
           "  prod:  job cluster 17.3 LTS,", "         trigger file_arrival,", "         permisos y run_as", "$ databricks bundle validate",
           "$ databricks bundle deploy -t dev", "$ databricks bundle run lds_medallion"]
    text(s, X0 + 0.15, CT + 0.15, 3.65, 3.7, [{"t": ln_, "f": MONO, "s": 10, "c": "E8E8E8", "sa": 0} for ln_ in yml])
    gx, gy = X0 + 4.2, CT + 0.2
    paso = 1.9
    nodos = {
        "setup_catalogo": (gx, gy + 1.15), "bronze_clientes_libres": (gx + paso, gy + 0.3), "bronze_maximetros": (gx + paso, gy + 2.0),
        "silver_transformacion": (gx + 2 * paso, gy + 1.15), "gold_data_products": (gx + 3 * paso, gy + 0.3), "gobierno_calidad": (gx + 3 * paso, gy + 2.0),
    }
    nw, nh = 1.6, 1.0
    for t_, (x, y) in nodos.items():
        info = D.tareas.get(t_, {})
        box(s, x, y, nw, nh, fill=WHITE, line="0092C7" if info.get("estado") == "SUCCESS" else BORDER, lw=1.25)
        partes = t_.split("_", 1)
        text(s, x + 0.04, y + 0.06, nw - 0.08, 0.55, [{"t": partes[0] + "_", "s": 10, "b": True, "f": MONO, "al": "c", "sa": 0},
                                                      {"t": partes[1], "s": 10, "b": True, "f": MONO, "al": "c", "sa": 0}], anchor="m")
        text(s, x + 0.06, y + 0.62, nw - 0.12, 0.33, {"t": f"✓ {info.get('estado', '')} · {info.get('duracion_s', '')} s", "s": 10, "c": INK2, "al": "c"})

    def conecta(a, b):
        (ax, ay), (bx, by) = nodos[a], nodos[b]
        arrow(s, ax + nw, ay + nh / 2, bx, by + nh / 2, color=MUTED, w=1.25)
    conecta("setup_catalogo", "bronze_clientes_libres")
    conecta("setup_catalogo", "bronze_maximetros")
    conecta("bronze_clientes_libres", "silver_transformacion")
    conecta("bronze_maximetros", "silver_transformacion")
    conecta("silver_transformacion", "gold_data_products")
    (ax, ay), (bx, by) = nodos["gold_data_products"], nodos["gobierno_calidad"]
    arrow(s, ax + nw / 2, ay + nh, bx + nw / 2, by, color=MUTED, w=1.25)
    text(s, gx, CT + 3.35, XR - gx, 0.6, [
        {"t": "Parámetros del job: catalog, esquemas, storage_root, fecha_carga, archivos, run_id · max_concurrent_runs = 1 · reintento en Bronze · "
              "performance_target por entorno.", "s": 11, "c": INK2}])

    s = k.contenido("BRONZE", "Bronze: ingesta fiel y evolución de esquema")
    text(s, X0, CT, 5.3, 3.95, [
        {"t": "Columnas de linaje y control", "b": True, "s": 14, "sa": 6},
        {"t": "**_source_file** y **_source_file_modified_at**: archivo exacto de origen", "bullet": True, "sa": 5},
        {"t": "**_ingested_at**: momento de la ingesta", "bullet": True, "sa": 5},
        {"t": "**fecha_carga**: partición lógica de la zona Raw (clustering)", "bullet": True, "sa": 5},
        {"t": "**_rescued_data**: valores que no encajan en el esquema, sin perder la fila", "bullet": True, "sa": 12},
        {"t": "Evolución de esquema", "b": True, "s": 14, "sa": 6},
        {"t": "Columnas nuevas se agregan con **mergeSchema**, reciben COMMENT automático y generan ALERTA", "bullet": True, "sa": 5},
        {"t": "Columnas faltantes detienen la carga (ERROR) antes de escribir", "bullet": True, "sa": 5},
        {"t": "Silver selecciona columnas explícitas: Gold no cambia sin control", "bullet": True},
    ], size=12)
    filas = [["Regla", "Qué valida", "Severidad", "CL", "MX"]]
    for cod, desc, sev in [("B01", "Columnas esperadas presentes", "ERROR"), ("B02", "Columnas nuevas (evolución)", "ALERTA"),
                           ("B03", "Separador esperado", "ALERTA"), ("B04", "Filas archivo = filas Bronze", "ERROR"),
                           ("B05", "Filas con _rescued_data", "ALERTA"), ("B06", "Volumen mínimo de filas", "ERROR")]:
        estados = []
        for fuente in ("CLIENTES_LIBRES", "MAXIMETROS"):
            r = next((r for r in D.dq if r["regla"].startswith(cod) and r["regla"].endswith(fuente)), None)
            estados.append(r["estado"] if r else "—")
        filas.append([{"t": cod, "b": True}, desc, sev, *estados])
    table(s, X0 + 5.6, CT, W - 5.6, filas, [0.8, 2.9, 1.2, 0.8, 0.8], size=11.5, row_h=0.42, name="TablaReglasBronze")
    text(s, X0 + 5.6, CT + 3.15, W - 5.6, 0.8, {"t": f"Ejecución {run['run_id']}: {n(D.d['bronze'][0]['filas'])} filas de Clientes Libres y "
                                                     f"{n(D.d['bronze'][1]['filas'])} de maxímetros conciliadas con sus archivos.", "s": 11.5, "c": INK2})

    s = k.contenido("SILVER", "Transformaciones en la capa Silver")
    pasos = [
        ("Tipado seguro", "try_cast y try_to_timestamp: un valor inválido no rompe la carga"),
        ("Normalizar hora", "CL marca el fin del intervalo y MX el inicio: todo pasa a ts_inicio y ts_fin"),
        ("Validar R01–R07", "Clave nula, suministro, fecha, kWh no numérico, negativo, > 50 000 kWh, fuera de periodo"),
        ("Cuarentena", "Las filas inválidas van a lecturas_cuarentena con la lista de motivos"),
        ("Deduplicar", "Una lectura por (segmento, suministro, ts_inicio); gana la ingesta más reciente"),
        ("Derivar", "intervalo 1–96, demanda kW = kWh × 4, hora punta, tipo de día"),
        ("MERGE", "Hechos y dimensión: inserta lo nuevo y actualiza solo lo que cambió"),
        ("Agregar", "Consumo diario: energía HP/FHP, máxima demanda, factor de carga, completitud (sumas redondeadas, deterministas)"),
    ]
    pw2 = (W - 3 * 0.25) / 4
    for i, (tit, desc) in enumerate(pasos):
        col, fila = i % 4, i // 4
        x, y = X0 + col * (pw2 + 0.25), CT + fila * 2.05
        box(s, x, y, pw2, 1.8)
        badge(s, x + 0.18, y + 0.18, str(i + 1), d=0.38, size=12)
        text(s, x + 0.65, y + 0.16, pw2 - 0.75, 0.42, {"t": tit, "s": 14, "b": True}, anchor="m")
        text(s, x + 0.18, y + 0.7, pw2 - 0.3, 1.05, {"t": desc, "s": 11.5, "c": INK2}, space_after=0)
        if col < 3:
            flecha_derecha(s, x + pw2 + 0.02, y + 0.9, 0.2)

    s = k.contenido("SILVER", "Modelo de datos en Silver")
    tablas = [
        (X0, CT, "dim_suministro", "1 fila por suministro · SCD1 por MERGE", ["suministro_id (PK)", "segmento, tarifa, nivel_tension", "codigo_cliente, sector_tipico", "aplica_calificacion"]),
        (X0 + 4.0, CT, "fact_lectura_15min", "Clave (segmento, suministro_id, ts_inicio)", ["fecha_operativa, intervalo_dia", "ts_inicio, ts_fin", "energia_kwh, demanda_kw", "es_hora_punta, tipo_dia"]),
        (X0 + 8.0, CT, "consumo_diario_suministro", "Agregado por suministro y día", ["energia_kwh, energia_hp/fhp_kwh", "demanda_max_kw, hora del pico", "factor_carga", "completitud_pct"]),
    ]
    for x, y, nom, sub, cols_ in tablas:
        box(s, x, y, 3.7, 2.3)
        text(s, x + 0.18, y + 0.12, 3.4, 0.35, {"t": nom, "s": 13, "b": True, "f": MONO})
        text(s, x + 0.18, y + 0.47, 3.4, 0.3, {"t": sub, "s": 10.5, "c": INK2})
        text(s, x + 0.18, y + 0.85, 3.4, 1.4, [{"t": c_, "bullet": True, "s": 11, "f": MONO, "sa": 3} for c_ in cols_])
    arrow(s, X0 + 3.73, CT + 1.15, X0 + 3.97, CT + 1.15, color=MUTED)
    arrow(s, X0 + 7.73, CT + 1.15, X0 + 7.97, CT + 1.15, color=MUTED)
    soporte = [
        ("lecturas_cuarentena", "Fila original + motivos_rechazo ARRAY<STRING>", f"{n(D.regla('S02_PCT_CUARENTENA_CLIENTE_LIBRE') or 0)} % CL · {n(D.regla('S02_PCT_CUARENTENA_REGULADO_MAXIMETRO') or 0)} % MX en cuarentena"),
        ("dq_resultados", "run_id, capa, objeto, regla, valor, umbral, estado", f"{len(D.dq)} resultados en la última ejecución"),
    ]
    for i, (nom, sub, dato) in enumerate(soporte):
        x = X0 + i * 6.0
        box(s, x, CT + 2.6, 5.7 if i == 0 else W - 6.0, 1.35, fill=SOFT)
        text(s, x + 0.18, CT + 2.7, 5.4, 0.35, {"t": nom, "s": 13, "b": True, "f": MONO})
        text(s, x + 0.18, CT + 3.05, 5.4, 0.85, [{"t": sub, "s": 11, "c": INK2, "f": MONO, "sa": 3}, {"t": dato, "s": 11.5}])

    s = k.contenido("GOLD", "Gold: siete vistas documentadas, cero tablas")
    vistas = [
        ("DP1", "dp_consumo_diario_suministro", "suministro × día", "Consumo, HP/FHP, demanda, factor de carga, alerta de variación"),
        ("DP1", "dp_consumo_mensual_suministro", "suministro × mes", "Energía mensual, máxima demanda y completitud"),
        ("DP2", "dp_maxima_demanda_mensual", "suministro × mes", "Máxima demanda total y en punta, calificación estimada"),
        ("DP2", "dp_alertas_maxima_demanda", "suministro × día con pico", "Picos ≥ 1.5 veces la mediana, severidad"),
        ("DP2", "dp_curva_carga_segmento", "segmento × tarifa × intervalo", "Curva de carga típica por tipo de día"),
        ("DP3", "dp_salud_telemetria_suministro", "suministro × mes", "Completitud, huecos, ceros, estado y prioridad"),
        ("DP3", "dp_salud_telemetria_resumen", "segmento × estado", "Indicador ejecutivo de telemetría"),
    ]
    filas = [["DP", "Vista", "Grano", "Contenido", "Filas"]]
    for dp, v, grano, cont in vistas:
        filas.append([{"t": dp, "b": True}, {"t": v, "f": MONO, "s": 10.5}, grano, cont, n(D.vista_filas.get(v, 0))])
    table(s, X0, CT, W, filas, [0.6, 3.3, 2.4, 4.5, 1.0], size=11, row_h=0.4, name="TablaGold")
    tipos = {r["tipo"] for r in D.d["vistas_gold"]}
    text(s, X0, CT + 3.35, W, 0.6, {"t": f"Todas son {'/'.join(sorted(tipos))} en Unity Catalog, con COMMENT en la vista y en cada columna "
                                         f"(reglas G01–G03). La lógica de negocio vive en SQL versionado: src/sql/gold/.", "s": 12, "c": INK2})

    s = k.contenido("REPOSITORIO", "Organización del repositorio y notebooks")
    arbol = [
        "cdia-v4-de-proyecto-integrador/",
        "├─ databricks.yml        bundle: variables, dev / prod",
        "├─ resources/            job y tablero AI/BI en YAML",
        "├─ src/",
        "│  ├─ notebooks/          00 → 04, una tarea cada uno",
        "│  ├─ sql/                DDL Bronze/Silver, vistas Gold",
        "│  ├─ dashboards/         tablero (.lvdash.json)",
        "│  └─ g1lds/              config, SQL, calidad, gobierno",
        "├─ contracts/            3 contratos YAML",
        "├─ governance/           propuesta RBAC (GRANT, máscara)",
        "├─ docs/                 diccionario y decisiones",
        "├─ scripts/              KPIs, contratos, decks, docs",
        "├─ tests/                pruebas unitarias y de lint",
        "└─ presentation/         decks, guion y doc. técnico",
    ]
    box(s, X0, CT, 6.3, 3.95, fill="2F2D2E", line=None)
    text(s, X0 + 0.2, CT + 0.12, 6.0, 3.75, [{"t": ln_, "f": MONO, "s": 10.5, "c": "E8E8E8", "sa": 0} for ln_ in arbol])
    nbs = [("00_setup_catalogo", "Catálogo, esquemas y tablas con COMMENT"),
           ("01_bronze_ingesta", "Ingesta parametrizada por fuente"),
           ("02_silver_transformacion", "Limpieza, cuarentena, MERGE, agregados"),
           ("03_gold_data_products", "Vistas de los 3 Data Products"),
           ("04_gobierno_calidad", "COMMENT, contratos, tags y reglas de Gold")]
    x2 = X0 + 6.6
    for i, (nb, desc) in enumerate(nbs):
        y = CT + i * 0.8
        box(s, x2, y, W - 6.6, 0.68)
        text(s, x2 + 0.15, y + 0.04, W - 6.9, 0.32, {"t": nb, "s": 12, "b": True, "f": MONO})
        text(s, x2 + 0.15, y + 0.34, W - 6.9, 0.3, {"t": desc, "s": 11, "c": INK2})

    # ================= 4. Validaciones y manejo de errores
    k.separador("04", "Validaciones y manejo de errores", [
        "Qué se valida en cada capa y qué pasa si falla", "Estrategia de manejo de errores",
        "Contratos de datos como código", "Resultados de calidad de la última ejecución"])

    s = k.contenido("VALIDACIONES", "Qué se valida en cada capa y qué pasa si falla")
    filas = [["Capa", "Qué se valida", "Si falla", "Dónde queda"],
             [{"t": "Airflow", "b": True}, "Archivo vacío, columnas mínimas, separador", "Falla solo esa tarea, sin reintento", "Log de Airflow"],
             [{"t": "Airflow", "b": True}, "Subida a ADLS (red, permisos)", "3 reintentos con backoff; timeout 2 h", "Log; metadato del blob"],
             [{"t": "Bronze B01–B06", "b": True}, "Columnas, columnas nuevas, separador, conciliación de filas, _rescued_data, volumen", "ERROR detiene antes de escribir; ALERTA registra", "silver.dq_resultados"],
             [{"t": "Silver R01–R07", "b": True}, "Por fila: clave, suministro, fecha, kWh numérico, negativo, > 50 000 kWh, fuera de periodo", "La fila va a cuarentena con sus motivos; el resto sigue", "silver.lecturas_cuarentena"],
             [{"t": "Silver S01–S07", "b": True}, "Conciliación, % cuarentena, duplicados, unicidad de clave, completitud, ceros, bandera HP", "S04 (clave duplicada) es ERROR; el resto ALERTA", "silver.dq_resultados"],
             [{"t": "Gold G00–G05", "b": True}, "Vistas con datos, COMMENT en objetos y columnas, Gold solo vistas, objetos ajenos, etiquetas", "G00–G03 ERROR; G04–G05 ALERTA", "silver.dq_resultados"],
             [{"t": "Contratos C01–C08", "b": True}, "Existe, es vista, esquema, no nulos, únicos, rangos, valores permitidos, frescura", "Contrato roto (ERROR): el workflow falla", "silver.dq_resultados"]]
    table(s, X0, CT, W, filas, [1.7, 4.9, 3.1, 2.0], size=10.5, row_h=0.47, valign="m", name="TablaValidaciones")

    s = k.contenido("ERRORES", "Estrategia de manejo de errores")
    estrategia = [
        ("circlealert", "Fallar antes de escribir", "Columnas faltantes (B01) o volumen insuficiente (B06) detienen la tarea Bronze sin tocar la tabla."),
        ("shieldcheck", "Ninguna lectura se pierde", "Filas inválidas a lecturas_cuarentena con sus motivos; valores no parseables en _rescued_data."),
        ("check", "Re-ejecución segura", "replaceWhere por fecha_carga en Bronze y MERGE en Silver: repetir una carga no duplica (0 / 0)."),
        ("clock", "Reintentos y límites", "Reintento en tareas Bronze, timeout del job de 2 h, max_concurrent_runs = 1 y cola habilitada."),
        ("gauge", "Severidad explícita", "ERROR lanza excepción y corta las tareas dependientes; ALERTA se publica como hallazgo en dq_resultados."),
        ("users", "Aviso y recuperación", "En prod, correo on_failure al responsable; «repair run» reanuda solo las tareas fallidas."),
    ]
    ew_ = (W - 2 * 0.3) / 3
    for i, (ic, tit, desc) in enumerate(estrategia):
        col, fila = i % 3, i // 3
        x, y = X0 + col * (ew_ + 0.3), CT + fila * 2.05
        box(s, x, y, ew_, 1.85)
        circulo(s, x + 0.2, y + 0.2, 0.55, ic, fill=CYAN)
        text(s, x + 0.9, y + 0.22, ew_ - 1.05, 0.5, {"t": tit, "s": 14, "b": True}, anchor="m")
        text(s, x + 0.2, y + 0.9, ew_ - 0.35, 0.9, {"t": desc, "s": 11.5, "c": INK2}, space_after=0)

    s = k.contenido("CONTRATOS", "Contrato de datos como código")
    c = yaml.safe_load(open(os.path.join(ROOT, "contracts", "dp_salud_telemetria.yaml"), encoding="utf-8"))
    exp_ = c["expectativas"]["dp_salud_telemetria_suministro"]
    clave = next(iter(exp_))
    val_ = exp_[clave]
    extracto = {
        "data_product": {"id": c["data_product"]["id"], "nombre": c["data_product"]["nombre"]},
        "dominio": {"nombre": c["dominio"]["nombre"], "owner": c["dominio"]["owner"]},
        "salida": c["salida"],
        "slo": {k_: c["slo"][k_] for k_ in ("frescura_max_horas", "completitud_min_pct")},
        "acceso": {"grupo_reader": c["acceso"]["grupo_reader"]},
        "expectativas": {"dp_salud_telemetria_suministro": {clave: val_[:3] if isinstance(val_, list) else val_}},
    }
    codigo = yaml.safe_dump(extracto, allow_unicode=True, sort_keys=False, width=70).rstrip().split("\n")
    box(s, X0, CT, 6.4, 3.95, fill="2F2D2E", line=None)
    text(s, X0 + 0.2, CT + 0.12, 6.1, 3.75, [{"t": ln_, "f": MONO, "s": 9.5, "c": "E8E8E8", "sa": 0} for ln_ in codigo + ["…"]])
    x2 = X0 + 6.7
    text(s, x2, CT - 0.05, W - 6.7, 0.4, {"t": "Validación automática en cada ejecución", "s": 14, "b": True})
    reglas_c = [("C01 · C02", "La vista existe y es una VIEW"), ("C03", "El esquema en UC coincide con el contrato"),
                ("C04 · C05", "Columnas no nulas y claves únicas"), ("C06 · C07", "Rangos y valores permitidos"),
                ("C08", "Frescura ≤ 192 horas (SLO)")]
    for i, (cod, desc) in enumerate(reglas_c):
        y = CT + 0.45 + i * 0.62
        pill(s, x2, y + 0.08, cod, size=10, h=0.3, w=1.1)
        text(s, x2 + 1.25, y + 0.03, W - 6.7 - 1.25, 0.42, {"t": desc, "s": 12.5}, anchor="m")
    n_contrato = sum(1 for r in D.dq if r["regla"].startswith("C0"))
    ok_contrato = sum(1 for r in D.dq if r["regla"].startswith("C0") and r["estado"] == "OK")
    text(s, x2, CT + 3.6, W - 6.7, 0.4, {"t": f"Última ejecución: {ok_contrato} de {n_contrato} validaciones de contrato en OK.", "s": 12.5, "b": True, "c": ACENTO})

    s = k.contenido("CALIDAD", "Resultados de calidad de la última ejecución")
    familias = [("B", "Bronze · ingesta"), ("S", "Silver · conformación"), ("G", "Gold · gobierno"), ("C", "Contratos")]
    filas = [["Familia", "Reglas", "OK", "ALERTA", "ERROR"]]
    for pref, nom in familias:
        rs = [r for r in D.dq if r["regla"].startswith(pref)]
        filas.append([nom, str(len(rs)), str(sum(r["estado"] == "OK" for r in rs)), str(sum(r["estado"] == "ALERTA" for r in rs)), str(sum(r["estado"] == "ERROR" for r in rs))])
    filas.append([{"t": "Total", "b": True}, {"t": str(len(D.dq)), "b": True}, {"t": str(D.dq_ok), "b": True}, {"t": str(len(D.dq_alerta)), "b": True}, {"t": str(len(D.dq_error)), "b": True}])
    table(s, X0, CT, 5.4, filas, [2.4, 0.8, 0.7, 0.85, 0.75], size=11.5, row_h=0.4, name="TablaCalidad")
    text(s, X0, CT + 2.6, 5.4, 1.4, [
        {"t": "Las alertas no detienen el pipeline: se publican como hallazgos. Un ERROR (clave duplicada, columnas faltantes, contrato roto) sí lo detiene.", "s": 11.5, "c": INK2, "sa": 4},
        {"t": "La discrepancia de la bandera HP de la fuente se resuelve usando la hora punta normalizada.", "s": 11.5, "c": INK2},
    ])
    x2 = X0 + 5.75
    box(s, x2, CT, W - 5.75, 3.95)
    text(s, x2 + 0.2, CT + 0.1, 5.6, 0.6, [{"t": "Calidad de la medición por segmento", "s": 14, "b": True, "sa": 0},
                                          {"t": "Porcentaje de intervalos de 15 min, marzo 2025", "s": 11, "c": INK2}])
    clustered_chart(s, x2 + 0.1, CT + 0.75, W - 5.95, 3.1,
                    ["Completitud", "Intervalos en cero", "Bandera HP discrepante"],
                    [("Clientes Libres", [D.regla("S05_COMPLETITUD_CLIENTE_LIBRE"), D.regla("S06_PCT_INTERVALOS_CERO_CLIENTE_LIBRE"), D.regla("S07_BANDERA_HP_FUENTE_CLIENTE_LIBRE")], SERIE_CL),
                     ("Maxímetros", [D.regla("S05_COMPLETITUD_REGULADO_MAXIMETRO"), D.regla("S06_PCT_INTERVALOS_CERO_REGULADO_MAXIMETRO"), D.regla("S07_BANDERA_HP_FUENTE_REGULADO_MAXIMETRO")], SERIE_MX)],
                    fmt='0.0"%"', vmax=118, alt="Columnas agrupadas: completitud, intervalos en cero y discrepancia de bandera HP por segmento")

    # ================= 5. Resultados y evidencia
    k.separador("05", "Resultados y evidencia", [
        "Hallazgos de negocio de los Data Products", "Tablero AI/BI sobre las vistas Gold",
        "Ejecución exitosa del pipeline en Databricks", "Catálogo y diccionario en Unity Catalog"])

    s = k.contenido("RESULTADOS", "Curva de carga: los picos ocurren fuera de la hora punta")
    box(s, X0, CT, 8.2, 3.95)
    text(s, X0 + 0.2, CT + 0.1, 7.8, 0.6, [{"t": "Demanda agregada en día laborable, % del pico de cada segmento", "s": 14, "b": True, "sa": 0},
                                          {"t": "Vista dp_curva_carga_segmento, marzo 2025, intervalos de 15 min", "s": 11, "c": INK2}])
    curva_chart(s, X0 + 0.1, CT + 0.7, 8.0, 3.2, D, alt="Líneas: curva de carga laborable normalizada de Clientes Libres y Maxímetros con la hora punta sombreada")
    cl_c, mx_c = D.curva["CLIENTE_LIBRE"], D.curva["REGULADO_MAXIMETRO"]
    pico_cl = max(cl_c, key=lambda t: t[1])
    pico_mx = max(mx_c, key=lambda t: t[1])
    hp_cl = next(t for t in cl_c if t[2])
    caida = 100 * (1 - hp_cl[1] / pico_cl[1])
    text(s, X0 + 8.5, CT, W - 8.5, 3.95, [
        {"t": "Lectura para el negocio", "s": 14, "b": True, "sa": 8},
        {"t": f"Clientes Libres alcanzan su pico a las **{pico_cl[0]}** ({pico_cl[1]:,.0f} MW agregados).", "bullet": True, "sa": 6},
        {"t": f"Maxímetros alcanzan su pico a las **{pico_mx[0]}**.", "bullet": True, "sa": 6},
        {"t": f"Al iniciar la hora punta la demanda de Clientes Libres cae **{caida:.0f} %** frente a su pico: hay gestión activa de carga.", "bullet": True, "sa": 6},
        {"t": "DP2 identifica a quienes aún tienen su máxima demanda dentro de la punta.", "bullet": True},
    ], size=12)

    s = k.contenido("RESULTADOS", "Lo que entregan DP2 y DP3")
    box(s, X0, CT, 5.75, 3.95)
    text(s, X0 + 0.2, CT + 0.1, 5.4, 0.6, [{"t": "Posible recalificación por opción tarifaria", "s": 14, "b": True, "sa": 0},
                                          {"t": "Calificación estimada ≠ declarada (dp_maxima_demanda_mensual)", "s": 11, "c": INK2}])
    bar_chart(s, X0 + 0.1, CT + 0.75, 5.5, 3.1, [f"{t} (de {n(c_)})" for t, _, c_ in D.recalif_tarifa], [v for _, v, _ in D.recalif_tarifa],
              [SERIE_CL] * len(D.recalif_tarifa), alt="Barras: suministros con posible recalificación por tarifa")
    x2 = X0 + 6.05
    box(s, x2, CT, W - 6.05, 3.95)
    text(s, x2 + 0.2, CT + 0.1, 5.4, 0.6, [{"t": "Telemetría de maxímetros por estado", "s": 14, "b": True, "sa": 0},
                                          {"t": f"Suministros, marzo 2025 (dp_salud_telemetria_resumen, n = {n(D.mx_total)})", "s": 11, "c": INK2}])
    bar_chart(s, x2 + 0.1, CT + 0.75, W - 6.25, 3.1, [ESTADOS[r["estado_telemetria"]] for r in D.tel_mx], [int(r["suministros"]) for r in D.tel_mx],
              [NEUTRO if r["estado_telemetria"] == "OK" else SERIE_MX for r in D.tel_mx], alt="Barras: suministros con maxímetro por estado de telemetría")

    s = k.contenido("TABLERO", "Tablero AI/BI: tres preguntas, tres respuestas")
    if capturas.get("tablero"):
        imagen(s, capturas["tablero"], X0, CT - 0.1, W, 3.55, alt="Captura del tablero AI/BI en Databricks")
    else:
        paneles_tablero(s, D, CT - 0.1, 3.55)
    text(s, X0, CT + 3.55, W, 0.45, {"t": "Definido como código en el bundle: resources/g1_grandes_clientes.dashboard.yml + src/dashboards/g1_grandes_clientes.lvdash.json · "
                                           "página Resumen (KPIs, 3 gráficos, lista de Medición) y página Listas de trabajo · filtros por segmento y tarifa.", "s": 11, "c": INK2})

    s = k.contenido("EVIDENCIA", "Ejecución exitosa del pipeline en Databricks")
    link = f"https://adb-7405606514929835.15.azuredatabricks.net/jobs/{run['job_id']}/runs/{run['run_id']}?o=7405606514929835"
    if capturas.get("ejecucion"):
        imagen(s, capturas["ejecucion"], X0, CT - 0.1, 8.75, 4.05, alt="Captura de la ejecución exitosa del workflow en Databricks")
        x2, w2 = X0 + 9.0, W - 9.0
    else:
        filas = [["Tarea", "Estado", "Duración"]]
        for t_ in ["setup_catalogo", "bronze_clientes_libres", "bronze_maximetros", "silver_transformacion", "gold_data_products", "gobierno_calidad"]:
            info = D.tareas[t_]
            filas.append([{"t": t_, "f": MONO, "s": 11}, info["estado"], f"{info['duracion_s']} s"])
        table(s, X0, CT, 7.4, filas, [4.2, 1.7, 1.5], size=12, row_h=0.45, name="TablaEjecucion")
        x2, w2 = X0 + 7.7, W - 7.7
    box(s, x2, CT - 0.1, w2, 4.05)
    text(s, x2 + 0.15, CT + 0.05, w2 - 0.25, 3.85, [
        {"t": "Run ID", "s": 10.5, "c": INK2, "sa": 0},
        {"t": str(run["run_id"]), "s": 12, "b": True, "sa": 6},
        {"t": "Estado · duración", "s": 10.5, "c": INK2, "sa": 0},
        {"t": f"{run['estado']} · {round(run['duracion_total_s'] / 60, 1)} min", "s": 12, "b": True, "sa": 6},
        {"t": "Datos procesados", "s": 10.5, "c": INK2, "sa": 0},
        {"t": f"{n(D.total_lecturas)} lecturas", "s": 12, "b": True, "sa": 0},
        {"t": f"{n(D.total_sum)} suministros", "s": 12, "b": True, "sa": 6},
        {"t": "Calidad", "s": 10.5, "c": INK2, "sa": 0},
        {"t": f"{D.dq_ok} OK · {len(D.dq_alerta)} alertas · {len(D.dq_error)} errores", "s": 12, "b": True, "sa": 6},
        {"t": "Enlace al pipeline", "s": 10.5, "c": INK2, "sa": 0},
        {"t": "Abrir la ejecución en Databricks", "s": 12, "b": True, "c": "0070A8", "sa": 0},
    ])
    s.shapes[-1].text_frame.paragraphs[-1].runs[0].hyperlink.address = link

    if capturas.get("catalogo") or capturas.get("linaje"):
        s = k.contenido("EVIDENCIA", "Unity Catalog: catálogo y linaje generados")
        imgs = [(capturas[c], t) for c, t in (("catalogo", "Catalog Explorer · g1_catalog"), ("linaje", "Linaje Bronze → Silver → Gold")) if capturas.get(c)]
        iw = (W - 0.3 * (len(imgs) - 1)) / len(imgs)
        for i, (ruta, tit) in enumerate(imgs):
            x = X0 + i * (iw + 0.3)
            text(s, x, CT - 0.1, iw, 0.35, {"t": tit, "s": 13, "b": True})
            imagen(s, ruta, x, CT + 0.3, iw, 3.65, alt=tit)

    s = k.contenido("CATÁLOGO", "Catálogo de datos generado: g1_catalog")
    capas_cat = [
        ("bronze", "bronze", ["lds_clientes_libres_raw", "lds_maximetros_raw"], "2 tablas Delta · copia fiel"),
        ("silver", "silver", ["dim_suministro", "fact_lectura_15min", "consumo_diario_suministro", "lecturas_cuarentena", "dq_resultados"], "5 tablas Delta · MERGE / CDF"),
        ("gold", "gold", ["dp_consumo_diario_suministro", "dp_consumo_mensual_suministro", "dp_maxima_demanda_mensual", "dp_alertas_maxima_demanda",
                          "dp_curva_carga_segmento", "dp_salud_telemetria_suministro", "dp_salud_telemetria_resumen"], "7 vistas · tags de dominio"),
    ]
    box(s, X0, CT, 2.4, 0.6, fill=CYAN, line=None, paras={"t": "g1_catalog", "b": True, "s": 14, "f": MONO, "al": "c"}, space_after=0)
    cw = (W - 2 * 0.3) / 3
    for i, (capa, esq, objs, sub) in enumerate(capas_cat):
        x = X0 + i * (cw + 0.3)
        y = CT + 0.95
        box(s, x, y, cw, 3.0)
        box(s, x, y, cw, 0.5, fill=CAPA[capa], line=BORDER, radius=0.15, paras={"t": f"{esq}", "b": True, "s": 13, "al": "c", "f": MONO}, space_after=0)
        text(s, x + 0.15, y + 0.6, cw - 0.25, 0.3, {"t": sub, "s": 11, "c": INK2})
        text(s, x + 0.15, y + 0.92, cw - 0.25, 2.05, [{"t": o, "f": MONO, "s": 10.5, "sa": 2, "bullet": True} for o in objs])
    line(s, X0 + 1.2, CT + 0.6, X0 + 1.2, CT + 0.95, color=MUTED, w=1.25)
    line(s, X0 + cw / 2, CT + 0.78, X0 + 2 * (cw + 0.3) + cw / 2, CT + 0.78, color=MUTED, w=1.25)
    for i in range(3):
        xm = X0 + i * (cw + 0.3) + cw / 2
        line(s, xm, CT + 0.78, xm, CT + 0.95, color=MUTED, w=1.25)
    text(s, X0 + 2.7, CT + 0.05, W - 2.7, 0.55, {"t": "Etiquetas en Gold: dominio, data_product, clasificacion, capa · tablas con liquid clustering y Change Data Feed · "
                                                    "linaje Bronze → Silver → Gold visible en Catalog Explorer", "s": 11, "c": INK2})

    s = k.contenido("DICCIONARIO", "Diccionario de datos documentado en Unity Catalog")
    stat(s, X0, CT, 2.6, f"{D.objetos}", "tablas y vistas con COMMENT", h=1.2, vsize=28)
    stat(s, X0, CT + 1.37, 2.6, f"{D.cols}", "columnas documentadas", h=1.2, vsize=28)
    stat(s, X0, CT + 2.75, 2.6, f"{D.cols_sin}", "columnas sin COMMENT (G02)", h=1.2, vsize=28)
    vista = "dp_salud_telemetria_resumen"
    c = yaml.safe_load(open(os.path.join(ROOT, "contracts", "dp_salud_telemetria.yaml"), encoding="utf-8"))
    filas = [["Columna", "Tipo", "Descripción (COMMENT en Unity Catalog)"]]
    for col_ in c["esquema"][vista]:
        filas.append([{"t": col_["nombre"], "f": MONO, "s": 10}, {"t": col_["tipo"], "f": MONO, "s": 10}, col_["descripcion"]])
    text(s, X0 + 2.9, CT - 0.05, W - 2.9, 0.35, {"t": f"Ejemplo: g1_catalog.gold.{vista}", "s": 12.5, "b": True, "f": MONO})
    table(s, X0 + 2.9, CT + 0.35, W - 2.9, filas, [2.3, 1.0, 5.5], size=10.5, row_h=0.32, name="TablaDiccionario")
    text(s, X0 + 2.9, CT + 3.8, W - 3.6, 0.3, {"t": "El diccionario completo se exporta desde UC a docs/diccionario_datos.md (scripts/generar_diccionario.py).", "s": 11, "c": INK2})

    # ================= 6. Anexos
    k.separador("06", "Anexos", ["Lineamientos de la asesoría final aplicados", "Feedback del avance parcial y recomendaciones del docente",
                                 "Cobertura de los criterios de evaluación", "Supuestos y limitaciones"])

    s = k.contenido("ASESORÍA FINAL", "Lineamientos de la asesoría final aplicados")
    filas = [["Lineamiento", "Cómo se aplicó"],
             [{"t": "Ejecutiva: máx. 10 diapositivas y 6 minutos", "b": True}, "10 diapositivas con guion cronometrado (5:50) para un solo expositor"],
             [{"t": "Estructura sugerida (gancho → cierre)", "b": True}, "Portada, gancho, problema, propuesta, valor, construcción, integración, tablero, roadmap y cierre"],
             [{"t": "Alto impacto visual, poco texto", "b": True}, "Iconos, cifras grandes, diagramas simples y gráficos; sin código ni arquitectura detallada"],
             [{"t": "Quién consume cada Data Product", "b": True}, "Diagrama de propuesta: fuente → plataforma → producto → consumidor y su pregunta"],
             [{"t": "Capturas del tablero final", "b": True}, "Tablero AI/BI desplegado con el bundle; diapositiva «Tablero» con sus tres preguntas"],
             [{"t": "Técnica detallada (no se expone)", "b": True}, "Negocio y DPs, Data Mesh, fuentes y pipelines, validaciones y errores, resultados y evidencia"]]
    table(s, X0, CT, W, filas, [4.2, 7.5], size=12, row_h=0.5, name="TablaAsesoria")

    s = k.contenido("FEEDBACK", "Feedback del avance parcial: cómo se resolvió")
    filas = [
        ["Feedback recibido", "Tipo", "Cómo se resolvió en el proyecto final", "Evidencia"],
        ["Reformular el problema como problema del negocio y no como síntoma", "Mejora",
         "El problema se redacta como necesidad de negocio (visibilidad diaria y oportuna) y se desglosa en una pregunta y una decisión por Data Product",
         "Contratos (problema_negocio); sección 1"],
        ["README claro y completo", "Fortaleza", "Se mantiene: README del repositorio con arquitectura, despliegue, Data Products, calidad y decisiones", "README.md"],
        ["Paralelismo de la ingesta con expand() en Airflow", "Fortaleza",
         "El mismo patrón en Databricks: un notebook parametrizado por fuente, ejecutado como dos tareas Bronze en paralelo", "resources/lds_medallion.job.yml"],
    ]
    table(s, X0, CT, W, filas, [3.0, 1.1, 4.75, 2.85], size=11.5, row_h=0.5, valign="t", name="TablaFeedback")
    text(s, X0, CT + 3.15, W, 0.8, {"t": "El DAG de Airflow del avance sigue siendo la ingesta a la zona Raw; el proyecto final continúa desde esa ruta "
                                         "(fecha_carga) sin duplicar la carga.", "s": 12, "c": INK2})

    s = k.contenido("FEEDBACK", "Recomendaciones del docente aplicadas")
    recs = [
        ("Gold solo con vistas", "7 vistas; regla G03 en cada ejecución"),
        ("COMMENT en tablas, vistas y columnas", f"{D.objetos} objetos y {D.cols} columnas; G01 y G02 en 0 faltantes"),
        ("Contratos de datos", "3 YAML con dominio, owner, SLO, esquema y expectativas (C01–C08)"),
        ("Carga incremental", "MERGE en hechos y dimensión; replaceWhere en Bronze"),
        ("Calidad trazable", "dq_resultados por run_id y lecturas_cuarentena con motivos"),
        ("Parametrización", "Parámetros del job y variables del bundle (catálogo, rutas, fecha)"),
        ("Acceso y enmascaramiento", "Grupos reader/writer/admin y column mask (propuesta SQL)"),
        ("Linaje y descubrimiento", "Unity Catalog: linaje, tags y descripción en Catalog Explorer"),
    ]
    rw = (W - 0.3) / 2
    for i, (tit, desc) in enumerate(recs):
        col, fila = i % 2, i // 2
        x, y = X0 + col * (rw + 0.3), CT + fila * 1.0
        box(s, x, y, rw, 0.85)
        badge(s, x + 0.18, y + 0.22, "✓", d=0.4, size=13)
        text(s, x + 0.72, y + 0.06, rw - 0.85, 0.36, {"t": tit, "s": 13, "b": True})
        text(s, x + 0.72, y + 0.43, rw - 0.85, 0.38, {"t": desc, "s": 11.5, "c": INK2})

    s = k.contenido("RÚBRICA", "Cobertura de los criterios de evaluación")
    filas = [
        ["Criterio", "Peso", "Dónde se evidencia"],
        ["Valor del Data Product", "15 %", "Sección 1: problema de negocio reformulado, consumidores, decisiones y valor medido · Ejecutiva: gancho, problema y valor"],
        ["Diseño del Data Product y Data Mesh", "30 %", "Secciones 1 y 2: tres DPs, dominios y owners, principios, arquitectura, consumo, gobierno y contratos"],
        ["Comunicación ejecutiva y defensa técnica", "15 %", "Ejecutiva de 10 diapositivas con guion de 6 minutos; esta presentación y el documento de decisiones técnicas"],
        ["Implementación del pipeline de datos", "20 %", "Sección 3: ingesta Airflow, workflow, Bronze, Silver y Gold · Sección 4: validaciones y manejo de errores"],
        ["Calidad de la implementación en Databricks", "20 %", "Sección 5: tablero, ejecución exitosa con captura y enlace, catálogo y diccionario en Unity Catalog"],
    ]
    table(s, X0, CT, W, filas, [3.2, 0.8, 7.7], size=12, row_h=0.6, name="TablaRubrica")

    s = k.contenido("SUPUESTOS", "Supuestos, limitaciones y siguientes pasos")
    sup = [
        ("Un solo mes de datos", "Las primeras semanas quedan como SIN_HISTORIA en DP1; la referencia de mismo día de semana mejora con más historia."),
        ("Calificación tarifaria estimada", "Factor = (energía en punta / horas punta) / máxima demanda ≥ 0.5 → presente en punta; el indicador S de la fuente se interpreta como presente en punta. Validar con Gestión Tarifaria."),
        ("Convención horaria", f"CL reporta fin y MX inicio de intervalo; se normaliza a inicio. La bandera HP de MX difiere en {pct(D.regla('S07_BANDERA_HP_FUENTE_REGULADO_MAXIMETRO'), 2)} de los intervalos, por eso se recalcula."),
        ("Objetos heredados en Gold", f"{int(D.regla('G04_GOLD_OBJETOS_AJENOS') or 0)} tablas físicas previas (avance y otros ejercicios) no las gestiona este pipeline: G04 las reporta como ALERTA para retirarlas con sus usuarios."),
        ("Catálogo existente", "g1_catalog ya existía: el pipeline verifica su existencia, porque CREATE CATALOG requiere una ubicación de almacenamiento del metastore."),
        ("RBAC propuesto", "Los grupos de cuenta los crea Data Platform; hasta entonces el acceso es el del grupo del curso."),
    ]
    rw = (W - 0.3) / 2
    for i, (tit, desc) in enumerate(sup):
        col, fila = i % 2, i // 2
        x, y = X0 + col * (rw + 0.3), CT + fila * 1.33
        box(s, x, y, rw, 1.18)
        text(s, x + 0.2, y + 0.08, rw - 0.4, 0.35, {"t": tit, "s": 13, "b": True})
        text(s, x + 0.2, y + 0.43, rw - 0.4, 0.75, {"t": desc, "s": 11, "c": INK2}, space_after=0)

    k.gracias("Repositorio: cdia-v4-de-proyecto-integrador · Grupo 1 (AJREAR)")
    k.guardar(destino)
    return len(k.prs.slides)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--plantilla", default=PLANTILLA_DEFECTO)
    parser.add_argument("--kpis", default=os.path.join(ROOT, "presentation", "datos", "kpis.json"))
    parser.add_argument("--salida", default=os.path.join(ROOT, "presentation"))
    args = parser.parse_args()
    D = Datos(args.kpis)
    evid = os.path.join(args.salida, "evidencia")
    capturas = {c: os.path.join(evid, f"{a}.png") for c, a in (("ejecucion", "ejecucion_exitosa"), ("tablero", "tablero"),
                                                                ("catalogo", "catalogo"), ("linaje", "linaje"))}
    capturas = {c: r for c, r in capturas.items() if os.path.exists(r)}
    e = ejecutiva(args.plantilla, D, os.path.join(args.salida, "G1_Presentacion_Ejecutiva.pptx"), capturas)
    t = tecnica(args.plantilla, D, os.path.join(args.salida, "G1_Presentacion_Tecnica.pptx"), capturas)
    print(f"Ejecutiva: {e} diapositivas · Técnica: {t} diapositivas -> {args.salida} · capturas: {', '.join(sorted(capturas)) or 'ninguna'}")


if __name__ == "__main__":
    main()
