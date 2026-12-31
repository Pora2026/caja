"""Recibo de la quincena en PDF (comprobante interno, no es recibo de sueldo legal)."""
from __future__ import annotations

from io import BytesIO

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

VIOLET = colors.HexColor("#5a2ca0")
LIGHT = colors.HexColor("#f3efff")


def money(v) -> str:
    return "$ " + f"{int(round(v or 0)):,}".replace(",", ".")


KIND_STYLE = {
    # tipo: (fondo, color del texto de las etiquetas, leyenda)
    "ok": ("#e7f6ec", "#1d7a46", "Trabajado"),
    "tardy": ("#fde8e6", "#b42318", "Llegó tarde"),
    "lic": ("#efe7fb", "#6b3fa0", "Licencia o vacaciones"),
    "hol": ("#ffe3ec", "#a8326e", "Feriado"),
    "abs": ("#f4d6d2", "#8a1c12", "Inasistencia"),
    "pend": ("#fff4d6", "#9a5b00", "Sin confirmar"),
    "off": ("#f2f2f2", "#888888", "Franco"),
    "est": ("#e0f0ff", "#1b5fa8", "Estimado"),
    "future": ("#ffffff", "#888888", "Próximo"),
}
DAY_NAMES = ("Lun", "Mar", "Mié", "Jue", "Vie", "Sáb", "Dom")


def _calendar(cal: list, styles) -> list:
    """Dos semanas de lunes a sábado; cada día con horas, horario y lo que pasó."""
    if not cal:
        return []
    cell_st = ParagraphStyle("cal", parent=styles["Normal"], fontSize=7.5, leading=9.2)
    header = [Paragraph(f"<b>{n}</b>", cell_st) for n in DAY_NAMES[:6]]
    weeks, current = [], [""] * 6
    backgrounds = []
    week_idx = 0
    first_monday = cal[0]["date"].toordinal() - cal[0]["date"].weekday()
    for c in cal:
        d = c["date"]
        w = (d.toordinal() - first_monday) // 7
        while w > week_idx:
            weeks.append(current)
            current = [""] * 6
            week_idx += 1
        bg, fg, _label = KIND_STYLE.get(c["kind"] or "future", KIND_STYLE["future"])
        tags = "<br/>".join(f'<font color="{fg}">{x}</font>' for x in c["tags"])
        hours = f'<font size="11"><b>{c["hours"]}</b></font><br/>' if c["hours"] else ""
        times = f'<font color="#666666">{c["times"]}</font><br/>' if c["times"] else ""
        current[d.weekday()] = Paragraph(f"<b>{d.strftime('%d/%m')}</b><br/>{hours}{times}{tags}", cell_st)
        backgrounds.append((d.weekday(), week_idx + 1, bg))
    weeks.append(current)
    t = Table([header] + weeks, colWidths=[29 * mm] * 6, rowHeights=[6 * mm] + [24 * mm] * len(weeks))
    style = [
        ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#cccccc")),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("BACKGROUND", (0, 0), (-1, 0), LIGHT),
        ("TEXTCOLOR", (0, 0), (-1, 0), VIOLET),
    ]
    for col, r, bg in backgrounds:
        style.append(("BACKGROUND", (col, r), (col, r), colors.HexColor(bg)))
    t.setStyle(TableStyle(style))
    used = []
    for c in cal:
        k = c["kind"] or "future"
        if k not in used:
            used.append(k)
    legend = Table([[Paragraph(f'<font size="7">{KIND_STYLE[k][2]}</font>', cell_st) for k in used]],
                   colWidths=[(174 / max(1, len(used))) * mm] * len(used))
    legend.setStyle(TableStyle([("BACKGROUND", (i, 0), (i, 0), colors.HexColor(KIND_STYLE[k][0]))
                                for i, k in enumerate(used)] + [("ALIGN", (0, 0), (-1, -1), "CENTER")]))
    return [t, Spacer(1, 3), legend]


def build_payslip(row: dict, period_txt: str, pay_day_txt: str, business: str = "PORÃ") -> bytes:
    buf = BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=18 * mm, rightMargin=18 * mm,
                            topMargin=16 * mm, bottomMargin=16 * mm,
                            title=f"Liquidación {row['employee']} {period_txt}")
    ss = getSampleStyleSheet()
    h1 = ParagraphStyle("h1", parent=ss["Title"], textColor=VIOLET, fontSize=18, spaceAfter=2, alignment=0)
    small = ParagraphStyle("small", parent=ss["Normal"], fontSize=8.5, textColor=colors.HexColor("#555555"))
    sec = ParagraphStyle("sec", parent=ss["Heading3"], textColor=VIOLET, spaceBefore=10, spaceAfter=4)

    def table(data, widths, total_last=False):
        t = Table(data, colWidths=widths, hAlign="LEFT")
        style = [
            ("FONTSIZE", (0, 0), (-1, -1), 9.5),
            ("LINEBELOW", (0, 0), (-1, -1), 0.3, colors.HexColor("#dddddd")),
            ("ALIGN", (-1, 0), (-1, -1), "RIGHT"),
            ("TOPPADDING", (0, 0), (-1, -1), 4), ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
        ]
        if total_last:
            style += [("BACKGROUND", (0, -1), (-1, -1), LIGHT), ("FONTNAME", (0, -1), (-1, -1), "Helvetica-Bold")]
        t.setStyle(TableStyle(style))
        return t

    story = [
        Paragraph(f"{business} · Liquidación de quincena", h1),
        Paragraph(f"<b>{row['employee']}</b> · Período {period_txt} · Pago {pay_day_txt}", ss["Normal"]),
        Spacer(1, 6),
        Paragraph("Calendario de la quincena", sec),
        *_calendar(row.get("calendar") or [], ss),
        Paragraph("Horas", sec),
        table([
            ["Días trabajados", str(row["days_worked"])],
            ["Horas planificadas", row["planned"]],
            ["Horas trabajadas", row["payable"]],
            ["Tardanzas", f"{row['tardies']}" + (f" ({row['tardy_min']} min)" if row["tardy_min"] else "")],
            ["Descuento por tardanzas", row["discount_txt"]],
            ["Horas a pagar", row["to_pay"]],
        ], [120 * mm, 50 * mm], total_last=True),
    ]
    extra = []
    for line in row.get("lic_lines") or []:
        extra.append([line["label"], line["value"]])
    if row.get("vacation") not in (None, "-", 0):
        extra.append(["Vacaciones", f"{row['vacation']} d"])
    if row.get("absences") not in (None, "-", 0):
        extra.append(["Inasistencias", f"{row['absences']} d"])
    for line in row.get("hol_lines") or []:
        extra.append([line["label"], line["value"]])
    if extra:
        story += [Paragraph("Licencias, vacaciones y feriados", sec), table(extra, [120 * mm, 50 * mm])]

    story += [
        Paragraph("Importe", sec),
        table([
            ["Valor hora", row["rate_txt"]],
            [f"Bruto ({row['to_pay']} x {row['rate_txt']})", money(row["gross"])],
            ["Consumos y adelantos", "- " + money(row["consumptions"])],
        ] + ([["Ajuste de la quincena anterior (horas estimadas)", row["adjust_txt"]]] if row.get("adjust") else [])
        + [["Neto a cobrar", money(row["net"])]], [120 * mm, 50 * mm], total_last=True),
    ]
    adj_items = row.get("adjust_items") or []
    if adj_items:
        data = [["Día", "Estimado", "Real", "Consumos", "Ajuste"]] + [
            [a["day_txt"], a["est_txt"], a["real_txt"], money(a["cons"]), a["amount_txt"]] for a in adj_items]
        t = table(data, [30 * mm, 30 * mm, 30 * mm, 40 * mm, 40 * mm])
        t.setStyle(TableStyle([("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                               ("TEXTCOLOR", (0, 0), (-1, 0), VIOLET)]))
        story += [Paragraph("Detalle del ajuste de horas estimadas", sec), t]
    items = row.get("cons_items") or []
    if items:
        data = [["Fecha", "Detalle", "Monto"]] + [[c["day"], c["item"], money(c["amount"])] for c in items]
        data.append(["", "Total", money(row["consumptions"])])
        t = table(data, [25 * mm, 105 * mm, 40 * mm], total_last=True)
        t.setStyle(TableStyle([("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                               ("TEXTCOLOR", (0, 0), (-1, 0), VIOLET)]))
        story += [Paragraph("Detalle de consumos y adelantos", sec), t]
    if row.get("pending_days"):
        story += [Spacer(1, 8), Paragraph(
            "Atención: hay días sin confirmar que todavía no se pagan: " + ", ".join(row["pending_days"]), small)]
    story += [Spacer(1, 14), Paragraph(
        "Comprobante interno de la liquidación de horas. No reemplaza al recibo de sueldo legal.", small)]
    doc.build(story)
    return buf.getvalue()
