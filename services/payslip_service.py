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
        Paragraph("Horas", sec),
        table([
            ["Días trabajados", str(row["days_worked"])],
            ["Horas planificadas", row["planned"]],
            ["Horas pagables", row["payable"]],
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
            ["Neto a cobrar", money(row["net"])],
        ], [120 * mm, 50 * mm], total_last=True),
    ]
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
