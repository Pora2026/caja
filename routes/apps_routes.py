"""Conciliación de PedidosYa: subir el reporte del portal y ver cuánto se vendió, cuánto descontaron y cuánto llega."""
from __future__ import annotations

from datetime import date, timedelta

from flask import redirect, render_template_string, request, url_for

from extensions import db
from services.apps_service import import_rows, last_range, parse_pedidosya, report
from services.attendance_quick_service import local_today
from services.pos_service import can_use_pos
from services.roles import can_manage_attendance

APPS_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>PedidosYa - PORA</title>{{ base_css|safe }}
<style>
  .kp{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin:10px 0 16px;}
  .kp div{border:1px solid #eee;border-radius:12px;padding:10px;background:#fff;}
  .kp b{display:block;font-size:20px;} .kp span{font-size:12px;color:#666;}
  .kp .neg b{color:#b42318;} .kp .pos{border-color:#86efac;background:#f0fdf4;} .kp .pos b{color:#166534;}
  .t{border-collapse:collapse;width:100%;font-size:13px;} .t th,.t td{padding:5px 6px;border-bottom:1px solid #eee;text-align:left;}
  .t th{position:sticky;top:0;background:#fafafa;} .t .r{text-align:right;white-space:nowrap;}
  tr.low td{background:#fff5f5;} tr.cx td{color:#999;text-decoration:line-through;}
  .ok{color:#166534;font-weight:700;} .no{color:#b42318;font-weight:700;}
  .bar{height:14px;border-radius:7px;background:#eee;overflow:hidden;display:flex;margin:6px 0 2px;}
  .bar i{display:block;height:100%;}
  .legend span{display:inline-flex;align-items:center;gap:4px;margin-right:12px;font-size:12px;}
  .legend i{width:10px;height:10px;border-radius:3px;display:inline-block;}
</style></head>
<body>
<a href="{{ url_for('pos_index') }}">&larr; Volver a Ventas</a>
<h2>🛵 PedidosYa: lo vendido y lo que llega</h2>
{% if msg %}<div class="box" style="border-color:#86efac;background:#f0fdf4;">{{ msg }}</div>{% endif %}
{% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{ err }}</div>{% endif %}
<form method="post" enctype="multipart/form-data" class="box" style="margin:8px 0;">
  <b>Subir reporte</b> <input type="file" name="file" accept=".csv" required> <button class="btn">Subir</button>
  <div class="muted">En el portal de PedidosYa, bajá el detalle de pedidos en <b>CSV</b>. Se puede subir varias veces: los pedidos repetidos se actualizan.</div></form>
<form method="get" style="margin:8px 0;">Del <input type="date" name="from" value="{{ start }}"> al <input type="date" name="to" value="{{ end }}"> <button class="btn2">Ver</button></form>

{% if r.count %}
{% set t = r.tot %}
<div class="kp">
  <div><b>{{ money(t.gross) }}</b><span>Vendido ({{ r.count }} pedidos)</span></div>
  <div class="neg"><b>−{{ money(t.commission) }}</b><span>Comisión ({{ pct(t.commission, t.gross) }})</span></div>
  <div class="neg"><b>−{{ money(t.own_discount) }}</b><span>Descuentos que pagás vos</span></div>
  <div class="neg"><b>−{{ money(t.marketing) }}</b><span>Publicidad y marketing</span></div>
  <div class="neg"><b>−{{ money(t.online_fee + t.tax) }}</b><span>Pago online e impuestos</span></div>
  <div class="neg"><b>−{{ money(t.other) }}</b><span>Reclamos y otros</span></div>
  <div class="pos"><b>{{ money(t.net) }}</b><span>Te queda: {{ t.kept_pct }} % de lo vendido</span></div>
</div>
<div class="bar">{% for k, col in parts %}{% set v = t[k] %}{% if v > 0 and t.gross %}<i style="width:{{ v * 100 / t.gross }}%;background:{{ col }}"></i>{% endif %}{% endfor %}</div>
<div class="legend">{% for k, col in parts %}<span><i style="background:{{ col }}"></i>{{ labels[k] }}</span>{% endfor %}</div>
<div class="muted" style="margin-top:6px;">PedidosYa te deposita <b>{{ money(t.deposit) }}</b>
  {% if t.cash_collected %} · ya cobraste {{ money(t.cash_collected) }} en efectivo (y le debés {{ money(t.owed) }} de esos pedidos){% endif %}.</div>

{% if r.missing %}<div class="box" style="border-color:#e6b45b;background:#fff4d6;margin-top:10px;">⚠ {{ r.missing|length }} pedido(s) del reporte no están cargados en Caja (no hay una venta de PedidosYa del mismo día y el mismo importe).</div>{% endif %}
{% if r.extra %}<div class="box" style="border-color:#e6b45b;background:#fff4d6;margin-top:6px;">⚠ {{ r.extra|length }} venta(s) de PedidosYa en Caja no aparecen en el reporte:
  {% for s in r.extra %}{{ s.day.strftime('%d/%m') }} {{ money(s.total) }}{% if not loop.last %} · {% endif %}{% endfor %}</div>{% endif %}

<h3>Pedido por pedido</h3>
<table class="t"><tr><th>Fecha</th><th>Pedido</th><th>Productos</th><th>Pago</th><th class="r">Vendido</th><th class="r">Comisión</th>
  <th class="r">Desc. tuyo</th><th class="r">Publicidad</th><th class="r">Online + imp.</th><th class="r">Reclamos/otros</th><th class="r">Te queda</th><th class="r">%</th><th>En Caja</th></tr>
{% for x in r.rows %}{% set o = x.o %}
<tr class="{{ 'cx' if x.cancelled else ('low' if x.kept_pct < 50 else '') }}"><td>{{ o.ordered_at.strftime('%d/%m %H:%M') }}</td><td>{{ o.order_no }}</td>
  <td>{{ o.items }}{% if o.claim %} <span class="no">· reclamo: {{ o.claim }}</span>{% endif %}</td><td>{{ o.pay_type }}</td>
  <td class="r">{{ money(o.gross) }}</td><td class="r">{{ money(o.commission) }}</td><td class="r">{{ money(o.own_discount) }}</td>
  <td class="r">{{ money(o.marketing) }}</td><td class="r">{{ money(o.online_fee + o.tax) }}</td><td class="r">{{ money(o.other) }}</td>
  <td class="r"><b>{{ money(o.net) }}</b></td><td class="r">{{ x.kept_pct }}</td>
  <td>{% if x.cancelled %}{{ o.status }}{% elif x.match %}<span class="ok">✔</span>{% else %}<span class="no">✗ falta</span>{% endif %}</td></tr>{% endfor %}
</table>
<div class="muted">En rojo: pedidos donde te quedó menos de la mitad de lo vendido.</div>
{% else %}<div class="muted">No hay pedidos en esas fechas. Subí el reporte.</div>{% endif %}
</body></html>
"""

PARTS = [("commission", "#db2777"), ("own_discount", "#f59e0b"), ("marketing", "#7c3aed"), ("online_fee", "#0369a1"),
         ("tax", "#64748b"), ("other", "#b42318"), ("net", "#16a34a")]
LABELS = {"commission": "Comisión", "own_discount": "Descuentos tuyos", "marketing": "Publicidad", "online_fee": "Pago online",
          "tax": "Impuestos", "other": "Reclamos y otros", "net": "Te queda"}


def register_apps_routes(app, *, login_required, current_user, BASE_CSS):
    def money(v):
        v = int(round(v or 0))
        return ("-" if v < 0 else "") + "$ " + f"{abs(v):,}".replace(",", ".")

    def pct(a, b):
        return f"{a * 100 / b:.1f} %".replace(".", ",") if b else "-"

    @app.route("/ventas/pedidosya", methods=["GET", "POST"], endpoint="pos_apps")
    @login_required
    def pos_apps():
        me = current_user()
        if not (can_use_pos(me) and can_manage_attendance(me)):
            return redirect(url_for("pos_index"))
        msg = err = None
        if request.method == "POST":
            f = request.files.get("file")
            try:
                if f is None or not f.filename:
                    raise ValueError("Elegí el archivo.")
                if not f.filename.lower().endswith(".csv"):
                    raise ValueError("Subí el archivo en CSV (el Excel de PedidosYa viene dañado y no se puede leer).")
                rows = parse_pedidosya(f.read(3_000_000))
                new, upd = import_rows(rows)
                msg = f"Listo: {new} pedido(s) nuevos y {upd} actualizados."
                start, end = min(r["day"] for r in rows), max(r["day"] for r in rows)
            except ValueError as ex:
                db.session.rollback()
                err = str(ex)
        if request.method == "GET" or err:
            try:
                start = date.fromisoformat(request.args.get("from") or "")
                end = date.fromisoformat(request.args.get("to") or "")
            except ValueError:
                _first, last = last_range()
                end = last or local_today()
                start = end - timedelta(days=14)
        return render_template_string(APPS_HTML, base_css=BASE_CSS, r=report(start, end), start=start.isoformat(),
                                      end=end.isoformat(), money=money, pct=pct, parts=PARTS, labels=LABELS,
                                      msg=msg, err=err)
