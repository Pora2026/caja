"""Cierre de caja desde Ventas: contar (sin ver lo esperado), comparar y cerrar con lo real."""
from __future__ import annotations

from datetime import datetime
from urllib.parse import quote

from flask import redirect, render_template_string, request, url_for

from extensions import db
from services.cierre_service import (
    BILLS,
    CADETE,
    MAX_EXTRA,
    cadete_pay,
    delivery_trips,
    new_expenses,
    GREEN_ABS,
    GREEN_PCT,
    YELLOW_PCT,
    ShiftAuditStore,
    compare,
    counted_cash,
    shift_sales,
)

CIERRE_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>Cierre de caja - PORA</title>{{ base_css|safe }}
<style>
  .wrap{max-width:900px;}
  .steps{display:flex;gap:6px;margin:8px 0 14px;flex-wrap:wrap;}
  .steps span{padding:6px 12px;border-radius:999px;background:#eee;font-size:13px;font-weight:700;color:#666;}
  .steps span.on{background:#5a2ca0;color:#fff;}
  .card{border:1px solid #e5e5e5;border-radius:14px;padding:14px;margin-bottom:12px;background:#fff;}
  .card h3{margin:0 0 10px;}
  .g2{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:10px;}
  .card label{display:block;font-size:13px;font-weight:700;margin-bottom:3px;}
  .card input,.card select{padding:8px;font-size:16px;border:1px solid #ccc;border-radius:8px;width:100%;box-sizing:border-box;}
  .bills{border-collapse:collapse;} .bills td{padding:4px 8px;} .bills input{width:80px;text-align:right;}
  .bills td.r{text-align:right;min-width:100px;}
  .big{font-size:22px;font-weight:800;}
  .t{border-collapse:collapse;width:100%;font-size:15px;} .t th,.t td{padding:7px 8px;border-bottom:1px solid #eee;text-align:left;}
  .t .r{text-align:right;}
  tr.ok td.d{color:#166534;background:#dcfce7;} tr.warn td.d{color:#92400e;background:#fef3c7;} tr.bad td.d{color:#b42318;background:#fee2e2;}
  .dot{display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:6px;}
  .ok .dot{background:#16a34a;} .warn .dot{background:#f59e0b;} .bad .dot{background:#dc2626;}
  .why input{width:100%;padding:6px;font-size:14px;}
  .btnbig{padding:12px 18px;font-size:16px;}
  .legend{font-size:12px;color:#666;margin-top:6px;}
</style></head>
<body><div class="wrap">
<a href="{{ url_for('pos_index') }}">&larr; Volver a Ventas</a> · <a href="{{ url_for('shift', id=s.id, d=s.day.isoformat()) }}">Ver el turno en Caja</a>
<h2>🔒 Cierre de caja · Turno {{ turn_name }} · {{ s.day.strftime('%d/%m/%Y') }}</h2>
<div class="steps"><span class="{{ 'on' if mode == 'count' else '' }}">1. Contar y cargar</span>
  <span class="{{ 'on' if mode == 'compare' else '' }}">2. Comparar</span><span class="{{ 'on' if mode == 'done' else '' }}">3. Cerrado</span></div>
{% if prueba %}<div class="box" style="border-color:#7c3aed;background:#f3efff;"><b>🧪 Modo prueba.</b> Este turno ya está cerrado. Podés hacer todo el cierre para ver cómo funciona, pero no se guarda nada.</div>{% endif %}
{% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{ err }}</div>{% endif %}

{% if mode == 'count' %}
<form method="post" id="cf" autocomplete="off"><input type="hidden" name="action" value="compare">{% if prueba %}<input type="hidden" name="prueba" value="1">{% endif %}
  <div class="card"><div class="g2">
    <div><label>Quién cierra</label><select name="closer">{% for u in users %}<option {% if u == f.closer %}selected{% endif %}>{{ u }}</option>{% endfor %}</select>
      <div class="muted">Por defecto, quien más vendió en el turno.</div></div>
    <div><label>Caja inicial</label><div class="big">{{ money(s.opening_cash) }}</div><div class="muted">Abrió: {{ s.responsible }}</div></div>
    <div><label>Egresos del turno</label><div class="big" id="eg-total">{{ money(egresos) }}</div>
      <div class="muted">Se cargan abajo, en este mismo cierre.</div></div>
  </div></div>

  <div class="card"><h3>💸 Egresos (pagados con efectivo de la caja)</h3>
    {% if expenses %}<div class="muted" style="margin-bottom:6px;">Ya cargados en el turno:
      {% for e in expenses %}<b>{{ e.category }}</b>{% if e.note %} ({{ e.note }}){% endif %} {{ money(e.amount) }}{% if not loop.last %} · {% endif %}{% endfor %}</div>{% endif %}
    <div style="border:1px solid #e5e5e5;border-radius:12px;padding:10px;margin-bottom:10px;">
      <label style="display:flex;gap:8px;align-items:center;font-size:15px;"><input type="checkbox" name="cad_on" value="1" id="cad_on" style="width:auto;" {% if cad_on %}checked{% endif %}> 🛵 Pago al cadete</label>
      {% if has_cadete %}<div class="muted">Ojo: ya hay un pago a cadete cargado en el turno.</div>{% endif %}
      <div id="cad_box">
      <table class="bills" style="margin-top:6px;"><tr><th></th><th>Tarifa</th><th>Viajes</th><th></th></tr>
        {% for i in range(4) %}<tr><td>{{ tier_names[i] }}</td><td>$ <input name="cad_r{{ i }}" value="{{ f.get('cad_r' ~ i, rates[i]) }}" inputmode="numeric" class="cr"></td>
          <td><input name="cad_q{{ i }}" value="{{ f.get('cad_q' ~ i, trips[i]) }}" inputmode="numeric" class="cq"></td><td class="r" id="ct{{ i }}"></td></tr>{% endfor %}
        <tr><td>Horas</td><td>$ <input name="cad_r4" value="{{ f.get('cad_r4', rates[4]) }}" inputmode="numeric" id="cad_r4"> /h</td>
          <td><input type="time" name="cad_in" id="cad_in" value="{{ f.get('cad_in', hour_in) }}" style="width:110px;"> a <input type="time" name="cad_out" id="cad_out" value="{{ f.get('cad_out', hour_out) }}" style="width:110px;"></td><td class="r" id="ct4"></td></tr>
        <tr><td>Consumo del cadete (se descuenta)</td><td>$ <input name="cad_cons" id="cad_cons" value="{{ f.get('cad_cons', '') }}" inputmode="numeric"></td>
          <td colspan="2"><input name="cad_cons_note" maxlength="60" placeholder="ej. gaseosa" value="{{ f.get('cad_cons_note', '') }}"></td></tr>
        <tr><td colspan="3"><b>Total a pagar al cadete</b></td><td class="r big" id="cad_total">$ 0</td></tr></table>
      <div class="muted">Los viajes vienen de las ventas con delivery y los pedidos con envío del turno. Se pueden cambiar.</div></div>
    </div>
    <label>Otros egresos</label>
    <div id="eg_rows">{% for r in extra %}<div class="g2 egr" style="margin-bottom:6px;grid-template-columns:2fr 1fr 2fr;">
      <select name="eg_cat_{{ loop.index0 }}">{% for c in categories %}{% if c != cadete %}<option {% if c == r.cat %}selected{% endif %}>{{ c }}</option>{% endif %}{% endfor %}</select>
      <input name="eg_amt_{{ loop.index0 }}" inputmode="numeric" placeholder="$" value="{{ r.amt }}" class="ea">
      <input name="eg_note_{{ loop.index0 }}" maxlength="120" placeholder="nota (obligatoria si es Otros)" value="{{ r.note }}"></div>{% endfor %}</div>
    <button type="button" class="btn2" id="eg_add">+ Otro egreso</button>
  </div>

  <div class="card"><h3>💵 Efectivo</h3><div class="g2">
    <div><label>Efectivo total que hay en la caja ($)</label><input name="cash_total" id="cash_total" inputmode="numeric" required value="{{ f.get('cash_total', '') }}">
      <div class="muted">Todo lo que hay, antes de retirar. Los egresos ya pagados no van: ya salieron de la caja.</div></div>
  </div></div>

  <div class="card"><h3>📱 Lo que dicen las apps del turno</h3><div class="g2">
    <div><label>Mercado Pago ($)</label><input name="r_MP" inputmode="numeric" value="{{ f.get('r_MP', '') }}" placeholder="todo lo cobrado"></div>
    <div><label>BNA ($)</label><input name="r_BNA" inputmode="numeric" value="{{ f.get('r_BNA', '') }}"></div>
    <div><label>PedidosYa ($)</label><input name="r_PEDIDOSYA" inputmode="numeric" value="{{ f.get('r_PEDIDOSYA', '') }}" placeholder="ventas del turno en la app"></div>
    <div><label>Rappi ($)</label><input name="r_RAPPI" inputmode="numeric" value="{{ f.get('r_RAPPI', '') }}"></div>
    <div><label>Pedidos en las apps (cantidad)</label><input name="apps_orders" maxlength="60" value="{{ f.get('apps_orders', '') }}" placeholder="ej. PY 6 · Rappi 1"></div>
  </div><div class="muted" style="margin-top:6px;">PedidosYa y Rappi: el total de ventas del turno que muestra la app. Lo que pagan de verdad se concilia cada 15 días.</div></div>

  <div class="card"><h3>🧮 Lo que queda en la caja</h3><div class="g2">
    <div><label>Queda en la caja para el turno que sigue ($)</label><input name="cash_final" inputmode="numeric" id="cash_final" required value="{{ f.get('cash_final', '') }}"></div>
    <div><label>Se retira</label><div class="big" id="retiro">$ 0</div></div></div></div>
  <button class="btn btnbig">Comparar con lo vendido &rarr;</button>
</form>
<script>
const money=v=>'$ '+Math.round(v||0).toLocaleString('es-AR'); const n=s=>parseInt(String(s||'').replace(/\\D/g,''),10)||0;
const KEY='cierre_{{ s.id }}{{ '_prueba' if prueba else '' }}';
const EG0={{ egresos }}, MAXX={{ max_extra }};
function cad(){ const on=document.getElementById('cad_on').checked; document.getElementById('cad_box').style.opacity=on?1:.45;
  const rs=[...document.querySelectorAll('.cr')], qs=[...document.querySelectorAll('.cq')]; let t=0;
  rs.forEach((r,i)=>{ const v=n(r.value)*n(qs[i].value); t+=v; document.getElementById('ct'+i).textContent=v?money(v):''; });
  const [h1,m1]=(document.getElementById('cad_in').value||'0:0').split(':').map(Number), [h2,m2]=(document.getElementById('cad_out').value||'0:0').split(':').map(Number);
  const hrs=Math.max(0,Math.round(((h2*60+m2)-(h1*60+m1))/60*100)/100), vh=Math.round(n(document.getElementById('cad_r4').value)*hrs); t+=vh;
  document.getElementById('ct4').textContent=hrs?`${hrs.toFixed(2).replace('.',',')} h = ${money(vh)}`:'';
  t=Math.max(0,t-n(document.getElementById('cad_cons').value)); document.getElementById('cad_total').textContent=money(t); return on?t:0; }
function egs(){ let t=EG0+cad(); document.querySelectorAll('.ea').forEach(i=>t+=n(i.value)); document.getElementById('eg-total').textContent=money(t); }
document.getElementById('eg_add').onclick=()=>{ const k=document.querySelectorAll('.egr').length; if(k>=MAXX) return;
  const d=document.querySelector('.egr').cloneNode(true); d.querySelectorAll('[name]').forEach(x=>{ x.name=x.name.replace(/_\d+$/,'_'+k); if(x.tagName==='INPUT') x.value=''; });
  document.getElementById('eg_rows').appendChild(d); };
function calc(){ egs(); const t=n(document.getElementById('cash_total').value);
  document.getElementById('retiro').textContent=money(Math.max(0, t-n(document.getElementById('cash_final').value)));
  const d={}; document.querySelectorAll('#cf input,#cf select').forEach(i=>{ if(i.name&&i.name!=='action') d[i.name]=i.value; }); localStorage.setItem(KEY, JSON.stringify(d)); }
try{ const d=JSON.parse(localStorage.getItem(KEY)||'null'); if(d && {{ 'false' if f else 'true' }}) Object.entries(d).forEach(([k,v])=>{ const i=document.querySelector(`#cf [name="${k}"]`); if(i) i.value=v; }); }catch(e){}
document.getElementById('cf').addEventListener('input', calc); calc();
</script>
{% endif %}

{% if mode == 'compare' %}
<form method="post">
  {% for k, v in carry.items() %}<input type="hidden" name="{{ k }}" value="{{ v }}">{% endfor %}
  <div class="card"><h3>Lo que debería haber y lo que hay</h3>
  <table class="t"><tr><th>Medio</th><th class="r">Vendido en el turno</th><th class="r">Debería haber</th><th class="r">Hay (real)</th><th class="r">Diferencia</th><th></th></tr>
  {% for r in rows %}<tr class="{{ r.level }}"><td><span class="dot"></span>{{ r.label }}{% if r.count %} <span class="muted">({{ r.count }})</span>{% endif %}</td>
    <td class="r">{{ money(r.sold) }}</td><td class="r">{{ money(r.expected) }}</td><td class="r"><b>{{ money(r.real) }}</b></td>
    <td class="r d"><b>{{ ('+' if r.diff > 0 else '') ~ money(r.diff) }}</b>{% if r.diff %} <small>({{ r.pct }} %)</small>{% endif %}</td>
    <td class="why">{% if r.level != 'ok' %}<input name="why_{{ r.key }}" placeholder="{{ 'Motivo (obligatorio)' if r.level == 'bad' else 'Motivo (opcional)' }}" {% if r.level == 'bad' %}required{% endif %} value="{{ reasons.get(r.key, '') }}">{% endif %}</td></tr>{% endfor %}
  <tr><th>Total</th><th class="r">{{ money(tot.sold) }}</th><th class="r">{{ money(tot.expected) }}</th><th class="r">{{ money(tot.real) }}</th>
    <th class="r">{{ ('+' if tot.diff > 0 else '') ~ money(tot.diff) }}</th><th></th></tr></table>
  {% if new_eg %}<div class="muted" style="margin:6px 0;">Egresos de este cierre: {% for e in new_eg %}<b>{{ e.category }}</b>{% if e.note %} ({{ e.note }}){% endif %} {{ money(e.amount) }}{% if not loop.last %} · {% endif %}{% endfor %}</div>{% endif %}
  <div class="legend">Efectivo: debería haber = caja inicial {{ money(s.opening_cash) }} + ventas en efectivo − egresos {{ money(egresos) }}.
    Colores por % de lo vendido en ese medio: <span style="color:#166534">● hasta {{ green_pct|int }} % o menos de {{ money(green_abs) }}</span> ·
    <span style="color:#92400e">● {{ green_pct|int }} a {{ yellow_pct|int }} %</span> · <span style="color:#b42318">● más de {{ yellow_pct|int }} %</span>.
    "+" = hay más de lo cargado en Ventas (faltó cargar alguna venta). "−" = falta plata o se cobró por otro medio.</div></div>
  <div class="card"><div class="g2">
    <div><label>Cierra</label><div class="big">{{ carry.closer }}</div></div>
    <div><label>Efectivo contado</label><div class="big">{{ money(counted) }}</div></div>
    <div><label>Queda en la caja</label><div class="big">{{ money(cash_final) }}</div></div>
    <div><label>Se retira</label><div class="big">{{ money(retiro) }}</div></div></div>
    <div class="muted" style="margin-top:6px;">Al cerrar se guarda lo real. Lo de Ventas queda para comparar.</div></div>
  <button class="btn2 btnbig" name="action" value="back" formnovalidate>&larr; Volver a contar</button>
  <button class="btn btnbig" name="action" value="close">{{ '🧪 Probar el cierre (no se guarda)' if prueba else '🔒 Cerrar turno' }}</button>
</form>
{% endif %}

{% if mode == 'done' %}
<div class="card" style="border-color:#86efac;background:#f0fdf4;"><h3>{{ '🧪 Así quedaría el cierre (prueba: no se guardó nada)' if prueba else '✔ Turno cerrado' }}</h3>
  <pre style="white-space:pre-wrap;font-family:inherit;font-size:15px;">{{ summary }}</pre>
  {% if not prueba %}<a class="btn btnbig" href="https://wa.me/?text={{ summary_q }}" target="_blank">Compartir por WhatsApp</a>{% endif %}
  <a class="btn2 btnbig" href="{{ url_for('caja_index', d=s.day.isoformat()) }}">Ir a Caja</a></div>
{% endif %}
</div></body></html>
"""

NO_SHIFT_HTML = """
<!doctype html><html lang="es"><head><meta charset="utf-8"><title>Cierre de caja</title>{{ base_css|safe }}</head><body>
<a href="{{ url_for('pos_index') }}">&larr; Volver a Ventas</a>
<h2>🔒 Cierre de caja</h2>
<div class="box" style="border-color:#e6b45b;background:#fff4d6;">No hay un turno abierto hoy. Primero abrí el turno en Caja, con la caja inicial.</div>
<p>{% for t, name in turns %}<a class="btn" href="{{ url_for('open_shift', turn=t, d=today) }}">Abrir turno {{ name }}</a> {% endfor %}</p>
{% if closed %}<h3>🧪 Probar el cierre sin guardar</h3>
<div class="muted">Estos turnos ya están cerrados. Podés probar el cierre nuevo con ellos: no cambia ningún dato.</div>
<p>{% for c in closed %}<a class="btn2" href="{{ url_for('shift_cierre', id=c.id, prueba=1) }}">Probar con el turno {{ c.name }}</a> {% endfor %}</p>{% endif %}<p><a href="/caja/pruebas-cierre">Ver registro de pruebas de cierre</a> · <a href="/caja/auditoria">Auditoría de caja</a></p>
</body></html>
"""


def register_cierre_routes(app, *, login_required, current_user, Shift, ShiftClose, CashExpense, TURN_NAMES,
                           BASE_CSS, backup_caja_local_y_drive, calc_ending_calc, caja_sync_day_callback=None,
                           CATEGORIES=(), build_delivery_payload=None, DELIVERY_SHIFT_PRESETS=None):
    from services.attendance_quick_service import local_now, local_today

    def money(v):
        v = int(round(v or 0))
        return ("-" if v < 0 else "") + "$ " + f"{abs(v):,}".replace(",", ".")

    def _int(txt) -> int:
        raw = str(txt or "").replace(".", "").replace("$", "").strip()
        return int(raw) if raw.isdigit() else 0

    def _users(first: str):
        from models.user import User

        names = [u.username for u in User.query.filter_by(is_active=1).order_by(User.username).all() if u.username]
        if first in names:
            names.remove(first)
            names.insert(0, first)
        return names

    def _summary(s, closer, rows, reasons, egresos, retiro, cash_final):
        icon = {"ok": "🟢", "warn": "🟡", "bad": "🔴"}
        lines = [f"PORÁ · Cierre turno {TURN_NAMES.get(s.turn, s.turn)} {s.day.strftime('%d/%m')}", f"Cerró: {closer}", ""]
        for r in rows:
            if r["sold"] or r["real"]:
                lines.append(f"{icon[r['level']]} {r['label']}: real {money(r['real'])} · dif. {money(r['diff'])}"
                             + (f" ({reasons[r['key']]})" if reasons.get(r["key"]) else ""))
        lines += ["", f"Egresos: {money(egresos)}", f"Retirado: {money(retiro)} · Queda en caja: {money(cash_final)}"]
        return "\n".join(lines)

    @app.route("/caja/pruebas-cierre", endpoint="trial_closes")
    @login_required
    def trial_closes():
        import json as _json
        from html import escape
        me = current_user()
        if not me or me.role != "admin":
            return "Solo administradores.", 403
        from models.caja import ShiftTrial
        ShiftTrial.__table__.create(bind=db.engine, checkfirst=True)
        out = []
        for t in ShiftTrial.query.order_by(ShiftTrial.id.desc()).limit(100).all():
            s = Shift.query.get(t.shift_id)
            det = "".join(
                f"<tr><td>{escape(str(r['label']))}</td><td>{money(r['expected'])}</td><td>{money(r['real'])}</td>"
                f"<td>{money(r['diff'])}</td></tr>" for r in _json.loads(t.rows_json or "[]"))
            when = t.created_at.strftime("%d/%m %H:%M") if t.created_at else ""
            out.append(
                f"<details style='margin:8px 0;border:1px solid #ddd;border-radius:8px;padding:8px;'><summary><b>{when}</b> · "
                f"{s.day.strftime('%d/%m') if s else '?'} {TURN_NAMES.get(s.turn, s.turn) if s else ''} · cerró {escape(t.closer or '')}"
                f" · contado {money(t.counted_cash)} · retiro {money(t.withdrawn)} · queda {money(t.cash_final)}</summary>"
                f"<table style='border-collapse:collapse;margin-top:6px;'><tr><th>Medio</th><th>Esperado</th><th>Real</th><th>Dif.</th></tr>{det}</table>"
                f"<div>Egresos: {money(t.egresos)} · Billetes: {escape(t.bills_json or '')}</div></details>")
        body = "".join(out) or "<p>Todavía no hay pruebas registradas.</p>"
        return render_template_string("<!doctype html><meta charset='utf-8'>{{ base_css|safe }}"
                                      "<a href='/ventas/cierre'>&larr; Volver</a><h2>Pruebas de cierre</h2>"
                                      "<p>Registro de las pruebas hechas con 'Probar el cierre sin guardar'.</p>{{ body|safe }}",
                                      base_css=BASE_CSS, body=body)

    @app.route("/caja/exportar-ventas", endpoint="export_sales_csv")
    @login_required
    def export_sales_csv():
        """CSV con cada venta (fecha, hora local, medio, monto) para cruzar con el reporte de Mercado Pago."""
        import csv
        import io
        from datetime import date as _date, timedelta as _td
        from flask import Response
        from models.pos import PosSale
        from services.pos_service import ensure_tables as _ens
        me = current_user()
        if not me or me.role != "admin":
            return "Solo administradores.", 403
        _ens()
        try:
            d1 = _date.fromisoformat((request.args.get("desde") or "")[:10])
        except ValueError:
            d1 = _date(2026, 12, 28)
        try:
            d2 = _date.fromisoformat((request.args.get("hasta") or "")[:10])
        except ValueError:
            d2 = local_today()
        buf = io.StringIO()
        w = csv.writer(buf, delimiter=";")
        w.writerow(["id", "dia", "hora_local", "turno", "canal", "medio", "total", "estado", "vendedor", "nota"])
        for x in PosSale.query.filter(PosSale.day >= d1, PosSale.day <= d2).order_by(PosSale.created_at.asc()).all():
            loc = x.created_at - _td(hours=3) if x.created_at else None
            w.writerow([x.id, x.day.isoformat(), loc.strftime("%H:%M:%S") if loc else "",
                        "Mañana" if loc and loc.hour < 14 else "Tarde", x.channel, x.payment, int(x.total or 0),
                        x.status, x.seller or "", (x.note or "").replace("\n", " ")])
        return Response("\ufeff" + buf.getvalue(), mimetype="text/csv; charset=utf-8",
                        headers={"Content-Disposition": f'attachment; filename="ventas_{d1.isoformat()}_{d2.isoformat()}.csv"'})
    @app.route("/caja/auditoria", endpoint="cash_audit")
    @login_required
    def cash_audit():
        """Auditoria de efectivo y Mercado Pago (QR y transferencia) por turno, con egresos y cadena de caja."""
        import json as _json
        from datetime import date as _date, timedelta as _td
        from html import escape
        from models.caja import ShiftAudit
        from models.pos import PosSale
        from services.cierre_service import _in_turn
        from services.pos_service import INTERNAL_CHANNELS as _INT, ensure_tables as _ens
        me = current_user()
        if not me or me.role != "admin":
            return "Solo administradores.", 403
        _ens()
        ShiftAuditStore.ensure()
        today = local_today()
        try:
            d1 = _date.fromisoformat((request.args.get("desde") or "")[:10])
        except ValueError:
            d1 = _date(2026, 12, 28)
        try:
            d2 = _date.fromisoformat((request.args.get("hasta") or "")[:10])
        except ValueError:
            d2 = today
        shifts = Shift.query.filter(Shift.day >= d1, Shift.day <= d2).order_by(Shift.day.asc(), Shift.turn.desc()).all()
        sales = PosSale.query.filter(PosSale.day >= d1, PosSale.day <= d2).all()
        out, findings, prev_end = [], [], None
        tot = dict(cash=0, qr=0, tr=0, oth=0, eg=0, dif=0)
        for s in shifts:
            name = f"{s.day.strftime('%d/%m')} {TURN_NAMES.get(s.turn, s.turn)}"
            ss = [x for x in sales if x.day == s.day and x.status == "OK" and x.channel not in _INT
                  and _in_turn(x.created_at, s.turn)]
            def sm(*pm):
                return sum(int(x.total or 0) for x in ss if x.payment in pm)
            cash, qr, tr = sm("EFECTIVO"), sm("MP"), sm("MP_TRANSF")
            oth = sm("MP_DEB", "MP_CRED")
            exps = CashExpense.query.filter_by(shift_id=s.id).all()
            eg = sum(int(e.amount or 0) for e in exps)
            opening = int(s.opening_cash or 0)
            expected = opening + cash - eg
            au = ShiftAudit.query.filter_by(shift_id=s.id).first()
            cl = ShiftClose.query.filter_by(shift_id=s.id).order_by(ShiftClose.id.desc()).first()
            real_cash = real_mp = None
            why = ""
            if au is not None:
                rows = {r["key"]: r for r in _json.loads(au.rows_json or "[]")}
                real_cash = rows.get("EFECTIVO", {}).get("real")
                real_mp = rows.get("MP", {}).get("real")
                why = "; ".join(v for v in _json.loads(au.reasons_json or "{}").values() if v)
            retiro = None
            if cl is not None:
                retiro = int(cl.withdrawn_cash if cl.withdrawn_cash is not None else (s.sales_cash or 0))
            if real_cash is None and cl is not None and cl.ending_cash is not None:
                real_cash = retiro + int(cl.ending_cash)   # cierre viejo: lo retirado + lo que quedo
            if real_mp is None and s.status == "CLOSED":
                real_mp = int(s.sales_mp or 0)
            dif = (real_cash - expected) if real_cash is not None else None
            mp_dif = (real_mp - (qr + tr + oth)) if real_mp is not None else None
            end = int(cl.ending_cash) if cl is not None and cl.ending_cash is not None else None
            if s.status != "CLOSED":
                findings.append(f"{name}: el turno sigue abierto.")
            elif cl is None:
                findings.append(f"{name}: cerrado sin registro de cierre.")
            if prev_end is not None and opening != prev_end:
                findings.append(f"{name}: abrio con {money(opening)} y el turno anterior dejo {money(prev_end)} "
                                f"(salto de {money(opening - prev_end)}).")
            if dif:
                findings.append(f"{name}: en efectivo {'sobra' if dif > 0 else 'falta'} {money(abs(dif))}. "
                                f"Esperaba {money(expected)} y hay {money(real_cash)} (retiro {money(retiro)} + queda {money(end)}).")
            if mp_dif:
                findings.append(f"{name}: en Mercado Pago {'sobra' if mp_dif > 0 else 'falta'} {money(abs(mp_dif))}. "
                                f"Pantalla: QR {money(qr)} + transf. {money(tr)} + deb/cred {money(oth)}; cierre: {money(real_mp)}.")
            for e in exps:
                if not (e.note or "").strip():
                    findings.append(f"{name}: egreso de {money(e.amount)} ({escape(e.category)}) sin nota.")
            seen = {}
            for e in exps:
                seen[(e.category, e.amount)] = seen.get((e.category, e.amount), 0) + 1
            for (c, a_), n_ in seen.items():
                if n_ > 1:
                    findings.append(f"{name}: egreso repetido {n_} veces ({escape(c)} {money(a_)}).")
            if end is not None:
                prev_end = end
            elif au is not None:
                prev_end = None
            tot["cash"] += cash; tot["qr"] += qr; tot["tr"] += tr; tot["oth"] += oth; tot["eg"] += eg
            tot["dif"] += dif or 0
            eg_txt = "<br>".join(f"{escape(e.category)} {money(e.amount)}" + (f" · {escape(e.note)}" if e.note else "")
                                 for e in exps) or "-"
            def cell(v):
                return "-" if v is None else (f"<b style='color:{'#b42318' if v < 0 else '#b45309'}'>{money(v)}</b>" if v else "0")
            out.append(f"<tr><td>{name}<br><small>{escape(s.status or '')}</small></td><td class='r'>{money(opening)}</td>"
                       f"<td class='r'>{money(cash)}</td><td class='r'>{money(eg)}<br><small>{eg_txt}</small></td>"
                       f"<td class='r'>{money(expected)}</td><td class='r'>{money(real_cash) if real_cash is not None else '-'}<br><small>retiro {money(retiro) if retiro is not None else '-'}</small></td>"
                       f"<td class='r'>{cell(dif)}</td><td class='r'>{money(end) if end is not None else '-'}</td>"
                       f"<td class='r'>{money(qr)}</td><td class='r'>{money(tr)}</td><td class='r'>{money(oth)}</td>"
                       f"<td class='r'>{money(real_mp) if real_mp is not None else '-'}</td><td class='r'>{cell(mp_dif)}</td>"
                       f"<td>{escape(why) or '-'}</td></tr>")
        # ventas fuera de turno o sin turno
        days_with_shift = {(s.day, s.turn) for s in shifts}
        orphan = {}
        for x in sales:
            if x.status == "OK" and x.channel not in _INT and x.payment in ("EFECTIVO", "MP", "MP_TRANSF", "MP_DEB", "MP_CRED"):
                k = (x.day, "MORNING" if _in_turn(x.created_at, "MORNING") else "AFTERNOON")
                if k not in days_with_shift:
                    o = orphan.setdefault(k, [0, 0])
                    o[0] += 1
                    o[1] += int(x.total or 0)
        for (dy, tn), (n_, tt) in sorted(orphan.items()):
            findings.append(f"{dy.strftime('%d/%m')} {TURN_NAMES.get(tn, tn)}: {n_} venta(s) por {money(tt)} sin turno de caja abierto. "
                            "Esas ventas no entran en ningun cierre.")
        voided = [x for x in sales if x.status != "OK"]
        if voided:
            findings.append(f"Ventas anuladas en el periodo: {len(voided)} por {money(sum(int(x.total or 0) for x in voided))}.")
        head = ("<tr><th>Turno</th><th>Apertura</th><th>Ventas efectivo</th><th>Egresos</th><th>Esperado</th><th>Contado real</th>"
                "<th>Dif. efectivo</th><th>Queda en caja</th><th>MP QR</th><th>MP transf.</th><th>MP deb/cred</th>"
                "<th>MP real (cierre)</th><th>Dif. MP</th><th>Motivos</th></tr>")
        foot = (f"<tr><th>Total</th><th></th><th class='r'>{money(tot['cash'])}</th><th class='r'>{money(tot['eg'])}</th><th></th><th></th>"
                f"<th class='r'>{money(tot['dif'])}</th><th></th><th class='r'>{money(tot['qr'])}</th><th class='r'>{money(tot['tr'])}</th>"
                f"<th class='r'>{money(tot['oth'])}</th><th></th><th></th><th></th></tr>")
        fl = "".join(f"<li>{f}</li>" for f in findings) or "<li>Sin hallazgos.</li>"
        body = (f"<form method='get'>Desde <input type='date' name='desde' value='{d1.isoformat()}'> hasta "
                f"<input type='date' name='hasta' value='{d2.isoformat()}'> <button class='btn'>Ver</button> <a class='btn' href='/caja/exportar-ventas?desde={d1.isoformat()}&hasta={d2.isoformat()}'>Bajar ventas (CSV)</a></form>"
                f"<h3>Que surge</h3><ul>{fl}</ul><div style='overflow-x:auto'><table class='t'>{head}{''.join(out)}{foot}</table></div>"
                "<p style='font-size:12px;color:#555'>Esperado = apertura + ventas en efectivo - egresos. "
                "Apertura debe ser igual a lo que quedo en caja el turno anterior. "
                "Contado real = lo retirado + lo que queda en caja. MP real es un solo numero en el cierre: se compara contra QR + transferencia + debito/credito de la pantalla. "
                "PedidosYa, Rappi y BNA no se incluyen.</p>")
        return render_template_string(
            "<!doctype html><meta charset='utf-8'><meta name='viewport' content='width=device-width, initial-scale=1'>"
            "{{ base_css|safe }}<style>.t{border-collapse:collapse;font-size:13px;width:100%}.t th,.t td{border-bottom:1px solid #e5e5e5;"
            "padding:5px 7px;text-align:left;vertical-align:top}.t .r{text-align:right;white-space:nowrap}small{color:#666}</style>"
            "<a href='/ventas'>&larr; Volver</a><h2>Auditoria de caja</h2>{{ body|safe }}", base_css=BASE_CSS, body=body)
    @app.route("/ventas/cierre", endpoint="pos_cierre")
    @login_required
    def pos_cierre():
        today = local_today()
        open_rows = Shift.query.filter_by(day=today, status="OPEN").all()
        if not open_rows:
            closed = [{"id": x.id, "name": TURN_NAMES.get(x.turn, x.turn)}
                      for x in Shift.query.filter_by(day=today, status="CLOSED").order_by(Shift.turn.desc()).all()]
            return render_template_string(NO_SHIFT_HTML, base_css=BASE_CSS, today=today.isoformat(), closed=closed,
                                          turns=[(t, TURN_NAMES.get(t, t)) for t in ("MORNING", "AFTERNOON")])
        want = "MORNING" if local_now().hour < 14 else "AFTERNOON"
        s = next((x for x in open_rows if x.turn == want), open_rows[0])
        return redirect(url_for("shift_cierre", id=s.id))

    @app.route("/caja/shift/<int:id>/cierre", methods=["GET", "POST"], endpoint="shift_cierre")
    @login_required
    def shift_cierre(id):
        s = Shift.query.get_or_404(id)
        ShiftAuditStore.ensure()
        expenses = CashExpense.query.filter_by(shift_id=id).all()
        egresos = sum(int(e.amount or 0) for e in expenses)
        sales = shift_sales(s.day, s.turn)
        ctx = dict(base_css=BASE_CSS, s=s, turn_name=TURN_NAMES.get(s.turn, s.turn), money=money, err=None,
                   expenses=expenses, egresos=egresos, bills=BILLS, green_pct=GREEN_PCT, yellow_pct=YELLOW_PCT,
                   green_abs=GREEN_ABS)
        # Modo prueba: un turno ya cerrado se puede "cerrar" para ver cómo funciona, sin guardar nada.
        prueba = s.status != "OPEN" and request.values.get("prueba") == "1"
        ctx["prueba"] = prueba
        if s.status != "OPEN" and not prueba:
            return redirect(url_for("shift", id=id, d=s.day.isoformat()))
        me = current_user()
        default_closer = sales["top_seller"] or (me.username if me else "")
        action = request.form.get("action") or ""
        form = request.form
        payload = build_delivery_payload(s) if build_delivery_payload else {"rates": [1500, 2000, 2500, 3000, 2500]}
        preset = (DELIVERY_SHIFT_PRESETS or {}).get(s.turn, {"hour_in": "", "hour_out": ""})
        has_cadete = any(e.category == CADETE for e in expenses)
        egresos_base = egresos

        def count_page(f, err=None):
            trips = delivery_trips(s.day, s.turn)
            extra = [{"cat": f.get(f"eg_cat_{i}", ""), "amt": f.get(f"eg_amt_{i}", ""), "note": f.get(f"eg_note_{i}", "")}
                     for i in range(MAX_EXTRA) if f.get(f"eg_amt_{i}")] or [{"cat": "", "amt": "", "note": ""}]
            cad_on = (f.get("cad_on") == "1") if "cash_total" in f else (not has_cadete and sum(trips) > 0)
            return render_template_string(
                CIERRE_HTML, mode="count", users=_users(default_closer), f=f, cad_on=cad_on, has_cadete=has_cadete,
                trips=trips, rates=payload["rates"], hour_in=preset["hour_in"], hour_out=preset["hour_out"],
                tier_names=["Hasta 5 min", "6 a 10 min", "11 a 15 min", "16 min o más"], extra=extra,
                categories=CATEGORIES, cadete=CADETE, max_extra=MAX_EXTRA, **dict(ctx, err=err, egresos=egresos_base))

        if request.method == "GET" or action == "back":
            f = dict(form) if action == "back" else {}
            f.setdefault("closer", default_closer)
            return count_page(f)
        try:
            new_eg = new_expenses(form, CATEGORIES)
        except ValueError as ex:
            return count_page(dict(form), str(ex))
        egresos = egresos + sum(e["amount"] for e in new_eg)
        ctx["egresos"] = egresos
        ctx["new_eg"] = new_eg

        counted, bills = counted_cash(form)
        cash_final = _int(form.get("cash_final"))
        real = {"EFECTIVO": counted, "MP": _int(form.get("r_MP")), "BNA": _int(form.get("r_BNA")),
                "PEDIDOSYA": _int(form.get("r_PEDIDOSYA")), "RAPPI": _int(form.get("r_RAPPI"))}
        rows = compare(int(s.opening_cash or 0), egresos, sales, real)
        reasons = {r["key"]: (form.get(f"why_{r['key']}") or "").strip()[:120] for r in rows if r["level"] != "ok"}
        if cash_final > counted:
            return count_page(dict(form), "Lo que queda en la caja no puede ser más que lo contado.")
        missing = action == "close" and any(r["level"] == "bad" and not reasons.get(r["key"]) for r in rows)
        err = "Escribí el motivo de las diferencias en rojo." if missing else None
        carry = {k: v for k, v in form.items() if k != "action" and not k.startswith("why_")}
        tot = {k: sum(r[k] for r in rows) for k in ("sold", "expected", "real", "diff")}
        if action != "close" or missing:
            return render_template_string(CIERRE_HTML, mode="compare", rows=rows, tot=tot, carry=carry, reasons=reasons,
                                          counted=counted, cash_final=cash_final, retiro=counted - cash_final,
                                          **dict(ctx, err=err))
        # Cerrar: se guarda lo real, con los mismos campos que el cierre de siempre.
        closer = (form.get("closer") or default_closer)[:50]
        retiro = counted - cash_final
        if prueba:
            try:   # solo registra la prueba para auditar; no cambia el turno ni la caja
                import json as _json
                from models.caja import ShiftTrial
                ShiftTrial.__table__.create(bind=db.engine, checkfirst=True)
                db.session.add(ShiftTrial(
                    shift_id=s.id, closer=closer, counted_cash=counted, cash_final=cash_final, withdrawn=retiro,
                    egresos=egresos, bills_json=_json.dumps(bills), rows_json=_json.dumps(rows, ensure_ascii=False),
                    reasons_json=_json.dumps(reasons, ensure_ascii=False)))
                db.session.commit()
            except Exception:  # noqa: BLE001
                db.session.rollback()
            return render_template_string(CIERRE_HTML, mode="done", summary=_summary(s, closer, rows, reasons, egresos,
                                                                                    retiro, cash_final),
                                          summary_q="", **ctx)
        s.sales_cash = retiro
        s.sales_mp, s.sales_bna = real["MP"], real["BNA"]
        s.sales_pya, s.sales_rappi = real["PEDIDOSYA"], real["RAPPI"]
        cash_row = rows[0]
        bad = [r for r in rows if r["level"] == "bad"]
        note = f"Cerró {closer}. " + "; ".join(f"{r['label']} {money(r['diff'])}: {reasons.get(r['key'], '')}"
                                              for r in rows if r["level"] != "ok")
        db.session.add(ShiftClose(shift_id=s.id, withdrawn_cash=retiro, ending_calc=int(calc_ending_calc(cash_final, retiro)),
                                  ending_cash=cash_final, difference=int(cash_row["diff"]), note=note[:200],
                                  close_ok=0 if bad else 1, edit_count=0))
        ShiftAuditStore.save(s.id, closer, counted, bills, rows, reasons, form.get("apps_orders") or "")
        for e in new_eg:   # los egresos cargados en el cierre pasan al turno, como si se cargaran en Caja
            db.session.add(CashExpense(shift_id=s.id, category=e["category"], amount=e["amount"], note=e["note"] or None))
        cad = cadete_pay(form)
        if cad["on"]:
            import json as _json

            s.delivery_data_json = _json.dumps({"rates": cad["rates"], "qtys": cad["qtys"] + [cad["hours"]],
                                                "consume_amount": cad["cons"], "consume_note": cad["cons_note"],
                                                "hour_shift": s.turn, "hour_in": cad["hour_in"], "hour_out": cad["hour_out"]})
            s.hour_shift, s.hour_in, s.hour_out = s.turn, cad["hour_in"] or None, cad["hour_out"] or None
        s.status = "CLOSED"
        s.closed_at = datetime.utcnow()
        db.session.commit()
        try:
            backup_caja_local_y_drive(force=True)
        except Exception:  # noqa: BLE001 - el respaldo no frena el cierre
            pass
        if s.turn == "AFTERNOON" and caja_sync_day_callback:
            try:
                caja_sync_day_callback(s.day)
            except Exception:  # noqa: BLE001
                pass
        summary = _summary(s, closer, rows, reasons, egresos, retiro, cash_final)
        return render_template_string(CIERRE_HTML, mode="done", summary=summary, summary_q=quote(summary), **ctx)
