"""Cierre de caja desde Ventas: contar (sin ver lo esperado), comparar y cerrar con lo real."""
from __future__ import annotations

from datetime import datetime
from urllib.parse import quote

from flask import redirect, render_template_string, request, url_for

from extensions import db
from services.cierre_service import (
    BILLS,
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
    <div><label>Egresos del turno</label><div class="big">{{ money(egresos) }}</div>
      <div class="muted">{{ expenses|length }} cargado(s). <a href="{{ url_for('shift', id=s.id, d=s.day.isoformat()) }}">Agregar en Caja</a></div></div>
  </div></div>

  <div class="card"><h3>💵 Contá el efectivo</h3>
    <div class="muted" style="margin-bottom:8px;">Contá todo lo que hay en la caja, antes de retirar. Poné cuántos billetes hay de cada uno.</div>
    <table class="bills">{% for b in bills %}<tr><td><b>{{ money(b) }}</b></td><td>× <input name="b_{{ b }}" inputmode="numeric" data-b="{{ b }}" value="{{ f.get('b_' ~ b, '') }}"></td><td class="r" id="sb_{{ b }}"></td></tr>{% endfor %}
      <tr><td><b>Monedas ($)</b></td><td><input name="coins" inputmode="numeric" id="coins" value="{{ f.get('coins', '') }}"></td><td></td></tr>
      <tr><td colspan="2"><b>Total contado</b></td><td class="r big" id="counted">$ 0</td></tr></table>
  </div>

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
function calc(){ let t=0; document.querySelectorAll('[data-b]').forEach(i=>{ const v=n(i.value)*(+i.dataset.b); t+=v; document.getElementById('sb_'+i.dataset.b).textContent=v?money(v):''; });
  t+=n(document.getElementById('coins').value); document.getElementById('counted').textContent=money(t);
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
<p>{% for c in closed %}<a class="btn2" href="{{ url_for('shift_cierre', id=c.id, prueba=1) }}">Probar con el turno {{ c.name }}</a> {% endfor %}</p>{% endif %}
</body></html>
"""


def register_cierre_routes(app, *, login_required, current_user, Shift, ShiftClose, CashExpense, TURN_NAMES,
                           BASE_CSS, backup_caja_local_y_drive, calc_ending_calc, caja_sync_day_callback=None):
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
        if request.method == "GET" or action == "back":
            f = dict(form) if action == "back" else {}
            f.setdefault("closer", default_closer)
            return render_template_string(CIERRE_HTML, mode="count", users=_users(default_closer), f=f, **ctx)

        counted, bills = counted_cash(form)
        cash_final = _int(form.get("cash_final"))
        real = {"EFECTIVO": counted, "MP": _int(form.get("r_MP")), "BNA": _int(form.get("r_BNA")),
                "PEDIDOSYA": _int(form.get("r_PEDIDOSYA")), "RAPPI": _int(form.get("r_RAPPI"))}
        rows = compare(int(s.opening_cash or 0), egresos, sales, real)
        reasons = {r["key"]: (form.get(f"why_{r['key']}") or "").strip()[:120] for r in rows if r["level"] != "ok"}
        if cash_final > counted:
            return render_template_string(CIERRE_HTML, mode="count", users=_users(default_closer), f=dict(form),
                                          **dict(ctx, err="Lo que queda en la caja no puede ser más que lo contado."))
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
