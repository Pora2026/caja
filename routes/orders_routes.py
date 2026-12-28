"""Pedidos por encargo (PC): alta con seña, entrega con saldo y recordatorios con sonido."""
from __future__ import annotations

import json
from datetime import timedelta

from flask import Response, jsonify, redirect, render_template_string, request, url_for

from extensions import db
from models.orders import PosOrder, PosOrderReminder
from models.pos import PosCategory, PosProduct
from services.attendance_quick_service import local_now, local_today
from services.orders_service import (
    DEPOSIT_PCT,
    STATUS,
    add_reminder,
    cancel_order,
    create_order,
    deliver_order,
    describe,
    ship_txt,
    due_reminders,
    ensure_tables,
    order_items,
    parse_dt,
    pay_labels,
    preset_reminders,
    snooze,
)
from services.pos_service import can_use_pos, members_of

# Ventana de recordatorio: se incluye en Ventas y en Pedidos. Consulta cada 30 s y suena hasta que alguien lo atiende.
REMINDER_JS = """
<div id="rem-modal" style="position:fixed;inset:0;background:rgba(0,0,0,.6);display:none;align-items:center;justify-content:center;z-index:3000;">
 <div style="background:#fff;color:#111;border-radius:18px;padding:18px;width:min(440px,92vw);box-shadow:0 12px 50px rgba(0,0,0,.4);border-top:8px solid #db2777;">
  <div style="font-size:13px;font-weight:700;color:#db2777;">🔔 RECORDATORIO DE PEDIDO</div>
  <div id="rem-body" style="margin:8px 0 12px;font-size:15px;line-height:1.45;"></div>
  <div style="display:flex;gap:8px;flex-wrap:wrap;justify-content:flex-end;">
   <button type="button" id="rem-15" style="padding:10px 12px;border-radius:10px;border:1px solid #bbb;background:#fff;cursor:pointer;">En 15 min</button>
   <button type="button" id="rem-60" style="padding:10px 12px;border-radius:10px;border:1px solid #bbb;background:#fff;cursor:pointer;">En 1 hora</button>
   <a id="rem-open" href="__ORDERS__" style="padding:10px 12px;border-radius:10px;border:1px solid #5a2ca0;color:#5a2ca0;text-decoration:none;">Ver pedido</a>
   <button type="button" id="rem-ok" style="padding:10px 16px;border-radius:10px;border:0;background:#db2777;color:#fff;font-weight:700;cursor:pointer;">Listo</button>
  </div></div></div>
<script>
(function(){
  const API='__API__'; let queue=[], cur=null, ac=null, ring=null;
  document.addEventListener('click', ()=>{ try{ ac = ac || new (window.AudioContext||window.webkitAudioContext)(); if(ac.state==='suspended') ac.resume(); }catch(e){} }, true);
  function beep(){ try{ ac = ac || new (window.AudioContext||window.webkitAudioContext)();
    [0,0.35,0.7].forEach(t=>{ const o=ac.createOscillator(), g=ac.createGain(); o.type='square'; o.frequency.value=t===0.35?1100:880;
      g.gain.setValueAtTime(0.18, ac.currentTime+t); g.gain.exponentialRampToValueAtTime(0.001, ac.currentTime+t+0.3);
      o.connect(g); g.connect(ac.destination); o.start(ac.currentTime+t); o.stop(ac.currentTime+t+0.3); }); }catch(e){} }
  const esc=s=>String(s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
  const money=v=>'$ '+Math.round(v).toLocaleString('es-AR');
  function show(){ if(cur||!queue.length) return; cur=queue.shift(); const m=document.getElementById('rem-modal');
    document.getElementById('rem-body').innerHTML=`<b style="font-size:18px;">Pedido #${cur.order} · ${esc(cur.customer)}</b><br>`+
      `📅 Entrega: <b>${esc(cur.when)}</b><br>📦 ${esc(cur.what)}<br>`+(cur.phone?`📞 ${esc(cur.phone)}<br>`:'')+`${cur.ship.startsWith('Env')?'🛵':'🏪'} ${esc(cur.ship)}<br>`+
      (cur.balance?`💰 Falta cobrar: <b>${money(cur.balance)}</b><br>`:'✔ Pagado<br>')+(cur.notes?`📝 ${esc(cur.notes)}`:'');
    document.getElementById('rem-open').href='__ORDERS__#p'+cur.order;
    m.style.display='flex'; beep(); ring=setInterval(beep, 15000);
    try{ if(window.Notification && Notification.permission==='granted') new Notification('Pedido #'+cur.order+': '+cur.customer, {body:'Entrega '+cur.when}); }catch(e){} }
  async function act(a){ const r=cur; cur=null; clearInterval(ring); document.getElementById('rem-modal').style.display='none';
    try{ await fetch(API+'/'+r.id,{method:'POST',headers:{'Content-Type':'application/json'},credentials:'same-origin',body:JSON.stringify({action:a})}); }catch(e){}
    show(); }
  document.getElementById('rem-ok').onclick=()=>act('done');
  document.getElementById('rem-15').onclick=()=>act('15');
  document.getElementById('rem-60').onclick=()=>act('60');
  async function poll(){ try{ const j=await (await fetch(API,{credentials:'same-origin'})).json();
      (j.items||[]).forEach(x=>{ if(!(cur&&cur.id===x.id) && !queue.some(q=>q.id===x.id)) queue.push(x); }); show(); }catch(e){} }
  try{ if(window.Notification && Notification.permission==='default') document.addEventListener('click', ()=>Notification.requestPermission(), {once:true}); }catch(e){}
  poll(); setInterval(poll, 30000);
})();
</script>
"""


def reminder_script() -> str:
    return REMINDER_JS.replace("__API__", url_for("pos_api_reminders")).replace("__ORDERS__", url_for("pos_orders"))


ORDERS_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>Pedidos por encargo - PORA</title>{{ base_css|safe }}
<style>
  .nb{border:2px solid #db2777;border-radius:16px;padding:14px;background:#fff;margin:10px 0 18px;}
  .nb h3{margin:0 0 10px;color:#db2777;}
  .g2{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:10px;}
  .nb label{display:block;font-size:13px;font-weight:700;margin-bottom:3px;}
  .nb input,.nb select,.nb textarea{width:100%;box-sizing:border-box;padding:8px;font-size:15px;border:1px solid #ccc;border-radius:8px;}
  .ln{display:grid;grid-template-columns:1fr 90px 60px 110px 34px;gap:6px;align-items:center;margin-bottom:6px;}
  .ln .tot{text-align:right;font-weight:700;}
  .seg{display:flex;gap:6px;} .seg label{flex:1;border:2px solid #ddd;border-radius:10px;padding:8px;text-align:center;cursor:pointer;font-size:14px;}
  .seg input{display:none;} .seg label:has(input:checked){border-color:#db2777;background:#fdf2f8;color:#9d174d;}
  .chips label{display:inline-flex;gap:6px;align-items:center;font-weight:400;margin-right:12px;} .chips input{width:auto;}
  .sum{font-size:18px;font-weight:800;margin-top:8px;} .sum span{color:#db2777;}
  .day{margin:16px 0 6px;font-weight:800;color:#5a2ca0;}
  .oc{border:1px solid #e5e5e5;border-left:6px solid #db2777;border-radius:12px;padding:10px 12px;margin-bottom:8px;background:#fff;}
  .oc.late{border-left-color:#b42318;background:#fff5f5;}
  .oc .top{display:flex;justify-content:space-between;gap:10px;flex-wrap:wrap;}
  .oc .who{font-size:16px;font-weight:800;} .oc .muted{font-size:13px;}
  .tag{display:inline-block;padding:2px 8px;border-radius:999px;font-size:12px;font-weight:700;}
  .tag.sena{background:#fef3c7;color:#92400e;} .tag.total{background:#dcfce7;color:#166534;}
  .acts{display:flex;gap:8px;flex-wrap:wrap;margin-top:8px;align-items:center;}
  .acts form{display:flex;gap:6px;align-items:center;margin:0;}
  .rem{font-size:12px;margin-top:4px;} .rem s{color:#999;}
  .ship-on{visibility:hidden;} #nf.envio .ship-on{visibility:visible;}
  .hist td,.hist th{padding:4px 8px;border-bottom:1px solid #eee;font-size:13px;text-align:left;}
</style></head>
<body>
<a href="{{ url_for('pos_index') }}">&larr; Volver a Ventas</a>
<h2>📦 Pedidos por encargo</h2>
{% if msg %}<div class="box" style="border-color:#86efac;background:#f0fdf4;">{{ msg }}</div>{% endif %}
{% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{ err }}</div>{% endif %}

<form method="post" class="nb" id="nf" autocomplete="off"><input type="hidden" name="action" value="new">
  <h3>➕ Nuevo pedido</h3>
  <div class="g2">
    <div><label>Cliente</label><input name="customer" required maxlength="80" value="{{ f.customer or '' }}"></div>
    <div><label>Teléfono</label><input name="phone" maxlength="30" inputmode="tel" value="{{ f.phone or '' }}"></div>
    <div><label>Entrega (día y hora)</label><input type="datetime-local" name="deliver_at" required value="{{ f.deliver_at or '' }}"></div>
  </div>
  <div class="g2" style="margin-top:12px;">
    <div><label>Entrega</label><div class="seg">
      <label><input type="radio" name="shipping" value="RETIRA" checked> 🏪 Retira en el local</label>
      <label><input type="radio" name="shipping" value="ENVIO"> 🛵 Envío (cadetería)</label></div></div>
    <div class="ship-on"><label>Tipo de envío</label><select name="delivery_id" id="dlv">{% for d in deliveries %}<option value="{{ d.id }}">{{ d.name }} · {{ money(d.price) }}</option>{% endfor %}</select></div>
    <div class="ship-on"><label>Dirección</label><input name="address" id="addr" maxlength="150" placeholder="calle, número, barrio" value="{{ f.address or '' }}"></div>
  </div>
  <label style="margin-top:12px;">Productos</label>
  <div id="lines"></div>
  <button type="button" class="btn2" id="add-ln">+ Agregar producto</button>
  <div class="g2" style="margin-top:12px;">
    <div><label>Pago</label><div class="seg">
      <label><input type="radio" name="pay_mode" value="SENA" checked> Seña {{ pct }} %</label>
      <label><input type="radio" name="pay_mode" value="TOTAL"> Totalidad</label></div></div>
    <div><label>Cobrado ahora ($)</label><input name="paid" id="paid" inputmode="numeric" placeholder="se calcula solo"></div>
    <div><label>Cómo pagó</label><select name="payment">{% for k, v in pays.items() %}<option value="{{ k }}">{{ v }}</option>{% endfor %}</select></div>
  </div>
  <div class="g2" style="margin-top:12px;">
    <div><label>Recordatorios</label><div class="chips">
      <label><input type="checkbox" name="pre" value="day_before" checked> El día antes, 9:00</label>
      <label><input type="checkbox" name="pre" value="same_day"> El mismo día, 8:00</label>
      <label><input type="checkbox" name="pre" value="two_hours"> 2 horas antes</label></div>
      <div id="rems"></div><button type="button" class="btn2" id="add-rem" style="margin-top:4px;">+ Otro recordatorio</button></div>
    <div><label>Notas</label><textarea name="notes" rows="3" maxlength="300" placeholder="ej. sin TACC, con dedicatoria...">{{ f.notes or '' }}</textarea></div>
  </div>
  <input type="hidden" name="items" id="items-json">
  <div class="sum">Total: <span id="sum-total">$ 0</span> · Cobrás ahora: <span id="sum-paid">$ 0</span> · Saldo: <span id="sum-bal">$ 0</span></div>
  <div style="margin-top:6px;"><label style="display:inline;font-size:13px;">Total a mano (opcional): </label>
    <input name="total" id="total-in" inputmode="numeric" style="width:130px;" placeholder="usa el de la lista"></div>
  <button class="btn" style="margin-top:12px;font-size:16px;padding:12px 18px;">Guardar pedido</button>
</form>

<h3>Pendientes ({{ pending|length }})</h3>
{% for day, rows in groups %}
  <div class="day">{{ day }}</div>
  {% for o in rows %}
  <div class="oc{% if o.late %} late{% endif %}" id="p{{ o.id }}">
    <div class="top"><div><span class="who">#{{ o.id }} · {{ o.customer }}</span>
      {% if o.phone %} · <a href="https://wa.me/{{ o.wa }}" target="_blank">📞 {{ o.phone }}</a>{% endif %}</div>
      <div><b>{{ o.when }}</b>{% if o.late %} <span class="tag" style="background:#fee2e2;color:#b42318;">atrasado</span>{% endif %}</div></div>
    <div>📦 {{ o.what }}</div>
    <div>{{ '🛵' if o.envio else '🏪' }} {{ o.ship }}</div>
    <div class="muted">Total {{ money(o.total) }} · Cobrado {{ money(o.paid) }}
      <span class="tag {{ 'total' if o.paid >= o.total else 'sena' }}">{{ 'Pagado' if o.paid >= o.total else 'Seña · falta ' ~ money(o.total - o.paid) }}</span>
      {% if o.notes %} · 📝 {{ o.notes }}{% endif %}</div>
    <div class="rem">🔔 {% for r in o.rems %}{% if r.done %}<s>{{ r.txt }}</s>{% else %}{{ r.txt }}{% endif %}{% if not loop.last %} · {% endif %}{% endfor %}{% if not o.rems %}sin recordatorios{% endif %}</div>
    <div class="acts">
      <form method="post"><input type="hidden" name="action" value="deliver"><input type="hidden" name="id" value="{{ o.id }}">
        {% if o.paid < o.total %}<select name="payment">{% for k, v in pays.items() %}<option value="{{ k }}">{{ v }}</option>{% endfor %}</select>{% endif %}
        <button class="btn" onclick="return confirm('¿Entregar el pedido #{{ o.id }}?{% if o.paid < o.total %} Se cobra el saldo de {{ money(o.total - o.paid) }}.{% endif %}');">✔ Entregar{% if o.paid < o.total %} y cobrar {{ money(o.total - o.paid) }}{% endif %}</button></form>
      <form method="post"><input type="hidden" name="action" value="remind"><input type="hidden" name="id" value="{{ o.id }}">
        <input type="datetime-local" name="when" required><button class="btn2">+ 🔔</button></form>
      <form method="post" onsubmit="return confirm('¿Cancelar el pedido #{{ o.id }}?');"><input type="hidden" name="action" value="cancel"><input type="hidden" name="id" value="{{ o.id }}">
        {% if o.paid %}<label style="font-size:12px;"><input type="checkbox" name="refund" value="1"> se devolvió lo cobrado</label>{% endif %}
        <button class="btn2">Cancelar</button></form>
    </div>
  </div>
  {% endfor %}
{% endfor %}
{% if not pending %}<div class="muted">No hay pedidos pendientes.</div>{% endif %}

{% if closed %}<h3>Últimos cerrados</h3>
<table class="hist"><tr><th>#</th><th>Cliente</th><th>Entrega</th><th>Productos</th><th>Envío</th><th>Total</th><th>Estado</th></tr>
{% for o in closed %}<tr><td>{{ o.id }}</td><td>{{ o.customer }}</td><td>{{ o.when }}</td><td>{{ o.what }}</td><td>{{ o.ship }}</td><td>{{ money(o.total) }}</td><td>{{ o.status }}</td></tr>{% endfor %}</table>{% endif %}

<script>
const PRODS = {{ prods_json|safe }}; const PCT = {{ pct }};
const money = v => '$ ' + Math.round(v||0).toLocaleString('es-AR');
const num = s => parseFloat(String(s||'').replace(',', '.')) || 0;
const opts = '<option value="">Elegí el producto</option>' + PRODS.map(g=>`<optgroup label="${g.cat}">`+g.items.map(p=>`<option value="${p.id}">${p.name} · ${p.unit==='KG'?money(p.price)+' el kg':money(p.price)}</option>`).join('')+'</optgroup>').join('');
const byId = {}; PRODS.forEach(g=>g.items.forEach(p=>byId[p.id]=p));
const DLV = {{ dlv_json|safe }};
function addLine(){ const d=document.createElement('div'); d.className='ln';
  d.innerHTML=`<select class="pp">${opts}</select><input class="qq" inputmode="decimal" value="1"><span class="uu muted">u.</span><span class="tot">$ 0</span><button type="button" class="btn2 xx">✕</button>`;
  document.getElementById('lines').appendChild(d); calc(); }
function calc(){ let t=0; const items=[];
  document.querySelectorAll('#lines .ln').forEach(d=>{ const p=byId[d.querySelector('.pp').value], q=num(d.querySelector('.qq').value);
    d.querySelector('.uu').textContent = p && p.unit==='KG' ? 'kg' : 'u.';
    const a = p ? Math.round(p.price*q) : 0; d.querySelector('.tot').textContent=money(a); t+=a;
    if(p && q>0) items.push({product_id:p.id, qty:q}); });
  const envio = document.querySelector('[name=shipping]:checked').value==='ENVIO';
  document.getElementById('nf').classList.toggle('envio', envio); document.getElementById('addr').required = envio;
  if(envio && items.length) t += DLV[document.getElementById('dlv').value] || 0;
  document.getElementById('items-json').value=JSON.stringify(items);
  const manual=parseInt(String(document.getElementById('total-in').value).replace(/\\D/g,''),10); if(manual>0) t=manual;
  const mode=document.querySelector('[name=pay_mode]:checked').value;
  const pi=parseInt(String(document.getElementById('paid').value).replace(/\\D/g,''),10);
  const paid = mode==='TOTAL' ? t : (pi>=0 && document.getElementById('paid').value!=='' ? pi : Math.round(t*PCT/100));
  document.getElementById('paid').placeholder = mode==='TOTAL' ? 'el total' : money(Math.round(t*PCT/100));
  document.getElementById('paid').disabled = mode==='TOTAL';
  document.getElementById('sum-total').textContent=money(t); document.getElementById('sum-paid').textContent=money(paid);
  document.getElementById('sum-bal').textContent=money(Math.max(0,t-paid)); }
document.getElementById('add-ln').onclick=addLine;
document.getElementById('add-rem').onclick=()=>{ const i=document.createElement('input'); i.type='datetime-local'; i.name='rem'; i.style.marginTop='4px'; document.getElementById('rems').appendChild(i); };
document.getElementById('lines').addEventListener('click', e=>{ if(e.target.classList.contains('xx')){ e.target.closest('.ln').remove(); calc(); } });
document.getElementById('nf').addEventListener('input', calc); document.getElementById('nf').addEventListener('change', calc);
document.getElementById('nf').addEventListener('submit', e=>{ calc(); if(document.getElementById('items-json').value==='[]'){ e.preventDefault(); alert('Agregá al menos un producto.'); } });
addLine();
</script>
{{ reminder_js|safe }}
</body></html>
"""


def register_orders_routes(app, *, login_required, current_user, BASE_CSS):
    def _me():
        return current_user() if current_user else None

    def _allowed():
        return can_use_pos(_me())

    def money(v):
        return "$ " + f"{int(round(v or 0)):,}".replace(",", ".")

    def _prods():
        cat_order = {}
        for i, c in enumerate(PosCategory.query.filter_by(is_active=True).order_by(PosCategory.sort, PosCategory.id).all()):
            for m in members_of(c):
                cat_order.setdefault(m, (i, c.name))
        groups = {}
        for p in PosProduct.query.filter_by(is_active=True).order_by(PosProduct.code).all():
            if p.category == "Delivery":
                continue
            key = cat_order.get(p.category, (999, p.category))
            groups.setdefault(key, []).append({"id": p.id, "name": p.name, "price": p.price, "unit": p.unit})
        return [{"cat": k[1], "items": v} for k, v in sorted(groups.items())]

    def _wa(phone):
        d = "".join(ch for ch in (phone or "") if ch.isdigit())
        if d.startswith("0"):
            d = d[1:]
        return d if d.startswith("54") else "549" + d  # WhatsApp pide el 549 adelante

    def _row(o, items, rems, now):
        return {"id": o.id, "customer": o.customer, "phone": o.phone, "total": o.total, "paid": o.paid,
                "notes": o.notes, "when": o.deliver_at.strftime("%d/%m %H:%M"), "late": o.deliver_at < now,
                "wa": _wa(o.phone), "what": describe(o, items),
                "status": STATUS.get(o.status, o.status), "ship": ship_txt(o, items), "envio": o.shipping == "ENVIO",
                "rems": [{"txt": r.remind_at.strftime("%d/%m %H:%M"), "done": r.done} for r in rems]}

    @app.route("/ventas/pedidos", methods=["GET", "POST"], endpoint="pos_orders")
    @login_required
    def pos_orders():
        ensure_tables()
        me = _me()
        if not _allowed():
            return redirect(url_for("home"))
        msg = err = None
        f = {}
        now = local_now()
        if request.method == "POST":
            action = request.form.get("action") or ""
            try:
                if action == "new":
                    f = request.form
                    items = json.loads(request.form.get("items") or "[]")
                    deliver_at = parse_dt(request.form.get("deliver_at"), "la fecha de entrega")
                    rems = [x for x in preset_reminders(deliver_at, request.form.getlist("pre")) if x > now]  # los que ya pasaron, no
                    rems += [parse_dt(x, "la hora del recordatorio") for x in request.form.getlist("rem") if x.strip()]
                    o = create_order(request.form, items, rems, me.username, local_today())
                    msg = f"Pedido #{o.id} guardado. Cobrado ahora: {money(o.paid)}."
                    f = {}
                else:
                    o = db.session.get(PosOrder, int(request.form.get("id") or 0))
                    if o is None:
                        raise ValueError("Ese pedido no existe.")
                    if action == "deliver":
                        bal = deliver_order(o, request.form.get("payment") or "", me.username, local_today(), now)
                        msg = f"Pedido #{o.id} entregado." + (f" Saldo cobrado: {money(bal)}." if bal else "")
                    elif action == "cancel":
                        cancel_order(o, me.username, bool(request.form.get("refund")), now)
                        msg = f"Pedido #{o.id} cancelado."
                    elif action == "remind":
                        add_reminder(o, parse_dt(request.form.get("when"), "la hora del recordatorio"))
                        msg = f"Recordatorio agregado al pedido #{o.id}."
            except (ValueError, TypeError, json.JSONDecodeError) as ex:
                db.session.rollback()
                err = str(ex)
        dlv = PosProduct.query.filter_by(category="Delivery", is_active=True).order_by(PosProduct.code).all()
        pending = PosOrder.query.filter_by(status="PENDIENTE").order_by(PosOrder.deliver_at.asc()).all()
        closed = (PosOrder.query.filter(PosOrder.status != "PENDIENTE")
                  .order_by(PosOrder.id.desc()).limit(10).all())
        ids = [o.id for o in pending + closed]
        items = order_items(ids)
        rems = {}
        for r in PosOrderReminder.query.filter(PosOrderReminder.order_id.in_(ids or [0])).order_by(PosOrderReminder.remind_at).all():
            rems.setdefault(r.order_id, []).append(r)
        days = ["lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo"]
        groups = []
        for o in pending:
            label = f"{days[o.deliver_at.weekday()].capitalize()} {o.deliver_at.strftime('%d/%m')}"
            if o.deliver_at.date() == now.date():
                label = "Hoy · " + label
            elif o.deliver_at.date() == (now + timedelta(days=1)).date():
                label = "Mañana · " + label
            if not groups or groups[-1][0] != label:
                groups.append((label, []))
            groups[-1][1].append(_row(o, items.get(o.id, []), rems.get(o.id, []), now))
        return render_template_string(
            ORDERS_HTML, base_css=BASE_CSS, msg=msg, err=err, f=f, pct=DEPOSIT_PCT, pays=pay_labels(),
            prods_json=json.dumps(_prods(), ensure_ascii=False), deliveries=dlv,
            dlv_json=json.dumps({str(d.id): d.price for d in dlv}), groups=groups, pending=pending,
            closed=[_row(o, items.get(o.id, []), [], now) for o in closed], money=money,
            reminder_js=reminder_script())

    @app.route("/ventas/api/recordatorios", endpoint="pos_api_reminders")
    @login_required
    def pos_api_reminders():
        if not _allowed():
            return jsonify({"items": []}), 403
        rows = due_reminders(local_now())
        fresh = [x for x in rows if not x["pushed"]]
        if fresh:
            try:
                from services.push_service import push_to_users
                from services.roles import manager_ids

                for x in fresh:
                    push_to_users(manager_ids(), f"🔔 Pedido #{x['order']}: {x['customer']}",
                                  f"Entrega {x['when']} · {x['what']}"[:180], url_for("pos_orders"))
            except Exception:  # noqa: BLE001 - el aviso del celular es extra; el de la PC sigue
                pass
            for x in fresh:
                x["r"].pushed = True
            db.session.commit()
        return jsonify({"items": [{k: v for k, v in x.items() if k not in ("r", "pushed")} for x in rows]})

    @app.route("/ventas/api/recordatorios/<int:rid>", methods=["POST"], endpoint="pos_api_reminder_act")
    @login_required
    def pos_api_reminder_act(rid):
        if not _allowed():
            return Response(status=403)
        r = db.session.get(PosOrderReminder, rid)
        if r is None:
            return jsonify({"ok": False}), 404
        a = str((request.get_json(silent=True) or {}).get("action") or "")
        if a == "done":
            r.done = True
            db.session.commit()
        elif a.isdigit():
            snooze(r, int(a), local_now())
        return jsonify({"ok": True})

