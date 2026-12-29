"""Merma y conteo semanal: carga desde el celular y control desde la PC."""
from __future__ import annotations

from datetime import date, timedelta

from flask import redirect, render_template_string, request, url_for

from extensions import db
from models.production import Supply, SupplyCount, WasteEntry
from services.attendance_quick_service import local_today
from services.pos_service import STOCK_UNITS, can_use_pos
from services.production_service import (
    PLACES,
    REASONS,
    SUPPLY_CATEGORIES,
    SUPPLY_UNITS,
    add_supply,
    add_waste,
    supply_groups,
    ensure_tables,
    save_count,
    unit_txt,
    waste_groups,
    week_start,
)
from services.roles import can_manage_attendance

M_EXTRA_CSS = """
<style>
  select{width:100%;padding:14px;border-radius:16px;border:1px solid rgba(255,255,255,.14);background:#101018;color:#fff;font-size:16px;}
  .chips{display:flex;flex-wrap:wrap;gap:8px;}
  .chips label{margin:0;padding:10px 12px;border:1px solid rgba(255,255,255,.2);border-radius:12px;font-size:14px;color:#fff;cursor:pointer;}
  .chips input{display:none;}
  .chips label:has(input:checked){background:#5a2ca0;border-color:#5a2ca0;}
  .place{display:grid;grid-template-columns:1fr 1fr;gap:8px;}
  .place a{display:block;text-align:center;padding:14px;border-radius:16px;border:1px solid rgba(255,255,255,.2);color:#fff;text-decoration:none;font-weight:700;}
  .place a.on{background:#d9822b;border-color:#d9822b;}
  .kv{display:flex;justify-content:space-between;gap:10px;padding:8px 0;border-bottom:1px solid rgba(255,255,255,.08);font-size:14px;}
  .cnt{display:grid;grid-template-columns:1fr 110px;gap:8px;align-items:center;padding:8px 0;border-bottom:1px solid rgba(255,255,255,.08);}
  .cnt small{display:block;color:rgba(255,255,255,.55);font-size:11px;}
  .picked{padding:10px 12px;border-radius:12px;background:rgba(255,255,255,.06);font-size:13px;color:rgba(255,255,255,.6);}
  .picked.on{background:rgba(217,130,43,.18);color:#fff;font-weight:700;}
  .acc{border:1px solid rgba(255,255,255,.12);border-radius:14px;margin-top:8px;overflow:hidden;background:#181824;}
  .acc summary{list-style:none;display:flex;justify-content:space-between;align-items:center;padding:13px 14px;font-weight:700;font-size:15px;cursor:pointer;}
  .acc summary::-webkit-details-marker{display:none;}
  .acc summary::after{content:'▾';margin-left:8px;color:rgba(255,255,255,.5);}
  .acc[open] summary::after{content:'▴';}
  .acc summary small{margin-left:auto;background:rgba(255,255,255,.1);border-radius:999px;padding:2px 8px;font-size:11px;font-weight:600;}
  .pgrid{display:grid;grid-template-columns:1fr 1fr;gap:8px;padding:0 10px 12px;}
  .pgrid label{margin:0;display:flex;align-items:center;justify-content:center;text-align:center;min-height:52px;padding:8px;
               border-radius:12px;border:1px solid rgba(255,255,255,.16);background:#101018;color:#fff;font-size:13px;cursor:pointer;}
  .pgrid input{display:none;}
  .pgrid label:has(input:checked){background:#d9822b;border-color:#d9822b;font-weight:700;}
</style>
"""

M_WASTE_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Merma</title>
{{ mobile_css|safe }}{{ extra_css|safe }}</head>
<body><div class="wrap"><div class="card">
  <div style="margin-bottom:12px;"><a class="btn2" href="{{ url_for('m_menu') }}#produccion">&larr; Volver</a></div>
  <div class="title">Merma</div>
  <div class="sub">Cargá solo si hubo merma. Si no cargás nada, se toma como cero.</div>
  {% if msg %}<div class="ok">{{ msg }}</div>{% endif %}
  {% if err %}<div class="err">{{ err }}</div>{% endif %}
  <div class="place">
    {% for k, v in places.items() %}<a href="{{ url_for('m_waste', p=k) }}" class="{{ 'on' if k == place else '' }}">{{ '🔥' if k == 'HORNO' else '🧺' }} {{ v }}</a>{% endfor %}
  </div>
  <form method="post" class="grid" autocomplete="off">
    <input type="hidden" name="place" value="{{ place }}">
    <label>Motivo</label>
    <div class="chips">{% for r in reasons %}<label><input type="radio" name="reason" value="{{ r }}" required {% if loop.first %}checked{% endif %}>{{ r }}</label>{% endfor %}</div>
    <label>Producto</label>
    <div class="picked" id="picked">Tocá una categoría y elegí el producto</div>
    {% for g in wgroups %}
      <details class="acc" {% if loop.first %}open{% endif %}>
        <summary><span>{{ g.emoji }} {{ g.name }}</span><small>{{ g.prods|length }}</small></summary>
        <div class="pgrid">{% for p in g.prods %}<label><input type="radio" name="product_id" value="{{ p.id }}" data-u="{{ p.unit }}" data-n="{{ g.name }} · {{ p.short }}" required><span>{{ p.short }}</span></label>{% endfor %}</div>
      </details>
    {% endfor %}
    {% if not wgroups %}<div class="muted">No hay productos propios cargados.</div>{% endif %}
    <label>Cantidad</label>
    <input name="qty" inputmode="decimal" required placeholder="Ej.: 0,5">
    <div class="chips">{% for k, v in units.items() %}<label><input type="radio" name="unit" value="{{ k }}" {% if k == 'UNIT' %}checked{% endif %}>{{ v }}</label>{% endfor %}</div>
    <label>Nota (opcional)</label>
    <input name="note" maxlength="150" placeholder="Ej.: se quemó la bandeja de abajo">
    <button class="btn" type="submit" style="margin-top:12px;">Guardar merma</button>
  </form>
  <h3 style="margin-top:22px;">Merma de hoy</h3>
  {% for r in today_rows %}<div class="kv"><span>{{ r.time }} · {{ r.place }} · {{ r.what }} · {{ r.reason }}</span><b>{{ r.qty }}</b></div>{% endfor %}
  {% if not today_rows %}<div class="muted">Sin merma hoy.</div>{% endif %}
</div></div>
<script>
document.querySelectorAll('input[name=product_id]').forEach(function(i){ i.onchange=function(){
  var r=document.querySelector('input[name=unit][value='+i.dataset.u+']'); if(r) r.checked=true;
  var p=document.getElementById('picked'); p.textContent='✔ '+i.dataset.n; p.classList.add('on'); }; });
</script>
</body></html>
"""

M_COUNT_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Conteo</title>
{{ mobile_css|safe }}{{ extra_css|safe }}</head>
<body><div class="wrap"><div class="card">
  <div style="margin-bottom:12px;"><a class="btn2" href="{{ url_for('m_menu') }}#produccion">&larr; Volver</a></div>
  <div class="title">📦 Conteo de stock</div>
  <div class="sub">Semana del {{ week_txt }}. Contá lo que hay de insumos y descartables.</div>
  {% if msg %}<div class="ok">{{ msg }}</div>{% endif %}
  {% if err %}<div class="err">{{ err }}</div>{% endif %}
  <form method="post" autocomplete="off"><input type="hidden" name="action" value="count">
    {% for g in groups %}
      <details class="acc" {% if open_cat == g.name or (not open_cat and loop.first) %}open{% endif %}>
        <summary><span>{{ g.emoji }} {{ g.name }}</span><small>{{ g.done }}/{{ g.rows|length }}</small></summary>
        <div style="padding:0 12px 10px;">{% for s in g.rows %}
          <div class="cnt"><div><b>{{ s.name }}</b><small>{% if s.done %}✔ contado: {{ s.done }}{% else %}falta contar{% endif %}</small></div>
          <div><input name="s_{{ s.id }}" inputmode="decimal" placeholder="{{ s.unit }}"></div></div>{% endfor %}</div>
      </details>
    {% endfor %}
    {% if not groups %}<div class="muted">No hay nada en la lista. Agregalo abajo.</div>{% endif %}
    <div class="muted" style="margin-top:8px;">Dejá vacío lo que no contaste. Si lo cargás de nuevo, reemplaza el de esta semana.</div>
    <button class="btn" type="submit" style="margin-top:12px;">Guardar conteo</button>
  </form>
  <details class="acc" style="margin-top:18px;" {% if add_open %}open{% endif %}>
    <summary><span>➕ Agregar algo que falta</span></summary>
    <form method="post" class="grid" autocomplete="off" style="padding:0 12px 12px;"><input type="hidden" name="action" value="add">
      <label>Qué es</label><input name="name" maxlength="80" required placeholder="Ej.: Frutillas, Vasos de 300 cc">
      <label>Categoría</label>
      <div class="chips">{% for c, e in cats %}<label><input type="radio" name="category" value="{{ c }}" required {% if c == open_cat %}checked{% endif %}>{{ e }} {{ c }}</label>{% endfor %}</div>
      <label>Se cuenta en</label>
      <div class="chips">{% for k, v in units.items() %}<label><input type="radio" name="unit" value="{{ k }}" required {% if k == 'UNIT' %}checked{% endif %}>{{ v }}</label>{% endfor %}</div>
      <button class="btn" type="submit" style="margin-top:10px;">Agregar a la lista</button>
    </form>
  </details>
</div></div>
</body></html>
"""

WASTE_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>Merma - PORA</title>{{ base_css|safe }}
<style>.t{border-collapse:collapse;font-size:14px;} .t td,.t th{padding:5px 10px;border-bottom:1px solid #eee;text-align:left;}</style></head>
<body>
<a href="{{ url_for('pos_index') }}">&larr; Volver a Ventas</a>
<h2>Merma del {{ day_txt }}</h2>
<form method="get" style="margin-bottom:10px;">Día <input type="date" name="d" value="{{ day }}"> <button class="btn">Ver</button></form>
<div class="muted">La cargan los chicos desde el celular, en PORA Mobile &rarr; Producción &rarr; Merma.</div>
<h3>Total del día</h3>
<table class="t"><tr><th>Lugar</th><th>Producto</th><th>Cantidad</th></tr>
{% for r in totals %}<tr><td>{{ r.place }}</td><td>{{ r.what }}</td><td><b>{{ r.qty }}</b></td></tr>{% endfor %}
{% if not totals %}<tr><td colspan="3" class="muted">Sin merma cargada.</td></tr>{% endif %}</table>
<h3>Detalle</h3>
<table class="t"><tr><th>Hora</th><th>Quién</th><th>Lugar</th><th>Motivo</th><th>Producto</th><th>Cantidad</th><th>Nota</th><th></th></tr>
{% for e in entries %}<tr><td>{{ e.time }}</td><td>{{ e.who }}</td><td>{{ e.place }}</td><td>{{ e.reason }}</td><td>{{ e.what }}</td>
<td>{{ e.qty }}</td><td>{{ e.note }}</td>
<td><form method="post" style="margin:0;" onsubmit="return confirm('¿Borrar esta carga?');"><input type="hidden" name="action" value="delete">
<input type="hidden" name="id" value="{{ e.id }}"><button>Borrar</button></form></td></tr>{% endfor %}</table>
</body></html>
"""

COUNT_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>Conteo de stock - PORA</title>{{ base_css|safe }}
<style>.t{border-collapse:collapse;font-size:14px;} .t td,.t th{padding:5px 10px;border-bottom:1px solid #eee;text-align:left;}</style></head>
<body>
<a href="{{ url_for('pos_index') }}">&larr; Volver a Ventas</a>
<h2>Conteo de stock</h2>
<form method="get" style="margin-bottom:10px;">Semana del <input type="date" name="w" value="{{ week }}"> <button class="btn">Ver</button></form>
<table class="t"><tr><th>Insumo</th><th>Esta semana</th><th>Semana anterior</th><th>Diferencia</th><th>Contó</th></tr>
{% for r in rows %}{% if loop.first or r.cat != rows[loop.index0 - 1].cat %}<tr><td colspan="5" style="background:#f6f3ff;"><b>{{ r.cat }}</b></td></tr>{% endif %}<tr><td>{{ r.name }}</td><td><b>{{ r.now or '—' }}</b></td><td>{{ r.prev or '—' }}</td><td>{{ r.diff }}</td><td>{{ r.who }}</td></tr>{% endfor %}
</table>
<h3>Insumos de la lista</h3>
<div class="muted">Estos son los que ven los chicos en el celular. Destildá para sacar uno sin perder lo contado.</div>
<form method="post">
<input type="hidden" name="action" value="supplies">
<table class="t"><tr><th>Orden</th><th>Nombre</th><th>Categoría</th><th>Unidad</th><th>Activo</th></tr>
{% for s in supplies %}<tr><td><input name="sort_{{ s.id }}" value="{{ s.sort }}" size="3"></td><td><input name="name_{{ s.id }}" value="{{ s.name }}"></td>
<td><select name="cat_{{ s.id }}">{% for c, e in cats %}<option {% if c == (s.category or 'Otros') %}selected{% endif %}>{{ c }}</option>{% endfor %}</select></td>
<td><select name="unit_{{ s.id }}">{% for k, v in units.items() %}<option value="{{ k }}" {% if k == s.unit %}selected{% endif %}>{{ v }}</option>{% endfor %}</select></td>
<td><input type="checkbox" name="act_{{ s.id }}" value="1" {% if s.is_active %}checked{% endif %}></td></tr>{% endfor %}
<tr><td><input name="sort_new" size="3" placeholder="{{ supplies|length }}"></td><td><input name="name_new" placeholder="Nuevo insumo"></td>
<td><select name="cat_new">{% for c, e in cats %}<option>{{ c }}</option>{% endfor %}</select></td>
<td><select name="unit_new">{% for k, v in units.items() %}<option value="{{ k }}">{{ v }}</option>{% endfor %}</select></td><td></td></tr>
</table>
<button class="btn" style="margin-top:8px;">Guardar lista</button>
{% if msg %}<span class="muted"> {{ msg }}</span>{% endif %}
</form>
</body></html>
"""


def _num(v) -> str:
    return f"{v:,.3f}".rstrip("0").rstrip(".").replace(",", "X").replace(".", ",").replace("X", ".")


def register_production_mobile_routes(app, *, mobile_login_required, mobile_current_user, MOBILE_BASE_CSS):
    @app.route("/m/merma", methods=["GET", "POST"], endpoint="m_waste")
    @mobile_login_required
    def m_waste():
        ensure_tables()
        u = mobile_current_user()
        if not can_use_pos(u):
            return redirect(url_for("m_menu"))
        today = local_today()
        place = (request.form.get("place") or request.args.get("p") or "HORNO").upper()
        if place not in PLACES:
            place = "HORNO"
        msg = err = None
        if request.method == "POST":
            try:
                e = add_waste(u, place, request.form.get("reason"), request.form.get("product_id"),
                              request.form.get("qty"), request.form.get("unit"), request.form.get("note"), today)
                msg = f"Guardado: {e.product_name} {unit_txt(e.qty, e.unit)} ({e.reason})."
            except ValueError as ex:
                db.session.rollback()
                err = str(ex)
        rows = WasteEntry.query.filter_by(day=today).order_by(WasteEntry.created_at.desc()).limit(40).all()
        return render_template_string(
            M_WASTE_HTML, mobile_css=MOBILE_BASE_CSS, extra_css=M_EXTRA_CSS, places=PLACES, place=place,
            reasons=REASONS[place], wgroups=waste_groups(), units=STOCK_UNITS, msg=msg, err=err,
            today_rows=[{"time": r.created_at.strftime("%H:%M"), "place": PLACES.get(r.place, r.place),
                         "what": r.product_name, "reason": r.reason, "qty": unit_txt(r.qty, r.unit)} for r in rows])

    @app.route("/m/conteo", methods=["GET", "POST"], endpoint="m_count")
    @mobile_login_required
    def m_count():
        ensure_tables()
        u = mobile_current_user()
        if not can_use_pos(u):
            return redirect(url_for("m_menu"))
        today = local_today()
        week = week_start(today)
        msg = err = None
        open_cat, add_open = None, False
        if request.method == "POST" and request.form.get("action") == "add":
            try:
                s = add_supply(request.form.get("name"), request.form.get("unit"), request.form.get("category"))
                msg = f"Agregado: {s.name} ({s.category}). Ya lo podés contar."
                open_cat = s.category
            except ValueError as ex:
                db.session.rollback()
                err, add_open = str(ex), True
        elif request.method == "POST":
            values = {}
            for k, v in request.form.items():
                if k.startswith("s_") and k[2:].isdigit():
                    values[int(k[2:])] = v
            try:
                n = save_count(u, values, today)
                msg = f"Guardado: {n} cosa(s) contada(s)."
            except ValueError as ex:
                db.session.rollback()
                err = str(ex)
        done = {c.supply_id: unit_txt(c.qty, c.unit) for c in SupplyCount.query.filter_by(week=week).all()}
        groups = []
        for g in supply_groups():
            rows = [{"id": s.id, "name": s.name, "unit": SUPPLY_UNITS.get(s.unit, s.unit), "done": done.get(s.id)}
                    for s in g["items"]]
            groups.append({"name": g["name"], "emoji": g["emoji"], "rows": rows, "done": sum(1 for r in rows if r["done"])})
        return render_template_string(M_COUNT_HTML, mobile_css=MOBILE_BASE_CSS, extra_css=M_EXTRA_CSS, groups=groups,
                                      cats=SUPPLY_CATEGORIES, units=SUPPLY_UNITS, open_cat=open_cat, add_open=add_open,
                                      msg=msg, err=err, week_txt=week.strftime("%d/%m"))


def register_production_routes(app, *, login_required, current_user, BASE_CSS):
    def _ok():
        me = current_user()
        return me is not None and can_use_pos(me) and can_manage_attendance(me)

    @app.route("/ventas/merma", methods=["GET", "POST"], endpoint="pos_waste")
    @login_required
    def pos_waste():
        ensure_tables()
        if not _ok():
            return redirect(url_for("pos_index"))
        if request.method == "POST" and request.form.get("action") == "delete":
            e = db.session.get(WasteEntry, int(request.form.get("id") or 0))
            if e is not None:
                db.session.delete(e)
                db.session.commit()
        try:
            day = date.fromisoformat((request.args.get("d") or "")[:10])
        except ValueError:
            day = local_today()
        entries = WasteEntry.query.filter_by(day=day).order_by(WasteEntry.created_at.asc()).all()
        totals = {}
        for e in entries:
            k = (PLACES.get(e.place, e.place), e.product_name, e.unit)
            totals[k] = totals.get(k, 0) + e.qty
        return render_template_string(
            WASTE_HTML, base_css=BASE_CSS, day=day.isoformat(), day_txt=day.strftime("%d/%m/%Y"),
            entries=[{"id": e.id, "time": e.created_at.strftime("%H:%M"), "who": e.employee,
                      "place": PLACES.get(e.place, e.place), "reason": e.reason, "what": e.product_name,
                      "qty": unit_txt(e.qty, e.unit), "note": e.note or ""} for e in entries],
            totals=[{"place": k[0], "what": k[1], "qty": unit_txt(v, k[2])} for k, v in sorted(totals.items())])

    @app.route("/ventas/conteo", methods=["GET", "POST"], endpoint="pos_count")
    @login_required
    def pos_count():
        ensure_tables()
        if not _ok():
            return redirect(url_for("pos_index"))
        msg = None
        if request.method == "POST" and request.form.get("action") == "supplies":
            for s in Supply.query.all():
                name = (request.form.get(f"name_{s.id}") or "").strip()[:80]
                if name:
                    s.name = name
                unit = request.form.get(f"unit_{s.id}")
                if unit in SUPPLY_UNITS:
                    s.unit = unit
                sort = (request.form.get(f"sort_{s.id}") or "").strip()
                if sort.isdigit():
                    s.sort = int(sort)
                s.is_active = request.form.get(f"act_{s.id}") == "1"
                cat = request.form.get(f"cat_{s.id}")
                if cat in dict(SUPPLY_CATEGORIES):
                    s.category = cat
            new = (request.form.get("name_new") or "").strip()[:80]
            if new and not Supply.query.filter_by(name=new).first():
                sort = (request.form.get("sort_new") or "").strip()
                unit = request.form.get("unit_new")
                cat = request.form.get("cat_new")
                db.session.add(Supply(name=new, unit=unit if unit in SUPPLY_UNITS else "KG",
                                      category=cat if cat in dict(SUPPLY_CATEGORIES) else "Otros",
                                      sort=int(sort) if sort.isdigit() else Supply.query.count()))
            try:
                db.session.commit()
                msg = "Lista guardada."
            except Exception:  # noqa: BLE001
                db.session.rollback()
                msg = "No se pudo guardar: hay dos insumos con el mismo nombre."
        try:
            week = week_start(date.fromisoformat((request.args.get("w") or "")[:10]))
        except ValueError:
            week = week_start(local_today())
        now = {c.supply_id: c for c in SupplyCount.query.filter_by(week=week).all()}
        prev = {c.supply_id: c for c in SupplyCount.query.filter_by(week=week - timedelta(days=7)).all()}
        order = {c: i for i, (c, _) in enumerate(SUPPLY_CATEGORIES)}
        supplies = sorted(Supply.query.all(), key=lambda s: (order.get(s.category or "Otros", 99), s.sort, s.name))
        rows = []
        for s in supplies:
            a, b = now.get(s.id), prev.get(s.id)
            diff = ""
            if a and b:
                d = a.qty - b.qty
                diff = ("+" if d > 0 else "") + _num(d) if d else "0"
            rows.append({"cat": s.category or "Otros", "name": s.name, "now": unit_txt(a.qty, a.unit) if a else "",
                         "prev": unit_txt(b.qty, b.unit) if b else "", "diff": diff,
                         "who": (f"{a.employee} {a.day.strftime('%d/%m')}" if a else "")})
        return render_template_string(COUNT_HTML, base_css=BASE_CSS, week=week.isoformat(), rows=rows,
                                      supplies=supplies, units=SUPPLY_UNITS, cats=SUPPLY_CATEGORIES, msg=msg)
