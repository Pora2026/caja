"""Calculadora de productos (PC): recetas, cuánto se puede hacer y cuánto hace falta."""
from __future__ import annotations

from flask import redirect, render_template_string, request, url_for

from extensions import db
from models.pos import PosProduct
from models.recipes import Recipe
from services.pos_service import can_use_pos
from services.production_service import SUPPLY_UNITS, supply_groups
from services.recipe_service import (
    YIELD_UNITS,
    can_make,
    delete_recipe,
    ensure_tables,
    fmt,
    need_for,
    num,
    recipe_view,
    save_recipe,
    stock_now,
)
from services.roles import can_manage_attendance

RECIPES_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>Calculadora de productos - PORA</title>{{ base_css|safe }}
<style>
  .t{border-collapse:collapse;width:100%;font-size:14px;} .t th,.t td{padding:6px 8px;border-bottom:1px solid #eee;text-align:left;}
  .t .r{text-align:right;white-space:nowrap;}
  .card{border:1px solid #e5e5e5;border-radius:14px;padding:14px;margin:12px 0;background:#fff;}
  .card h3{margin:0 0 8px;}
  .big{font-size:18px;font-weight:800;color:#166534;}
  .lack{color:#b42318;font-weight:700;} .okc{color:#166534;font-weight:700;}
  .ing{display:grid;grid-template-columns:2fr 110px 90px 34px;gap:6px;align-items:center;margin-bottom:6px;}
  .ing select,.ing input{padding:7px;font-size:14px;}
  .tabs a{display:inline-block;padding:8px 14px;border-radius:999px;border:1px solid #ddd;margin-right:6px;text-decoration:none;color:#333;}
  .tabs a.on{background:#5a2ca0;border-color:#5a2ca0;color:#fff;}
</style></head>
<body>
<a href="{{ url_for('pos_stock') }}">&larr; Volver a Producción</a>
<h2>🧮 Calculadora de productos</h2>
{% if msg %}<div class="box" style="border-color:#86efac;background:#f0fdf4;">{{ msg }}</div>{% endif %}
{% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{ err }}</div>{% endif %}
<div class="muted">El stock de cada insumo es el último conteo cargado en <a href="{{ url_for('pos_count') }}">Conteo de stock</a>.</div>

<div class="card"><h3>✅ ¿Cuánto puedo hacer con lo que hay?</h3>
<table class="t"><tr><th>Producto</th><th>Receta</th><th class="r">Alcanza para</th><th>Lo que primero se termina</th></tr>
{% for v, c in views %}<tr><td><a href="{{ url_for('pos_recipes', p=v.product_id) }}#receta">{{ v.name }}</a></td>
  <td class="muted">{{ f(v.yield_qty) }} {{ v.yield_txt }} con {{ v.ings|length }} insumo(s)</td>
  <td class="r">{% if c.ok %}<span class="big">{{ f(c.amount) }} {{ v.yield_txt }}</span>{% else %}<span class="muted">falta contar</span>{% endif %}</td>
  <td>{% if c.ok %}{{ c.by }}{% else %}<span class="muted">{{ c.missing|join(', ') }}</span>{% endif %}</td></tr>{% endfor %}
{% if not views %}<tr><td colspan="4" class="muted">Todavía no hay recetas. Cargá la primera abajo.</td></tr>{% endif %}
</table></div>

<div class="card"><h3>🎯 Quiero hacer…</h3>
<form method="get" style="display:flex;gap:8px;flex-wrap:wrap;align-items:center;">
  <select name="want_p" required><option value="">Elegí el producto</option>{% for v, c in views %}<option value="{{ v.product_id }}" {% if want and want.view.product_id == v.product_id %}selected{% endif %}>{{ v.name }}</option>{% endfor %}</select>
  <input name="want_q" inputmode="decimal" required placeholder="cantidad" value="{{ want.q_txt if want else '' }}" style="width:110px;">
  <span class="muted" id="want_u">{{ want.view.yield_txt if want else '' }}</span>
  <button class="btn">Calcular</button></form>
{% if want %}
<table class="t" style="margin-top:10px;"><tr><th>Insumo</th><th class="r">Necesitás</th><th class="r">Hay</th><th class="r">Falta</th></tr>
{% for n in want.rows %}<tr><td>{{ n.name }}</td><td class="r">{{ f(n.need) }} {{ n.unit }}</td>
  <td class="r">{% if n.counted %}{{ f(n.have) }} {{ n.unit }}{% else %}<span class="muted">sin contar</span>{% endif %}</td>
  <td class="r">{% if n.lack > 0.0005 %}<span class="lack">{{ f(n.lack) }} {{ n.unit }}</span>{% else %}<span class="okc">✔ alcanza</span>{% endif %}</td></tr>{% endfor %}
</table>
{% if want.all_ok %}<div class="okc" style="margin-top:6px;">Con lo que hay, alcanza para hacer {{ want.q_txt }} {{ want.view.yield_txt }}.</div>
{% else %}<div class="lack" style="margin-top:6px;">Falta comprar lo marcado en rojo.</div>{% endif %}
{% endif %}</div>

<div class="card" id="receta"><h3>📖 Recetas</h3>
<form method="get" action="#receta" style="margin-bottom:10px;">Producto <select name="p" onchange="this.form.submit()"><option value="">Elegí el producto</option>
  {% for cat, ps in products %}<optgroup label="{{ cat }}">{% for p in ps %}<option value="{{ p.id }}" {% if edit and edit.id == p.id %}selected{% endif %}>{{ p.name }}{% if p.id in with_recipe %} ✔{% endif %}</option>{% endfor %}</optgroup>{% endfor %}
</select></form>
{% if edit %}
<form method="post" id="rf"><input type="hidden" name="action" value="save"><input type="hidden" name="product_id" value="{{ edit.id }}">
  <div style="margin-bottom:8px;">Con estas cantidades salen <input name="yield_qty" inputmode="decimal" required value="{{ f(cur.yield_qty) if cur else '' }}" style="width:90px;">
    <select name="yield_unit">{% for k, v in yunits.items() %}<option value="{{ k }}" {% if (cur and cur.yield_unit == k) or (not cur and k == default_unit) %}selected{% endif %}>{{ v }}</option>{% endfor %}</select>
    de <b>{{ edit.name }}</b>.</div>
  <div class="muted" style="margin-bottom:6px;">Cada insumo va en la unidad con la que se cuenta (kg, litros, unidades…). Por ejemplo, 250 g de manteca = 0,25 kg.</div>
  <div id="ings">{% for it in (cur.ings if cur else []) + [None] %}
    <div class="ing"><select name="sup"><option value="">Elegí el insumo</option>{% for g in sgroups %}<optgroup label="{{ g.emoji }} {{ g.name }}">{% for s in g["items"] %}<option value="{{ s.id }}" data-u="{{ units.get(s.unit, s.unit) }}" {% if it and it.supply_id == s.id %}selected{% endif %}>{{ s.name }}</option>{% endfor %}</optgroup>{% endfor %}</select>
      <input name="qty" inputmode="decimal" placeholder="cantidad" value="{{ f(it.qty) if it else '' }}"><span class="muted u">{{ it.unit if it else '' }}</span>
      <button type="button" class="btn2 x">✕</button></div>{% endfor %}</div>
  <button type="button" class="btn2" id="add-ing">+ Otro insumo</button>
  <div style="margin-top:8px;"><input name="note" maxlength="200" placeholder="Nota (opcional)" value="{{ cur.note if cur else '' }}" style="width:60%;"></div>
  <button class="btn" style="margin-top:10px;">Guardar receta</button>
  {% if cur %}<button class="btn2" name="action" value="delete" style="margin-top:10px;" onclick="return confirm('¿Borrar la receta?');">Borrar receta</button>{% endif %}
</form>
<div class="muted" style="margin-top:6px;">¿Falta un insumo? Agregalo en <a href="{{ url_for('pos_count') }}">Conteo de stock</a> o desde el celular.</div>
{% endif %}</div>
<script>
(function(){ const box=document.getElementById('ings'); if(!box) return;
  function unit(row){ const o=row.querySelector('select').selectedOptions[0]; row.querySelector('.u').textContent=o&&o.dataset.u||''; }
  box.addEventListener('change', e=>{ const r=e.target.closest('.ing'); if(r) unit(r); });
  box.addEventListener('click', e=>{ if(e.target.classList.contains('x')){ const rows=box.querySelectorAll('.ing'); const r=e.target.closest('.ing');
    if(rows.length>1) r.remove(); else { r.querySelector('select').value=''; r.querySelector('input').value=''; unit(r); } } });
  document.getElementById('add-ing').onclick=()=>{ const r=box.querySelector('.ing').cloneNode(true); r.querySelector('select').value=''; r.querySelector('input').value=''; unit(r); box.appendChild(r); };
})();
</script>
</body></html>
"""


def register_recipe_routes(app, *, login_required, current_user, BASE_CSS):
    @app.route("/ventas/calculadora", methods=["GET", "POST"], endpoint="pos_recipes")
    @login_required
    def pos_recipes():
        me = current_user()
        if not (me is not None and can_use_pos(me) and can_manage_attendance(me)):
            return redirect(url_for("pos_index"))
        ensure_tables()
        msg = err = None
        pid = request.values.get("p") or request.form.get("product_id")
        if request.method == "POST":
            try:
                if request.form.get("action") == "delete":
                    delete_recipe(request.form.get("product_id"))
                    msg = "Receta borrada."
                else:
                    items = list(zip(request.form.getlist("sup"), request.form.getlist("qty")))
                    items = [(s, q) for s, q in items if s]
                    save_recipe(request.form.get("product_id"), request.form.get("yield_qty"), request.form.get("yield_unit"),
                                items, request.form.get("note") or "")
                    msg = "Receta guardada."
            except ValueError as ex:
                db.session.rollback()
                err = str(ex)
        stock = stock_now()
        recipes = Recipe.query.all()
        views = []
        for r in recipes:
            v = recipe_view(r, stock)
            views.append((v, can_make(v)))
        views.sort(key=lambda x: x[0]["name"])
        want = None
        if request.args.get("want_p") and request.args.get("want_q"):
            r = Recipe.query.filter_by(product_id=int(request.args.get("want_p") or 0)).first()
            try:
                q = num(request.args.get("want_q"), "La cantidad")
                if r is None:
                    raise ValueError("Ese producto no tiene receta.")
                v = recipe_view(r, stock)
                rows = need_for(v, q)
                want = {"view": v, "rows": rows, "q_txt": fmt(q),
                        "all_ok": all(n["counted"] and n["lack"] <= 0.0005 for n in rows)}
            except ValueError as ex:
                err = str(ex)
        groups = {}
        for p in PosProduct.query.filter_by(is_active=True, in_stock=True).order_by(PosProduct.code).all():
            groups.setdefault(p.category, []).append(p)
        edit = db.session.get(PosProduct, int(pid)) if (pid and str(pid).isdigit()) else None
        cur = None
        if edit is not None:
            r = Recipe.query.filter_by(product_id=edit.id).first()
            cur = recipe_view(r, stock) if r else None
        return render_template_string(
            RECIPES_HTML, base_css=BASE_CSS, msg=msg, err=err, views=views, want=want, f=fmt,
            products=list(groups.items()), with_recipe={r.product_id for r in recipes}, edit=edit, cur=cur,
            default_unit="KG" if (edit and (edit.stock_unit == "KG" or edit.unit == "KG")) else "UNIT",
            yunits=YIELD_UNITS, sgroups=supply_groups(), units=SUPPLY_UNITS)

