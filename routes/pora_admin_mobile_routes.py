"""PORA Mobile -> Admin: carga desde el celular lo que falta del día en PORÁ.

Sólo para admins. CAJA no guarda nada: lee y escribe en PORÁ por la API v2.
"""
from __future__ import annotations

from datetime import date, timedelta

from flask import abort, redirect, render_template_string, request, url_for

from services.attendance_quick_service import local_today
from services.pora_admin_client import PoraAdminClient, PoraAdminError, parse_amount

DAYS_ES = ("lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo")

# (campo, etiqueta, ayuda)
MANUAL_GROUPS = [
    ("💵 Ganancia real", "lo que se cobró de verdad", [
        ("real_cash_profit", "Ganancia en efectivo", ""),
        ("real_digital_profit", "Ganancia digital", ""),
        ("real_apps_collected", "Apps cobradas", "PedidosYa y Rappi que ya se acreditaron"),
    ]),
    ("🏦 BNA", "sólo depósitos ya vistos en el banco", [
        ("daily_bna_accredited", "Acreditación BNA confirmada", "con fecha de este día; no uses fechas previstas"),
    ]),
    ("🧮 Saldos", "reservas y plata contada", [
        ("reserved_funds_balance", "Fondos reservados (saldo vigente)", ""),
        ("cash_real_balance", "Liquidez real disponible", "la plata contada"),
    ]),
]
MANUAL_KEYS = [f[0] for g in MANUAL_GROUPS for f in g[2]]
# Estos pueden ser negativos (por ejemplo, un día con pérdida). Llevan botón ±.
SIGNED_KEYS = ("real_cash_profit", "real_digital_profit", "real_apps_collected", "cash_real_balance")

CSS = """
<style>
  .wrap{padding-bottom:40px;}
  select{width:100%;padding:14px;border-radius:16px;border:1px solid rgba(255,255,255,.14);background:#101018;color:#fff;font-size:16px;}
  .daynav{display:grid;grid-template-columns:56px 1fr 56px;gap:8px;align-items:center;margin:8px 0 4px;}
  .daynav a{display:block;text-align:center;padding:12px 0;border-radius:14px;border:1px solid rgba(255,255,255,.2);color:#fff;text-decoration:none;font-size:18px;}
  .daynav form{margin:0;} .daynav input{text-align:center;padding:11px;}
  .dname{text-align:center;font-size:13px;color:rgba(255,255,255,.7);margin-bottom:6px;}
  .acc{border:1px solid rgba(255,255,255,.12);border-radius:14px;margin-top:10px;overflow:hidden;background:#181824;}
  .acc summary{list-style:none;display:flex;align-items:center;gap:8px;padding:13px 14px;font-weight:700;font-size:15px;cursor:pointer;}
  .acc summary::-webkit-details-marker{display:none;}
  .acc summary::after{content:'▾';margin-left:auto;color:rgba(255,255,255,.5);}
  .acc[open] summary::after{content:'▴';}
  .acc summary small{font-weight:500;font-size:11px;color:rgba(255,255,255,.55);}
  .acc .in{padding:0 14px 14px;}
  .acc label{margin-top:10px;}
  .hint{font-size:11px;color:rgba(255,255,255,.5);margin-top:4px;}
  .kv{display:flex;justify-content:space-between;gap:10px;padding:8px 0;border-bottom:1px solid rgba(255,255,255,.08);font-size:14px;}
  .kv b{white-space:nowrap;}
  .exp{display:grid;grid-template-columns:1fr auto 40px;gap:8px;align-items:center;padding:8px 0;border-bottom:1px solid rgba(255,255,255,.08);font-size:14px;}
  .exp small{display:block;color:rgba(255,255,255,.55);font-size:11px;}
  .exp button{padding:8px 0;border-radius:10px;border:1px solid rgba(255,90,90,.4);background:transparent;color:#ff9a9a;font-size:14px;}
  .two{display:grid;grid-template-columns:1fr 1fr;gap:8px;}
  .sgn{display:grid;grid-template-columns:56px 1fr;gap:8px;}
  .sbt{border-radius:16px;border:1px solid rgba(255,255,255,.2);background:#2a2a3a;color:#fff;font-size:22px;font-weight:800;}
  .sbt.on{background:#7f1d1d;border-color:#dc2626;}
  .neg-in{color:#ff9a9a;}
  .tag{font-size:11px;padding:2px 8px;border-radius:999px;margin-left:6px;}
  .tag.ok{background:rgba(90,255,140,.18);border:0;} .tag.warn{background:rgba(217,130,43,.25);}
  .btn.go{background:#5a2ca0;border-color:#5a2ca0;margin-top:14px;}
  .sum{border-color:#0ea5e9;}
  .sum h4{margin:14px 0 4px;font-size:12px;letter-spacing:.04em;text-transform:uppercase;color:rgba(255,255,255,.55);}
  .sum .kv.tot{font-weight:800;border-bottom:0;}
  .sum .miss{color:#f0a35e;font-weight:600;}
  .sum .neg{color:#ff9a9a;} .sum .pos{color:#7ee2a0;}
  .nogas{padding:12px 14px;}
  .nogas .chk{display:flex;align-items:center;gap:12px;margin:0;color:#fff;font-size:15px;cursor:pointer;}
  .nogas .chk input{width:26px;height:26px;flex:0 0 26px;accent-color:#16a34a;}
  .nogas .chk small{display:block;font-size:11px;color:rgba(255,255,255,.55);}
  .sum .rs{display:block;font-size:11px;font-weight:400;color:rgba(255,255,255,.55);margin-top:2px;}
</style>
"""

PAGE = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Carga PORÁ</title>
{{ mobile_css|safe }}{{ css|safe }}</head>
<body><div class="wrap"><div class="card">
  <div style="margin-bottom:12px;"><a class="btn2" href="{{ url_for('m_menu') }}#admin">&larr; Volver</a></div>
  <div class="title">💼 Carga PORÁ</div>
  <div class="sub">Lo que falta del día. Se guarda directo en PORÁ.</div>

  <div class="daynav">
    <a href="{{ url_for('m_pora_day', d=prev_day) }}" aria-label="Día anterior">◀</a>
    <form method="get"><input type="date" name="d" value="{{ day }}" onchange="this.form.submit()"></form>
    <a href="{{ url_for('m_pora_day', d=next_day) }}" aria-label="Día siguiente">▶</a>
  </div>
  <div class="dname">{{ day_name }}{% if v %}
    {% if v.status == 'missing' %}<span class="tag warn">sin cargar</span>
    {% elif missing %}<a class="tag warn" href="#resumen" onclick="document.getElementById('resumen').open=true" style="color:#fff;text-decoration:none;">faltan {{ missing }} dato(s)</a>
    {% else %}<span class="tag ok">completo</span>{% endif %}{% endif %}</div>

  {% if not open_kind %}
  {% if msg %}<div class="ok">{{ msg }}</div>{% endif %}
  {% if err %}<div class="err">{{ err }}</div>{% endif %}
  {% endif %}

  {% macro summary(open) %}
  <details class="acc sum" id="resumen" {% if open %}open{% endif %}>
    <summary>📋 Resumen del día <small>{% if missing %}faltan {{ missing }} dato(s){% else %}completo{% endif %}</small></summary>
    <div class="in">
      {% for title, rows in sum_blocks %}
        <h4>{{ title }}</h4>
        {% for r in rows %}<div class="kv {{ 'tot' if r.tot else '' }}"><span>{{ r.k }}{% if r.sub %}<small class="rs">{{ r.sub }}</small>{% endif %}</span>
          <b class="{{ r.cls }}">{{ r.val }}</b></div>{% endfor %}
      {% endfor %}
    </div>
  </details>
  {% endmacro %}

  {% if v and saved %}{{ summary(True) }}{% endif %}

  {% if v %}
  <details class="acc">
    <summary>📥 Lo que mandó CAJA <small>no se edita acá</small></summary>
    <div class="in">
      {% if caja_rows %}
        {% for k, val in caja_rows %}<div class="kv"><span>{{ k }}</span><b>{{ val }}</b></div>{% endfor %}
      {% else %}<div class="muted">CAJA todavía no mandó este día. Se manda al cerrar los dos turnos.</div>{% endif %}
    </div>
  </details>

  <form method="post" autocomplete="off" action="{{ url_for('m_pora_day', d=day) }}#resumen">
    <input type="hidden" name="action" value="save">
    {% for title, sub, fields in groups %}
    <details class="acc" open>
      <summary>{{ title }} <small>{{ sub }}</small></summary>
      <div class="in">
        {% for key, label, hint in fields %}
          <label for="f_{{ key }}">{{ label }}</label>
          {% if key in signed_keys %}<div class="sgn">
          <button type="button" class="sbt" data-for="f_{{ key }}" aria-label="Cambiar signo">±</button>{% endif %}
          <input id="f_{{ key }}" name="{{ key }}" inputmode="decimal" value="{{ manual[key] }}"
                 placeholder="{% if key == 'reserved_funds_balance' %}{{ reserved_prev }}{% else %}Vacío = sin dato{% endif %}">
          {% if key in signed_keys %}</div>{% endif %}
          {% if key == 'reserved_funds_balance' %}<div class="hint">Vacío = sigue el saldo anterior ({{ reserved_prev }}). 0 libera todo.</div>
          {% elif hint %}<div class="hint">{{ hint }}</div>{% endif %}
        {% endfor %}
      </div>
    </details>
    {% endfor %}
    <details class="acc">
      <summary>📝 Nota del día</summary>
      <div class="in"><textarea name="note" maxlength="2000">{{ v.note }}</textarea></div>
    </details>
    {% if check_rows %}
    <div style="margin-top:10px;">{% for k, val in check_rows %}<div class="kv"><span>{{ k }}</span><b>{{ val }}</b></div>{% endfor %}</div>
    {% endif %}
    <button class="btn go" type="submit">Guardar en PORÁ</button>
  </form>

  {% if not exps.variable and not exps.fixed %}
  <form method="post" id="g-none" action="{{ url_for('m_pora_day', d=day) }}#g-none" class="acc nogas">
    <input type="hidden" name="action" value="no_expenses"><input type="hidden" name="kind" value="none">
    <input type="hidden" name="value" value="{{ '0' if v.no_expenses else '1' }}">
    <label class="chk"><input type="checkbox" {% if v.no_expenses %}checked{% endif %} onchange="this.form.submit()">
      <span><b>Sin gastos</b><small>Tildalo si este día no hubo gastos</small></span></label>
    {% if open_kind == 'none' and msg %}<div class="ok">{{ msg }}</div>{% endif %}
    {% if open_kind == 'none' and err %}<div class="err">{{ err }}</div>{% endif %}
  </form>
  {% endif %}

  {% for kind, title in (('variable', '🧾 Gastos variables'), ('fixed', '📌 Gastos fijos')) %}
  <details class="acc" id="g-{{ kind }}" {% if exps[kind] or open_kind == kind %}open{% endif %}>
    <summary>{{ title }} <small>{{ exps[kind]|length }} · {{ totals[kind] }}</small></summary>
    <div class="in">
      {% if open_kind == kind and msg %}<div class="ok">{{ msg }}</div>{% endif %}
      {% if open_kind == kind and err %}<div class="err">{{ err }}</div>{% endif %}
      <form method="post" autocomplete="off" action="{{ url_for('m_pora_day', d=day) }}#g-{{ kind }}">
        <input type="hidden" name="action" value="add_expense"><input type="hidden" name="kind" value="{{ kind }}">
        <label>Categoría</label>
        <select name="category_id" required>
          <option value="" selected disabled>Elegí…</option>
          {% for c in v.categories[kind] %}<option value="{{ c.id }}">{{ c.name }}</option>{% endfor %}
        </select>
        <div class="two">
          <div><label>Monto</label><input name="amount" inputmode="decimal" required placeholder="Ej.: 25.000"></div>
          <div><label>Nota</label><input name="note" maxlength="500" placeholder="Opcional"></div>
        </div>
        <button class="btn" type="submit" style="margin-top:10px;">Agregar gasto</button>
      </form>
      <div class="hint">Las categorías nuevas se crean desde PORÁ en la PC.</div>
      <div style="margin-top:12px;">
      {% for e in exps[kind]|reverse %}
      <div class="exp"><div>{{ e.category }}{% if e.note %}<small>{{ e.note }}</small>{% endif %}</div><b>{{ e.amount_txt }}</b>
        <form method="post" style="margin:0;" action="{{ url_for('m_pora_day', d=day) }}#g-{{ kind }}" onsubmit="return confirm('¿Borrar este gasto?');">
          <input type="hidden" name="action" value="del_expense"><input type="hidden" name="id" value="{{ e.id }}">
          <input type="hidden" name="kind" value="{{ kind }}">
          <button type="submit" aria-label="Borrar">✕</button></form></div>
      {% endfor %}
      {% if not exps[kind] %}<div class="muted">Todavía no hay gastos.</div>{% endif %}
      </div>
    </div>
  </details>
  {% endfor %}
  {% if not saved %}{{ summary(False) }}{% endif %}
  {% endif %}
</div></div>
<script>
/* El teclado numérico del celular no tiene "-": el botón ± cambia el signo. */
document.querySelectorAll('.sbt').forEach(function(b){
  var i=document.getElementById(b.dataset.for);
  function paint(){var n=/^\s*-/.test(i.value); b.classList.toggle('on',n); i.classList.toggle('neg-in',n);}
  b.onclick=function(){var v=i.value.trim(); i.value=v.charAt(0)==='-'?v.slice(1):'-'+v; paint(); i.focus();};
  i.addEventListener('input',paint); paint();
});
</script>
</body></html>
"""


def _money(v) -> str:
    if v is None:
        return "—"
    s = f"{abs(float(v)):,.0f}".replace(",", ".")
    return ("−$ " if float(v) < 0 else "$ ") + s


def _input(v) -> str:
    if v is None:
        return ""
    v = float(v)
    return f"{v:.0f}" if v.is_integer() else f"{v:.2f}".replace(".", ",")


def _skip_sunday(d: date, step: int) -> date:
    d = d + timedelta(days=step)
    if d.weekday() == 6:
        d = d + timedelta(days=step)
    return d


def _parse_day(raw) -> date:
    try:
        d = date.fromisoformat((raw or "")[:10])
    except ValueError:
        d = local_today()
    if d.weekday() == 6:
        d = d - timedelta(days=1)
    return d


def _summary(v: dict):
    """Panorama del día: lo que manda CAJA + lo cargado + gastos + control."""
    fc = v.get("from_caja") or {}
    sh = fc.get("shifts") or {}
    man = v.get("manual") or {}
    missing = 0

    def row(k, val, *, need=True, tot=False, sign=False):
        nonlocal missing
        if val is None:
            if need:
                missing += 1
            return {"k": k, "val": "falta" if need else "—", "cls": "miss" if need else "", "tot": tot}
        cls = ("neg" if val < 0 else "pos") if sign and val else ""
        return {"k": k, "val": _money(val), "cls": cls, "tot": tot}

    def add(*vals):
        got = [float(x) for x in vals if x is not None]
        return sum(got) if got else None

    caja = [
        row("Ingreso mañana", sh.get("MORNING")),
        row("Ingreso tarde", sh.get("AFTERNOON")),
        row("Venta del día", add(sh.get("MORNING"), sh.get("AFTERNOON")), tot=True),
        row("Mercado Pago diario", fc.get("daily_mercadopago")),
        row("Apps pendientes (PY + Rappi)", fc.get("real_apps_pending")),
        row("Ventas BNA", fc.get("daily_bna"), need=False),
        row("Efectivo retirado", fc.get("daily_cash_withdrawn")),
        row("Caja operativa al cierre", fc.get("operating_cash_balance")),
    ]
    real = add(man.get("real_cash_profit"), man.get("real_digital_profit"), man.get("real_apps_collected"))
    cargado = [
        row("Ganancia en efectivo", man.get("real_cash_profit")),
        row("Ganancia digital", man.get("real_digital_profit")),
        row("Apps cobradas", man.get("real_apps_collected"), need=False),
        row("Ganancia real", real, need=False, tot=True),
        row("Acreditación BNA", man.get("daily_bna_accredited"), need=False),
        row("Fondos reservados", man.get("reserved_funds_balance") if man.get("reserved_funds_balance") is not None
            else v.get("reserved_funds_previous"), need=False),
        row("Plata contada", man.get("cash_real_balance")),
    ]
    exps = v.get("expenses") or []
    var = sum(float(e.get("amount") or 0) for e in exps if e.get("kind") == "variable")
    fix = sum(float(e.get("amount") or 0) for e in exps if e.get("kind") == "fixed")
    if exps:
        gastos = [row("Variables", var), row("Fijos", fix), row("Total gastos", var + fix, tot=True)]
    elif v.get("no_expenses"):
        gastos = [{"k": "Gastos del día", "val": "✔ sin gastos", "cls": "pos", "tot": True}]
    else:
        missing += 1
        gastos = [{"k": "Gastos del día", "val": "sin cargar", "cls": "miss", "tot": True}]
    rc = v.get("reconciliation") or {}
    gap = row("Brecha explicada", rc.get("explained_gap"), need=False)
    gap["sub"] = "Apps {} · Caja {} · Reservas {} · BNA {}".format(
        _money(rc.get("apps_effect")), _money(rc.get("operating_cash_change")),
        _money(rc.get("reserve_change")), _money(rc.get("bna_effect")))
    une = rc.get("unexplained")
    if une is None:
        diff = {"k": "Diferencia sin explicar", "val": "sin datos", "cls": "miss", "tot": True,
                "sub": "falta saldo inicial o plata contada"}
    else:
        status = rc.get("unexplained_status") or ""
        cls = {"Aceptable": "pos", "Atencion": "miss", "Critico": "neg"}.get(status, "")
        pct = rc.get("unexplained_pct")
        diff = {"k": "Diferencia sin explicar", "val": _money(une), "cls": cls, "tot": True,
                "sub": status.replace("Atencion", "Atención").replace("Critico", "Crítico")
                + (f" · {pct:.2f}% del saldo esperado".replace(".", ",") if pct is not None else "")}
    # Control del día: todo del mismo día, sobre saldos de plata disponible.
    opening = row("Saldo inicial", v.get("opening_balance"))
    opening["sub"] = "plata contada al cierre del día anterior"
    entradas = (float(fc.get("daily_mercadopago") or 0) + float(fc.get("daily_cash_withdrawn") or 0)
                + float(man.get("real_apps_collected") or 0) + float(man.get("daily_bna_accredited") or 0))
    ent = row("+ Entró hoy", entradas, need=False)
    ent["sub"] = "MP + efectivo + apps cobradas + BNA acreditado"
    prev_res = float(v.get("reserved_funds_previous") or 0)
    res_today = man.get("reserved_funds_balance")
    res_delta = 0.0 if res_today is None else float(res_today) - prev_res
    control = [
        opening,
        ent,
        row("− Gastos de hoy", var + fix, need=False),
        row("− Pasó a reservas hoy" if res_delta >= 0 else "+ Salió de reservas hoy", abs(res_delta), need=False),
        row("= Saldo esperado", rc.get("expected_cash", v.get("expected_cash_balance")), need=False, tot=True),
        row("Plata contada", rc.get("real_balance"), need=False),
        diff,
    ]
    gap["sub"] = "desde el 1° del mes · " + gap["sub"]
    mes = [gap]
    blocks = [("Viene de CAJA", caja), ("Cargado acá", cargado), ("Gastos", gastos),
              ("Control del día", control), ("Acumulado del mes", mes)]
    return blocks, missing


def register_pora_admin_mobile_routes(app, *, mobile_login_required, mobile_current_user, MOBILE_BASE_CSS,
                                      client_factory=None):
    def _client() -> PoraAdminClient:
        if client_factory is not None:
            return client_factory()
        return PoraAdminClient(
            base_url=app.config.get("PORA_SYNC_BASE_URL"),
            token=app.config.get("CAJA_SYNC_TOKEN"),
            timeout_seconds=float(app.config.get("PORA_ADMIN_TIMEOUT_SECONDS", 20)),
        )

    @app.route("/m/pora", methods=["GET", "POST"], endpoint="m_pora_day")
    @mobile_login_required
    def m_pora_day():
        u = mobile_current_user()
        if (u.role or "") != "admin":
            if request.method == "POST":
                abort(403)
            return redirect(url_for("m_menu"))

        d = _parse_day(request.values.get("d"))
        day = d.isoformat()
        client = _client()
        msg = err = None

        if request.method == "POST":
            action = request.form.get("action")
            try:
                if action == "save":
                    fields = {k: parse_amount(request.form.get(k)) for k in MANUAL_KEYS}
                    fields["note"] = request.form.get("note") or ""
                    client.save_day(day, fields)
                    msg = "Guardado en PORÁ."
                elif action == "add_expense":
                    amount = parse_amount(request.form.get("amount"))
                    if amount is None or amount <= 0:
                        raise ValueError("El monto debe ser mayor a 0.")
                    client.add_expense(day, request.form.get("kind") or "", request.form.get("category_id"),
                                       amount, (request.form.get("note") or "").strip())
                    msg = f"Gasto agregado: {_money(amount)}."
                elif action == "no_expenses":
                    value = request.form.get("value") == "1"
                    client.set_no_expenses(day, value)
                    msg = "Marcado: hoy no hubo gastos." if value else "Se quitó la marca 'Sin gastos'."
                elif action == "del_expense":
                    client.delete_expense(day, int(request.form.get("id") or 0))
                    msg = "Gasto borrado."
                else:
                    err = "Acción desconocida."
            except (PoraAdminError, ValueError) as ex:
                err = str(ex)

        v = None
        try:
            v = client.get_day(day)
        except PoraAdminError as ex:
            err = f"{err} · {ex}" if err else str(ex)

        ctx = {"v": v, "caja_rows": [], "check_rows": [], "manual": {}, "reserved_prev": "",
               "saved": bool(msg and not err and request.form.get("action") == "save"),
               "open_kind": (request.form.get("kind")
                             if request.method == "POST" and v
                             and request.form.get("action") in ("add_expense", "del_expense", "no_expenses")
                             and request.form.get("kind") in ("variable", "fixed", "none") else None),
               "sum_blocks": [], "missing": 0,
               "exps": {"variable": [], "fixed": []}, "totals": {"variable": "", "fixed": ""}}
        if v:
            fc = v.get("from_caja") or {}
            sh = fc.get("shifts") or {}
            if any(x is not None for x in (sh.get("MORNING"), sh.get("AFTERNOON"), fc.get("daily_mercadopago"))):
                ctx["caja_rows"] = [
                    ("Ingreso mañana", _money(sh.get("MORNING"))),
                    ("Ingreso tarde", _money(sh.get("AFTERNOON"))),
                    ("Apps pendientes (PY + Rappi)", _money(fc.get("real_apps_pending"))),
                    ("Mercado Pago", _money(fc.get("daily_mercadopago"))),
                    ("Ventas BNA", _money(fc.get("daily_bna"))),
                    ("Efectivo retirado", _money(fc.get("daily_cash_withdrawn"))),
                    ("Caja operativa al cierre", _money(fc.get("operating_cash_balance"))),
                ]
            if v.get("expected_cash_balance") is not None:
                ctx["check_rows"].append(("Saldo esperado", _money(v["expected_cash_balance"])))
            if v.get("cash_difference") is not None:
                ctx["check_rows"].append(("Diferencia (contado − esperado)", _money(v["cash_difference"])))
            ctx["manual"] = {k: _input((v.get("manual") or {}).get(k)) for k in MANUAL_KEYS}
            ctx["reserved_prev"] = _money(v.get("reserved_funds_previous"))
            for e in v.get("expenses") or []:
                if e.get("kind") in ctx["exps"]:
                    ctx["exps"][e["kind"]].append({**e, "amount_txt": _money(e.get("amount"))})
            for k, rows in ctx["exps"].items():
                ctx["totals"][k] = _money(sum(float(r.get("amount") or 0) for r in rows))
            ctx["sum_blocks"], ctx["missing"] = _summary(v)

        return render_template_string(
            PAGE, mobile_css=MOBILE_BASE_CSS, css=CSS, day=day, groups=MANUAL_GROUPS, signed_keys=SIGNED_KEYS,
            day_name=f"{DAYS_ES[d.weekday()].capitalize()} {d.strftime('%d/%m/%Y')}",
            prev_day=_skip_sunday(d, -1).isoformat(), next_day=_skip_sunday(d, 1).isoformat(),
            msg=msg, err=err, **ctx)
