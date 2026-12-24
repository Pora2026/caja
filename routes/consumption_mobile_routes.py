"""Consumos desde el celular: el colaborador los carga y un supervisor los aprueba.

Al aprobar, el consumo pasa al día de asistencia (AttendanceConsumption) y se
descuenta en la quincena como los cargados en el Detalle.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from flask import abort

from models.attendance import ConsumptionRequest
from services.attendance_quick_service import fortnight_for, local_today
from services.push_service import push_to_users
from services.roles import can_manage_attendance, manager_ids

ITEMS = ("Desayuno", "Almuerzo", "Merienda", "Cena", "Bebida", "Chipá", "Otro")

M_CONS_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Mis consumos</title>
{{ mobile_css|safe }}
<style>
  .kv{display:flex;justify-content:space-between;gap:10px;padding:8px 0;border-bottom:1px solid rgba(255,255,255,.08);font-size:14px;}
  .st-PENDING{color:#ffd27a;} .st-APPROVED{color:#7be3a0;} .st-REJECTED{color:#ff8f8f;}
  select{width:100%;padding:14px;border-radius:16px;border:1px solid rgba(255,255,255,.14);background:#101018;color:#fff;font-size:16px;}
</style>
</head>
<body><div class="wrap"><div class="card">
  <div style="margin-bottom:12px;"><a class="btn2" href="{{ url_for('m_menu') }}">&larr; Volver</a></div>
  <div class="title">Mis consumos</div>
  <div class="sub">Lo que cargues lo aprueba un supervisor y se descuenta en la quincena.</div>
  {% if msg %}<div class="ok">{{ msg }}</div>{% endif %}
  {% if err %}<div class="err">{{ err }}</div>{% endif %}
  <form method="post" class="grid" autocomplete="off">
    <label>Qué consumiste</label>
    <select name="item_pick" id="item-pick">
      {% for it in items %}<option value="{{ it }}">{{ it }}</option>{% endfor %}
    </select>
    <input name="item_other" id="item-other" maxlength="60" placeholder="Detalle (opcional, obligatorio si es Otro)">
    <label>Monto ($)</label>
    <input name="amount" inputmode="numeric" pattern="[0-9]*" maxlength="7" required placeholder="Ej.: 2500">
    <label>Día</label>
    <select name="day">
      <option value="{{ today_iso }}">Hoy ({{ today_txt }})</option>
      <option value="{{ yday_iso }}">Ayer ({{ yday_txt }})</option>
    </select>
    <button class="btn" type="submit" style="margin-top:12px;">Enviar para aprobar</button>
  </form>

  <h3 style="margin-top:22px;">Quincena en curso ({{ q_start }} al {{ q_end }})</h3>
  {% for r in rows %}
    <div class="kv"><span>{{ r.day.strftime('%d/%m') }} · {{ r.item }}</span>
      <span>{{ r.amount|money }} <span class="st-{{ r.status }}">{{ labels[r.status] }}</span></span></div>
    {% if r.status == 'REJECTED' and r.comment %}<div class="muted">Motivo: {{ r.comment }}</div>{% endif %}
  {% endfor %}
  {% if not rows %}<div class="muted">Sin consumos cargados.</div>{% endif %}
  <div class="kv"><b>Aprobado</b><b>{{ approved|money }}</b></div>
</div></div></body></html>
"""

M_CONS_ADMIN_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Aprobar consumos</title>
{{ mobile_css|safe }}
<style>.req{border-bottom:1px solid rgba(255,255,255,.1);padding:12px 0;} .big{font-size:17px;font-weight:700;}</style>
</head>
<body><div class="wrap"><div class="card">
  <div style="margin-bottom:12px;"><a class="btn2" href="{{ url_for('m_menu') }}">&larr; Volver</a></div>
  <div class="title">Aprobar consumos</div>
  {% if msg %}<div class="ok">{{ msg }}</div>{% endif %}
  {% if err %}<div class="err">{{ err }}</div>{% endif %}
  {% for r in rows %}
  <div class="req">
    <div class="big">{{ r.employee }} · {{ r.amount|money }}</div>
    <div class="muted">{{ r.day.strftime('%d/%m') }} · {{ r.item }}</div>
    {% if r.user_id == me_id %}
      <div class="muted" style="margin-top:6px;">Es tuyo: lo aprueba otro supervisor o un administrador.</div>
    {% else %}
    <form method="post" class="decide-form" style="margin-top:8px;">
      <input type="hidden" name="id" value="{{ r.id }}">
      <input class="comment" name="comment" maxlength="150" placeholder="Comentario (opcional)">
      <div class="actions">
        <button class="sbtn" name="action" value="approve">Aprobar</button>
        <button class="sbtn2" name="action" value="reject">Rechazar</button>
      </div>
    </form>
    {% endif %}
  </div>
    {% if is_admin %}
    <form method="post" style="margin-top:6px;" onsubmit="return confirm('¿Borrar este consumo?');">
      <input type="hidden" name="id" value="{{ r.id }}"><button class="sbtn2" name="action" value="delete">Borrar</button>
    </form>
    {% endif %}
  </div>
  {% endfor %}
  {% if not rows %}<div class="muted">No hay consumos pendientes.</div>{% endif %}

  {% if done %}
  <h3 style="margin-top:22px;">Últimos resueltos</h3>
  {% for r in done %}
  <div class="req">
    <div>{{ r.employee }} · {{ r.amount|money }} · <span class="muted">{{ r.day.strftime('%d/%m') }} · {{ r.item }}</span></div>
    <div class="muted">{{ labels[r.status] }} por {{ r.decided_by or '-' }}{% if r.comment %} · {{ r.comment }}{% endif %}</div>
    {% if is_admin %}
    <form method="post" style="margin-top:6px;" onsubmit="return confirm('¿Borrar este consumo? Si estaba aprobado, también se saca de la asistencia.');">
      <input type="hidden" name="id" value="{{ r.id }}"><button class="sbtn2" name="action" value="delete">Borrar</button>
    </form>
    {% endif %}
  </div>
  {% endfor %}
  {% endif %}
</div></div></body></html>
"""

LABELS = {"PENDING": "pendiente", "APPROVED": "aprobado", "REJECTED": "rechazado"}


def register_consumption_routes(app, *, db, mobile_login_required, mobile_current_user, render_template_string,
                                request, redirect, url_for, attendance_service, Attendance, AttendanceConsumption,
                                MOBILE_BASE_CSS, max_consumos=5):
    ready = {"ok": False}

    def _ensure():
        if not ready["ok"]:
            ConsumptionRequest.__table__.create(bind=db.engine, checkfirst=True)
            ready["ok"] = True

    def pending_count() -> int:
        _ensure()
        return ConsumptionRequest.query.filter_by(status="PENDING").count()

    app.config["CONSUMPTION_PENDING_COUNT"] = pending_count

    @app.route("/m/consumos", methods=["GET", "POST"])
    @mobile_login_required
    def m_consumptions():
        _ensure()
        u = mobile_current_user()
        if u.role != "user":
            return redirect(url_for("m_consumptions_admin"))
        today = local_today()
        msg = err = None
        if request.method == "POST":
            try:
                pick = (request.form.get("item_pick") or "").strip()
                other = (request.form.get("item_other") or "").strip()[:60]
                if pick not in ITEMS:
                    raise ValueError("Elegí qué consumiste.")
                if pick == "Otro" and not other:
                    raise ValueError("Escribí el detalle del consumo.")
                item = other if pick == "Otro" else (f"{pick} ({other})" if other else pick)
                raw = (request.form.get("amount") or "").replace(".", "").replace("$", "").strip()
                amount = int(raw) if raw.isdigit() else 0
                if amount <= 0 or amount > 1_000_000:
                    raise ValueError("El monto no es válido.")
                day_txt = (request.form.get("day") or "").strip()
                day = today - timedelta(days=1) if day_txt == (today - timedelta(days=1)).isoformat() else today
                req = ConsumptionRequest(user_id=u.id, employee=u.username, day=day, item=item[:80], amount=amount)
                db.session.add(req)
                db.session.commit()
                ids = [i for i in manager_ids() if i != u.id]
                push_to_users(ids, "Consumo pendiente de aprobación",
                              f"{u.username}: {item} ${amount:,}".replace(",", ".") + f" ({day.strftime('%d/%m')})",
                              "/m/consumos/aprobar")
                msg = "Enviado. Te avisamos cuando lo aprueben en esta pantalla."
            except Exception as ex:  # noqa: BLE001 - se muestra al usuario
                db.session.rollback()
                err = str(ex)
        q_start, q_end = fortnight_for(today)
        rows = (ConsumptionRequest.query
                .filter(ConsumptionRequest.user_id == u.id, ConsumptionRequest.day >= q_start,
                        ConsumptionRequest.day <= q_end)
                .order_by(ConsumptionRequest.day.desc(), ConsumptionRequest.id.desc()).all())
        yday = today - timedelta(days=1)
        return render_template_string(
            M_CONS_HTML, mobile_css=MOBILE_BASE_CSS, items=ITEMS, rows=rows, labels=LABELS, msg=msg, err=err,
            approved=sum(r.amount for r in rows if r.status == "APPROVED"),
            q_start=q_start.strftime("%d/%m"), q_end=q_end.strftime("%d/%m"),
            today_iso=today.isoformat(), today_txt=today.strftime("%d/%m"),
            yday_iso=yday.isoformat(), yday_txt=yday.strftime("%d/%m"),
        )

    def _approve(r, who: str) -> None:
        att = Attendance.query.filter_by(day=r.day, employee=r.employee).first()
        if att is None:
            att = Attendance(day=r.day, employee=r.employee, mode="AUTO")
            db.session.add(att)
            db.session.flush()
        if att.group_code not in ("A", "B"):
            att.group_code = attendance_service.group_for_employee_on_day(r.employee, r.day)
        current = AttendanceConsumption.query.filter_by(attendance_id=att.id).all()
        if len(current) >= max_consumos:
            raise ValueError(f"{r.employee} ya tiene {max_consumos} consumos el {r.day.strftime('%d/%m')}. "
                             "Juntalos en el Detalle de la PC.")
        idx = max([int(c.idx or 0) for c in current] or [0]) + 1
        db.session.add(AttendanceConsumption(attendance_id=att.id, idx=idx, item=r.item, amount=r.amount))
        r.status = "APPROVED"
        r.decided_by = who
        r.decided_at = datetime.utcnow()

    @app.route("/m/consumos/aprobar", methods=["GET", "POST"])
    @mobile_login_required
    def m_consumptions_admin():
        _ensure()
        me = mobile_current_user()
        if not can_manage_attendance(me):
            abort(403)
        msg = err = None
        if request.method == "POST" and (request.form.get("action") or "") == "delete" and me.role != "admin":
            abort(403)  # solo el admin borra consumos
        if request.method == "POST":
            try:
                r = db.session.get(ConsumptionRequest, int(request.form.get("id") or 0))
                if (request.form.get("action") or "") == "delete":
                    if r is None:
                        raise ValueError("Ese consumo ya no existe.")
                    removed = _remove_from_attendance(r) if r.status == "APPROVED" else False
                    db.session.delete(r)
                    db.session.commit()
                    msg = f"Borrado: {r.employee} ${r.amount:,}".replace(",", ".") + (
                        " (también de la asistencia)" if removed else "")
                    return _render_admin(me, msg, None)
                if r is None or r.status != "PENDING":
                    raise ValueError("Ese consumo ya fue resuelto.")
                if r.user_id == me.id:
                    raise ValueError("No podés aprobar tus propios consumos.")
                r.comment = (request.form.get("comment") or "").strip()[:150] or None
                if (request.form.get("action") or "") == "approve":
                    _approve(r, me.username)
                    msg = f"Aprobado: {r.employee} ${r.amount:,}".replace(",", ".")
                else:
                    r.status = "REJECTED"
                    r.decided_by = me.username
                    r.decided_at = datetime.utcnow()
                    msg = f"Rechazado: {r.employee}"
                db.session.commit()
            except Exception as ex:  # noqa: BLE001
                db.session.rollback()
                err = str(ex)
        return _render_admin(me, msg, err)

    def _render_admin(me, msg, err):
        rows = (ConsumptionRequest.query.filter_by(status="PENDING")
                .order_by(ConsumptionRequest.day.asc(), ConsumptionRequest.id.asc()).all())
        done = (ConsumptionRequest.query.filter(ConsumptionRequest.status != "PENDING")
                .order_by(ConsumptionRequest.decided_at.desc(), ConsumptionRequest.id.desc()).limit(15).all())
        return render_template_string(M_CONS_ADMIN_HTML, mobile_css=MOBILE_BASE_CSS, rows=rows, done=done,
                                      labels=LABELS, me_id=me.id, is_admin=me.role == "admin", msg=msg, err=err)

    def _remove_from_attendance(r) -> bool:
        """Saca de la asistencia el consumo que se creó al aprobar."""
        att = Attendance.query.filter_by(day=r.day, employee=r.employee).first()
        if att is None:
            return False
        c = (AttendanceConsumption.query
             .filter_by(attendance_id=att.id, item=r.item, amount=r.amount)
             .order_by(AttendanceConsumption.idx.desc()).first())
        if c is None:
            return False
        db.session.delete(c)
        return True
