"""Rutas de carga rápida de asistencia (PC) y marcas desde el celular."""
from __future__ import annotations

from datetime import date, timedelta

from services.attendance_quick_service import (
    QUICK_CHOICES,
    SLOT_LABELS,
    apply_quick_choice,
    can_mark,
    choose_slot,
    current_choice,
    local_now,
    local_today,
    next_slot,
    plan_text,
    planned_slots,
    week_days,
    week_monday,
)

DAY_NAMES = ["Lun", "Mar", "Mié", "Jue", "Vie", "Sáb", "Dom"]

WEEK_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Asistencia - Semana</title>
{{ base_css|safe }}
<style>
  body{max-width:1400px;}
  .wk{width:100%;border-collapse:collapse;table-layout:fixed;}
  .wk th{position:sticky;top:0;background:#f4f4f4;z-index:1;padding:8px 6px;}
  .wk td{vertical-align:top;padding:6px;border:1px solid #e3e3e3;}
  .wk td.emp{width:120px;font-weight:700;}
  .plan{font-size:.78em;color:#666;margin-bottom:4px;}
  .st{font-size:.8em;margin-top:4px;}
  .st-pend{color:#9a5b00;font-weight:700;}
  .st-ok{color:#1d7a46;font-weight:700;}
  .st-warn{color:#b42318;font-weight:700;}
  .st-nov{color:#6b3fa0;font-weight:700;}
  .cell-off{background:#f7f7f7;color:#999;}
  .cell-future{background:#fafafa;}
  .cell-hol{background:#ffe3ec;}
  .wk select{width:100%;}
  .legend{display:flex;gap:14px;flex-wrap:wrap;font-size:.85em;margin:8px 0;}
  .nav{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:10px 0;}
  .tot{font-size:.85em;}
</style>
</head>
<body>
<div class="top">
  <div>
    <h2 style="margin:0;">Asistencia · Semana del {{ monday_txt }}</h2>
    <div class="muted"><a href="{{ url_for('home') }}"><- Volver al menu</a> · <a href="{{ url_for('asistencia') }}">Vista por día</a> · <a href="{{ url_for('attendance_weekly_schedule', week=monday) }}">Horarios semanales</a></div>
  </div>
</div>

<div class="nav">
  <a class="btn" href="{{ url_for('attendance_week', week=prev_week) }}">&lt; Semana anterior</a>
  <a class="btn" href="{{ url_for('attendance_week', week=this_week) }}">Esta semana</a>
  <a class="btn" href="{{ url_for('attendance_week', week=next_week) }}">Semana siguiente &gt;</a>
</div>

{% if msg %}<div class="box" style="border-color:#7ad2a4;background:#dff5e6;"><b>{{msg}}</b></div>{% endif %}
{% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{err}}</div>{% endif %}

<div class="box">
  Cada día queda <b>según horario</b> salvo que elijas otra cosa. Cambiá solo las excepciones y tocá <b>Guardar semana</b>.
  Para tardanzas, razones particulares, enfermedad u horas distintas usá <b>Detalle</b>.
  {% if pending %}<div class="st-pend" style="margin-top:6px;">{{pending}} día(s) sin confirmar.</div>{% endif %}
</div>

<div class="legend">
  <span class="st-pend">● Sin confirmar</span>
  <span class="st-ok">● Confirmado</span>
  <span class="st-nov">● Con novedad</span>
  <span class="st-warn">● Revisar</span>
  <span>📱 Marcas del celular</span>
</div>

<form method="post">
<input type="hidden" name="action" value="save_week">
<table class="wk">
  <tr>
    <th style="width:120px;">Empleado</th>
    {% for d in days %}<th>{{ d.label }}</th>{% endfor %}
    <th style="width:90px;">Horas</th>
  </tr>
  {% for e in grid %}
  <tr>
    <td class="emp">{{ e.employee }}</td>
    {% for c in e.cells %}
    <td class="{{ c.css }}">
      <div class="plan">{{ c.plan }}</div>
      {% if c.editable %}
        <select name="{{ c.field }}">
          {% if c.choice == 'KEEP' %}<option value="KEEP" selected>{{ c.novelty }} (detalle)</option>{% endif %}
          {% for value, label in choices %}
            <option value="{{value}}" {% if c.choice == value %}selected{% endif %}>{{label}}</option>
          {% endfor %}
        </select>
      {% endif %}
      <div class="st {{ c.st_css }}">{{ c.status }}{% if c.marks %} · 📱{{ c.marks }}{% endif %}</div>
      {% if c.show_detail %}<div class="st"><a href="{{ url_for('attendance_detail', d=c.day, employee=e.employee) }}">Detalle</a></div>{% endif %}
    </td>
    {% endfor %}
    <td class="tot"><b>{{ e.total }}</b>{% if e.pending %}<div class="st-pend">{{e.pending}} sin conf.</div>{% endif %}</td>
  </tr>
  {% endfor %}
</table>
<br>
<button class="btn" type="submit">Guardar semana</button>
</form>
</body>
</html>
"""

M_ATT_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Asistencia</title>
{{ mobile_css|safe }}
<style>
  .big{font-size:1.25em;padding:18px;width:100%;}
  .mk{display:flex;justify-content:space-between;padding:6px 0;border-bottom:1px solid #eee;}
  .clock{font-size:2.2em;font-weight:800;text-align:center;margin:8px 0;}
</style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <div class="title">Asistencia</div>
      <div class="sub">{{ u.username }} · {{ today_txt }}</div>

      {% if err %}<div class="err"><b>{{err}}</b></div>{% endif %}
      {% if msg %}<div class="ok"><b>{{msg}}</b></div>{% endif %}

      <div class="clock">{{ now_txt }}</div>
      <div class="muted" style="text-align:center;">Horario de hoy: <b>{{ plan }}</b></div>

      {% if not slots %}
        <div class="err" style="margin-top:12px;">Hoy no tenés horario cargado. Avisale al encargado.</div>
      {% elif next_slot %}
        <form method="post" style="margin-top:14px;">
          <input type="hidden" name="slot" value="{{ next_slot }}">
          <button class="btn big" type="submit">Marcar {{ next_label }}</button>
        </form>
      {% else %}
        <div class="ok" style="margin-top:12px;"><b>Jornada completa. ¡Gracias!</b></div>
      {% endif %}

      <div style="margin-top:14px;">
        <b>Marcas de hoy</b>
        {% for m in marks %}
          <div class="mk"><span>{{ m.label }}</span><b>{{ m.time }}</b></div>
        {% else %}
          <div class="muted">Todavía no marcaste.</div>
        {% endfor %}
      </div>

      <div class="grid" style="margin-top:14px;">
        <a class="btn2" href="{{ url_for('m_my_hours') }}">Mis horas de la semana</a>
        <a class="btn2" href="{{ url_for('m_menu') }}">Volver al menú</a>
      </div>
      <div class="muted" style="margin-top:10px;">Si te equivocaste, avisale al encargado para corregirlo.</div>
    </div>
  </div>
</body>
</html>
"""

M_HOURS_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Mis horas</title>
{{ mobile_css|safe }}
<style>.dr{padding:8px 0;border-bottom:1px solid #eee;} .dr .h{float:right;font-weight:800;}</style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <div class="title">Mis horas</div>
      <div class="sub">Semana del {{ monday_txt }}</div>
      <div class="grid" style="grid-template-columns:1fr 1fr;margin:8px 0;">
        <a class="btn2" href="{{ url_for('m_my_hours', week=prev_week) }}">&lt; Anterior</a>
        <a class="btn2" href="{{ url_for('m_my_hours', week=next_week) }}">Siguiente &gt;</a>
      </div>
      {% for r in rows %}
        <div class="dr">
          <b>{{ r.label }}</b> <span class="h">{{ r.hours }}</span>
          <div class="muted">Previsto: {{ r.plan }}{% if r.marks %} · Marcado: {{ r.marks }}{% endif %}</div>
          {% if r.novelty %}<div class="muted">Novedad: {{ r.novelty }}</div>{% endif %}
        </div>
      {% endfor %}
      <div style="margin-top:10px;"><b>Total confirmado: {{ total }}</b></div>
      <div class="muted">Las horas se confirman cuando el encargado cierra la semana.</div>
      <div class="grid" style="margin-top:14px;">
        <a class="btn2" href="{{ url_for('m_attendance') }}">Marcar asistencia</a>
        <a class="btn2" href="{{ url_for('m_menu') }}">Volver al menú</a>
      </div>
    </div>
  </div>
</body>
</html>
"""


def _parse_week(value, today: date) -> date:
    try:
        d = date.fromisoformat((value or "").strip()[:10])
    except ValueError:
        d = today
    return week_monday(d)


def register_attendance_quick_routes(
    app,
    *,
    db,
    login_required,
    mobile_login_required,
    mobile_current_user,
    render_template_string,
    request,
    redirect,
    url_for,
    Attendance,
    AttendanceMark,
    attendance_service,
    BASE_CSS,
    MOBILE_BASE_CSS,
):
    svc = attendance_service
    table_ready = {"ok": False}

    def _ensure_table():
        """Crea la tabla de marcas si falta.

        En Render la app arranca con gunicorn y no siempre pasa por init_db(),
        así que la tabla nueva se crea sola la primera vez que se usa.
        """
        if table_ready["ok"]:
            return
        AttendanceMark.__table__.create(bind=db.engine, checkfirst=True)
        table_ready["ok"] = True

    def _row(emp: str, d: date):
        return Attendance.query.filter_by(day=d, employee=emp).first()

    def _get_or_create_row(emp: str, d: date):
        row = _row(emp, d)
        if row is None:
            row = Attendance(day=d, employee=emp, mode="AUTO")
            db.session.add(row)
            db.session.flush()
        if row.group_code not in ("A", "B"):
            row.group_code = svc.group_for_employee_on_day(emp, d)
        return row

    def _marks(emp: str, d: date):
        return (
            AttendanceMark.query
            .filter_by(employee=emp, day=d)
            .order_by(AttendanceMark.marked_at.asc())
            .all()
        )

    def _day_info(emp: str, d: date):
        row = _row(emp, d)
        expected = svc.expected_times_for_employee(emp, d, row)
        layout = svc.turn_layout(expected)
        has_payload = svc.attendance_has_stored_payload(row)
        return row, expected, layout, has_payload

    # ------------------------------------------------------------------
    # PC: planilla semanal
    # ------------------------------------------------------------------
    @app.route("/asistencia/semana", methods=["GET", "POST"])
    @login_required
    def attendance_week():
        _ensure_table()
        today = local_today()
        monday = _parse_week(request.args.get("week") or request.form.get("week"), today)
        days = week_days(monday)
        employees = svc.active_employee_names()
        msg = request.args.get("msg")
        err = None

        if request.method == "POST" and (request.form.get("action") or "") == "save_week":
            try:
                changed = 0
                for emp in employees:
                    key = svc.emp_key(emp)
                    for d in days:
                        if d > today:
                            continue
                        value = (request.form.get(f"c_{key}_{d.isoformat()}") or "").strip()
                        if not value or value == "KEEP":
                            continue
                        row, expected, layout, has_payload = _day_info(emp, d)
                        if not planned_slots(expected, layout) and value == "OK" and not has_payload:
                            continue  # franco: no hay nada que confirmar
                        row = _get_or_create_row(emp, d)
                        expected = svc.expected_times_for_employee(emp, d, row)
                        layout = svc.turn_layout(expected)
                        if apply_quick_choice(row, value, expected, layout) or not has_payload:
                            changed += 1
                db.session.commit()
                return redirect(url_for(
                    "attendance_week",
                    week=monday.isoformat(),
                    msg=f"Semana guardada. {changed} día(s) actualizados.",
                ))
            except Exception as ex:  # noqa: BLE001 - se muestra al usuario
                db.session.rollback()
                err = str(ex)

        grid = []
        pending_total = 0
        for emp in employees:
            key = svc.emp_key(emp)
            cells = []
            total_min = 0
            pending = 0
            for d in days:
                row, expected, layout, has_payload = _day_info(emp, d)
                slots = planned_slots(expected, layout)
                marks = _marks(emp, d)
                hday = (svc.get_holiday_type(d) or "").upper().strip()
                future = d > today
                cell = {
                    "day": d.isoformat(),
                    "field": f"c_{key}_{d.isoformat()}",
                    "plan": plan_text(expected, layout),
                    "marks": len(marks),
                    "editable": False,
                    "show_detail": not future,
                    "choice": "OK",
                    "novelty": (getattr(row, "novelty", None) or ""),
                    "status": "",
                    "st_css": "",
                    "css": "",
                }
                if hday == "LABORABLE":
                    cell["css"] = "cell-hol"
                if future:
                    cell["css"] = cell["css"] or "cell-future"
                    cell["status"] = "Próximo"
                elif not slots and not has_payload:
                    cell["css"] = "cell-off"
                    cell["status"] = "Franco"
                    cell["show_detail"] = False
                else:
                    cell["editable"] = True
                    cell["choice"] = current_choice(row, has_payload)
                    if not has_payload:
                        pending += 1
                        cell["status"] = "Sin confirmar"
                        cell["st_css"] = "st-pend"
                    else:
                        calc = svc.compute_work_minutes_and_flags(row)
                        payable = int(calc.get("payable_min") or 0)
                        total_min += payable
                        warn = any(str(w).startswith("!") for w in calc.get("warnings") or [])
                        nov = (row.novelty or "").strip()
                        cell["status"] = svc.fmt_minutes(payable) + (f" · {nov}" if nov else "")
                        cell["st_css"] = "st-warn" if warn else ("st-nov" if nov else "st-ok")
                cells.append(cell)
            pending_total += pending
            grid.append({
                "employee": emp,
                "cells": cells,
                "total": svc.fmt_minutes(total_min),
                "pending": pending,
            })

        return render_template_string(
            WEEK_HTML,
            base_css=BASE_CSS,
            monday=monday.isoformat(),
            monday_txt=monday.strftime("%d/%m/%Y"),
            prev_week=(monday - timedelta(days=7)).isoformat(),
            next_week=(monday + timedelta(days=7)).isoformat(),
            this_week=week_monday(today).isoformat(),
            days=[{"label": f"{DAY_NAMES[d.weekday()]} {d.strftime('%d/%m')}"} for d in days],
            grid=grid,
            choices=QUICK_CHOICES,
            pending=pending_total,
            msg=msg,
            err=err,
        )

    # ------------------------------------------------------------------
    # Celular: marcar entrada / salida
    # ------------------------------------------------------------------
    @app.route("/m/asistencia", methods=["GET", "POST"])
    @mobile_login_required
    def m_attendance():
        _ensure_table()
        u = mobile_current_user()
        emp = (u.username or "").strip()
        now = local_now()
        today = now.date()
        msg = request.args.get("msg")
        err = None

        if u.role != "user":
            err = "La marca de asistencia es solo para colaboradores."

        row, expected, layout, _has_payload = _day_info(emp, today)
        slots = planned_slots(expected, layout) if err is None else []
        marks = _marks(emp, today)
        nxt = choose_slot(slots, [m.slot for m in marks], expected, now)

        if request.method == "POST" and err is None:
            posted = (request.form.get("slot") or "").strip()
            last = marks[-1].marked_at if marks else None
            if not nxt or posted != nxt:
                err = "Esa marca ya estaba hecha. Revisá la lista."
            elif not can_mark(last, now):
                err = "Ya marcaste hace un momento. Esperá unos minutos."
            else:
                try:
                    db.session.add(AttendanceMark(
                        user_id=u.id,
                        employee=emp,
                        day=today,
                        slot=nxt,
                        marked_at=now.replace(second=0, microsecond=0),
                        source="MOBILE",
                    ))
                    row = _get_or_create_row(emp, today)
                    setattr(row, nxt, now.strftime("%H:%M"))
                    if (row.novelty or "") in ("Inasistencia", "Delivery"):
                        row.novelty = None
                    db.session.commit()
                    return redirect(url_for(
                        "m_attendance",
                        msg=f"Listo: {SLOT_LABELS[nxt].lower()} {now.strftime('%H:%M')}.",
                    ))
                except Exception as ex:  # noqa: BLE001
                    db.session.rollback()
                    err = f"No se pudo guardar la marca: {ex}"

        return render_template_string(
            M_ATT_HTML,
            mobile_css=MOBILE_BASE_CSS,
            u=u,
            today_txt=f"{DAY_NAMES[today.weekday()]} {today.strftime('%d/%m/%Y')}",
            now_txt=now.strftime("%H:%M"),
            plan=plan_text(expected, layout),
            slots=slots,
            next_slot=nxt,
            next_label=(SLOT_LABELS.get(nxt, "") or "").lower(),
            marks=[{"label": SLOT_LABELS.get(m.slot, m.slot), "time": m.marked_at.strftime("%H:%M")} for m in marks],
            msg=msg,
            err=err,
        )

    @app.route("/m/mis-horas")
    @mobile_login_required
    def m_my_hours():
        _ensure_table()
        u = mobile_current_user()
        emp = (u.username or "").strip()
        today = local_today()
        monday = _parse_week(request.args.get("week"), today)
        rows = []
        total = 0
        for d in week_days(monday):
            row, expected, layout, has_payload = _day_info(emp, d)
            marks = _marks(emp, d)
            hours = "-"
            novelty = ""
            if has_payload:
                calc = svc.compute_work_minutes_and_flags(row)
                payable = int(calc.get("payable_min") or 0)
                total += payable
                hours = svc.fmt_minutes(payable)
                novelty = (row.novelty or "").strip()
            elif d <= today and planned_slots(expected, layout):
                hours = "Sin confirmar"
            rows.append({
                "label": f"{DAY_NAMES[d.weekday()]} {d.strftime('%d/%m')}",
                "plan": plan_text(expected, layout),
                "marks": " · ".join(m.marked_at.strftime("%H:%M") for m in marks),
                "hours": hours,
                "novelty": novelty,
            })
        return render_template_string(
            M_HOURS_HTML,
            mobile_css=MOBILE_BASE_CSS,
            monday_txt=monday.strftime("%d/%m/%Y"),
            prev_week=(monday - timedelta(days=7)).isoformat(),
            next_week=(monday + timedelta(days=7)).isoformat(),
            rows=rows,
            total=svc.fmt_minutes(total),
        )
