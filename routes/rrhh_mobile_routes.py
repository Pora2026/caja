"""Seccion RRHH del celular: ficha personal, licencias y consumos de la quincena."""
from __future__ import annotations

from datetime import date, timedelta

from flask import abort

from models.attendance import PaySetting
from models.rrhh import EmployeeProfile
from services.attendance_quick_service import fortnight_for, local_today
from services.roles import is_supervisor

JORNADA_MIN = 550  # 9:10, la jornada completa
FIELDS_SELF = (
    ("dni", "DNI", 20), ("phone", "Telefono", 40), ("address", "Domicilio", 160),
    ("emergency_name", "Contacto de emergencia", 80), ("emergency_phone", "Telefono de emergencia", 40),
    ("emergency_relation", "Parentesco", 40), ("health_notes", "Alergias o salud (opcional)", 200),
)


def vacation_entitlement(hire: date | None, year: int) -> int | None:
    """Dias corridos de vacaciones del anio (Ley de Contrato de Trabajo, art. 150).

    14 dias hasta 5 anios de antiguedad, 21 hasta 10, 28 hasta 20 y 35 mas.
    La antiguedad se mide al 31 de diciembre. Si no trabajo la mitad de los dias
    habiles del anio, corresponde 1 dia cada 20 trabajados (art. 151).
    """
    if hire is None:
        return None
    end = date(year, 12, 31)
    if hire > end:
        return 0
    start = max(hire, date(year, 1, 1))
    worked_cal = (end - start).days + 1
    if hire.year == year and worked_cal < 183:
        return int(worked_cal * 6 / 7) // 20
    years = (end - hire).days / 365.25
    if years <= 5:
        return 14
    if years <= 10:
        return 21
    if years <= 20:
        return 28
    return 35


def seniority_text(hire: date | None, today: date) -> str:
    if hire is None or hire > today:
        return ""
    months = (today.year - hire.year) * 12 + today.month - hire.month - (today.day < hire.day)
    y, m = divmod(max(0, months), 12)
    return f"{y} a\u00f1os y {m} meses" if y else f"{m} meses"


def _days_txt(minutes: int) -> str:
    """Minutos -> dias de jornada, en medios dias (ej. 1,5)."""
    halves = round(max(0, minutes) / JORNADA_MIN * 2)
    val = halves / 2
    return f"{val:g}".replace(".", ",")


def _hm(minutes: int) -> str:
    return f"{max(0, minutes) // 60}:{max(0, minutes) % 60:02d}"


M_RRHH_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>RRHH</title>
{{ mobile_css|safe }}
<style>
  .sec{margin-top:14px;padding:12px;border:1px solid rgba(255,255,255,0.10);border-radius:16px;background:rgba(255,255,255,0.04);}
  .sec h3{margin:0 0 8px 0;font-size:15px;}
  .kv{display:flex;justify-content:space-between;gap:10px;padding:5px 0;border-bottom:1px solid rgba(255,255,255,0.07);font-size:14px;}
  .kv:last-child{border-bottom:0;}
  .kv span:first-child{opacity:.75;}
  .avatar{width:96px;height:96px;border-radius:50%;object-fit:cover;background:rgba(255,255,255,0.08);display:block;margin:0 auto 8px;}
  .f label{display:block;font-size:12px;opacity:.75;margin:8px 0 2px;}
  .f input{width:100%;box-sizing:border-box;padding:10px 12px;border-radius:12px;border:1px solid rgba(255,255,255,0.14);background:rgba(255,255,255,0.06);color:#fff;font-size:15px;}
  .ok{color:#7dffa8;font-size:13px;margin-top:8px;}
  .err{color:#ff8a8a;font-size:13px;margin-top:8px;}
  details summary{cursor:pointer;font-weight:600;padding:6px 0;}
</style>
</head>
<body>
<div class="wrap"><div class="card">
  <div style="margin-bottom:12px;"><a class="btn2" href="{{ back_url }}">&larr; Volver</a></div>
  <div class="title">{{ name }}</div>
  <div class="sub">{{ position or "Puesto sin cargar" }}</div>
  {% if msg %}<div class="ok">{{ msg }}</div>{% endif %}
  {% if err %}<div class="err">{{ err }}</div>{% endif %}
  {% if list_url %}<div style="margin-bottom:12px;"><a class="btn2" href="{{ list_url }}">Ver todos los colaboradores</a></div>{% endif %}

  <div class="sec">
    {% if photo %}<img class="avatar" src="{{ photo }}" alt="Foto">{% else %}<div class="avatar"></div>{% endif %}
    <div class="kv"><span>Ingreso</span><span>{{ hire_txt or "sin cargar" }}</span></div>
    <div class="kv"><span>Antig&uuml;edad</span><span>{{ seniority or "-" }}</span></div>
    <div class="kv"><span>DNI</span><span>{{ p.dni or "-" }}</span></div>
    <div class="kv"><span>Tel&eacute;fono</span><span>{{ p.phone or "-" }}</span></div>
    <div class="kv"><span>Domicilio</span><span>{{ p.address or "-" }}</span></div>
    <div class="kv"><span>Emergencia</span><span>{{ p.emergency_name or "-" }}{% if p.emergency_relation %} ({{ p.emergency_relation }}){% endif %}</span></div>
    <div class="kv"><span>Tel. emergencia</span><span>{{ p.emergency_phone or "-" }}</span></div>
    {% if p.health_notes %}<div class="kv"><span>Salud</span><span>{{ p.health_notes }}</span></div>{% endif %}
  </div>

  <div class="sec">
    <h3>Licencias</h3>
    <div class="kv"><span>Vacaciones {{ year }}</span><span>{% if vac_total is none %}cargar ingreso{% else %}{{ vac_total }} d&iacute;as{% endif %}</span></div>
    <div class="kv"><span>Tomadas</span><span>{{ vac_taken }} d&iacute;as</span></div>
    <div class="kv"><span>Pendientes</span><span>{% if vac_total is none %}-{% else %}{{ vac_left }} d&iacute;as{% endif %}</span></div>
    <div class="kv"><span>Razones particulares (mes)</span><span>{{ rp_used }} de {{ rp_limit }} h</span></div>
    <div class="kv"><span>RP disponibles</span><span>{{ rp_left }} h</span></div>
    <div class="kv"><span>Enfermedad (mes)</span><span>{{ sick_used }} de {{ sick_limit }} d&iacute;as</span></div>
    <div class="kv"><span>Enfermedad disponible</span><span>{{ sick_left }} d&iacute;as</span></div>
  </div>

  {% if show_money %}
  <div class="sec">
    <h3>Quincena en curso ({{ q_start }} al {{ q_end }})</h3>
    {% for c in cons %}
      <div class="kv"><span>{{ c.day }} &middot; {{ c.item }}</span><span>{{ c.amount|money }}</span></div>
    {% endfor %}
    {% if not cons %}<div class="kv"><span>Sin consumos ni adelantos</span><span>-</span></div>{% endif %}
    <div class="kv"><b>Total</b><b>{{ cons_total|money }}</b></div>
  </div>
  {% endif %}

  {% if can_edit %}
  <div class="sec">
    <details {% if open_edit %}open{% endif %}>
      <summary>Editar mis datos</summary>
      <form method="post" class="f" id="rrhh-form">
        <input type="hidden" name="photo" id="photo-field" value="">
        <label>Foto de perfil</label>
        <input type="file" accept="image/*" id="photo-file">
        {% for key, label, size in fields %}
          <label>{{ label }}</label>
          <input name="{{ key }}" maxlength="{{ size }}" value="{{ p[key] or '' }}">
        {% endfor %}
        {% if is_admin %}
          <label>Puesto</label><input name="position" maxlength="80" value="{{ p.position or '' }}">
          <label>Fecha de ingreso</label><input type="date" name="hire" value="{{ hire_iso }}">
        {% endif %}
        <button class="btn" type="submit" style="margin-top:12px;">Guardar</button>
      </form>
    </details>
  </div>
  {% endif %}
</div></div>
<script>
document.getElementById('photo-file').addEventListener('change', function (e) {
  var f = e.target.files[0]; if (!f) return;
  var img = new Image(), fr = new FileReader();
  fr.onload = function () { img.src = fr.result; };
  img.onload = function () {
    var s = 240, c = document.createElement('canvas'); c.width = s; c.height = s;
    var m = Math.min(img.width, img.height), sx = (img.width - m) / 2, sy = (img.height - m) / 2;
    c.getContext('2d').drawImage(img, sx, sy, m, m, 0, 0, s, s);
    document.getElementById('photo-field').value = c.toDataURL('image/jpeg', 0.8);
  };
  fr.readAsDataURL(f);
});
</script>
</body>
</html>
"""

M_RRHH_LIST_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>RRHH</title>
{{ mobile_css|safe }}
</head>
<body><div class="wrap"><div class="card">
  <div style="margin-bottom:12px;"><a class="btn2" href="{{ url_for('m_menu') }}">&larr; Volver</a></div>
  <div class="title">RRHH</div>
  <div class="sub">Colaboradores activos</div>
  <div class="grid" style="margin-top:10px;">
    {% for u in users %}<a class="btn2" href="{{ url_for('m_rrhh_user', uid=u.id) }}">{{ u.username }}</a>{% endfor %}
  </div>
</div></div></body></html>
"""


def register_rrhh_routes(app, *, db, mobile_login_required, mobile_current_user, render_template_string,
                         request, redirect, url_for, attendance_service, Attendance, AttendanceConsumption,
                         MOBILE_BASE_CSS):
    ready = {"ok": False}

    def _ensure():
        if not ready["ok"]:
            EmployeeProfile.__table__.create(bind=db.engine, checkfirst=True)
            ready["ok"] = True

    def _profile(uid: int) -> EmployeeProfile:
        p = EmployeeProfile.query.filter_by(user_id=uid).first()
        return p if p is not None else EmployeeProfile(user_id=uid)

    def _hire(uid: int) -> date | None:
        s = db.session.get(PaySetting, f"hire_{uid}")
        try:
            return date.fromisoformat(s.value) if s else None
        except ValueError:
            return None

    def _vac_days_taken(emp: str, year: int) -> int:
        start, end = date(year, 1, 1), date(year, 12, 31)
        days = set()
        for v in attendance_service.Vacation.query.filter(
            attendance_service.Vacation.employee == emp,
            attendance_service.Vacation.end_day >= start,
            attendance_service.Vacation.start_day <= end,
        ).all():
            d = max(v.start_day, start)
            while d <= min(v.end_day, end):
                days.add(d)
                d += timedelta(days=1)
        for r in Attendance.query.filter(Attendance.employee == emp, Attendance.day >= start,
                                         Attendance.day <= end, Attendance.novelty == "Vacaciones").all():
            days.add(r.day)
        return len(days)

    def _render(target, viewer, msg=None, err=None, open_edit=False):
        today = local_today()
        emp = (target.username or "").strip()
        p = _profile(target.id)
        hire = _hire(target.id)
        year = today.year
        vac_total = vacation_entitlement(hire, year)
        taken = _vac_days_taken(emp, year)
        rp = attendance_service.novelty_balance(emp, today, "Razones particulares")
        sick = attendance_service.novelty_balance(emp, today, "Enfermedad")
        q_start, q_end = fortnight_for(today)
        cons, total = [], 0
        rows = (
            db.session.query(AttendanceConsumption, Attendance)
            .join(Attendance, Attendance.id == AttendanceConsumption.attendance_id)
            .filter(Attendance.employee == emp, Attendance.day >= q_start, Attendance.day <= q_end)
            .order_by(Attendance.day.asc(), AttendanceConsumption.idx.asc()).all()
        )
        for c, a in rows:
            amt = int(c.amount or 0)
            if not c.item and not amt:
                continue
            total += amt
            cons.append({"day": a.day.strftime("%d/%m"), "item": c.item or "consumo", "amount": amt})
        is_admin = viewer.role == "admin"
        own = viewer.id == target.id
        sup = is_supervisor(viewer)
        return render_template_string(
            M_RRHH_HTML,
            mobile_css=MOBILE_BASE_CSS,
            back_url=url_for("m_rrhh_list") if (is_admin or (sup and not own)) else url_for("m_menu"),
            list_url=url_for("m_rrhh_list") if (sup and own) else "",
            can_edit=is_admin or own, show_money=is_admin or own,
            name=emp, position=p.position, p=p, photo=p.photo, hire_txt=hire.strftime("%d/%m/%Y") if hire else "",
            hire_iso=hire.isoformat() if hire else "", seniority=seniority_text(hire, today), year=year,
            vac_total=vac_total, vac_taken=taken, vac_left=max(0, (vac_total or 0) - taken),
            rp_used=_hm(rp["used_min"]), rp_limit=_hm(rp["limit_min"]), rp_left=_hm(rp["remaining_min"]),
            sick_used=_days_txt(sick["used_min"]), sick_limit=_days_txt(sick["limit_min"]),
            sick_left=_days_txt(sick["remaining_min"]),
            q_start=q_start.strftime("%d/%m"), q_end=q_end.strftime("%d/%m"), cons=cons, cons_total=total,
            fields=FIELDS_SELF, is_admin=is_admin, msg=msg, err=err, open_edit=open_edit,
        )

    def _save(target, viewer):
        p = EmployeeProfile.query.filter_by(user_id=target.id).first()
        if p is None:
            p = EmployeeProfile(user_id=target.id)
            db.session.add(p)
        for key, _label, size in FIELDS_SELF:
            setattr(p, key, (request.form.get(key) or "").strip()[:size] or None)
        photo = (request.form.get("photo") or "").strip()
        if photo:
            if not photo.startswith("data:image/jpeg;base64,") or len(photo) > 150_000:
                raise ValueError("La foto no es valida o pesa demasiado.")
            p.photo = photo
        if viewer.role == "admin":
            p.position = (request.form.get("position") or "").strip()[:80] or None
            raw = (request.form.get("hire") or "").strip()
            s = db.session.get(PaySetting, f"hire_{target.id}")
            if raw:
                iso = date.fromisoformat(raw).isoformat()
                if s is None:
                    db.session.add(PaySetting(key=f"hire_{target.id}", value=iso))
                else:
                    s.value = iso
            elif s is not None:
                db.session.delete(s)
        db.session.commit()

    @app.route("/m/rrhh", methods=["GET", "POST"])
    @mobile_login_required
    def m_rrhh():
        _ensure()
        u = mobile_current_user()
        if u.role == "admin":
            return redirect(url_for("m_rrhh_list"))
        msg = err = None
        if request.method == "POST":
            try:
                _save(u, u)
                msg = "Datos guardados."
            except Exception as ex:  # noqa: BLE001
                db.session.rollback()
                err = str(ex)
        return _render(u, u, msg, err, open_edit=bool(err))

    @app.route("/m/rrhh/lista")
    @mobile_login_required
    def m_rrhh_list():
        _ensure()
        u = mobile_current_user()
        if u.role != "admin" and not is_supervisor(u):
            abort(403)
        return render_template_string(M_RRHH_LIST_HTML, mobile_css=MOBILE_BASE_CSS,
                                      users=attendance_service.collaborators(include_inactive=False),
                                      url_for=url_for)

    @app.route("/m/rrhh/<int:uid>", methods=["GET", "POST"])
    @mobile_login_required
    def m_rrhh_user(uid: int):
        _ensure()
        viewer = mobile_current_user()
        is_admin = viewer.role == "admin"
        if not is_admin and not is_supervisor(viewer):
            abort(403)
        target = db.session.get(type(viewer), uid)
        if target is None:
            abort(404)
        if not is_admin and target.id == viewer.id:
            return redirect(url_for("m_rrhh"))
        msg = err = None
        if request.method == "POST" and not is_admin:
            abort(403)  # el supervisor ve los datos de los demás, no los edita
        if request.method == "POST":
            try:
                _save(target, viewer)
                msg = "Datos guardados."
            except Exception as ex:  # noqa: BLE001
                db.session.rollback()
                err = str(ex)
        return _render(target, viewer, msg, err, open_edit=True)
