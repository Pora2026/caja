"""Registro de ingresos: quién entró al programa, cuándo y desde dónde.

Se anota cada inicio de sesión (PC o celular) y la primera vez que cada uno
abre el programa en el día, aunque ya tuviera la sesión iniciada. Junto con
las marcas de asistencia (QR y PIN) sirve para controlar la hora de llegada.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta

from flask import render_template_string, request, session

from extensions import db
from services.attendance_quick_service import local_now
from services.roles import manager_required


class AccessLog(db.Model):
    __tablename__ = "access_log"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, nullable=False, index=True)
    employee = db.Column(db.String(50), nullable=False)
    day = db.Column(db.Date, nullable=False, index=True)
    at = db.Column(db.DateTime, nullable=False)  # hora local Argentina
    channel = db.Column(db.String(10), nullable=False)  # PC o APP
    kind = db.Column(db.String(10), nullable=False)  # LOGIN o ABRIO
    device = db.Column(db.String(20))


CHANNEL_ICON = {"PC": "\U0001F4BB", "APP": "\U0001F4F2"}
KIND_LABEL = {"LOGIN": "Inició sesión", "ABRIO": "Abrió el programa"}
MARK_LABEL = {
    "QR": "\U0001F4F1 Marcó con QR",
    "MOBILE": "\U0001F4F1 Marcó con QR",
    "PC_PIN": "\U0001F522 Marcó con PIN",
}
SLOT_LABEL = {
    "morning_in": "entrada", "morning_out": "salida",
    "afternoon_in": "entrada", "afternoon_out": "salida",
}

_ready = {"ok": False}


def _ensure():
    if not _ready["ok"]:
        AccessLog.__table__.create(bind=db.engine, checkfirst=True)
        _ready["ok"] = True


def _device() -> str:
    ua = (request.headers.get("User-Agent") or "").lower()
    if "iphone" in ua or "ipad" in ua:
        return "iPhone"
    if "android" in ua:
        return "Android"
    if "windows" in ua:
        return "Windows"
    if "mac os" in ua:
        return "Mac"
    return "Otro"


def log_access(user, channel: str, kind: str) -> None:
    """Anota un ingreso. Nunca corta el pedido si algo falla."""
    if user is None:
        return
    try:
        _ensure()
        now = local_now().replace(microsecond=0)
        db.session.add(AccessLog(
            user_id=user.id,
            employee=(user.username or "").strip(),
            day=now.date(),
            at=now,
            channel=channel,
            kind=kind,
            device=_device(),
        ))
        db.session.commit()
        session[f"acc_{channel}"] = now.date().isoformat()
    except Exception:  # noqa: BLE001 - el registro no debe romper el ingreso
        db.session.rollback()


def first_access_by_employee(d: date) -> dict:
    """Primer ingreso del día de cada persona: {nombre: AccessLog}."""
    try:
        _ensure()
        rows = AccessLog.query.filter_by(day=d).order_by(AccessLog.at.asc()).all()
    except Exception:  # noqa: BLE001
        db.session.rollback()
        return {}
    out = {}
    for r in rows:
        out.setdefault(r.employee, r)
    return out


INGRESOS_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Ingresos del día</title>
<style>
{{ base_css|safe }}
.ing{border-collapse:collapse;width:100%;max-width:900px;}
.ing th,.ing td{border:1px solid #ddd;padding:6px 10px;text-align:left;}
.ing th{background:#f3f3f3;}
.ing tr.mark td{background:#eef8f0;}
.muted{color:#777;font-size:12px;}
</style>
</head>
<body>
<h2>Ingresos del día</h2>
<a href="{{ url_for('asistencia', d=d.isoformat()) }}">&lt;- Volver a asistencia</a>
<form method="get" style="margin:12px 0;">
  <input type="date" name="d" value="{{ d.isoformat() }}">
  <select name="emp"><option value="">Todos</option>
    {% for e in employees %}<option value="{{ e }}" {% if e == emp %}selected{% endif %}>{{ e }}</option>{% endfor %}
  </select>
  <button class="btn" type="submit">Ver</button>
</form>
<div class="muted" style="margin-bottom:8px;">
  💻 PC · 📲 app del celular · En verde, las marcas de asistencia (📱 QR, 🔢 PIN).
  Abrir el programa no marca la entrada: solo queda anotado para controlar.
</div>
<table class="ing">
  <tr><th>Hora</th><th>Persona</th><th>Qué hizo</th><th>Desde</th></tr>
  {% for r in items %}
  <tr class="{{ 'mark' if r.mark else '' }}">
    <td>{{ r.time }}</td><td>{{ r.employee }}</td><td>{{ r.what }}</td><td>{{ r.where }}</td>
  </tr>
  {% else %}
  <tr><td colspan="4" class="muted">No hay ingresos ese día.</td></tr>
  {% endfor %}
</table>
</body>
</html>
"""


def register_access_routes(app, *, current_user, mobile_current_user, AttendanceMark, BASE_CSS, url_for):
    @app.before_request
    def _daily_open():
        path = request.path or ""
        if path.startswith("/static") or path.endswith((".ico", ".png", ".js", ".json", ".svg")):
            return
        today = local_now().date().isoformat()
        if path.startswith("/m"):
            if session.get("acc_APP") != today and session.get("m_user_id"):
                log_access(mobile_current_user(), "APP", "ABRIO")
        elif session.get("acc_PC") != today and session.get("user_id"):
            log_access(current_user(), "PC", "ABRIO")

    @app.route("/asistencia/ingresos")
    @manager_required
    def attendance_access_log():
        _ensure()
        try:
            d = date.fromisoformat((request.args.get("d") or "")[:10])
        except ValueError:
            d = local_now().date()
        emp = (request.args.get("emp") or "").strip()
        items = []
        q = AccessLog.query.filter_by(day=d)
        if emp:
            q = q.filter_by(employee=emp)
        for r in q.all():
            items.append({
                "at": r.at, "time": r.at.strftime("%H:%M"), "employee": r.employee, "mark": False,
                "what": KIND_LABEL.get(r.kind, r.kind),
                "where": f"{CHANNEL_ICON.get(r.channel, '')} {'PC' if r.channel == 'PC' else 'App'} ({r.device or '-'})",
            })
        try:
            mq = AttendanceMark.query.filter_by(day=d)
            if emp:
                mq = mq.filter_by(employee=emp)
            for m in mq.all():
                items.append({
                    "at": m.marked_at, "time": m.marked_at.strftime("%H:%M"), "employee": m.employee,
                    "mark": True,
                    "what": f"{MARK_LABEL.get((m.source or '').upper(), 'Marcó')}: {SLOT_LABEL.get(m.slot, m.slot)}",
                    "where": "PC del local" if (m.source or "").upper() == "PC_PIN" else "Celular",
                })
        except Exception:  # noqa: BLE001
            db.session.rollback()
        items.sort(key=lambda x: (x["at"] or datetime.min))
        names = sorted({r.employee for r in AccessLog.query.filter(
            AccessLog.day >= d - timedelta(days=31)).all()} | ({emp} if emp else set()))
        return render_template_string(INGRESOS_HTML, base_css=BASE_CSS, d=d, emp=emp,
                                      employees=names, items=items)
