"""Prueba manual: quincena sin decimales, descuento con 3 tardanzas y tilde del admin.

Uso: definir DATABASE_URL con una base temporal que tenga 'smoke' en el nombre.
"""
import os
import re
import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402
from models.attendance import PayProfile  # noqa: E402
from services.attendance_quick_service import fortnight_for, local_today  # noqa: E402

app = A.app
app.config["TESTING"] = True
start, end = fortnight_for(local_today())
with app.app_context():
    A.init_db()
    A.db.create_all()
    u = A.User.query.filter_by(role="user", is_active=1).first()
    admin = A.User.query.filter_by(role="admin").first()
    A.db.session.add(PayProfile(user_id=u.id, seniority_years=2, is_supervisor=True))
    name, aid, uid = u.username, admin.id, u.id
    A.db.session.commit()
c = app.test_client()
with c.session_transaction() as s:
    s["user_id"] = aid
# Horario corrido 07:55-17:05 para las dos semanas
for wk in (start, start + timedelta(days=7)):
    html = c.get(f"/asistencia/horarios?week={wk}").get_data(as_text=True)
    data = {"action": "save", "week": wk.isoformat()}
    for n in re.findall(r'name="(p_[^"]+)"', html):
        sfx = n[2:]
        data.update({n: "x", f"i1_{sfx}": "07:55", f"o1_{sfx}": "17:05", f"i2_{sfx}": "", f"o2_{sfx}": ""})
    c.post("/asistencia/horarios", data=data)


def tardy_days(k):
    with app.app_context():
        for i in range(k):
            d = start + timedelta(days=i)
            a = A.Attendance.query.filter_by(employee=name, day=d).first() or A.Attendance(employee=name, day=d, mode="AUTO")
            a.morning_in, a.morning_out = "08:20", "17:05"
            A.db.session.add(a)
        A.db.session.commit()


def row_html():
    h = c.get(f"/asistencia/quincena?fin={end}").get_data(as_text=True)
    m = re.search(r'<td class="emp">' + re.escape(name) + r'</td>(.*?)</tr>', h, re.S)
    return h, m.group(1)


tardy_days(2)
h, r = row_html()
assert "3.769" in r and "3.768,70" not in r, "valor hora sin redondear"
assert "aplicar" not in r, "con 2 tardanzas no hay descuento"
tardy_days(3)
h, r = row_html()
assert "3 tardanzas" in r and "checked" in r, r
c.post("/asistencia/quincena/valores", data={"fin": end.isoformat(), "action": "disc_toggle", "uid": uid})
h, r = row_html()
assert 'class="off"' in r and "checked" not in r, r
print("sin confirmar:", re.findall(r"<li>[^<]*</li>", h)[:2])
assert "Licencias / Vacac. / Inasist." in h and "<th>Enfermedad</th>" not in h

# Licencia paga + consumo: fila tenue, motivo bajo el numero y detalle desplegable
with app.app_context():
    other = A.User.query.filter_by(role="user", is_active=1).all()[1].username
    a = A.Attendance.query.filter_by(employee=name, day=start).first()
    A.db.session.add(A.AttendanceConsumption(attendance_id=a.id, idx=1, item="Almuerzo", amount=2500))
    A.db.session.commit()
c.post("/asistencia/config", data={"action": "add_leave", "emp": other, "start": start.isoformat(),
                                    "end": (start + timedelta(days=1)).isoformat(), "reason": "paternidad"})
h = c.get(f"/asistencia/quincena?fin={end}").get_data(as_text=True)
m = re.search(r'<tr class="row-lic">\s*<td class="emp">' + re.escape(other) + r'</td>(.*?)</tr>', h, re.S)
assert m and "Paternidad" in m.group(1) and "2 d" in m.group(1), "licencia agrupada"
r = re.search(r'<td class="emp">' + re.escape(name) + r'</td>(.*?)</tr>', h, re.S).group(1)
assert "<details><summary>" in r and "Almuerzo" in r

# Confirmar dias anteriores
wk = start + timedelta(days=14)
r = c.post("/asistencia/semana", data={"action": "confirm_past", "week": wk.isoformat(),
                                       "from": start.isoformat(), "to": (start + timedelta(days=6)).isoformat()},
           follow_redirects=True)
t = r.get_data(as_text=True)
print(re.findall(r"Listo: [^<]*", t))
assert "Listo:" in t

# Falta marca de entrada: se valida con el tilde, o se arregla cargando la hora
import datetime as _dt  # noqa: E402
day = local_today() - timedelta(days=1)
if day.weekday() == 6:
    day -= timedelta(days=1)
with app.app_context():
    a = A.Attendance.query.filter_by(employee=other, day=day).first() or A.Attendance(employee=other, day=day, mode="AUTO")
    a.novelty, a.notes, a.morning_in, a.morning_out = None, None, None, "17:05"
    A.db.session.add(a)
    A.db.session.add(A.AttendanceMark(user_id=A.User.query.filter_by(username=other).first().id, employee=other,
                                      day=day, slot="morning_out", source="QR",
                                      marked_at=_dt.datetime.combine(day, _dt.time(17, 5))))
    A.db.session.commit()
wk = day - timedelta(days=day.weekday())
key = A.attendance_service.emp_key(other)
t = c.get(f"/asistencia/semana?week={wk}").get_data(as_text=True)
assert f'name="v_{key}_{day.isoformat()}"' in t, "falta el tilde Validar"
t = c.post("/asistencia/semana", data={"action": "save_week", "week": wk.isoformat(),
                                       f"v_{key}_{day.isoformat()}": "1"}, follow_redirects=True).get_data(as_text=True)
assert "1 validado" in t and "✔ validado" in t, re.findall(r"Semana guardada[^<]*", t)
with app.app_context():
    A.db.session.query(A.AttendanceReview if hasattr(A, "AttendanceReview") else __import__("models.attendance", fromlist=["x"]).AttendanceReview).delete()
    a = A.Attendance.query.filter_by(employee=other, day=day).first()
    a.morning_in = "08:00"
    A.db.session.commit()
t = c.get(f"/asistencia/semana?week={wk}").get_data(as_text=True)
assert f'name="v_{key}_{day.isoformat()}"' not in t, "con la hora cargada no debe pedir validar"

# Feriado cerrado: paga la jornada sin confirmar
hol_day = end - timedelta(days=1)
with app.app_context():
    A.db.session.add(A.CalendarDay(day=hol_day, holiday_type="NO_LABORABLE"))
    A.db.session.commit()
h = c.get(f"/asistencia/quincena?fin={end}").get_data(as_text=True)
assert "Cerrado, paga normal" in h and "<th>RP</th>" not in h and "Sin confirmar</th>" not in h

# Recibos PDF
r = c.get(f"/asistencia/quincena/recibo?fin={end}&uid={uid}")
assert r.status_code == 200 and r.data[:4] == b"%PDF", r.status_code
z = c.get(f"/asistencia/quincena/recibos.zip?fin={end}")
assert z.status_code == 200 and z.data[:2] == b"PK"
open(os.path.join(os.environ.get("KIROCREW_SCRATCH", "."), "recibo_prueba.pdf"), "wb").write(r.data)
e = app.test_client()
with e.session_transaction() as s:
    s["user_id"] = uid
assert e.get(f"/asistencia/quincena/recibo?fin={end}&uid={aid}").status_code == 403
print("OK")
