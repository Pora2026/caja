"""Prueba manual: licencia paga por rango y salida que sigue al horario nuevo.

Uso: definir DATABASE_URL con una base temporal que tenga 'smoke' en el nombre.
"""
import datetime as dt
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402
import routes.attendance_quick_routes as R  # noqa: E402
from services.attendance_quick_service import local_today, week_monday  # noqa: E402

app = A.app
app.config["TESTING"] = True
with app.app_context():
    A.init_db()
    users = A.User.query.filter_by(role="user", is_active=1).all()
    admin = A.User.query.filter_by(role="admin").first()
    A.set_mobile_pin(users[1], "4321")
    A.db.session.commit()
    name, other = users[1].username, users[2].username
    aid = admin.id
today = local_today()
mon = week_monday(today)
pc = app.test_client()
with pc.session_transaction() as s:
    s["user_id"] = aid


def save_week(i1, o1):
    html = pc.get(f"/asistencia/horarios?week={mon}").get_data(as_text=True)
    data = {"action": "save", "week": mon.isoformat()}
    for n in re.findall(r'name="(p_[^"]+)"', html):
        sfx = n[2:]
        data[n] = "x"
        data.update({f"i1_{sfx}": i1, f"o1_{sfx}": o1, f"i2_{sfx}": "", f"o2_{sfx}": ""})
    r = pc.post("/asistencia/horarios", data=data, follow_redirects=True)
    assert "Horarios guardados" in r.get_data(as_text=True), "no guardo horarios"


def row(emp, d=today):
    with app.app_context():
        r = A.Attendance.query.filter_by(employee=emp, day=d).first()
        return None if r is None else (r.morning_in, r.morning_out, r.novelty, r.notes)


# 1) Salida automatica sigue al horario nuevo
save_week("07:55", "17:05")
R.local_now = lambda: dt.datetime.combine(today, dt.time(8, 0))
pc.post("/asistencia/qr/pin", data={"pin": "4321"})
print("tras marcar entrada:", row(name))
assert row(name)[:2] == ("08:00", "17:05")
save_week("08:55", "18:05")
print("tras cambiar horario:", row(name))
assert row(name)[:2] == ("08:00", "18:05"), "la salida no siguio al horario"

# 2) Licencia paga por rango
start, end = mon, mon + dt.timedelta(days=12)
r = pc.post("/asistencia/config", data={"action": "add_leave", "emp": other, "start": start.isoformat(),
                                         "end": end.isoformat(), "reason": "paternidad"})
t = r.get_data(as_text=True)
assert "Licencia paga agregada: 12" in t, (re.findall(r"<b>[^<]*</b>[^<]*", t)[:4])
print("dia de licencia:", row(other, mon))
assert row(other, mon)[2:] == ("Licencia paga", "Licencia: paternidad")
with app.app_context():
    a = A.Attendance.query.filter_by(employee=other, day=mon).first()
    calc = A.attendance_service.compute_work_minutes_and_flags(a)
    print("paga:", calc["payable_min"], calc["warnings"])
    assert calc["payable_min"] > 0
wk = pc.get(f"/asistencia/semana?week={mon}").get_data(as_text=True)
assert "paternidad" in wk
q = pc.get("/asistencia/quincena").get_data(as_text=True)
assert "Licencias / Vacac. / Inasist." in q and "Paternidad" in q

# 3) Borrar la licencia limpia los dias
with app.app_context():
    lid = A.db.session.execute(A.db.text("select id from paid_leave")).scalar()
pc.post("/asistencia/config", data={"action": "del_leave", "id": lid})
print("tras borrar:", row(other, mon))
assert row(other, mon)[2:] == (None, None)
print("OK")


