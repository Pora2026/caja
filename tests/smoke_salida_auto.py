"""Prueba manual: salida automatica y motivo si se queda mas tiempo.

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
    name = users[1].username
    aid = admin.id
today = local_today()
mon = week_monday(today)
pc = app.test_client()
with pc.session_transaction() as s:
    s["user_id"] = aid
html = pc.get(f"/asistencia/horarios?week={mon}").get_data(as_text=True)
data = {"action": "save", "week": mon.isoformat()}
for n in re.findall(r'name="(p_[^"]+)"', html):
    data[n] = "x"
    sfx = n[2:]
    data.update({f"i1_{sfx}": "07:55", f"o1_{sfx}": "13:00", f"i2_{sfx}": "16:55", f"o2_{sfx}": "21:00"})
pc.post("/asistencia/horarios", data=data)


def at(h, m):
    return dt.datetime.combine(today, dt.time(h, m))


def mark(now, reason=""):
    R.local_now = lambda: now
    r = pc.post("/asistencia/qr/pin", data={"pin": "4321", "reason": reason}, follow_redirects=True)
    t = r.get_data(as_text=True)
    m = re.search(re.escape(name) + r": [^<]*", t)
    return m.group(0) if m else "?"


def row():
    with app.app_context():
        r = A.Attendance.query.filter_by(employee=name, day=today).first()
        return (r.morning_in, r.morning_out, r.afternoon_in, r.afternoon_out, r.notes)


print(mark(at(7, 57))); print(row())
print(mark(at(13, 20))); print(row())
print(mark(at(13, 20), "delivery")); print(row())

