"""Prueba manual: perfil supervisor, horario de un día desde el Detalle y app del celular.

Uso: definir DATABASE_URL con una base temporal que tenga 'smoke' en el nombre.
"""
import os
import sys
from pathlib import Path

from werkzeug.security import generate_password_hash

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402
from models.attendance import PayProfile  # noqa: E402
from services.attendance_quick_service import local_today  # noqa: E402

app = A.app
app.config["TESTING"] = True
with app.app_context():
    A.init_db()
    A.db.create_all()
    users = A.User.query.filter_by(role="user", is_active=1).all()
    sup, emp = users[0], users[1]
    A.db.session.add(PayProfile(user_id=sup.id, seniority_years=1, is_supervisor=True))
    A.set_mobile_pin(sup, "1111")
    A.set_mobile_pin(emp, "2222")
    A.db.session.commit()
    sup_id, emp_id, sup_name, emp_name = sup.id, emp.id, sup.username, emp.username
today = local_today().isoformat()


def pc(uid):
    c = app.test_client()
    with c.session_transaction() as s:
        s["user_id"] = uid
    return c


s, e = pc(sup_id), pc(emp_id)
for url in ("/asistencia", "/asistencia/semana", "/asistencia/horarios", "/asistencia/config",
            f"/asistencia/detalle?d={today}&employee={emp_name}"):
    rs, re_ = s.get(url), e.get(url)
    print(url, "supervisor", rs.status_code, "colaborador", re_.status_code, re_.headers.get("Location", ""))
    assert rs.status_code == 200, url
    assert re_.status_code in (302, 403) and "asistencia/semana" not in (re_.headers.get("Location") or ""), url
assert "supervisor" in s.get("/").get_data(as_text=True)

# Horario de un dia desde el Detalle
r = s.post("/asistencia/horario-dia", data={"d": today, "employee": emp_name, "i1": "08:55", "o1": "18:05",
                                             "i2": "", "o2": "", "reason": "vispera"})
assert r.status_code == 302 and "msg=" in r.headers["Location"], r.headers.get("Location")
html = s.get(f"/asistencia/detalle?d={today}&employee={emp_name}").get_data(as_text=True)
assert "08:55-18:05" in html, "no tomo el horario"
with app.app_context():
    a = A.Attendance.query.filter_by(employee=emp_name, day=local_today()).first()
    print("nota:", a.notes)
    assert "vispera" in (a.notes or "")
r = s.post("/asistencia/horario-dia", data={"d": today, "employee": emp_name, "i1": "08:55", "o1": "18:05", "reason": ""})
assert "err=" in r.headers["Location"]

# RRHH en el celular
ms, me = app.test_client(), app.test_client()
ms.post("/m", data={"pin": "1111"})
me.post("/m", data={"pin": "2222"})
assert ms.get("/m/rrhh/lista").status_code == 200
assert me.get("/m/rrhh/lista").status_code == 403
other = ms.get(f"/m/rrhh/{emp_id}").get_data(as_text=True)
assert "Editar mis datos" not in other and "Quincena en curso" not in other
assert ms.post(f"/m/rrhh/{emp_id}", data={"phone": "x"}).status_code == 403
assert "Ver todos los colaboradores" in ms.get("/m/rrhh").get_data(as_text=True)
assert "supervisor" in ms.get("/m/menu").get_data(as_text=True)

# App del celular
m = app.test_client().get("/m/manifest.webmanifest")
assert m.status_code == 200 and b'"start_url": "/m/menu"' in m.data
assert 'rel="manifest"' in app.test_client().get("/m").get_data(as_text=True)
assert app.test_client().get("/app").headers["Location"].endswith("/m/menu")
print("OK")
