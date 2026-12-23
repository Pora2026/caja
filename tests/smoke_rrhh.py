"""Prueba manual de RRHH en el celular. Usar una base temporal con 'smoke' en el nombre."""
import os
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402
from routes.rrhh_mobile_routes import vacation_entitlement  # noqa: E402

app = A.app
app.config["TESTING"] = True


def check(label, ok):
    print(("OK   " if ok else "FALLA") + " " + label)


check("14 dias con 3 anios", vacation_entitlement(date(2023, 3, 1), 2026) == 14)
check("21 dias con 8 anios", vacation_entitlement(date(2018, 3, 1), 2026) == 21)
check("28 dias con 12 anios", vacation_entitlement(date(2014, 3, 1), 2026) == 28)
check("35 dias con 25 anios", vacation_entitlement(date(2000, 3, 1), 2026) == 35)
check("ingreso en octubre: proporcional", vacation_entitlement(date(2026, 10, 1), 2026) == 3)
check("sin ingreso: no calcula", vacation_entitlement(None, 2026) is None)

with app.app_context():
    A.init_db()
    admin = A.User.query.filter_by(role="admin").first()
    emp = A.User.query.filter_by(role="user", is_active=1).first()
    aid, eid, ename = admin.id, emp.id, emp.username

adm = app.test_client()
with adm.session_transaction() as s:
    s["m_user_id"] = aid
check("Admin ve la lista", ename in adm.get("/m/rrhh/lista").get_data(as_text=True))
r = adm.post(f"/m/rrhh/{eid}", data={"position": "Cajero", "hire": "2024-03-01", "phone": "1155"})
t = r.get_data(as_text=True)
check("Admin carga puesto e ingreso", "Cajero" in t and "01/03/2024" in t and "Datos guardados" in t)
check("Vacaciones 14 dias", "14 d" in t)

me = app.test_client()
with me.session_transaction() as s:
    s["m_user_id"] = eid
r = me.post("/m/rrhh", data={"phone": "1199", "emergency_name": "Ana", "emergency_phone": "1100",
                              "position": "HACKEO", "hire": "2000-01-01"})
t = r.get_data(as_text=True)
check("Empleado edita su telefono", "1199" in t and "Ana" in t)
check("Empleado NO cambia puesto ni ingreso", "HACKEO" not in t and "01/03/2024" in t)
check("Empleado no entra a la ficha de otro", me.get(f"/m/rrhh/{aid}").status_code == 403)
check("Empleado no ve la lista", me.get("/m/rrhh/lista").status_code == 403)
r = me.post("/m/rrhh", data={"photo": "data:text/html;base64,AAAA"})
check("Foto invalida se rechaza", "foto no es valida" in r.get_data(as_text=True))
check("Menu muestra RRHH", "RRHH" in me.get("/m/menu").get_data(as_text=True))
r = me.post("/m/adelantos/nuevo", data={"amount": "20000", "req_date": "2026-12-26", "reason": "prueba"})
check("Adelanto se registra sin aviso configurado", "Solicitud enviada" in r.get_data(as_text=True))

