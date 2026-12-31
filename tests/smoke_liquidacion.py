"""Prueba manual: liquidacion con horas estimadas, control contra lo real y ajuste.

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
from services.attendance_quick_service import fortnight_for, local_today  # noqa: E402

app = A.app
app.config["TESTING"] = True
start, end = fortnight_for(local_today())
with app.app_context():
    A.init_db()
    A.db.create_all()
    u = A.User.query.filter_by(role="user", is_active=1).first()
    admin = A.User.query.filter_by(role="admin").first()
    name, uid, aid = u.username, u.id, admin.id
c = app.test_client()
with c.session_transaction() as s:
    s["user_id"] = aid
    s["m_user_id"] = aid

# 1) menu del celular y home de PC
m = c.get("/m/menu").get_data(as_text=True)
assert "Panel central de Caja" in m and "Liquidación de Haberes" in m, "faltan botones en el celular"
assert "Liquidación de Haberes" in c.get("/").get_data(as_text=True), "falta tarjeta en PC"

# 2) estimar el sabado de pago con 5:05 (y uno invalido)
key = f"e_{uid}_{end.strftime('%Y%m%d')}"
r = c.post(f"/asistencia/liquidacion/guardar?fin={end}", data={key: "5:99"})
assert "err=" in r.headers["Location"], "debe rechazar horas invalidas"
r = c.post(f"/asistencia/liquidacion/guardar?fin={end}", data={key: "5:05"})
assert "msg=" in r.headers["Location"]
page = c.get(f"/asistencia/liquidacion?fin={end}").get_data(as_text=True)
assert "5:05" in page and "Todavía no hay horas estimadas" not in page
assert "5:05" in c.get(f"/m/liquidacion?fin={end}").get_data(as_text=True), "falla la version celular"

# 3) la quincena paga lo estimado
h = c.get(f"/asistencia/quincena?fin={end}").get_data(as_text=True)
assert "1 d. estimado" in h, "la quincena debe marcar el dia estimado"

# 4) llega lo real: 6:05 y un consumo de 1000
with app.app_context():
    a = A.Attendance.query.filter_by(employee=name, day=end).first() or A.Attendance(employee=name, day=end, mode="AUTO")
    a.morning_in, a.morning_out = "07:00", "13:05"
    A.db.session.add(a)
    A.db.session.flush()
    A.db.session.add(A.AttendanceConsumption(attendance_id=a.id, idx=1, item="cafe", amount=1000))
    A.db.session.commit()
page = c.get(f"/asistencia/liquidacion?fin={end}").get_data(as_text=True)
assert "Hay 1 diferencia" in page, "debe avisar la diferencia"
assert "Se ajusta en la quincena del" in page
assert "badge" in c.get("/m/menu").get_data(as_text=True)

# 5) el ajuste cae en la quincena siguiente
nxt = end + timedelta(days=14)
h2 = c.get(f"/asistencia/quincena?fin={nxt}").get_data(as_text=True)
assert "incluye ajuste" in h2, "falta el ajuste en la quincena siguiente"
pdf = c.get(f"/asistencia/quincena/recibo?fin={nxt}&uid={uid}")
assert pdf.status_code == 200 and pdf.data[:4] == b"%PDF"
pdf0 = c.get(f"/asistencia/quincena/recibo?fin={end}&uid={uid}")
assert pdf0.status_code == 200

# 6) saldar antes: sale de la quincena siguiente
with app.app_context():
    from models.attendance import PayEstimate

    eid = PayEstimate.query.first().id
c.post(f"/asistencia/liquidacion/saldar?fin={end}", data={"id": eid, "action": "settle"})
assert "incluye ajuste" not in c.get(f"/asistencia/quincena?fin={nxt}").get_data(as_text=True)
page = c.get(f"/asistencia/liquidacion?fin={end}").get_data(as_text=True)
assert "Saldado" in page and "Pasar a la próxima quincena" in page
c.post(f"/asistencia/liquidacion/saldar?fin={end}", data={"id": eid, "action": "reopen"})
assert "incluye ajuste" in c.get(f"/asistencia/quincena?fin={nxt}").get_data(as_text=True)

# 6b) estructura de Haberes: hub, valor hora aparte, columnas unificadas, calendario por persona
hub = c.get("/haberes").get_data(as_text=True)
assert "Estimación de Horas" in hub and "Valor Hora / Aumentos" in hub and "Quincena" in hub
vals = c.get(f"/asistencia/valores?fin={end}")
assert vals.status_code == 200 and "Valor base inicial" in vals.get_data(as_text=True)
h3 = c.get(f"/asistencia/quincena?fin={end}").get_data(as_text=True)
assert "Valor base inicial" not in h3, "el valor hora ya no va en la quincena"
assert "Licencias / Vacac. / Inasist." in h3 and "Hs trabajadas" in h3
assert "<th>Tardanzas</th>" not in h3 and "<th>Vacac.</th>" not in h3
assert "Quincena de cada uno" in h3 and 'class="qc"' in h3
r = c.post("/asistencia/quincena/valores", data={"fin": end.isoformat(), "action": "raise_add",
                                                 "raise_date": end.isoformat(), "raise_pct": "5"})
assert "/asistencia/valores" in r.headers["Location"], "el aumento vuelve a Valor Hora / Aumentos"
assert "5 %" in c.get(f"/asistencia/valores?fin={end}").get_data(as_text=True)

# 7) un colaborador no entra
with c.session_transaction() as s:
    s["user_id"] = uid
assert c.get(f"/asistencia/liquidacion?fin={end}").status_code == 403
print("OK liquidacion")
