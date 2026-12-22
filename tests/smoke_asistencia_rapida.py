"""Prueba manual de punta a punta de la carga rápida de asistencia.

Uso (con una base temporal, nunca la real):
    set DATABASE_URL=sqlite:///C:/temp/smoke.db
    python tests/smoke_asistencia_rapida.py
"""
import os
import re
import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definí DATABASE_URL apuntando a una base temporal con 'smoke' en el nombre.")

import app as A  # noqa: E402
from services.attendance_quick_service import local_today, week_monday  # noqa: E402

app = A.app
app.config["TESTING"] = True


def find(pattern, text, default="(no encontrado)"):
    m = re.search(pattern, text)
    return m.group(0) if m else default


with app.app_context():
    A.init_db()
    db = A.db
    A.AttendanceMark.__table__.drop(bind=db.engine, checkfirst=True)  # simula Render
    users = A.User.query.filter_by(role="user", is_active=1).all()
    admin = A.User.query.filter_by(role="admin").first()
    today = local_today()
    monday = week_monday(today)
    for u in users:
        for i in range(6):
            A.attendance_service.upsert_weekly_schedule(
                u.id, monday + timedelta(days=i), "CORTADO", "07:55", "12:30", "15:55", "20:30"
            )
    db.session.commit()
    emp_id, emp_name, admin_id = users[0].id, users[0].username, admin.id

pc = app.test_client()
with pc.session_transaction() as s:
    s["user_id"] = admin_id

html = pc.get("/asistencia/semana").get_data(as_text=True)
print("PC semana:", find(r"\d+ día\(s\) sin confirmar", html))
fields = set(re.findall(r'name="(c_[^"]+)"', html))
data = {"action": "save_week"}
data.update({f: "OK" for f in fields})
key = A.attendance_service.emp_key(emp_name)
data[f"c_{key}_{today.isoformat()}"] = "Inasistencia"
r = pc.post("/asistencia/semana", data=data, follow_redirects=True)
text = r.get_data(as_text=True)
print("PC guardar:", r.status_code, find(r"Semana guardada[^<]*", text), "| error:", find(r"Error:</b>[^<]*", text, "-"))
print("PC quedan pendientes:", bool(re.search(r"\d+ día\(s\) sin confirmar", text)))

with app.app_context():
    row = A.Attendance.query.filter_by(employee=emp_name, day=today).first()
    print("Fila con Inasistencia:", row.novelty)
    row.novelty = None
    row.morning_in = row.morning_out = row.afternoon_in = row.afternoon_out = None
    db.session.commit()

mob = app.test_client()
with mob.session_transaction() as s:
    s[A.MOBILE_SESSION_KEY] = emp_id
print("Menú celular:", "Marcar asistencia" in mob.get("/m/menu").get_data(as_text=True))
text = mob.get("/m/asistencia").get_data(as_text=True)
print("Celular:", find(r"Marcar [a-zñ ]+", text))
slot = find(r'name="slot" value="([^"]+)"', text)
slot = re.search(r'value="([^"]+)"', slot).group(1)
text = mob.post("/m/asistencia", data={"slot": slot}, follow_redirects=True).get_data(as_text=True)
print("Marca:", find(r"Listo:[^<]*", text), "| siguiente:", find(r"Marcar [a-zñ ]+", text))
nxt = re.search(r'name="slot" value="([^"]+)"', text)
text = mob.post("/m/asistencia", data={"slot": nxt.group(1) if nxt else ""}, follow_redirects=True).get_data(as_text=True)
print("Doble toque bloqueado:", "Esperá" in text)
with app.app_context():
    row = A.Attendance.query.filter_by(employee=emp_name, day=today).first()
    print("Fila hoy:", row.morning_in, row.afternoon_in, "| marcas:", A.AttendanceMark.query.count())
print("Mis horas:", find(r"Total confirmado: [0-9:]+", mob.get("/m/mis-horas").get_data(as_text=True)))
print("PC ve marca del celular:", "📱1" in pc.get("/asistencia/semana").get_data(as_text=True))
print("Vista por día tiene botón:", "Carga semanal" in pc.get("/asistencia").get_data(as_text=True))
with mob.session_transaction() as s:
    s[A.MOBILE_SESSION_KEY] = admin_id
print("Admin no marca:", "solo para colaboradores" in mob.get("/m/asistencia").get_data(as_text=True))
