"""Prueba manual de punta a punta de la asistencia nueva (no la corre unittest).

Uso, con una base temporal (nunca la real):
    set DATABASE_URL=sqlite:///C:/temp/smoke.db
    python tests/smoke_asistencia_rapida.py
"""
import os
import re
import sys
import time
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definí DATABASE_URL apuntando a una base temporal con 'smoke' en el nombre.")

import app as A  # noqa: E402
from services.attendance_quick_service import local_today, qr_token, week_monday  # noqa: E402

app = A.app
app.config["TESTING"] = True


def find(pattern, text, default="(no encontrado)"):
    m = re.search(pattern, text)
    return m.group(0) if m else default


def check(label, ok):
    print(("OK   " if ok else "FALLA") + " " + label)


with app.app_context():
    A.init_db()
    db = A.db
    A.AttendanceMark.__table__.drop(bind=db.engine, checkfirst=True)  # simula Render
    users = A.User.query.filter_by(role="user", is_active=1).all()
    admin = A.User.query.filter_by(role="admin").first()
    A.set_mobile_pin(users[1], "4321")
    db.session.commit()
    emp_id, emp_name = users[0].id, users[0].username
    pin_name = users[1].username
    third_name = users[2].username
    admin_id = admin.id
today = local_today()
monday = week_monday(today)

pc = app.test_client()
with pc.session_transaction() as s:
    s["user_id"] = admin_id

# 1) Horarios por día: todos cortado A; el primero corrido temprano solo el miércoles.
html = pc.get(f"/asistencia/horarios?week={monday}").get_data(as_text=True)
check("Horarios: grilla por día", "Temprano" in html and "Copiar semana anterior" in html)
data = {"action": "save", "week": monday.isoformat()}
for name in re.findall(r'name="(p_[^"]+)"', html):
    data[name] = "CORTADO_A"
wed = monday + timedelta(days=2)
data[f"p_{emp_id}_{wed.isoformat()}"] = "CORRIDO"
data[f"early_{emp_id}"] = "1"
r = pc.post("/asistencia/horarios", data=data, follow_redirects=True)
check("Horarios: guardado", "Horarios guardados" in r.get_data(as_text=True))
with app.app_context():
    s_wed = A.attendance_service.weekly_schedule_for_user_day(emp_id, wed)
    s_mon = A.attendance_service.weekly_schedule_for_user_day(emp_id, monday)
    s_other = A.attendance_service.weekly_schedule_for_user_day(users[1].id, wed)
check(f"Miércoles corrido temprano 07:25-16:35 (={s_wed.morning_in}-{s_wed.morning_out})",
      (s_wed.morning_in, s_wed.morning_out) == ("07:25", "16:35"))
check(f"Lunes cortado temprano 07:25-12:00 / 15:55 (={s_mon.morning_in}-{s_mon.morning_out} / {s_mon.afternoon_in})",
      (s_mon.morning_in, s_mon.morning_out, s_mon.afternoon_in) == ("07:25", "12:00", "15:55"))
check("Otro empleado no cambió", (s_other.layout, s_other.morning_out) == ("CORTADO", "12:30"))

# 2) Carga semanal: confirmar todo, una inasistencia hoy.
html = pc.get("/asistencia/semana").get_data(as_text=True)
fields = set(re.findall(r'name="(c_[^"]+)"', html))
data = {"action": "save_week"}
data.update({f: "OK" for f in fields})
key = A.attendance_service.emp_key(pin_name)
data[f"c_{key}_{today.isoformat()}"] = "Inasistencia"
r = pc.post("/asistencia/semana", data=data, follow_redirects=True)
check("Carga semanal guardada: " + find(r"Semana guardada[^<]*", r.get_data(as_text=True)), r.status_code == 200)

with app.app_context():
    row = A.Attendance.query.filter_by(employee=emp_name, day=today).first()
    row.morning_in = row.morning_out = row.afternoon_in = row.afternoon_out = None
    db.session.commit()

# 3) Celular sin QR: no deja marcar.
mob = app.test_client()
with mob.session_transaction() as s:
    s[A.MOBILE_SESSION_KEY] = emp_id
text = mob.get("/m/asistencia").get_data(as_text=True)
check("Celular sin QR pide escanear", "escaneá el QR" in text)
r = mob.post("/m/asistencia", data={"slot": "morning_in"}, follow_redirects=True)
check("Celular sin QR no guarda", "Escaneá el QR" in r.get_data(as_text=True))

# 4) Pantalla QR y escaneo.
r = pc.get("/asistencia/qr")
check("Pantalla QR", r.status_code == 200 and "Escaneá con el celular" in r.get_data(as_text=True))
svg = pc.get("/asistencia/qr/svg")
check("QR en SVG", svg.status_code == 200 and b"<svg" in svg.data)
anon = app.test_client()
check("QR sin sesión ni clave no se muestra", anon.get("/asistencia/qr/svg").status_code == 403)
token = qr_token(app.config["SECRET_KEY"], time.time())
mob.get(f"/m/qr/{token}")
text = mob.get("/m/asistencia").get_data(as_text=True)
slot = re.search(r'name="slot" value="([^"]+)"', text)
check("Con QR aparece el botón: " + find(r"Marcar [a-zñ ]+", text), bool(slot))
text = mob.post("/m/asistencia", data={"slot": slot.group(1)}, follow_redirects=True).get_data(as_text=True)
check("Marca con QR: " + find(r"Listo:[^<]*", text), "Listo:" in text)
check("El QR se usa una sola vez", "escaneá el QR" in text)
check("QR vencido rechazado", "venció" in mob.get("/m/qr/123.abc", follow_redirects=True).get_data(as_text=True))

# 5) PIN en la PC.
r = pc.post("/asistencia/qr/pin", data={"pin": "0000"}, follow_redirects=True)
check("PIN incorrecto", "PIN incorrecto" in r.get_data(as_text=True))
with app.app_context():
    row = A.Attendance.query.filter_by(employee=pin_name, day=today).first()
    row.novelty = None
    db.session.commit()
r = pc.post("/asistencia/qr/pin", data={"pin": "4321"}, follow_redirects=True)
text = r.get_data(as_text=True)
check("PIN correcto marca: " + find(rf"{pin_name}: [^<]*", text), f"{pin_name}:" in text)
with app.app_context():
    marks = A.AttendanceMark.query.order_by(A.AttendanceMark.id).all()
check("Marcas guardadas con origen: " + ", ".join(m.source for m in marks),
      [m.source for m in marks] == ["QR", "PC_PIN"])

# 6) Vistas de control.
text = pc.get("/asistencia/semana").get_data(as_text=True)
check("Semana muestra marcas y manuales", "📱" in text and "manual" in text)
text = pc.get("/asistencia/quincena").get_data(as_text=True)
check("Quincena: " + find(r"Quincena del [^<]*", text), "Hs a pagar" in text)
text = mob.get("/m/mis-horas").get_data(as_text=True)
check("Mis horas: " + find(r"Total confirmado: [0-9:]+", text), "Total confirmado" in text)

# 7) Vista por día: "Ver" guarda antes de abrir el detalle.
html = pc.get(f"/asistencia?d={today}").get_data(as_text=True)
k0 = A.attendance_service.emp_key(third_name)
data = {"action": "save_times", "d": today.isoformat(), "goto_detail": third_name}
for name, value in re.findall(r'name="([a-z0-9_]+_(?:mi|mo|ai|ao))" value="([^"]*)"', html):
    data[name] = value
data[f"{k0}_mi"] = "08:07"
r = pc.post("/asistencia", data=data)
with app.app_context():
    row = A.Attendance.query.filter_by(employee=third_name, day=today).first()
check(f"Ver guarda y abre detalle (entrada={row.morning_in})",
      "/asistencia/detalle" in (r.headers.get("Location") or "") and row.morning_in == "08:07")

# 8) Feriado común en la vista por día.
text = pc.get(f"/asistencia?d={today}").get_data(as_text=True)
check("Opción feriado común", "Feriado común: medio turno, paga normal" in text)
