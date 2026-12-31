"""Prueba manual: ingreso, aumentos y valor hora. Usar una base temporal con 'smoke' en el nombre."""
import os
import re
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402

app = A.app
app.config["TESTING"] = True
with app.app_context():
    A.init_db()
    admin = A.User.query.filter_by(role="admin").first()
    users = A.User.query.filter_by(role="user", is_active=1).all()
    aid, uid = admin.id, users[0].id
pc = app.test_client()
with pc.session_transaction() as s:
    s["user_id"] = aid

today = date.today()
data = {"base_rate": "3079", f"hire_{uid}": (today.replace(year=today.year - 2) - timedelta(days=30)).isoformat(),
        f"sup_{uid}": "1", f"years_{uid}": "0"}
pc.post("/asistencia/quincena/valores", data=data)
html = pc.get("/asistencia/quincena").get_data(as_text=True)
print("2 anios + supervisor:", re.findall(r"\$ 3\.[0-9.]+,[0-9]{2}", html)[:3], "(esperado $ 3.768,70)")
pc.post("/asistencia/quincena/valores", data={"action": "raise_add", "raise_date": (today - timedelta(days=60)).isoformat(), "raise_pct": "10"})
html = pc.get("/asistencia/quincena").get_data(as_text=True)
print("con 10% de aumento:", re.findall(r"\$ [0-9.]+,[0-9]{2}", html)[:3], "(esperado $ 4.145,57)")
print("tabla de aumentos:", "10 %" in pc.get("/asistencia/valores").get_data(as_text=True))
