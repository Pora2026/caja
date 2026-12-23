"""Prueba manual del aviso push. Usar una base temporal con 'smoke' en el nombre."""
import base64
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402
from cryptography.hazmat.primitives import serialization  # noqa: E402
from py_vapid import Vapid  # noqa: E402

app = A.app
app.config["TESTING"] = True


def check(label, ok):
    print(("OK   " if ok else "FALLA") + " " + label)


with app.app_context():
    A.init_db()
    admin = A.User.query.filter_by(role="admin").first()
    emp = A.User.query.filter_by(role="user", is_active=1).first()
    aid, eid = admin.id, emp.id

adm = app.test_client()
with adm.session_transaction() as s:
    s["m_user_id"] = aid
me = app.test_client()
with me.session_transaction() as s:
    s["m_user_id"] = eid

sw = adm.get("/m/sw.js")
check("Service worker se sirve", sw.status_code == 200 and b"showNotification" in sw.data and "javascript" in sw.mimetype)
key = adm.get("/m/push/key").get_json()["key"]
check("Clave publica de 65 bytes", len(base64.urlsafe_b64decode(key + "=" * (-len(key) % 4))) == 65)
check("La clave no cambia", adm.get("/m/push/key").get_json()["key"] == key)
check("Empleado no pide la clave", me.get("/m/push/key").status_code == 403)

with app.app_context():
    from services.push_service import get_keys

    priv, pub = get_keys()
    v = Vapid.from_string(priv)
    derived = v.public_key.public_bytes(serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint)
    check("La privada coincide con la publica", base64.urlsafe_b64encode(derived).rstrip(b"=").decode() == pub)

sub = {"endpoint": "https://fcm.googleapis.com/fcm/send/abc", "keys": {"p256dh": "BBBB", "auth": "AAAA"}}
check("Admin se suscribe", adm.post("/m/push/subscribe", json=sub).get_json() == {"ok": True})
check("Suscripcion invalida se rechaza", adm.post("/m/push/subscribe", json={"endpoint": "http://x"}).status_code == 400)
check("Empleado no se suscribe", me.post("/m/push/subscribe", json=sub).status_code == 403)

r = me.post("/m/adelantos/nuevo", data={"amount": "15000", "req_date": "2026-12-26", "reason": "x"})
check("Adelanto se registra con push configurado", "Solicitud enviada" in r.get_data(as_text=True))
menu = adm.get("/m/menu").get_data(as_text=True)
check("Menu admin muestra pendientes y boton de avisos", "1 pendientes" in menu and "push-btn" in menu)
check("Menu empleado sin boton de avisos", "push-btn" not in me.get("/m/menu").get_data(as_text=True))
