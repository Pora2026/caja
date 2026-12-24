"""Prueba manual: 'Enviar aviso de prueba' informa qué pasó con cada celular.

Uso: definir DATABASE_URL con una base temporal que tenga 'smoke' en el nombre.
"""
import os
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import pywebpush  # noqa: E402

import app as A  # noqa: E402
from services import push_service  # noqa: E402

sent = []


def fake_webpush(subscription_info, vapid_claims, **kw):
    sent.append(vapid_claims["sub"])
    if "apple" in subscription_info["endpoint"]:
        raise pywebpush.WebPushException("x", response=SimpleNamespace(status_code=403, text="BadJwtToken"))


pywebpush.webpush = fake_webpush
app = A.app
app.config["TESTING"] = True
with app.app_context():
    A.init_db()
    admin = A.User.query.filter_by(role="admin").first()
    A.set_mobile_pin(admin, "9999")
    A.db.session.commit()
c = app.test_client()
c.post("/m", data={"pin": "9999"})
print(c.post("/m/push/test").get_json())
for ep in ("https://fcm.googleapis.com/x1", "https://web.push.apple.com/x2"):
    c.post("/m/push/subscribe", json={"endpoint": ep, "keys": {"p256dh": "a", "auth": "b"}})
j = c.post("/m/push/test").get_json()
print(j, sent)
assert "Android: ok" in j["msg"] and "iPhone: error 403" in j["msg"]
assert sent and all(s.startswith("https://") for s in sent)
print("OK")
