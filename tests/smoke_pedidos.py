"""Prueba manual de pedidos por encargo: seña, recordatorio, entrega con saldo y cancelación.

Uso: definir DATABASE_URL con una base temporal que tenga 'smoke' en el nombre.
"""
import json
import os
import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402
from models.orders import PosOrder, PosOrderReminder  # noqa: E402
from models.pos import PosProduct  # noqa: E402
from services.attendance_quick_service import local_now  # noqa: E402

app = A.app
app.config["TESTING"] = True
with app.app_context():
    A.init_db()
    A.db.create_all()
    aid = A.User.query.filter_by(role="admin").first().id
c = app.test_client()
with c.session_transaction() as s:
    s["user_id"] = aid
c.post("/ventas/productos", data={"action": "seed"})
with app.app_context():
    pan = PosProduct.query.filter_by(code=1001).first()        # pan dulce Nutella $ 9.000
    chipa = PosProduct.query.filter_by(code=301).first()       # chipá clásico $ 27.000 el kg
    pan_id, chipa_id = pan.id, chipa.id

page = c.get("/ventas/pedidos").get_data(as_text=True)
assert "Nuevo pedido" in page and "RECORDATORIO DE PEDIDO" in page
when = (local_now() + timedelta(days=2)).replace(hour=11, minute=0)
past = (local_now() - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M")
items = [{"product_id": pan_id, "qty": 2}, {"product_id": chipa_id, "qty": 0.5}]
t = c.post("/ventas/pedidos", data={"action": "new", "customer": "Ana", "phone": "266 494-3616",
                                    "deliver_at": when.strftime("%Y-%m-%dT%H:%M"), "items": json.dumps(items),
                                    "pay_mode": "SENA", "paid": "", "payment": "MP_TRANSF",
                                    "pre": ["day_before"], "rem": [past], "notes": "con moño"}).get_data(as_text=True)
assert "Pedido #1 guardado" in t and "$ 15.750" in t, t[:600]   # 18.000 + 13.500 = 31.500 -> seña 50 %
assert "MP transferencia" in t
s = c.get("/ventas/api/resumen").get_json()
assert s["by_payment"]["MP_TRANSF"] == 15750 and s["total"] == 15750, s
# Recordatorio vencido: lo devuelve la API, se pospone y se marca listo
j = c.get("/ventas/api/recordatorios").get_json()
assert len(j["items"]) == 1 and j["items"][0]["customer"] == "Ana" and j["items"][0]["balance"] == 15750, j
rid = j["items"][0]["id"]
c.post(f"/ventas/api/recordatorios/{rid}", json={"action": "15"})
assert c.get("/ventas/api/recordatorios").get_json()["items"] == []
with app.app_context():
    assert PosOrderReminder.query.count() == 2
    r = A.db.session.get(PosOrderReminder, rid)
    r.remind_at = local_now() - timedelta(minutes=1)
    A.db.session.commit()
c.post(f"/ventas/api/recordatorios/{rid}", json={"action": "done"})
assert c.get("/ventas/api/recordatorios").get_json()["items"] == []
assert "Ventas" in c.get("/ventas").get_data(as_text=True) and "Pedidos (1)" in c.get("/ventas").get_data(as_text=True)
# Entrega: cobra el saldo
t = c.post("/ventas/pedidos", data={"action": "deliver", "id": "1", "payment": "EFECTIVO"}).get_data(as_text=True)
assert "Saldo cobrado: $ 15.750" in t, t[:600]
s = c.get("/ventas/api/resumen").get_json()
assert s["by_payment"]["EFECTIVO"] == 15750 and s["total"] == 31500
rep = c.get("/ventas/resumen").get_data(as_text=True)
assert "Señas y saldos de pedidos" in rep and "$ 31.500" in rep
# Con envío: suma el delivery y pide la dirección
with app.app_context():
    dlv = PosProduct.query.filter_by(code=1103).first().id   # 11 a 15 min, $ 2.500
base = {"action": "new", "customer": "Eva", "deliver_at": when.strftime("%Y-%m-%dT%H:%M"),
        "items": json.dumps([{"product_id": pan_id, "qty": 1}]), "pay_mode": "TOTAL", "payment": "MP",
        "shipping": "ENVIO", "delivery_id": str(dlv)}
assert "Falta la dirección" in c.post("/ventas/pedidos", data=base).get_data(as_text=True)
t = c.post("/ventas/pedidos", data=dict(base, address="Belgrano 123")).get_data(as_text=True)
assert "Cobrado ahora: $ 11.500" in t and "Envío a Belgrano 123 (Delivery 11 a 15 min, $ 2.500)" in t, t[:800]
assert "Retira en el local" in t
with app.app_context():
    eva = PosOrder.query.filter_by(customer="Eva").first()
    eva_id = eva.id
c.post("/ventas/pedidos", data={"action": "cancel", "id": str(eva_id), "refund": "1"})
# Pago total y cancelación con devolución
t = c.post("/ventas/pedidos", data={"action": "new", "customer": "Luis", "deliver_at": when.strftime("%Y-%m-%dT%H:%M"),
                                    "items": json.dumps([{"product_id": pan_id, "qty": 1}]), "pay_mode": "TOTAL",
                                    "payment": "EFECTIVO"}).get_data(as_text=True)
assert "Cobrado ahora: $ 9.000" in t, t[:600]
with app.app_context():
    lid = PosOrder.query.filter_by(customer="Luis").first().id
c.post("/ventas/pedidos", data={"action": "cancel", "id": str(lid), "refund": "1"})
with app.app_context():
    assert A.db.session.get(PosOrder, lid).status == "CANCELADO"
assert c.get("/ventas/api/resumen").get_json()["total"] == 31500
# Errores
t = c.post("/ventas/pedidos", data={"action": "new", "customer": "", "deliver_at": "", "items": "[]"}).get_data(as_text=True)
assert "Error" in t
print("smoke pedidos OK")
