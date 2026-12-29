"""Prueba manual de la calculadora de productos: receta, cuánto se puede hacer y cuánto falta.

Uso: definir DATABASE_URL con una base temporal que tenga 'smoke' en el nombre.
"""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402
from models.pos import PosProduct  # noqa: E402
from models.production import Supply, SupplyCount  # noqa: E402
from services.attendance_quick_service import local_today  # noqa: E402
from services.production_service import ensure_tables, week_start  # noqa: E402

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
    ensure_tables()
    cl = PosProduct.query.filter_by(code=301).first().id
    queso = Supply.query.filter_by(name="Queso").first().id
    fecula = Supply.query.filter_by(name="Fécula de mandioca").first().id
    huevos = Supply.query.filter_by(name="Huevos").first().id
    today = local_today()
    for sid, q in ((queso, 6), (fecula, 20)):   # huevos sin contar
        A.db.session.add(SupplyCount(day=today, week=week_start(today), employee="Pato", supply_id=sid,
                                     supply_name="x", qty=q, unit="KG"))
    A.db.session.commit()

p = c.get("/ventas/calculadora").get_data(as_text=True)
assert "Calculadora de productos" in p and "Todavía no hay recetas" in p
assert "Calculadora de productos" in c.get("/ventas/stock").get_data(as_text=True)
assert "Agregá al menos un insumo" in c.post("/ventas/calculadora", data={"action": "save", "product_id": cl, "yield_qty": "5",
                                                                        "yield_unit": "KG"}).get_data(as_text=True)
# 5 kg de chipá clásico: 1,5 kg queso + 2 kg fécula + 12 huevos
d = {"action": "save", "product_id": cl, "yield_qty": "5", "yield_unit": "KG", "sup": [str(queso), str(fecula), str(huevos), ""],
     "qty": ["1,5", "2", "12", ""]}
p = c.post("/ventas/calculadora", data=d).get_data(as_text=True)
assert "Receta guardada" in p and "falta contar" in p and "Huevos" in p, p[-2000:]
with app.app_context():
    A.db.session.add(SupplyCount(day=today, week=week_start(today), employee="Pato", supply_id=huevos, supply_name="x", qty=30, unit="UNIT"))
    A.db.session.commit()
p = c.get("/ventas/calculadora").get_data(as_text=True)
# queso alcanza 4 veces (20 kg), fécula 10, huevos 2,5 -> 12,5 kg, manda Huevos
assert "12,5 kg" in p and "<td>Huevos</td>" in p, p[p.find("Cuánto puedo"):p.find("Cuánto puedo") + 1500]
p = c.get(f"/ventas/calculadora?want_p={cl}&want_q=10").get_data(as_text=True)
assert "Necesitás" in p and "3 kg" in p and "24 unidades" in p, p[p.find("Necesitás") - 100:p.find("Necesitás") + 1500]
assert "✔ alcanza" in p
p = c.get(f"/ventas/calculadora?want_p={cl}&want_q=20").get_data(as_text=True)
assert "Falta comprar" in p and "18 unidades" in p   # 20 kg = 4 veces = 48 huevos, hay 30
print("smoke recetas OK")
