"""Prueba manual de PORA Mobile por pestañas: merma, conteo semanal y su control en la PC.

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

app = A.app
app.config["TESTING"] = True
with app.app_context():
    A.init_db()
    A.db.create_all()
    aid = A.User.query.filter_by(role="admin").first().id
    uid = A.User.query.filter_by(role="user").first().id

pc = app.test_client()
with pc.session_transaction() as s:
    s["user_id"] = aid
assert "100 producto(s) agregados" in pc.post("/ventas/productos", data={"action": "seed"}).get_data(as_text=True)
with app.app_context():
    clasico = PosProduct.query.filter_by(code=301).first().id

# Admin en el celular: ve las 4 pestañas y lo pendiente
m = app.test_client()
with m.session_transaction() as s:
    s[A.MOBILE_SESSION_KEY] = aid
t = m.get("/m/menu").get_data(as_text=True)
for txt in ("t-inicio", "t-produccion", "t-yo", "t-super", "Merma de hoy", "sin merma: cargá solo si hubo", "Conteo semanal",
            "faltan 14 insumo(s)", "queso, fécula de mandioca, manteca"):
    assert txt in t, txt

# Merma
t = m.get("/m/merma?p=MOSTRADOR").get_data(as_text=True)
assert "No vendido" in t and "Quemado" not in t
assert "Congelados" in t and "Artículos Porá" in t and "Clásicos 1/2kg" in t
assert "Cookie clásica" not in t and "Pebetes" not in t and "Churros" not in t and "Coca-Cola" not in t
with app.app_context():
    cookie = PosProduct.query.filter_by(name="Cookie clásica").first().id
t = m.post("/m/merma", data={"place": "MOSTRADOR", "reason": "Vencido", "product_id": cookie, "qty": "1",
                             "unit": "UNIT"}).get_data(as_text=True)
assert "lo repone el proveedor" in t
t = m.post("/m/merma", data={"place": "HORNO", "reason": "Quemado", "product_id": clasico, "qty": "0,4",
                             "unit": "KG"}).get_data(as_text=True)
assert "Guardado:" in t and "0,4 kg" in t, t[:500]
t = m.post("/m/merma", data={"place": "HORNO", "reason": "No vendido", "product_id": clasico, "qty": "1",
                             "unit": "KG"}).get_data(as_text=True)
assert "Elegí el motivo" in t

# Conteo
with app.app_context():
    from models.production import Supply
    sids = [s.id for s in Supply.query.order_by(Supply.sort).all()]
t = m.post("/m/conteo", data={f"s_{sids[0]}": "12,5", f"s_{sids[1]}": "30"}).get_data(as_text=True)
assert "Guardado: 2 cosa(s)" in t and "contado: 12,5 kg" in t, t[:600]
t = m.post("/m/conteo", data={f"s_{sids[0]}": "11"}).get_data(as_text=True)
assert "contado: 11 kg" in t
t = m.get("/m/menu").get_data(as_text=True)
assert "faltan 12 insumo(s)" in t and "1 carga(s)" in t

# PC
t = pc.get("/ventas/merma").get_data(as_text=True)
assert "Quemado" in t and "0,4 kg" in t
t = pc.get("/ventas/conteo").get_data(as_text=True)
assert "11 kg" in t and "Fécula de mandioca" in t
t = pc.post("/ventas/conteo", data={"action": "supplies", "name_new": "Aceite", "unit_new": "LITRO",
                                    **{f"act_{i}": "1" for i in sids}}).get_data(as_text=True)
assert "Lista guardada" in t and "Aceite" in t
with app.app_context():
    assert Supply.query.filter_by(name="Queso").first().category == "Lácteos y huevos"
    assert Supply.query.filter_by(category="Descartables").count() >= 5
# El celular agrupa por categoría y deja agregar insumos y descartables
t = m.get("/m/conteo").get_data(as_text=True)
assert "🥤 Descartables" in t and "Vasos de café" in t and "Agregar algo que falta" in t
t = m.post("/m/conteo", data={"action": "add", "name": "frutillas", "category": "Frutas y licuados", "unit": "KG"}).get_data(as_text=True)
assert "Agregado: Frutillas (Frutas y licuados)" in t and "🍓 Frutas y licuados" in t, t[-800:]
assert "ya está en la lista" in m.post("/m/conteo", data={"action": "add", "name": "Frutillas", "category": "Otros", "unit": "KG"}).get_data(as_text=True)
with app.app_context():
    fid = Supply.query.filter_by(name="Frutillas").first().id
t = m.post("/m/conteo", data={"action": "count", f"s_{fid}": "3"}).get_data(as_text=True)
assert "Guardado: 1 cosa(s)" in t
# Stock del día: producido - vendido
with app.app_context():
    from models.pos import PosProduct
    cl = PosProduct.query.filter_by(code=301).first().id
m.post("/m/stock", data={"product_id": cl, "qty": "2", "unit": "KG"})
pc.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "EFECTIVO", "items": [{"product_id": cl, "weight_g": 500}]})
t = pc.get("/ventas/stock").get_data(as_text=True)
assert "Stock del día" in t and "<b>1,1 kg</b>" in t, t[t.find("Stock del"):t.find("Stock del") + 1500]
assert "Lo que queda hoy" in m.get("/m/stock").get_data(as_text=True)
assert "Merma" in pc.get("/ventas").get_data(as_text=True)

# Colaborador: sin Producción si el admin cierra Ventas y Stock
pc.post("/ventas/productos", data={"action": "public"})
c = app.test_client()
with c.session_transaction() as s:
    s[A.MOBILE_SESSION_KEY] = uid
t = c.get("/m/menu").get_data(as_text=True)
assert "t-yo" in t and "t-produccion" not in t and "Marcar asistencia" in t
assert c.get("/m/merma").status_code == 302 and c.get("/m/conteo").status_code == 302
print("smoke movil OK")
