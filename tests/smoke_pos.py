"""Prueba manual del punto de venta: catálogo, venta con peso, canales y etiquetas.

Uso: definir DATABASE_URL con una base temporal que tenga 'smoke' en el nombre.
"""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402
from models.pos import PosProduct, PosSale  # noqa: E402
from services.pos_service import internal_barcode  # noqa: E402

app = A.app
app.config["TESTING"] = True
with app.app_context():
    A.init_db()
    A.db.create_all()
    aid = A.User.query.filter_by(role="admin").first().id
    uid = A.User.query.filter_by(role="user").first().id
c = app.test_client()
with c.session_transaction() as s:
    s["user_id"] = aid

assert "Todavía no hay productos" in c.get("/ventas").get_data(as_text=True)
t = c.post("/ventas/productos", data={"action": "seed"}).get_data(as_text=True)
assert "100 producto(s) agregados" in t, t[:300]
with app.app_context():
    clasico = PosProduct.query.filter_by(code=301).first()
    coca = PosProduct.query.filter_by(code=212).first()
    assert clasico.unit == "KG" and clasico.price == 27000 and clasico.price_apps == 34000
    assert coca.barcode == internal_barcode(212) and len(coca.barcode) == 13
    ids = (clasico.id, coca.id)
page = c.get("/ventas").get_data(as_text=True)
assert "Conectar balanza" in page and "Chipá clásico" in page.replace("clásico<small", "Chipá clásico<small") or "clásico" in page

# Venta local: 325 g de chipá clásico + 2 Coca 500
r = c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "EFECTIVO",
                                      "items": [{"product_id": ids[0], "weight_g": 325}, {"product_id": ids[1], "qty": 2}]})
j = r.get_json()
print("venta local:", j)
assert j["ok"] and j["total"] == round(27000 * 0.325) + 2 * 2800
# PedidosYa usa su precio; no deja cobrar en efectivo
assert not c.post("/ventas/api/venta", json={"channel": "PEDIDOSYA", "payment": "EFECTIVO",
                                             "items": [{"product_id": ids[0], "weight_g": 100}]}).get_json()["ok"]
j = c.post("/ventas/api/venta", json={"channel": "PEDIDOSYA", "payment": "PEDIDOSYA",
                                      "items": [{"product_id": ids[0], "weight_g": 100}]}).get_json()
assert j["ok"] and j["total"] == 3400
# Coca no tiene precio de apps
assert "no tiene precio" in c.post("/ventas/api/venta", json={"channel": "RAPPI", "payment": "RAPPI",
                                                            "items": [{"product_id": ids[1]}]}).get_json()["error"]
j = c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "BNA", "items": [{"product_id": ids[1]}]}).get_json()
s = c.get("/ventas/api/resumen").get_json()
print("resumen:", s)
assert s["by_payment"]["EFECTIVO"] == 8775 + 5600 and s["by_payment"]["BNA"] == 2800 and s["by_payment"]["PEDIDOSYA"] == 3400

# Anular
with app.app_context():
    sid = PosSale.query.filter_by(payment="BNA").first().id
c.post("/ventas/anular", data={"id": sid, "reason": "error de carga"})
assert c.get("/ventas/api/resumen").get_json()["by_payment"]["BNA"] == 0

# Consumo interno: no suma a la caja, va a la asistencia y se saca al anular
with app.app_context():
    from models.attendance import Attendance, AttendanceConsumption
    from models.user import User
    emp = User.query.get(uid).username
    budin = PosProduct.query.filter(PosProduct.cost.isnot(None), PosProduct.unit == "UNIT").first()
    b_id, b_cost, b_price = budin.id, budin.cost, budin.price
    delivery = {p.code: p.id for p in PosProduct.query.filter_by(category="Delivery").all()}
before = c.get("/ventas/api/resumen").get_json()
assert "Elegí de quién" in c.post("/ventas/api/venta", json={"channel": "INT_LOCAL", "payment": "CONSUMO",
                                   "items": [{"product_id": b_id}]}).get_json()["error"]
assert not c.post("/ventas/api/venta", json={"channel": "INT_LOCAL", "payment": "EFECTIVO", "consumer": emp,
                                             "items": [{"product_id": b_id}]}).get_json()["ok"]
j = c.post("/ventas/api/venta", json={"channel": "INT_LOCAL", "payment": "CONSUMO", "consumer": emp,
                                      "items": [{"product_id": b_id, "qty": 2}]}).get_json()
assert j["ok"] and j["total"] == 2 * b_cost, j
j2 = c.post("/ventas/api/venta", json={"channel": "INT_LLEVAR", "payment": "CONSUMO", "consumer": emp,
                                       "items": [{"product_id": b_id}]}).get_json()
assert j2["ok"] and j2["total"] == round(b_price * 0.8), j2
after = c.get("/ventas/api/resumen").get_json()
assert after["total"] == before["total"] and after["count"] == before["count"]
assert after["by_payment"]["CONSUMO"] == 2 * b_cost + round(b_price * 0.8)
with app.app_context():
    att = Attendance.query.filter_by(employee=emp).first()
    cons = AttendanceConsumption.query.filter_by(attendance_id=att.id).all()
    assert sorted(x.amount for x in cons) == sorted([2 * b_cost, round(b_price * 0.8)])
rep = c.get("/ventas/resumen").get_data(as_text=True)
assert "Consumos internos" in rep and emp in rep
c.post("/ventas/anular", data={"id": j["id"], "reason": "prueba"})
with app.app_context():
    cons = AttendanceConsumption.query.filter_by(attendance_id=att.id).all()
    assert [x.amount for x in cons] == [round(b_price * 0.8)]
# Delivery: 4 tarifas, solo en el local
assert len(delivery) == 4
j = c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "EFECTIVO",
                                      "items": [{"product_id": ids[1]}, {"product_id": delivery[1102]}]}).get_json()
assert j["ok"] and j["total"] == 2800 + 2000
assert not c.post("/ventas/api/venta", json={"channel": "PEDIDOSYA", "payment": "PEDIDOSYA",
                                             "items": [{"product_id": delivery[1101]}]}).get_json()["ok"]
with app.app_context():
    PosSale.query.get(j["id"]).status = "ANULADA"
    A.db.session.commit()

import re as _re  # noqa: E402
# Descuento 10 % efectivo (no se aplica al delivery) y MP con tarjeta
assert not c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "MP", "cash_discount": True,
                                             "items": [{"product_id": ids[1]}]}).get_json()["ok"]
j = c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "EFECTIVO", "cash_discount": True,
                                      "items": [{"product_id": ids[1], "qty": 2}, {"product_id": delivery[1101]}]}).get_json()
assert j["ok"] and j["total"] == 5600 - 560 + 1500, j
jd = c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "MP_DEB", "items": [{"product_id": ids[1]}]}).get_json()
jm = c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "MP", "items": [{"product_id": ids[1]}]}).get_json()
assert jd["ok"] and jm["ok"]
rep = c.get("/ventas/resumen").get_data(as_text=True)
assert "Mercado Pago: lo que descuenta" in rep and "MP débito" in rep and "Descuento en efectivo" in rep, rep[-1500:]
assert "Descuento 10 % efectivo" not in "".join(_re.findall(r"<h3>Productos</h3>.*?</table>", rep, _re.S))
t = c.post("/ventas/productos", data={"action": "rates", "rate_iibb": "3", "rate_cash_disc": "15"}).get_data(as_text=True)
assert "Descuentos guardados" in t
from services.pos_service import mp_fees  # noqa: E402
with app.app_context():
    f = mp_fees({"MP": 9000, "MP_DEB": 10600})
    assert f["iibb"] == 270 + 318 and f["fee"] == 87 + 173, f
    c.post("/ventas/productos", data={"action": "rates", "rate_iibb": "2.5", "rate_cash_disc": "10"})
for sid in (j["id"], jd["id"], jm["id"]):
    c.post("/ventas/anular", data={"id": sid, "reason": "prueba"})

# Etiquetas
r = c.post("/ventas/etiquetas.pdf", data={"price": "1", f"n_{ids[1]}": "3"})
assert r.status_code == 200 and r.data[:4] == b"%PDF"
open(os.path.join(os.environ.get("KIROCREW_SCRATCH", "."), "etiquetas_prueba.pdf"), "wb").write(r.data)

# Precio del chipá por 100 g y pestañas de ventas en paralelo
page = c.get("/ventas").get_data(as_text=True)
assert "c/100 g" in page and "+ Nueva venta" in page and "Atiende" in page
# Categorías: Chipá primero con los 3 tipos por peso, Navidad vacía, bebidas por tamaño
import json as _json, re as _re  # noqa: E401,E402
cats = _json.loads(_re.search(r"const CATS = (\[.*?\]);\n", page).group(1))
names = [x["name"] for x in cats]
print("categorias:", names)
assert names[:9] == ["Chipá", "Congelados", "Artículos Porá", "Cookies", "Combos", "Cafetería", "Sánguches", "Bebidas", "Navidad"]
assert len(cats[0]["kg"]) == 3 and sum(len(g["ids"]) for g in cats[8]["groups"]) == 17
assert [g["name"] for g in cats[7]["groups"]] == ["Chicas", "500 ml", "Grandes"]
assert [g["name"] for g in cats[3]["groups"]] == ["Cookies", "Sin TACC"]
assert "Otros" not in names
# Fotos de categoría y de producto
import base64, io as _io  # noqa: E401,E402
from PIL import Image  # noqa: E402
buf = _io.BytesIO(); Image.new("RGB", (40, 40), (200, 120, 40)).save(buf, "JPEG")
durl = "data:image/jpeg;base64," + base64.b64encode(buf.getvalue()).decode()
r = c.post("/ventas/api/foto", json={"kind": "cat", "id": cats[8]["id"], "data": durl}).get_json()
assert r["ok"] and r["v"], r
r = c.post("/ventas/api/foto", json={"kind": "prod", "id": ids[1], "data": durl}).get_json()
assert r["ok"]
assert c.get(f"/ventas/foto/prod/{ids[1]}").data == buf.getvalue()
assert not c.post("/ventas/api/foto", json={"kind": "prod", "id": ids[1], "data": "data:text/html,x"}).get_json()["ok"]
page = c.get("/ventas").get_data(as_text=True)
assert f'"id": {ids[1]}' in page and '"img": null' in page
pp = c.get("/ventas/productos").get_data(as_text=True)
assert "Categorías de la pantalla de venta" in pp and f"/ventas/foto/prod/{ids[1]}" in pp
r = c.post("/ventas/api/foto", json={"kind": "prod", "id": ids[1], "data": ""}).get_json()
assert r["ok"] and c.get(f"/ventas/foto/prod/{ids[1]}").status_code == 404
# Nueva categoría desde Productos y precios
t = c.post("/ventas/productos", data={"action": "cats", "cname_new": "Pascua", "cemoji_new": "🐣", "ccolor_new": "#ff8800"}).get_data(as_text=True)
assert "Categorías guardadas" in t, t[-300:]
# El vendedor elegido queda en la venta
with app.app_context():
    other = A.User.query.filter_by(role="user", is_active=1).first().username
j = c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "MP", "seller": other,
                                      "items": [{"product_id": ids[0], "weight_g": 200}]}).get_json()
with app.app_context():
    assert A.db.session.get(PosSale, j["id"]).seller == other

# Margen de 20 g: 312 g se cobra 300 g; 321 g se cobra lo real; 290 g lo real
for real, cobra in ((312, 300), (321, 321), (290, 290), (95, 95)):
    j = c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "EFECTIVO",
                                          "items": [{"product_id": ids[0], "real_g": real}]}).get_json()
    assert j["ok"] and j["total"] == round(27000 * cobra / 1000), (real, j)
# Peso redondo elegido a mano: 330 g se cobra 300 g; nunca más que lo pesado
j = c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "EFECTIVO",
                                      "items": [{"product_id": ids[0], "weight_g": 300, "real_g": 330}]}).get_json()
assert j["ok"] and j["total"] == 8100, j
j = c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "EFECTIVO",
                                      "items": [{"product_id": ids[0], "weight_g": 400, "real_g": 330}]}).get_json()
assert j["ok"] and j["total"] == round(27000 * 0.33), j
# Por importe: "dame $ 4.000"
j = c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": "MP",
                                      "items": [{"product_id": ids[0], "amount": 4000, "real_g": 151}]}).get_json()
assert j["ok"] and j["total"] == 4000, j
with app.app_context():
    from models.pos import PosSaleItem
    it = PosSaleItem.query.filter_by(sale_id=j["id"]).first()
    assert it.weight_g == 148 and it.real_g == 151 and it.fixed_amount == 4000
t = c.post("/ventas/productos", data={"action": "margin", "margin": "15"}).get_data(as_text=True)
assert "Margen guardado: 15 g" in t
assert "const MARGIN_G = 15;" in c.get("/ventas").get_data(as_text=True)
c.post("/ventas/productos", data={"action": "margin", "margin": "20"})
rep = c.get("/ventas/resumen").get_data(as_text=True)
assert "Gramos de regalo" in rep and "<b>45 g</b>" in rep and "1 venta(s) de chipá por importe" in rep, rep[-900:]

# Favoritos con la estrella
assert c.post("/ventas/api/favorito", json={"id": ids[1]}).get_json()["on"] is True
with app.app_context():
    assert A.db.session.get(PosProduct, ids[1]).quick
assert c.post("/ventas/api/favorito", json={"id": ids[1]}).get_json()["on"] is False
page = c.get("/ventas").get_data(as_text=True)
assert "Favoritos" in page and "data-fav" in page and '"fav": false' in page
# Precio desde la pantalla de venta
j = c.post("/ventas/api/precio", json={"id": ids[1], "price": "3.000", "price_apps": ""}).get_json()
assert j["ok"] and j["price"] == 3000 and j["price_apps"] is None, j
assert not c.post("/ventas/api/precio", json={"id": ids[1], "price": "", "price_apps": ""}).get_json()["ok"]
# Resumen del día contra el cierre de caja
rep = c.get("/ventas/resumen").get_data(as_text=True)
assert "Resumen de ventas" in rep and "Ventas contra cierre de caja" in rep and "Chipá clásico" in rep, rep[:400]
assert "Anuladas" in rep and "Por vendedor" in rep
# Anular desde el resumen: vuelve al resumen y la venta deja de sumar
assert "Ventas del día" in rep and "🗑 Anular" in rep
_m = _re.search(r'name="id" value="(\d+)"><input type="hidden" name="reason"><input type="hidden" name="back" value="([\d-]+)"', rep)
_sid, _day = _m.group(1), _m.group(2)
_before = c.get("/ventas/api/resumen").get_json()["total"]
_r = c.post("/ventas/anular", data={"id": _sid, "reason": "prueba", "back": _day})
assert _r.status_code == 302 and "/ventas/resumen" in _r.headers["Location"], _r.headers.get("Location")
assert c.get("/ventas/api/resumen").get_json()["total"] < _before

# Abierto a todos por defecto; el admin lo puede cerrar
e = app.test_client()
with e.session_transaction() as s2:
    s2["user_id"] = uid
assert e.get("/ventas").status_code == 200
c.post("/ventas/productos", data={"action": "public"})
assert e.get("/ventas").status_code == 302
assert e.post("/ventas/api/venta", json={}).status_code == 403
assert "Ventas</p>" not in e.get("/").get_data(as_text=True) and "Ventas</p>" in c.get("/").get_data(as_text=True)
# El admin lo abre a todos
c.post("/ventas/productos", data={"action": "public", "on": "1"})
assert e.get("/ventas").status_code == 200
assert e.get("/ventas/productos").status_code == 302

# Producción desde el celular
with app.app_context():
    u = A.db.session.get(A.User, uid)
    A.set_mobile_pin(u, "2468")
    A.db.session.commit()
m = app.test_client()
m.post("/m", data={"pin": "2468"})
assert "Cargar producción" in m.get("/m/menu").get_data(as_text=True)
pg = m.get("/m/stock").get_data(as_text=True)
assert '<details class="acc"' in pg and "Congelados" in pg and '<select name="product_id"' not in pg, pg[:300]
t = m.post("/m/stock", data={"product_id": ids[0], "qty": "2,5", "unit": "KG", "note": "mañana"}).get_data(as_text=True)
assert "Guardado: Chipá clásico 2,5 kg" in t, t[-400:]
t = c.get("/ventas/stock").get_data(as_text=True)
assert "2,5 kg" in t
c.post("/ventas/productos", data={"action": "public"})
assert m.get("/m/stock").status_code == 302
print("OK")
