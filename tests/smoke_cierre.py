"""Prueba manual del cierre de caja desde Ventas: contar, comparar, motivo obligatorio y cierre con lo real.

Uso: definir DATABASE_URL con una base temporal que tenga 'smoke' en el nombre.
"""
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402
from models.caja import CashExpense, Shift, ShiftAudit, ShiftClose  # noqa: E402
from models.pos import PosProduct, PosSale  # noqa: E402
from services.attendance_quick_service import local_today  # noqa: E402

app = A.app
app.config["TESTING"] = True
with app.app_context():
    A.init_db()
    A.db.create_all()
    aid = A.User.query.filter_by(role="admin").first().id
    pato = A.User.query.filter_by(role="user").first().username
c = app.test_client()
with c.session_transaction() as s:
    s["user_id"] = aid
assert "No hay un turno abierto" in c.get("/ventas/cierre").get_data(as_text=True)
c.post("/ventas/productos", data={"action": "seed"})
today = local_today()
with app.app_context():
    coca = PosProduct.query.filter_by(code=212).first().id   # $ 2.800
    sh = Shift(day=today, turn="MORNING", responsible=pato, opening_cash=10000)
    A.db.session.add(sh)
    A.db.session.commit()
    sid = sh.id
    A.db.session.add(CashExpense(shift_id=sid, category="Otros", amount=1000, note="hielo"))
    A.db.session.commit()

def sale(pay, qty, seller):
    j = c.post("/ventas/api/venta", json={"channel": "LOCAL", "payment": pay, "seller": seller,
                                          "items": [{"product_id": coca, "qty": qty}]}).get_json()
    assert j["ok"], j
    with app.app_context():   # a la mañana (10 hs local = 13 UTC)
        s = A.db.session.get(PosSale, j["id"])
        s.created_at = datetime.combine(today, datetime.min.time()) + timedelta(hours=13)
        A.db.session.commit()

sale("EFECTIVO", 10, pato)      # 28.000
sale("MP", 5, pato)             # 14.000
sale("MP_TRANSF", 1, "Bernardo")  # 2.800
sale("BNA", 1, "Bernardo")      # 2.800

assert c.get("/ventas/cierre").status_code == 302
p = c.get(f"/caja/shift/{sid}/cierre").get_data(as_text=True)
assert "Efectivo total que hay en la caja" in p and f"<option selected>{pato}</option>" in p, p[:500]
assert "hielo" in p   # egresos del turno a la vista
assert "Debería haber" not in p   # cierre ciego
# Efectivo: debería haber 10.000 + 28.000 - 1.000 = 37.000. Contamos 36.000 (falta 1.000 = 3,6 % -> amarillo)
form = {"action": "compare", "closer": pato, "cash_total": "36000", "cash_final": "12000",
        "r_MP": "16800", "r_BNA": "2800", "r_PEDIDOSYA": "0", "r_RAPPI": "0", "apps_orders": ""}
p = c.post(f"/caja/shift/{sid}/cierre", data=form).get_data(as_text=True)
assert "Debería haber" in p and "$ 37.000" in p and "$ 36.000" in p and 'class="warn"' in p, p[-3000:]
assert "$ 24.000" in p   # se retira 36.000 - 12.000
# MP real 10.000 (falta 6.800 de 16.800 = 40 %) -> rojo, motivo obligatorio
form2 = dict(form, r_MP="10000", action="close")
p = c.post(f"/caja/shift/{sid}/cierre", data=form2).get_data(as_text=True)
assert "Escribí el motivo" in p and 'class="bad"' in p
with app.app_context():
    assert A.db.session.get(Shift, sid).status == "OPEN"
# Volver a contar conserva lo cargado
p = c.post(f"/caja/shift/{sid}/cierre", data=dict(form2, action="back")).get_data(as_text=True)
assert "Efectivo total" in p and 'value="12000"' in p and 'value="36000"' in p
p = c.post(f"/caja/shift/{sid}/cierre", data=dict(form2, why_MP="un QR fue a otra cuenta", why_EFECTIVO="vuelto")).get_data(as_text=True)
assert "Turno cerrado" in p and "wa.me" in p and "un QR fue a otra cuenta" in p, p[-2000:]
with app.app_context():
    s = A.db.session.get(Shift, sid)
    cl = ShiftClose.query.filter_by(shift_id=sid).first()
    au = ShiftAudit.query.filter_by(shift_id=sid).first()
    assert s.status == "CLOSED" and s.sales_cash == 24000 and s.sales_mp == 10000 and s.sales_bna == 2800
    assert cl.ending_cash == 12000 and cl.withdrawn_cash == 24000 and cl.difference == -1000 and cl.close_ok == 0
    assert au.closer == pato and au.counted_cash == 36000 and "vuelto" in au.reasons_json
# Ya cerrado: vuelve al turno, salvo en modo prueba (que no guarda nada)
assert c.get(f"/caja/shift/{sid}/cierre").status_code == 302
p = c.get(f"/caja/shift/{sid}/cierre?prueba=1").get_data(as_text=True)
assert "Modo prueba" in p and 'name="prueba" value="1"' in p
p = c.post(f"/caja/shift/{sid}/cierre", data=dict(form2, prueba="1", r_MP="1", why_MP="x", why_EFECTIVO="y")).get_data(as_text=True)
assert "prueba: no se guardó nada" in p, p[-1500:]
with app.app_context():
    assert A.db.session.get(Shift, sid).sales_mp == 10000 and ShiftClose.query.filter_by(shift_id=sid).count() == 1
assert "Probar con el turno" in c.get("/ventas/cierre").get_data(as_text=True)
assert "Cierre de caja" in c.get("/ventas").get_data(as_text=True)
p = c.get(f"/caja/shift/{sid}").get_data(as_text=True)
assert "Descuento MP" in p and 'mp_fee_lbl">-$' in p, p[p.find("Descuento MP"):p.find("Descuento MP") + 200]
print("smoke cierre OK")
