"""Prueba manual de la conciliación de PedidosYa: subir el CSV del portal, totales y cruce con Caja.

Uso: definir DATABASE_URL con una base temporal que tenga 'smoke' en el nombre.
"""
import io
import os
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402
from models.apps import AppOrder  # noqa: E402
from models.pos import PosProduct, PosSale  # noqa: E402

HEAD = ("Nombre del local,Nro de pedido,ID de tienda,Tipo de entrega,Forma de pago,Es un pedido Pro,Dirección del restaurante,"
        "Estado del pedido,Fecha del pedido,Aceptado en,Lista para retiro,Repartidor cerca del local,Retirado del local el,"
        "Entregado el,¿Tiene algún reclamo?,Motivo del reclamo,Cancelado el,Motivo de rechazo,Responsable del rechazo,"
        "Total parcial,Tarifa mínima por pedido,Reembolsos a la tienda,Total de cargos al cliente,Impuesto,"
        "Comisión por pago en línea,Descuento financiado por usted,Vale financiado por usted,Comisión,Gastos operativos,"
        "Costes de publicidad,Tarifa por espera,Total de costes de marketing,Detalles de costes de marketing,"
        "Costes de marketing,Tarifa de cancelación evitable,Es pagadero,Ingreso estimado,"
        "Monto en efectivo ya cobrado por el local,Monto adeudado a PedidosYa,Importe de pago,"
        "Descuento financiado por PedidosYa,Cupón financiado por PedidosYa,Descuento total,Total del cupón,"
        "Importe de impuestos,Artículos del pedido")


def row(no, when, pay, gross, tax, online, disc, comm, ads, net, cash, owed, payout, items, status="Entregado"):
    vals = ["Pora", no, "1", "Delivery de PedidosYa", pay, "No", "x", status, when, when, "", "", "", "", "No", "", "", "", "",
            gross, "0,00", "0,00", "0,00", tax, online, disc, "0,00", comm, "0,00", ads, "0,00", "0,00", "", "0,00", "0,00",
            "", net, cash, owed, payout, "0,00", "0,00", disc, "0,00", "0,00", items]
    return ",".join(f'"{v}"' for v in vals)


CSV = "\n".join([HEAD,
                 row("900001", "2026-12-28 08:51", "Pago online", "17.000,00", "1.557,18", "460,13", "3.500,00", "1.955,00",
                     "5.000,00", "4.527,69", "0,00", "0,00", "4.527,69", "5 Chipá surtido x100gr."),
                 row("900002", "2026-12-28 09:59", "Efectivo", "10.200,00", "492,66", "0,00", "0,00", "2.346,00",
                     "0,00", "7.361,34", "10.200,00", "2.838,66", "0,00", "3 Chipá surtido x100gr."),
                 row("900003", "2026-12-28 10:30", "Pago online", "5.000,00", "0,00", "0,00", "0,00", "0,00",
                     "0,00", "0,00", "0,00", "0,00", "0,00", "1 Licuado", status="Cancelado")]).encode("utf-8")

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
with app.app_context():   # una venta de PedidosYa en Caja de $ 17.000 (pedido 900001) y otra que no está en el reporte
    for total, hh in ((17000, 11), (3400, 15)):
        A.db.session.add(PosSale(day=datetime(2026, 12, 28).date(), seller="Pato", channel="PEDIDOSYA",
                                 payment="PEDIDOSYA", total=total, created_at=datetime(2026, 12, 28, hh, 55)))
    A.db.session.commit()

assert "Subir reporte" in c.get("/ventas/pedidosya").get_data(as_text=True)
t = c.post("/ventas/pedidosya", data={"file": (io.BytesIO(b"a,b\n1,2"), "x.csv")},
           content_type="multipart/form-data").get_data(as_text=True)
assert "No parece el reporte" in t
t = c.post("/ventas/pedidosya", data={"file": (io.BytesIO(CSV), "orderDetails.csv")},
           content_type="multipart/form-data").get_data(as_text=True)
assert "3 pedido(s) nuevos" in t, t[:800]
assert "$ 27.200" in t and "Vendido (2 pedidos)" in t          # sin el cancelado
assert "$ 11.889" in t and "Te queda: 43.7 % de lo vendido" in t
assert "te deposita <b>$ 1.689</b>" in t, t[t.find("deposita") - 50:t.find("deposita") + 200]   # 4.527,69 - 2.838,66
assert "1 pedido(s) del reporte no están cargados" in t and "1 venta(s) de PedidosYa en Caja no aparecen" in t
# Subir de nuevo: actualiza, no duplica
t = c.post("/ventas/pedidosya", data={"file": (io.BytesIO(CSV), "orderDetails.csv")},
           content_type="multipart/form-data").get_data(as_text=True)
assert "0 pedido(s) nuevos y 3 actualizados" in t
with app.app_context():
    o = AppOrder.query.filter_by(order_no="900001").first()
    assert o.marketing == 5000 and o.own_discount == 3500 and abs(o.other) < 0.01, (o.marketing, o.other)
print("smoke pedidosya OK")
