"""Pedidos de PedidosYa (y más adelante Rappi) bajados del portal, para conciliar lo vendido con lo que pagan."""
from __future__ import annotations

from datetime import datetime

from extensions import db


class AppOrder(db.Model):
    __tablename__ = "app_order"
    __table_args__ = (db.UniqueConstraint("app", "order_no", name="uq_app_order"),)

    id = db.Column(db.Integer, primary_key=True)
    app = db.Column(db.String(12), nullable=False, default="PEDIDOSYA")
    order_no = db.Column(db.String(30), nullable=False)
    ordered_at = db.Column(db.DateTime, nullable=False)   # hora local, como viene en el reporte
    day = db.Column(db.Date, nullable=False, index=True)
    status = db.Column(db.String(30))
    pay_type = db.Column(db.String(30))
    claim = db.Column(db.String(150))
    gross = db.Column(db.Float, default=0)          # Total parcial: lo que se vendió
    own_discount = db.Column(db.Float, default=0)   # descuentos y vales que paga el local
    commission = db.Column(db.Float, default=0)     # comisión, gastos operativos y tarifas
    online_fee = db.Column(db.Float, default=0)     # comisión por pago en línea
    marketing = db.Column(db.Float, default=0)      # publicidad y marketing
    tax = db.Column(db.Float, default=0)            # impuestos que retiene la app
    other = db.Column(db.Float, default=0)          # reclamos y lo que no entra en lo anterior
    net = db.Column(db.Float, default=0)            # Ingreso estimado: lo que le queda al local
    cash_collected = db.Column(db.Float, default=0)  # pagó en efectivo al local
    owed = db.Column(db.Float, default=0)           # lo que el local le debe a la app por esos pedidos
    payout = db.Column(db.Float, default=0)         # lo que deposita la app
    items = db.Column(db.String(400))
    imported_at = db.Column(db.DateTime, default=datetime.utcnow)
