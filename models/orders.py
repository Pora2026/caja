"""Pedidos por encargo: cliente, productos, entrega, seña y recordatorios."""
from __future__ import annotations

from datetime import datetime

from extensions import db


class PosOrder(db.Model):
    __tablename__ = "pos_order"

    id = db.Column(db.Integer, primary_key=True)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    created_by = db.Column(db.String(50))
    customer = db.Column(db.String(80), nullable=False)
    phone = db.Column(db.String(30))
    deliver_at = db.Column(db.DateTime, nullable=False, index=True)  # hora local
    total = db.Column(db.Integer, nullable=False, default=0)
    paid = db.Column(db.Integer, nullable=False, default=0)       # seña o total cobrado al tomarlo
    pay_mode = db.Column(db.String(10), nullable=False, default="SENA")  # SENA / TOTAL
    status = db.Column(db.String(12), nullable=False, default="PENDIENTE")  # PENDIENTE / ENTREGADO / CANCELADO
    notes = db.Column(db.String(300))
    shipping = db.Column(db.String(8), nullable=False, default="RETIRA")  # RETIRA (en el local) / ENVIO (cadetería)
    address = db.Column(db.String(150))
    deposit_sale_id = db.Column(db.Integer)  # venta de la seña
    balance_sale_id = db.Column(db.Integer)  # venta del saldo, al entregar
    closed_at = db.Column(db.DateTime)
    closed_by = db.Column(db.String(50))


class PosOrderItem(db.Model):
    __tablename__ = "pos_order_item"

    id = db.Column(db.Integer, primary_key=True)
    order_id = db.Column(db.Integer, db.ForeignKey("pos_order.id"), nullable=False, index=True)
    product_id = db.Column(db.Integer, db.ForeignKey("pos_product.id"))
    name = db.Column(db.String(120), nullable=False)
    qty = db.Column(db.Float, nullable=False, default=1)  # unidades, o kilos si el producto va por peso
    unit = db.Column(db.String(6), nullable=False, default="UNIT")
    unit_price = db.Column(db.Integer, nullable=False, default=0)
    total = db.Column(db.Integer, nullable=False, default=0)


class PosOrderReminder(db.Model):
    __tablename__ = "pos_order_reminder"

    id = db.Column(db.Integer, primary_key=True)
    order_id = db.Column(db.Integer, db.ForeignKey("pos_order.id"), nullable=False, index=True)
    remind_at = db.Column(db.DateTime, nullable=False, index=True)  # hora local
    done = db.Column(db.Boolean, nullable=False, default=False)
    pushed = db.Column(db.Boolean, nullable=False, default=False)
