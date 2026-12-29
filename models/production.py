"""Producción del local: merma (horno y mostrador) y conteo semanal de insumos."""
from __future__ import annotations

from datetime import datetime

from extensions import db


class WasteEntry(db.Model):
    """Merma cargada desde el celular: lo que se pierde en el horno o queda sin vender."""
    __tablename__ = "waste_entry"

    id = db.Column(db.Integer, primary_key=True)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    day = db.Column(db.Date, nullable=False, index=True)
    user_id = db.Column(db.Integer, db.ForeignKey("user.id"))
    employee = db.Column(db.String(50), nullable=False)
    place = db.Column(db.String(10), nullable=False)  # HORNO / MOSTRADOR
    reason = db.Column(db.String(30), nullable=False)
    product_id = db.Column(db.Integer, db.ForeignKey("pos_product.id"), nullable=False)
    product_name = db.Column(db.String(120), nullable=False)
    qty = db.Column(db.Float, nullable=False)
    unit = db.Column(db.String(8), nullable=False)  # KG / UNIT / DOCENA
    note = db.Column(db.String(150))


class Supply(db.Model):
    """Insumo que se cuenta una vez por semana (queso, fécula, manteca...)."""
    __tablename__ = "supply"

    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(80), nullable=False, unique=True)
    unit = db.Column(db.String(8), nullable=False, default="KG")  # KG / UNIT / LITRO / BOLSA / PAQUETE ...
    category = db.Column(db.String(40))  # ver SUPPLY_CATEGORIES; Descartables va aparte
    sort = db.Column(db.Integer, nullable=False, default=0)
    is_active = db.Column(db.Boolean, nullable=False, default=True)


class SupplyCount(db.Model):
    """Una línea del conteo: cuánto había de un insumo, quién lo contó y cuándo."""
    __tablename__ = "supply_count"

    id = db.Column(db.Integer, primary_key=True)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    day = db.Column(db.Date, nullable=False, index=True)
    week = db.Column(db.Date, nullable=False, index=True)  # lunes de esa semana
    user_id = db.Column(db.Integer, db.ForeignKey("user.id"))
    employee = db.Column(db.String(50), nullable=False)
    supply_id = db.Column(db.Integer, db.ForeignKey("supply.id"), nullable=False)
    supply_name = db.Column(db.String(80), nullable=False)
    qty = db.Column(db.Float, nullable=False)
    unit = db.Column(db.String(8), nullable=False)
