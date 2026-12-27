"""Punto de venta: catálogo de productos y ventas del mostrador."""
from __future__ import annotations

from datetime import datetime

from extensions import db


class PosProduct(db.Model):
    __tablename__ = "pos_product"

    id = db.Column(db.Integer, primary_key=True)
    code = db.Column(db.Integer, nullable=False, unique=True)  # código corto para tipear (ej. 212)
    name = db.Column(db.String(120), nullable=False)
    description = db.Column(db.String(250))
    category = db.Column(db.String(60), nullable=False, default="Otros")
    unit = db.Column(db.String(6), nullable=False, default="UNIT")  # UNIT / KG
    cost = db.Column(db.Integer)                 # por unidad o por kilo
    price = db.Column(db.Integer, nullable=False)  # local (por unidad o por kilo)
    price_apps = db.Column(db.Integer)           # PedidosYa / Rappi (incluye su comisión)
    price_wholesale = db.Column(db.Integer)      # mayorista
    barcode = db.Column(db.String(20), unique=True)  # código de fábrica o interno (EAN-13 que empieza con 2)
    quick = db.Column(db.Boolean, nullable=False, default=False)  # botón rápido en la pantalla de venta
    stock_unit = db.Column(db.String(8), nullable=False, default="UNIT")  # cómo se carga la producción: KG / UNIT / DOCENA
    in_stock = db.Column(db.Boolean, nullable=False, default=True)       # aparece en la carga de producción
    is_active = db.Column(db.Boolean, nullable=False, default=True)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class PosCategory(db.Model):
    """Botón de categoría de la pantalla de venta. Agrupa una o más categorías de producto."""
    __tablename__ = "pos_category"

    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(40), nullable=False, unique=True)
    sort = db.Column(db.Integer, nullable=False, default=0)
    emoji = db.Column(db.String(8))
    color = db.Column(db.String(9), nullable=False, default="#5a2ca0")
    members = db.Column(db.String(400), nullable=False, default="")  # categorías de producto, separadas por coma
    is_active = db.Column(db.Boolean, nullable=False, default=True)


class PosImage(db.Model):
    """Foto real de una categoría o un producto (JPEG chico en base64)."""
    __tablename__ = "pos_image"

    id = db.Column(db.Integer, primary_key=True)
    kind = db.Column(db.String(4), nullable=False)  # cat / prod
    ref_id = db.Column(db.Integer, nullable=False)
    data = db.Column(db.Text, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    __table_args__ = (db.UniqueConstraint("kind", "ref_id", name="uq_pos_image_ref"),)


class PosSale(db.Model):
    __tablename__ = "pos_sale"

    id = db.Column(db.Integer, primary_key=True)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    day = db.Column(db.Date, nullable=False, index=True)  # día local de la venta
    seller = db.Column(db.String(50))
    channel = db.Column(db.String(12), nullable=False, default="LOCAL")   # LOCAL / PEDIDOSYA / RAPPI / MAYORISTA
    payment = db.Column(db.String(12), nullable=False, default="EFECTIVO")  # EFECTIVO / MP / BNA / PEDIDOSYA / RAPPI
    total = db.Column(db.Integer, nullable=False, default=0)
    status = db.Column(db.String(10), nullable=False, default="OK")  # OK / ANULADA
    voided_by = db.Column(db.String(50))
    voided_at = db.Column(db.DateTime)
    note = db.Column(db.String(200))


class StockEntry(db.Model):
    """Producción cargada por un colaborador desde el celular (kilos, unidades o docenas)."""
    __tablename__ = "stock_entry"

    id = db.Column(db.Integer, primary_key=True)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    day = db.Column(db.Date, nullable=False, index=True)
    user_id = db.Column(db.Integer, db.ForeignKey("user.id"))
    employee = db.Column(db.String(50), nullable=False)
    product_id = db.Column(db.Integer, db.ForeignKey("pos_product.id"), nullable=False)
    product_name = db.Column(db.String(120), nullable=False)
    qty = db.Column(db.Float, nullable=False)
    unit = db.Column(db.String(8), nullable=False)  # KG / UNIT / DOCENA
    note = db.Column(db.String(150))


class PosSaleItem(db.Model):
    __tablename__ = "pos_sale_item"

    id = db.Column(db.Integer, primary_key=True)
    sale_id = db.Column(db.Integer, db.ForeignKey("pos_sale.id"), nullable=False, index=True)
    product_id = db.Column(db.Integer, db.ForeignKey("pos_product.id"))
    name = db.Column(db.String(120), nullable=False)
    qty = db.Column(db.Integer, nullable=False, default=1)
    weight_g = db.Column(db.Integer)        # productos por peso
    manual_weight = db.Column(db.Boolean, nullable=False, default=False)  # peso tipeado, no de la balanza
    unit_price = db.Column(db.Integer, nullable=False)  # por unidad o por kilo, según el canal
    unit_cost = db.Column(db.Integer)
    total = db.Column(db.Integer, nullable=False)
    real_g = db.Column(db.Integer)        # lo que pesó la balanza (weight_g es lo que se cobró)
    fixed_amount = db.Column(db.Integer)  # venta por importe: "dame $ 4.000"
