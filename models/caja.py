from __future__ import annotations

from datetime import datetime

from extensions import db


class Shift(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    day = db.Column(db.Date, nullable=False)
    turn = db.Column(db.String(10), nullable=False)  # MORNING / AFTERNOON
    responsible = db.Column(db.String(50), nullable=False)

    opening_cash = db.Column(db.Integer, nullable=False)

    sales_cash = db.Column(db.Integer, default=0)
    sales_mp = db.Column(db.Integer, default=0)
    sales_pya = db.Column(db.Integer, default=0)
    sales_rappi = db.Column(db.Integer, default=0)
    sales_bna = db.Column(db.Integer, default=0)
    sales_apps = db.Column(db.Integer, default=0)  # legacy

    # Borrador persistente de la calculadora de delivery.
    delivery_data_json = db.Column(db.Text)
    hour_shift = db.Column(db.String(10))
    hour_in = db.Column(db.String(5))
    hour_out = db.Column(db.String(5))

    status = db.Column(db.String(10), default="OPEN")  # OPEN / CLOSED
    closed_at = db.Column(db.DateTime)

    __table_args__ = (db.UniqueConstraint("day", "turn", name="uq_day_turn"),)


class CashExpense(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    shift_id = db.Column(db.Integer, db.ForeignKey("shift.id"), nullable=False)
    category = db.Column(db.String(50), nullable=False)
    amount = db.Column(db.Integer, nullable=False)
    note = db.Column(db.String(200))
    created_at = db.Column(db.DateTime, default=datetime.utcnow)


class ShiftAudit(db.Model):
    """Detalle del cierre hecho desde Ventas: quién cerró, billetes contados y la comparación por medio."""
    __tablename__ = "shift_audit"

    id = db.Column(db.Integer, primary_key=True)
    shift_id = db.Column(db.Integer, db.ForeignKey("shift.id"), unique=True, nullable=False)
    closer = db.Column(db.String(50))
    counted_cash = db.Column(db.Integer, default=0)
    bills_json = db.Column(db.Text)
    rows_json = db.Column(db.Text)      # esperado, real, diferencia y color de cada medio
    reasons_json = db.Column(db.Text)   # motivo de cada diferencia
    apps_orders = db.Column(db.String(60))  # pedidos de PedidosYa / Rappi según las apps
    created_at = db.Column(db.DateTime, default=datetime.utcnow)


class ShiftTrial(db.Model):
    """Prueba de cierre ("Probar sin guardar"): no toca el turno, solo deja el registro para auditar."""
    __tablename__ = "shift_trial"

    id = db.Column(db.Integer, primary_key=True)
    shift_id = db.Column(db.Integer, db.ForeignKey("shift.id"), nullable=False)
    closer = db.Column(db.String(50))
    counted_cash = db.Column(db.Integer, default=0)
    cash_final = db.Column(db.Integer, default=0)
    withdrawn = db.Column(db.Integer, default=0)
    egresos = db.Column(db.Integer, default=0)
    bills_json = db.Column(db.Text)
    rows_json = db.Column(db.Text)
    reasons_json = db.Column(db.Text)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)


class ShiftClose(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    shift_id = db.Column(db.Integer, db.ForeignKey("shift.id"), unique=True)

    withdrawn_cash = db.Column(db.Integer, nullable=False)
    ending_calc = db.Column(db.Integer, nullable=False, default=0)
    ending_cash = db.Column(db.Integer, nullable=False)
    difference = db.Column(db.Integer, nullable=False)

    note = db.Column(db.String(200))
    created_at = db.Column(db.DateTime, default=datetime.utcnow)

    close_ok = db.Column(db.Integer, default=1)

    edited_by = db.Column(db.String(50))
    edited_at = db.Column(db.DateTime)
    edit_reason = db.Column(db.String(200))
    edit_count = db.Column(db.Integer, default=0)
