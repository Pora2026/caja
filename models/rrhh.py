from __future__ import annotations

from datetime import datetime

from extensions import db


class EmployeeProfile(db.Model):
    """Ficha personal de un colaborador (seccion RRHH del celular)."""

    __tablename__ = "employee_profile"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("user.id"), nullable=False, unique=True)
    position = db.Column(db.String(80))
    dni = db.Column(db.String(20))
    phone = db.Column(db.String(40))
    address = db.Column(db.String(160))
    emergency_name = db.Column(db.String(80))
    emergency_phone = db.Column(db.String(40))
    emergency_relation = db.Column(db.String(40))
    health_notes = db.Column(db.String(200))
    photo = db.Column(db.Text)  # imagen JPEG chica en base64 (data URL)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
