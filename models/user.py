from __future__ import annotations

from extensions import db


class User(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    username = db.Column(db.String(50), unique=True, nullable=False)
    password_hash = db.Column(db.String(255), nullable=True)
    role = db.Column(db.String(10), default="user")  # admin / user
    is_active = db.Column(db.Integer, default=1)

    # PORA Mobile: se guarda hash para validar y fingerprint para buscar/unicidad.
    mobile_pin_hash = db.Column(db.String(255), nullable=True)
    mobile_pin_fingerprint = db.Column(db.String(64), unique=True, nullable=True)
    mobile_pin_attempts = db.Column(db.Integer, default=0)
    mobile_pin_locked_until = db.Column(db.DateTime, nullable=True)
