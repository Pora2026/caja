from __future__ import annotations

from datetime import datetime

from extensions import db


class PushSubscription(db.Model):
    """Celular del encargado que acepto recibir avisos de la app."""

    __tablename__ = "push_subscription"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("user.id"), nullable=False)
    endpoint = db.Column(db.Text, nullable=False, unique=True)
    p256dh = db.Column(db.String(200), nullable=False)
    auth = db.Column(db.String(100), nullable=False)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)


class PushKey(db.Model):
    """Claves VAPID de la app (se crean solas la primera vez)."""

    __tablename__ = "push_key"

    name = db.Column(db.String(20), primary_key=True)
    value = db.Column(db.Text, nullable=False)
