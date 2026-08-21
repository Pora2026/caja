from __future__ import annotations

from datetime import datetime

from extensions import db


class CajaSyncOutbox(db.Model):
    """Cola persistente para sincronizar días consolidados CAJA -> PORÁ."""

    __tablename__ = "caja_sync_outbox"

    id = db.Column(db.Integer, primary_key=True)
    day = db.Column(db.Date, nullable=False, unique=True, index=True)
    payload_json = db.Column(db.Text, nullable=False)
    status = db.Column(db.String(16), nullable=False, default="PENDING")
    attempts = db.Column(db.Integer, nullable=False, default=0)
    last_error = db.Column(db.Text)
    last_attempt_at = db.Column(db.DateTime)
    synced_at = db.Column(db.DateTime)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    updated_at = db.Column(
        db.DateTime,
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )
