from __future__ import annotations

from datetime import datetime

from extensions import db


class AdvanceRequest(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("user.id"), nullable=False)

    amount_requested = db.Column(db.Integer, nullable=False)
    requested_for_date = db.Column(db.Date, nullable=False)
    reason = db.Column(db.String(300))

    status = db.Column(db.String(12), default="PENDING")
    created_at = db.Column(db.DateTime, default=datetime.utcnow)

    decided_at = db.Column(db.DateTime)
    decided_by_user_id = db.Column(db.Integer, db.ForeignKey("user.id"))
    admin_comment = db.Column(db.String(300))
