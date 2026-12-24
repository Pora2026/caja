"""Avisos push de la app al celular del encargado (Web Push con claves VAPID).

Si falta la libreria pywebpush, los avisos se apagan y la app sigue andando.
"""
from __future__ import annotations

import base64
import json
import logging
import threading

from flask import current_app

from extensions import db
from models.push import PushKey, PushSubscription

log = logging.getLogger(__name__)
CONTACT = "mailto:avisos@pora.invalid"
_ready = {"ok": False}


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def ensure_tables() -> None:
    if not _ready["ok"]:
        PushSubscription.__table__.create(bind=db.engine, checkfirst=True)
        PushKey.__table__.create(bind=db.engine, checkfirst=True)
        _ready["ok"] = True


def get_keys() -> tuple[str, str]:
    """(clave privada, clave publica) en base64 url. Las crea la primera vez."""
    ensure_tables()
    priv = db.session.get(PushKey, "private")
    pub = db.session.get(PushKey, "public")
    if priv is not None and pub is not None:
        return priv.value, pub.value
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ec

    key = ec.generate_private_key(ec.SECP256R1())
    priv_raw = key.private_numbers().private_value.to_bytes(32, "big")
    pub_raw = key.public_key().public_bytes(
        serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint
    )
    for row in (priv, pub):
        if row is not None:
            db.session.delete(row)
    db.session.flush()
    db.session.add(PushKey(name="private", value=_b64(priv_raw)))
    db.session.add(PushKey(name="public", value=_b64(pub_raw)))
    db.session.commit()
    return _b64(priv_raw), _b64(pub_raw)


def save_subscription(user_id: int, info: dict) -> None:
    ensure_tables()
    endpoint = (info.get("endpoint") or "").strip()
    keys = info.get("keys") or {}
    p256dh, auth = (keys.get("p256dh") or "").strip(), (keys.get("auth") or "").strip()
    if not endpoint.startswith("https://") or not p256dh or not auth:
        raise ValueError("Suscripcion invalida.")
    row = PushSubscription.query.filter_by(endpoint=endpoint).first()
    if row is None:
        db.session.add(PushSubscription(user_id=user_id, endpoint=endpoint, p256dh=p256dh, auth=auth))
    else:
        row.user_id, row.p256dh, row.auth = user_id, p256dh, auth
    db.session.commit()


def _send_all(app, subs, private_key, payload) -> None:
    try:
        from pywebpush import WebPushException, webpush
    except ImportError:
        log.warning("pywebpush no esta instalado: avisos push apagados.")
        return
    dead = []
    for sub_id, endpoint, p256dh, auth in subs:
        try:
            webpush(
                subscription_info={"endpoint": endpoint, "keys": {"p256dh": p256dh, "auth": auth}},
                data=payload,
                vapid_private_key=private_key,
                vapid_claims={"sub": CONTACT},
                ttl=3600,
                timeout=8,
            )
        except WebPushException as ex:
            status = getattr(getattr(ex, "response", None), "status_code", None)
            if status in (404, 410):
                dead.append(sub_id)
            log.warning("Push no enviado (%s)", status)
        except Exception as ex:  # noqa: BLE001
            log.warning("Push no enviado: %s", type(ex).__name__)
    if dead:
        with app.app_context():
            PushSubscription.query.filter(PushSubscription.id.in_(dead)).delete(synchronize_session=False)
            db.session.commit()


def push_to_admins(title: str, body: str, url: str) -> None:
    """Aviso a los celulares de los administradores (adelantos)."""
    from models.user import User

    try:
        ids = [u.id for u in User.query.filter_by(role="admin").all()]
    except Exception:  # noqa: BLE001
        db.session.rollback()
        return
    push_to_users(ids, title, body, url)


def push_to_users(user_ids, title: str, body: str, url: str) -> None:
    """Manda el aviso a los celulares suscriptos de esos usuarios. Nunca lanza errores."""
    try:
        ensure_tables()
        ids = list(user_ids or [])
        if not ids:
            return
        subs = [(s.id, s.endpoint, s.p256dh, s.auth)
                for s in PushSubscription.query.filter(PushSubscription.user_id.in_(ids)).all()]
        if not subs:
            return
        private_key, _public = get_keys()
        payload = json.dumps({"title": title[:80], "body": body[:200], "url": url})
        app = current_app._get_current_object()
        threading.Thread(target=_send_all, args=(app, subs, private_key, payload), daemon=True).start()
    except Exception as ex:  # noqa: BLE001
        db.session.rollback()
        log.warning("Push no preparado: %s", type(ex).__name__)
