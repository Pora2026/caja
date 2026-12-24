"""Avisos push de la app al celular del encargado (Web Push con claves VAPID).

Si falta la libreria pywebpush, los avisos se apagan y la app sigue andando.
"""
from __future__ import annotations

import base64
import json
import logging
import os
import threading

from flask import current_app

from extensions import db
from models.push import PushKey, PushSubscription

log = logging.getLogger(__name__)


def _contact() -> str:
    """Contacto VAPID. Apple (iPhone) rechaza direcciones inventadas como '.invalid',
    así que se usa la dirección pública de la app que Render pone en RENDER_EXTERNAL_URL."""
    value = (os.environ.get("PUSH_CONTACT") or os.environ.get("RENDER_EXTERNAL_URL") or "").strip()
    if value.startswith(("https://", "mailto:")):
        return value.rstrip("/")
    return "https://caja-l0fc.onrender.com"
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


def _send_all(app, subs, private_key, payload) -> list:
    """Envía a cada suscripción. Devuelve [(tipo de celular, 'ok' o el error)]."""
    results = []
    try:
        from pywebpush import WebPushException, webpush
    except ImportError:
        log.warning("pywebpush no esta instalado: avisos push apagados.")
        return [("-", "falta la librería pywebpush en el servidor")]
    dead = []
    for sub_id, endpoint, p256dh, auth in subs:
        try:
            webpush(
                subscription_info={"endpoint": endpoint, "keys": {"p256dh": p256dh, "auth": auth}},
                data=payload,
                vapid_private_key=private_key,
                vapid_claims={"sub": _contact()},
                ttl=3600,
                timeout=8,
                headers={"Urgency": "high"},
            )
            results.append((_kind(endpoint), "ok"))
        except WebPushException as ex:
            resp = getattr(ex, "response", None)
            status = getattr(resp, "status_code", None)
            detail = (getattr(resp, "text", "") or "")[:120]
            if status in (404, 410):
                dead.append(sub_id)
            log.warning("Push no enviado (%s) %s %s", status, _kind(endpoint), detail)
            results.append((_kind(endpoint), f"error {status} {detail}".strip()))
        except Exception as ex:  # noqa: BLE001
            log.warning("Push no enviado: %s", type(ex).__name__)
            results.append((_kind(endpoint), type(ex).__name__))
    if dead:
        with app.app_context():
            PushSubscription.query.filter(PushSubscription.id.in_(dead)).delete(synchronize_session=False)
            db.session.commit()
    return results


def _kind(endpoint: str) -> str:
    if "push.apple.com" in endpoint:
        return "iPhone"
    if "googleapis.com" in endpoint or "fcm" in endpoint:
        return "Android"
    return "otro"


def send_test(user_id: int) -> list:
    """Prueba sincrónica: manda al celular del usuario y devuelve qué pasó."""
    ensure_tables()
    subs = [(s.id, s.endpoint, s.p256dh, s.auth)
            for s in PushSubscription.query.filter_by(user_id=user_id).all()]
    if not subs:
        return []
    private_key, _public = get_keys()
    payload = json.dumps({"title": "Prueba de aviso", "body": "Los avisos de PORA funcionan en este celular.",
                          "url": "/m/menu"})
    return _send_all(current_app._get_current_object(), subs, private_key, payload)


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
