"""Avisos al telefono del encargado (Telegram y/o WhatsApp).

Se configura con variables de entorno. Si no hay ninguna, no hace nada.
  Telegram:  TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
  WhatsApp:  CALLMEBOT_PHONE (con codigo de pais, sin +), CALLMEBOT_APIKEY

Nunca lanza errores: un aviso que falla no debe frenar la carga del adelanto.
"""
from __future__ import annotations

import logging
import os
import threading
import urllib.parse
import urllib.request

log = logging.getLogger(__name__)
TIMEOUT = 8


def _send_telegram(text: str) -> None:
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat:
        return
    body = urllib.parse.urlencode({"chat_id": chat, "text": text}).encode()
    req = urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage", data=body)
    urllib.request.urlopen(req, timeout=TIMEOUT).read()  # noqa: S310 - URL fija de Telegram


def _send_whatsapp(text: str) -> None:
    phone = os.environ.get("CALLMEBOT_PHONE", "").strip().lstrip("+")
    key = os.environ.get("CALLMEBOT_APIKEY", "").strip()
    if not phone or not key:
        return
    query = urllib.parse.urlencode({"phone": phone, "text": text, "apikey": key})
    urllib.request.urlopen(f"https://api.callmebot.com/whatsapp.php?{query}", timeout=TIMEOUT).read()  # noqa: S310


def is_configured() -> bool:
    e = os.environ.get
    return bool((e("TELEGRAM_BOT_TOKEN") and e("TELEGRAM_CHAT_ID")) or (e("CALLMEBOT_PHONE") and e("CALLMEBOT_APIKEY")))


def _run(text: str) -> None:
    for sender in (_send_telegram, _send_whatsapp):
        try:
            sender(text)
        except Exception as ex:  # noqa: BLE001
            log.warning("Aviso no enviado (%s): %s", sender.__name__, type(ex).__name__)


def notify(text: str) -> None:
    """Envia el aviso en segundo plano."""
    if not is_configured():
        return
    threading.Thread(target=_run, args=((text or "")[:800],), daemon=True).start()
