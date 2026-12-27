"""Cliente de la API v2 de PORÁ (Admin): carga manual del día desde el celular.

Usa la misma URL y el mismo token que la sincronización v1
(PORA_SYNC_BASE_URL y CAJA_SYNC_TOKEN). Sólo lo usa un admin de CAJA.
"""
from __future__ import annotations

import re
from typing import Callable

import requests


class PoraAdminError(RuntimeError):
    """Error de comunicación o de validación con PORÁ, con texto para mostrar."""


ERRORS = {
    "unauthorized": "PORÁ rechazó el token. Revisá CAJA_SYNC_TOKEN en las dos apps.",
    "receiver_not_configured": "PORÁ no tiene configurado CAJA_SYNC_TOKEN.",
    "internal_error": "PORÁ tuvo un error interno. Probá de nuevo.",
}


def parse_amount(raw) -> float | None:
    """Convierte lo que se escribe en el celular a número.

    Acepta "185217", "185.217", "185.217,50", "$ 80.000", "1300.5".
    Vacío devuelve None.
    """
    s = re.sub(r"[\s$]", "", str(raw or ""))
    if s == "":
        return None
    neg = s.startswith("-")
    s = s.lstrip("+-")
    if "," in s:
        s = s.replace(".", "").replace(",", ".")
    elif re.fullmatch(r"\d{1,3}(\.\d{3})+", s):
        s = s.replace(".", "")
    try:
        value = float(s)
    except ValueError as exc:
        raise ValueError(f"'{raw}' no es un importe válido.") from exc
    return -value if neg else value


class PoraAdminClient:
    def __init__(self, *, base_url: str | None, token: str | None, timeout_seconds: float = 20.0,
                 http: Callable | None = None):
        self.base_url = (base_url or "").strip().rstrip("/")
        self.token = (token or "").strip()
        self.timeout_seconds = float(timeout_seconds)
        self.http = http or (lambda *a, **k: requests.request(*a, **k))

    @property
    def configured(self) -> bool:
        return bool(self.base_url and self.token)

    def _call(self, method: str, path: str, body=None) -> dict:
        if not self.configured:
            raise PoraAdminError("Falta configurar PORA_SYNC_BASE_URL y CAJA_SYNC_TOKEN en CAJA.")
        try:
            r = self.http(method, f"{self.base_url}{path}", json=body,
                          headers={"Authorization": f"Bearer {self.token}"},
                          timeout=self.timeout_seconds)
        except requests.Timeout as exc:
            raise PoraAdminError("PORÁ tardó mucho en responder. Si estaba dormido, probá de nuevo en un minuto.") from exc
        except Exception as exc:  # noqa: BLE001
            raise PoraAdminError(f"No se pudo conectar con PORÁ: {exc}") from exc
        try:
            data = r.json()
        except Exception:  # noqa: BLE001
            data = {}
        if int(r.status_code) == 200 and data.get("ok"):
            return data
        if int(r.status_code) == 404 and not data:
            raise PoraAdminError("PORÁ todavía no tiene la carga desde el celular (falta actualizarlo).")
        detail = data.get("detail") or ERRORS.get(data.get("error")) or f"PORÁ respondió {r.status_code}."
        raise PoraAdminError(detail)

    def get_day(self, day: str) -> dict:
        return self._call("GET", f"/api/v2/admin/days/{day}")

    def save_day(self, day: str, fields: dict) -> dict:
        return self._call("PUT", f"/api/v2/admin/days/{day}", fields)

    def add_expense(self, day: str, kind: str, category_id, amount: float, note: str = "") -> dict:
        return self._call("POST", f"/api/v2/admin/days/{day}/expenses",
                          {"kind": kind, "category_id": category_id, "amount": amount, "note": note})

    def set_no_expenses(self, day: str, value: bool) -> dict:
        return self._call("PUT", f"/api/v2/admin/days/{day}/no-expenses", {"value": bool(value)})

    def delete_expense(self, day: str, expense_id: int) -> dict:
        return self._call("DELETE", f"/api/v2/admin/days/{day}/expenses/{int(expense_id)}")
