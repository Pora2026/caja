"""Cierre de caja contra Ventas: lo que el programa espera por medio de pago y lo que se contó."""
from __future__ import annotations

import json
from datetime import date

from extensions import db

BILLS = (20000, 10000, 2000, 1000, 500, 200, 100, 50, 20, 10)
GREEN_PCT, YELLOW_PCT = 3.0, 5.0   # % de lo vendido en ese medio
GREEN_ABS = 500                    # menos de $ 500 de diferencia siempre es verde
MEDIOS = (("EFECTIVO", "Efectivo"), ("MP", "Mercado Pago"), ("BNA", "BNA"),
          ("PEDIDOSYA", "PedidosYa"), ("RAPPI", "Rappi"))


def _in_turn(dt, turn: str) -> bool:
    from services.pos_service import _hour_local

    return (_hour_local(dt) < 14) == (turn == "MORNING")


def shift_sales(day: date, turn: str) -> dict:
    """Ventas del turno según la pantalla de Ventas (sin anuladas ni consumos internos)."""
    from models.pos import PosSale
    from services.pos_service import INTERNAL_CHANNELS, MP_PAYMENTS, ensure_tables

    ensure_tables()
    by = {k: 0 for k, _ in MEDIOS}
    count = {k: 0 for k, _ in MEDIOS}
    sellers: dict[str, int] = {}
    n = 0
    for s in PosSale.query.filter_by(day=day, status="OK").all():
        if s.channel in INTERNAL_CHANNELS or not _in_turn(s.created_at, turn):
            continue
        k = "MP" if s.payment in MP_PAYMENTS else s.payment
        if k not in by:
            continue
        by[k] += int(s.total or 0)
        count[k] += 1
        n += 1
        if s.seller:
            sellers[s.seller] = sellers.get(s.seller, 0) + int(s.total or 0)
    top = max(sellers.items(), key=lambda kv: kv[1])[0] if sellers else ""
    return {"by": by, "count": count, "n": n, "top_seller": top, "sellers": sellers}


def level(diff: int, sold: int) -> str:
    if abs(diff) < GREEN_ABS:
        return "ok"
    pct = abs(diff) * 100 / sold if sold else 100.0
    if pct <= GREEN_PCT:
        return "ok"
    return "warn" if pct <= YELLOW_PCT else "bad"


def compare(opening: int, egresos: int, sales: dict, real: dict) -> list[dict]:
    rows = []
    for k, label in MEDIOS:
        sold = sales["by"][k]
        expected = opening + sold - egresos if k == "EFECTIVO" else sold
        r = int(real.get(k, 0) or 0)
        diff = r - expected
        pct = round(abs(diff) * 100 / sold, 1) if sold else (0.0 if not diff else 100.0)
        rows.append({"key": k, "label": label, "sold": sold, "count": sales["count"][k], "expected": expected,
                     "real": r, "diff": diff, "pct": pct, "level": level(diff, sold)})
    return rows


def counted_cash(form) -> tuple[int, dict]:
    raw = str(form.get("cash_total") or "").replace(".", "").replace("$", "").strip()
    if raw.isdigit():  # efectivo total, cargado de una vez
        return int(raw), {}
    bills = {}
    total = 0
    for b in BILLS:
        raw = str(form.get(f"b_{b}") or "").strip()
        n = int(raw) if raw.isdigit() else 0
        if n:
            bills[str(b)] = n
            total += b * n
    raw = str(form.get("coins") or "").replace(".", "").strip()
    coins = int(raw) if raw.isdigit() else 0
    if coins:
        bills["monedas"] = coins
        total += coins
    return total, bills


class ShiftAuditStore:
    """Guarda el detalle del cierre (billetes, esperado, real, motivos) en una tabla aparte."""

    @staticmethod
    def ensure():
        from models.caja import ShiftAudit

        ShiftAudit.__table__.create(bind=db.engine, checkfirst=True)

    @staticmethod
    def save(shift_id: int, closer: str, counted: int, bills: dict, rows: list[dict], reasons: dict, pya_orders: str):
        from models.caja import ShiftAudit

        ShiftAuditStore.ensure()
        a = ShiftAudit.query.filter_by(shift_id=shift_id).first() or ShiftAudit(shift_id=shift_id)
        a.closer = closer
        a.counted_cash = counted
        a.bills_json = json.dumps(bills)
        a.rows_json = json.dumps(rows, ensure_ascii=False)
        a.reasons_json = json.dumps(reasons, ensure_ascii=False)
        a.apps_orders = pya_orders[:60] if pya_orders else None
        db.session.add(a)
        return a
