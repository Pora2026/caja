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


CADETE = "Delivery / Cadete (efectivo)"
MAX_EXTRA = 10


def delivery_trips(day: date, turn: str) -> list[int]:
    """Viajes del turno por tarifa (hasta 5, 6-10, 11-15, 16+ min), según Ventas y los pedidos con envío."""
    from models.pos import PosProduct, PosSale, PosSaleItem

    codes = {1101: 0, 1102: 1, 1103: 2, 1104: 3}
    by_name = {p.name: codes[p.code] for p in PosProduct.query.filter(PosProduct.code.in_(list(codes))).all()}
    trips = [0, 0, 0, 0]
    rows = (db.session.query(PosSaleItem, PosSale).join(PosSale, PosSale.id == PosSaleItem.sale_id)
            .filter(PosSale.day == day, PosSale.status == "OK", PosSaleItem.name.like("Delivery%")).all())
    for it, s in rows:
        if _in_turn(s.created_at, turn) and it.name in by_name:
            trips[by_name[it.name]] += int(it.qty or 1)
    try:
        from models.orders import PosOrder, PosOrderItem
        from services.orders_service import ensure_tables as ensure_orders

        ensure_orders()
        for o in PosOrder.query.filter(PosOrder.shipping == "ENVIO", PosOrder.status != "CANCELADO").all():
            # hora local: mañana si sale antes de las 14
            if o.deliver_at.date() != day or ((o.deliver_at.hour < 14) != (turn == "MORNING")):
                continue
            d = PosOrderItem.query.filter(PosOrderItem.order_id == o.id, PosOrderItem.name.like("Delivery%")).first()
            if d is not None and d.name in by_name:
                trips[by_name[d.name]] += 1
    except Exception:  # noqa: BLE001 - los pedidos son un extra
        db.session.rollback()
    return trips


def _money(txt) -> int:
    raw = str(txt or "").replace(".", "").replace("$", "").strip()
    return int(raw) if raw.isdigit() else 0


def _hours(t_in: str, t_out: str) -> float:
    try:
        h1, m1 = map(int, (t_in or "").split(":"))
        h2, m2 = map(int, (t_out or "").split(":"))
    except ValueError:
        return 0.0
    mins = (h2 * 60 + m2) - (h1 * 60 + m1)
    return round(mins / 60, 2) if mins > 0 else 0.0


def cadete_pay(form) -> dict:
    rates = [_money(form.get(f"cad_r{i}")) for i in range(5)]
    qtys = [_money(form.get(f"cad_q{i}")) for i in range(4)]
    hours = _hours(form.get("cad_in"), form.get("cad_out"))
    trips = sum(r * q for r, q in zip(rates[:4], qtys))
    by_hour = round(rates[4] * hours)
    cons = _money(form.get("cad_cons"))
    total = max(0, trips + by_hour - cons)
    note = f"{sum(qtys)} viaje(s) + {hours:g} h".replace(".", ",")
    if cons:
        note += f" - consumo $ {cons:,}".replace(",", ".") + (f" ({form.get('cad_cons_note')[:40]})" if form.get("cad_cons_note") else "")
    return {"on": form.get("cad_on") == "1", "rates": rates, "qtys": qtys, "hours": hours, "trips": trips,
            "by_hour": by_hour, "cons": cons, "total": total, "note": note[:200],
            "hour_in": form.get("cad_in") or "", "hour_out": form.get("cad_out") or "",
            "cons_note": (form.get("cad_cons_note") or "")[:200]}


def new_expenses(form, categories) -> list[dict]:
    """Egresos cargados en el cierre: el pago al cadete y los demás."""
    out = []
    cad = cadete_pay(form)
    if cad["on"] and cad["total"] > 0:
        out.append({"category": CADETE, "amount": cad["total"], "note": cad["note"]})
    for i in range(MAX_EXTRA):
        amt = _money(form.get(f"eg_amt_{i}"))
        if not amt:
            continue
        cat = form.get(f"eg_cat_{i}") or ""
        note = (form.get(f"eg_note_{i}") or "").strip()[:200]
        if cat not in categories:
            raise ValueError("Elegí la categoría de cada egreso.")
        if cat.startswith("Otros") and not note:
            raise ValueError("Los egresos 'Otros' necesitan una nota.")
        out.append({"category": cat, "amount": amt, "note": note})
    return out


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
