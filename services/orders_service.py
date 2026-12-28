"""Pedidos por encargo: la seña entra a la caja el día que se toma y el saldo el día que se entrega."""
from __future__ import annotations

from datetime import date, datetime, timedelta

from extensions import db
from models.orders import PosOrder, PosOrderItem, PosOrderReminder
from models.pos import PosProduct, PosSale, PosSaleItem
from services.pos_service import CHANNEL_PAYMENTS, PAYMENTS, ensure_tables as ensure_pos_tables, void_sale

DEPOSIT_PCT = 50
STATUS = {"PENDIENTE": "Pendiente", "ENTREGADO": "Entregado", "CANCELADO": "Cancelado"}
_ready = {"ok": False}


def ensure_tables() -> None:
    ensure_pos_tables()
    if not _ready["ok"]:
        for model in (PosOrder, PosOrderItem, PosOrderReminder):
            model.__table__.create(bind=db.engine, checkfirst=True)
        # Columnas nuevas de pos_order (la tabla ya existe en Render).
        from sqlalchemy import inspect

        cols = {c["name"] for c in inspect(db.engine).get_columns("pos_order")}
        with db.engine.begin() as conn:
            if "shipping" not in cols:
                conn.exec_driver_sql("ALTER TABLE pos_order ADD COLUMN shipping VARCHAR(8) NOT NULL DEFAULT 'RETIRA'")
            if "address" not in cols:
                conn.exec_driver_sql("ALTER TABLE pos_order ADD COLUMN address VARCHAR(150)")
        _ready["ok"] = True


def _num(txt, what: str) -> float:
    try:
        v = float(str(txt or "").replace(",", ".").strip())
    except ValueError:
        raise ValueError(f"{what} no es válido.") from None
    return v


def _money(txt, what: str) -> int:
    raw = str(txt or "").replace("$", "").replace(".", "").replace(" ", "").strip()
    if not raw.isdigit():
        raise ValueError(f"{what} no es válido.")
    return int(raw)


def parse_dt(txt: str, what: str) -> datetime:
    try:
        return datetime.strptime((txt or "").strip()[:16], "%Y-%m-%dT%H:%M")
    except ValueError:
        raise ValueError(f"Falta {what}.") from None


def _money_sale(day: date, seller: str, payment: str, amount: int, label: str, note: str) -> PosSale:
    if payment not in CHANNEL_PAYMENTS["LOCAL"]:
        raise ValueError("Elegí cómo pagó.")
    sale = PosSale(day=day, seller=seller, channel="LOCAL", payment=payment, total=amount, note=note[:200])
    db.session.add(sale)
    db.session.flush()
    # Sin producto: es plata del pedido. Los productos salen del stock cuando se entrega.
    db.session.add(PosSaleItem(sale_id=sale.id, product_id=None, name=label[:120], qty=1,
                               unit_price=amount, unit_cost=None, total=amount))
    return sale


def create_order(form: dict, items: list[dict], reminders: list[datetime], user: str, today: date) -> PosOrder:
    ensure_tables()
    customer = (form.get("customer") or "").strip()[:80]
    if not customer:
        raise ValueError("Falta el nombre del cliente.")
    phone = (form.get("phone") or "").strip()[:30]
    deliver_at = parse_dt(form.get("deliver_at"), "la fecha de entrega")
    lines, total = [], 0
    for ln in items[:30]:
        p = db.session.get(PosProduct, int(ln.get("product_id") or 0))
        if p is None:
            continue
        qty = _num(ln.get("qty"), f"La cantidad de {p.name}")
        if qty <= 0 or qty > 9999:
            raise ValueError(f"La cantidad de {p.name} no es válida.")
        amount = int(round(p.price * qty))
        lines.append((p, qty, amount))
        total += amount
    if not lines:
        raise ValueError("Agregá al menos un producto.")
    shipping = (form.get("shipping") or "RETIRA").upper()
    if shipping not in ("RETIRA", "ENVIO"):
        raise ValueError("Elegí si retira o va con envío.")
    address = (form.get("address") or "").strip()[:150] or None
    if shipping == "ENVIO":
        d = db.session.get(PosProduct, int(form.get("delivery_id") or 0))
        if d is None or d.category != "Delivery":
            raise ValueError("Elegí el tipo de envío.")
        if not address:
            raise ValueError("Falta la dirección del envío.")
        lines.append((d, 1, d.price))
        total += d.price
    if (form.get("total") or "").strip():
        total = _money(form.get("total"), "El total")
    mode = (form.get("pay_mode") or "SENA").upper()
    if mode not in ("SENA", "TOTAL"):
        raise ValueError("Elegí seña o totalidad.")
    paid = total if mode == "TOTAL" else int(round(total * DEPOSIT_PCT / 100))
    if mode == "SENA" and (form.get("paid") or "").strip():
        paid = _money(form.get("paid"), "La seña")
    if paid < 0 or paid > total:
        raise ValueError("La seña no puede ser mayor que el total.")
    order = PosOrder(created_by=user, customer=customer, phone=phone or None, deliver_at=deliver_at, total=total,
                     paid=paid, pay_mode=mode, shipping=shipping, address=address if shipping == "ENVIO" else None,
                     notes=(form.get("notes") or "").strip()[:300] or None)
    db.session.add(order)
    db.session.flush()
    for p, qty, amount in lines:
        db.session.add(PosOrderItem(order_id=order.id, product_id=p.id, name=p.name, qty=qty, unit=p.unit,
                                    unit_price=p.price, total=amount))
    if paid:
        what = "Pago total" if mode == "TOTAL" else "Seña"
        sale = _money_sale(today, user, (form.get("payment") or "").upper(), paid,
                           f"{what} pedido #{order.id} ({customer})", f"Pedido #{order.id}: {what.lower()}")
        order.deposit_sale_id = sale.id
    for when in reminders[:10]:
        db.session.add(PosOrderReminder(order_id=order.id, remind_at=when))
    db.session.commit()
    return order


def deliver_order(order: PosOrder, payment: str, user: str, today: date, now: datetime) -> int:
    if order.status != "PENDIENTE":
        raise ValueError("Ese pedido ya no está pendiente.")
    balance = max(0, order.total - order.paid)
    if balance:
        sale = _money_sale(today, user, (payment or "").upper(), balance,
                           f"Saldo pedido #{order.id} ({order.customer})", f"Pedido #{order.id}: saldo")
        order.balance_sale_id = sale.id
    order.status, order.closed_at, order.closed_by = "ENTREGADO", now, user
    _close_reminders(order)
    db.session.commit()
    return balance


def cancel_order(order: PosOrder, user: str, refund: bool, now: datetime) -> None:
    if order.status != "PENDIENTE":
        raise ValueError("Ese pedido ya no está pendiente.")
    if refund and order.deposit_sale_id:
        sale = db.session.get(PosSale, order.deposit_sale_id)
        if sale is not None and sale.status == "OK":
            void_sale(sale, user, f"Pedido #{order.id} cancelado: se devolvió la seña")
    order.status, order.closed_at, order.closed_by = "CANCELADO", now, user
    _close_reminders(order)
    db.session.commit()


def _close_reminders(order: PosOrder) -> None:
    for r in PosOrderReminder.query.filter_by(order_id=order.id, done=False).all():
        r.done = True


def add_reminder(order: PosOrder, when: datetime) -> None:
    db.session.add(PosOrderReminder(order_id=order.id, remind_at=when))
    db.session.commit()


def preset_reminders(deliver_at: datetime, keys: list[str]) -> list[datetime]:
    out = []
    if "day_before" in keys:
        out.append((deliver_at - timedelta(days=1)).replace(hour=9, minute=0))
    if "same_day" in keys:
        out.append(deliver_at.replace(hour=8, minute=0) if deliver_at.hour >= 9 else deliver_at - timedelta(hours=1))
    if "two_hours" in keys:
        out.append(deliver_at - timedelta(hours=2))
    return out


def order_items(order_ids: list[int]) -> dict[int, list[PosOrderItem]]:
    out: dict[int, list[PosOrderItem]] = {}
    if order_ids:
        for it in PosOrderItem.query.filter(PosOrderItem.order_id.in_(order_ids)).order_by(PosOrderItem.id).all():
            out.setdefault(it.order_id, []).append(it)
    return out


def qty_txt(it: PosOrderItem) -> str:
    q = f"{it.qty:g}".replace(".", ",")
    return f"{q} kg" if it.unit == "KG" else f"{q}"


def is_delivery(it: PosOrderItem) -> bool:
    return str(it.name).startswith("Delivery")


def describe(order: PosOrder, items: list[PosOrderItem]) -> str:
    return ", ".join(f"{qty_txt(i)} {i.name}" for i in items if not is_delivery(i))


def ship_txt(order: PosOrder, items: list[PosOrderItem]) -> str:
    if order.shipping != "ENVIO":
        return "Retira en el local"
    d = next((i for i in items if is_delivery(i)), None)
    return f"Envío a {order.address or '-'}" + (f" ({d.name}, $ " + f"{d.total:,}".replace(",", ".") + ")" if d else "")


def due_reminders(now: datetime) -> list[dict]:
    ensure_tables()
    rows = (db.session.query(PosOrderReminder, PosOrder)
            .join(PosOrder, PosOrder.id == PosOrderReminder.order_id)
            .filter(PosOrderReminder.done.is_(False), PosOrderReminder.remind_at <= now,
                    PosOrder.status == "PENDIENTE")
            .order_by(PosOrderReminder.remind_at.asc()).limit(10).all())
    items = order_items([o.id for _, o in rows])
    return [{"id": r.id, "order": o.id, "customer": o.customer, "phone": o.phone or "",
             "when": o.deliver_at.strftime("%d/%m %H:%M"), "what": describe(o, items.get(o.id, [])),
             "balance": max(0, o.total - o.paid), "notes": o.notes or "",
             "ship": ship_txt(o, items.get(o.id, [])), "pushed": r.pushed, "r": r} for r, o in rows]


def snooze(rem: PosOrderReminder, minutes: int, now: datetime) -> None:
    rem.remind_at = now + timedelta(minutes=max(1, min(minutes, 24 * 60)))
    rem.pushed = False
    db.session.commit()


def pay_labels() -> dict:
    return {k: PAYMENTS[k] for k in CHANNEL_PAYMENTS["LOCAL"]}
