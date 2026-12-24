"""Lógica del punto de venta: códigos de barras, precios por canal y armado de la venta."""
from __future__ import annotations

import json
import os
from datetime import date, datetime

from extensions import db
from models.pos import PosProduct, PosSale, PosSaleItem, StockEntry

CHANNELS = {"LOCAL": "Local", "PEDIDOSYA": "PedidosYa", "RAPPI": "Rappi", "MAYORISTA": "Mayorista"}
PAYMENTS = {"EFECTIVO": "Efectivo", "MP": "Mercado Pago", "BNA": "BNA (acreditación diferida)",
            "PEDIDOSYA": "PedidosYa", "RAPPI": "Rappi"}
# Medios que se pueden usar en cada canal.
CHANNEL_PAYMENTS = {"LOCAL": ("EFECTIVO", "MP", "BNA"), "MAYORISTA": ("EFECTIVO", "MP", "BNA"),
                    "PEDIDOSYA": ("PEDIDOSYA",), "RAPPI": ("RAPPI",)}
STOCK_UNITS = {"KG": "kg", "UNIT": "unidades", "DOCENA": "docenas"}
PUBLIC_KEY = "pos_public"  # PaySetting: "1" = Ventas y Stock visibles para todos
SEED_FILE = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data", "pos_productos.json")
_ready = {"ok": False}


def ensure_tables() -> None:
    if not _ready["ok"]:
        for model in (PosProduct, PosSale, PosSaleItem, StockEntry):
            model.__table__.create(bind=db.engine, checkfirst=True)
        _ready["ok"] = True


def ean13(code12: str) -> str:
    """Agrega el dígito verificador a 12 dígitos."""
    digits = [int(c) for c in code12]
    s = sum(d * (3 if i % 2 else 1) for i, d in enumerate(digits))
    return code12 + str((10 - s % 10) % 10)


def internal_barcode(code: int) -> str:
    """Código interno: empieza con 2 (uso interno del comercio, no choca con productos de fábrica)."""
    return ean13(f"2{int(code):05d}000000")


def load_seed(replace_prices: bool = False) -> tuple[int, int]:
    """Carga la lista de precios inicial. Devuelve (nuevos, actualizados)."""
    ensure_tables()
    with open(SEED_FILE, encoding="utf-8") as fh:
        items = json.load(fh)
    new = updated = 0
    for it in items:
        p = PosProduct.query.filter_by(code=it["code"]).first()
        if p is None:
            p = PosProduct(code=it["code"], name=it["name"], category=it["category"], unit=it["unit"],
                           cost=it.get("cost"), price=it["price"], price_apps=it.get("price_apps"),
                           price_wholesale=it.get("price_wholesale"), description=it.get("description"),
                           quick=bool(it.get("quick")), barcode=None if it["unit"] == "KG" else internal_barcode(it["code"]),
                           stock_unit="KG" if it["unit"] == "KG" else "UNIT",
                           in_stock=it["category"] not in ("Bebidas", "Cafetería", "Combos", "Licuados"))
            db.session.add(p)
            new += 1
        elif replace_prices:
            p.cost, p.price = it.get("cost"), it["price"]
            p.price_apps, p.price_wholesale = it.get("price_apps"), it.get("price_wholesale")
            updated += 1
    db.session.commit()
    return new, updated


def price_for(p: PosProduct, channel: str) -> int | None:
    if channel in ("PEDIDOSYA", "RAPPI"):
        return p.price_apps
    if channel == "MAYORISTA":
        return p.price_wholesale or p.price
    return p.price


def find_by_scan(text: str) -> PosProduct | None:
    """Código de barras (de fábrica o interno) o código corto tipeado."""
    t = (text or "").strip()
    if not t.isdigit():
        return None
    p = PosProduct.query.filter_by(barcode=t, is_active=True).first()
    if p is None and len(t) <= 5:
        p = PosProduct.query.filter_by(code=int(t), is_active=True).first()
    if p is None and len(t) == 13 and t.startswith("2"):
        p = PosProduct.query.filter_by(code=int(t[1:6]), is_active=True).first()
    return p


def is_public() -> bool:
    from models.attendance import PaySetting

    try:
        s = db.session.get(PaySetting, PUBLIC_KEY)
    except Exception:  # noqa: BLE001
        db.session.rollback()
        return False
    return bool(s and s.value == "1")


def set_public(on: bool) -> None:
    from models.attendance import PaySetting

    s = db.session.get(PaySetting, PUBLIC_KEY)
    if s is None:
        db.session.add(PaySetting(key=PUBLIC_KEY, value="1" if on else "0"))
    else:
        s.value = "1" if on else "0"
    db.session.commit()


def can_use_pos(user) -> bool:
    """Por ahora solo el admin. Cuando esté pulido, el admin lo abre a todos."""
    if user is None or not int(getattr(user, "is_active", 1) or 0):
        return False
    return (user.role or "") == "admin" or is_public()


def add_stock(user, product_id: int, qty_txt: str, unit: str, note: str, today: date) -> StockEntry:
    ensure_tables()
    p = db.session.get(PosProduct, int(product_id or 0))
    if p is None or not p.is_active:
        raise ValueError("Elegí un producto.")
    unit = (unit or p.stock_unit or "UNIT").upper()
    if unit not in STOCK_UNITS:
        raise ValueError("Unidad inválida.")
    try:
        qty = float((qty_txt or "").replace(",", "."))
    except ValueError:
        raise ValueError("La cantidad no es válida.") from None
    if qty <= 0 or qty > 10000:
        raise ValueError("La cantidad no es válida.")
    e = StockEntry(day=today, user_id=user.id, employee=user.username, product_id=p.id, product_name=p.name,
                   qty=round(qty, 3), unit=unit, note=(note or "").strip()[:150] or None)
    db.session.add(e)
    db.session.commit()
    return e


def qty_txt(qty: float, unit: str) -> str:
    n = f"{qty:,.3f}".rstrip("0").rstrip(".").replace(",", "X").replace(".", ",").replace("X", ".")
    return f"{n} {STOCK_UNITS.get(unit, unit)}"


def create_sale(payload: dict, seller: str, today: date) -> PosSale:
    """Arma la venta con los precios del catálogo (no confía en los del navegador)."""
    ensure_tables()
    channel = (payload.get("channel") or "LOCAL").upper()
    payment = (payload.get("payment") or "").upper()
    if channel not in CHANNELS:
        raise ValueError("Canal inválido.")
    if payment not in CHANNEL_PAYMENTS[channel]:
        raise ValueError(f"En {CHANNELS[channel]} no se puede cobrar con {PAYMENTS.get(payment, payment)}.")
    lines = payload.get("items") or []
    if not lines:
        raise ValueError("La venta está vacía.")
    sale = PosSale(day=today, seller=seller, channel=channel, payment=payment, total=0,
                   note=(payload.get("note") or "").strip()[:200] or None)
    db.session.add(sale)
    db.session.flush()
    total = 0
    for ln in lines[:60]:
        p = db.session.get(PosProduct, int(ln.get("product_id") or 0))
        if p is None or not p.is_active:
            raise ValueError("Hay un producto que ya no existe.")
        unit_price = price_for(p, channel)
        if unit_price is None:
            raise ValueError(f"{p.name} no tiene precio para {CHANNELS[channel]}.")
        if p.unit == "KG":
            grams = int(ln.get("weight_g") or 0)
            if grams <= 0 or grams > 30000:
                raise ValueError(f"Falta el peso de {p.name}.")
            qty, amount = 1, int(round(unit_price * grams / 1000))
        else:
            grams = None
            qty = max(1, min(int(ln.get("qty") or 1), 999))
            amount = unit_price * qty
        db.session.add(PosSaleItem(sale_id=sale.id, product_id=p.id, name=p.name, qty=qty, weight_g=grams,
                                   manual_weight=bool(ln.get("manual")) if grams else False,
                                   unit_price=unit_price, unit_cost=p.cost, total=amount))
        total += amount
    sale.total = total
    db.session.commit()
    return sale


def day_summary(day: date) -> dict:
    ensure_tables()
    sales = PosSale.query.filter_by(day=day, status="OK").all()
    by_pay = {k: 0 for k in PAYMENTS}
    for s in sales:
        by_pay[s.payment] = by_pay.get(s.payment, 0) + int(s.total or 0)
    return {"count": len(sales), "total": sum(by_pay.values()), "by_payment": by_pay}


def void_sale(sale: PosSale, who: str, reason: str) -> None:
    if sale.status != "OK":
        raise ValueError("Esa venta ya estaba anulada.")
    if not (reason or "").strip():
        raise ValueError("Escribí el motivo de la anulación.")
    sale.status = "ANULADA"
    sale.voided_by = who
    sale.voided_at = datetime.utcnow()
    sale.note = ((sale.note + " | ") if sale.note else "") + f"Anulada: {reason.strip()[:150]}"
    db.session.commit()
