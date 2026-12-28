"""Lógica del punto de venta: códigos de barras, precios por canal y armado de la venta."""
from __future__ import annotations

import json
import os
from datetime import date, datetime

from extensions import db
from models.pos import PosCategory, PosImage, PosProduct, PosSale, PosSaleItem, StockEntry

CHANNELS = {"LOCAL": "Local", "PEDIDOSYA": "PedidosYa", "RAPPI": "Rappi", "MAYORISTA": "Mayorista"}
PAYMENTS = {"EFECTIVO": "Efectivo", "MP": "Mercado Pago", "BNA": "BNA (acreditación diferida)",
            "PEDIDOSYA": "PedidosYa", "RAPPI": "Rappi"}
# Medios que se pueden usar en cada canal.
CHANNEL_PAYMENTS = {"LOCAL": ("EFECTIVO", "MP", "BNA"), "MAYORISTA": ("EFECTIVO", "MP", "BNA"),
                    "PEDIDOSYA": ("PEDIDOSYA",), "RAPPI": ("RAPPI",)}
STOCK_UNITS = {"KG": "kg", "UNIT": "unidades", "DOCENA": "docenas"}
PUBLIC_KEY = "pos_public"  # PaySetting: "1" = Ventas y Stock visibles para todos
SEED_FILE = os.path.join(os.path.dirname(os.path.dirname(__file__)), "seed", "pos_productos.json")
_ready = {"ok": False}


def ensure_tables() -> None:
    if not _ready["ok"]:
        for model in (PosProduct, PosSale, PosSaleItem, StockEntry, PosCategory, PosImage):
            model.__table__.create(bind=db.engine, checkfirst=True)
        # Columnas nuevas de pos_sale_item (la tabla ya existe en Render).
        from sqlalchemy import inspect

        cols = {c["name"] for c in inspect(db.engine).get_columns("pos_sale_item")}
        with db.engine.begin() as conn:
            for name in ("real_g", "fixed_amount"):
                if name not in cols:
                    conn.exec_driver_sql(f"ALTER TABLE pos_sale_item ADD COLUMN {name} INTEGER")
        _ready["ok"] = True


MARGIN_KEY = "pos_margin_g"  # PaySetting: margen en gramos para cobrar el múltiplo de 100 g
DEFAULT_MARGIN_G = 20


def get_margin_g() -> int:
    from models.attendance import PaySetting

    try:
        s = db.session.get(PaySetting, MARGIN_KEY)
    except Exception:  # noqa: BLE001
        db.session.rollback()
        return DEFAULT_MARGIN_G
    try:
        return max(0, min(int(s.value), 99)) if s and s.value is not None else DEFAULT_MARGIN_G
    except ValueError:
        return DEFAULT_MARGIN_G


def set_margin_g(v) -> int:
    from models.attendance import PaySetting

    txt = str(v or "").strip()
    if not txt.isdigit() or int(txt) > 99:
        raise ValueError("El margen va de 0 a 99 gramos.")
    s = db.session.get(PaySetting, MARGIN_KEY)
    if s is None:
        db.session.add(PaySetting(key=MARGIN_KEY, value=txt))
    else:
        s.value = txt
    db.session.commit()
    return int(txt)


def charged_grams(real_g: int, margin_g: int) -> int:
    """Si pasa del múltiplo de 100 g por hasta `margin_g` gramos, se cobra el múltiplo. Nunca se cobra de más."""
    if real_g >= 100 and real_g % 100 <= margin_g:
        return real_g - real_g % 100
    return real_g


DEFAULT_CATEGORIES = [
    # nombre, emoji, color, categorías de producto que muestra
    ("Chipá", "🥖", "#d97706", "Chipá horneado"),
    ("Congelados", "❄️", "#2563eb", "Chipá congelado"),
    ("Artículos Porá", "🧁", "#7c3aed", "Sin TACC"),
    ("Cookies", "🍪", "#b45309", "Cookies,Cookies sin TACC"),
    ("Combos", "🎁", "#db2777", "Combos"),
    ("Cafetería", "☕", "#78350f", "Cafetería,Licuados,Churros"),
    ("Sánguches", "🥪", "#15803d", "Sánguches"),
    ("Bebidas", "🥤", "#dc2626", "Bebidas chicas,Bebidas 500 ml,Bebidas grandes,Bebidas"),
    ("Navidad", "🎄", "#047857", "Navidad"),
]
MAX_PHOTO = 200_000  # largo máximo del data URL


def _bebida_group(name: str) -> str:
    n = (name or "").lower()
    if "1,5" in n or "2,25" in n:
        return "Bebidas grandes"
    if "500" in n:
        return "Bebidas 500 ml"
    return "Bebidas chicas"


def ensure_categories() -> None:
    """La primera vez crea los botones de categoría y separa las bebidas por tamaño."""
    ensure_tables()
    if PosCategory.query.first() is not None:
        return
    for i, (name, emoji, color, members) in enumerate(DEFAULT_CATEGORIES):
        db.session.add(PosCategory(name=name, sort=(i + 1) * 10, emoji=emoji, color=color, members=members))
    for p in PosProduct.query.filter_by(category="Bebidas").all():
        p.category = _bebida_group(p.name)
    db.session.commit()


def members_of(cat: PosCategory) -> list[str]:
    return [m.strip() for m in (cat.members or "").split(",") if m.strip()]


def image_versions(kind: str) -> dict[int, int]:
    """{ref_id: versión} para armar la URL de la foto (cambia al subir una nueva)."""
    out = {}
    for ref_id, ts in db.session.query(PosImage.ref_id, PosImage.updated_at).filter(PosImage.kind == kind).all():
        out[ref_id] = int(ts.timestamp()) if ts else 1
    return out


def save_image(kind: str, ref_id: int, data_url: str) -> None:
    if kind not in ("cat", "prod"):
        raise ValueError("Tipo de foto inválido.")
    model = PosCategory if kind == "cat" else PosProduct
    if db.session.get(model, int(ref_id or 0)) is None:
        raise ValueError("No existe.")
    img = PosImage.query.filter_by(kind=kind, ref_id=int(ref_id)).first()
    if not data_url:
        if img is not None:
            db.session.delete(img)
            db.session.commit()
        return
    if not data_url.startswith("data:image/jpeg;base64,") or len(data_url) > MAX_PHOTO:
        raise ValueError("La foto no es válida o pesa demasiado.")
    if img is None:
        db.session.add(PosImage(kind=kind, ref_id=int(ref_id), data=data_url))
    else:
        img.data = data_url
        img.updated_at = datetime.utcnow()
    db.session.commit()


def image_bytes(kind: str, ref_id: int) -> bytes | None:
    import base64

    img = PosImage.query.filter_by(kind=kind, ref_id=int(ref_id)).first()
    if img is None:
        return None
    return base64.b64decode(img.data.split(",", 1)[1])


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
            cat = _bebida_group(it["name"]) if it["category"] == "Bebidas" else it["category"]
            p = PosProduct(code=it["code"], name=it["name"], category=cat, unit=it["unit"],
                           cost=it.get("cost"), price=it["price"], price_apps=it.get("price_apps"),
                           price_wholesale=it.get("price_wholesale"), description=it.get("description"),
                           quick=bool(it.get("quick")), barcode=None if it["unit"] == "KG" else internal_barcode(it["code"]),
                           stock_unit="KG" if it["unit"] == "KG" else "UNIT",
                           in_stock=it["category"] not in ("Bebidas", "Cafetería", "Combos", "Licuados"))
            db.session.add(p)
            new += 1
        else:
            if "?" in (p.name or "") and "?" not in it["name"]:
                p.name = it["name"]
                updated += 1
            if "?" in (p.description or "") and it.get("description"):
                p.description = it["description"]
            if not replace_prices:
                continue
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
    # Desde el 27/12/2026 Ventas queda abierto a todos salvo que el admin lo apague.
    return s is None or s.value != "0"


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
    margin = get_margin_g()
    for ln in lines[:60]:
        p = db.session.get(PosProduct, int(ln.get("product_id") or 0))
        if p is None or not p.is_active:
            raise ValueError("Hay un producto que ya no existe.")
        unit_price = price_for(p, channel)
        if unit_price is None:
            raise ValueError(f"{p.name} no tiene precio para {CHANNELS[channel]}.")
        real_g = fixed = None
        if p.unit == "KG":
            fixed = int(ln.get("amount") or 0) or None
            real_g = int(ln.get("real_g") or 0) or None
            if real_g is not None and not (0 < real_g <= 30000):
                raise ValueError(f"El peso de {p.name} no es válido.")
            if fixed is not None:
                # Venta por importe ("dame $ 4.000"): se cobra justo, los gramos son los que corresponden.
                if fixed < 100 or fixed > 1_000_000:
                    raise ValueError(f"El importe de {p.name} no es válido.")
                grams, amount = max(1, int(round(fixed * 1000 / unit_price))), fixed
            else:
                asked = int(ln.get("weight_g") or 0)
                if real_g:
                    # "Peso redondo" puede cobrar menos que el margen; nunca más que lo que pesó.
                    grams = asked if 0 < asked <= real_g else charged_grams(real_g, margin)
                else:
                    grams = asked
                if grams <= 0 or grams > 30000:
                    raise ValueError(f"Falta el peso de {p.name}.")
                amount = int(round(unit_price * grams / 1000))
            qty = 1
        else:
            grams = None
            qty = max(1, min(int(ln.get("qty") or 1), 999))
            amount = unit_price * qty
        db.session.add(PosSaleItem(sale_id=sale.id, product_id=p.id, name=p.name, qty=qty, weight_g=grams,
                                   manual_weight=bool(ln.get("manual")) if grams else False,
                                   unit_price=unit_price, unit_cost=p.cost, total=amount,
                                   real_g=real_g, fixed_amount=fixed))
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


def toggle_favorite(product_id: int) -> bool:
    ensure_tables()
    p = db.session.get(PosProduct, int(product_id or 0))
    if p is None:
        raise ValueError("Ese producto no existe.")
    p.quick = not bool(p.quick)
    db.session.commit()
    return bool(p.quick)


def _price_or_none(v, field: str):
    if v is None or str(v).strip() == "":
        return None
    txt = str(v).replace("$", "").replace(".", "").replace(" ", "").strip()
    if not txt.isdigit() or int(txt) > 10_000_000:
        raise ValueError(f"El {field} no es un número válido.")
    return int(txt)


def set_prices(product_id: int, price, price_apps, cost=None) -> PosProduct:
    """Cambia precios desde la pantalla de venta. Para productos por kilo, el precio va por kilo."""
    ensure_tables()
    p = db.session.get(PosProduct, int(product_id or 0))
    if p is None:
        raise ValueError("Ese producto no existe.")
    local = _price_or_none(price, "precio local")
    if local is None or local <= 0:
        raise ValueError("El precio local es obligatorio.")
    p.price = local
    p.price_apps = _price_or_none(price_apps, "precio de PedidosYa/Rappi")
    if cost is not None:
        p.cost = _price_or_none(cost, "costo")
    db.session.commit()
    return p


def _hour_local(dt: datetime | None) -> int:
    from datetime import timedelta

    return (dt - timedelta(hours=3)).hour if dt else 0


def sales_report(day: date) -> dict:
    """Informe de ventas del día, para comparar con el cierre de caja (todavía no lo reemplaza)."""
    ensure_tables()
    from models.caja import Shift

    sales = PosSale.query.filter_by(day=day).order_by(PosSale.created_at.asc()).all()
    ok = [s for s in sales if s.status == "OK"]
    ids = [s.id for s in ok]
    items = PosSaleItem.query.filter(PosSaleItem.sale_id.in_(ids)).all() if ids else []
    by_pay = {k: 0 for k in PAYMENTS}
    by_chan, by_seller, by_turn = {}, {}, {"MORNING": 0, "AFTERNOON": 0}
    for s in ok:
        by_pay[s.payment] = by_pay.get(s.payment, 0) + s.total
        by_chan[s.channel] = by_chan.get(s.channel, 0) + s.total
        r = by_seller.setdefault(s.seller or "-", {"n": 0, "total": 0})
        r["n"] += 1
        r["total"] += s.total
        by_turn["MORNING" if _hour_local(s.created_at) < 14 else "AFTERNOON"] += s.total
    prods, cost_total, cost_missing, manual = {}, 0, 0, 0
    gift_g, gift_value, by_amount = 0, 0, 0
    for it in items:
        if it.real_g and it.weight_g and it.real_g > it.weight_g:
            gift_g += it.real_g - it.weight_g
            gift_value += round(it.unit_price * (it.real_g - it.weight_g) / 1000)
        if it.fixed_amount:
            by_amount += 1
        r = prods.setdefault(it.name, {"qty": 0, "g": 0, "total": 0, "cost": 0})
        r["total"] += it.total
        if it.weight_g:
            r["g"] += it.weight_g
            manual += 1 if it.manual_weight else 0
            c = round((it.unit_cost or 0) * it.weight_g / 1000)
        else:
            r["qty"] += it.qty
            c = (it.unit_cost or 0) * it.qty
        if not it.unit_cost:
            cost_missing += 1
        r["cost"] += c
        cost_total += c
    total = sum(by_pay.values())
    # Lo cargado a mano en el cierre de caja de ese día (los dos turnos), para comparar.
    caja = {"EFECTIVO": 0, "MP": 0, "BNA": 0, "PEDIDOSYA": 0, "RAPPI": 0}
    shifts = Shift.query.filter_by(day=day).all()
    for sh in shifts:
        caja["EFECTIVO"] += int(sh.sales_cash or 0)
        caja["MP"] += int(sh.sales_mp or 0)
        caja["BNA"] += int(sh.sales_bna or 0)
        caja["PEDIDOSYA"] += int(sh.sales_pya or 0)
        caja["RAPPI"] += int(sh.sales_rappi or 0)
    return {
        "count": len(ok), "total": total, "avg": round(total / len(ok)) if ok else 0,
        "by_payment": by_pay, "by_channel": by_chan, "by_seller": by_seller, "by_turn": by_turn,
        "products": sorted(prods.items(), key=lambda kv: -kv[1]["total"]),
        "cost": cost_total, "cost_missing": cost_missing, "manual_weights": manual,
        "gift_g": gift_g, "gift_value": gift_value, "by_amount": by_amount,
        "sales": ok,
        "voided": [s for s in sales if s.status != "OK"],
        "caja": caja, "has_caja": bool(shifts),
    }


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
