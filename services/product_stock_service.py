"""Stock de productos del día: lo producido menos lo vendido, la merma y los consumos internos."""
from __future__ import annotations

from datetime import date

from extensions import db
from models.pos import PosProduct, PosSale, PosSaleItem, StockEntry


def _base(qty: float, unit: str, base: str) -> float | None:
    """Pasa una cantidad a la unidad del producto (kg o unidades). None si no se puede (kilos contra unidades)."""
    if base == "KG":
        return qty if unit == "KG" else None
    if unit == "DOCENA":
        return qty * 12
    return qty if unit == "UNIT" else None


def day_stock(day: date) -> list[dict]:
    from models.production import WasteEntry
    from services.production_service import ensure_tables

    ensure_tables()
    prods = {p.id: p for p in PosProduct.query.filter_by(in_stock=True).all()}
    rows: dict[int, dict] = {}

    def row(pid):
        p = prods[pid]
        base = "KG" if p.stock_unit == "KG" or p.unit == "KG" else "UNIT"
        return rows.setdefault(pid, {"id": pid, "name": p.name, "category": p.category, "base": base,
                                     "made": 0.0, "sold": 0.0, "waste": 0.0, "internal": 0.0, "skipped": 0})

    for e in StockEntry.query.filter_by(day=day).all():
        if e.product_id in prods:
            r = row(e.product_id)
            v = _base(e.qty, e.unit, r["base"])
            if v is None:
                r["skipped"] += 1
            else:
                r["made"] += v
    from services.pos_service import INTERNAL_CHANNELS

    items = (db.session.query(PosSaleItem, PosSale).join(PosSale, PosSale.id == PosSaleItem.sale_id)
             .filter(PosSale.day == day, PosSale.status == "OK", PosSaleItem.product_id.isnot(None)).all())
    for it, s in items:
        if it.product_id not in prods:
            continue
        r = row(it.product_id)
        v = (it.weight_g or 0) / 1000 if r["base"] == "KG" else float(it.qty or 0)
        r["internal" if s.channel in INTERNAL_CHANNELS else "sold"] += v
    for w in WasteEntry.query.filter_by(day=day).all():
        if w.product_id in prods:
            r = row(w.product_id)
            v = _base(w.qty, w.unit, r["base"])
            if v is None:
                r["skipped"] += 1
            else:
                r["waste"] += v
    out = []
    for r in rows.values():
        r["left"] = round(r["made"] - r["sold"] - r["waste"] - r["internal"], 3)
        r["neg"] = r["left"] < -0.0005
        out.append(r)
    return sorted(out, key=lambda r: (r["category"], r["name"]))


def qty_base(v: float, base: str) -> str:
    n = f"{v:,.3f}".rstrip("0").rstrip(".").replace(",", "X").replace(".", ",").replace("X", ".")
    if n in ("-0", ""):
        n = "0"
    return f"{n} kg" if base == "KG" else f"{n} u."
