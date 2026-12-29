"""Calculadora de productos: con las recetas y el último conteo de cada insumo."""
from __future__ import annotations

from extensions import db
from models.pos import PosProduct
from models.production import Supply, SupplyCount
from models.recipes import Recipe, RecipeItem
from services.production_service import SUPPLY_UNITS, ensure_tables as ensure_prod

YIELD_UNITS = {"KG": "kg", "UNIT": "unidades", "DOCENA": "docenas"}
_ready = {"ok": False}


def ensure_tables() -> None:
    ensure_prod()
    if not _ready["ok"]:
        for m in (Recipe, RecipeItem):
            m.__table__.create(bind=db.engine, checkfirst=True)
        _ready["ok"] = True


def num(txt, what: str, allow_zero=False) -> float:
    try:
        v = float(str(txt or "").replace(",", ".").strip())
    except ValueError:
        raise ValueError(f"{what}: no es un número.") from None
    if v < 0 or (v == 0 and not allow_zero) or v > 1_000_000:
        raise ValueError(f"{what}: no es válido.")
    return v


def fmt(v: float) -> str:
    n = f"{v:,.3f}".rstrip("0").rstrip(".").replace(",", "X").replace(".", ",").replace("X", ".")
    return "0" if n in ("", "-0") else n


def save_recipe(product_id: int, yield_qty, yield_unit: str, items: list[tuple], note: str = "") -> Recipe:
    """items: [(supply_id, qty_txt)]. Reemplaza la receta del producto."""
    ensure_tables()
    p = db.session.get(PosProduct, int(product_id or 0))
    if p is None:
        raise ValueError("Elegí el producto.")
    yq = num(yield_qty, "Cuánto rinde")
    if yield_unit not in YIELD_UNITS:
        raise ValueError("Elegí la unidad de lo que rinde.")
    rows = []
    for sid, q in items:
        if not str(q or "").strip():
            continue
        s = db.session.get(Supply, int(sid or 0))
        if s is None:
            raise ValueError("Hay un insumo que no existe.")
        rows.append((s, num(q, s.name)))
    if not rows:
        raise ValueError("Agregá al menos un insumo con su cantidad.")
    r = Recipe.query.filter_by(product_id=p.id).first() or Recipe(product_id=p.id)
    r.yield_qty, r.yield_unit, r.note = yq, yield_unit, (note or "").strip()[:200] or None
    db.session.add(r)
    db.session.flush()
    RecipeItem.query.filter_by(recipe_id=r.id).delete()
    for s, q in rows:
        db.session.add(RecipeItem(recipe_id=r.id, supply_id=s.id, qty=q))
    db.session.commit()
    return r


def delete_recipe(product_id: int) -> None:
    r = Recipe.query.filter_by(product_id=int(product_id or 0)).first()
    if r is not None:
        RecipeItem.query.filter_by(recipe_id=r.id).delete()
        db.session.delete(r)
        db.session.commit()


def stock_now() -> dict[int, dict]:
    """Último conteo de cada insumo (cualquier semana)."""
    out = {}
    for c in SupplyCount.query.order_by(SupplyCount.day.asc(), SupplyCount.id.asc()).all():
        out[c.supply_id] = {"qty": c.qty, "day": c.day}
    return out


def recipe_view(r: Recipe, stock: dict) -> dict:
    p = db.session.get(PosProduct, r.product_id)
    items = []
    for it in RecipeItem.query.filter_by(recipe_id=r.id).order_by(RecipeItem.id).all():
        s = db.session.get(Supply, it.supply_id)
        st = stock.get(it.supply_id)
        items.append({"supply_id": it.supply_id, "name": s.name if s else "?", "unit": SUPPLY_UNITS.get(s.unit, s.unit) if s else "",
                      "qty": it.qty, "stock": st["qty"] if st else None, "stock_day": st["day"] if st else None})
    return {"product_id": r.product_id, "name": p.name if p else "?", "yield_qty": r.yield_qty, "yield_unit": r.yield_unit,
            "yield_txt": YIELD_UNITS.get(r.yield_unit, r.yield_unit), "note": r.note or "", "ings": items}


def can_make(view: dict) -> dict:
    """Cuánto se puede hacer con lo que hay. El insumo que menos alcanza es el que manda."""
    limit, by, missing = None, None, []
    for it in view["ings"]:
        if it["stock"] is None:
            missing.append(it["name"])
            continue
        times = it["stock"] / it["qty"] if it["qty"] else 0
        if limit is None or times < limit:
            limit, by = times, it["name"]
    if missing or limit is None:
        return {"ok": False, "missing": missing, "amount": 0, "by": by}
    return {"ok": True, "missing": [], "amount": limit * view["yield_qty"], "by": by, "times": limit}


def need_for(view: dict, amount: float) -> list[dict]:
    """Cuánto hace falta de cada insumo para hacer `amount` (en la unidad del rendimiento)."""
    k = amount / view["yield_qty"] if view["yield_qty"] else 0
    out = []
    for it in view["ings"]:
        need = it["qty"] * k
        have = it["stock"]
        out.append({"name": it["name"], "unit": it["unit"], "need": need, "have": have,
                    "lack": max(0.0, need - (have or 0)), "counted": have is not None})
    return out
