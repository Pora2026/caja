"""Merma y conteo semanal de insumos, cargados por los chicos desde el celular."""
from __future__ import annotations

from datetime import date, timedelta

from extensions import db
from models.pos import PosProduct, StockEntry
from models.production import Supply, SupplyCount, WasteEntry
from services.pos_service import STOCK_UNITS, ensure_tables as ensure_pos_tables

PLACES = {"HORNO": "Horno", "MOSTRADOR": "Mostrador"}
REASONS = {
    "HORNO": ("Quemado", "Roto", "Crudo o mal hecho", "Se cayó", "Otro"),
    "MOSTRADOR": ("No vendido", "Vencido", "Roto", "Se cayó", "Otro"),
}
SUPPLY_UNITS = {"KG": "kg", "UNIT": "unidades", "LITRO": "litros"}
DEFAULT_SUPPLIES = [("Queso", "KG"), ("Fécula de mandioca", "KG"), ("Manteca", "KG"),
                    ("Huevos", "UNIT"), ("Leche", "LITRO")]
_ready = {"ok": False}


def ensure_tables() -> None:
    ensure_pos_tables()
    if not _ready["ok"]:
        for model in (WasteEntry, Supply, SupplyCount):
            model.__table__.create(bind=db.engine, checkfirst=True)
        if Supply.query.count() == 0:
            for i, (name, unit) in enumerate(DEFAULT_SUPPLIES):
                db.session.add(Supply(name=name, unit=unit, sort=i))
            db.session.commit()
        _ready["ok"] = True


def week_start(d: date) -> date:
    return d - timedelta(days=d.weekday())


def _qty(txt) -> float:
    try:
        q = float(str(txt or "").replace(",", ".").strip())
    except ValueError:
        raise ValueError("La cantidad no es válida.") from None
    if q < 0 or q > 100000:
        raise ValueError("La cantidad no es válida.")
    return round(q, 3)


def add_waste(user, place: str, reason: str, product_id, qty_txt: str, unit: str, note: str, today: date) -> WasteEntry:
    ensure_tables()
    place = (place or "").upper()
    if place not in PLACES:
        raise ValueError("Elegí horno o mostrador.")
    if reason not in REASONS[place]:
        raise ValueError("Elegí el motivo.")
    p = db.session.get(PosProduct, int(product_id or 0))
    if p is None or not p.is_active:
        raise ValueError("Elegí un producto.")
    unit = (unit or p.stock_unit or "UNIT").upper()
    if unit not in STOCK_UNITS:
        raise ValueError("Unidad inválida.")
    qty = _qty(qty_txt)
    if qty <= 0:
        raise ValueError("La cantidad no es válida.")
    e = WasteEntry(day=today, user_id=user.id, employee=user.username, place=place, reason=reason,
                   product_id=p.id, product_name=p.name, qty=qty, unit=unit, note=(note or "").strip()[:150] or None)
    db.session.add(e)
    db.session.commit()
    return e


def save_count(user, values: dict, today: date) -> int:
    """values: {supply_id: texto}. Guarda solo los que tienen número. Un nuevo conteo de la misma semana
    reemplaza al anterior de ese insumo."""
    ensure_tables()
    week = week_start(today)
    saved = 0
    for s in Supply.query.filter_by(is_active=True).all():
        txt = (values.get(s.id) or "").strip()
        if not txt:
            continue
        qty = _qty(txt)
        SupplyCount.query.filter_by(week=week, supply_id=s.id).delete()
        db.session.add(SupplyCount(day=today, week=week, user_id=user.id, employee=user.username,
                                   supply_id=s.id, supply_name=s.name, qty=qty, unit=s.unit))
        saved += 1
    if not saved:
        raise ValueError("Cargá al menos un insumo.")
    db.session.commit()
    return saved


def unit_txt(qty: float, unit: str) -> str:
    n = f"{qty:,.3f}".rstrip("0").rstrip(".").replace(",", "X").replace(".", ",").replace("X", ".")
    return f"{n} {STOCK_UNITS.get(unit) or SUPPLY_UNITS.get(unit, unit)}"


def today_status(today: date) -> dict:
    """Para la pestaña Inicio: qué falta cargar hoy y esta semana."""
    ensure_tables()
    week = week_start(today)
    active = Supply.query.filter_by(is_active=True).count()
    counted = SupplyCount.query.filter_by(week=week).count()
    return {
        "production": StockEntry.query.filter_by(day=today).count(),
        "waste": WasteEntry.query.filter_by(day=today).count(),
        "count_done": active > 0 and counted >= active,
        "count_missing": max(active - counted, 0),
        "week_end": (week + timedelta(days=6)).strftime("%d/%m"),
    }
