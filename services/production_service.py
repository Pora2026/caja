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
# Solo lo que fabrica Porá. Cookies, sánguches, churros y bebidas los repone el proveedor.
WASTE_CATEGORIES = (
    ("Chipá horneado", "Chipá", "🥖", "Chipá "),
    ("Chipá congelado", "Congelados", "❄️", "Chipá congelado "),
    ("Sin TACC", "Artículos Porá", "🧁", ""),
)
SUPPLY_UNITS = {"KG": "kg", "UNIT": "unidades", "LITRO": "litros", "DOCENA": "docenas", "BOLSA": "bolsas",
                "PAQUETE": "paquetes", "CAJA": "cajas", "FRASCO": "frascos", "BIDON": "bidones"}
SUPPLY_CATEGORIES = [("Lácteos y huevos", "🥛"), ("Harinas y secos", "🌾"), ("Frutas y licuados", "🍓"),
                     ("Budines y pastelería", "🧁"), ("Cafetería y bebidas", "☕"), ("Limpieza", "🧽"),
                     ("Descartables", "🥤"), ("Otros", "📦")]
SUPPLY_CAT_NAMES = [c for c, _ in SUPPLY_CATEGORIES]
DEFAULT_SUPPLIES = [("Queso", "KG", "Lácteos y huevos"), ("Fécula de mandioca", "KG", "Harinas y secos"),
                    ("Manteca", "KG", "Lácteos y huevos"), ("Huevos", "UNIT", "Lácteos y huevos"),
                    ("Leche", "LITRO", "Lácteos y huevos")]
# Descartables que se cuentan desde el primer día. Los chicos pueden sumar más desde el celular.
DEFAULT_DISPOSABLES = [("Vasos de café", "UNIT"), ("Tapas de vaso de café", "UNIT"), ("Vasos de licuado", "UNIT"),
                       ("Tapas de vaso de licuado", "UNIT"), ("Sorbetes", "PAQUETE"), ("Bolsas de papel madera", "UNIT"),
                       ("Bolsas plásticas", "PAQUETE"), ("Separadores", "PAQUETE"), ("Servilletas", "PAQUETE")]
_ready = {"ok": False}


def ensure_tables() -> None:
    ensure_pos_tables()
    if not _ready["ok"]:
        for model in (WasteEntry, Supply, SupplyCount):
            model.__table__.create(bind=db.engine, checkfirst=True)
        # Columna nueva (la tabla ya existe en Render).
        from sqlalchemy import inspect

        if "category" not in {c["name"] for c in inspect(db.engine).get_columns("supply")}:
            with db.engine.begin() as conn:
                conn.exec_driver_sql("ALTER TABLE supply ADD COLUMN category VARCHAR(40)")
        if Supply.query.count() == 0:
            for i, (name, unit, cat) in enumerate(DEFAULT_SUPPLIES):
                db.session.add(Supply(name=name, unit=unit, category=cat, sort=i))
        known = {n: c for n, _, c in DEFAULT_SUPPLIES}
        for s in Supply.query.filter(Supply.category.is_(None)).all():
            s.category = known.get(s.name, "Otros")
        if not Supply.query.filter_by(category="Descartables").first():
            base = Supply.query.count()
            for i, (name, unit) in enumerate(DEFAULT_DISPOSABLES):
                if not Supply.query.filter_by(name=name).first():
                    db.session.add(Supply(name=name, unit=unit, category="Descartables", sort=base + i))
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
    try:
        p = db.session.get(PosProduct, int(product_id or 0))
    except ValueError:
        p = None
    if p is None or not p.is_active:
        raise ValueError("Elegí un producto.")
    if p.category not in {c[0] for c in WASTE_CATEGORIES}:
        raise ValueError("Ese producto lo repone el proveedor: no va en la merma.")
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


def waste_groups() -> list[dict]:
    """Productos propios agrupados por categoría, con un nombre corto para el botón."""
    ensure_tables()
    out = []
    for cat, label, emoji, prefix in WASTE_CATEGORIES:
        items = []
        for p in (PosProduct.query.filter_by(is_active=True, category=cat).order_by(PosProduct.code.asc()).all()):
            short = p.name[len(prefix):] if prefix and p.name.lower().startswith(prefix.lower()) else p.name
            short = short.strip().rstrip(".") or p.name
            items.append({"id": p.id, "short": short[:1].upper() + short[1:],
                          "unit": p.stock_unit if p.stock_unit in STOCK_UNITS else "UNIT"})
        if items:
            out.append({"name": label, "emoji": emoji, "prods": items})
    return out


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


def add_supply(name: str, unit: str, category: str) -> Supply:
    """Insumo o descartable nuevo, cargado por cualquiera desde el celular o la PC."""
    ensure_tables()
    name = " ".join((name or "").split())[:80]
    if len(name) < 2:
        raise ValueError("Escribí el nombre.")
    if unit not in SUPPLY_UNITS:
        raise ValueError("Elegí la unidad.")
    if category not in SUPPLY_CAT_NAMES:
        raise ValueError("Elegí la categoría.")
    old = Supply.query.filter(db.func.lower(Supply.name) == name.lower()).first()
    if old is not None:
        if old.is_active:
            raise ValueError(f"{old.name} ya está en la lista.")
        old.is_active, old.unit, old.category = True, unit, category
        db.session.commit()
        return old
    s = Supply(name=name[:1].upper() + name[1:], unit=unit, category=category, sort=Supply.query.count())
    db.session.add(s)
    db.session.commit()
    return s


def supply_groups(active_only: bool = True) -> list[dict]:
    ensure_tables()
    q = Supply.query
    if active_only:
        q = q.filter_by(is_active=True)
    items = q.order_by(Supply.sort.asc(), Supply.name.asc()).all()
    out = []
    for cat, emoji in SUPPLY_CATEGORIES:
        rows = [s for s in items if (s.category or "Otros") == cat]
        if rows:
            out.append({"name": cat, "emoji": emoji, "items": rows})
    return out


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
